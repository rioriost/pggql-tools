#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Share the seeded source, but give each target exclusive use of the loader by default.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=production-simulation/scripts/common.sh
source "${SCRIPT_DIR}/common.sh"

usage() {
    cat <<'EOF'
Usage:
  run-pod-matrix.sh --pod <pod-a|pod-b|pod-c> --wave <wave1|wave2|wave3|wave4|drill|drill-a|drill-c|drill-live|drill-geo> [options]

Options:
  --pod <pod-a|pod-b|pod-c>               Pod identifier (required)
  --wave <wave1|wave2|wave3|wave4|drill|drill-a|drill-c|drill-live|drill-geo>        Wave identifier (default: wave1)
  --scale <tiny|P0|P1|P2|P3>              Scale phase(s), comma-separated (default based on wave)
  --sources <list>                        Space or comma-separated sources (default: pod assigned sources)
  --fixture-root <dir>                    Directory holding generated fixtures (default: /data/fixtures)
  --pg18-dsn <dsn>                        Target PostgreSQL 18 DSN
  --pg19-dsn <dsn>                        Target PostgreSQL 19 DSN
  --source-dsn <dsn>                      Source PostgreSQL/AGE DSN
  --neo4j44-uri <uri>                     Source Neo4j 4.4 Bolt URI
  --neo4j526-uri <uri>                    Source Neo4j 5.26 Bolt URI
  --cosmos-endpoint <url>                 Source Cosmos DB endpoint URL
  --cosmos-database <name>                Source Cosmos DB database name (default: supplychain)
  --skip-fault                            Only clean routes (incomplete wave)
  --parallel-targets                      Diagnostic only: overlap clean routes and P0/P1 F1 pairs
  --batch-rows <int>                      Batch size for migration (default based on wave)
EOF
}

POD=""
WAVE="wave1"
SCALES_INPUT=""
SOURCES_INPUT=""
FIXTURE_ROOT="${FIXTURE_ROOT:-${WORK_ROOT}/fixtures}"
PG18_DSN="${PGGQL_PG18_DSN:-postgres://postgres:postgres@127.0.0.1:55418/postgres?sslmode=disable}"
PG19_DSN="${PGGQL_PG19_DSN:-postgres://postgres:postgres@127.0.0.1:55419/postgres?sslmode=disable}"
SOURCE_DSN="${PGGQL_SRC_DSN:-postgres://postgres:postgres@127.0.0.1:5432/sim_src?sslmode=disable}"
AGE_DSN="${PGGQL_AGE_DSN:-postgres://postgres:postgres@127.0.0.1:5433/sim_age?sslmode=disable}"
AGE_GRAPH="${PGGQL_AGE_GRAPH:-sim_age_graph}"
NEO4J44_URI="${PGGQL_NEO4J44_URI:-bolt://127.0.0.1:7687}"
NEO4J526_URI="${PGGQL_NEO4J526_URI:-bolt://127.0.0.1:7688}"
NEO4J_AUTH="${PGGQL_NEO4J_AUTH:-neo4j:password}"
COSMOS_ENDPOINT="${PGGQL_COSMOS_ENDPOINT:-}"
COSMOS_DATABASE="${PGGQL_COSMOS_DATABASE:-sim_cosmos_db}"
BATCH_ROWS=""
SKIP_FAULT=false
PARALLEL_TARGETS=false
CONTINUE_REBOOT=false

while [ "$#" -gt 0 ]; do
    case "$1" in
        --pod) POD="$2"; shift 2 ;;
        --wave) WAVE="$2"; shift 2 ;;
        --scale|--scales) SCALES_INPUT="$2"; shift 2 ;;
        --sources) SOURCES_INPUT="$2"; shift 2 ;;
        --fixture-root|--fixture-dir) FIXTURE_ROOT="$2"; shift 2 ;;
        --pg18-dsn) PG18_DSN="$2"; shift 2 ;;
        --pg19-dsn) PG19_DSN="$2"; shift 2 ;;
        --source-dsn) SOURCE_DSN="$2"; shift 2 ;;
        --age-dsn) AGE_DSN="$2"; shift 2 ;;
        --neo4j44-uri) NEO4J44_URI="$2"; shift 2 ;;
        --neo4j526-uri) NEO4J526_URI="$2"; shift 2 ;;
        --cosmos-endpoint) COSMOS_ENDPOINT="$2"; shift 2 ;;
        --cosmos-database) COSMOS_DATABASE="$2"; shift 2 ;;
        --continue-reboot) CONTINUE_REBOOT=true; shift ;;
        --skip-fault) SKIP_FAULT=true; shift ;;
        --parallel-targets) PARALLEL_TARGETS=true; shift ;;
        --batch-rows) BATCH_ROWS="$2"; shift 2 ;;
        -h|--help) usage; exit 0 ;;
        *) die "Unknown argument: $1" ;;
    esac
done

[ -n "$POD" ] || die "--pod <pod-a|pod-b|pod-c> is required"

if [ -z "$BATCH_ROWS" ]; then
    case "$WAVE" in
        drill|drill-a|drill-c|drill-live|drill-geo) BATCH_ROWS=500 ;;
        wave3|wave4) BATCH_ROWS=10000 ;;
        wave1) BATCH_ROWS=5000 ;;
        *) BATCH_ROWS=10000 ;;
    esac
fi

if [ -z "$SCALES_INPUT" ]; then
    case "$WAVE" in
        wave1) SCALES_INPUT="tiny,P0" ;;
        wave2) SCALES_INPUT="P1" ;;
        wave3) SCALES_INPUT="P2" ;;
        wave4) SCALES_INPUT="P3" ;;
        drill|drill-a|drill-c|drill-live|drill-geo) SCALES_INPUT="P0" ;;
        *) SCALES_INPUT="tiny" ;;
    esac
fi

if [ -z "$SOURCES_INPUT" ]; then
    SOURCES_INPUT="$(pod_default_sources "$POD")"
fi

IFS=', ' read -r -a SCALES <<< "$SCALES_INPUT"
IFS=', ' read -r -a SOURCES <<< "$SOURCES_INPUT"

start_run
if [[ "$WAVE" = drill* ]]; then
    case "$WAVE/$POD" in
        drill/pod-b|drill-a/pod-a|drill-c/pod-c|drill-live/pod-c|drill-geo/pod-c) ;;
        *) die "Wrong drill pod" ;;
    esac
    [[ "$PRODSIM_RUN_ID" = drill-* && "$SCALES_INPUT" = P0 &&
       "$SOURCES_INPUT" = "$(pod_default_sources "$POD")" &&
       "$PARALLEL_TARGETS" = false && "$SKIP_FAULT" = false ]] || die "Invalid drill"
fi
ensure_binaries_built

execute_single_target_lane() (
    local source_kind="$2" target_dsn="$4"
    export PGGQL_TARGET_DSN="$target_dsn"
    export PGGQL_SRC_DSN="$SOURCE_DSN"
    export PGGQL_SOURCE_POSTGRES_DSN="$SOURCE_DSN"
    export PGGQL_SOURCE_AGE_DSN="$AGE_DSN"
    export PGGQL_SOURCE_NEO4J_AUTH="$NEO4J_AUTH"
    if [ "$source_kind" = "neo4j44" ]; then
        export PGGQL_SRC_URI="$NEO4J44_URI"
        export PGGQL_SOURCE_NEO4J_URI="$NEO4J44_URI"
    elif [ "$source_kind" = "neo4j526" ]; then
        export PGGQL_SRC_URI="$NEO4J526_URI"
        export PGGQL_SOURCE_NEO4J_URI="$NEO4J526_URI"
    fi
    export PGGQL_COSMOS_ENDPOINT="$COSMOS_ENDPOINT"
    export PGGQL_SOURCE_COSMOS_ENDPOINT="$COSMOS_ENDPOINT"
    export PGGQL_SOURCE_COSMOS_KEY="${PGGQL_COSMOS_KEY:-}"

    export PGGQL_COSMOS_DATABASE="$COSMOS_DATABASE"
    python3 "$SCRIPT_DIR/route.py" --wave "$WAVE" --pod "$POD" --scale "$1" --source "$2" \
        --target "$3" --fixture "$FIXTURE_DIR" --batch "$BATCH_ROWS" "${@:5}"
)

run_pair() {
    local pg18 pg19 failed=false
    # F2–F4 can disrupt the shared source or loader. Always isolate P2/P3 recovery.
    if [[ "$PARALLEL_TARGETS" != true || ( "${1:-}" == --scenario && "$NORM_SCALE" == p[23] ) ]]; then
        execute_single_target_lane "$NORM_SCALE" "$src" pg18 "$PG18_DSN" "$@"
        execute_single_target_lane "$NORM_SCALE" "$src" pg19 "$PG19_DSN" "$@"
        return
    fi
    execute_single_target_lane "$NORM_SCALE" "$src" pg18 "$PG18_DSN" --parallel-targets "$@" &
    pg18=$!
    execute_single_target_lane "$NORM_SCALE" "$src" pg19 "$PG19_DSN" --parallel-targets "$@" &
    pg19=$!
    wait "$pg18" || failed=true
    wait "$pg19" || failed=true
    [ "$failed" = false ] || die "Matrix failed for $src, $scale $*"
}

for scale in "${SCALES[@]}"; do
    NORM_SCALE="$(printf '%s' "$scale" | tr '[:upper:]' '[:lower:]')"
    FIXTURE_DIR="${FIXTURE_ROOT}/${NORM_SCALE}"
    unset PRODSIM_FIXTURE_MS
    if [ ! -f "$FIXTURE_DIR/manifest.json" ]; then
        [ "$CONTINUE_REBOOT" != true ] || die "Missing original fixture"
        started="$(epoch_ms)"
        pggql_sim_fixturegen "$NORM_SCALE" "$PRODSIM_SEED" "$FIXTURE_DIR"
        export PRODSIM_FIXTURE_MS=$(( $(epoch_ms) - started ))
    fi
    for src in "${SOURCES[@]}"; do
        if [ "$CONTINUE_REBOOT" = true ]; then
            # Resume only the one pending F4. Never seed over its frozen source.
            pending="$RUN_ROOT/$WAVE/$POD-$NORM_SCALE-$src-pg19-fault-"
            if [ "$NORM_SCALE" = p3 ] || [[ "$WAVE" = drill* ]]; then pending+="F3+F4"; else pending+="F4"; fi
            if [ ! -f "$pending/pending.json" ] || [ -f "$pending-receipt.json" ]; then continue; fi
            execute_single_target_lane "$NORM_SCALE" "$src" pg19 "$PG19_DSN" --scenario auto --continue-reboot
            CONTINUE_REBOOT=false
            continue
        fi
        # Never seed over prior attempts, including an incomplete route without a receipt.
        if compgen -G "$RUN_ROOT/$WAVE/$POD-$NORM_SCALE-$src-pg*" >/dev/null; then
            die "Existing attempts for $src, refusing to reseed"
        fi
        started="$(epoch_ms)"
        case "$src" in
            csv) ;;
            postgres) pggql_sim_seed postgres "$FIXTURE_DIR" "$SOURCE_DSN" ;;
            age) pggql_sim_seed age "$FIXTURE_DIR" "$AGE_DSN" "$AGE_GRAPH" ;;
            neo4j44) pggql_sim_seed neo4j44 "$FIXTURE_DIR" "$NEO4J44_URI" "$NEO4J_AUTH" ;;
            neo4j526) pggql_sim_seed neo4j526 "$FIXTURE_DIR" "$NEO4J526_URI" "$NEO4J_AUTH" ;;
            cosmos|gremlin) pggql_sim_seed "$src" "$FIXTURE_DIR" "$COSMOS_ENDPOINT" "$COSMOS_DATABASE" ;;
            *) die "Unsupported source $src" ;;
        esac
        export PRODSIM_SEED_MS=$(( $(epoch_ms) - started ))
        if [ "$WAVE" = drill-geo ]; then
            run_pair --scenario timeout
            continue
        fi
        if [ "$WAVE" = drill-live ]; then
            run_pair --scenario network
            # The controller only lowers the cap of this now-seeded container.
            touch "/etc/pggql-sim/$src-ready"
            for ((i=0; i<300; i++)); do
                [ ! -f "/etc/pggql-sim/$src-cap.json" ] || break
                sleep 2
            done
            [ -s "/etc/pggql-sim/$src-cap.json" ] || die "Timed out waiting for the Cosmos cap"
            run_pair --scenario live429
            continue
        fi
        run_pair
        if [ "$SKIP_FAULT" != true ] && [ "$NORM_SCALE" != tiny ]; then
            run_pair --scenario auto
        fi
    done
done

[ "$CONTINUE_REBOOT" = false ] || die "Missing pending reboot evidence"

if [ "$WAVE" = drill-geo ]; then
    # All four reads must span the same account-level outage. No reseeding.
    unset PRODSIM_FIXTURE_MS PRODSIM_SEED_MS
    pids=()
    for src in "${SOURCES[@]}"; do
        execute_single_target_lane p0 "$src" pg18 "$PG18_DSN" --scenario region --parallel-targets &
        pids+=("$!")
        execute_single_target_lane p0 "$src" pg19 "$PG19_DSN" --scenario region --parallel-targets &
        pids+=("$!")
    done
    failed=false
    for pid in "${pids[@]}"; do wait "$pid" || failed=true; done
    [ "$failed" = false ] || die "Regional recovery failed"
fi
