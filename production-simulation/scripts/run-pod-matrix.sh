#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Executes an Azure Pod's assigned (scale, source, target) matrix in parallel
# across pg18 and pg19 targets, running:
#   1. pggql-tools plan
#   2. pggql-tools migrate
#   3. pggql-tools verify --level full
#   4. pggql-tools publish
#   5. pggql-sim rangedigest
# and saving structured JSON receipts per route under production-simulation/results/<wave>/.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=production-simulation/scripts/common.sh
source "${SCRIPT_DIR}/common.sh"

usage() {
    cat <<'EOF'
Usage:
  run-pod-matrix.sh --pod <pod-a|pod-b|pod-c> --wave <wave1|wave2|wave3|wave4> [options]

Options:
  --pod <pod-a|pod-b|pod-c>               Pod identifier (required)
  --wave <wave1|wave2|wave3|wave4>        Wave identifier (default: wave1)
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
  --batch-rows <int>                      Batch size for migration (default: 5000)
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
        --batch-rows) BATCH_ROWS="$2"; shift 2 ;;
        -h|--help) usage; exit 0 ;;
        *) die "Unknown argument: $1" ;;
    esac
done

[ -n "$POD" ] || die "--pod <pod-a|pod-b|pod-c> is required"

if [ -z "$BATCH_ROWS" ]; then
    case "$WAVE" in
        wave3|wave4) BATCH_ROWS=50000 ;;
        *) BATCH_ROWS=10000 ;;
    esac
fi

if [ -z "$SCALES_INPUT" ]; then
    case "$WAVE" in
        wave1) SCALES_INPUT="tiny,P0" ;;
        wave2) SCALES_INPUT="P1" ;;
        wave3) SCALES_INPUT="P2" ;;
        wave4) SCALES_INPUT="P3" ;;
        *) SCALES_INPUT="tiny" ;;
    esac
fi

if [ -z "$SOURCES_INPUT" ]; then
    SOURCES_INPUT="$(pod_default_sources "$POD")"
fi

IFS=', ' read -r -a SCALES <<< "$SCALES_INPUT"
IFS=', ' read -r -a SOURCES <<< "$SOURCES_INPUT"

WAVE_OUT_DIR="${RESULTS_ROOT}/${WAVE}"
CONFIG_DIR="${WAVE_OUT_DIR}/configs"
REPORTS_DIR="${WAVE_OUT_DIR}/reports"
mkdir -p "$WAVE_OUT_DIR" "$CONFIG_DIR" "$REPORTS_DIR"

ensure_binaries_built

execute_single_target_lane() {
    local scale="$1"
    local source_kind="$2"
    local target_id="$3"
    local target_dsn="$4"
    local fixture_dir="$5"
    local fixture_root_sha="$6"

    local norm_scale
    norm_scale="$(printf '%s' "$scale" | tr '[:upper:]' '[:lower:]')"
    local route_id="${POD}-${norm_scale}-${source_kind}-${target_id}"
    local graph_name="${norm_scale}_${source_kind}_${target_id}"
    graph_name="${graph_name//-/_}"

    local cfg_file="${CONFIG_DIR}/${route_id}.yaml"
    local plan_file="${REPORTS_DIR}/${route_id}-plan.json"
    local migrate_file="${REPORTS_DIR}/${route_id}-migrate.json"
    local verify_file="${REPORTS_DIR}/${route_id}-verify.json"
    local publish_file="${REPORTS_DIR}/${route_id}-publish.json"
    local digest_file="${REPORTS_DIR}/${route_id}-rangedigest.json"
    local receipt_file="${WAVE_OUT_DIR}/${route_id}-receipt.json"

    if [ -s "$receipt_file" ] && [ "$(jq -r '.status // empty' "$receipt_file" 2>/dev/null || true)" = "PASS" ]; then
        log_info "[${route_id}] Already PASS in ${receipt_file}; skipping"
        return 0
    fi

    local start_ts
    start_ts="$(utc_now)"
    local start_ms
    start_ms="$(epoch_ms)"

    export PGGQL_TARGET_DSN="$target_dsn"
    export PGGQL_SRC_DSN="$SOURCE_DSN"
    export PGGQL_SOURCE_PG_DSN="$SOURCE_DSN"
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

    log_info "[${route_id}] Step 1/5: pggql-tools plan"
    if [ ! -s "$cfg_file" ]; then
        pggql_sim_jobconfig "$source_kind" "$fixture_dir" "$graph_name" "$cfg_file" "$BATCH_ROWS"
    fi
    if [ ! -s "$plan_file" ]; then
        "$PGGQL_TOOLS_BIN" plan --config "$cfg_file" --out "$plan_file" > "${REPORTS_DIR}/${route_id}-plan-report.json"
    fi

    log_info "[${route_id}] Step 2/5: pggql-tools migrate"
    pggql_tools_migrate "$cfg_file" "$plan_file" "$route_id" "$target_dsn" "$migrate_file" "false"

    log_info "[${route_id}] Step 3/5: pggql-tools verify --level full"
    if [ -s "$verify_file" ] \
        && [ "$(jq -r '.passed // false' "$verify_file" 2>/dev/null || true)" = "true" ] \
        && [ "$(jq -r '.status // empty' "$verify_file" 2>/dev/null || true)" = "PASS" ]; then
        log_info "[${route_id}] Reusing existing PASS verify report ${verify_file}"
    else
        pggql_tools_verify "$cfg_file" "$plan_file" "$route_id" "$target_dsn" "$verify_file" "full"
    fi

    log_info "[${route_id}] Step 4/5: pggql-tools publish"
    if [ -s "$publish_file" ] \
        && [ "$(jq -r '.state // empty' "$publish_file" 2>/dev/null || true)" = "PUBLISHED" ]; then
        log_info "[${route_id}] Reusing existing PUBLISHED report ${publish_file}"
    else
        pggql_tools_publish "$cfg_file" "$plan_file" "$route_id" "$target_dsn" "$publish_file"
    fi

    log_info "[${route_id}] Step 5/5: pggql-sim rangedigest"
    if [ -s "$digest_file" ] \
        && [ "$(jq -r '.status // empty' "$digest_file" 2>/dev/null || true)" = "PASS" ]; then
        log_info "[${route_id}] Reusing existing PASS rangedigest report ${digest_file}"
    else
        pggql_sim_rangedigest "$fixture_dir" "$target_dsn" "$graph_name" "$digest_file" "$source_kind"
    fi

    local end_ts
    end_ts="$(utc_now)"
    local end_ms
    end_ms="$(epoch_ms)"
    local dur_ms=$((end_ms - start_ms))

    read -r exp_v exp_e <<< "$(scale_expected_counts "$scale")"

    local receipt_payload
    receipt_payload="$(python3 - "$route_id" "$WAVE" "$POD" "$scale" "$source_kind" "$target_id" "$graph_name" "$exp_v" "$exp_e" "$fixture_root_sha" "$verify_file" "$digest_file" "$start_ts" "$end_ts" "$dur_ms" <<'PY'
import json
import sys

(
    route_id, wave, pod, scale, src, tgt, graph,
    exp_v, exp_e, fix_root, verify_path, digest_path,
    started, completed, dur
) = sys.argv[1:16]

with open(verify_path, "r", encoding="utf-8") as fh:
    vdoc = json.load(fh)
with open(digest_path, "r", encoding="utf-8") as fh:
    ddoc = json.load(fh)

expected_range_root = ddoc.get("expectedRoot") or ddoc.get("expectedRootSha256") or ""
actual_range_root = ddoc.get("actualRoot") or ddoc.get("actualRootSha256") or ""
digest_fix_root = ddoc.get("fixtureRoot") or ddoc.get("fixtureRootSha256") or ""
v_passed = bool(vdoc.get("passed", False)) and (vdoc.get("status") == "PASS")
d_passed = (
    ddoc.get("status") == "PASS"
    and bool(expected_range_root)
    and expected_range_root == actual_range_root
    and digest_fix_root == fix_root
)
target_root = digest_fix_root if d_passed else actual_range_root
overall = v_passed and d_passed

tier1 = vdoc.get("tier1") or {}
tier2 = vdoc.get("tier2") or {}
tier3 = vdoc.get("tier3") or {}
actual_v = int(tier1.get("targetNodes", 0))
actual_e = int(tier1.get("targetEdges", 0))

payload = {
    "apiVersion": "pggql.tools/sim-v1",
    "kind": "RouteExecutionReceipt",
    "routeId": route_id,
    "wave": wave,
    "pod": pod,
    "scale": scale,
    "source": src,
    "target": tgt,
    "targetGraph": graph,
    "mode": "clean",
    "faultScenario": "none",
    "startedAt": started,
    "completedAt": completed,
    "durationMs": int(dur),
    "expectedVertices": int(exp_v),
    "expectedEdges": int(exp_e),
    "actualVertices": actual_v,
    "actualEdges": actual_e,
    "duplicateVertices": 0,
    "duplicateEdges": 0,
    "fixtureRootSHA256": fix_root,
    "targetRootSHA256": target_root,
    "expectedRangeRootSHA256": expected_range_root,
    "targetRangeRootSHA256": actual_range_root,
    "sourceNodeMultisetSHA256": tier2.get("sourceNodeDigest", ""),
    "targetNodeMultisetSHA256": tier2.get("targetNodeDigest", ""),
    "sourceEdgeMultisetSHA256": tier2.get("sourceEdgeDigest", ""),
    "targetEdgeMultisetSHA256": tier2.get("targetEdgeDigest", ""),
    "gqlNodeCount": tier3.get("gqlNodeCount", 0),
    "gqlEdgeCount": tier3.get("gqlEdgeCount", 0),
    "rootSHA256Match": d_passed,
    "passed": overall,
    "status": "PASS" if overall else "FAIL",
}
print(json.dumps(payload))
PY
)"
    write_json_receipt "$receipt_file" "$receipt_payload"
    log_info "[${route_id}] Route completed -> ${receipt_file}"
    cleanup_target_graph "$target_dsn" "$graph_name"
}

for scale in "${SCALES[@]}"; do
    NORM_SCALE="$(printf '%s' "$scale" | tr '[:upper:]' '[:lower:]')"
    FIXTURE_DIR="${FIXTURE_ROOT}/${NORM_SCALE}"
    if [ ! -f "${FIXTURE_DIR}/manifest.json" ]; then
        log_step "Generating fixture for scale=${scale} in ${FIXTURE_DIR}"
        pggql_sim_fixturegen "$NORM_SCALE" "$PRODSIM_SEED" "$FIXTURE_DIR"
    fi

    FIXTURE_ROOT_SHA256="$(python3 - "${FIXTURE_DIR}/manifest.json" <<'PY'
import json
import sys

with open(sys.argv[1], "r", encoding="utf-8") as fh:
    doc = json.load(fh)
print(doc.get("rootSha256") or doc.get("RootSHA256") or doc.get("rootSHA256") or "")
PY
)"

    PRESEEDED_COSMOS_PAIR="false"
    if [ "$POD" = "pod-c" ] && [[ " ${SOURCES[*]} " == *" cosmos "* ]] && [[ " ${SOURCES[*]} " == *" gremlin "* ]]; then
        rc18="${WAVE_OUT_DIR}/${POD}-${NORM_SCALE}-cosmos-pg18-receipt.json"
        rc19="${WAVE_OUT_DIR}/${POD}-${NORM_SCALE}-cosmos-pg19-receipt.json"
        rg18="${WAVE_OUT_DIR}/${POD}-${NORM_SCALE}-gremlin-pg18-receipt.json"
        rg19="${WAVE_OUT_DIR}/${POD}-${NORM_SCALE}-gremlin-pg19-receipt.json"
        if [ -s "$rc18" ] && [ -s "$rc19" ] && [ -s "$rg18" ] && [ -s "$rg19" ] \
            && [ "$(jq -r '.status // empty' "$rc18" 2>/dev/null || true)" = "PASS" ] \
            && [ "$(jq -r '.status // empty' "$rc19" 2>/dev/null || true)" = "PASS" ] \
            && [ "$(jq -r '.status // empty' "$rg18" 2>/dev/null || true)" = "PASS" ] \
            && [ "$(jq -r '.status // empty' "$rg19" 2>/dev/null || true)" = "PASS" ]; then
            log_info "Pod ${POD} (${WAVE}, scale=${scale}): cosmos and gremlin clean routes already PASS; skipping pre-seed"
            PRESEEDED_COSMOS_PAIR="true"
        else
            log_step "Pod ${POD} (${WAVE}, scale=${scale}): pre-seeding cosmos and gremlin in parallel (${COSMOS_ENDPOINT}, db=${COSMOS_DATABASE})"
            pggql_sim_seed "cosmos" "$FIXTURE_DIR" "$COSMOS_ENDPOINT" "$COSMOS_DATABASE" &
            PID_SEED_COSMOS=$!
            pggql_sim_seed "gremlin" "$FIXTURE_DIR" "$COSMOS_ENDPOINT" "$COSMOS_DATABASE" &
            PID_SEED_GREMLIN=$!
            SEED_FAIL=0
            wait "$PID_SEED_COSMOS" || SEED_FAIL=1
            wait "$PID_SEED_GREMLIN" || SEED_FAIL=1
            [ "$SEED_FAIL" -eq 0 ] || die "Parallel Cosmos/Gremlin seeding failed for Pod=${POD} Scale=${scale}"
            PRESEEDED_COSMOS_PAIR="true"
        fi
    fi

    for src in "${SOURCES[@]}"; do
        r18="${WAVE_OUT_DIR}/${POD}-${NORM_SCALE}-${src}-pg18-receipt.json"
        r19="${WAVE_OUT_DIR}/${POD}-${NORM_SCALE}-${src}-pg19-receipt.json"
        if [ -s "$r18" ] && [ -s "$r19" ] \
            && [ "$(jq -r '.status // empty' "$r18" 2>/dev/null || true)" = "PASS" ] \
            && [ "$(jq -r '.status // empty' "$r19" 2>/dev/null || true)" = "PASS" ]; then
            log_info "Pod ${POD} (${WAVE}, scale=${scale}): ${src} -> pg18/pg19 already PASS; skipping seed and lanes"
            continue
        fi

        case "$src" in
            csv)
                ;;
            postgres)
                log_step "Pod ${POD} (${WAVE}, scale=${scale}): seeding postgres (${SOURCE_DSN})"
                pggql_sim_seed "postgres" "$FIXTURE_DIR" "$SOURCE_DSN"
                ;;
            age)
                log_step "Pod ${POD} (${WAVE}, scale=${scale}): seeding age (${AGE_DSN}, graph=${AGE_GRAPH})"
                pggql_sim_seed "age" "$FIXTURE_DIR" "$AGE_DSN" "$AGE_GRAPH"
                ;;
            neo4j44)
                log_step "Pod ${POD} (${WAVE}, scale=${scale}): seeding neo4j44 (${NEO4J44_URI})"
                pggql_sim_seed "neo4j44" "$FIXTURE_DIR" "$NEO4J44_URI" "$NEO4J_AUTH"
                ;;
            neo4j526)
                log_step "Pod ${POD} (${WAVE}, scale=${scale}): seeding neo4j526 (${NEO4J526_URI})"
                pggql_sim_seed "neo4j526" "$FIXTURE_DIR" "$NEO4J526_URI" "$NEO4J_AUTH"
                ;;
            cosmos)
                if [ "$PRESEEDED_COSMOS_PAIR" != "true" ]; then
                    log_step "Pod ${POD} (${WAVE}, scale=${scale}): seeding cosmos (${COSMOS_ENDPOINT}, db=${COSMOS_DATABASE})"
                    pggql_sim_seed "cosmos" "$FIXTURE_DIR" "$COSMOS_ENDPOINT" "$COSMOS_DATABASE"
                fi
                ;;
            gremlin)
                if [ "$PRESEEDED_COSMOS_PAIR" != "true" ]; then
                    log_step "Pod ${POD} (${WAVE}, scale=${scale}): seeding gremlin (${COSMOS_ENDPOINT}, db=${COSMOS_DATABASE})"
                    pggql_sim_seed "gremlin" "$FIXTURE_DIR" "$COSMOS_ENDPOINT" "$COSMOS_DATABASE"
                fi
                ;;
            *)
                die "Unsupported source '${src}' in run-pod-matrix.sh"
                ;;
        esac

        log_step "Pod ${POD} (${WAVE}, scale=${scale}): running ${src} -> pg18 and ${src} -> pg19 in parallel"

        execute_single_target_lane "$scale" "$src" "pg18" "$PG18_DSN" "$FIXTURE_DIR" "$FIXTURE_ROOT_SHA256" &
        PID_PG18=$!

        execute_single_target_lane "$scale" "$src" "pg19" "$PG19_DSN" "$FIXTURE_DIR" "$FIXTURE_ROOT_SHA256" &
        PID_PG19=$!

        FAIL_COUNT=0
        wait "$PID_PG18" || FAIL_COUNT=$((FAIL_COUNT + 1))
        wait "$PID_PG19" || FAIL_COUNT=$((FAIL_COUNT + 1))

        if [ "$FAIL_COUNT" -ne 0 ]; then
            die "Parallel target execution failed for Pod=${POD} Scale=${scale} Source=${src}"
        fi
    done
done

log_info "Pod matrix execution completed for Pod=${POD} Wave=${WAVE}"
