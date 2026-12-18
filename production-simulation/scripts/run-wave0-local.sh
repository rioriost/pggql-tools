#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Local Wave 0. Four sources × two targets and one real SIGKILL recovery.
# Use fresh disposable containers and a new private run directory.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=production-simulation/scripts/common.sh
AGE_IMAGE="${AGE_IMAGE:-pggql-age:pg18-age1.8.0}"
NEO4J526_IMAGE="${NEO4J526_IMAGE:-neo4j:5.26.33-community}"
source "${SCRIPT_DIR}/common.sh"

start_run
WAVE_DIR="${RUN_ROOT}/wave0"
mkdir -p "$RUN_ROOT"
mkdir "$WAVE_DIR"
FIXTURE_DIR="${WAVE_DIR}/fixtures/tiny"

PG18_CONTAINER="${PG18_CONTAINER:-pggql-${PRODSIM_RUN_ID}-pg18}"
PG19_CONTAINER="${PG19_CONTAINER:-pggql-${PRODSIM_RUN_ID}-pg19}"
AGE_CONTAINER="${AGE_CONTAINER:-pggql-${PRODSIM_RUN_ID}-age}"
NEO4J526_CONTAINER="${NEO4J526_CONTAINER:-pggql-${PRODSIM_RUN_ID}-neo4j526}"
PG18_PORT="${PG18_PORT:-55418}"
PG19_PORT="${PG19_PORT:-55419}"
AGE_PORT="${AGE_PORT:-55417}"
NEO4J526_PORT="${NEO4J526_PORT:-57687}"
AGE_IMAGE="${AGE_IMAGE:-pggql-age:pg18-age1.8.0}"
NEO4J526_IMAGE="${NEO4J526_IMAGE:-neo4j:5.26.33-community}"
NEO4J526_PASS="${NEO4J526_PASS:-pggql-sim-pass}"
KEEP_CONTAINERS="${KEEP_CONTAINERS:-false}"

mkdir -p "$FIXTURE_DIR"

RUNTIME="$(detect_container_runtime)"
log_info "Detected container runtime: ${RUNTIME}"

cleanup() {
    if [ "$KEEP_CONTAINERS" != "true" ]; then
        log_info "Cleaning up local Wave 0 containers (${PG18_CONTAINER}, ${PG19_CONTAINER}, ${AGE_CONTAINER}, ${NEO4J526_CONTAINER})"
        container_rm_force "$RUNTIME" "$PG18_CONTAINER"
        container_rm_force "$RUNTIME" "$PG19_CONTAINER"
        container_rm_force "$RUNTIME" "$AGE_CONTAINER"
        container_rm_force "$RUNTIME" "$NEO4J526_CONTAINER"
    fi
}
for name in "$PG18_CONTAINER" "$PG19_CONTAINER" "$AGE_CONTAINER" "$NEO4J526_CONTAINER"; do
    if "$RUNTIME" inspect "$name" >/dev/null 2>&1; then die "Container already exists: $name"; fi
done
trap cleanup EXIT INT TERM

# 1. Build bin/pggql-tools and bin/pggql-sim
log_step "1. Building bin/pggql-tools and bin/pggql-sim"
ensure_binaries_built

# 2. Generate the `tiny` Supply-Chain fixture (160 vertices, 400 edges, seed = 20260829)
log_step "2. Generating tiny Supply-Chain fixture (160 vertices, 400 edges, seed=${PRODSIM_SEED})"
started="$(epoch_ms)"
pggql_sim_fixturegen "tiny" "$PRODSIM_SEED" "$FIXTURE_DIR"

export PRODSIM_FIXTURE_MS=$(( $(epoch_ms) - started ))
MANIFEST_FILE="${FIXTURE_DIR}/manifest.json"
[ -f "$MANIFEST_FILE" ] || die "Expected fixture manifest not found at ${MANIFEST_FILE}"

if "$PGGQL_SIM_BIN" verify-fixture --help >/dev/null 2>&1; then
    "$PGGQL_SIM_BIN" verify-fixture --manifest "$MANIFEST_FILE"
fi

FIXTURE_ROOT_SHA256="$(python3 - "$MANIFEST_FILE" <<'PY'
import json
import sys

with open(sys.argv[1], "r", encoding="utf-8") as fh:
    doc = json.load(fh)

seed = int(doc.get("seed") or doc.get("Seed") or 0)
plan = doc.get("plan") or doc.get("Plan") or doc
v_total = int(plan.get("vertexTotal") or plan.get("VertexTotal") or plan.get("vertices") or 0)
e_total = int(plan.get("edgeTotal") or plan.get("EdgeTotal") or plan.get("edges") or 0)
root_sha = (
    doc.get("rootSha256")
    or doc.get("RootSHA256")
    or doc.get("rootSHA256")
    or ""
)

if seed != 20260829:
    raise SystemExit(f"manifest seed mismatch: expected 20260829, got {seed}")
if v_total != 160 or e_total != 400:
    raise SystemExit(f"manifest count mismatch: expected 160 vertices / 400 edges, got {v_total} / {e_total}")
if not root_sha:
    raise SystemExit("manifest rootSha256 is empty")
print(root_sha)
PY
)"
log_info "Verified tiny fixture manifest.json: 160 vertices, 400 edges, seed=20260829, RootSHA256=${FIXTURE_ROOT_SHA256}"

# 3. Start local PostgreSQL 18 and PostgreSQL 19 containers
log_step "3. Starting local PostgreSQL 18 (${PGGQL_PG18_IMAGE}) and PostgreSQL 19 (${PGGQL_PG19_IMAGE}) containers"
start_postgres_container "$RUNTIME" "$PG18_CONTAINER" "$PGGQL_PG18_IMAGE" "$PG18_PORT"
start_postgres_container "$RUNTIME" "$PG19_CONTAINER" "$PGGQL_PG19_IMAGE" "$PG19_PORT"

wait_for_postgres_ready "$RUNTIME" "$PG18_CONTAINER" "true" 90
wait_for_postgres_ready "$RUNTIME" "$PG19_CONTAINER" "true" 90

PG18_DSN="postgres://postgres:postgres@127.0.0.1:${PG18_PORT}/postgres?sslmode=disable"
PG19_DSN="postgres://postgres:postgres@127.0.0.1:${PG19_PORT}/postgres?sslmode=disable"
SIM_SRC_DSN="postgres://postgres:postgres@127.0.0.1:${PG18_PORT}/sim_src?sslmode=disable"

# 4. Seed the `postgres` relational source (`sim_src`) and optional `age` graph source
log_step "4. Seeding postgres relational source (sim_src) and checking optional Apache AGE extension"
container_exec "$RUNTIME" "$PG18_CONTAINER" psql -U postgres -d postgres -v ON_ERROR_STOP=1 \
    -c "DROP DATABASE IF EXISTS sim_src;" \
    -c "CREATE DATABASE sim_src;" >/dev/null
pggql_sim_seed "postgres" "$FIXTURE_DIR" "$SIM_SRC_DSN"

AGE_AVAILABLE="false"
AGE_SRC_DSN="$SIM_SRC_DSN"
if container_exec "$RUNTIME" "$PG18_CONTAINER" psql -U postgres -d sim_src -v ON_ERROR_STOP=1 \
    -c "CREATE EXTENSION IF NOT EXISTS age;" >/dev/null 2>&1; then
    AGE_AVAILABLE="true"
    log_info "Apache AGE extension detected in ${PGGQL_PG18_IMAGE}; seeding age graph source"
    pggql_sim_seed "age" "$FIXTURE_DIR" "$AGE_SRC_DSN" "sim_age_graph"
elif [ -n "$AGE_IMAGE" ]; then
    log_info "Starting local Apache AGE container (${AGE_IMAGE}) on port ${AGE_PORT}"
    container_rm_force "$RUNTIME" "$AGE_CONTAINER"
    "$RUNTIME" run -d \
        --name "$AGE_CONTAINER" \
        --user root \
        -e POSTGRES_USER=postgres \
        -e POSTGRES_PASSWORD=postgres \
        -e POSTGRES_DB=postgres \
        -p "127.0.0.1:${AGE_PORT}:5432" \
        "$AGE_IMAGE" \
        docker-entrypoint.sh postgres -c wal_compression=zstd -c shared_preload_libraries=age >/dev/null
    wait_for_postgres_ready "$RUNTIME" "$AGE_CONTAINER" "false" 90
    container_exec "$RUNTIME" "$AGE_CONTAINER" psql -U postgres -d postgres -v ON_ERROR_STOP=1 \
        -c "DROP DATABASE IF EXISTS sim_age;" \
        -c "CREATE DATABASE sim_age;" >/dev/null
    AGE_SRC_DSN="postgres://postgres:postgres@127.0.0.1:${AGE_PORT}/sim_age?sslmode=disable"
    if container_exec "$RUNTIME" "$AGE_CONTAINER" psql -U postgres -d sim_age -v ON_ERROR_STOP=1 \
        -c "CREATE EXTENSION IF NOT EXISTS age;" >/dev/null 2>&1; then
        AGE_AVAILABLE="true"
        log_info "Seeding Apache AGE graph source (sim_age_graph) in ${AGE_CONTAINER}"
        pggql_sim_seed "age" "$FIXTURE_DIR" "$AGE_SRC_DSN" "sim_age_graph"
    fi
else
    log_info "Apache AGE image not present locally; cannot run required local AGE seed"
fi

NEO4J526_AVAILABLE="false"
NEO4J526_URI="bolt://127.0.0.1:${NEO4J526_PORT}"
if [ -n "$NEO4J526_IMAGE" ]; then
    log_info "Starting local Neo4j 5.26 container (${NEO4J526_IMAGE}) on port ${NEO4J526_PORT}"
    container_rm_force "$RUNTIME" "$NEO4J526_CONTAINER"
    "$RUNTIME" run -d \
        --name "$NEO4J526_CONTAINER" \
        -e "NEO4J_AUTH=neo4j/${NEO4J526_PASS}" \
        -p "127.0.0.1:${NEO4J526_PORT}:7687" \
        "$NEO4J526_IMAGE" >/dev/null
    neo4j_elapsed=0
    while [ "$neo4j_elapsed" -lt 90 ]; do
        if container_exec "$RUNTIME" "$NEO4J526_CONTAINER" cypher-shell -u neo4j -p "$NEO4J526_PASS" "RETURN 1;" >/dev/null 2>&1; then
            NEO4J526_AVAILABLE="true"
            break
        fi
        sleep 2
        neo4j_elapsed=$((neo4j_elapsed + 2))
    done
    if [ "$NEO4J526_AVAILABLE" = "true" ]; then
        log_info "Seeding Neo4j 5.26 source in ${NEO4J526_CONTAINER}"
        pggql_sim_seed "neo4j526" "$FIXTURE_DIR" "$NEO4J526_URI" "neo4j:${NEO4J526_PASS}"
    else
        log_warn "Neo4j 5.26 container did not become ready within 90s; cannot run required local Neo4j route"
    fi
fi

# Helper to execute a single Wave 0 route (plan -> migrate -> verify -> publish -> rangedigest)
run_wave0_route() {
    local source_kind="$1"
    local target_id="$2"
    local target_dsn="$3"
    case "$source_kind" in
        age)
            export PGGQL_SRC_DSN="$AGE_SRC_DSN"
            ;;
        neo4j526|neo4j44|neo4j)
            export PGGQL_SRC_URI="$NEO4J526_URI"
            export PGGQL_SRC_AUTH="neo4j:${NEO4J526_PASS}"
            ;;
        *)
            export PGGQL_SRC_DSN="$SIM_SRC_DSN"
            ;;
    esac
    export PGGQL_TARGET_DSN="$target_dsn"
    python3 "$SCRIPT_DIR/route.py" --wave wave0 --pod local --scale tiny --source "$source_kind" \
        --target "$target_id" --fixture "$FIXTURE_DIR"
}

[ "$AGE_AVAILABLE" = true ] && [ "$NEO4J526_AVAILABLE" = true ] || die "Wave 0 requires AGE and Neo4j 5.26"
run_wave0_route "csv" "pg18" "$PG18_DSN" "$PG18_CONTAINER"
run_wave0_route "csv" "pg19" "$PG19_DSN" "$PG19_CONTAINER"
run_wave0_route "postgres" "pg18" "$PG18_DSN" "$PG18_CONTAINER"
run_wave0_route "postgres" "pg19" "$PG19_DSN" "$PG19_CONTAINER"

if [ "$AGE_AVAILABLE" = "true" ]; then
    run_wave0_route "age" "pg18" "$PG18_DSN" "$PG18_CONTAINER"
    run_wave0_route "age" "pg19" "$PG19_DSN" "$PG19_CONTAINER"
fi

if [ "$NEO4J526_AVAILABLE" = "true" ]; then
    run_wave0_route "neo4j526" "pg18" "$PG18_DSN" "$PG18_CONTAINER"
    run_wave0_route "neo4j526" "pg19" "$PG19_DSN" "$PG19_CONTAINER"
fi

# Fault-injection resume validation (--Verify after mid-job interruption / cursor resume)
log_step "Running Wave 0 fault-injection resume validation (F1 mid-job interruption + resume --Verify)"
"${SCRIPT_DIR}/inject-fault.sh" \
    --scenario F1 \
    --wave wave0 \
    --pod local \
    --scale tiny \
    --source postgres \
    --target pg18 \
    --fixture-dir "$FIXTURE_DIR" \
    --source-dsn "$SIM_SRC_DSN" \
    --target-dsn "$PG18_DSN" \
    --target-container "$PG18_CONTAINER"

# 5. Aggregate and verify all Wave 0 JSON evidence receipts
log_step "5. Aggregating and verifying Wave 0 evidence receipts"
"${SCRIPT_DIR}/collect-evidence.sh" \
    --wave wave0 \
    --results-dir "$WAVE_DIR" \
    --manifest "$MANIFEST_FILE" \
    --output-md "$WAVE_DIR/SUMMARY.md" --output-json "$WAVE_DIR/SUMMARY.json"

log_info "Wave 0 local end-to-end validation succeeded!"
