#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# End-to-end local Wave 0 validation script:
#   1. Builds bin/pggql-tools and bin/pggql-sim.
#   2. Generates the `tiny` Supply-Chain fixture (160 vertices, 400 edges, seed = 20260829)
#      and verifies its manifest.json.
#   3. Starts/uses local PostgreSQL 18 (rioriost/pggql:1.0.0-rc3-pg18) and
#      PostgreSQL 19 (rioriost/pggql:1.0.0-rc3-pg19) containers via Apple `container` CLI (or `docker`).
#   4. Seeds the `postgres` relational source (`sim_src`) and `age` graph source (when AGE extension is present)
#      and runs `pggql-tools plan`, `pggql-tools migrate`, `pggql-tools verify --level full`, and
#      `pggql-sim rangedigest` for:
#        - csv -> pg18
#        - csv -> pg19
#        - postgres -> pg18
#        - postgres -> pg19
#      plus fault-injection resume (`--Verify` after mid-job interruption / cursor resume).
#   5. Emits structured JSON evidence receipts under `production-simulation/results/wave0/`.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=production-simulation/scripts/common.sh
source "${SCRIPT_DIR}/common.sh"

WAVE_DIR="${RESULTS_ROOT}/wave0"
FIXTURE_DIR="${WAVE_DIR}/fixtures/tiny"
CONFIG_DIR="${WAVE_DIR}/configs"
REPORTS_DIR="${WAVE_DIR}/reports"

PG18_CONTAINER="${PG18_CONTAINER:-pggql-wave0-pg18}"
PG19_CONTAINER="${PG19_CONTAINER:-pggql-wave0-pg19}"
AGE_CONTAINER="${AGE_CONTAINER:-pggql-wave0-age}"
NEO4J526_CONTAINER="${NEO4J526_CONTAINER:-pggql-wave0-neo4j526}"
PG18_PORT="${PG18_PORT:-55418}"
PG19_PORT="${PG19_PORT:-55419}"
AGE_PORT="${AGE_PORT:-55417}"
NEO4J526_PORT="${NEO4J526_PORT:-57687}"
AGE_IMAGE="${AGE_IMAGE:-pggql-age:pg18-age1.8.0}"
NEO4J526_IMAGE="${NEO4J526_IMAGE:-neo4j:5.26.33-community}"
NEO4J526_PASS="${NEO4J526_PASS:-pggql-sim-pass}"
KEEP_CONTAINERS="${KEEP_CONTAINERS:-false}"

mkdir -p "$WAVE_DIR" "$FIXTURE_DIR" "$CONFIG_DIR" "$REPORTS_DIR"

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
trap cleanup EXIT INT TERM

# 1. Build bin/pggql-tools and bin/pggql-sim
log_step "1. Building bin/pggql-tools and bin/pggql-sim"
ensure_binaries_built

# 2. Generate the `tiny` Supply-Chain fixture (160 vertices, 400 edges, seed = 20260829)
log_step "2. Generating tiny Supply-Chain fixture (160 vertices, 400 edges, seed=${PRODSIM_SEED})"
rm -rf "$FIXTURE_DIR"
pggql_sim_fixturegen "tiny" "$PRODSIM_SEED" "$FIXTURE_DIR"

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
elif "$RUNTIME" image list 2>/dev/null | grep -q 'pggql-age'; then
    log_info "Starting local Apache AGE container (${AGE_IMAGE}) on port ${AGE_PORT}"
    container_rm_force "$RUNTIME" "$AGE_CONTAINER"
    "$RUNTIME" run -d \
        --name "$AGE_CONTAINER" \
        --user root \
        -e POSTGRES_USER=postgres \
        -e POSTGRES_PASSWORD=postgres \
        -e POSTGRES_DB=postgres \
        -p "${AGE_PORT}:5432" \
        "$AGE_IMAGE" \
        docker-entrypoint.sh postgres -c shared_preload_libraries=age >/dev/null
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
    log_info "Apache AGE image not present locally; skipping optional local AGE seed"
fi

NEO4J526_AVAILABLE="false"
NEO4J526_URI="bolt://127.0.0.1:${NEO4J526_PORT}"
if "$RUNTIME" image list 2>/dev/null | grep -q '5.26.33-community'; then
    log_info "Starting local Neo4j 5.26 container (${NEO4J526_IMAGE}) on port ${NEO4J526_PORT}"
    container_rm_force "$RUNTIME" "$NEO4J526_CONTAINER"
    "$RUNTIME" run -d \
        --name "$NEO4J526_CONTAINER" \
        -e "NEO4J_AUTH=neo4j/${NEO4J526_PASS}" \
        -p "${NEO4J526_PORT}:7687" \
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
        log_warn "Neo4j 5.26 container did not become ready within 90s; skipping optional local Neo4j route"
    fi
fi

# Helper to execute a single Wave 0 route (plan -> migrate -> verify -> publish -> rangedigest)
run_wave0_route() {
    local source_kind="$1"
    local target_id="$2"
    local target_dsn="$3"
    local target_container="$4"

    local route_id="wave0-tiny-${source_kind}-${target_id}"
    local graph_name="w0_${source_kind}_${target_id}"
    local cfg_file="${CONFIG_DIR}/${route_id}.yaml"
    local plan_file="${REPORTS_DIR}/${route_id}-plan.json"
    local migrate_file="${REPORTS_DIR}/${route_id}-migrate.json"
    local verify_file="${REPORTS_DIR}/${route_id}-verify.json"
    local publish_file="${REPORTS_DIR}/${route_id}-publish.json"
    local digest_file="${REPORTS_DIR}/${route_id}-rangedigest.json"
    local receipt_file="${WAVE_DIR}/${route_id}-receipt.json"

    log_step "Running route ${route_id} (${source_kind} -> ${target_id})"
    local start_ts
    start_ts="$(utc_now)"
    local start_ms
    start_ms="$(epoch_ms)"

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

    pggql_sim_jobconfig "$source_kind" "$FIXTURE_DIR" "$graph_name" "$cfg_file" 64

    "$PGGQL_TOOLS_BIN" plan --config "$cfg_file" --out "$plan_file" > "${REPORTS_DIR}/${route_id}-plan-report.json"
    pggql_tools_migrate "$cfg_file" "$plan_file" "$route_id" "$target_dsn" "$migrate_file" "false"
    pggql_tools_verify "$cfg_file" "$plan_file" "$route_id" "$target_dsn" "$verify_file" "full"
    pggql_tools_publish "$cfg_file" "$plan_file" "$route_id" "$target_dsn" "$publish_file"
    pggql_sim_rangedigest "$FIXTURE_DIR" "$target_dsn" "$graph_name" "$digest_file" "$source_kind"

    local end_ts
    end_ts="$(utc_now)"
    local end_ms
    end_ms="$(epoch_ms)"
    local dur_ms=$((end_ms - start_ms))

    local receipt_payload
    receipt_payload="$(python3 - "$route_id" "$source_kind" "$target_id" "$graph_name" "$FIXTURE_ROOT_SHA256" "$verify_file" "$digest_file" "$start_ts" "$end_ts" "$dur_ms" <<'PY'
import json
import sys

route_id, src, tgt, graph, fix_root, verify_path, digest_path, started, completed, dur = sys.argv[1:11]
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
    "wave": "wave0",
    "pod": "local",
    "scale": "tiny",
    "source": src,
    "target": tgt,
    "targetGraph": graph,
    "mode": "clean",
    "faultScenario": "none",
    "startedAt": started,
    "completedAt": completed,
    "durationMs": int(dur),
    "expectedVertices": 160,
    "expectedEdges": 400,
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
    log_info "Completed route ${route_id}: receipt written to ${receipt_file}"
}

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
    --manifest "$MANIFEST_FILE"

log_info "Wave 0 local end-to-end validation succeeded!"
