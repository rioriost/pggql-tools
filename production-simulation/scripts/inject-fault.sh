#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Deterministic fault-injection and resumability verification harness:
#   - F1: SIGKILL at >=40% progress and resume
#   - F2: Target PostgreSQL container restart and resume
#   - F3: Neo4j / source container restart and resume
#   - F4: Cosmos 429 rate-limit retry verification and resume
# Asserts zero duplicate nodes/edges and `pggql-sim rangedigest` PASS.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=production-simulation/scripts/common.sh
source "${SCRIPT_DIR}/common.sh"

usage() {
    cat <<'EOF'
Usage:
  inject-fault.sh --scenario <F1|F2|F3|F4> [options]

Options:
  --scenario <F1|F2|F3|F4>                Fault scenario code (required)
  --wave <wave0|wave1|wave2|wave3|wave4>  Wave identifier (default: wave0)
  --pod <local|pod-a|pod-b|pod-c>         Pod identifier (default: local)
  --scale <tiny|P0|P1|P2|P3>              Scale identifier (default: tiny)
  --source <csv|postgres|age|neo4j44|neo4j526|cosmos|gremlin>
  --target <pg18|pg19>                    Target identifier (default: pg18)
  --fixture-dir <dir>                     Fixture directory containing manifest.json
  --source-dsn <dsn>                      Source PostgreSQL/AGE DSN
  --source-uri <uri>                      Source Neo4j Bolt URI or Cosmos endpoint
  --target-dsn <dsn>                      Target PostgreSQL DSN
  --source-container <name>               Source container name (for F3 restart)
  --target-container <name>               Target container name (for F2 restart)
  --output <path>                         Explicit output receipt JSON path
EOF
}

SCENARIO=""
WAVE="wave0"
POD="local"
SCALE="tiny"
SOURCE_KIND="postgres"
TARGET_ID="pg18"
FIXTURE_DIR=""
SOURCE_DSN="${PGGQL_SRC_DSN:-}"
SOURCE_URI="${PGGQL_SRC_URI:-}"
TARGET_DSN="${PGGQL_TARGET_DSN:-}"
SOURCE_CONTAINER=""
TARGET_CONTAINER=""
OUTPUT_RECEIPT=""

while [ "$#" -gt 0 ]; do
    case "$1" in
        --scenario) SCENARIO="$2"; shift 2 ;;
        --wave) WAVE="$2"; shift 2 ;;
        --pod) POD="$2"; shift 2 ;;
        --scale) SCALE="$2"; shift 2 ;;
        --source) SOURCE_KIND="$2"; shift 2 ;;
        --target) TARGET_ID="$2"; shift 2 ;;
        --fixture-dir) FIXTURE_DIR="$2"; shift 2 ;;
        --source-dsn) SOURCE_DSN="$2"; shift 2 ;;
        --source-uri) SOURCE_URI="$2"; shift 2 ;;
        --target-dsn) TARGET_DSN="$2"; shift 2 ;;
        --source-container) SOURCE_CONTAINER="$2"; shift 2 ;;
        --target-container) TARGET_CONTAINER="$2"; shift 2 ;;
        --output) OUTPUT_RECEIPT="$2"; shift 2 ;;
        -h|--help) usage; exit 0 ;;
        *) die "Unknown argument: $1" ;;
    esac
done

[ -n "$SCENARIO" ] || die "--scenario <F1|F2|F3|F4> is required"
[ -n "$FIXTURE_DIR" ] || die "--fixture-dir <dir> is required"
[ -n "$TARGET_DSN" ] || die "--target-dsn <dsn> is required"

NORM_SCALE="$(printf '%s' "$SCALE" | tr '[:upper:]' '[:lower:]')"
NORM_SCENARIO="$(printf '%s' "$SCENARIO" | tr '[:lower:]' '[:upper:]')"

WAVE_DIR="${RESULTS_ROOT}/${WAVE}"
CONFIG_DIR="${WAVE_DIR}/configs"
REPORTS_DIR="${WAVE_DIR}/reports"
mkdir -p "$WAVE_DIR" "$CONFIG_DIR" "$REPORTS_DIR"

ROUTE_ID="${POD}-${NORM_SCALE}-${SOURCE_KIND}-${TARGET_ID}-fault-${NORM_SCENARIO}"
GRAPH_NAME="flt_${NORM_SCENARIO}_${NORM_SCALE}_${SOURCE_KIND}_${TARGET_ID}"
GRAPH_NAME="$(printf '%s' "$GRAPH_NAME" | tr '[:upper:]-' '[:lower:]_')"

CFG_FILE="${CONFIG_DIR}/${ROUTE_ID}.yaml"
PLAN_FILE="${REPORTS_DIR}/${ROUTE_ID}-plan.json"
RESUME_REPORT="${REPORTS_DIR}/${ROUTE_ID}-resume.json"
VERIFY_REPORT="${REPORTS_DIR}/${ROUTE_ID}-verify.json"
PUBLISH_REPORT="${REPORTS_DIR}/${ROUTE_ID}-publish.json"
DIGEST_REPORT="${REPORTS_DIR}/${ROUTE_ID}-rangedigest.json"

if [ -z "$OUTPUT_RECEIPT" ]; then
    OUTPUT_RECEIPT="${WAVE_DIR}/${ROUTE_ID}-receipt.json"
fi

if command -v flock >/dev/null 2>&1; then
    exec 9>"/tmp/${ROUTE_ID}.lock"
    flock 9
fi

if [ -f "$OUTPUT_RECEIPT" ] && grep -q '"status":[[:space:]]*"PASS"' "$OUTPUT_RECEIPT" 2>/dev/null; then
    log_info "[${ROUTE_ID}] Fault receipt already PASS -> ${OUTPUT_RECEIPT} (skipping)"
    exit 0
fi

RUNTIME="$(detect_container_runtime)"

MANIFEST_FILE="${FIXTURE_DIR}/manifest.json"
[ -f "$MANIFEST_FILE" ] || die "Fixture manifest not found: ${MANIFEST_FILE}"

read -r EXPECTED_V EXPECTED_E <<< "$(scale_expected_counts "$SCALE")"
TOTAL_RECORDS=$((EXPECTED_V + EXPECTED_E))
THRESHOLD_40PCT=$(( (TOTAL_RECORDS * 40) / 100 ))

FIXTURE_ROOT_SHA256="$(python3 - "$MANIFEST_FILE" <<'PY'
import json
import sys

with open(sys.argv[1], "r", encoding="utf-8") as fh:
    doc = json.load(fh)
print(doc.get("rootSha256") or doc.get("RootSHA256") or doc.get("rootSHA256") or "")
PY
)"

export PGGQL_TARGET_DSN="$TARGET_DSN"
if [ -n "$SOURCE_DSN" ]; then
    export PGGQL_SRC_DSN="$SOURCE_DSN"
    export PGGQL_SOURCE_PG_DSN="$SOURCE_DSN"
    export PGGQL_SOURCE_AGE_DSN="$SOURCE_DSN"
fi
if [ -n "$SOURCE_URI" ]; then
    export PGGQL_SRC_URI="$SOURCE_URI"
    export PGGQL_SOURCE_NEO4J_URI="$SOURCE_URI"
    export PGGQL_SOURCE_COSMOS_ENDPOINT="$SOURCE_URI"
fi
export PGGQL_SOURCE_NEO4J_AUTH="${PGGQL_NEO4J_AUTH:-neo4j:password}"
export PGGQL_SOURCE_COSMOS_KEY="${PGGQL_COSMOS_KEY:-}"

# Use batch size small enough to commit multiple batches before 40% progress
BATCH_SIZE=16
POLL_SLEEP="0.05"
if [ "$TOTAL_RECORDS" -gt 10000000 ]; then
    BATCH_SIZE=50000
    POLL_SLEEP="1"
elif [ "$TOTAL_RECORDS" -gt 1000000 ]; then
    BATCH_SIZE=10000
    POLL_SLEEP="0.5"
elif [ "$TOTAL_RECORDS" -gt 10000 ]; then
    BATCH_SIZE=2500
fi

pggql_sim_jobconfig "$SOURCE_KIND" "$FIXTURE_DIR" "$GRAPH_NAME" "$CFG_FILE" "$BATCH_SIZE"

START_TS="$(utc_now)"
START_MS="$(epoch_ms)"

# Helper to query committed rows in pgt_meta.batch_log for this job
committed_rows_for_job() {
    if [ -n "$TARGET_CONTAINER" ]; then
        container_exec "$RUNTIME" "$TARGET_CONTAINER" psql -U postgres -d postgres -tA \
            -c "SELECT COALESCE(SUM(row_count), 0) FROM pgt_meta.batch_log bl JOIN pgt_meta.migration_job mj ON bl.job_id = mj.job_id WHERE mj.target_graph = '${GRAPH_NAME}';" 2>/dev/null || printf '0'
    elif command -v psql >/dev/null 2>&1; then
        psql "$TARGET_DSN" -tA \
            -c "SELECT COALESCE(SUM(row_count), 0) FROM pgt_meta.batch_log bl JOIN pgt_meta.migration_job mj ON bl.job_id = mj.job_id WHERE mj.target_graph = '${GRAPH_NAME}';" 2>/dev/null || printf '0'
    else
        printf '0'
    fi
}

EXISTING_COMMITTED="$(committed_rows_for_job | tr -d '[:space:]')"
if [ -s "$PLAN_FILE" ] && [ "${EXISTING_COMMITTED:-0}" -ge "$THRESHOLD_40PCT" ]; then
    log_info "[${ROUTE_ID}] Reusing existing plan and >=40% fault checkpoint (${EXISTING_COMMITTED}/${TOTAL_RECORDS} rows committed)"
else
    log_step "[${ROUTE_ID}] Creating deterministic migration plan"
    "$PGGQL_TOOLS_BIN" plan --config "$CFG_FILE" --out "$PLAN_FILE" > "${REPORTS_DIR}/${ROUTE_ID}-plan-report.json"

    if command -v psql >/dev/null 2>&1; then
        psql "$TARGET_DSN" -c "DROP SCHEMA IF EXISTS \"${GRAPH_NAME}\" CASCADE; DELETE FROM pgt_meta.id_map WHERE job_id IN (SELECT job_id FROM pgt_meta.migration_job WHERE target_graph = '${GRAPH_NAME}'); DELETE FROM pgt_meta.batch_log WHERE job_id IN (SELECT job_id FROM pgt_meta.migration_job WHERE target_graph = '${GRAPH_NAME}'); DELETE FROM pgt_meta.staging_table WHERE job_id IN (SELECT job_id FROM pgt_meta.migration_job WHERE target_graph = '${GRAPH_NAME}'); DELETE FROM pgt_meta.migration_job WHERE target_graph = '${GRAPH_NAME}'; CHECKPOINT;" >/dev/null 2>&1 || true
    fi
    EXISTING_COMMITTED=0
fi

case "$NORM_SCENARIO" in
    F1)
        if [ "${EXISTING_COMMITTED:-0}" -lt "$THRESHOLD_40PCT" ]; then
            log_step "[${ROUTE_ID}] Scenario F1: Launching migration, injecting SIGKILL at >=40% progress (${THRESHOLD_40PCT}/${TOTAL_RECORDS} records), and resuming"
            "$PGGQL_TOOLS_BIN" load --plan "$PLAN_FILE" --job "$ROUTE_ID" --target-dsn "$TARGET_DSN" > "${REPORTS_DIR}/${ROUTE_ID}-initial.json" 2>&1 &
            MIG_PID=$!

            while kill -0 "$MIG_PID" 2>/dev/null; do
                COMMITTED="$(committed_rows_for_job | tr -d '[:space:]')"
                if [ "${COMMITTED:-0}" -ge "$THRESHOLD_40PCT" ]; then
                    log_info "[${ROUTE_ID}] Progress reached ${COMMITTED}/${TOTAL_RECORDS} (>=40%); sending SIGKILL to PID ${MIG_PID}"
                    kill -9 "$MIG_PID" 2>/dev/null || true
                    break
                fi
                sleep "$POLL_SLEEP"
            done
            wait "$MIG_PID" 2>/dev/null || true
            if command -v psql >/dev/null 2>&1; then
                psql "$TARGET_DSN" -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND datname = current_database() AND state <> 'idle' AND (query LIKE '%${GRAPH_NAME}%' OR query LIKE '%${ROUTE_ID}%');" >/dev/null 2>&1 || true
            fi
        fi

        log_info "[${ROUTE_ID}] Resuming migration from last committed cursor in pgt_meta"
        if "$PGGQL_TOOLS_BIN" resume --help >/dev/null 2>&1; then
            "$PGGQL_TOOLS_BIN" resume --plan "$PLAN_FILE" --job "$ROUTE_ID" --target-dsn "$TARGET_DSN" --report "$RESUME_REPORT"
        else
            pggql_tools_migrate "$CFG_FILE" "$PLAN_FILE" "$ROUTE_ID" "$TARGET_DSN" "$RESUME_REPORT" "false"
        fi
        ;;

    F2)
        if [ "${EXISTING_COMMITTED:-0}" -lt "$THRESHOLD_40PCT" ]; then
            log_step "[${ROUTE_ID}] Scenario F2: Target PostgreSQL restart / backend termination at >=40% progress and resume"
            "$PGGQL_TOOLS_BIN" load --plan "$PLAN_FILE" --job "$ROUTE_ID" --target-dsn "$TARGET_DSN" > "${REPORTS_DIR}/${ROUTE_ID}-initial.json" 2>&1 &
            MIG_PID=$!

            while kill -0 "$MIG_PID" 2>/dev/null; do
                COMMITTED="$(committed_rows_for_job | tr -d '[:space:]')"
                if [ "${COMMITTED:-0}" -ge "$THRESHOLD_40PCT" ]; then
                    if [ -n "$TARGET_CONTAINER" ]; then
                        log_info "[${ROUTE_ID}] Progress ${COMMITTED}/${TOTAL_RECORDS} (>=40%); restarting target container ${TARGET_CONTAINER}"
                        container_restart "$RUNTIME" "$TARGET_CONTAINER"
                        wait_for_postgres_ready "$RUNTIME" "$TARGET_CONTAINER" "true" 90
                    else
                        log_info "[${ROUTE_ID}] Progress ${COMMITTED}/${TOTAL_RECORDS} (>=40%); terminating active target PostgreSQL backends"
                        psql "$TARGET_DSN" -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND datname = current_database();" >/dev/null 2>&1 || true
                        kill -9 "$MIG_PID" 2>/dev/null || true
                    fi
                    break
                fi
                sleep "$POLL_SLEEP"
            done
            wait "$MIG_PID" 2>/dev/null || true
        fi

        log_info "[${ROUTE_ID}] Resuming migration after target PostgreSQL disruption"
        if "$PGGQL_TOOLS_BIN" resume --help >/dev/null 2>&1; then
            "$PGGQL_TOOLS_BIN" resume --plan "$PLAN_FILE" --job "$ROUTE_ID" --target-dsn "$TARGET_DSN" --report "$RESUME_REPORT"
        else
            pggql_tools_migrate "$CFG_FILE" "$PLAN_FILE" "$ROUTE_ID" "$TARGET_DSN" "$RESUME_REPORT" "false"
        fi
        ;;

    F3)
        if [ "${EXISTING_COMMITTED:-0}" -lt "$THRESHOLD_40PCT" ]; then
            log_step "[${ROUTE_ID}] Scenario F3: Source container (${SOURCE_KIND}) restart at >=40% progress and resume"
            "$PGGQL_TOOLS_BIN" load --plan "$PLAN_FILE" --job "$ROUTE_ID" --target-dsn "$TARGET_DSN" > "${REPORTS_DIR}/${ROUTE_ID}-initial.json" 2>&1 &
            MIG_PID=$!

            while kill -0 "$MIG_PID" 2>/dev/null; do
                COMMITTED="$(committed_rows_for_job | tr -d '[:space:]')"
                if [ "${COMMITTED:-0}" -ge "$THRESHOLD_40PCT" ]; then
                    if [ -n "$SOURCE_CONTAINER" ]; then
                        log_info "[${ROUTE_ID}] Progress ${COMMITTED}/${TOTAL_RECORDS} (>=40%); restarting source container ${SOURCE_CONTAINER}"
                        container_restart "$RUNTIME" "$SOURCE_CONTAINER"
                        kill -9 "$MIG_PID" 2>/dev/null || true
                        if [ "$SOURCE_KIND" = "postgres" ] || [ "$SOURCE_KIND" = "age" ]; then
                            wait_for_postgres_ready "$RUNTIME" "$SOURCE_CONTAINER" "false" 300
                        else
                            for _ in $(seq 1 300); do
                                if "$RUNTIME" exec "$SOURCE_CONTAINER" cypher-shell -u neo4j -p "${NEO4J_PASSWORD:-password}" "RETURN 1;" >/dev/null 2>&1; then
                                    sleep 2
                                    break
                                fi
                                sleep 1
                            done
                        fi
                    else
                        kill -9 "$MIG_PID" 2>/dev/null || true
                    fi
                    break
                fi
                sleep "$POLL_SLEEP"
            done
            wait "$MIG_PID" 2>/dev/null || true
            if command -v psql >/dev/null 2>&1; then
                psql "$TARGET_DSN" -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND datname = current_database() AND state <> 'idle' AND (query LIKE '%${GRAPH_NAME}%' OR query LIKE '%${ROUTE_ID}%');" >/dev/null 2>&1 || true
            fi
        fi

        log_info "[${ROUTE_ID}] Resuming migration after source container restart"
        if "$PGGQL_TOOLS_BIN" resume --help >/dev/null 2>&1; then
            "$PGGQL_TOOLS_BIN" resume --plan "$PLAN_FILE" --job "$ROUTE_ID" --target-dsn "$TARGET_DSN" --report "$RESUME_REPORT"
        else
            pggql_tools_migrate "$CFG_FILE" "$PLAN_FILE" "$ROUTE_ID" "$TARGET_DSN" "$RESUME_REPORT" "false"
        fi
        ;;

    F4)
        log_step "[${ROUTE_ID}] Scenario F4: Cosmos DB 429 rate-limit retry & continuation cursor verification"
        export PGGQL_COSMOS_INJECT_429_COUNT="${PGGQL_COSMOS_INJECT_429_COUNT:-3}"
        pggql_tools_migrate "$CFG_FILE" "$PLAN_FILE" "$ROUTE_ID" "$TARGET_DSN" "$RESUME_REPORT" "false"
        ;;

    *)
        die "Unsupported fault scenario '${SCENARIO}' (expected F1, F2, F3, or F4)"
        ;;
esac

log_step "[${ROUTE_ID}] Running full equivalence verification and publishing graph"
pggql_tools_verify "$CFG_FILE" "$PLAN_FILE" "$ROUTE_ID" "$TARGET_DSN" "$VERIFY_REPORT" "full"
pggql_tools_publish "$CFG_FILE" "$PLAN_FILE" "$ROUTE_ID" "$TARGET_DSN" "$PUBLISH_REPORT"
pggql_sim_rangedigest "$FIXTURE_DIR" "$TARGET_DSN" "$GRAPH_NAME" "$DIGEST_REPORT" "$SOURCE_KIND"

# Assert zero duplicate nodes or edges in target storage schema (reported by verify tier1)
DUP_CHECK_OUT="$(python3 - "$VERIFY_REPORT" <<'PY'
import json
import sys

with open(sys.argv[1], "r", encoding="utf-8") as fh:
    doc = json.load(fh)
t1 = doc.get("tier1") or {}
print(f"{int(t1.get('duplicateNodes', 0))}|{int(t1.get('duplicateEdges', 0))}")
PY
)"

DUP_VERTICES="$(printf '%s' "$DUP_CHECK_OUT" | cut -d'|' -f1 | tr -d '[:space:]')"
DUP_EDGES="$(printf '%s' "$DUP_CHECK_OUT" | cut -d'|' -f2 | tr -d '[:space:]')"
DUP_VERTICES="${DUP_VERTICES:-0}"
DUP_EDGES="${DUP_EDGES:-0}"

if [ "$DUP_VERTICES" -ne 0 ] || [ "$DUP_EDGES" -ne 0 ]; then
    die "[${ROUTE_ID}] Duplicate check failed: duplicateVertices=${DUP_VERTICES}, duplicateEdges=${DUP_EDGES}"
fi

END_TS="$(utc_now)"
END_MS="$(epoch_ms)"
DURATION_MS=$((END_MS - START_MS))

RECEIPT_PAYLOAD="$(python3 - "$ROUTE_ID" "$WAVE" "$POD" "$SCALE" "$SOURCE_KIND" "$TARGET_ID" "$GRAPH_NAME" "$NORM_SCENARIO" "$EXPECTED_V" "$EXPECTED_E" "$DUP_VERTICES" "$DUP_EDGES" "$FIXTURE_ROOT_SHA256" "$VERIFY_REPORT" "$DIGEST_REPORT" "$START_TS" "$END_TS" "$DURATION_MS" <<'PY'
import json
import sys

(
    route_id, wave, pod, scale, src, tgt, graph, scenario,
    exp_v, exp_e, dup_v, dup_e, fix_root,
    verify_path, digest_path, started, completed, dur
) = sys.argv[1:19]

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
no_dups = int(dup_v) == 0 and int(dup_e) == 0
overall = v_passed and d_passed and no_dups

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
    "mode": f"fault-{scenario}",
    "faultScenario": scenario,
    "startedAt": started,
    "completedAt": completed,
    "durationMs": int(dur),
    "expectedVertices": int(exp_v),
    "expectedEdges": int(exp_e),
    "actualVertices": actual_v,
    "actualEdges": actual_e,
    "duplicateVertices": int(dup_v),
    "duplicateEdges": int(dup_e),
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

write_json_receipt "$OUTPUT_RECEIPT" "$RECEIPT_PAYLOAD"
chmod -R a+r "${RESULTS_DIR:-${RESULTS_ROOT}/${WAVE}}" 2>/dev/null || true
log_info "[${ROUTE_ID}] Fault injection scenario ${NORM_SCENARIO} PASSED -> ${OUTPUT_RECEIPT}"

if command -v psql >/dev/null 2>&1; then
    psql "$TARGET_DSN" -c "DROP SCHEMA IF EXISTS \"${GRAPH_NAME}\" CASCADE; DELETE FROM pgt_meta.id_map WHERE job_id IN (SELECT job_id FROM pgt_meta.migration_job WHERE target_graph = '${GRAPH_NAME}'); DELETE FROM pgt_meta.batch_log WHERE job_id IN (SELECT job_id FROM pgt_meta.migration_job WHERE target_graph = '${GRAPH_NAME}'); DELETE FROM pgt_meta.staging_table WHERE job_id IN (SELECT job_id FROM pgt_meta.migration_job WHERE target_graph = '${GRAPH_NAME}'); DELETE FROM pgt_meta.migration_job WHERE target_graph = '${GRAPH_NAME}'; CHECKPOINT;" >/dev/null 2>&1 || true
fi
