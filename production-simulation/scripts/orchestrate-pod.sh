#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# End-to-end orchestrator for a single Azure Pod (pod-a, pod-b, or pod-c):
#   1. Uploads prebuilt linux/amd64 binaries and scripts to all 3 VMs in parallel.
#   2. Bootstraps source-vm, target-pg18-vm, and target-pg19-vm in parallel.
#   3. Executes run-pod-matrix.sh on source-vm against target-pg18-vm and target-pg19-vm.
#   4. Executes the Pod's fault-injection scenarios via inject-fault.sh.
#   5. Syncs all JSON receipts, configs, and reports back to local production-simulation/results/<wave>/.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=production-simulation/scripts/common.sh
source "${SCRIPT_DIR}/common.sh"

POD=""
WAVE="wave1"
SCALES_OVERRIDE=""
SSH_KEY_PATH="${REPO_ROOT}/production-simulation/results/.work/ssh/id_ed25519"
ADMIN_USER="azureuser"
SKIP_BOOTSTRAP="false"
SKIP_FAULT="false"

while [ "$#" -gt 0 ]; do
    case "$1" in
        --pod) POD="$2"; shift 2 ;;
        --wave) WAVE="$2"; shift 2 ;;
        --scales|--scale) SCALES_OVERRIDE="$2"; shift 2 ;;
        --ssh-key) SSH_KEY_PATH="$2"; shift 2 ;;
        --skip-bootstrap) SKIP_BOOTSTRAP="true"; shift 1 ;;
        --skip-fault) SKIP_FAULT="true"; shift 1 ;;
        *) die "Unknown argument: $1" ;;
    esac
done

[ -n "$POD" ] || die "--pod <pod-a|pod-b|pod-c> is required"

DEPLOY_RECEIPT="${RESULTS_ROOT}/${WAVE}/${POD}-deployment.json"
[ -f "$DEPLOY_RECEIPT" ] || die "Deployment receipt not found: ${DEPLOY_RECEIPT}"
[ -f "$SSH_KEY_PATH" ] || die "SSH private key not found: ${SSH_KEY_PATH}"

LINUX_TOOLS_BIN="${REPO_ROOT}/bin/linux-amd64/pggql-tools"
LINUX_SIM_BIN="${REPO_ROOT}/bin/linux-amd64/pggql-sim"
if [ ! -x "$LINUX_TOOLS_BIN" ] || [ ! -x "$LINUX_SIM_BIN" ]; then
    log_step "Cross-compiling linux/amd64 binaries"
    mkdir -p "${REPO_ROOT}/bin/linux-amd64"
    (cd "$REPO_ROOT" && GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -o "$LINUX_TOOLS_BIN" ./cmd/pggql-tools)
    (cd "$REPO_ROOT" && GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -o "$LINUX_SIM_BIN" ./cmd/pggql-sim)
fi

read -r SRC_PUB_IP SRC_PRIV_IP PG18_PUB_IP PG18_PRIV_IP PG19_PUB_IP PG19_PRIV_IP COSMOS_ENDPOINT COSMOS_DB <<< "$(
    python3 - "$DEPLOY_RECEIPT" <<'PY'
import json
import sys

with open(sys.argv[1], "r", encoding="utf-8") as fh:
    doc = json.load(fh)

src = doc.get("sourceVm", {})
pg18 = doc.get("targetPg18Vm", {})
pg19 = doc.get("targetPg19Vm", {})
cosmos = doc.get("cosmos", {})
print(
    src.get("publicIp", ""),
    src.get("privateIp", ""),
    pg18.get("publicIp", ""),
    pg18.get("privateIp", ""),
    pg19.get("publicIp", ""),
    pg19.get("privateIp", ""),
    cosmos.get("endpoint", "") or "none",
    cosmos.get("databaseName", "") or "sim_cosmos_db",
)
PY
)"

if [ "$COSMOS_ENDPOINT" = "none" ]; then
    COSMOS_ENDPOINT=""
fi

SSH_OPTS=(
    -i "$SSH_KEY_PATH"
    -o StrictHostKeyChecking=no
    -o UserKnownHostsFile=/dev/null
    -o ConnectTimeout=15
    -o ServerAliveInterval=30
    -o LogLevel=ERROR
)
if [ -n "${PGGQL_SSH_BIND_ADDRESS:-}" ]; then
    SSH_OPTS+=(-o "BindAddress=${PGGQL_SSH_BIND_ADDRESS}")
elif command -v ipconfig >/dev/null 2>&1; then
    EN0_IP="$(ipconfig getifaddr en0 2>/dev/null || true)"
    if [ -n "$EN0_IP" ]; then
        SSH_OPTS+=(-o "BindAddress=${EN0_IP}")
    fi
fi

wait_for_ssh() {
    local host="$1"
    local label="$2"
    for _ in $(seq 1 60); do
        if ssh "${SSH_OPTS[@]}" "${ADMIN_USER}@${host}" "true" >/dev/null 2>&1; then
            log_info "[${POD}] SSH ready on ${label} (${host})"
            return 0
        fi
        sleep 2
    done
    die "[${POD}] Timed out waiting for SSH on ${label} (${host})"
}

upload_and_bootstrap_vm() {
    local host="$1"
    local role="$2"
    shift 2
    local svc_args=("$@")

    wait_for_ssh "$host" "$role"
    ssh "${SSH_OPTS[@]}" "${ADMIN_USER}@${host}" "mkdir -p ~/pggql-sim/bin ~/pggql-sim/production-simulation/scripts ~/pggql-sim/production-simulation/results/${WAVE}"
    scp "${SSH_OPTS[@]}" "$LINUX_TOOLS_BIN" "$LINUX_SIM_BIN" "${ADMIN_USER}@${host}:~/pggql-sim/bin/" >/dev/null
    scp "${SSH_OPTS[@]}" "${PRODSIM_DIR}/scripts/"*.sh "${ADMIN_USER}@${host}:~/pggql-sim/production-simulation/scripts/" >/dev/null
    ssh "${SSH_OPTS[@]}" "${ADMIN_USER}@${host}" "chmod +x ~/pggql-sim/bin/* ~/pggql-sim/production-simulation/scripts/*.sh && sudo ~/pggql-sim/production-simulation/scripts/bootstrap-vm.sh --role ${role} ${svc_args[*]}"
}

if [ "$SKIP_BOOTSTRAP" != "true" ]; then
    log_step "[${POD}] Bootstrapping source-vm (${SRC_PUB_IP}), target-pg18-vm (${PG18_PUB_IP}), and target-pg19-vm (${PG19_PUB_IP}) in parallel"

    case "$POD" in
        pod-a) SRC_SVC_ARGS=(--service neo4j44 --service neo4j526) ;;
        pod-b) SRC_SVC_ARGS=(--service postgres --service age) ;;
        pod-c) SRC_SVC_ARGS=(--service none) ;;
        *) die "Unknown pod ${POD}" ;;
    esac

    upload_and_bootstrap_vm "$SRC_PUB_IP" "source" "${SRC_SVC_ARGS[@]}" > "${WORK_ROOT}/${POD}-bootstrap-source.log" 2>&1 &
    PID_BOOT_SRC=$!
    upload_and_bootstrap_vm "$PG18_PUB_IP" "target-pg18" --service pg18 > "${WORK_ROOT}/${POD}-bootstrap-pg18.log" 2>&1 &
    PID_BOOT_18=$!
    upload_and_bootstrap_vm "$PG19_PUB_IP" "target-pg19" --service pg19 > "${WORK_ROOT}/${POD}-bootstrap-pg19.log" 2>&1 &
    PID_BOOT_19=$!

    BOOT_FAIL=0
    wait "$PID_BOOT_SRC" || { log_error "[${POD}] source-vm bootstrap failed:"; tail -n 40 "${WORK_ROOT}/${POD}-bootstrap-source.log" >&2; BOOT_FAIL=1; }
    wait "$PID_BOOT_18"  || { log_error "[${POD}] target-pg18-vm bootstrap failed:"; tail -n 40 "${WORK_ROOT}/${POD}-bootstrap-pg18.log" >&2; BOOT_FAIL=1; }
    wait "$PID_BOOT_19"  || { log_error "[${POD}] target-pg19-vm bootstrap failed:"; tail -n 40 "${WORK_ROOT}/${POD}-bootstrap-pg19.log" >&2; BOOT_FAIL=1; }
    [ "$BOOT_FAIL" -eq 0 ] || die "[${POD}] VM bootstrap failed"
    log_info "[${POD}] All 3 VMs bootstrapped successfully"
else
    log_step "[${POD}] Syncing latest binaries and scripts to source-vm (${SRC_PUB_IP})"
    ssh "${SSH_OPTS[@]}" "${ADMIN_USER}@${SRC_PUB_IP}" "mkdir -p ~/pggql-sim/bin ~/pggql-sim/production-simulation/scripts ~/pggql-sim/production-simulation/results/${WAVE}"
    scp "${SSH_OPTS[@]}" "$LINUX_TOOLS_BIN" "$LINUX_SIM_BIN" "${ADMIN_USER}@${SRC_PUB_IP}:~/pggql-sim/bin/" >/dev/null
    scp "${SSH_OPTS[@]}" "${PRODSIM_DIR}/scripts/"*.sh "${ADMIN_USER}@${SRC_PUB_IP}:~/pggql-sim/production-simulation/scripts/" >/dev/null
    ssh "${SSH_OPTS[@]}" "${ADMIN_USER}@${SRC_PUB_IP}" "chmod +x ~/pggql-sim/bin/* ~/pggql-sim/production-simulation/scripts/*.sh"
fi

PG18_REMOTE_DSN="postgres://postgres:postgres@${PG18_PRIV_IP}:5432/postgres?sslmode=disable"
PG19_REMOTE_DSN="postgres://postgres:postgres@${PG19_PRIV_IP}:5432/postgres?sslmode=disable"
SRC_PG_DSN="postgres://postgres:postgres@127.0.0.1:5432/sim_src?sslmode=disable"
SRC_AGE_DSN="postgres://postgres:postgres@127.0.0.1:5433/sim_age?sslmode=disable"

MATRIX_EXTRA_ARGS=()
if [ -n "$SCALES_OVERRIDE" ]; then
    MATRIX_EXTRA_ARGS+=(--scales "$SCALES_OVERRIDE")
fi
if [ -n "$COSMOS_ENDPOINT" ]; then
    MATRIX_EXTRA_ARGS+=(--cosmos-endpoint "$COSMOS_ENDPOINT" --cosmos-database "$COSMOS_DB")
fi

log_step "[${POD}] Running clean matrix on source-vm (${SRC_PUB_IP}) for wave=${WAVE}"
ssh "${SSH_OPTS[@]}" "${ADMIN_USER}@${SRC_PUB_IP}" "sudo -E bash -lc '
    export PATH=/usr/local/bin:\$PATH
    cd /home/${ADMIN_USER}/pggql-sim
    ./production-simulation/scripts/run-pod-matrix.sh \
        --pod ${POD} \
        --wave ${WAVE} \
        --fixture-root /data/fixtures \
        --pg18-dsn \"${PG18_REMOTE_DSN}\" \
        --pg19-dsn \"${PG19_REMOTE_DSN}\" \
        --source-dsn \"${SRC_PG_DSN}\" \
        --age-dsn \"${SRC_AGE_DSN}\" \
        ${MATRIX_EXTRA_ARGS[*]:-}
'"

if [ "$SKIP_FAULT" != "true" ]; then
    FAULT_SCALE="P0"
    case "$WAVE" in
        wave1) FAULT_SCALE="P0" ;;
        wave2) FAULT_SCALE="P1" ;;
        wave3) FAULT_SCALE="P2" ;;
        wave4) FAULT_SCALE="P3" ;;
    esac
    NORM_FAULT_SCALE="$(printf '%s' "$FAULT_SCALE" | tr '[:upper:]' '[:lower:]')"

    log_step "[${POD}] Running fault-injection verification for wave=${WAVE} (scale=${FAULT_SCALE})"
    case "$POD" in
        pod-a)
            ssh "${SSH_OPTS[@]}" "${ADMIN_USER}@${SRC_PUB_IP}" "sudo -E bash -lc '
                cd /home/${ADMIN_USER}/pggql-sim
                ./production-simulation/scripts/inject-fault.sh \
                    --scenario F1 \
                    --wave ${WAVE} \
                    --pod pod-a \
                    --scale ${FAULT_SCALE} \
                    --source csv \
                    --target pg18 \
                    --fixture-dir /data/fixtures/${NORM_FAULT_SCALE} \
                    --target-dsn \"${PG18_REMOTE_DSN}\"
                ./production-simulation/scripts/inject-fault.sh \
                    --scenario F3 \
                    --wave ${WAVE} \
                    --pod pod-a \
                    --scale ${FAULT_SCALE} \
                    --source neo4j526 \
                    --target pg18 \
                    --fixture-dir /data/fixtures/${NORM_FAULT_SCALE} \
                    --source-uri \"bolt://127.0.0.1:7688\" \
                    --source-container sim-neo4j526 \
                    --target-dsn \"${PG18_REMOTE_DSN}\"
            '"
            ;;
        pod-b)
            ssh "${SSH_OPTS[@]}" "${ADMIN_USER}@${SRC_PUB_IP}" "sudo -E bash -lc '
                cd /home/${ADMIN_USER}/pggql-sim
                ./production-simulation/scripts/inject-fault.sh \
                    --scenario F1 \
                    --wave ${WAVE} \
                    --pod pod-b \
                    --scale ${FAULT_SCALE} \
                    --source postgres \
                    --target pg18 \
                    --fixture-dir /data/fixtures/${NORM_FAULT_SCALE} \
                    --source-dsn \"${SRC_PG_DSN}\" \
                    --target-dsn \"${PG18_REMOTE_DSN}\"
                ./production-simulation/scripts/inject-fault.sh \
                    --scenario F2 \
                    --wave ${WAVE} \
                    --pod pod-b \
                    --scale ${FAULT_SCALE} \
                    --source age \
                    --target pg19 \
                    --fixture-dir /data/fixtures/${NORM_FAULT_SCALE} \
                    --source-dsn \"${SRC_AGE_DSN}\" \
                    --target-dsn \"${PG19_REMOTE_DSN}\"
            '"
            ;;
        pod-c)
            ssh "${SSH_OPTS[@]}" "${ADMIN_USER}@${SRC_PUB_IP}" "sudo -E bash -lc '
                cd /home/${ADMIN_USER}/pggql-sim
                ./production-simulation/scripts/inject-fault.sh \
                    --scenario F4 \
                    --wave ${WAVE} \
                    --pod pod-c \
                    --scale ${FAULT_SCALE} \
                    --source cosmos \
                    --target pg18 \
                    --fixture-dir /data/fixtures/${NORM_FAULT_SCALE} \
                    --source-uri \"${COSMOS_ENDPOINT}\" \
                    --target-dsn \"${PG18_REMOTE_DSN}\"
                ./production-simulation/scripts/inject-fault.sh \
                    --scenario F1 \
                    --wave ${WAVE} \
                    --pod pod-c \
                    --scale ${FAULT_SCALE} \
                    --source gremlin \
                    --target pg19 \
                    --fixture-dir /data/fixtures/${NORM_FAULT_SCALE} \
                    --source-uri \"${COSMOS_ENDPOINT}\" \
                    --target-dsn \"${PG19_REMOTE_DSN}\"
            '"
            ;;
    esac
fi

log_step "[${POD}] Downloading receipts, configs, and reports from source-vm (${SRC_PUB_IP})"
ssh "${SSH_OPTS[@]}" "${ADMIN_USER}@${SRC_PUB_IP}" "sudo chown -R ${ADMIN_USER}:${ADMIN_USER} '/home/${ADMIN_USER}/pggql-sim/production-simulation/results/${WAVE}' && sudo chmod -R a+r '/home/${ADMIN_USER}/pggql-sim/production-simulation/results/${WAVE}'"
mkdir -p "${RESULTS_ROOT}/${WAVE}/configs" "${RESULTS_ROOT}/${WAVE}/reports"
scp -r "${SSH_OPTS[@]}" "${ADMIN_USER}@${SRC_PUB_IP}:/home/${ADMIN_USER}/pggql-sim/production-simulation/results/${WAVE}/"* "${RESULTS_ROOT}/${WAVE}/" >/dev/null
log_info "[${POD}] Orchestration complete for wave=${WAVE}"
