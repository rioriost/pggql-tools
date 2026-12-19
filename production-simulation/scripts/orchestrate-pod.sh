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
PARALLEL_TARGETS=false
CONTINUE_REBOOT=false
ALLOW_REBOOT=""
ALLOW_GEO=""
BASTION_PORT=""
PG18_PORT=""
PG19_PORT=""
BATCH_ROWS=""
REATTACH=false

while [ "$#" -gt 0 ]; do
    case "$1" in
        --pod) POD="$2"; shift 2 ;;
        --wave) WAVE="$2"; shift 2 ;;
        --scales|--scale) SCALES_OVERRIDE="$2"; shift 2 ;;
        --ssh-key) SSH_KEY_PATH="$2"; shift 2 ;;
        --skip-bootstrap) SKIP_BOOTSTRAP="true"; shift 1 ;;
        --continue-reboot) REATTACH=true; CONTINUE_REBOOT=true; shift ;;
        --reattach) REATTACH=true; shift ;;
        --batch-rows) BATCH_ROWS="$2"; shift 2 ;;
        --pg18-bastion-port) PG18_PORT="$2"; shift 2 ;;
        --pg19-bastion-port) PG19_PORT="$2"; shift 2 ;;
        --bastion-port) BASTION_PORT="$2"; shift 2 ;;
        --allow-cosmos-failover) ALLOW_GEO="${PRODSIM_RUN_ID:-}"; shift ;;
        --allow-loader-reboot) ALLOW_REBOOT="${PRODSIM_RUN_ID:-}"; shift ;;
        --skip-fault) SKIP_FAULT="true"; shift 1 ;;
        --parallel-targets) PARALLEL_TARGETS=true; shift ;;
        *) die "Unknown argument: $1" ;;
    esac
done

[ -n "$POD" ] || die "--pod <pod-a|pod-b|pod-c> is required"

start_run cloud
mkdir -p "$WORK_ROOT"
PRODSIM_METRICS_DRIVER="${PRODSIM_METRICS_DRIVER:-/home/$ADMIN_USER/pggql-sim/production-simulation/scripts/azure_metrics.py}"
[[ "$WAVE" =~ ^(wave[1-4]|drill|drill-[ac]|drill-live|drill-geo)$ ]] || die "Invalid wave"
pod_default_sources "$POD" >/dev/null
if [[ "$WAVE" = drill* ]]; then
    [[ "$SKIP_FAULT" = false && "$PARALLEL_TARGETS" = false && -z "$SCALES_OVERRIDE" &&
       -z "${PRODSIM_FAULT_DRIVER:-}" ]] || die "Use the built-in P0 drill schedule"
    if [ "$WAVE" = drill-geo ]; then
        [[ "$ALLOW_GEO" = "$PRODSIM_RUN_ID" && "$PRODSIM_RUN_ID" = drill-geo-* ]] \
            || die "Use a dedicated drill-geo- run and --allow-cosmos-failover"
    fi
    if [[ "$WAVE" = drill-live || "$WAVE" = drill-geo ]]; then
        [[ "$POD" = pod-c && "$CONTINUE_REBOOT" = false ]] || die "Live Cosmos drills require Pod C without reboot"
    fi
    if [ "$WAVE" != drill ]; then
        [[ -n "$BASTION_PORT" && ( "$REATTACH" = true || ( -n "$PG18_PORT" && -n "$PG19_PORT" ) ) ]] \
            || die "This drill requires the Bastion tunnels"
    fi
fi
DEPLOY_RECEIPT="${RUN_ROOT}/${WAVE}/${POD}-deployment.json"
[ -f "$DEPLOY_RECEIPT" ] || die "Deployment receipt not found: ${DEPLOY_RECEIPT}"
[ -f "$SSH_KEY_PATH" ] || die "SSH private key not found: ${SSH_KEY_PATH}"

SIM_TAGS=""
if [[ "$WAVE" =~ ^(wave[34]|drill|drill-[ac])$ ]] && [ "$SKIP_FAULT" != true ] && [ -z "${PRODSIM_FAULT_DRIVER:-}" ]; then
    [ "$ALLOW_REBOOT" = "$PRODSIM_RUN_ID" ] || die "Recovery wave requires --allow-loader-reboot"
    SIM_TAGS=simfault
    PRODSIM_FAULT_DRIVER=/etc/pggql-sim/azure_fault.py
fi
REVISION="$(git -C "$REPO_ROOT" rev-parse HEAD)"
BUILD_DIR="$(mktemp -d "$WORK_ROOT/${POD}-build.XXXXXXXX")"
LINUX_TOOLS_BIN="$BUILD_DIR/pggql-tools"
LINUX_SIM_BIN="$BUILD_DIR/pggql-sim"
cleanup_build() {
    rm -f "$LINUX_TOOLS_BIN" "$LINUX_SIM_BIN" "$BUILD_DIR/ssh.conf"
    rmdir "$BUILD_DIR"
}
trap cleanup_build EXIT
if [ "$REATTACH" = false ]; then
(
    log_step "Cross-compiling linux/amd64 binaries"
    (cd "$REPO_ROOT" && GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -tags "$SIM_TAGS" -o "$LINUX_TOOLS_BIN" ./cmd/pggql-tools)
    (cd "$REPO_ROOT" && GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -o "$LINUX_SIM_BIN" ./cmd/pggql-sim)
)
fi

read -r POD_RG SRC_PUB_IP SRC_PRIV_IP PG18_PUB_IP PG18_PRIV_IP PG19_PUB_IP PG19_PRIV_IP COSMOS_ENDPOINT COSMOS_DB <<< "$(
    python3 - "$DEPLOY_RECEIPT" "$POD" "$WAVE" <<'PY'
import json
import sys

with open(sys.argv[1], "r", encoding="utf-8") as fh:
    doc = json.load(fh)
import hashlib, os
signature = doc.pop("receiptSHA256")
if (hashlib.sha256(json.dumps(doc,sort_keys=True,separators=(",",":")).encode()).hexdigest() != signature
    or doc["pod"] != sys.argv[2] or doc["wave"] != sys.argv[3] or doc["runId"] != os.environ["PRODSIM_RUN_ID"] or doc["provisioningState"] != "Succeeded"):
    raise SystemExit("Deployment receipt mismatch")

src = doc.get("sourceVm", {})
pg18 = doc.get("targetPg18Vm", {})
pg19 = doc.get("targetPg19Vm", {})
cosmos = doc.get("cosmos", {})
print(
    doc.get("resourceGroup", ""),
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

# Recheck ownership before
# uploading executables or enabling any service interruption.
PYTHONPATH="$SCRIPT_DIR" python3 - "$RUN_ROOT/owners/$POD.json" "$POD_RG" <<'PY'
import os, sys
from pathlib import Path
from ownership import account, existing, read, require
owner = read(Path(sys.argv[1]))
require(owner["name"] == sys.argv[2] and existing(owner, os.environ["PRODSIM_RUN_ID"], account()),
        "group ownership mismatch")
PY

HOST_CHECK=accept-new
if [ "$REATTACH" = true ]; then HOST_CHECK=yes; fi
SSH_OPTS=(
    -i "$SSH_KEY_PATH"
    -o "StrictHostKeyChecking=$HOST_CHECK"
    -o "UserKnownHostsFile=$WORK_ROOT/$PRODSIM_RUN_ID-known-hosts"
    -o ConnectTimeout=15
    "${PRODSIM_SSH_LIVENESS[@]}"
    -o LogLevel=ERROR
)
collect_args=()
configure_tunnel() {
    local host="$1" port="$2"
    [ -n "$port" ] || return 0
    [[ "$host" =~ ^[0-9.]+$ && "$port" =~ ^[1-9][0-9]{0,4}$ ]] && [ "$port" -le 65535 ] || die "Invalid tunnel"
    printf 'Host %s\n  HostName 127.0.0.1\n  HostKeyAlias %s\n  Port %s\n' "$host" "$host" "$port" >> "$BUILD_DIR/ssh.conf"
}
configure_tunnel "$SRC_PUB_IP" "$BASTION_PORT"
configure_tunnel "$PG18_PUB_IP" "$PG18_PORT"
configure_tunnel "$PG19_PUB_IP" "$PG19_PORT"
if [ -f "$BUILD_DIR/ssh.conf" ]; then SSH_OPTS+=(-F "$BUILD_DIR/ssh.conf"); fi
if [ -n "$BASTION_PORT" ]; then
    collect_args+=(--bastion-port "$BASTION_PORT")
elif [ -n "${PGGQL_SSH_BIND_ADDRESS:-}" ]; then
    SSH_OPTS+=(-o "BindAddress=${PGGQL_SSH_BIND_ADDRESS}")
elif ! ssh "${SSH_OPTS[@]}" -o ConnectTimeout=5 "${ADMIN_USER}@${SRC_PUB_IP}" "true" >/dev/null 2>&1; then
    if command -v ipconfig >/dev/null 2>&1; then
        EN0_IP="$(ipconfig getifaddr en0 2>/dev/null || true)"
        if [ -n "$EN0_IP" ] && ssh "${SSH_OPTS[@]}" -o ConnectTimeout=5 -o "BindAddress=${EN0_IP}" "${ADMIN_USER}@${SRC_PUB_IP}" "true" >/dev/null 2>&1; then
            export PGGQL_SSH_BIND_ADDRESS="$EN0_IP"
            SSH_OPTS+=(-o "BindAddress=${EN0_IP}")
        fi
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
    ssh "${SSH_OPTS[@]}" "${ADMIN_USER}@${host}" "mkdir -p ~/pggql-sim/bin ~/pggql-sim/production-simulation/scripts ~/pggql-sim/production-simulation/results/runs/${PRODSIM_RUN_ID}/${WAVE}"
    scp "${SSH_OPTS[@]}" "$LINUX_TOOLS_BIN" "$LINUX_SIM_BIN" "${ADMIN_USER}@${host}:~/pggql-sim/bin/" >/dev/null
    scp -q "${SSH_OPTS[@]}" "${PRODSIM_DIR}/scripts/"*.sh "${PRODSIM_DIR}/scripts/"*.py "${PRODSIM_DIR}/scripts/roots.json" "${ADMIN_USER}@${host}:~/pggql-sim/production-simulation/scripts/" >/dev/null
    ssh "${SSH_OPTS[@]}" "${ADMIN_USER}@${host}" "chmod +x ~/pggql-sim/bin/* ~/pggql-sim/production-simulation/scripts/*.sh ~/pggql-sim/production-simulation/scripts/azure_*.py && sudo ~/pggql-sim/production-simulation/scripts/bootstrap-vm.sh --role ${role} ${svc_args[*]}"
}

if [ "$REATTACH" = true ]; then
    log_step "Attaching to the original job without uploading files"
elif [ "$SKIP_BOOTSTRAP" != "true" ]; then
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
    ssh "${SSH_OPTS[@]}" "${ADMIN_USER}@${SRC_PUB_IP}" "mkdir -p ~/pggql-sim/bin ~/pggql-sim/production-simulation/scripts ~/pggql-sim/production-simulation/results/runs/${PRODSIM_RUN_ID}/${WAVE}"
    scp "${SSH_OPTS[@]}" "$LINUX_TOOLS_BIN" "$LINUX_SIM_BIN" "${ADMIN_USER}@${SRC_PUB_IP}:~/pggql-sim/bin/" >/dev/null
    scp -q "${SSH_OPTS[@]}" "${PRODSIM_DIR}/scripts/"*.sh "${PRODSIM_DIR}/scripts/"*.py "${PRODSIM_DIR}/scripts/roots.json" "${ADMIN_USER}@${SRC_PUB_IP}:~/pggql-sim/production-simulation/scripts/" >/dev/null
    ssh "${SSH_OPTS[@]}" "${ADMIN_USER}@${SRC_PUB_IP}" "chmod +x ~/pggql-sim/bin/* ~/pggql-sim/production-simulation/scripts/*.sh ~/pggql-sim/production-simulation/scripts/azure_*.py && cp -f ~/pggql-sim/bin/pggql-tools ~/pggql-sim/bin/pggql-sim /data/bin/ && sudo install -m 0755 ~/pggql-sim/bin/pggql-tools /usr/local/bin/pggql-tools && sudo install -m 0755 ~/pggql-sim/bin/pggql-sim /usr/local/bin/pggql-sim"
fi

if [[ "$WAVE" = drill-live || "$WAVE" = drill-geo ]] && [ "$REATTACH" != true ]; then
    # No simulation hooks, target control keys or reboot privileges are needed.
    ssh "${SSH_OPTS[@]}" "$ADMIN_USER@$SRC_PUB_IP" \
        "sudo install -d -m 0700 /etc/pggql-sim && sudo tee /etc/pggql-sim/deployment.json >/dev/null &&
        (sudo nft --version || sudo env DEBIAN_FRONTEND=noninteractive apt-get install -y -qq nftables)" < "$DEPLOY_RECEIPT"
fi

if [ "$SIM_TAGS" = simfault ] && [ "$REATTACH" != true ]; then
    source "$SCRIPT_DIR/fault-setup.sh"
    setup_fault_driver
fi

PG18_REMOTE_DSN="postgres://postgres:postgres@${PG18_PRIV_IP}:5432/postgres?sslmode=disable"
PG19_REMOTE_DSN="postgres://postgres:postgres@${PG19_PRIV_IP}:5432/postgres?sslmode=disable"
SRC_PG_DSN="postgres://postgres:postgres@127.0.0.1:5432/sim_src?sslmode=disable"
SRC_AGE_DSN="postgres://postgres:postgres@127.0.0.1:5433/sim_age?sslmode=disable"

MATRIX_EXTRA_ARGS=()
if [ "$PARALLEL_TARGETS" = true ]; then MATRIX_EXTRA_ARGS+=(--parallel-targets); fi
for number in "${BATCH_ROWS:-1}" "${PRODSIM_STAGE_TIMEOUT:-86400}" "${PRODSIM_FAULT_TIMEOUT:-86400}"; do
    [[ "$number" =~ ^[1-9][0-9]*$ ]] || die "Invalid batch or timeout"
done
if [ -n "$BATCH_ROWS" ]; then MATRIX_EXTRA_ARGS+=(--batch-rows "$BATCH_ROWS"); fi
[[ "$SCALES_OVERRIDE" =~ ^[A-Za-z0-9,]*$ ]] || die "Invalid scales"
if [ "$SKIP_FAULT" = true ]; then MATRIX_EXTRA_ARGS+=(--skip-fault); fi
[[ "${PRODSIM_METRICS_DRIVER:-}" =~ ^[a-zA-Z0-9_./-]*$ ]] || die "Invalid metrics driver"
[[ "${PRODSIM_FAULT_DRIVER:-}" =~ ^[a-zA-Z0-9_./-]*$ ]] || die "Invalid remote fault driver"
if [ -n "$SCALES_OVERRIDE" ]; then
    MATRIX_EXTRA_ARGS+=(--scales "$SCALES_OVERRIDE")
fi
if [ -n "$COSMOS_ENDPOINT" ]; then
    MATRIX_EXTRA_ARGS+=(--cosmos-endpoint "$COSMOS_ENDPOINT" --cosmos-database "$COSMOS_DB")
fi

# The template provisions one partitioned container per layout.
# Never select additional containers that weren't deployed.
run_remote_resilient() {
    local step_tag="$1"
    local remote_body="$2"
    local remote_prefix="/data/tmp/orch-${PRODSIM_RUN_ID}-${POD}-${WAVE}-${step_tag}"
    local remote_log=/etc/pggql-sim/matrix.log
    local remote_rc="${remote_prefix}.rc"
    local service=/home/azureuser/pggql-sim/production-simulation/scripts/matrix_service.py
    local remote_folder="/home/azureuser/pggql-sim/production-simulation/results/runs/$PRODSIM_RUN_ID/$WAVE"
    if [ "$REATTACH" = false ]; then
        printf '%s\n' "$remote_body" | ssh "${SSH_OPTS[@]}" "$ADMIN_USER@$SRC_PUB_IP" \
            "sudo -n python3 '$service' arm '$PRODSIM_RUN_ID' '$WAVE' '$POD' '$REVISION' '$SIM_TAGS'"
    elif [ "$CONTINUE_REBOOT" = true ]; then
        [ "$ALLOW_REBOOT" = "$PRODSIM_RUN_ID" ] || die "Continuation needs --allow-loader-reboot"
        ssh "${SSH_OPTS[@]}" "$ADMIN_USER@$SRC_PUB_IP" "sudo systemctl start --no-block pggql-matrix.service"
    fi

    local archived=0 source_kind cap
    local cap_query=""
    if [ "$WAVE" = drill-live ]; then
        for source_kind in cosmos gremlin; do
            cap_query+="if sudo test -f /etc/pggql-sim/$source_kind-ready && ! sudo test -f /etc/pggql-sim/$source_kind-cap.json; then echo __ORCH_CAP__$source_kind; fi
"
        done
    elif [ "$WAVE" = drill-geo ]; then
        cap_query='if [ "$(sudo find /etc/pggql-sim -name "pod-c-p0-*-fault-region.ready" | wc -l)" -eq 4 ] &&
            ! sudo test -f /etc/pggql-sim/geo-switch.json; then echo __ORCH_GEO__; fi'
    fi
    local printed_lines=0 missed=0 inactive=0
    while true; do
        local status_out=""
        status_out="$(ssh "${SSH_OPTS[@]}" "${ADMIN_USER}@${SRC_PUB_IP}" "
            $cap_query
            total=\$(sudo cat '${remote_log}' 2>/dev/null | wc -l 2>/dev/null || echo 0)
            if [ \"\$total\" -gt ${printed_lines} ]; then
                sudo sed -n '$((printed_lines + 1)),'\"\$total\"'p' '${remote_log}' 2>/dev/null || true
            fi
            echo \"__ORCH_META__ lines=\$total\"
            echo \"__ORCH_COUNT__ \$(sudo find '$remote_folder' -maxdepth 1 -name '$POD-*-receipt.json' | wc -l)\"
            state=\$(systemctl show pggql-matrix.service -p ActiveState --value)
            boot_state=\$(systemctl is-system-running 2>/dev/null || true)
            if [ \"\$boot_state\" = stopping ]; then
                echo '__ORCH_EXITED_NO_RC__'
            elif [ \"\$state\" = failed ]; then
                echo '__ORCH_RC__ 1'
            elif [ \"\$state\" = inactive ] && sudo test -f '$remote_rc'; then
                echo \"__ORCH_RC__ \$(sudo cat '$remote_rc')\"
            elif [ \"\$state\" = inactive ]; then
                echo '__ORCH_EXITED_NO_RC__'
            else
                echo '__ORCH_RUNNING__'
            fi
        " 2>/dev/null || true)"

        if [ -z "$status_out" ]; then
            missed=$((missed + 1))
            if [ "$missed" = 30 ]; then
                log_warn "SSH unavailable. Service runs independently. Use --reattach with a working tunnel."
                missed=0
            fi
        else
            missed=0
            printf '%s\n' "$status_out" | grep -vE '^__ORCH_(META|RC|COUNT|RUNNING|EXITED_NO_RC)__' >&2 || true
            if [ "$WAVE" = drill-live ]; then
                for source_kind in cosmos gremlin; do
                    if grep -qx "__ORCH_CAP__$source_kind" <<< "$status_out"; then
                        cap="$(python3 "$SCRIPT_DIR/live_cosmos.py" "$DEPLOY_RECEIPT" "$source_kind")" || return 1
                        printf '%s\n' "$cap" | ssh "${SSH_OPTS[@]}" "$ADMIN_USER@$SRC_PUB_IP" \
                            "sudo tee /etc/pggql-sim/$source_kind-cap.tmp >/dev/null &&
                            sudo mv /etc/pggql-sim/$source_kind-cap.tmp /etc/pggql-sim/$source_kind-cap.json" || return 1
                    fi
                done
            elif [ "$WAVE" = drill-geo ] && grep -qx __ORCH_GEO__ <<< "$status_out"; then
                local transition
                transition="$(ssh "${SSH_OPTS[@]}" "$ADMIN_USER@$SRC_PUB_IP" \
                    "sudo -n python3 '${service%/*}/geo_control.py' markers" |
                    python3 "$SCRIPT_DIR/geo_control.py" "$DEPLOY_RECEIPT" --allow-cosmos-failover)" || return 1
                printf '%s\n' "$transition" | ssh "${SSH_OPTS[@]}" "$ADMIN_USER@$SRC_PUB_IP" \
                    "sudo tee /etc/pggql-sim/geo-switch.tmp >/dev/null &&
                     sudo mv /etc/pggql-sim/geo-switch.tmp /etc/pggql-sim/geo-switch.json" || return 1
            fi
            local new_lines
            new_lines="$(printf '%s\n' "$status_out" | sed -n 's/^__ORCH_META__ lines=\([0-9]*\).*/\1/p' | tail -n 1)"
            if [ -n "$new_lines" ]; then
                printed_lines="$new_lines"
            fi
            local completed
            completed="$(printf '%s\n' "$status_out" | awk '/^__ORCH_COUNT__ / {print $2}' | tail -1)"
            if [ "${completed:-0}" -gt "$archived" ]; then
                if collect_pod --partial; then
                    archived="$completed"
                else
                    local transfer_rc=$?
                    if [ "$transfer_rc" = 65 ]; then
                        die "Archive conflict. Stopped collection. Remote evidence is preserved."
                    fi
                    log_warn "Partial collection failed. Will retry and require full verification on completion."
                fi
            fi
            if grep -q '^__ORCH_RC__ ' <<< "$status_out"; then
                local rc
                rc="$(printf '%s\n' "$status_out" | sed -n 's/^__ORCH_RC__ \([0-9]*\).*/\1/p' | tail -n 1)"
                return "${rc:-1}"
            fi
            if grep -q '^__ORCH_EXITED_NO_RC__' <<< "$status_out"; then
                # SSH can return before docker and the matrix unit reach their startup jobs.
                inactive=$((inactive + 1))
                if [ "$inactive" -ge 12 ]; then
                    log_error "[${POD}] Remote step ${step_tag} inactive for 12 polls without status"
                    return 1
                fi
            else
                inactive=0
            fi
        fi
        if [ "$WAVE" = drill-geo ]; then sleep 5; else sleep 15; fi
    done
}

collect_pod() {
    WORK_ROOT="$WORK_ROOT" "$SCRIPT_DIR/collect-azure-pod.sh" --pod "$POD" --wave "$WAVE" \
        --ssh-key "$SSH_KEY_PATH" "${collect_args[@]+"${collect_args[@]}"}" "$@"
}

[ "$REVISION" = "$(git -C "$REPO_ROOT" rev-parse HEAD)" ] || die "Revision changed during bootstrap"
log_step "[${POD}] Running matrix on source-vm (${SRC_PUB_IP}) for wave=${WAVE}"
run_remote_resilient "clean-matrix" "#!/usr/bin/env bash
set -euo pipefail
trap '' PIPE
rc=0
(
    export PATH=/usr/local/bin:\$PATH
    export PRODSIM_RUN_ID=${PRODSIM_RUN_ID}
    export PRODSIM_REVISION=$REVISION
    export PRODSIM_STAGE_TIMEOUT=${PRODSIM_STAGE_TIMEOUT:-86400}
    export PRODSIM_FAULT_TIMEOUT=${PRODSIM_FAULT_TIMEOUT:-86400}
    export PRODSIM_FAULT_DRIVER=${PRODSIM_FAULT_DRIVER:-}
    export PRODSIM_METRICS_DRIVER=${PRODSIM_METRICS_DRIVER:-}
    export PRODSIM_ALLOW_REBOOT=$ALLOW_REBOOT
    export PGGQL_WRITER_WORKERS=4
    export PRODSIM_FORCE_SEED=1 PRODSIM_FORCE_COSMOS_CLEAR=1
    export TMPDIR=/data/tmp
    export PGGQL_TEMP_DIR=/data/tmp
    cd /home/${ADMIN_USER}/pggql-sim
    ./production-simulation/scripts/run-pod-matrix.sh \
        --pod ${POD} \
        --wave ${WAVE} \
        --fixture-root /data/fixtures \
        --pg18-dsn \"${PG18_REMOTE_DSN}\" \
        --pg19-dsn \"${PG19_REMOTE_DSN}\" \
        --source-dsn \"${SRC_PG_DSN}\" \
        --age-dsn \"${SRC_AGE_DSN}\" \
        ${MATRIX_EXTRA_ARGS[*]:-} \"\$@\"
) || rc=\$?
echo \"\$rc\" > /data/tmp/orch-${PRODSIM_RUN_ID}-${POD}-${WAVE}-clean-matrix.rc
exit \"\$rc\"
"

if [ "$SKIP_FAULT" = true ] || [ -n "$SCALES_OVERRIDE" ]; then
    collect_pod --subset
else
    collect_pod
fi
log_info "[${POD}] Orchestration complete for wave=${WAVE}"
