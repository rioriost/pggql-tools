#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Retrieve a completed pod, even if SSH disconnected while the loader ran.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
source "$SCRIPT_DIR/common.sh"
start_run cloud
pod=""
wave=""
key="$PRODSIM_DIR/results/.work/ssh/id_ed25519"
port=""
mode=full
while [ "$#" -gt 0 ]; do
    case "$1" in
        --partial) mode=partial; shift ;;
        --subset) mode=subset; shift ;;
        --pod) pod="$2"; shift 2 ;;
        --wave) wave="$2"; shift 2 ;;
        --ssh-key) key="$2"; shift 2 ;;
        --bastion-port) port="$2"; shift 2 ;;
        *) die "Unknown option: $1" ;;
    esac
done
pod_default_sources "$pod" >/dev/null
[[ "$wave" =~ ^(wave[1-4]|drill|drill-[ac]|drill-live|drill-geo)$ ]] || die "Invalid wave"
if [[ ( "$wave" = drill-[ac] || "$wave" = drill-live || "$wave" = drill-geo ) && -z "$port" ]]; then
    die "This drill requires the Bastion tunnel to the source VM (--bastion-port)"
fi
folder="$RUN_ROOT/$wave"
ip="$(PYTHONPATH="$SCRIPT_DIR" python3 - "$folder" "$pod" <<'PY'
import ipaddress, os, sys
from pathlib import Path
from ownership import account, existing
from evidence import checksum, read, require
folder, pod = Path(sys.argv[1]), sys.argv[2]
dep = read(folder / (pod + "-deployment.json"))
owner = read(folder.parent / "owners" / (pod + ".json"))
run = os.environ["PRODSIM_RUN_ID"]
require(dep.pop("receiptSHA256") == checksum(dep) and dep["runId"] == run and dep["pod"] == pod
        and dep["wave"] == folder.name and dep["resourceGroup"] == owner["name"]
        and existing(owner, run, account()), "wrong deployment")
print(ipaddress.IPv4Address(dep["sourceVm"]["publicIp"]))
PY
)"
opts=(-i "$key" "${PRODSIM_SSH_LIVENESS[@]}" -o StrictHostKeyChecking=yes -o ConnectTimeout=20
      -o "UserKnownHostsFile=$WORK_ROOT/$PRODSIM_RUN_ID-known-hosts")
if [ -n "$port" ]; then
    [[ "$port" =~ ^[1-9][0-9]{0,4}$ ]] && [ "$port" -le 65535 ] || die "Invalid Bastion port"
    opts+=(-o "HostKeyAlias=$ip" -o "Port=$port")
    ip=127.0.0.1
elif [ -n "${PGGQL_SSH_BIND_ADDRESS:-}" ]; then
    opts+=(-o "BindAddress=$PGGQL_SSH_BIND_ADDRESS")
fi
remote="/home/azureuser/pggql-sim/production-simulation/results/runs/$PRODSIM_RUN_ID/$wave"
rc="/data/tmp/orch-$PRODSIM_RUN_ID-$pod-$wave-clean-matrix.rc"
stage="$(mktemp -d "$WORK_ROOT/$pod-sync.XXXXXXXX")"
trap 'rm -f "$stage/reports.tar.gz" "$stage/index"; rmdir "$stage"' EXIT
helper="$SCRIPT_DIR/pod_archive.py"
python3 "$helper" index "$folder" "$pod" "$mode" > "$stage/index"
check=""
if [ "$mode" != partial ]; then check="test \"\$(sudo cat '$rc')\" = 0 && "; fi
ssh "${opts[@]}" "azureuser@$ip" "${check}sudo -n python3 /home/azureuser/pggql-sim/production-simulation/scripts/pod_archive.py pack '$remote' '$pod' '$mode'" \
    < "$stage/index" > "$stage/reports.tar.gz"
(cd "$stage" && python3 "$helper" unpack "$folder" "$pod" "$mode")
log_info "Collected $pod $wave ($mode). Use collect-evidence.sh to check the complete wave."
