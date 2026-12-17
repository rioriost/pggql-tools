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
while [ "$#" -gt 0 ]; do
    case "$1" in
        --pod) pod="$2"; shift 2 ;;
        --wave) wave="$2"; shift 2 ;;
        --ssh-key) key="$2"; shift 2 ;;
        --bastion-port) port="$2"; shift 2 ;;
        *) die "Unknown option: $1" ;;
    esac
done
pod_default_sources "$pod" >/dev/null
[[ "$wave" =~ ^wave[1-4]$ ]] || die "Invalid wave"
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
opts=(-i "$key" -o BatchMode=yes -o StrictHostKeyChecking=yes -o ConnectTimeout=20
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
ssh "${opts[@]}" "azureuser@$ip" "test \"\$(sudo cat '$rc')\" = 0 && cd '$remote' && sudo tar -czf - $pod-*" > "$stage/reports.tar.gz"
PYTHONPATH="$SCRIPT_DIR" python3 - "$stage" "$folder" "$pod" <<'PY'
from pathlib import Path
import shutil, sys, tarfile
from evidence import checksum, matrix, read, require, validate
stage, dest = map(Path, sys.argv[1:3])
pod = sys.argv[3]
expected = {n for n in matrix(dest.name) if n.startswith(pod + "-")}
with tarfile.open(stage / "reports.tar.gz", "r:gz") as archive:
    for entry in archive:
        path = Path(entry.name)
        require(path.parts and len(path.parts) <= 2 and ".." not in path.parts and
                (entry.isdir() or entry.isfile()), "unexpected archive entry")
        name = path.parts[0]
        if len(path.parts) == 1 and entry.isfile():
            require(name.endswith("-receipt.json"), "unexpected report")
            name = name.removesuffix("-receipt.json")
        require(name in expected, "unexpected route")
        if entry.isdir():
            (stage / path).mkdir()
        else:
            with archive.extractfile(entry) as src, (stage / path).open("xb") as out:
                shutil.copyfileobj(src, out)
files = list(stage.glob(pod + "-*"))
require(files and all(not (dest / f.name).exists() for f in files), "missing or conflicting artifacts")
for f in files:
    if f.is_dir():
        rec = read(stage / (f.name + "-receipt.json"))
        require(rec.pop("receiptSHA256") == checksum(rec) and rec["routeId"] == f.name, "receipt mismatch")
        validate(f, dest.parent.name, dest.name, rec)
    else:
        require((stage / f.name.removesuffix("-receipt.json")).is_dir(), "route files missing")
for f in files:
    shutil.move(str(f), dest)
(stage / "reports.tar.gz").unlink()
stage.rmdir()
PY
log_info "Collected $pod $wave. Use collect-evidence.sh to check the complete wave."
