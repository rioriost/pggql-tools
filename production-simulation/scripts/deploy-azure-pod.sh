#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Deploys an execution Pod (pod-a, pod-b, or pod-c) to Azure using
# `az group create` and `az deployment group create --template-file production-simulation/infra/main.bicep`,
# recording resource IDs and private/public IPs to:
#   production-simulation/results/<wave>/<pod>-deployment.json

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=production-simulation/scripts/common.sh
source "${SCRIPT_DIR}/common.sh"

usage() {
    cat <<'EOF'
Usage:
  deploy-azure-pod.sh --pod <pod-a|pod-b|pod-c> [options]

Options:
  --pod <pod-a|pod-b|pod-c>               Pod identifier (required)
  --wave <wave1|wave2|wave3|wave4|drill|drill-a|drill-c|drill-live|drill-geo>        Wave identifier (default: wave1)
  --resource-group <name>                 Override target resource group name
  --location <region>                     Override Azure region
  --ssh-public-key <key-or-path>          SSH public key string or path to .pub file
  --allowed-admin-cidr <cidr>             Allowed CIDR for SSH port 22 (default: auto-detect <ip>/32)
  --source-vm-sku <sku>                   Override source VM SKU
  --target-pg18-vm-sku <sku>              Override target PG18 VM SKU
  --target-pg19-vm-sku <sku>              Override target PG19 VM SKU
  --data-disk-size-gib <int>              Override Premium SSD v2 size in GiB
  --data-disk-iops <int>                  Override Premium SSD v2 IOPS
  --data-disk-mbps <int>                  Override Premium SSD v2 MB/s
  --deploy-cosmos <true|false>            Override whether Cosmos DB is deployed
  --cosmos-capacity-mode <Serverless|Provisioned>
  --cosmos-max-autoscale-throughput <int>
  --output <path>                         Override deployment receipt JSON path
  --recover-deployment                    Recover a missing receipt from ARM with the original arguments
  --dry-run                               Validate Bicep template without creating live resources
EOF
}

POD=""
WAVE="wave1"
RG_NAME=""
LOCATION=""
SSH_PUBLIC_KEY_INPUT="${SSH_PUBLIC_KEY:-}"
ALLOWED_ADMIN_CIDR="${ALLOWED_ADMIN_CIDR:-}"
SOURCE_VM_SKU=""
TARGET_PG18_VM_SKU=""
TARGET_PG19_VM_SKU=""
DATA_DISK_SIZE_GIB=""
DATA_DISK_IOPS=""
DATA_DISK_MBPS=""
DEPLOY_COSMOS=""
COSMOS_CAPACITY_MODE=""
COSMOS_MAX_THROUGHPUT=""
OUTPUT_PATH=""
DRY_RUN="false"
RECOVER=false

while [ "$#" -gt 0 ]; do
    case "$1" in
        --pod) POD="$2"; shift 2 ;;
        --wave) WAVE="$2"; shift 2 ;;
        --resource-group) RG_NAME="$2"; shift 2 ;;
        --location) LOCATION="$2"; shift 2 ;;
        --ssh-public-key) SSH_PUBLIC_KEY_INPUT="$2"; shift 2 ;;
        --allowed-admin-cidr) ALLOWED_ADMIN_CIDR="$2"; shift 2 ;;
        --source-vm-sku) SOURCE_VM_SKU="$2"; shift 2 ;;
        --target-pg18-vm-sku) TARGET_PG18_VM_SKU="$2"; shift 2 ;;
        --target-pg19-vm-sku) TARGET_PG19_VM_SKU="$2"; shift 2 ;;
        --data-disk-size-gib) DATA_DISK_SIZE_GIB="$2"; shift 2 ;;
        --data-disk-iops) DATA_DISK_IOPS="$2"; shift 2 ;;
        --data-disk-mbps) DATA_DISK_MBPS="$2"; shift 2 ;;
        --deploy-cosmos) DEPLOY_COSMOS="$2"; shift 2 ;;
        --cosmos-capacity-mode) COSMOS_CAPACITY_MODE="$2"; shift 2 ;;
        --cosmos-max-autoscale-throughput) COSMOS_MAX_THROUGHPUT="$2"; shift 2 ;;
        --output) OUTPUT_PATH="$2"; shift 2 ;;
        --recover-deployment) RECOVER=true; shift ;;
        --dry-run) DRY_RUN="true"; shift 1 ;;
        -h|--help) usage; exit 0 ;;
        *)
            if [ -z "$POD" ]; then
                POD="$1"
                shift 1
            else
                die "Unknown argument: $1"
            fi
            ;;
    esac
done

[ -n "$POD" ] || die "--pod <pod-a|pod-b|pod-c> is required"

[ "$DRY_RUN/$RECOVER" != true/true ] || die "Dry run and recovery are mutually exclusive"
start_run cloud
[[ "$WAVE" =~ ^(wave[1-4]|drill|drill-[ac]|drill-live|drill-geo)$ ]] || die "Invalid wave"
if [ -z "$RG_NAME" ]; then
    if [[ "$WAVE" = drill* ]]; then
        RG_NAME="rg-pggql-$PRODSIM_RUN_ID-$POD"
    else
        RG_NAME="$(pod_resource_group "$POD")"
    fi
fi
if [ -z "$LOCATION" ]; then
    LOCATION="$(pod_location "$POD")"
fi
PARAM_FILE="$(pod_param_file "$POD")"
TEMPLATE_FILE="${PRODSIM_DIR}/infra/main.bicep"

if [ -z "$OUTPUT_PATH" ]; then
    OUTPUT_PATH="${RUN_ROOT}/${WAVE}/${POD}-deployment.json"
    if [ "$DRY_RUN" = true ]; then OUTPUT_PATH="${RUN_ROOT}/${WAVE}/${POD}-preview.json"; fi
fi

# Resolve SSH public key from input, file, or ~/.ssh/*.pub
if [ -n "$SSH_PUBLIC_KEY_INPUT" ] && [ -f "$SSH_PUBLIC_KEY_INPUT" ]; then
    SSH_PUB_KEY="$(cat "$SSH_PUBLIC_KEY_INPUT")"
elif [ -n "$SSH_PUBLIC_KEY_INPUT" ]; then
    SSH_PUB_KEY="$SSH_PUBLIC_KEY_INPUT"
elif [ -f "${HOME}/.ssh/id_ed25519.pub" ]; then
    SSH_PUB_KEY="$(cat "${HOME}/.ssh/id_ed25519.pub")"
elif [ -f "${HOME}/.ssh/id_rsa.pub" ]; then
    SSH_PUB_KEY="$(cat "${HOME}/.ssh/id_rsa.pub")"
else
    SSH_PUB_KEY="ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOverrideWithOperatorPublicKeyAtDeployTime pggql-sim"
fi

# Resolve allowedAdminCidr if not explicitly provided
if [[ "$WAVE" = drill-[ac] || "$WAVE" = drill-live || "$WAVE" = drill-geo ]]; then
    # ARM requires the parameter, but the drill NSG and Cosmos perimeter ignore it.
    ALLOWED_ADMIN_CIDR=192.0.2.1/32
elif [ -z "$ALLOWED_ADMIN_CIDR" ]; then
    if MY_IP="$(curl -fsSL --max-time 5 https://ifconfig.me 2>/dev/null)" && [ -n "$MY_IP" ]; then
        ALLOWED_ADMIN_CIDR="${MY_IP}/32"
    else
        ALLOWED_ADMIN_CIDR="203.0.113.10/32"
    fi
fi

if [[ "$WAVE" = drill* ]]; then
    [ "$RG_NAME" = "rg-pggql-$PRODSIM_RUN_ID-$POD" ] || die "Drills need a dedicated run-scoped group"
fi
STARTED_AT="$(utc_now)"
START_MS="$(epoch_ms)"

log_step "Validating Bicep template ${TEMPLATE_FILE}"
az bicep build --file "$TEMPLATE_FILE" --stdout >/dev/null

BICEP_OVERRIDES=(
    "podName=${POD}"
    "location=${LOCATION}"
    "wave=${WAVE}"
    "runId=${PRODSIM_RUN_ID}"
    "sshPublicKey=${SSH_PUB_KEY}"
    "allowedAdminCidr=${ALLOWED_ADMIN_CIDR}"
)
[ -n "$SOURCE_VM_SKU" ] && BICEP_OVERRIDES+=("sourceVmSku=${SOURCE_VM_SKU}")
[ -n "$TARGET_PG18_VM_SKU" ] && BICEP_OVERRIDES+=("targetPg18VmSku=${TARGET_PG18_VM_SKU}")
[ -n "$TARGET_PG19_VM_SKU" ] && BICEP_OVERRIDES+=("targetPg19VmSku=${TARGET_PG19_VM_SKU}")
[ -n "$DATA_DISK_SIZE_GIB" ] && BICEP_OVERRIDES+=("dataDiskSizeGiB=${DATA_DISK_SIZE_GIB}")
[ -n "$DATA_DISK_IOPS" ] && BICEP_OVERRIDES+=("dataDiskIops=${DATA_DISK_IOPS}")
[ -n "$DATA_DISK_MBPS" ] && BICEP_OVERRIDES+=("dataDiskMbps=${DATA_DISK_MBPS}")
[ -n "$DEPLOY_COSMOS" ] && BICEP_OVERRIDES+=("deployCosmos=${DEPLOY_COSMOS}")
[ -n "$COSMOS_CAPACITY_MODE" ] && BICEP_OVERRIDES+=("cosmosCapacityMode=${COSMOS_CAPACITY_MODE}")
[ -n "$COSMOS_MAX_THROUGHPUT" ] && BICEP_OVERRIDES+=("cosmosMaxAutoscaleThroughput=${COSMOS_MAX_THROUGHPUT}")

export PYTHONPATH="$SCRIPT_DIR${PYTHONPATH:+:$PYTHONPATH}"
effective="$(mktemp)"
trap 'rm -f "$effective"' EXIT
subscription="$(python3 "$SCRIPT_DIR/deployment.py" "$PARAM_FILE" "$effective" "$DRY_RUN" "${BICEP_OVERRIDES[@]}")"
if [ "$DRY_RUN" = "true" ]; then
    log_info "Dry-run mode enabled; writing validated deployment plan receipt to ${OUTPUT_PATH}"
    COMPLETED_AT="$(utc_now)"
    END_MS="$(epoch_ms)"
    DURATION_MS=$((END_MS - START_MS))
    DRY_JSON="$(python3 - "$POD" "$WAVE" "$RG_NAME" "$LOCATION" "$effective" "$STARTED_AT" "$COMPLETED_AT" "$DURATION_MS" <<'PY'
import json
import sys

pod, wave, rg, loc, param_file, started, completed, dur = sys.argv[1:9]
from deployment import public, parameters

payload = {
    "apiVersion": "pggql.tools/sim-v1",
    "kind": "PodDeploymentReceipt",
    "mode": "dry-run",
    "pod": pod,
    "wave": wave,
    "resourceGroup": rg,
    "location": loc,
    "startedAt": started,
    "completedAt": completed,
    "durationMs": int(dur),
    "parameters": public(parameters(param_file)),
    "sourceVm": {"vmId": "", "vmName": "source-vm", "privateIp": "10.42.1.4", "publicIp": ""},
    "targetPg18Vm": {"vmId": "", "vmName": "target-pg18-vm", "privateIp": "10.42.1.5", "publicIp": ""},
    "targetPg19Vm": {"vmId": "", "vmName": "target-pg19-vm", "privateIp": "10.42.1.6", "publicIp": ""}
}
print(json.dumps(payload))
PY
)"
    write_json_receipt "$OUTPUT_PATH" "$DRY_JSON"
    log_info "Dry-run deployment receipt written to ${OUTPUT_PATH}"
    exit 0
fi

# Parse the complete long-running operation before starting it. An edit to this
# script during ARM provisioning must not change how the response is processed.
finish_deployment() {
[ ! -e "$OUTPUT_PATH" ] || die "Deployment receipt already exists"
DEPLOY_NAME="${POD}-${WAVE}-${PRODSIM_RUN_ID:0:30}-deploy"
export DEPLOY_NAME RECOVER
export OWNER_PATH="$RUN_ROOT/owners/$POD.json"
if [ "$RECOVER" = true ]; then
    [ -s "$OWNER_PATH" ] || die "Missing original ownership record"
    RAW_DEPLOY_JSON="$(az deployment group show --subscription "$subscription" -g "$RG_NAME" -n "$DEPLOY_NAME" -o json)"
else
    log_step "Creating Azure Resource Group ${RG_NAME} in ${LOCATION}"
    python3 -c 'import sys, deployment as d; d.check_quota(d.parameters(sys.argv[1]), sys.argv[2])' "$effective" "$subscription"
    python3 "$SCRIPT_DIR/ownership.py" --reserve "$RG_NAME" "$POD" "$LOCATION"
    [ "$subscription" = "$(python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["subscription"])' "$RUN_ROOT/owners/$POD.json")" ] || die "Subscription changed"

    log_step "Deploying Bicep template production-simulation/infra/main.bicep to ${RG_NAME} (${DEPLOY_NAME})"
    az deployment group validate --subscription "$subscription" --resource-group "$RG_NAME" \
        --name "$DEPLOY_NAME" --template-file "$TEMPLATE_FILE" \
        --parameters "@$effective" --output none
    RAW_DEPLOY_JSON="$(
        az deployment group create --subscription "$subscription" \
            --resource-group "$RG_NAME" \
            --name "$DEPLOY_NAME" \
            --template-file "${PRODSIM_DIR}/infra/main.bicep" \
            --parameters "@$effective" \
            --output json
    )"

fi
COMPLETED_AT="$(utc_now)"
END_MS="$(epoch_ms)"
DURATION_MS=$((END_MS - START_MS))

export PRODSIM_SUBSCRIPTION="$subscription"
PRODSIM_ENVIRONMENT="$(az vm list --subscription "$subscription" -g "$RG_NAME" --query '[].{id:id,size:hardwareProfile.vmSize,zones:zones,data:storageProfile.dataDisks[].{id:managedDisk.id,lun:lun}}' -o json)"
PRODSIM_DISKS="$(az disk list --subscription "$subscription" -g "$RG_NAME" --query '[].{id:id,sku:sku.name,zones:zones,vm:managedBy,sizeGiB:diskSizeGB || diskSizeGb,iops:diskIOPSReadWrite || diskIopsReadWrite,mbps:diskMBpsReadWrite || diskMbpsReadWrite}' -o json)"
export PRODSIM_ENVIRONMENT PRODSIM_DISKS effective
RECEIPT_JSON="$(python3 - "$RAW_DEPLOY_JSON" "$POD" "$WAVE" "$RG_NAME" "$LOCATION" "$STARTED_AT" "$COMPLETED_AT" "$DURATION_MS" <<'PY'
import json
import sys

raw_str, pod, wave, rg, loc, started, completed, dur = sys.argv[1:9]
deploy_doc = json.loads(raw_str)
import os
props = deploy_doc["properties"]
vms = json.loads(os.environ["PRODSIM_ENVIRONMENT"])
disks = json.loads(os.environ["PRODSIM_DISKS"])
if props["provisioningState"] != "Succeeded" or len(vms) != 3 or not disks or not all(d["sizeGiB"] and d["iops"] and d["mbps"] for d in disks):
    raise SystemExit("Incomplete deployment inventory")
outputs = props.get("outputs", {})

def out_val(key, default=None):
    entry = outputs.get(key)
    if isinstance(entry, dict) and "value" in entry:
        return entry["value"]
    return default

receipt = {
    "apiVersion": "pggql.tools/sim-v1",
    "kind": "PodDeploymentReceipt",
    "mode": "azure",
    "pod": pod,
    "wave": wave,
    "resourceGroup": rg,
    "location": loc,
    "deploymentId": deploy_doc.get("id", ""),
    "deploymentName": deploy_doc.get("name", ""),
    "provisioningState": props["provisioningState"],
    "subscription": os.environ["PRODSIM_SUBSCRIPTION"],
    "vms": vms, "disks": disks,
    "cosmosMaxAutoscaleThroughput": props["parameters"]["cosmosMaxAutoscaleThroughput"]["value"] if out_val("cosmosDeployed") else None,
    "startedAt": started,
    "completedAt": completed,
    "durationMs": int(dur),
    "network": {
        "bastionId": out_val("bastionId", ""),
        "vnetId": out_val("vnetId", ""),
        "subnetId": out_val("subnetId", ""),
        "nsgId": out_val("nsgId", "")
    },
    "sourceVm": out_val("sourceVm", {}),
    "targetPg18Vm": out_val("targetPg18Vm", {}),
    "targetPg19Vm": out_val("targetPg19Vm", {}),
    "cosmos": {
        "deployed": out_val("cosmosDeployed", False),
        "accountId": out_val("cosmosAccountId", ""),
        "accountName": out_val("cosmosAccountName", ""),
        "endpoint": out_val("cosmosEndpoint", ""),
        "databaseName": out_val("cosmosDatabaseName", ""),
        "verticesContainer": out_val("cosmosVerticesContainer", ""),
        "edgesContainer": out_val("cosmosEdgesContainer", ""),
        "gremlinContainer": out_val("cosmosGremlinContainer", "")
    }
}
from pathlib import Path
from deployment import observe, parameters, read, recovered_timing
if os.environ["RECOVER"] == "true":
    receipt.update(recovered_timing(deploy_doc, read(Path(os.environ["OWNER_PATH"])), os.environ["DEPLOY_NAME"],
                                    parameters(os.environ["effective"]), receipt["subscription"], rg))
observe(receipt, os.environ["effective"])
print(json.dumps(receipt))
PY
)"

write_json_receipt "$OUTPUT_PATH" "$RECEIPT_JSON"
log_info "Recorded Azure Pod deployment receipt to ${OUTPUT_PATH}"
exit 0
}

finish_deployment
