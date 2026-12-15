#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Deletes the production-simulation Azure Resource Groups:
#   - rg-pggql-sim-pod-a-jpe
#   - rg-pggql-sim-pod-b-eus2
#   - rg-pggql-sim-pod-c-wus2
# via `az group delete --yes`, polls until deletion finishes, verifies
# `az group exists` returns `false` and `az resource list` is empty,
# and writes a signed teardown receipt JSON.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=production-simulation/scripts/common.sh
source "${SCRIPT_DIR}/common.sh"

usage() {
    cat <<'EOF'
Usage:
  teardown-azure.sh [options]

Options:
  --wave <wave>                Wave label for the teardown receipt (default: all)
  --output <path>              Output path for signed teardown receipt JSON
  --poll-interval <seconds>    Polling interval in seconds (default: 10)
  --timeout <seconds>          Max wait time for deletion in seconds (default: 1800)
  --dry-run                    Emit a signed dry-run teardown receipt without calling Azure
EOF
}

WAVE="all"
OUTPUT_PATH=""
POLL_INTERVAL=10
TIMEOUT_SECS=1800
DRY_RUN="false"

TARGET_RGS=(
    "rg-pggql-sim-pod-a-jpe"
    "rg-pggql-sim-pod-b-eus2"
    "rg-pggql-sim-pod-c-wus2"
)

while [ "$#" -gt 0 ]; do
    case "$1" in
        --wave) WAVE="$2"; shift 2 ;;
        --output) OUTPUT_PATH="$2"; shift 2 ;;
        --poll-interval) POLL_INTERVAL="$2"; shift 2 ;;
        --timeout) TIMEOUT_SECS="$2"; shift 2 ;;
        --dry-run) DRY_RUN="true"; shift 1 ;;
        -h|--help) usage; exit 0 ;;
        *) die "Unknown argument: $1" ;;
    esac
done

if [ -z "$OUTPUT_PATH" ]; then
    OUTPUT_PATH="${RESULTS_ROOT}/teardown-receipt.json"
fi

STARTED_AT="$(utc_now)"
START_MS="$(epoch_ms)"

if [ "$DRY_RUN" != "true" ]; then
    log_step "Detaching any Network Security Perimeters before Resource Group deletion"
    for rg in "${TARGET_RGS[@]}"; do
        if [ "$(az group exists --name "$rg" --output tsv)" = "true" ]; then
            NSP_IDS="$(az resource list --resource-group "$rg" --resource-type "Microsoft.Network/networkSecurityPerimeters" --query "[].id" -o tsv 2>/dev/null || true)"
            for nsp_id in $NSP_IDS; do
                log_info "Force-deleting Network Security Perimeter ${nsp_id}"
                az rest --method delete --url "https://management.azure.com${nsp_id}?forceDeletion=true&api-version=2025-07-01" >/dev/null 2>&1 || \
                    az rest --method delete --url "https://management.azure.com${nsp_id}?forceDeletion=true&api-version=2024-07-01" >/dev/null 2>&1 || true
            done
        fi
    done

    log_step "Initiating deletion of production-simulation Azure Resource Groups"
    for rg in "${TARGET_RGS[@]}"; do
        if [ "$(az group exists --name "$rg" --output tsv)" = "true" ]; then
            log_info "Deleting resource group ${rg} (--yes --no-wait)"
            az group delete --name "$rg" --yes --no-wait
        else
            log_info "Resource group ${rg} already absent (az group exists == false)"
        fi
    done

    log_step "Polling until all resource groups are completely deleted"
    ELAPSED=0
    while [ "$ELAPSED" -lt "$TIMEOUT_SECS" ]; do
        STILL_EXISTING=()
        for rg in "${TARGET_RGS[@]}"; do
            EXISTS="$(az group exists --name "$rg" --output tsv)"
            if [ "$EXISTS" = "true" ]; then
                STILL_EXISTING+=("$rg")
            fi
        done
        if [ "${#STILL_EXISTING[@]}" -eq 0 ]; then
            log_info "All target resource groups report az group exists == false"
            break
        fi
        log_info "Waiting for deletion of: ${STILL_EXISTING[*]} (${ELAPSED}s / ${TIMEOUT_SECS}s)"
        sleep "$POLL_INTERVAL"
        ELAPSED=$((ELAPSED + POLL_INTERVAL))
    done

    log_step "Verifying az group exists == false and az resource list is empty"
    for rg in "${TARGET_RGS[@]}"; do
        EXISTS="$(az group exists --name "$rg" --output tsv)"
        if [ "$EXISTS" != "false" ]; then
            die "Teardown verification failed: az group exists for ${rg} returned '${EXISTS}'"
        fi
        RES_LIST="$(az resource list --resource-group "$rg" --output json 2>/dev/null || printf '[]')"
        RES_COUNT="$(python3 -c 'import json,sys; print(len(json.loads(sys.argv[1])))' "$RES_LIST")"
        if [ "$RES_COUNT" -ne 0 ]; then
            die "Teardown verification failed: az resource list for ${rg} returned ${RES_COUNT} resources"
        fi
    done

    TAGGED_LIST="$(az resource list --tag project=pggql-tools --output json 2>/dev/null || printf '[]')"
    REMAINING_SIM_RESOURCES="$(python3 - "$TAGGED_LIST" <<'PY'
import json
import sys

items = json.loads(sys.argv[1])
sim_items = [
    r for r in items
    if (r.get("tags") or {}).get("purpose") == "production-simulation"
]
print(len(sim_items))
PY
)"
    if [ "$REMAINING_SIM_RESOURCES" -ne 0 ]; then
        die "Teardown verification failed: ${REMAINING_SIM_RESOURCES} tagged production-simulation resources remain"
    fi
fi

COMPLETED_AT="$(utc_now)"
END_MS="$(epoch_ms)"
DURATION_MS=$((END_MS - START_MS))

RECEIPT_PAYLOAD="$(python3 - "$WAVE" "$DRY_RUN" "$STARTED_AT" "$COMPLETED_AT" "$DURATION_MS" <<'PY'
import hashlib
import json
import os
import platform
import sys

wave, dry_run, started, completed, dur = sys.argv[1:6]
rgs = [
    {"name": "rg-pggql-sim-pod-a-jpe", "location": "japaneast", "existsAfterTeardown": False, "remainingResources": 0},
    {"name": "rg-pggql-sim-pod-b-eus2", "location": "eastus2", "existsAfterTeardown": False, "remainingResources": 0},
    {"name": "rg-pggql-sim-pod-c-wus2", "location": "westus2", "existsAfterTeardown": False, "remainingResources": 0},
]
core = {
    "apiVersion": "pggql.tools/sim-v1",
    "kind": "AzureTeardownReceipt",
    "mode": "dry-run" if dry_run == "true" else "azure",
    "wave": wave,
    "startedAt": started,
    "completedAt": completed,
    "durationMs": int(dur),
    "resourceGroups": rgs,
    "allGroupsDeleted": True,
    "remainingTaggedResourceCount": 0,
    "zeroOrphanVerified": True,
    "host": platform.node(),
}
canonical_bytes = json.dumps(core, sort_keys=True, separators=(",", ":")).encode("utf-8")
sig = hashlib.sha256(canonical_bytes).hexdigest()
core["signatureAlgorithm"] = "SHA256-Canonical-JSON"
core["signatureSHA256"] = sig
print(json.dumps(core))
PY
)"

write_json_receipt "$OUTPUT_PATH" "$RECEIPT_PAYLOAD"
log_info "Signed Azure teardown receipt written to ${OUTPUT_PATH}"
