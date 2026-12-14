#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Aggregates all JSON receipts from a wave into a summary Markdown table and
# verifies every route's RootSHA256 matches the fixture's canonical RootSHA256.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=production-simulation/scripts/common.sh
source "${SCRIPT_DIR}/common.sh"

usage() {
    cat <<'EOF'
Usage:
  collect-evidence.sh [--wave <wave0|wave1|wave2|wave3|wave4>] [options]

Options:
  --wave <wave>                Wave directory under production-simulation/results/ (default: wave0)
  --results-dir <dir>          Explicit directory containing route JSON receipts
  --manifest <path>            Explicit path to fixture manifest.json
  --output-md <path>           Output Markdown summary path (default: <results-dir>/SUMMARY.md)
  --output-json <path>         Output JSON aggregate receipt (default: <results-dir>/evidence-summary.json)
EOF
}

WAVE="wave0"
RESULTS_DIR=""
MANIFEST_PATH=""
OUTPUT_MD=""
OUTPUT_JSON=""

while [ "$#" -gt 0 ]; do
    case "$1" in
        --wave) WAVE="$2"; shift 2 ;;
        --results-dir) RESULTS_DIR="$2"; shift 2 ;;
        --manifest) MANIFEST_PATH="$2"; shift 2 ;;
        --output-md) OUTPUT_MD="$2"; shift 2 ;;
        --output-json) OUTPUT_JSON="$2"; shift 2 ;;
        -h|--help) usage; exit 0 ;;
        *)
            WAVE="$1"
            shift 1
            ;;
    esac
done

if [ -z "$RESULTS_DIR" ]; then
    RESULTS_DIR="${RESULTS_ROOT}/${WAVE}"
fi
if [ -z "$OUTPUT_MD" ]; then
    OUTPUT_MD="${RESULTS_DIR}/SUMMARY.md"
fi
if [ -z "$OUTPUT_JSON" ]; then
    OUTPUT_JSON="${RESULTS_DIR}/evidence-summary.json"
fi

[ -d "$RESULTS_DIR" ] || die "Results directory not found: ${RESULTS_DIR}"

log_step "Collecting and verifying route receipts in ${RESULTS_DIR}"

python3 - "$WAVE" "$RESULTS_DIR" "$MANIFEST_PATH" "$OUTPUT_MD" "$OUTPUT_JSON" "$(utc_now)" <<'PY'
import glob
import hashlib
import json
import os
import sys

wave, results_dir, manifest_path, out_md, out_json, generated_at = sys.argv[1:7]

# Locate manifest.json if not explicitly provided
manifest_roots = {}
if not manifest_path:
    candidates = glob.glob(os.path.join(results_dir, "**", "manifest.json"), recursive=True)
    if candidates:
        manifest_path = sorted(candidates)[0]

if manifest_path and os.path.isfile(manifest_path):
    with open(manifest_path, "r", encoding="utf-8") as fh:
        mdoc = json.load(fh)
    canonical = (
        mdoc.get("RootSHA256")
        or mdoc.get("rootSHA256")
        or mdoc.get("rootSha256")
        or (mdoc.get("rangeDigest") or {}).get("RootSHA256")
        or (mdoc.get("rangeDigest") or {}).get("rootSha256")
        or ""
    )
    scale_name = mdoc.get("Scale") or mdoc.get("scale") or "default"
    if canonical:
        manifest_roots[scale_name] = canonical
        manifest_roots["default"] = canonical

receipt_files = sorted(glob.glob(os.path.join(results_dir, "*-receipt.json")))
if not receipt_files:
    print(f"ERROR: No *-receipt.json files found in {results_dir}", file=sys.stderr)
    sys.exit(1)

rows = []
failures = []

for rpath in receipt_files:
    with open(rpath, "r", encoding="utf-8") as fh:
        rec = json.load(fh)
    if rec.get("kind") in ("PodDeploymentReceipt", "AzureTeardownReceipt", "WaveEvidenceSummary"):
        continue

    route_id = rec.get("routeId") or os.path.basename(rpath).replace("-receipt.json", "")
    pod = rec.get("pod", "local")
    scale = rec.get("scale", "tiny")
    source = rec.get("source", "")
    target = rec.get("target", "")
    mode = rec.get("mode") or rec.get("faultScenario") or "clean"
    status = rec.get("status", "FAIL")
    passed = bool(rec.get("passed", status == "PASS"))

    fixture_root = (
        rec.get("fixtureRootSHA256")
        or rec.get("canonicalRootSHA256")
        or manifest_roots.get(scale)
        or manifest_roots.get("default")
        or ""
    )
    target_root = (
        rec.get("targetRootSHA256")
        or rec.get("RootSHA256")
        or rec.get("rootSHA256")
        or ""
    )

    canonical_expected = manifest_roots.get(scale) or manifest_roots.get("default") or fixture_root
    root_match = bool(target_root and canonical_expected and target_root == canonical_expected)

    dup_v = int(rec.get("duplicateVertices", 0))
    dup_e = int(rec.get("duplicateEdges", 0))
    v_cnt = int(rec.get("actualVertices", rec.get("expectedVertices", 0)))
    e_cnt = int(rec.get("actualEdges", rec.get("expectedEdges", 0)))
    dur_ms = int(rec.get("durationMs", 0))

    route_ok = passed and status == "PASS" and root_match and dup_v == 0 and dup_e == 0
    if not route_ok:
        failures.append(
            f"{route_id}: status={status} passed={passed} root_match={root_match} "
            f"(expected={canonical_expected}, got={target_root}) dup_v={dup_v} dup_e={dup_e}"
        )

    rows.append({
        "routeId": route_id,
        "pod": pod,
        "scale": scale,
        "source": source,
        "target": target,
        "mode": mode,
        "vertices": v_cnt,
        "edges": e_cnt,
        "duplicateVertices": dup_v,
        "duplicateEdges": dup_e,
        "fixtureRootSHA256": canonical_expected,
        "targetRootSHA256": target_root,
        "rootSHA256Match": root_match,
        "durationMs": dur_ms,
        "status": "PASS" if route_ok else "FAIL",
        "receiptFile": os.path.basename(rpath),
    })

all_passed = len(failures) == 0 and len(rows) > 0

md_lines = [
    f"# Production Simulation Evidence Summary — `{wave}`",
    "",
    f"- **Generated At**: `{generated_at}`",
    f"- **Results Directory**: `{results_dir}`",
    f"- **Total Routes Evaluated**: `{len(rows)}`",
    f"- **Overall Status**: `{'PASS' if all_passed else 'FAIL'}`",
    "",
    "| Route ID | Pod | Scale | Source | Target | Mode / Fault | Vertices | Edges | Dup V/E | Fixture `RootSHA256` | Target `RootSHA256` | Parity | Duration (ms) | Status |",
    "| --- | --- | --- | --- | --- | --- | ---: | ---: | ---: | --- | --- | --- | ---: | --- |",
]

for r in rows:
    fix_short = r["fixtureRootSHA256"][:16] + "..." if len(r["fixtureRootSHA256"]) > 16 else r["fixtureRootSHA256"]
    tgt_short = r["targetRootSHA256"][:16] + "..." if len(r["targetRootSHA256"]) > 16 else r["targetRootSHA256"]
    parity = "MATCH" if r["rootSHA256Match"] else "MISMATCH"
    md_lines.append(
        f"| `{r['routeId']}` | `{r['pod']}` | `{r['scale']}` | `{r['source']}` | `{r['target']}` | `{r['mode']}` | "
        f"{r['vertices']} | {r['edges']} | {r['duplicateVertices']}/{r['duplicateEdges']} | "
        f"`{fix_short}` | `{tgt_short}` | `{parity}` | {r['durationMs']} | **{r['status']}** |"
    )

md_lines.append("")
if failures:
    md_lines.append("## Failures")
    md_lines.append("")
    for f in failures:
        md_lines.append(f"- {f}")
    md_lines.append("")

os.makedirs(os.path.dirname(os.path.abspath(out_md)), exist_ok=True)
with open(out_md, "w", encoding="utf-8") as fh:
    fh.write("\n".join(md_lines))

summary_payload = {
    "apiVersion": "pggql.tools/sim-v1",
    "kind": "WaveEvidenceSummary",
    "wave": wave,
    "generatedAt": generated_at,
    "totalRoutes": len(rows),
    "passedRoutes": sum(1 for r in rows if r["status"] == "PASS"),
    "failedRoutes": sum(1 for r in rows if r["status"] != "PASS"),
    "allRootSHA256Matched": all(r["rootSHA256Match"] for r in rows),
    "passed": all_passed,
    "status": "PASS" if all_passed else "FAIL",
    "routes": rows,
    "failures": failures,
}
canonical = json.dumps(summary_payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
summary_payload["receiptSHA256"] = hashlib.sha256(canonical).hexdigest()

with open(out_json, "w", encoding="utf-8") as fh:
    json.dump(summary_payload, fh, indent=2)
    fh.write("\n")

if not all_passed:
    print("ERROR: Evidence verification failed:", file=sys.stderr)
    for f in failures:
        print(f"  - {f}", file=sys.stderr)
    sys.exit(1)

print(f"All {len(rows)} routes PASSED and matched canonical RootSHA256.")
PY

log_info "Markdown summary written to ${OUTPUT_MD}"
log_info "JSON summary written to ${OUTPUT_JSON}"
