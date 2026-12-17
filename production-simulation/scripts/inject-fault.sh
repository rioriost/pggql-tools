#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=production-simulation/scripts/common.sh
source "${SCRIPT_DIR}/common.sh"

usage() {
    cat <<'EOF'
Usage:
  inject-fault.sh --scenario <F1|F2|F3|F4|F1+F2|F3+F4|429> [options]

Options:
  --scenario <F1|F2|F3|F4|F1+F2|F3+F4|429>                Fault scenario code (required)
  --wave <wave0|wave1|wave2|wave3|wave4>  Wave identifier (default: wave0)
  --pod <local|pod-a|pod-b|pod-c>         Pod identifier (default: local)
  --scale <tiny|P0|P1|P2|P3>              Scale identifier (default: tiny)
  --source <csv|postgres|age|neo4j44|neo4j526|cosmos|gremlin>
  --target <pg18|pg19>                    Target identifier (default: pg18)
  --fixture-dir <dir>                     Fixture directory containing manifest.json
  --source-dsn <dsn>                      Source PostgreSQL/AGE DSN
  --source-uri <uri>                      Source Neo4j Bolt URI or Cosmos endpoint
  --target-dsn <dsn>                      Target PostgreSQL DSN
  --source-container <name>               Source container name (for F2 driver)
  --target-container <name>               Target container name (for F3 driver)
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

extra=()
while [ "$#" -gt 0 ]; do
    case "$1" in
        --continue-reboot) extra+=(--continue-reboot); shift ;;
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

[ -n "$SCENARIO" ] || die "--scenario <F1|F2|F3|F4|F1+F2|F3+F4|429> is required"
[ -n "$FIXTURE_DIR" ] || die "--fixture-dir <dir> is required"
[ -n "$TARGET_DSN" ] || die "--target-dsn <dsn> is required"

NORM_SCALE="$(printf '%s' "$SCALE" | tr '[:upper:]' '[:lower:]')"
NORM_SCENARIO="$(printf '%s' "$SCENARIO" | tr '[:lower:]' '[:upper:]')"

start_run
ensure_binaries_built
export PGGQL_TARGET_DSN="$TARGET_DSN" PGGQL_SRC_DSN="$SOURCE_DSN" PGGQL_SRC_URI="$SOURCE_URI"
export SOURCE_CONTAINER TARGET_CONTAINER
if [ -n "$OUTPUT_RECEIPT" ]; then extra+=(--output "$OUTPUT_RECEIPT"); fi
exec python3 "$SCRIPT_DIR/route.py" --wave "$WAVE" --pod "$POD" --scale "$NORM_SCALE" \
    --scenario "$NORM_SCENARIO" --fixture "$FIXTURE_DIR" --source "$SOURCE_KIND" --target "$TARGET_ID" \
    "${extra[@]+"${extra[@]}"}"
