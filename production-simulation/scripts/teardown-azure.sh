#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
source "$SCRIPT_DIR/common.sh"
start_run cloud
exec python3 "$SCRIPT_DIR/ownership.py" "$@"
