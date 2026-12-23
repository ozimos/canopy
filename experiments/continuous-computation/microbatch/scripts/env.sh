#!/usr/bin/env bash
set -euo pipefail

export MB_EXP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export CC_EXP_DIR="$(cd "$MB_EXP_DIR/.." && pwd)"
source "$CC_EXP_DIR/scripts/env.sh"

export MB_RESULTS_DIR="$MB_EXP_DIR/results"
mkdir -p "$MB_RESULTS_DIR" "$MB_RESULTS_DIR/pilots" "$MB_RESULTS_DIR/sustained"
