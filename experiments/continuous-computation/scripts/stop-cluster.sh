#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"

# Kill ONLY processes launched from our isolated CC_RAMA_HOME / CC_RAMA_DATA.
pkill -TERM -f "$CC_RAMA_HOME" 2>/dev/null || true
pkill -TERM -f "$CC_RAMA_DATA" 2>/dev/null || true
sleep 2
pkill -KILL -f "$CC_RAMA_HOME" 2>/dev/null || true
pkill -KILL -f "$CC_RAMA_DATA" 2>/dev/null || true

rm -rf "$CC_RAMA_HOME" "$CC_RAMA_DATA" "$CC_PID_DIR"
echo "Stopped and cleaned up isolated Rama cluster ($CC_RUN_DIR)"
