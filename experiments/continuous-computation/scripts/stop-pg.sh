#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"

if [[ -d "$CC_PG_DATA" ]]; then
  if [[ "$(id -u)" -eq 0 ]]; then
    su -s /bin/bash postgres -c "'$CC_PG_BIN/pg_ctl' -D '$CC_PG_DATA' -m immediate stop >/dev/null 2>&1" || true
  else
    "$CC_PG_BIN/pg_ctl" -D "$CC_PG_DATA" -m immediate stop >/dev/null 2>&1 || true
  fi
  rm -rf "$CC_PG_DATA" "$CC_RUN_DIR/pg.log"
fi
echo "Stopped isolated PostgreSQL on port $CC_PG_PORT"
