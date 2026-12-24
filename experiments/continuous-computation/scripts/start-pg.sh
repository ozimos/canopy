#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"

if [[ -f "$CC_PG_DATA/postmaster.pid" ]] && "$CC_PG_BIN/pg_isready" -h 127.0.0.1 -p "$CC_PG_PORT" >/dev/null 2>&1; then
  echo "Isolated PostgreSQL already running on port $CC_PG_PORT"
  exit 0
fi

rm -rf "$CC_PG_DATA"
mkdir -p "$CC_PG_DATA"
chmod 700 "$CC_PG_DATA"

PWFILE="$CC_RUN_DIR/pg.pw"
printf '%s\n' "$CC_PG_PASSWORD" > "$PWFILE"
chmod 600 "$PWFILE"

# initdb refuses to run as root; run as postgres user if root, else current user.
if [[ "$(id -u)" -eq 0 ]]; then
  chown postgres:postgres "$CC_PG_DATA" "$PWFILE"
  su -s /bin/bash postgres -c "'$CC_PG_BIN/initdb' -D '$CC_PG_DATA' -U '$CC_PG_USER' --pwfile='$PWFILE' --encoding=UTF8 --locale=C.UTF-8 --auth=scram-sha-256 >/dev/null"
else
  "$CC_PG_BIN/initdb" -D "$CC_PG_DATA" -U "$CC_PG_USER" --pwfile="$PWFILE" --encoding=UTF8 --locale=C.UTF-8 --auth=scram-sha-256 >/dev/null
fi
rm -f "$PWFILE"

cat >> "$CC_PG_DATA/postgresql.conf" <<CONF
listen_addresses = '127.0.0.1'
port = ${CC_PG_PORT}
max_connections = 80
shared_buffers = 256MB
work_mem = 16MB
maintenance_work_mem = 64MB
wal_level = replica
fsync = on
synchronous_commit = on
full_page_writes = on
checkpoint_timeout = 10min
max_wal_size = 1GB
logging_collector = off
CONF

if [[ "$(id -u)" -eq 0 ]]; then
  chmod 755 "$CC_RUN_DIR"
  touch "$CC_RUN_DIR/pg.log"
  chown postgres:postgres "$CC_PG_DATA/postgresql.conf" "$CC_RUN_DIR/pg.log"
  su -s /bin/bash postgres -c "'$CC_PG_BIN/pg_ctl' -D '$CC_PG_DATA' -l '$CC_RUN_DIR/pg.log' start >/dev/null"
else
  "$CC_PG_BIN/pg_ctl" -D "$CC_PG_DATA" -l "$CC_RUN_DIR/pg.log" start >/dev/null
fi

for i in $(seq 1 30); do
  if "$CC_PG_BIN/pg_isready" -h 127.0.0.1 -p "$CC_PG_PORT" >/dev/null 2>&1; then
    break
  fi
  sleep 0.5
done

PGPASSWORD="$CC_PG_PASSWORD" createdb -h 127.0.0.1 -p "$CC_PG_PORT" -U "$CC_PG_USER" "$CC_PG_DB"
echo "Started isolated PostgreSQL 16 on 127.0.0.1:${CC_PG_PORT}/${CC_PG_DB}"
