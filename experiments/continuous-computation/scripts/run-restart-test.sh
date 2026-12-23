#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"

cd "$CC_EXP_DIR"
mkdir -p results

TAG="wkr-$(date +%s)"
export JAVA_TOOL_OPTIONS="-Xmx1g -XX:MaxMetaspaceSize=512m"

echo "[1/4] Testing PostgreSQL rollback, outbox durability, and replay..."
PG_REC=$(clojure -M -m cc.main recovery-pg | tail -n 1)

echo "[2/4] Seeding Rama recovery tenant ($TAG) via stream-ack and microbatch..."
RAMA_SEED=$(clojure -M -m cc.main recovery-rama-seed "$TAG" | tail -n 1)

echo "[3/4] Killing isolated Rama worker process (supervisor must restart it)..."
find_worker_pid() {
  pgrep -f "rpl\.rama\.distributed\.daemon\.worker.*${CC_RAMA_DATA}" | head -n 1 || \
  pgrep -f "rpl\.rama\.distributed\.daemon\.worker.*${CC_RAMA_HOME}" | head -n 1 || \
  pgrep -f "worker.*${CC_RAMA_DATA}" | head -n 1 || \
  pgrep -f "worker.*${CC_RAMA_HOME}" | head -n 1 || true
}
WORKER_PID=$(find_worker_pid)
if [[ -z "$WORKER_PID" ]]; then
  echo "Could not locate isolated Rama worker PID" >&2
  ps aux | grep "$CC_RUN_DIR" | grep -v grep >&2 || true
  exit 1
fi
echo "  Sending SIGKILL to isolated worker PID $WORKER_PID"
kill -KILL "$WORKER_PID"

# Wait for supervisor to spawn a new worker PID
NEW_PID=""
for i in $(seq 1 60); do
  CAND=$(find_worker_pid)
  if [[ -n "$CAND" && "$CAND" != "$WORKER_PID" ]]; then
    NEW_PID="$CAND"
    break
  fi
  sleep 1
done
echo "  Supervisor launched replacement worker PID: ${NEW_PID:-unknown}"

echo "[4/4] Verifying Rama survived state, duplicate replay, and post-restart writes..."
RAMA_REC=$(clojure -M -m cc.main recovery-rama-verify "$TAG" | tail -n 1)

python3 - "$PG_REC" "$RAMA_SEED" "$RAMA_REC" > results/recovery.json <<'PY'
import json, sys, datetime
out = {
  "date": datetime.datetime.now(datetime.timezone.utc).isoformat(),
  "pg": json.loads(sys.argv[1]),
  "rama_seed": json.loads(sys.argv[2]),
  "rama_after_worker_kill": json.loads(sys.argv[3]),
}
print(json.dumps(out, indent=2))
PY
cat results/recovery.json
