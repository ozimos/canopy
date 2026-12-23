#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"

rm -rf "$CC_RAMA_HOME/logs" "$CC_RAMA_DATA" "$CC_RAMA_HOME/local-zk"
mkdir -p "$CC_RAMA_HOME/logs" "$CC_RAMA_DATA"

# Build an isolated RAMA_HOME without mutating /opt/rama.
ln -sfn "$CC_RAMA_DIST/rama.jar" "$CC_RAMA_HOME/rama.jar"
ln -sfn "$CC_RAMA_DIST/lib" "$CC_RAMA_HOME/lib"
cp -f "$CC_RAMA_DIST/rama" "$CC_RAMA_HOME/rama"
chmod +x "$CC_RAMA_HOME/rama"
cp -f "$CC_RAMA_DIST/log4j2.properties" "$CC_RAMA_HOME/log4j2.properties"

cat > "$CC_RAMA_HOME/rama.yaml" <<YAML
conductor.host: "127.0.0.1"
conductor.port: ${CC_RAMA_PORT}
cluster.ui.port: ${CC_RAMA_UI_PORT}
supervisor.host: "127.0.0.1"
supervisor.port.range: [${CC_RAMA_SUP_PORT_MIN}, ${CC_RAMA_SUP_PORT_MAX}]
local.dir: "${CC_RAMA_DATA}"
zookeeper.servers: ["127.0.0.1"]
zookeeper.port: ${CC_RAMA_ZK_PORT}
zookeeper.root: "${CC_RAMA_ZK_ROOT}"
conductor.child.opts: "-Xmx768m -Xss16m -Djava.net.preferIPv4Stack=true"
supervisor.child.opts: "-Xmx512m -Djava.net.preferIPv4Stack=true"
worker.child.opts: "-Xmx2048m -Xss16m -Djava.net.preferIPv4Stack=true"
worker.max.direct.memory.size: "1g"
YAML

# Override global JAVA_TOOL_OPTIONS so child JVMs stay bounded.
export JAVA_TOOL_OPTIONS="-Xmx512m -XX:MaxMetaspaceSize=512m"

start_svc() {
  local svc="$1"
  (cd "$CC_RAMA_HOME" && exec ./rama "$svc") </dev/null >/dev/null 2>&1 &
  echo $! > "$CC_PID_DIR/rama-${svc}.pid"
}

wait_log() {
  local file="$1" pattern="$2" timeout="${3:-120}"
  for i in $(seq 1 "$timeout"); do
    if grep -q "$pattern" "$file" 2>/dev/null; then
      return 0
    fi
    sleep 1
  done
  echo "Timed out waiting for '$pattern' in $file" >&2
  tail -n 30 "$file" 2>/dev/null >&2 || true
  return 1
}

echo "Starting isolated ZooKeeper (${CC_RAMA_ZK_PORT}), conductor (${CC_RAMA_PORT}), supervisor (${CC_RAMA_SUP_PORT_MIN}-${CC_RAMA_SUP_PORT_MAX})..."
start_svc devZookeeper
sleep 3
start_svc conductor
wait_log "$CC_RAMA_HOME/logs/conductor.log" "Conductor started successfully" 120
start_svc supervisor
wait_log "$CC_RAMA_HOME/logs/supervisor.log" "Supervisor" 90
python3 - "$CC_RAMA_PORT" "$CC_RAMA_ZK_PORT" <<'PY'
import socket, sys, time
for p in (int(sys.argv[1]), int(sys.argv[2])):
    ok = False
    for _ in range(30):
        try:
            with socket.create_connection(("127.0.0.1", p), timeout=1):
                ok = True
                break
        except OSError:
            time.sleep(0.5)
    if not ok:
        raise SystemExit(f"Port {p} not listening")
PY
echo "Isolated Rama cluster is up (conductor 127.0.0.1:${CC_RAMA_PORT}, zk 127.0.0.1:${CC_RAMA_ZK_PORT})"
