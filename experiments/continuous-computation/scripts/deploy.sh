#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"

cd "$CC_EXP_DIR"
mkdir -p target
rm -f target/cc.jar
jar cf target/cc.jar -C src cc/model.clj -C src cc/module.clj

export JAVA_TOOL_OPTIONS="-Xmx512m -XX:MaxMetaspaceSize=512m"
(cd "$CC_RAMA_HOME" && ./rama deploy --action launch \
  --module cc.module/WorkforceModule \
  --jar "$CC_EXP_DIR/target/cc.jar" \
  --tasks "$CC_RAMA_TASKS" \
  --threads "$CC_RAMA_THREADS" \
  --workers "$CC_RAMA_WORKERS" \
  --replicationFactor 1)

for i in $(seq 1 120); do
  if grep -q "Launch of module cc.module/WorkforceModule complete" "$CC_RAMA_HOME/logs/conductor.log" 2>/dev/null; then
    echo "Deployed cc.module/WorkforceModule (tasks=${CC_RAMA_TASKS}, threads=${CC_RAMA_THREADS}, workers=${CC_RAMA_WORKERS})"
    exit 0
  fi
  sleep 1
done

echo "Timed out waiting for module launch" >&2
tail -n 40 "$CC_RAMA_HOME/logs/conductor.log" >&2 || true
exit 1
