#!/usr/bin/env bash
# Builds mb.jar and deploys ONE isolated single-topology module with verified dynamic options.
# Usage: deploy-one.sh <mb-13p|mb-cons|stream-13p|stream-cons> <default|low-latency|batch-tuned>
set -euo pipefail
source "$(dirname "$0")/env.sh"

KIND="${1:?module kind required (mb-13p|mb-cons|stream-13p|stream-cons)}"
PROFILE="${2:-default}"

case "$KIND" in
  mb-13p)      MOD_CLASS="mb.module/Mb13P";      TOPO="workforce-mb" ;;
  mb-cons)     MOD_CLASS="mb.module/MbCons";     TOPO="workforce-mb" ;;
  stream-13p)  MOD_CLASS="mb.module/Stream13P";  TOPO="workforce" ;;
  stream-cons) MOD_CLASS="mb.module/StreamCons"; TOPO="workforce" ;;
  *) echo "Unknown kind: $KIND" >&2; exit 1 ;;
esac

cd "$MB_EXP_DIR"
mkdir -p target
rm -f target/mb.jar
jar cf target/mb.jar \
  -C "$CC_EXP_DIR/src" cc/model.clj \
  -C "$CC_EXP_DIR/src" cc/module.clj \
  -C "$MB_EXP_DIR/src" mb/module.clj

export JAVA_TOOL_OPTIONS="-Xmx512m -XX:MaxMetaspaceSize=512m"

# If a previous module was deployed, restart the isolated Rama cluster cleanly so
# zero RocksDB state or residual dynamic options carry over between configurations.
ACTIVE_FILE="$CC_RUN_DIR/active-module"
if [[ -f "$ACTIVE_FILE" ]]; then
  echo "Restarting isolated Rama cluster for clean module swap (previous: $(cat "$ACTIVE_FILE"))..."
  rm -f "$ACTIVE_FILE"
  "$CC_EXP_DIR/scripts/stop-cluster.sh"
  "$CC_EXP_DIR/scripts/start-cluster.sh"
fi

TOPO_OPTS=()
DEPOT_OPTS=()
PSTATE_OPTS=()

case "$PROFILE" in
  default)
    ;;
  low-latency)
    if [[ "$KIND" == mb-* ]]; then
      TOPO_OPTS=(--topologyOptions "${TOPO},topology.microbatch.ack.delay.base.millis=0;${TOPO},topology.microbatch.ack.delay.step.millis=0;${TOPO},topology.microbatch.empty.sleep.time.millis=1;${TOPO},topology.microbatch.poll.new.data.frequency.millis=1;${TOPO},topology.microbatch.force.delay.millis=0")
      DEPOT_OPTS=(--depotOptions "*events,depot.minimum.append.flush.millis=0;*events,depot.microbatch.max.records=100")
    else
      DEPOT_OPTS=(--depotOptions "*events,depot.minimum.append.flush.millis=0")
    fi
    ;;
  batch-tuned)
    if [[ "$KIND" == mb-* ]]; then
      TOPO_OPTS=(--topologyOptions "${TOPO},topology.microbatch.ack.delay.base.millis=2;${TOPO},topology.microbatch.ack.delay.step.millis=2;${TOPO},topology.microbatch.empty.sleep.time.millis=5;${TOPO},topology.microbatch.poll.new.data.frequency.millis=2;${TOPO},topology.microbatch.force.delay.millis=0")
      DEPOT_OPTS=(--depotOptions "*events,depot.minimum.append.flush.millis=5;*events,depot.microbatch.max.records=1000;*events,depot.append.batch.max.size=200")
    else
      echo "batch-tuned profile only applies to mb-* modules" >&2
      exit 1
    fi
    ;;
  *)
    echo "Unknown profile: $PROFILE" >&2; exit 1 ;;
esac

echo "Deploying $MOD_CLASS (profile=$PROFILE, tasks=$CC_RAMA_TASKS, threads=$CC_RAMA_THREADS, workers=$CC_RAMA_WORKERS)..."
(cd "$CC_RAMA_HOME" && ./rama deploy --action launch \
  --module "$MOD_CLASS" \
  --jar "$MB_EXP_DIR/target/mb.jar" \
  --tasks "$CC_RAMA_TASKS" \
  --threads "$CC_RAMA_THREADS" \
  --workers "$CC_RAMA_WORKERS" \
  --replicationFactor 1 \
  "${TOPO_OPTS[@]}" "${DEPOT_OPTS[@]}" "${PSTATE_OPTS[@]}")

for i in $(seq 1 120); do
  if grep -q "Launch of module ${MOD_CLASS} complete" "$CC_RAMA_HOME/logs/conductor.log" 2>/dev/null; then
    echo "$MOD_CLASS" > "$ACTIVE_FILE"
    echo "Ready: $MOD_CLASS ($PROFILE)"
    exit 0
  fi
  sleep 1
done

echo "Timed out waiting for $MOD_CLASS launch" >&2
tail -n 40 "$CC_RAMA_HOME/logs/conductor.log" >&2 || true
exit 1
