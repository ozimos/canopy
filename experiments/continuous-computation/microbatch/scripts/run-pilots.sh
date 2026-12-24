#!/usr/bin/env bash
# Stage 1: Module verification, effective-option capture, and short open-loop pilots
# (10s warmup + 20s steady-state + separate drain) under the shared benchmark lock.
set -euo pipefail
source "$(dirname "$0")/env.sh"

cd "$MB_EXP_DIR"
mkdir -p "$MB_RESULTS_DIR/pilots"

cleanup() {
  echo "Cleaning up isolated services..."
  "$CC_EXP_DIR/scripts/stop-cluster.sh" || true
  "$CC_EXP_DIR/scripts/stop-pg.sh" || true
}
trap cleanup EXIT

run_pilot() {
  local name="$1"; shift
  local out="$MB_RESULTS_DIR/pilots/${name}.json"
  if [[ -f "$out" && "${FORCE_RERUN:-0}" != "1" ]]; then
    echo "=== SKIP PILOT $name (already recorded) ==="
    return 0
  fi
  echo "=== PILOT $name ==="
  clojure -M -m mb.main run "$@" --warmup 10 --steady 20 --out "$out" >/dev/null
  python3 - "$out" <<'PY'
import json, sys
r = json.load(open(sys.argv[1]))
ap = r["append_ack_ms"]; av = r["applied_vis_ms"]; rd = r["read_ms"]
print(f"  rate={r['offered_rate_ops_s']:.0f} sched={r['scheduled']} admit={r['admitted']} shed={r['shed']} "
      f"app={r['append_rate_ops_s']:.1f} apl={r['applied_rate_ops_s']:.1f} "
      f"app_p50/p95={ap['p50']:.1f}/{ap['p95']:.1f}ms vis_p50/p95/p99={av['p50']:.1f}/{av['p95']:.1f}/{av['p99']:.1f}ms "
      f"rd_p50/p95={rd['p50']:.2f}/{rd['p95']:.2f}ms drain={r['drain_ms']:.0f}ms "
      f"torn={r['torn_reads']}/{r['extended_torn_reads']} miss={r['missing_after_drain']} dup={r['duplicate_replay_noop']} "
      f"src_lim={r['source_limited']} tiers={r['tiers']['strict_interactive']}/{r['tiers']['interactive_dashboard']}/{r['tiers']['near_realtime_analytics']}")
PY
}

flock "$CC_BENCH_LOCK" bash -c "
  set -euo pipefail
  source '$MB_EXP_DIR/scripts/env.sh'
  cd '$MB_EXP_DIR'
  echo 'Lock acquired; loadavg:' \$(cat /proc/loadavg)
  '$CC_EXP_DIR/scripts/start-pg.sh'
  '$CC_EXP_DIR/scripts/start-cluster.sh'
  export JAVA_TOOL_OPTIONS='-Xmx1g -XX:MaxMetaspaceSize=512m'

  $(declare -f run_pilot)

  # 1. PostgreSQL controls (skip already-saved pilots if SKIP_PG=1)
  if [[ "${SKIP_PG:-0}" != "1" ]]; then
    run_pilot pg-async1-dist16-r100  --mode pg-async --traffic dist-16 --rate 100  --max-in-flight 256 --pg-workers 1
    run_pilot pg-async1-dist16-r400  --mode pg-async --traffic dist-16 --rate 400  --max-in-flight 256 --pg-workers 1
    run_pilot pg-async1-hot1-r150    --mode pg-async --traffic hot-1   --rate 150  --max-in-flight 256 --pg-workers 1
    run_pilot pg-async4-dist16-r400  --mode pg-async --traffic dist-16 --rate 400  --max-in-flight 256 --pg-workers 4
    run_pilot pg-async4-dist16-r1000 --mode pg-async --traffic dist-16 --rate 1000 --max-in-flight 256 --pg-workers 4
  fi

  # 2. Rama consolidated microbatch (default, low-latency, batch-tuned)
  '$MB_EXP_DIR/scripts/deploy-one.sh' mb-cons default
  clojure -M -m mb.main verify mb-cons | tail -n 1 > '$MB_RESULTS_DIR/verify-mb-cons-default.json'
  cat '$MB_RESULTS_DIR/verify-mb-cons-default.json'
  run_pilot mb-cons-def-dist16-r40  --mode mb-cons-default --traffic dist-16 --rate 40  --max-in-flight 256
  run_pilot mb-cons-def-dist16-r120 --mode mb-cons-default --traffic dist-16 --rate 120 --max-in-flight 256
  run_pilot mb-cons-def-hot1-r60    --mode mb-cons-default --traffic hot-1   --rate 60  --max-in-flight 256

  '$MB_EXP_DIR/scripts/deploy-one.sh' mb-cons low-latency
  clojure -M -m mb.main verify mb-cons | tail -n 1 > '$MB_RESULTS_DIR/verify-mb-cons-low-latency.json'
  cat '$MB_RESULTS_DIR/verify-mb-cons-low-latency.json'
  run_pilot mb-cons-tun-dist16-r40  --mode mb-cons-tuned --traffic dist-16 --rate 40  --max-in-flight 256
  run_pilot mb-cons-tun-dist16-r120 --mode mb-cons-tuned --traffic dist-16 --rate 120 --max-in-flight 256
  run_pilot mb-cons-tun-dist16-r300 --mode mb-cons-tuned --traffic dist-16 --rate 300 --max-in-flight 256
  run_pilot mb-cons-tun-hot1-r60    --mode mb-cons-tuned --traffic hot-1   --rate 60  --max-in-flight 256

  '$MB_EXP_DIR/scripts/deploy-one.sh' mb-cons batch-tuned
  clojure -M -m mb.main verify mb-cons | tail -n 1 > '$MB_RESULTS_DIR/verify-mb-cons-batch-tuned.json'
  run_pilot mb-cons-bat-dist16-r120 --mode mb-cons-batch --traffic dist-16 --rate 120 --max-in-flight 256
  run_pilot mb-cons-bat-dist16-r300 --mode mb-cons-batch --traffic dist-16 --rate 300 --max-in-flight 256

  # 3. Rama 13-PState microbatch (default vs low-latency)
  '$MB_EXP_DIR/scripts/deploy-one.sh' mb-13p default
  clojure -M -m mb.main verify mb-13p | tail -n 1 > '$MB_RESULTS_DIR/verify-mb-13p-default.json'
  run_pilot mb-13p-def-dist16-r40   --mode mb-13p-default --traffic dist-16 --rate 40  --max-in-flight 256

  '$MB_EXP_DIR/scripts/deploy-one.sh' mb-13p low-latency
  clojure -M -m mb.main verify mb-13p | tail -n 1 > '$MB_RESULTS_DIR/verify-mb-13p-low-latency.json'
  run_pilot mb-13p-tun-dist16-r40   --mode mb-13p-tuned --traffic dist-16 --rate 40  --max-in-flight 256
  run_pilot mb-13p-tun-dist16-r120  --mode mb-13p-tuned --traffic dist-16 --rate 120 --max-in-flight 256

  # 4. Rama stream controls (consolidated vs 13-PState)
  '$MB_EXP_DIR/scripts/deploy-one.sh' stream-cons default
  clojure -M -m mb.main verify stream-cons | tail -n 1 > '$MB_RESULTS_DIR/verify-stream-cons.json'
  run_pilot stream-cons-ack-dist16-r40  --mode stream-cons-ack    --traffic dist-16 --rate 40  --max-in-flight 64
  run_pilot stream-cons-ack-dist16-r120 --mode stream-cons-ack    --traffic dist-16 --rate 120 --max-in-flight 64
  run_pilot stream-cons-app-dist16-r120 --mode stream-cons-append --traffic dist-16 --rate 120 --max-in-flight 256
  run_pilot stream-cons-app-dist16-r300 --mode stream-cons-append --traffic dist-16 --rate 300 --max-in-flight 256

  '$MB_EXP_DIR/scripts/deploy-one.sh' stream-13p default
  clojure -M -m mb.main verify stream-13p | tail -n 1 > '$MB_RESULTS_DIR/verify-stream-13p.json'
  run_pilot stream-13p-ack-dist16-r40   --mode stream-13p-ack     --traffic dist-16 --rate 40  --max-in-flight 64

  echo '=== ALL PILOTS COMPLETE ==='
"
python3 "$MB_EXP_DIR/scripts/summarize.py" "$MB_RESULTS_DIR"
