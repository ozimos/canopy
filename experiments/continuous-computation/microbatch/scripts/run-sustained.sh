#!/usr/bin/env bash
# Stage 2: Sustained open-loop continuous ingestion (20s warmup + 120s steady + separate drain)
# with counterbalanced repeats near the Rama stream-vs-microbatch boundary, plus MbCons
# worker SIGKILL recovery verification, all serialized on the shared benchmark lock.
set -euo pipefail
source "$(dirname "$0")/env.sh"

cd "$MB_EXP_DIR"
mkdir -p "$MB_RESULTS_DIR/sustained"

cleanup() {
  echo "Cleaning up isolated services..."
  "$CC_EXP_DIR/scripts/stop-cluster.sh" || true
  "$CC_EXP_DIR/scripts/stop-pg.sh" || true
}
trap cleanup EXIT

run_sust() {
  local name="$1"; shift
  local out="$MB_RESULTS_DIR/sustained/${name}.json"
  if [[ -f "$out" && "${FORCE_RERUN:-0}" != "1" ]]; then
    echo "=== SKIP SUSTAINED $name (already recorded) ==="
    return 0
  fi
  echo "=== SUSTAINED $name (20s warmup + 120s steady) ==="
  clojure -M -m mb.main run "$@" --warmup 20 --steady 120 --out "$out" >/dev/null
  python3 - "$out" <<'PY'
import json, sys
r = json.load(open(sys.argv[1]))
ap = r["append_ack_ms"]; av = r["applied_vis_ms"]; rd = r["read_ms"]
bs = r.get("buckets", [])
bl = [b["backlog"] for b in bs] if bs else [0]
rss = [b["rss_mb"] for b in bs] if bs else [0]
print(f"  rate={r['offered_rate_ops_s']:.0f} sched={r['scheduled']} admit={r['admitted']} shed={r['shed']} "
      f"app={r['append_rate_ops_s']:.1f} apl={r['applied_rate_ops_s']:.1f} "
      f"app_p50/p95={ap['p50']:.1f}/{ap['p95']:.1f}ms vis_p50/p95/p99={av['p50']:.1f}/{av['p95']:.1f}/{av['p99']:.1f}ms "
      f"rd_p50/p95={rd['p50']:.2f}/{rd['p95']:.2f}ms drain={r['drain_ms']:.0f}ms "
      f"bl={min(bl)}/{max(bl)}/{bl[-1]}(run={r['backlog_runaway']}) rss={min(rss):.0f}-{max(rss):.0f}MiB "
      f"torn={r['torn_reads']}/{r['extended_torn_reads']} miss={r['missing_after_drain']} dup={r['duplicate_replay_noop']} "
      f"tiers={r['tiers']['strict_interactive']}/{r['tiers']['interactive_dashboard']}/{r['tiers']['near_realtime_analytics']}")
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

  $(declare -f run_sust)

  # 1. PostgreSQL controls (repeatable read asserted inside every read tx)
  run_sust pg-tx-dist16-r400-s120      --mode pg-tx    --traffic dist-16 --rate 400 --max-in-flight 64
  run_sust pg-async4-dist16-r400-s120  --mode pg-async --traffic dist-16 --rate 400 --max-in-flight 256 --pg-workers 4
  run_sust pg-tx-hot1-r150-s120        --mode pg-tx    --traffic hot-1   --rate 150 --max-in-flight 64

  # 2. Rama consolidated microbatch (default) — dist-16 @ 40 (rep 1), @ 75 (near ceiling), hot-1 @ 50
  '$MB_EXP_DIR/scripts/deploy-one.sh' mb-cons default
  run_sust mb-cons-def-dist16-r40-rep1 --mode mb-cons-default --traffic dist-16 --rate 40 --max-in-flight 256
  run_sust mb-cons-def-dist16-r75-s120 --mode mb-cons-default --traffic dist-16 --rate 75 --max-in-flight 256
  run_sust mb-cons-def-hot1-r50-s120   --mode mb-cons-default --traffic hot-1   --rate 50 --max-in-flight 256

  # 3. Worker SIGKILL crash & restart recovery on MbCons (consolidated microbatch)
  if [[ -f '$MB_RESULTS_DIR/recovery-mb-cons.json' && '${FORCE_RERUN:-0}' != '1' ]]; then
    echo '=== SKIP RECOVERY mb-cons (already recorded) ==='
  else
    echo '=== RECOVERY mb-cons (worker SIGKILL) ==='
    TAG=\"mb-\$(date +%s)\"
    SEED_OUT=\$(clojure -M -m mb.main recovery-seed mb-cons \"\$TAG\" | tail -n 1)
    WPID=\$(ps -eo pid,comm,args --no-headers | awk '\$2==\"java\" && /canopy-cc-run\\/rama-/ && /worker/ {print \$1; exit}' || true)
    if [[ -n \"\$WPID\" ]]; then
      echo \"  Killing isolated worker PID \$WPID\"
      kill -KILL \"\$WPID\"
      sleep 2
      VER_OUT=\$(clojure -M -m mb.main recovery-verify mb-cons \"\$TAG\" | tail -n 1)
      python3 - \"\$SEED_OUT\" \"\$VER_OUT\" > '$MB_RESULTS_DIR/recovery-mb-cons.json' <<'PY'
import json, sys, datetime
print(json.dumps({
  'date': datetime.datetime.now(datetime.timezone.utc).isoformat(),
  'seed': json.loads(sys.argv[1]),
  'after_worker_kill': json.loads(sys.argv[2]),
}, indent=2))
PY
      cat '$MB_RESULTS_DIR/recovery-mb-cons.json'
    else
      echo '  WARNING: Could not locate isolated worker PID' >&2
      exit 1
    fi
  fi

  # 4. Rama consolidated microbatch (low-latency tuned)
  '$MB_EXP_DIR/scripts/deploy-one.sh' mb-cons low-latency
  run_sust mb-cons-tun-dist16-r40-s120 --mode mb-cons-tuned --traffic dist-16 --rate 40 --max-in-flight 256

  # 5. Rama consolidated stream control (rep 1 & counterbalanced rep 2)
  '$MB_EXP_DIR/scripts/deploy-one.sh' stream-cons default
  run_sust stream-cons-ack-dist16-r40-rep1 --mode stream-cons-ack --traffic dist-16 --rate 40 --max-in-flight 64
  run_sust stream-cons-ack-dist16-r40-rep2 --mode stream-cons-ack --traffic dist-16 --rate 40 --max-in-flight 64

  # 6. Counterbalanced rep 2 for mb-cons-default @ 40 ops/s
  '$MB_EXP_DIR/scripts/deploy-one.sh' mb-cons default
  run_sust mb-cons-def-dist16-r40-rep2 --mode mb-cons-default --traffic dist-16 --rate 40 --max-in-flight 256

  # 7. Rama 13-PState microbatch (low-latency tuned) — sustained layout comparison
  '$MB_EXP_DIR/scripts/deploy-one.sh' mb-13p low-latency
  run_sust mb-13p-tun-dist16-r40-s120 --mode mb-13p-tuned --traffic dist-16 --rate 40 --max-in-flight 256

  echo '=== ALL SUSTAINED RUNS COMPLETE ==='
"
python3 "$CC_EXP_DIR/scripts/sanitize.py" "$MB_RESULTS_DIR/"
python3 "$CC_EXP_DIR/scripts/sanitize.py" "$MB_RESULTS_DIR/pilots/"
python3 "$CC_EXP_DIR/scripts/sanitize.py" "$MB_RESULTS_DIR/sustained/"
python3 "$MB_EXP_DIR/scripts/summarize.py" "$MB_RESULTS_DIR"
