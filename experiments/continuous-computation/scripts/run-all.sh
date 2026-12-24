#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"

QUICK_FLAG="${1:-}"
cd "$CC_EXP_DIR"
mkdir -p results

cleanup() {
  echo "Cleaning up isolated services..."
  "$CC_EXP_DIR/scripts/stop-cluster.sh" || true
  "$CC_EXP_DIR/scripts/stop-pg.sh" || true
}
trap cleanup EXIT

echo "=== Acquiring shared benchmark lock ($CC_BENCH_LOCK) ==="
flock "$CC_BENCH_LOCK" bash -c "
  set -euo pipefail
  source '$CC_EXP_DIR/scripts/env.sh'
  cd '$CC_EXP_DIR'

  echo 'Lock acquired; loadavg before settle:' \$(cat /proc/loadavg)
  # Wait briefly for any just-finished workload spike to settle
  for i in \$(seq 1 12); do
    L=\$(awk '{print int(\$1)}' /proc/loadavg)
    if [[ \"\$L\" -lt 8 ]]; then break; fi
    sleep 5
  done
  echo 'loadavg after settle:' \$(cat /proc/loadavg)

  echo '=== Starting isolated PostgreSQL 16 and Rama 1.10.0 cluster ==='
  '$CC_EXP_DIR/scripts/start-pg.sh'
  '$CC_EXP_DIR/scripts/start-cluster.sh'
  '$CC_EXP_DIR/scripts/deploy.sh'

  export JAVA_TOOL_OPTIONS='-Xmx1536m -XX:MaxMetaspaceSize=512m'

  echo '=== Running cross-engine correctness & randomized parity checks ==='
  clojure -M -m cc.main verify-all

  if [[ '${SKIP_BENCH:-0}' != '1' ]]; then
    echo '=== Running timed benchmarks (loadavg:' \$(cat /proc/loadavg) ') ==='
    clojure -M -m cc.main bench $QUICK_FLAG > '$CC_RUN_DIR/bench-raw.out'
    tail -n 1 '$CC_RUN_DIR/bench-raw.out' > results/benchmark.json
    echo 'Bench complete; loadavg after:' \$(cat /proc/loadavg)
  fi

  echo '=== Running restart, rollback, and duplicate replay verification ==='
  '$CC_EXP_DIR/scripts/run-restart-test.sh'
"

echo "=== Collecting sanitized host metadata & code complexity metrics ==="
python3 - <<'PY'
import json, os, platform, subprocess, datetime

def run(cmd):
    try:
        return subprocess.check_output(cmd, shell=True, stderr=subprocess.STDOUT, text=True).strip()
    except Exception:
        return "unknown"

mem_kb = 0
with open("/proc/meminfo") as f:
    for line in f:
        if line.startswith("MemTotal:"):
            mem_kb = int(line.split()[1])
            break

host = {
    "date": datetime.datetime.now(datetime.timezone.utc).isoformat(),
    "os": platform.system(),
    "arch": platform.machine(),
    "logical_cpus": os.cpu_count(),
    "ram_gib": round(mem_kb / (1024 * 1024), 1),
    "java_version": run("java -version 2>&1 | grep -v JAVA_TOOL_OPTIONS | head -n 1"),
    "pg_version": run("psql --version"),
    "rama_version": "1.10.0",
    "rama_topology_config": {
        "tasks": int(os.environ.get("CC_RAMA_TASKS", "8")),
        "threads": int(os.environ.get("CC_RAMA_THREADS", "8")),
        "workers": int(os.environ.get("CC_RAMA_WORKERS", "1")),
        "replication_factor": 1,
        "worker_heap": "2048m",
        "worker_direct_memory": "1g",
    },
    "pg_config": {
        "shared_buffers": "256MB",
        "work_mem": "16MB",
        "synchronous_commit": "on",
        "fsync": "on",
        "wal_level": "replica",
        "max_connections": 80,
    },
    "loadavg_end": open("/proc/loadavg").read().strip(),
}
with open("results/host.json", "w") as f:
    json.dump(host, f, indent=2)

def loc(path):
    total = code = 0
    with open(path) as f:
        for line in f:
            total += 1
            s = line.strip()
            if s and not s.startswith(";") and not s.startswith("--") and not s.startswith("#"):
                code += 1
    return {"total_lines": total, "non_blank_non_comment": code}

files = {
    "shared_model": "src/cc/model.clj",
    "reference_oracle": "src/cc/oracle.clj",
    "pg_schema_plpgsql": "src/cc/schema.sql",
    "pg_adapter": "src/cc/pg.clj",
    "rama_module": "src/cc/module.clj",
    "rama_client": "src/cc/rama_client.clj",
    "fixture": "src/cc/fixture.clj",
    "verify": "src/cc/verify.clj",
    "bench": "src/cc/bench.clj",
    "recovery": "src/cc/recovery.clj",
}
metrics = {k: loc(v) for k, v in files.items()}
metrics["totals"] = {
    "pg_engine_only": metrics["pg_schema_plpgsql"]["non_blank_non_comment"] + metrics["pg_adapter"]["non_blank_non_comment"],
    "rama_engine_only": metrics["rama_module"]["non_blank_non_comment"] + metrics["rama_client"]["non_blank_non_comment"],
    "shared_model": metrics["shared_model"]["non_blank_non_comment"],
}
with open("results/complexity.json", "w") as f:
    json.dump(metrics, f, indent=2)
PY

echo "=== Sanitizing and checking results ==="
python3 "$CC_EXP_DIR/scripts/sanitize.py" results/
python3 "$CC_EXP_DIR/scripts/summarize.py" results/benchmark.json
