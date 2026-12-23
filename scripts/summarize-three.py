"""Summarize a validated three-way recording, pooling samples across rotations."""
import json
import math
import sys
from pathlib import Path

run = json.loads(Path(sys.argv[1]).read_text())
assert run["workload"] == "three-way" and len(run["results"]) == 48
print("| Writes | Path | Read p50 / p95 ms | Ack p50 / p95 ms | Ops/s | Stale / reads |")
print("|---:|---|---:|---:|---:|---:|")
for pct in (5, 20, 50):
    for engine in ("pg-tx", "pg-worker", "rama-view", "pg-early"):
        rows = [r for r in run["results"] if r["engine"] == engine and r["writePercent"] == pct]
        assert {r["trial"] for r in rows} == {1, 2, 3, 4}

        def times(metric):
            samples = sorted(x for row in rows for x in row[metric]["samples"])
            return " / ".join(f"{samples[math.ceil(len(samples)*p/100)-1]:.2f}" for p in (50, 95))

        rate = 800000 / sum(r["elapsed"] for r in rows)
        stale = sum(r["stale"] for r in rows)
        n = sum(len(r["trace"]) for r in rows)
        print(f"| {pct}% | {engine} | {times('read')} | {times('ack')} | {rate:.1f} | {stale} / {n} |")
