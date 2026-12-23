#!/usr/bin/env python3
"""Summarizes sanitized raw benchmark and verification JSON files."""

import json
import sys
from pathlib import Path

EXP_DIR = Path(__file__).resolve().parent.parent
RESULTS = EXP_DIR / "results"


def fmt(val, suffix=""):
    if val is None:
        return "n/a"
    return f"{val:.2f}{suffix}" if isinstance(val, float) else f"{val}{suffix}"


def main():
    bench_path = Path(sys.argv[1]) if len(sys.argv) > 1 else RESULTS / "raw-bench.json"
    verify_path = RESULTS / "verification.json"

    bench = json.loads(bench_path.read_text())
    verify = json.loads(verify_path.read_text()) if verify_path.exists() else None

    summary = {
        "experiment": bench["experiment"],
        "date": bench["date"],
        "stack": bench["stack"],
        "fixture": bench["fixture"],
        "host_load": bench["host"],
        "complexity": bench["complexity"],
        "architectures": [],
        "verification_passed": verify["passed"] if verify else None,
    }

    print("| Mode | Init Load (ms) | Init Payload (KB) | I2R p50/p95 (ms) | Ack p50/p95 (ms) | Remote p50/p95 (ms) | Incr Payload p50 (B) | JS Heap (MB) | Stale |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in bench["results"]:
        i2r = r["input_to_render_ms"]
        ack = r["confirm_ms"]
        rem = r["remote_propagation_ms"]
        inc = r["incremental_payload_bytes"]
        mem = r["memory"]
        summary["architectures"].append({
            "mode": r["mode"],
            "initial_load_ms": r["initial_load_ms"],
            "initial_payload_kb": round(r["initial_payload_bytes"] / 1024.0, 2),
            "i2r_p50_ms": i2r["p50"],
            "i2r_p95_ms": i2r["p95"],
            "ack_p50_ms": ack["p50"],
            "ack_p95_ms": ack["p95"],
            "remote_p50_ms": rem["p50"],
            "remote_p95_ms": rem["p95"],
            "incr_payload_p50_bytes": inc["p50"],
            "browser_heap_mb": mem["browser_heap_used_mb_after_edits"],
            "server_rss_mb": mem["server_rss_mb"],
            "electric_rss_mb": mem["electric_rss_mb"],
            "stale": r["consistency"]["stale_observations"],
            "inconsistencies": r["consistency"]["inconsistencies"],
        })
        print(
            f"| {r['mode']} | {r['initial_load_ms']} | {r['initial_payload_bytes']/1024:.1f} | "
            f"{fmt(i2r['p50'])} / {fmt(i2r['p95'])} | "
            f"{fmt(ack['p50'])} / {fmt(ack['p95'])} | "
            f"{fmt(rem['p50'])} / {fmt(rem['p95'])} | "
            f"{fmt(inc['p50'])} | {mem['browser_heap_used_mb_after_edits']:.2f} | "
            f"{r['consistency']['stale_observations']} |"
        )

    out_path = RESULTS / "summary.json"
    out_path.write_text(json.dumps(summary, indent=2) + "\n")
    print(f"\nWrote {out_path}")


if __name__ == "__main__":
    main()
