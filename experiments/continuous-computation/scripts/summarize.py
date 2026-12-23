#!/usr/bin/env python3
"""Summarize sanitized benchmark JSON into Markdown tables and crossover notes."""
import json, sys
from collections import defaultdict

def main(path):
    with open(path) as f:
        data = json.load(f)

    print(f"# Benchmark Summary ({data['date']})")
    print(f"Elapsed: {data['elapsed_seconds']}s | loadavg: {data['loadavg_before']} -> {data['loadavg_after']}")
    print()

    print("## 1. Tenant Scaling x Multi-Writer Matrix")
    print("| Tenants | Writers | Mode | Events | Write ops/s | Sust. ops/s | Ack p50/p95/p99 (ms) | Catchup (ms) | Errors | Verified |")
    print("|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|")
    by_cfg = defaultdict(dict)
    for row in data["matrix"]:
        a = row["ack_ms"]
        by_cfg[(row["n_tenants"], row["n_writers"])][row["mode"]] = row
        print(
            f"| {row['n_tenants']} | {row['n_writers']} | `{row['mode']}` | {row['n_events']} "
            f"| {row['write_ops_per_sec']} | {row['sustainable_ops_per_sec']} "
            f"| {a['p50']:.2f} / {a['p95']:.2f} / {a['p99']:.2f} | {row['catchup_lag_ms']:.1f} "
            f"| {row['errors']} | {row['verified_tenants']} |"
        )
    print()

    print("## 2. Strict vs Strict (pg-tx vs rama-stream-ack)")
    print("| Tenants | Writers | pg-tx ops/s | rama-stream-ack ops/s | Ratio (rama/pg) | Faster |")
    print("|---:|---:|---:|---:|---:|---|")
    for (nt, nw) in sorted(by_cfg):
        pg = by_cfg[(nt, nw)].get("pg-tx")
        rm = by_cfg[(nt, nw)].get("rama-stream-ack")
        if pg and rm:
            ratio = rm["sustainable_ops_per_sec"] / max(0.01, pg["sustainable_ops_per_sec"])
            faster = "rama-stream-ack" if ratio > 1.0 else "pg-tx"
            print(f"| {nt} | {nw} | {pg['sustainable_ops_per_sec']} | {rm['sustainable_ops_per_sec']} | {ratio:.2f}x | {faster} |")
    print()

    print("## 3. Eventual Throughput (pg-async vs rama-stream-append vs rama-microbatch)")
    print("| Tenants | Writers | pg-async sust. | rama-append sust. | rama-mb sust. | Fastest |")
    print("|---:|---:|---:|---:|---:|---|")
    for (nt, nw) in sorted(by_cfg):
        vals = {}
        for m in ("pg-async", "rama-stream-append", "rama-microbatch"):
            if m in by_cfg[(nt, nw)]:
                vals[m] = by_cfg[(nt, nw)][m]["sustainable_ops_per_sec"]
        if vals:
            fastest = max(vals, key=vals.get)
            print(f"| {nt} | {nw} | {vals.get('pg-async','-')} | {vals.get('rama-stream-append','-')} | {vals.get('rama-microbatch','-')} | {fastest} |")
    print()

    print("## 4. Per-Event Fanout Latency (p50 / p95 ms)")
    print("| Event Type | pg-tx n | pg-tx p50/p95 | rama-ack n | rama-ack p50/p95 |")
    print("|---|---:|---:|---:|---:|")
    pg_fo = data["fanout"]["pg-tx"]
    rm_fo = data["fanout"]["rama-stream-ack"]
    for k in sorted(set(pg_fo) | set(rm_fo)):
        p = pg_fo.get(k, {"n": 0, "p50": 0, "p95": 0})
        r = rm_fo.get(k, {"n": 0, "p50": 0, "p95": 0})
        print(f"| `{k}` | {p['n']} | {p['p50']:.2f} / {p['p95']:.2f} | {r['n']} | {r['p50']:.2f} / {r['p95']:.2f} |")
    print()

    print("## 5. Concurrent Read + Write Freshness")
    print("| Scenario | Mode | Reads | Read p50/p95 (ms) | Ack p50/p95 (ms) | Stale (%) | Lag p50/p95 (vers) | Torn | Errors |")
    print("|---|---|---:|---:|---:|---:|---:|---:|---:|")
    for r in data["rw_freshness"]:
        rm = r["read_ms"]; am = r["ack_ms"]; lg = r["version_lag"]
        print(
            f"| {r['scenario']} | `{r['mode']}` | {r['total_reads']} "
            f"| {rm['p50']:.2f} / {rm['p95']:.2f} | {am['p50']:.2f} / {am['p95']:.2f} "
            f"| {r['stale_reads']} ({r['stale_pct']}%) | {lg['p50']:.1f} / {lg['p95']:.1f} "
            f"| {r['torn_reads']} | {r['read_errors']+r['write_errors']} |"
        )
    print()

    print("## 6. Single-Tenant Headcount Scale")
    print("| Employees | Mode | Ack p50/p95 (ms) | Read p50/p95 (ms) |")
    print("|---:|---|---:|---:|")
    for s in data["size_scale"]:
        print(f"| {s['employees']} | `{s['mode']}` | {s['ack_ms']['p50']:.2f} / {s['ack_ms']['p95']:.2f} | {s['read_ms']['p50']:.2f} / {s['read_ms']['p95']:.2f} |")

if __name__ == "__main__":
    main(sys.argv[1])
