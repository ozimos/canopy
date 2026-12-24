#!/usr/bin/env python3
"""Summarize microbatch pilot and sustained JSON recordings into Markdown tables."""
import glob, json, os, sys

def load_dir(d):
    rows = []
    for p in sorted(glob.glob(os.path.join(d, "*.json"))):
        with open(p) as f:
            obj = json.load(f)
        obj["_file"] = os.path.basename(p)
        rows.append(obj)
    return rows

def fmt_table(title, rows):
    print(f"## {title}")
    if not rows:
        print("(none)")
        print()
        return
    print("| File | Mode | Traffic | Rate (ops/s) | Sched/Admit/Shed | Append/Applied (ops/s) | Append p50/p95/p99 (ms) | Applied p50/p95/p99 (ms) | Read p50/p95 (ms) | Drain (ms) | Reads | Torn/Ext | Miss | DupNoop | Tier (S/I/A) | SrcLim |")
    print("|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|---|")
    for r in rows:
        ap = r["append_ack_ms"]; av = r["applied_vis_ms"]; rd = r["read_ms"]; t = r["tiers"]
        tier_str = f"{'Y' if t['strict_interactive'] else 'N'}/{'Y' if t['interactive_dashboard'] else 'N'}/{'Y' if t['near_realtime_analytics'] else 'N'}"
        print(
            f"| `{r['_file']}` | `{r['mode']}` | `{r['traffic']}` | {r['offered_rate_ops_s']:.0f} "
            f"| {r['scheduled']}/{r['admitted']}/{r['shed']} "
            f"| {r['append_rate_ops_s']:.1f}/{r['applied_rate_ops_s']:.1f} "
            f"| {ap['p50']:.1f}/{ap['p95']:.1f}/{ap['p99']:.1f} "
            f"| {av['p50']:.1f}/{av['p95']:.1f}/{av['p99']:.1f} "
            f"| {rd['p50']:.2f}/{rd['p95']:.2f} "
            f"| {r['drain_ms']:.0f} "
            f"| {r['total_reads']} "
            f"| {r['torn_reads']}/{r['extended_torn_reads']} "
            f"| {r['missing_after_drain']} "
            f"| {'Y' if r['duplicate_replay_noop'] else 'N'} "
            f"| {tier_str} "
            f"| {'Y' if r['source_limited'] else 'N'} |"
        )
    print()

def fmt_buckets(rows):
    print("## Backlog & Resource Trajectory (5s Buckets)")
    for r in rows:
        bs = r.get("buckets", [])
        if not bs:
            continue
        bl_vals = [b["backlog"] for b in bs]
        rss_vals = [b["rss_mb"] for b in bs]
        cpu_vals = [b["cpu_pct"] for b in bs]
        la_vals = [b["loadavg_1m"] for b in bs]
        print(f"- `{r['_file']}` (`{r['mode']}`, `{r['traffic']}`, {r['offered_rate_ops_s']:.0f} ops/s): "
              f"backlog min/max/end={min(bl_vals)}/{max(bl_vals)}/{bl_vals[-1]} "
              f"(runaway={r['backlog_runaway']}), "
              f"RSS={min(rss_vals):.0f}-{max(rss_vals):.0f} MiB, "
              f"CPU={min(cpu_vals):.1f}-{max(cpu_vals):.1f}%, "
              f"load1m={min(la_vals):.2f}-{max(la_vals):.2f}")
    print()

if __name__ == "__main__":
    base = sys.argv[1] if len(sys.argv) > 1 else "results"
    pilots = load_dir(os.path.join(base, "pilots"))
    sust = load_dir(os.path.join(base, "sustained"))
    fmt_table("Stage 1 — Pilots", pilots)
    fmt_table("Stage 2 — Sustained Continuous Ingestion", sust)
    fmt_buckets(sust)
