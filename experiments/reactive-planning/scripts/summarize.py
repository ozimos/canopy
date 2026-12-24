#!/usr/bin/env python3
"""Summarizes sanitized raw benchmark and verification JSON files (revision 2)."""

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
        "revision": bench.get("revision", 2),
        "date": bench["date"],
        "stack": bench["stack"],
        "fixture": bench["fixture"],
        "host_load": bench["host"],
        "complexity": bench["complexity"],
        "write_cost_micro": {
            "mode_a_p50_ms": bench["write_cost_micro"]["mode_a_server_ms"]["p50"],
            "mode_a_mean_ms": bench["write_cost_micro"]["mode_a_server_ms"]["mean"],
            "mode_b_p50_ms": bench["write_cost_micro"]["mode_b_server_ms"]["p50"],
            "mode_b_mean_ms": bench["write_cost_micro"]["mode_b_server_ms"]["mean"],
        },
        "architectures": [],
        "verification_passed": verify["passed"] if verify else None,
    }

    print("### Main Browser Convergence Table (Oracle-Verified State + DOM)\n")
    print("| Mode | Init Load (ms) | Init KB | W.Ver p50 | W.Conv p50/p95 | W v<data/TO | Ack p50 | Rem.Ver p50 | Rem.Conv p50/p95 | R v<data/TO | Incr B p50 | Heap MB |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in bench["results"]:
        w = r["writer"]
        ro = r["remote_observer"]
        ack = r["confirm_ms"]
        inc = r["incremental_payload_bytes"]
        mem = r["memory"]
        w_ver = w["version_seen_ms"]["p50"] if w["version_seen_ms"] else None
        w_conv_50 = w["render_converged_ms"]["p50"]
        w_conv_95 = w["render_converged_ms"]["p95"]
        o_ver = ro["version_seen_ms"]["p50"] if ro else None
        o_conv_50 = ro["render_converged_ms"]["p50"] if ro else None
        o_conv_95 = ro["render_converged_ms"]["p95"] if ro else None
        o_flag = f"{ro['version_before_data_count']}/{ro['convergence_timeouts']}" if ro else "n/a"

        summary["architectures"].append({
            "mode": r["mode"],
            "initial_load_ms": r["initial_load_ms"],
            "initial_payload_kb": round(r["initial_payload_bytes"] / 1024.0, 2),
            "writer_optimistic_p50_ms": w["optimistic_render_ms"]["p50"] if w["optimistic_render_ms"] else None,
            "writer_version_p50_ms": w_ver,
            "writer_converged_p50_ms": w_conv_50,
            "writer_converged_p95_ms": w_conv_95,
            "writer_version_before_data": w["version_before_data_count"],
            "writer_timeouts": w["convergence_timeouts"],
            "writer_mismatches": w["oracle_state_or_dom_mismatches"],
            "ack_p50_ms": ack["p50"] if ack else None,
            "server_p50_ms": r["server_ms"]["p50"] if r["server_ms"] else None,
            "remote_version_p50_ms": o_ver,
            "remote_converged_p50_ms": o_conv_50,
            "remote_converged_p95_ms": o_conv_95,
            "remote_version_before_data": ro["version_before_data_count"] if ro else None,
            "remote_timeouts": ro["convergence_timeouts"] if ro else None,
            "remote_mismatches": ro["oracle_state_or_dom_mismatches"] if ro else None,
            "incr_payload_p50_bytes": inc["p50"],
            "browser_heap_mb": mem["browser_heap_used_mb_after_edits"],
            "scenario_approve": r["scenario_approve"],
        })

        print(
            f"| {r['mode']} | {r['initial_load_ms']} | {r['initial_payload_bytes']/1024:.1f} | "
            f"{fmt(w_ver)} | {fmt(w_conv_50)} / {fmt(w_conv_95)} | "
            f"{w['version_before_data_count']}/{w['convergence_timeouts']} | "
            f"{fmt(ack['p50'] if ack else None)} | {fmt(o_ver)} | "
            f"{fmt(o_conv_50)} / {fmt(o_conv_95)} | {o_flag} | "
            f"{fmt(inc['p50'])} | {mem['browser_heap_used_mb_after_edits']:.2f} |"
        )

    wm = bench["write_cost_micro"]
    print("\n### Isolated Write-Cost Microbenchmark (no browsers / no ElectricSQL fan-out)\n")
    print(f"- Mode A (skip-projection=true): p50={wm['mode_a_server_ms']['p50']} ms, p95={wm['mode_a_server_ms']['p95']} ms, mean={wm['mode_a_server_ms']['mean']} ms")
    print(f"- Mode B (atomic planning_buckets delta): p50={wm['mode_b_server_ms']['p50']} ms, p95={wm['mode_b_server_ms']['p95']} ms, mean={wm['mode_b_server_ms']['mean']} ms")

    out_path = RESULTS / "summary.json"
    out_path.write_text(json.dumps(summary, indent=2) + "\n")
    print(f"\nWrote {out_path}")


if __name__ == "__main__":
    main()
