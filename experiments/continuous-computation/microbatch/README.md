# Dedicated Rama Microbatch Experiment

Self-contained sub-experiment under `experiments/continuous-computation/microbatch/` answering:

> **At what sustained offered load, if any, does native Rama 1.10.0 microbatching improve throughput while keeping the same financial dashboard freshness and consistency as PostgreSQL incremental projections and Rama streaming?**

Reuses `cc.model`, `cc.fixture`, `cc.oracle`, `cc.pg` (with corrected `:isolation :repeatable-read` + `SHOW transaction_isolation` assertions), and `cc.schema.sql` from `../src` without modifying existing PR #4 evidence.

## Layout

- `PROTOCOL.md` — predeclared freshness tiers, load sweep, stopping rule, knob inventory, and measurement rules (written before running any pilot or sustained run).
- `REPORT.md` — full measured findings, pilot + sustained tables, counterbalanced repeats, recovery, resource trajectories, caveats, and decision guidance for analytics vs. interactive workloads.
- `src/mb/module.clj` — four isolated single-topology Rama 1.10.0 modules (`Mb13P`, `MbCons`, `Stream13P`, `StreamCons`) with co-located `dashboard`, `snapshot`, and batched `applied-ids` query topologies.
- `src/mb/client.clj` — Rama client + live conductor inspection of effective `InputDynamicOptions` and `MicrobatchTopologyStats`.
- `src/mb/harness.clj` — open-loop rate-controlled sustained benchmark harness with bounded in-flight semaphore, separate `append_ack_ms` / `applied_vis_ms` / `strict_raw_ms` timing, independent `event_id` coverage tracker, 5-second resource/backlog buckets, separate drain phase, PG isolation assertions, oracle checks, and duplicate replay checks.
- `src/mb/main.clj` — CLI (`verify`, `opts`, `run`, `recovery-seed`, `recovery-verify`).
- `scripts/deploy-one.sh` — builds `target/mb.jar` and launches one isolated module on a clean Rama cluster with verified `--topologyOptions` / `--depotOptions`.
- `scripts/run-pilots.sh` — Stage 1 module verifications + 26 short open-loop pilots (`10s` warmup + `20s` steady + separate drain) under `flock /tmp/canopy-experiment-benchmark.lock`.
- `scripts/run-sustained.sh` — Stage 2 sustained runs (`20s` warmup + `120s` steady + separate drain), counterbalanced repeats, and `MbCons` worker `SIGKILL` recovery under `flock`.
- `scripts/summarize.py` — reproducible Markdown summary generator from `results/pilots/*.json` and `results/sustained/*.json`.
- `results/` — sanitized raw JSON recordings (`verify-*.json`, `recovery-mb-cons.json`, `pilots/*.json`, `sustained/*.json`).

## Reproduce

Requires JDK 25, Clojure CLI, PostgreSQL 16 (`/usr/lib/postgresql/16/bin`), Rama 1.10.0 (`/opt/rama`), Python 3, and `flock`. All services run on the same isolated loopback ports as the parent experiment (`PG 55432`, `ZK 22000`, `conductor 21973`, `UI 28888`, `supervisor 26000-27099`) and tear down on exit.

```bash
cd experiments/continuous-computation/microbatch

# Stage 1: verify all 4 modules + effective dynamic options + short pilots
./scripts/run-pilots.sh

# Stage 2: sustained 2-minute runs + counterbalanced repeats + MbCons worker SIGKILL recovery
./scripts/run-sustained.sh

# Re-summarize recorded results
python3 scripts/summarize.py results
```
