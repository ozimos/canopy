# Predeclared Microbatch Benchmark Protocol

Written **before** running any pilot or sustained benchmark for the dedicated Rama microbatch experiment under `experiments/continuous-computation/microbatch/`.

## Research question

> At what sustained offered load, if any, does native Rama 1.10.0 microbatching improve throughput while keeping the same financial dashboard freshness and consistency as PostgreSQL incremental projections and Rama streaming?

## Workload & guarantees

- **Domain workload:** Reuses the exact cascading single-fact workforce intelligence workload from `cc.model` / `cc.fixture` / `cc.oracle` (13 org units, 48 initial employees, 12 initial requests, 3 scenarios, exact 64-bit integer arithmetic). Every mutation is one individual event (`raise` 30%, `transfer` 15%, `hire` 12%, `open-req` 10%, `terminate` 8%, `fill-req` 8%, `set-budget` 8%, `set-scenario` 5%, `cancel-req` 4%).
- **PostgreSQL isolation:** Uses the corrected `next.jdbc` 1.3.1118 `:isolation :repeatable-read` option on both `cc.pg/read-dashboard` and `cc.pg/read-snapshot`, asserting `SHOW transaction_isolation = "repeatable read"` inside **every** read transaction under test.
- **No false confirmation:**
  - **Append ACK latency (`append_ack_ms`):** Time from scheduled/admitted timestamp until durable depot append (`:append-ack`) or PostgreSQL outbox commit returns. **Never** equated with projection completion.
  - **Applied visibility latency (`applied_vis_ms`):** Measured by an independent confirmation tracker checking that the **specific `(tenant, event_id)`** exists in the materialized projection (`seen` PState via query topology in Rama, `event_log` in PostgreSQL inside `cc_apply_event` which commits atomically with projections). Never relies on `version >= N` alone under concurrent arrivals.
  - **Strict read-after-write confirmation (`strict_raw_ms`):** Measured only for synchronous modes (`pg-tx` single transaction, `rama-stream-ack` `:ack`). Async and microbatch modes report append ACK and poll-to-applied visibility separately.
- **Consistency & read checks (continuous readers during ingestion):**
  - 4 concurrent readers continuously query tenant dashboards checking: `torn_reads` (summary alert counts vs alert maps, non-negative totals), `extended_torn_reads` (`root_intelligence` vs `tenant_summary` equality for `headcount`, `openings`, `base_12m_cost`, `annual_budget`), `read_errors`, and `read_ms` (`p50/p95/p99`).
  - After arrival stop, a **separate drain phase** waits for 100% of admitted `event_id`s to confirm, checks `missing_events == 0`, checks `version == seed + unique_admitted` (zero lost or double-applied events), checks exact `cc.oracle/recompute-all` equality on single-writer-per-tenant runs, and replays 20 already-applied events verifying zero state/version change.

## Configurations compared

Each Rama configuration deploys as its **own isolated single-topology module** (so unused topologies' RocksDB instances do not confound memory or compaction):

1. `mb-13p-default` — Rama `microbatch-topology`, original 13-PState normalized layout, Rama 1.10.0 defaults.
2. `mb-13p-tuned` — Rama `microbatch-topology`, original 13-PState layout, verified tuned dynamic options.
3. `mb-cons-default` — Rama `microbatch-topology`, consolidated 2-PState layout (`$$c_state` + `$$c_seen`), Rama 1.10.0 defaults.
4. `mb-cons-tuned` — Rama `microbatch-topology`, consolidated 2-PState layout, verified tuned dynamic options.
5. `stream-13p-ack` / `stream-13p-append` — Rama `stream-topology` control, 13-PState layout.
6. `stream-cons-ack` / `stream-cons-append` — Rama `stream-topology` control, 2-PState layout.
7. `pg-tx` — PostgreSQL 16 single-TX ACID control (`repeatable read` asserted on reads).
8. `pg-async` — PostgreSQL 16 durable outbox + async worker control (1 worker matching PR #4 baseline, plus optional 4-worker note; `repeatable read` asserted on reads).

### Verified Rama 1.10.0 knobs (inspected from `rama.jar`)

Supported dynamic options actually exposed by Rama 1.10.0 `rpl.rama.distributed.dynamic-options.core`:
- Topology: `topology.microbatch.ack.delay.base.millis`, `topology.microbatch.ack.delay.step.millis`, `topology.microbatch.ack.branching.factor`, `topology.microbatch.empty.sleep.time.millis`, `topology.microbatch.poll.new.data.frequency.millis`, `topology.microbatch.force.delay.millis`, `topology.microbatch.phase.timeout.seconds`.
- Depot: `depot.microbatch.max.records`, `depot.append.batch.max.size`, `depot.minimum.append.flush.millis`.
- PState: `topology.microbatch.pstate.flush.path.count`.
- Effective resolved values are queried and saved verbatim from Rama at deploy/startup.

Explicitly unsupported / absent knobs (not guessed):
- `topology.microbatch.min.batch.size`
- `topology.microbatch.max.batch.bytes`
- `topology.microbatch.linger.ms` / `topology.microbatch.target.latency.millis`
- `topology.microbatch.commit.interval.millis`
- `topology.microbatch.parallelism` (controlled via `--tasks` / `--threads`)

## Predeclared freshness tiers

A configuration **passes** a tier at offered rate `R` iff ALL of the following hold during the steady-state window:
1. `admitted / scheduled >= 0.99` (no overload shedding > 1%)
2. `write_errors == 0`, `read_errors == 0`, `missing_after_drain == 0`
3. `torn_reads == 0` and `extended_torn_reads == 0`
4. Backlog is non-runaway (final window backlog ≤ max(50, 2× offered rate) and does not grow across ≥ 3 consecutive 10s buckets by > 20%)
5. Latency threshold:

| Tier | Applied Visibility p95 | Read p95 | Stale Reads |
| --- |---:|---:| --- |
| **Strict interactive** | ≤ 50 ms | ≤ 10 ms | 0% (strict read-after-write) |
| **Interactive dashboard** | ≤ 500 ms | ≤ 50 ms | Eventual allowed within visibility bound |
| **Near-real-time analytics** | ≤ 5,000 ms | ≤ 100 ms | Eventual allowed within visibility bound |

## Load sweep, warmup, stopping rule & run stages

- **Arrival generator:** Open-loop rate-controlled schedule (`t_i = t0 + i / R`) with bounded in-flight cap (`max_in_flight = 256` for async/microbatch, `64` for strict/streaming). Excess arrivals when at cap are explicitly counted as `shed` (never silently hidden). Scheduler jitter (`admitted_ns - scheduled_ns`) is recorded to detect source limitation.
- **Traffic patterns:**
  - `hot-1`: 1 tenant, 4 concurrent writers, 4 continuous readers.
  - `dist-16`: 16 tenants, 4 concurrent writers (distributed), 4 continuous readers.
- **Stage 1 — Short pilots (15 s warmup + 30 s steady + separate drain):**
  - Sweep candidate rates (`20, 60, 150, 400` ops/s as applicable; stop ramping a config early if stopping rule triggers).
  - Purpose: verify effective knobs, measure actual operating envelopes, check whether client generator is source-limited, and select matched representative configurations + offered rates for Stage 2.
- **Stage 2 — Sustained continuous ingestion (20 s warmup + 120 s steady-state + separate drain):**
  - Key configurations run continuously for 2 full minutes each under `flock /tmp/canopy-experiment-benchmark.lock`.
  - Repeat counterbalanced runs (`A→B` and `B→A`) for the top competing configurations near any observed crossover or freshness boundary.
  - Record 5-second time-series buckets (admitted, append-done, applied-done, backlog depth, p50/p95 latencies, CPU%, RSS MB, loadavg).
- **Stopping rule:** Stop ramping a configuration to higher offered rates if any of:
  - `shed / scheduled > 0.05` (admission overload),
  - `applied_vis p99 > 30,000 ms`,
  - `errors > 0`, or
  - drain fails to complete within `60 s`.
- **Serialization & isolation:** All timed runs serialize on `flock /tmp/canopy-experiment-benchmark.lock`. Isolated PG 16 (`127.0.0.1:55432`) and isolated Rama 1.10.0 + ZooKeeper (`22000`, `21973`, `28888`, `26000-27099`). All processes and temp dirs torn down on exit.
