# Continuous Workforce Intelligence Model

Self-contained experiment comparing **native Rama 1.10.0 topologies** (`stream-topology` and `microbatch-topology`) against **PostgreSQL 16 incremental projections** (single-transaction ACID and durable outbox + async worker) on a cascading continuous workforce intelligence model.

All code and data are original and synthetic. Nothing outside `experiments/continuous-computation/` is modified.

## What is modeled

Each tenant has a depth-3 organization hierarchy (13 units: root → 3 divisions → 9 teams), active employees, open headcount requests, monthly/annual unit budgets, and three what-if scenarios (`base`, `growth`, `freeze`).

Every mutation is **one equivalent individual fact event** (never a 128-row page replacement):

- `hire`, `raise`, `transfer` (unit and/or manager change), `terminate`
- `open-req`, `fill-req`, `cancel-req`
- `set-budget` (unit-level annual and monthly caps)
- `set-scenario` (tenant-wide merit %, effective month, benefits load %, hiring multiplier %)

All arithmetic uses exact 64-bit integer truncation (`quot` / PostgreSQL `bigint / bigint`) so Clojure, PostgreSQL PL/pgSQL, Rama stream PStates, Rama microbatch PStates, and the non-incremental reference oracle match bit-for-bit.

### Continuously maintained dependent calculations

1. **Cascading 12-month costs and forecasts** — per `(tenant, unit, month 0..11)`, loaded payroll + opening ramp rolled up across all ancestor units.
2. **Budget crossings & alerts** — exact first crossing month where cumulative 12-month cost exceeds `annual_budget`, monthly overrun count, utilization (bps), severity (`warning`/`critical`), maintained in a queryable alert index.
3. **Hiring velocity & attrition** — quarterly and 12-month hires/exits, net headcount delta, attrition rate (bps), request fill rate (bps).
4. **Compensation distribution** — invertible 16-bucket histogram (20k USD width, `<60k` to `340k+`), sum, mean, min/p50/p90/max bands.
5. **Manager spans & restructuring alerts** — direct report counts per manager with automatic threshold transitions (`empty_manager`, `under` < 3, `ok` 3–8, `over` > 8) on hires, transfers, and terminations.
6. **Scenario variance** — `growth` and `freeze` 12-month cost deltas vs `base`, variance (bps), scenario crossing months, and count of newly crossing units.

## Engines & like-for-like guarantees

| Mode | Implementation | Write ack means | Read-after-write | Duplicate safety |
| --- | --- | --- | --- | --- |
| `pg-tx` | PostgreSQL 16 PL/pgSQL single TX | Source + all dependent projections committed (`fsync=on`, `synchronous_commit=on`) | Strict (immediate) | `event_log` PK |
| `rama-stream-ack` | Rama `stream-topology` (`:ack`) | Depot + stream updated all subindexed PStates (RF=1 local) | Strict (immediate) | `$$s_seen` PState |
| `pg-async` | PostgreSQL 16 outbox + batch worker | Source/outbox committed; worker drains batches of 32 | Eventual (measured lag) | `event_log` PK |
| `rama-stream-append` | Rama `stream-topology` (`:append-ack`) | Depot durable; stream applies asynchronously | Eventual (measured lag) | `$$s_seen` PState |
| `rama-microbatch` | Rama `microbatch-topology` (`:append-ack`) | Depot durable; microbatch applies atomically | Eventual (measured lag) | `$$m_seen` PState |

## Layout

- `src/cc/model.clj` — pure domain model, additive rollup deltas, exact integer formulas
- `src/cc/oracle.clj` — non-incremental full recomputation from raw event log
- `src/cc/fixture.clj` — deterministic multi-tenant dataset & randomized mutation generator
- `src/cc/schema.sql` — PostgreSQL 16 schema, closure table, PL/pgSQL incremental functions
- `src/cc/pg.clj` — PostgreSQL engine adapter (`pg-tx`, `pg-async`, consistent snapshot reads)
- `src/cc/module.clj` — native Rama module (`workforce` stream + `workforce-mb` microbatch + co-located query topologies)
- `src/cc/rama_client.clj` — Rama cluster client adapter
- `src/cc/verify.clj` — edge-case tests, 25 randomized fuzz trials, cross-engine oracle parity
- `src/cc/bench.clj` — tenant × writer matrix, per-event fanout, concurrent R/W freshness, headcount scaling
- `src/cc/recovery.clj` — PG rollback/outbox restart drain & Rama worker kill/restart verification
- `src/cc/main.clj` — CLI (`verify-pure`, `verify-all`, `bench`, `recovery-pg`, `recovery-rama-*`, `app`)
- `scripts/` — isolated cluster/PG lifecycle, `run-all.sh`, `run-restart-test.sh`, `sanitize.py`, `summarize.py`
- `results/` — sanitized raw JSON outputs (`benchmark.json`, `pg-isolation-rerun.json`, `recovery.json`, `complexity.json`, `host.json`)
- `REPORT.md` — findings, tables, crossover analysis, caveats, architectural limits, and questions for Rama's author

## Prerequisites

- JDK 25 (or compatible) and Clojure CLI
- PostgreSQL 16 binaries (`/usr/lib/postgresql/16/bin`)
- Rama 1.10.0 distribution (`/opt/rama`, installed separately under its own license)
- Python 3 and `flock`

## Reproduce

All services run completely isolated on disjoint loopback ports and temporary directories under `/tmp/canopy-cc-run`:

- PostgreSQL 16: `127.0.0.1:55432`
- ZooKeeper: `127.0.0.1:22000` (root `rama-cc-exp`)
- Rama conductor / UI: `127.0.0.1:21973` / `127.0.0.1:28888`
- Rama supervisor port range: `26000-27099`

```bash
cd experiments/continuous-computation

# Pure unit + randomized oracle tests (no cluster needed)
clojure -M -m cc.main verify-pure

# Full isolated run (starts PG + Rama+ZK, verifies parity, runs benchmarks under flock,
# tests rollback/restart/replay, sanitizes outputs, and tears down all services)
./scripts/run-all.sh

# Faster smoke run
./scripts/run-all.sh --quick

# Re-summarize recorded results
python3 scripts/summarize.py results/benchmark.json
```

All timed runs serialize on `flock /tmp/canopy-experiment-benchmark.lock`.

## Dedicated microbatch follow-up

See [microbatch/README.md](microbatch/README.md), [microbatch/PROTOCOL.md](microbatch/PROTOCOL.md), and [microbatch/REPORT.md](microbatch/REPORT.md) for the sustained open-loop Rama 1.10.0 microbatch experiment comparing 13-PState vs. consolidated 2-PState layouts, verified dynamic options vs. defaults, Rama streaming controls, and PostgreSQL 16 (`pg-tx` and tenant-sharded `pg-async` with `SHOW transaction_isolation` asserted).
