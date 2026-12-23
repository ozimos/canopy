# Continuous Workforce Intelligence: Native Rama vs. PostgreSQL Incremental Projections

> [!NOTE]
> All data below are **measured** on a single isolated Linux host with synthetic data and original MIT code under `experiments/continuous-computation/`. Architectural explanations not directly profiled with internal engine counters are explicitly labeled as **hypotheses**.

## Executive summary

On this single-host, replication-factor-1 benchmark comparing equivalent **individual fact mutations** across cascading 12-month costs, budget crossings, hiring velocity, attrition, compensation histograms, manager spans, restructuring alerts, and 3-scenario variance:

1. **PostgreSQL 16 dominated throughput and write latency in every matrix cell.** Strict single-transaction `pg-tx` peaked at **2,039.1 ops/s** (16 tenants, 16 writers, `0.0 ms` catch-up lag) versus **78.9 ops/s** peak for `rama-stream-ack` (1 tenant, 16 writers). No throughput crossover occurred on this single-node setup.
2. **Directional convergence *was* observed on a hot single tenant.** Holding tenants at `1` and scaling writers `1 → 4 → 8 → 16`, `pg-tx` degraded **−37.5%** (`261.6 → 163.4 ops/s`, ack p50 `3.95 → 91.96 ms`) under single-tenant `FOR UPDATE` row-lock contention, while `rama-stream-ack` scaled **+364%** (`17.0 → 78.9 ops/s`). The `rama-stream-ack / pg-tx` ratio narrowed from **0.06× → 0.16× → 0.31× → 0.48×**.
3. **Rama delivered zero torn reads under concurrent read+write stress without extra client isolation configuration; PostgreSQL's default `READ COMMITTED` did not.** Our original multi-statement `pg/read-dashboard` (running at PostgreSQL's default `READ COMMITTED`) exhibited **37 torn reads** across **47,520** reads (`28` hot-single-tenant `pg-tx`, `5` hot-single-tenant `pg-async`, `4` multi-tenant-16 `pg-tx`). Every Rama topology had **0 torn reads** across **50,697 concurrent reads** (`485 + 270 + 9,456 + 5,853 + 2,982 + 31,651` in [results/benchmark.json](results/benchmark.json)) because query topologies execute atomically on the tenant's single-threaded task between stream invocations. In a follow-up matched PostgreSQL rerun ([results/pg-isolation-rerun.json](results/pg-isolation-rerun.json)) after fixing `next.jdbc` 1.3.1118's `:isolation` option (the original `read-snapshot` mistakenly passed ignored `:isolation-level`), asserting `SHOW transaction_isolation` inside every read transaction gave **36 torn / 383 extended torn reads across 55,131 `read committed` reads** versus **0 torn / 0 extended torn reads across 47,727 `repeatable read` reads** (`~0.03–0.05 ms` higher p50 on multi-tenant reads).
4. **Rama microbatching dramatically decoupled read latency from write load.** Under hot single-tenant contention, `rama-stream-ack` read p50 was **73.94 ms** (head-of-line blocked behind stream writes on the single-threaded task), whereas `rama-microbatch` served reads in **0.54 ms p50 / 0.81 ms p95** (137× faster, 0 torn reads, at the cost of 99.66% stale reads / median lag 72 versions).
5. **Recomputation cost was dominated by per-event orchestration, not domain math.** In `rama-stream-ack`, `set-scenario` (recomputing all 13 units) was the *fastest* event (**74.75 ms p50**), while `fill-req` (2 entity updates + manager span + rollups) was the *slowest* (**115.51 ms p50**).
6. **Code reuse favored Rama; operational simplicity favored PostgreSQL.** Engine-only code totaled **456** non-blank, non-comment LOC for Rama (`module.clj` + `rama_client.clj`, reusing the shared 631-LOC pure Clojure model) versus **1,174** LOC for PostgreSQL (`schema.sql` PL/pgSQL duplicating the model + `pg.clj` adapter).
7. **Correctness & recovery passed 100%.** All engines matched the non-incremental reference oracle bit-for-bit on deterministic single-writer-per-tenant workloads with duplicate replays, passed 25 randomized fuzz trials (4,500+ mutations + duplicates), rolled back cleanly in PostgreSQL on mid-TX abort, drained durable PG outbox rows after worker stop, and recovered from `SIGKILL` of the isolated Rama worker in **11.30 s** with pre-kill version `76` intact and post-restart version `91` exact.

---

## Experimental setup & like-for-like guarantees

Raw sanitized metadata: [results/host.json](results/host.json) · [results/benchmark.json](results/benchmark.json) (original run, preserved untouched) · [results/pg-isolation-rerun.json](results/pg-isolation-rerun.json) (matched PG isolation follow-up) · [results/recovery.json](results/recovery.json) · [results/complexity.json](results/complexity.json).

- **Host:** Linux `x86_64`, `12` logical CPUs, `24.0 GiB` RAM, OpenJDK `25.0.4.1`, PostgreSQL `16.15`, Rama `1.10.0`.
- **Isolation:** Dedicated disposable PostgreSQL instance on `127.0.0.1:55432` (`shared_buffers=256MB`, `work_mem=16MB`, `fsync=on`, `synchronous_commit=on`, `wal_level=replica`, `max_connections=80`). Dedicated disposable Rama cluster with isolated ZooKeeper (`127.0.0.1:22000`, root `rama-cc-exp`), conductor (`21973`), UI (`28888`), supervisor ports (`26000-27099`), `8` tasks, `8` threads, `1` worker, `replicationFactor=1`, worker heap `2048m`, direct memory `1g`.
- **Serialization:** Entire run serialized via `flock /tmp/canopy-experiment-benchmark.lock`. Recorded host load average during benchmark: `10.28 12.16 14.24` (start) → `5.48 6.32 7.52` (end). Note this elevated baseline load is a key caveat (see [Caveats](#caveats)).
- **Workload:** Every mutation is **one equivalent individual fact event** (`raise` 30%, `transfer` 15%, `hire` 12%, `open-req` 10%, `terminate` 8%, `fill-req` 8%, `set-budget` 8%, `set-scenario` 5%, `cancel-req` 4%). Each tenant has 13 org units (depth-3 tree), 48 initial employees, 12 initial requests, and 3 scenarios (`base`, `growth`, `freeze`). All math uses exact 64-bit integer truncation (`quot` / PostgreSQL `bigint / bigint`).

| Mode | Write ack means | Read-after-write | Duplicate safety | Durability (this test) |
| --- | --- | --- | --- | --- |
| `pg-tx` | Source + all dependent projections committed in 1 TX | Strict (`0.0 ms` lag) | `event_log` PK | PG WAL `fsync=on`, `synchronous_commit=on` |
| `rama-stream-ack` | Depot + stream topology updated all subindexed PStates | Strict (`0.0 ms` lag) | `$$s_seen` PState | Rama replog (`RF=1`, local disk) |
| `pg-async` | Source/outbox row committed; single worker drains batches of 32 | Eventual (measured lag) | `event_log` PK | PG WAL `fsync=on` (outbox durable) |
| `rama-stream-append` | Depot append acked; stream applies asynchronously | Eventual (measured lag) | `$$s_seen` PState | Rama replog (`RF=1`, local disk) |
| `rama-microbatch` | Depot append acked; microbatch applies atomically | Eventual (measured lag) | `$$m_seen` PState | Rama replog (`RF=1`, local disk) |

---

## Measured results

### 1. Strict vs. strict throughput & crossover check (`pg-tx` vs. `rama-stream-ack`)

Mode execution order was rotated across the 16 configurations. All matrix cells completed with **0 errors**.

| Tenants | Writers | `pg-tx` ops/s | `rama-stream-ack` ops/s | `pg-tx` ack p50 / p95 (ms) | `rama-ack` p50 / p95 (ms) | Ratio (`rama/pg`) |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1 | 261.6 | 17.0 | 3.95 / 4.12 | 56.95 / 72.08 | 0.06× |
| 1 | 4 | 205.0 | 33.6 | 18.91 / 25.68 | 120.17 / 139.98 | 0.16× |
| 1 | 8 | 190.8 | 59.2 | 40.00 / 56.34 | 127.27 / 147.71 | 0.31× |
| 1 | 16 | 163.4 | 78.9 | 91.96 / 106.56 | 190.78 / 205.84 | **0.48×** |
| 4 | 1 | 254.6 | 17.1 | 3.95 / 5.01 | 55.15 / 74.74 | 0.07× |
| 4 | 4 | 872.0 | 26.9 | 4.02 / 6.02 | 107.09 / 205.94 | 0.03× |
| 4 | 8 | 596.8 | 39.8 | 12.95 / 17.89 | 194.03 / 238.82 | 0.07× |
| 4 | 16 | 550.8 | 58.8 | 25.03 / 42.10 | 231.00 / 329.99 | 0.11× |
| 16 | 1 | 250.4 | 17.7 | 3.96 / 4.90 | 55.00 / 67.98 | 0.07× |
| 16 | 4 | 947.6 | 26.2 | 4.02 / 5.02 | 119.96 / 200.96 | 0.03× |
| 16 | 8 | 1,735.7 | 38.6 | 4.03 / 6.05 | 194.09 / 288.48 | 0.02× |
| 16 | 16 | **2,039.1** | 69.2 | 5.95 / 12.98 | 223.94 / 272.15 | 0.03× |
| 16 | 32 | 1,243.4 | 61.9 | 7.85 / 63.95 | 434.06 / 854.17 | 0.05× |
| 64 | 4 | 539.0 | 16.6 | 7.18 / 7.82 | 201.56 / 405.05 | 0.03× |
| 64 | 8 | 1,069.7 | 23.2 | 7.36 / 7.69 | 281.43 / 611.97 | 0.02× |
| 64 | 16 | 1,925.3 | 34.2 | 6.85 / 13.68 | 384.34 / 746.89 | 0.02× |

**Measured crossover analysis:**
- **No throughput crossover** occurred on this single-host RF=1 setup (`pg-tx` led in all 16 configurations by `2.1×` to `56×`).
- **Clear contention convergence** appeared on `tenants=1`: `pg-tx` dropped linearly from `261.6` to `163.4 ops/s` as writers queued behind the tenant's `FOR UPDATE` row lock, while `rama-stream-ack` rose from `17.0` to `78.9 ops/s` as concurrent callers amortized depot/commit wait time.
- **Unexpected regression on 64 tenants for Rama:** `rama-stream-ack` fell from `69.2 ops/s` (`16t/16w`) to `34.2 ops/s` (`64t/16w`), with p50 latency climbing from `223.94 ms` to `384.34 ms`. **Hypothesis (unprofiled):** our module declared 13 subindexed PStates per topology × 2 topologies × 8 tasks = **208 RocksDB instances** inside a single `2 GiB` worker JVM, so scaling to 64 tenants increased write/cache/compaction contention across RocksDB instances and heap/direct memory — whereas PostgreSQL kept all 64 tenants in one shared `256 MB` buffer pool.

### 2. Eventual consistency modes (`pg-async` vs. `rama-stream-append` vs. `rama-microbatch`)

Sustainable ops/s counts total events divided by `(write_elapsed + catchup_lag)`.

| Tenants | Writers | `pg-async` write / sust. (catchup) | `rama-stream-append` write / sust. (catchup) | `rama-microbatch` write / sust. (catchup) |
|---:|---:|---:|---:|---:|
| 1 | 1 | 264.6 / 257.1 (6.6 ms) | 18.4 / 18.2 (32.8 ms) | 26.0 / 16.2 (1,391 ms) |
| 1 | 16 | 1,407.8 / 541.0 (68.3 ms) | 128.9 / 103.7 (112.8 ms) | 384.1 / 31.7 (1,736 ms) |
| 4 | 8 | 1,885.3 / 782.0 (74.8 ms) | 71.9 / 66.5 (112.0 ms) | 124.7 / 42.3 (1,564 ms) |
| 16 | 16 | 2,740.3 / 726.5 (194.2 ms) | 100.9 / 91.8 (190.5 ms) | 265.9 / 81.1 (1,646 ms) |
| 16 | 32 | **2,850.2** / 739.7 (192.2 ms) | 146.2 / **127.3** (195.2 ms) | 264.5 / 53.3 (2,876 ms) |
| 64 | 16 | 1,786.0 / 809.8 (216.0 ms) | 62.4 / 60.2 (191.1 ms) | 125.0 / 57.8 (2,977 ms) |

- `pg-async` outbox ingest reached **2,850.2 ops/s**, while its sustainable rate plateaued around **730–810 ops/s** because we intentionally ran **one** single-threaded drain worker (`cc_drain_outbox(32)`).
- `rama-microbatch` consistently gave **2×–3× higher client ack throughput** than `rama-stream-append`, but its checkpoint/commit cycle added **1.4–4.8 s** catch-up lag on these short bursts (200–320 events), reducing burst-measured sustainable ops/s. Sustained multi-minute runs would amortize that fixed microbatch interval much more favorably.

### 3. Per-event calculation fanout latency (1 tenant, sequential, 120 employees)

| Event type | `n` | `pg-tx` p50 / p95 (ms) | `rama-stream-ack` p50 / p95 (ms) | Ratio |
|---|---:|---:|---:|---:|
| `set-budget` (1 unit) | 31 | 3.88 / 6.50 | 76.32 / 96.17 | 19.7× |
| `set-scenario` (all 13 units) | 20 | 4.89 / 7.07 | **74.75 / 80.06** | 15.3× |
| `open-req` (1–3 ancestors) | 47 | 4.58 / 7.37 | 83.97 / 106.79 | 18.3× |
| `cancel-req` (1–3 ancestors) | 27 | 5.10 / 12.47 | 84.81 / 98.86 | 16.6× |
| `raise` (1–3 ancestors + comp) | 139 | 5.11 / 7.74 | 86.19 / 108.86 | 16.9× |
| `terminate` (ancestors + mgr) | 44 | 5.13 / 7.99 | 105.81 / 126.53 | 20.6× |
| `hire` (ancestors + mgr) | 44 | 4.64 / 7.30 | 106.63 / 123.38 | 23.0× |
| `transfer` (2 units + 2 mgrs) | 86 | 5.24 / 7.98 | 106.33 / 129.02 | 20.3× |
| `fill-req` (req + emp + mgr) | 32 | 5.58 / 6.16 | **115.51 / 151.79** | 20.7× |

**Key observation:** `set-scenario` (widest cascading recomputation: all 13 units + all budget alerts + tenant summary) was *faster* than `hire`, `terminate`, `transfer`, and `fill-req` in Rama and only `1.0 ms` slower than `set-budget` in PostgreSQL. In both engines, **fixed per-event commit/topology overhead and number of distinct entity/manager state touches** dominated latency far more than arithmetic recomputation.

### 4. Concurrent read + write freshness, tail latency & torn reads

Four concurrent readers polled `read-dashboard` while four writers applied mutations.

| Scenario | Mode | Reads | Read p50 / p95 (ms) | Ack p50 / p95 (ms) | Stale (%) | Lag p50 / p95 (vers) | Torn | Errors |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| hot-single-tenant | `pg-tx` | 15,749 | 0.21 / 0.33 | 22.31 / 31.62 | 0 (0.0%) | 0.0 / 0.0 | **28** | 0 |
| hot-single-tenant | `rama-stream-ack` | 485 | 73.94 / 109.85 | 189.00 / 242.19 | 0 (0.0%) | 0.0 / 0.0 | **0** | 0 |
| hot-single-tenant | `pg-async` | 4,932 | 0.20 / 0.32 | 6.76 / 10.14 | 4,922 (99.8%) | 18.0 / 30.0 | **5** | 0 |
| hot-single-tenant | `rama-stream-append` | 270 | 79.51 / 117.41 | 113.23 / 137.92 | 91 (33.7%) | 0.0 / 4.0 | **0** | 0 |
| hot-single-tenant | `rama-microbatch` | 9,456 | **0.54 / 0.81** | 63.17 / 329.26 | 9,424 (99.66%) | 72.0 / 114.0 | **0** | 0 |
| multi-tenant-16 | `pg-tx` | 15,790 | 0.20 / 0.28 | 6.70 / 20.32 | 0 (0.0%) | 0.0 / 0.0 | **4** | 0 |
| multi-tenant-16 | `rama-stream-ack` | 5,853 | 0.64 / 99.38 | 206.45 / 398.52 | 0 (0.0%) | 0.0 / 0.0 | **0** | 0 |
| multi-tenant-16 | `pg-async` | 11,049 | 0.20 / 0.28 | 7.29 / 7.59 | 1,419 (12.84%) | 0.0 / 13.0 | **0** | 0 |
| multi-tenant-16 | `rama-stream-append` | 2,982 | 0.70 / 125.11 | 162.87 / 389.28 | 259 (8.69%) | 0.0 / 1.0 | **0** | 0 |
| multi-tenant-16 | `rama-microbatch` | 31,651 | **0.46 / 0.68** | 64.46 / 725.03 | 10,884 (34.39%) | 0.0 / 20.0 | **0** | 0 |

Two findings stand out:
1. **Isolation gotcha in PostgreSQL (and `next.jdbc` option bug found during review):** Our original `pg/read-dashboard` opened `{:read-only true}` without an isolation option, so it ran at PostgreSQL's default `READ COMMITTED`. Each of the 5 `SELECT`s inside `read-dashboard` observed a potentially newer committed transaction, producing **37 torn reads** across **47,520** reads in the original run (where `tenant_summary.over_budget_units` disagreed with `count(budget_alerts)` or `restructure_alerts`). Separately, review caught that our original `pg/read-snapshot` passed `:isolation-level :repeatable-read`, which `next.jdbc` 1.3.1118 **silently ignores** (`next/jdbc/transaction.clj` reads `:isolation`, not `:isolation-level`). We fixed `read-snapshot` to pass `:isolation :repeatable-read`, added an explicit `:isolation` option to `read-dashboard`, asserted `SHOW transaction_isolation` inside every transaction under test, and ran a matched follow-up on PostgreSQL (section 4b below). By contrast, Rama's co-located `<<query-topology` saw a consistent point-in-time view across all PStates with **0 torn reads** across all **50,697 concurrent reads** in `results/benchmark.json` (`485` hot `rama-stream-ack` + `270` hot `rama-stream-append` + `9,456` hot `rama-microbatch` + `5,853` multi-16 `rama-stream-ack` + `2,982` multi-16 `rama-stream-append` + `31,651` multi-16 `rama-microbatch`).
2. **Task head-of-line blocking in Rama stream topologies:** On `hot-single-tenant`, `rama-stream-ack` read p50 jumped to `73.94 ms` because query topology invocations queued behind active stream executions on the same task thread. On `multi-tenant-16`, read p50 dropped to `0.64 ms` (idle tasks) while p95 stayed at `99.38 ms` (busy tasks). `rama-microbatch` avoided this completely (`0.46–0.54 ms` p50, `0.68–0.81 ms` p95), serving **31,651 reads** vs `5,853` for `rama-stream-ack` on 16 tenants.

### 4b. Follow-up: PostgreSQL `read committed` vs. `repeatable read` rerun (matched parameters)

Preserving the original [results/benchmark.json](results/benchmark.json) untouched, we reran the matched PostgreSQL concurrent dashboard workload (`n_emp=48`, `n_req=12`, `seed=555`, `n_writers=4`, `n_readers=4`, `events_per_tenant=160/20`) across **2 rotated trials** (`t1`: RC then RR; `t2`: RR then RC) under `flock /tmp/canopy-experiment-benchmark.lock` (loadavg `1.28 → 2.94`, elapsed `49.3 s`). Results are recorded in [results/pg-isolation-rerun.json](results/pg-isolation-rerun.json).

Every single read transaction asserted `SHOW transaction_isolation` matched the expected level (`102,858 / 102,858` passed), and `pg/read-snapshot` separately asserted `SHOW transaction_isolation = "repeatable read"` (`version=36`). In addition to the original `torn_reads` check (alert counts vs. `tenant_summary` and non-negative totals), we also tracked `extended_torn_reads` (adding `root_intelligence` vs. `tenant_summary` equality for `headcount`, `openings`, `base_12m_cost`, and `annual_budget`).

| Trial | Scenario | Mode | Isolation | Reads | Iso OK | Stale (%) | Torn | Ext. Torn | Read p50 / p95 / p99 (ms) | Ack p50 / p95 (ms) | Errs |
|---:|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | hot-single-tenant | `pg-tx` | `read committed` | 7,952 | 7,952 | 0 (0.00%) | **10** | **155** | 0.296 / 0.562 / 1.768 | 17.047 / 28.988 | 0 |
| 1 | hot-single-tenant | `pg-tx` | `repeatable read` | 8,800 | 8,800 | 0 (0.00%) | **0** | **0** | 0.289 / 0.429 / 0.824 | 16.967 / 23.015 | 0 |
| 1 | hot-single-tenant | `pg-async` | `read committed` | 2,080 | 2,080 | 2,071 (99.57%) | **2** | **3** | 0.253 / 0.552 / 1.732 | 4.018 / 4.963 | 0 |
| 1 | hot-single-tenant | `pg-async` | `repeatable read` | 1,763 | 1,763 | 1,759 (99.77%) | **0** | **0** | 0.297 / 0.656 / 2.271 | 4.021 / 4.964 | 0 |
| 1 | multi-tenant-16 | `pg-tx` | `read committed` | 10,211 | 10,211 | 0 (0.00%) | **6** | **22** | 0.239 / 0.347 / 0.577 | 4.988 / 18.124 | 0 |
| 1 | multi-tenant-16 | `pg-tx` | `repeatable read` | 9,124 | 9,124 | 0 (0.00%) | **0** | **0** | 0.271 / 0.367 / 0.548 | 4.967 / 19.017 | 0 |
| 1 | multi-tenant-16 | `pg-async` | `read committed` | 5,271 | 5,271 | 1,700 (32.25%) | **0** | **3** | 0.232 / 0.331 / 1.142 | 4.017 / 4.972 | 0 |
| 1 | multi-tenant-16 | `pg-async` | `repeatable read` | 4,518 | 4,518 | 1,432 (31.70%) | **0** | **0** | 0.274 / 0.394 / 1.267 | 4.023 / 4.827 | 0 |
| 2 | hot-single-tenant | `pg-tx` | `repeatable read` | 9,508 | 9,508 | 0 (0.00%) | **0** | **0** | 0.272 / 0.362 / 0.632 | 16.942 / 21.036 | 0 |
| 2 | hot-single-tenant | `pg-tx` | `read committed` | 11,362 | 11,362 | 0 (0.00%) | **11** | **168** | 0.227 / 0.303 / 0.474 | 16.911 / 21.077 | 0 |
| 2 | hot-single-tenant | `pg-async` | `repeatable read` | 1,803 | 1,803 | 1,797 (99.67%) | **0** | **0** | 0.299 / 0.634 / 1.528 | 4.024 / 4.817 | 0 |
| 2 | hot-single-tenant | `pg-async` | `read committed` | 2,279 | 2,279 | 2,275 (99.82%) | **2** | **8** | 0.235 / 0.491 / 1.790 | 4.018 / 4.957 | 0 |
| 2 | multi-tenant-16 | `pg-tx` | `repeatable read` | 8,014 | 8,014 | 0 (0.00%) | **0** | **0** | 0.280 / 0.380 / 0.670 | 4.047 / 18.112 | 0 |
| 2 | multi-tenant-16 | `pg-tx` | `read committed` | 11,097 | 11,097 | 0 (0.00%) | **4** | **22** | 0.226 / 0.303 / 0.425 | 5.001 / 17.938 | 0 |
| 2 | multi-tenant-16 | `pg-async` | `repeatable read` | 4,197 | 4,197 | 1,183 (28.19%) | **0** | **0** | 0.277 / 0.406 / 1.033 | 4.016 / 4.232 | 0 |
| 2 | multi-tenant-16 | `pg-async` | `read committed` | 4,879 | 4,879 | 1,657 (33.96%) | **1** | **2** | 0.240 / 0.354 / 1.146 | 4.020 / 4.974 | 0 |

**Pooled across both trials:**

| Isolation | Total Reads | Torn Reads | Extended Torn Reads | Stale (`pg-tx`) | Stale (`pg-async` hot / multi-16) |
| --- |---:|---:|---:|---:|---:|
| `read committed` (default) | 55,131 | **36** | **383** | 0 (0.00%) | 99.70% / 33.07% |
| `repeatable read` (`:isolation`) | 47,727 | **0** | **0** | 0 (0.00%) | 99.72% / 30.01% |

- On `multi-tenant-16`, `repeatable read` read p50 was `0.032–0.054 ms` higher than `read committed` (`0.271–0.280` vs `0.226–0.239 ms` for `pg-tx`; `0.274–0.277` vs `0.232–0.240 ms` for `pg-async`).
- On `hot-single-tenant / pg-async`, `repeatable read` read p50 was `0.044–0.064 ms` higher (`0.297–0.299` vs `0.235–0.253 ms`).
- On `hot-single-tenant / pg-tx`, trial 1 showed slightly higher RC p95 (`0.562` vs `0.429 ms`), while trial 2 showed the expected slight RR overhead (`0.272` vs `0.227 ms` p50).
- In both arms, every read transaction executed an extra `SHOW transaction_isolation` query, so compare `read committed` vs `repeatable read` *within* this rerun rather than directly against the original `results/benchmark.json` latencies (which also ran under higher loadavg `10.28 → 5.48`).

### 5. Single-tenant headcount scale (`48 → 480` employees, 10× data)

| Employees | Mode | Ack p50 / p95 (ms) | Read p50 / p95 (ms) |
|---:|---|---:|---:|
| 48 | `pg-tx` | 5.20 / 7.23 | 0.18 / 0.35 |
| 48 | `rama-stream-ack` | 88.92 / 119.28 | 0.27 / 0.77 |
| 480 | `pg-tx` | 4.84 / 5.60 | 0.19 / 0.43 |
| 480 | `rama-stream-ack` | 95.27 / 225.94 | 0.32 / 0.46 |

Both engines exhibited essentially O(1) steady-state incremental cost with respect to tenant headcount (10× headcount left p50 ack latency and sub-ms read latency nearly unchanged; `rama-stream-ack` p95 rose `119.28 → 225.94 ms`).

---

## Correctness, non-commutative contention & restart/replay

- **Pure model & randomized fuzzing:** 6 deterministic edge-case suites (bucket boundaries, exact budget equality vs crossing, manager span transitions `empty_manager → under → ok → over`, duplicate replay, termination clamping / double-fill / cancel-after-fill, negative scenario variance) + **25 randomized trials (4,500+ mutations + ~10% random duplicates)** matched `cc.oracle/recompute-all` 100%.
- **Cross-engine oracle parity (`verify-all`):** `pg-tx`, `pg-async`, `rama-stream`, and `rama-microbatch` all matched `cc.oracle/recompute-all` bit-for-bit across 4 tenants with duplicate replays.
- **Matrix verification:** All 50 single-writer-per-tenant cells (`n-writers <= n-tenants`) passed exact `oracle/recompute-all` verification; the 30 same-tenant multi-writer cells (`n-writers > n-tenants`) **only** checked exact `version` (zero lost updates) and internal invariant/count checks (division sums ≤ root, histogram bin sum == headcount, alert counts match summary, non-negative salaries) — **not** proof of exact final state against an actual execution order trace.
- **Important multi-writer finding:** During initial testing, running 8 concurrent writers on 1 tenant caused a valid state that differed from generator-order replay because non-commutative mutations (e.g., two raises on the same employee, or a raise racing a transfer) committed in arrival order. Neither engine enforces cross-writer causal order automatically; applications need optimistic concurrency / entity version preconditions or explicit conflict-resolution rules.
- **Restart & crash recovery (`results/recovery.json`):**
  - **PostgreSQL rollback (`pg-tx`):** Simulated exception after `cc_apply_event` inside a transaction rolled back completely; retry + 10 duplicate replays converged to the exact oracle snapshot.
  - **PostgreSQL outbox restart (`pg-async`):** 54 committed events sat durably in `outbox` with no worker running; draining 10 rows yielded exact version `10`; injecting 5 duplicates and restarting the worker drained cleanly to the exact oracle snapshot, and a subsequent drain was a no-op.
  - **Rama worker `SIGKILL` & supervisor restart:** After seeding version `76` on both `workforce` (stream) and `workforce-mb` (microbatch), we sent `SIGKILL` to the isolated worker JVM. The supervisor launched a replacement worker, and `stream-snapshot` recovered version `76` in **11.30 s**. Both topologies retained exact pre-kill snapshots, ignored 10 duplicate replays, and converged cleanly to version `91` after 15 post-restart mutations.

---

## Code & operational complexity

From [results/complexity.json](results/complexity.json) (non-blank, non-comment lines):

| Component | File(s) | LOC | Notes |
| --- | --- |---:| --- |
| Shared pure domain model | `src/cc/model.clj` | 631 | Exact integer rollups, histograms, spans, scenarios |
| Reference oracle | `src/cc/oracle.clj` | 186 | Non-incremental full recomputation |
| PostgreSQL engine | `schema.sql` (901) + `pg.clj` (273) | **1,174** | Duplicates business rules in PL/pgSQL + outbox worker |
| Rama engine | `module.clj` (395) + `rama_client.clj` (61) | **456** | Reuses `cc.model` directly; hosts both stream + microbatch |

- **Code complexity:** Rama eliminated language-boundary duplication (one Clojure domain model shared across topologies, client, and oracle), cutting engine-only code by **61%** (`456` vs `1,174` LOC). PostgreSQL's PL/pgSQL approach avoided extra network round-trips per mutation but required maintaining two implementations of every exact integer formula (Clojure + PL/pgSQL).
- **Operational complexity:** PostgreSQL required a single process, standard SQL tooling, and trivial schema/index inspection. Rama required ZooKeeper, conductor, supervisor, worker JVM sizing (`-Xmx`, direct memory, `-Xss`), a minimum 1,000-port `supervisor.port.range`, non-slash `zookeeper.root` Curator namespace, JAR packaging/deploy, and explicit `set-elem` / `subselect` / `loop<-` dataflow semantics (notably, `set-elem` emits 0 items on missing keys, which silently skipped `<<if (nil? ...)` until we switched deduplication to a subindexed `map-schema`).

---

## Architectural limits observed

### PostgreSQL 16
- **Single-tenant row-lock serialization:** `FOR UPDATE` on the tenant row prevents deadlocks and preserves monotonic versions, but caps single-tenant `pg-tx` throughput and degrades under contention (`261.6 → 163.4 ops/s`).
- **Default isolation trap:** Multi-statement dashboard reads under default `READ COMMITTED` produced torn reads under concurrent writes; consistent views require explicit `REPEATABLE READ` (or a single query / materialized JSON row).
- **Dual-language maintenance:** Pushing cascading math into PL/pgSQL keeps latency low (`4–6 ms`), but duplicates application logic unless generated or kept solely in the app layer (which adds round-trips).
- **Single async drain worker:** Our `pg-async` worker plateaued at ~800 sust. ops/s; scaling further requires sharded `SKIP LOCKED` workers with per-tenant ordering guarantees.

### Rama 1.10.0
- **High per-event stream-topology overhead on single-node RF=1:** Every `rama-stream-ack` event took `55–116 ms p50` even with 1 writer and trivial domain math (`set-scenario`). Decomposing the work across 13 subindexed PStates and sequential `loop<-` steps amplified per-event overhead.
- **Head-of-line blocking for co-located queries on stream tasks:** Query topologies sharing a task thread with a busy stream topology saw read p50 jump from `0.64 ms` to `73.94 ms` on a hot tenant (and p95 `99.38 ms` even at 16 tenants).
- **Subindexed PState proliferation:** Using 13 separate PStates × 2 topologies created 26 PState definitions per task (208 RocksDB instances on 1 worker), correlating with the throughput drop from 16 to 64 tenants (`69.2 → 34.2 ops/s`, hypothesis).
- **Microbatch freshness vs. throughput trade-off:** Microbatching yielded 137× faster reads and 2–3× higher write ack rates than streaming, but introduced `1.4–4.8 s` catch-up lag and high version staleness (`34–99.7%`).
- **No built-in causal conflict detection:** Like PG without version preconditions, concurrent non-commutative mutations on the same entity resolve by depot arrival order.

---

## Questions to ask Rama's author

*(Prepared for review only; no external contact made.)*

1. **Per-event stream latency breakdown:** Why does a single-tenant `rama-stream-ack` event with zero cross-task partitioning take `55–85 ms p50` on a local RF=1 worker (even for `set-budget` touching 1 unit), and how should we profile time spent in depot flush vs. RocksDB reads/writes vs. `loop<-` scheduling?
2. **PState consolidation vs. normalization:** Does splitting tenant state across 13 separate subindexed PStates (208 RocksDB instances across 2 topologies × 8 tasks) severely hurt write latency and 64-tenant scaling compared to fewer composite PStates (e.g., 1–2 subindexed maps keyed by `[entity-type id]`)?
3. **Eliminating query head-of-line blocking on stream tasks:** Is there an idiomatic way in Rama to prevent `<<query-topology` reads from stalling at `74–99 ms` behind busy `stream-topology` updates on a hot partition while preserving atomic cross-PState snapshot reads?
4. **Reducing `microbatch-topology` catch-up latency:** Our microbatch topology had `1.4–4.8 s` catch-up lag on short bursts. Which topology options (e.g., batch interval / flush thresholds / RocksDB tuning) tighten microbatch freshness without losing batching throughput?
5. **Idiomatic idempotency check:** Is `map-schema String Boolean {:subindex? true}` the recommended pattern for event-ID deduplication, and how should long-lived tenants bound `$$seen` growth (TTL / windowing / epoch compaction)?
6. **Multi-node crossover conditions:** At what cluster size, replication factor (`RF=3`), and write rate should we expect a properly consolidated Rama topology to cross over PostgreSQL on strict read-after-write cascading updates?

---

## Caveats

- **Shared host load:** Although timed runs were serialized behind `flock /tmp/canopy-experiment-benchmark.lock`, background host load average started at `10.28` and declined to `5.48` by suite end (a sibling experiment had just finished heavy browser work). Absolute latencies and ops/s may be optimistic/pessimistic relative to an idle dedicated machine, though rotated mode ordering within each config controls for drift.
- **Single-machine topology (`RF=1`):** This benchmark does not test multi-node replication, network partitions, cross-AZ latency, disk failover, or PostgreSQL HA/standby replication.
- **PostgreSQL `read-dashboard` isolation & `next.jdbc` option bug:** The 37 torn reads in the original run occurred because `read-dashboard` ran at default `READ COMMITTED`. Review also discovered that the original `read-snapshot` passed `:isolation-level :repeatable-read`, which `next.jdbc` 1.3.1118 silently ignores (it reads `:isolation`). After fixing `:isolation :repeatable-read` and asserting `SHOW transaction_isolation` inside every transaction under test in [results/pg-isolation-rerun.json](results/pg-isolation-rerun.json), `read committed` produced `36` torn / `383` extended torn reads across `55,131` reads while `repeatable read` produced `0` torn / `0` extended torn reads across `47,727` reads. Those finite samples show no torn reads observed in the rerun, not a formal proof across all possible workloads or isolation edge cases; also note `SHOW transaction_isolation` adds one small round-trip inside every timed read transaction in both rerun arms, and the rerun ran at lower host load (`1.28 → 2.94`) than the original suite (`10.28 → 5.48`).
- **Limited verification on racing same-tenant writers:** In the 30 matrix cells where `n-writers > n-tenants`, verification checked `version == expected_ver` and internal invariant/count checks only, not exact final state equality against an execution-order replay.
- **Dashboard invariant scope:** Original `torn_reads` checks summary alert counts vs. alert maps and non-negative totals. The rerun also added `extended_torn_reads` comparing `root_intelligence` vs. `tenant_summary` totals, though it still does not inspect every unit/month row inside `read-dashboard`.
- **Short burst lengths on microbatch:** Each matrix cell sent `60–320` mutations, so `rama-microbatch`'s fixed ~1.4–3.0 s commit/catch-up tail dominated its reported sustainable ops/s. Longer steady-state runs are needed to measure its true asymptotic throughput.
- **One async drain worker in PostgreSQL:** `pg-async` used a single FIFO worker calling `cc_drain_outbox(32)`. Parallel `SKIP LOCKED` workers partitioned by tenant would lift its sustainable ceiling significantly.
- **Single Rama layout tested:** We tested a normalized 13-PState-per-topology design using `loop<-`; a consolidated PState design, pure `deframaop` without `loop<-`, or `topology.stream.periodic.checkpoint.seconds` tuning might perform substantially better.
- **Synthetic dataset:** Fixed depth-3, 13-unit hierarchy per tenant and synthetic salary/event distributions. Real orgs with skewed fanout (e.g., 5,000-person engineering divisions) or complex effective-dating rules could shift both engines' profiles.
