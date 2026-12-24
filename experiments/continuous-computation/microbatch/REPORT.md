# Sustained Rama Microbatching vs. Streaming and PostgreSQL Incremental Projections

> [!NOTE]
> Self-contained follow-up experiment under `experiments/continuous-computation/microbatch/` built on PR #4 (`c15057a`). All existing PR #4 raw data and reports remain untouched. Predeclared methodology: [PROTOCOL.md](PROTOCOL.md). All data are **measured** on synthetic inputs with original MIT code; unprofiled internal explanations are marked as **hypotheses**.

## Answer to the research question

> *At what sustained offered load, if any, does native Rama 1.10.0 microbatching improve throughput while keeping the same financial dashboard freshness and consistency as PostgreSQL incremental projections and Rama streaming?*

1. **Against PostgreSQL 16 (`repeatable read` asserted on every read): no crossover occurred at any tested rate or traffic pattern.** On this single-host RF=1 machine, `pg-tx` sustained **399.2 ops/s** (`4.1 / 4.8 / 9.7 ms` applied visibility, `0.35 / 0.46 ms` reads, **Strict Interactive PASS**; pilot ceiling **930.0 ops/s**), and 4-worker sharded `pg-async` sustained **400.0 ops/s** (`3.2 / 4.2 ms` append ACK, `21.3 / 32.6 / 35.7 ms` applied visibility, `0.36 / 0.47 ms` reads, **Interactive Dashboard PASS**; pilot ceiling **977.1 ops/s**). The strongest Rama microbatch configuration (`mb-cons-default`) sustained **75.0 ops/s** (`83.6 / 193.8 ms` append ACK, `816.1 / 1,114.4 ms` applied visibility, **Near-Real-Time Analytics PASS**; pilot ceiling **81.1 ops/s** — **11.5× below `pg-tx` and 12.0× below `pg-async4`**) while using **~3.6–4.9 GiB RSS** vs PostgreSQL's **~0.8–2.0 GiB RSS**.
2. **Within Rama itself: layout consolidation (`13 → 2` PStates) drove a 4×–43× improvement, and microbatching crossed over streaming on ceiling and read latency at the cost of ~10× higher visibility latency.**
   - **`13 → 2` PStates** lifted `stream-*-ack @ 40 ops/s` from saturated **`29.8 ops/s` (`2,239 ms` p50)** to steady **`40.0 ops/s` (`53.6–54.5 ms` p50)**, and improved `mb-*-tuned @ 40 ops/s` applied visibility from **`2,028.1 / 2,656.4 ms`** (backlog `59–101`, drain `1,643 ms`) to **`522.2 / 743.8 ms`** (backlog `10–28`, drain `85 ms`).
   - **Microbatch vs. stream (consolidated 2-PState layout, `dist-16`):** `stream-cons-ack` peaked at **52.8 ops/s** (pilot) and `stream-cons-append` peaked at **74.8 ops/s** (pilot), while `mb-cons-default` sustained **75.0 ops/s** (0 shed, non-runaway backlog `34–69`, drain `427 ms`) and peaked at **81.1 ops/s** (pilot) with lower median read latency (**`1.69 ms`** vs `1.79–4.07 ms` sustained; **`1.58 ms`** vs `21.68 ms` in short pilots). The trade-off was **~10× worse applied visibility** (`565–584 ms` vs `54 ms` p50 at `40 ops/s`), placing `mb-cons-default` in **Near-Real-Time Analytics** while `stream-cons-ack` passed **Interactive Dashboard**.
3. **Tuning Rama microbatch knobs vs. defaults gave only minor p50 movement (and `batch-tuned` hurt).** `low-latency` shaved ~7% off `applied_vis p50` at `40 ops/s` sustained (`565–584 → 522.2 ms`, drain `131–323 → 85 ms`), still missing the `500 ms` Interactive Dashboard threshold, with a slightly lower pilot ceiling (`77.6` vs `81.1 ops/s`). `batch-tuned` reduced pilot ceiling (`65.8–67.9 ops/s`) and raised applied visibility p50 (`3,803 ms` at `120` offered).
4. **Correctness & recovery passed completely across 1.47M+ reads.** Across all 26 pilots and 11 sustained 2-minute runs (**1,470,508 total dashboard reads**, **897,700 PG `SHOW transaction_isolation = "repeatable read"` assertions**): **0 write/read errors, 0 torn reads, 0 extended torn reads, 0 missing events after drain, 100% duplicate-replay no-op, 0 source-limited runs**, and exact `cc.oracle/recompute-all` parity on all `dist-16` runs. Killing the isolated `MbCons` worker JVM (`SIGKILL`) recovered pre-kill version `86` in **4.29 s** (vs **11.30 s** on the original 13-PState `WorkforceModule`), ignored 10 duplicate replays, and converged cleanly to exact oracle version `106`.

---

## Verified Rama 1.10.0 knobs & unsupported settings

Every deployed module's `InputDynamicOptions` and `MicrobatchTopologyStats` were read directly back from the running Rama conductor (`results/verify-*.json`).

| Profile | Verified `InputDynamicOptions` from live conductor |
| --- | --- |
| `default` (`mb-cons`, `mb-13p`, `stream-cons`, `stream-13p`) | `{:module nil, :topology nil, :pstate nil, :depot nil}` |
| `low-latency` (`mb-cons`, `mb-13p`) | `workforce-mb`: `ack.delay.base.millis=0`, `ack.delay.step.millis=0`, `empty.sleep.time.millis=1`, `poll.new.data.frequency.millis=1`, `force.delay.millis=0`; `*events`: `depot.minimum.append.flush.millis=0`, `depot.microbatch.max.records=100` |
| `batch-tuned` (`mb-cons`) | `workforce-mb`: `ack.delay.base.millis=2`, `ack.delay.step.millis=2`, `empty.sleep.time.millis=5`, `poll.new.data.frequency.millis=2`, `force.delay.millis=0`; `*events`: `depot.minimum.append.flush.millis=5`, `depot.microbatch.max.records=1000`, `depot.append.batch.max.size=200` |

**Explicitly absent / unsupported knobs in Rama 1.10.0 (not guessed):**
- No `topology.microbatch.min.batch.size`, `topology.microbatch.max.batch.bytes`, `topology.microbatch.linger.ms`, `topology.microbatch.target.latency.millis`, or `topology.microbatch.commit.interval.millis`.
- No `topology.microbatch.parallelism` (controlled via `--tasks` / `--threads`).

---

## Stage 1 — Short open-loop pilots (`10s` warmup + `20s` steady + separate drain)

All 26 pilots recorded under `results/pilots/*.json` (isolated single-topology modules, `tasks=8, threads=8, workers=1, RF=1`, `4` writers, `4` continuous readers, independent `event_id` tracker polling every `25 ms`, `0` errors, `0` torn/ext-torn, `0` missing, `dup=True`, `src_lim=False`).

| Mode | Traffic | Rate | Sched/Admit/Shed | Append/Applied (ops/s) | Append p50/p95 (ms) | Applied p50/p95/p99 (ms) | Read p50/p95 (ms) | Drain (ms) | Tiers (S/I/A) |
| --- | --- |---:|---:|---:|---:|---:|---:|---:| --- |
| `pg-tx` | `dist-16` | 100 | 2000/2000/0 | 100.0/100.0 | 4.4/4.5 | 4.4/4.5/5.5 | 0.30/0.40 | 3 | **Y/Y/Y** |
| `pg-tx` | `dist-16` | 400 | 8000/8000/0 | 400.1/400.1 | 4.4/5.0 | 4.4/5.0/7.2 | 0.35/0.46 | 2 | **Y/Y/Y** |
| `pg-tx` | `dist-16` | 1000 | 20000/18600/1400 | 930.0/930.0 | 143.6/245.6 | 143.6/245.6/266.6 | 0.36/0.48 | 179 | N/N/N |
| `pg-tx` | `hot-1` | 150 | 3000/3000/0 | 150.1/150.1 | 4.1/4.9 | 4.1/4.9/6.1 | 0.32/0.42 | 1 | **Y/Y/Y** |
| `pg-async` (1w) | `dist-16` | 100 | 2000/2000/0 | 100.0/100.0 | 2.1/3.1 | 19.3/30.2/31.6 | 0.30/0.40 | 23 | N/**Y/Y** |
| `pg-async` (1w) | `dist-16` | 400 | 8000/8000/0 | 400.1/400.1 | 2.9/4.0 | 23.0/35.2/39.4 | 0.35/0.45 | 17 | N/**Y/Y** |
| `pg-async` (1w) | `hot-1` | 150 | 3000/3000/0 | 150.1/150.1 | 2.6/3.3 | 19.2/30.2/31.6 | 0.31/0.41 | 21 | N/**Y/Y** |
| `pg-async` (4w) | `dist-16` | 400 | 8000/8000/0 | 400.1/400.1 | 2.8/4.2 | 20.8/31.9/34.5 | 0.34/0.43 | 21 | N/**Y/Y** |
| `pg-async` (4w) | `dist-16` | 1000 | 20000/19542/458 | 977.1/977.1 | 231.5/256.5 | 252.1/281.1/293.5 | 0.37/0.49 | 231 | N/N/N |
| `stream-13p-ack` | `dist-16` | 40 | 800/596/204 | 29.8/29.8 | 2239.0/2942.1 | 2239.0/2942.1/3192.0 | 23.16/97.27 | 2713 | N/N/N |
| `stream-cons-ack` | `dist-16` | 40 | 800/800/0 | 40.0/40.0 | 51.7/56.7 | 51.7/56.7/67.8 | 21.68/27.60 | 3 | N/**Y/Y** |
| `stream-cons-ack` | `dist-16` | 120 | 2400/1055/1345 | 52.8/52.8 | 906.0/2394.6 | 906.0/2394.6/2831.8 | 4.55/43.87 | 1666 | N/N/N |
| `stream-cons-append` | `dist-16` | 120 | 2400/1495/905 | 74.8/74.8 | 3736.4/5026.3 | 3984.9/5274.5/5569.6 | 21.61/60.58 | 3893 | N/N/N |
| `stream-cons-append` | `dist-16` | 300 | 6000/1483/4517 | 74.2/74.2 | 3310.3/5450.9 | 3740.7/5739.6/5937.9 | 24.14/61.65 | 3946 | N/N/N |
| `mb-13p-default` | `dist-16` | 40 | 800/800/0 | 40.0/40.0 | 141.3/495.9 | 2159.8/2776.3/2868.6 | 0.51/17.31 | 1733 | N/N/**Y** |
| `mb-13p-tuned` | `dist-16` | 40 | 800/800/0 | 40.0/40.0 | 183.5/493.7 | 2103.2/2727.8/2825.6 | 0.52/19.54 | 1912 | N/N/**Y** |
| `mb-13p-tuned` | `dist-16` | 120 | 2400/1256/1144 | 62.8/62.8 | 1756.0/2889.3 | 3946.6/5205.8/5454.6 | 0.50/22.34 | 4294 | N/N/N |
| `mb-cons-default` | `dist-16` | 40 | 800/800/0 | 40.0/40.0 | 39.7/121.5 | 580.0/815.0/842.9 | 1.58/31.13 | 420 | N/N/**Y** |
| `mb-cons-default` | `dist-16` | 120 | 2400/1621/779 | 81.1/81.1 | 2080.1/3539.6 | 2917.6/4331.5/4580.2 | 1.64/41.16 | 3427 | N/N/N |
| `mb-cons-default` | `hot-1` | 60 | 1200/1200/0 | 60.0/60.0 | 63.9/115.5 | 574.8/759.4/800.0 | 12.62/70.02 | 476 | N/N/**Y** |
| `mb-cons-tuned` | `dist-16` | 40 | 800/800/0 | 40.0/40.0 | 47.6/127.1 | 539.3/842.9/874.3 | 1.56/36.33 | 387 | N/N/**Y** |
| `mb-cons-tuned` | `dist-16` | 120 | 2400/1552/848 | 77.6/77.6 | 3087.3/3892.6 | 3800.7/4618.8/4848.7 | 1.60/49.41 | 3985 | N/N/N |
| `mb-cons-tuned` | `dist-16` | 300 | 6000/1535/4465 | 76.8/76.8 | 2559.7/5058.0 | 3251.2/5696.5/6005.2 | 1.60/44.92 | 4808 | N/N/N |
| `mb-cons-tuned` | `hot-1` | 60 | 1200/1200/0 | 60.0/60.0 | 73.2/113.4 | 558.2/720.8/771.6 | 13.11/63.82 | 433 | N/N/**Y** |
| `mb-cons-batch` | `dist-16` | 120 | 2400/1316/1084 | 65.8/65.8 | 3215.0/4631.9 | 3803.0/5215.0/5406.5 | 1.52/38.95 | 5021 | N/N/N |
| `mb-cons-batch` | `dist-16` | 300 | 6000/1358/4642 | 67.9/67.9 | 3231.3/4526.1 | 3823.5/5152.6/5332.9 | 1.54/38.17 | 4654 | N/N/N |

---

## Stage 2 — Sustained continuous ingestion (`20s` warmup + `120s` steady + separate drain)

All 11 sustained runs recorded under `results/sustained/*.json` (**1,045,120** reads, **598,169** PG `repeatable read` assertions, **0 errors, 0 torn, 0 extended torn, 0 missing, `dup=True`, `src_lim=False`, `backlog_runaway=False`**).

| Run | Mode | Traffic | Rate | Sched/Admit/Shed | Append p50/p95/p99 (ms) | Applied p50/p95/p99 (ms) | Read p50/p95 (ms) | Drain (ms) | Reads | Tiers (S/I/A) |
| --- | --- | --- |---:|---:|---:|---:|---:|---:|---:| --- |
| `pg-tx-dist16-r400-s120` | `pg-tx` | `dist-16` | 400 | 48000/47907/93 | 4.1/4.8/9.7 | 4.1/4.8/9.7 | 0.35/0.46 | 3 | 198,550 | **Y/Y/Y** |
| `pg-async4-dist16-r400-s120` | `pg-async` (4w) | `dist-16` | 400 | 48000/48000/0 | 3.2/4.2/6.2 | 21.3/32.6/35.7 | 0.36/0.47 | 13 | 197,560 | N/**Y/Y** |
| `pg-tx-hot1-r150-s120` | `pg-tx` | `hot-1` | 150 | 18000/18000/0 | 3.8/4.8/5.6 | 3.8/4.8/5.6 | 0.31/0.41 | 2 | 202,059 | **Y/Y/Y** |
| `mb-cons-def-dist16-r40-rep1` | `mb-cons-default` | `dist-16` | 40 | 4800/4800/0 | 40.7/126.5/147.6 | 565.4/780.6/831.3 | 1.69/24.48 | 323 | 65,112 | N/N/**Y** |
| `mb-cons-def-dist16-r40-rep2` | `mb-cons-default` | `dist-16` | 40 | 4800/4800/0 | 42.3/128.5/165.5 | 583.7/819.6/959.9 | 1.69/24.43 | 131 | 64,308 | N/N/**Y** |
| `mb-cons-def-dist16-r75-s120` | `mb-cons-default` | `dist-16` | 75 | 9000/9000/0 | 83.6/193.8/313.7 | 816.1/1114.4/1217.3 | 1.91/35.58 | 427 | 48,044 | N/N/**Y** |
| `mb-cons-def-hot1-r50-s120` | `mb-cons-default` | `hot-1` | 50 | 6000/6000/0 | 77.1/125.1/144.0 | 652.8/855.9/909.9 | 21.02/72.18 | 460 | 16,749 | N/N/**Y** |
| `mb-cons-tun-dist16-r40-s120` | `mb-cons-tuned` | `dist-16` | 40 | 4800/4800/0 | 43.0/126.0/147.0 | 522.2/743.8/818.0 | 1.69/28.81 | 85 | 60,498 | N/N/**Y** |
| `stream-cons-ack-dist16-r40-rep1` | `stream-cons-ack` | `dist-16` | 40 | 4800/4800/0 | 53.6/90.0/110.6 | 53.6/90.0/110.6 | 4.07/27.51 | 5 | 39,388 | N/**Y/Y** |
| `stream-cons-ack-dist16-r40-rep2` | `stream-cons-ack` | `dist-16` | 40 | 4800/4800/0 | 54.5/76.1/90.8 | 54.5/76.1/90.8 | 1.79/25.45 | 3 | 48,924 | N/**Y/Y** |
| `mb-13p-tun-dist16-r40-s120` | `mb-13p-tuned` | `dist-16` | 40 | 4800/4800/0 | 135.9/474.6/543.0 | 2028.1/2656.4/2813.1 | 0.55/13.82 | 1643 | 103,928 | N/N/**Y** |

### Backlog & resource trajectories (5-second buckets)

| Run | Backlog min/max/end | RSS (MiB) | Host CPU (%) | `loadavg` 1m |
| --- |---:|---:|---:|---:|
| `pg-tx-dist16-r400-s120` | 0 / 2 / 0 | 802–1,254 | 10.2–12.9% | 3.63–4.05 |
| `pg-async4-dist16-r400-s120` | 0 / 12 / 0 | 948–2,033 | 14.3–18.8% | 4.01–5.23 |
| `pg-tx-hot1-r150-s120` | 0 / 1 / 0 | 502–742 | 6.7–10.6% | 1.78–3.57 |
| `mb-cons-def-dist16-r40-rep1` | 14 / 28 / 14 | 3,673–4,365 | 8.5–16.6% | 5.54–9.82 |
| `mb-cons-def-dist16-r40-rep2` | 12 / 28 / 12 | 3,647–4,166 | 7.8–10.5% | 7.47–9.81 |
| `mb-cons-def-dist16-r75-s120` | 34 / 69 / 34 | 4,486–4,839 | 6.5–8.8% | 9.11–10.24 |
| `mb-cons-def-hot1-r50-s120` | 23 / 41 / 23 | 4,846–4,881 | 5.6–8.7% | 6.31–8.22 |
| `mb-cons-tun-dist16-r40-s120` | 10 / 28 / 10 | 3,716–4,331 | 6.9–10.0% | 6.79–10.61 |
| `stream-cons-ack-dist16-r40-rep1` | 0 / 4 / 0 | 3,792–4,559 | 5.0–9.5% | 4.48–6.02 |
| `stream-cons-ack-dist16-r40-rep2` | 0 / 3 / 0 | 4,794–5,407 | 4.1–7.0% | 5.32–5.93 |
| `mb-13p-tun-dist16-r40-s120` | 59 / 101 / 62 | 3,662–3,772 | 5.8–9.2% | 9.50–11.22 |

**Why was `loadavg` higher during Rama runs (`5.5–11.2`) than during PG runs (`1.8–5.2`) even though host CPU% was only `5–10%`?**
**Hypothesis (unprofiled):** Rama's 8 task threads + Netty/RocksDB/ZK/conductor threads likely spend substantial time in `D`/uninterruptible disk I/O wait or runnable spin-wait during frequent local fsync/commit cycles, inflating Linux's load average without saturating all 12 CPU cores.

---

## Recovery check (`MbCons` worker `SIGKILL`)

Recorded in [results/recovery-mb-cons.json](results/recovery-mb-cons.json):
- Pre-kill: `86` events (`46` seed + `40` mutations) appended via `:append-ack`, confirmed applied via `applied-ids`, matched `cc.oracle/recompute-all` bit-for-bit.
- Sent `SIGKILL` to the isolated `MbCons` worker JVM.
- Supervisor restarted the worker; `snapshot` recovered exact version **`86`** in **`4.29 s`** (`4,286.21 ms`) — **2.6× faster** than the 13-PState `WorkforceModule` (`11.30 s` in the parent experiment).
- Replayed 10 already-applied events + appended 20 new events → converged cleanly to exact oracle version **`106`** with duplicate replay verified as a no-op.

---

## Implications for analytics vs. interactive decisions

- **Interactive strict decisions (`≤ 50 ms` visibility, `0` stale, `0` torn):** Use **`pg-tx`** with `:isolation :repeatable-read`. It sustained `400 ops/s` on `dist-16` (`4.1/4.8/9.7 ms`) and `150 ops/s` on `hot-1` (`3.8/4.8/5.6 ms`) in ~0.5–1.3 GiB RAM.
- **Interactive dashboards (`≤ 500 ms` visibility, `0` torn):** **`pg-tx`** or sharded **`pg-async` (4 workers)** both passed easily at `400 ops/s` (`21.3/32.6 ms` for `pg-async4`). Within Rama, **`stream-cons-ack`** passed (`53.6–54.5 ms` p50, `76.1–90.0 ms` p95 at `40 ops/s`, up to ~`50 ops/s` pilot ceiling). **Rama microbatching did *not* meet the 500 ms interactive dashboard threshold** (`522–584 ms` p50, `744–820 ms` p95 even at `40 ops/s`).
- **Near-real-time analytics (`≤ 5,000 ms` visibility, `0` torn):** **`mb-cons-default`** held `75.0 ops/s` sustained (`816/1,114 ms` vis, `1.91/35.58 ms` read, stable backlog `34–69`, drain `427 ms`) and peaked at `81.1 ops/s` — outperforming both `stream-cons-ack` (`52.8 ops/s`) and `stream-cons-append` (`74.8 ops/s`) on ceiling while keeping reads fast. On this single-host RF=1 setup, `pg-async4` still delivered ~12× higher ceiling (`977 ops/s`) with ~30× lower visibility latency.
- **Layout before knobs:** Consolidating from `13` subindexed PStates to `2` PStates (`$$c_seen` + `$$c_state`) delivered **4×–43×** larger improvements in Rama than any dynamic option change. Always measure PState consolidation before tuning microbatch timers.

---

## Limitations & caveats

1. **Single-host, `RF=1`:** Neither Rama's multi-node horizontal scaling (`RF=3`, multiple workers/machines) nor PostgreSQL HA/standby replication latency was tested.
2. **Composite blob scaling trade-off:** `MbCons` stores each tenant's entire state map (48 employees, 13 units) in one `$$c_state` entry. For tenants with 10,000+ employees, rewriting the full tenant map per event would grow costly — a hybrid layout (consolidated rollups/intelligence + sharded/subindexed entity tables) would be needed.
3. **`25 ms` visibility tracker polling floor:** Non-strict `applied_vis_ms` includes up to ~`25 ms` of polling delay plus batched RPC time (identical for `pg-async`, `stream-*-append`, and `mb-*`).
4. **No causal-order check on `hot-1`:** On `hot-1` (4 concurrent writers racing on 1 tenant), verification checked independent `event_id` coverage (`missing=0`), exact `version`, cross-table invariants, and duplicate replay no-op — not exact final state equality against an execution trace.
5. **Minor `pg-tx-dist16-r400-s120` shedding (`93/48,000` = `0.19%`):** Bounded `max_in_flight=64` briefly shed 0.19% of scheduled arrivals during a GC/checkpoint blip; still comfortably above the predeclared `99%` admission gate.
6. **Small `batch-tuned` / `low-latency` option grid:** We tested 3 verified profiles (`default`, `low-latency`, `batch-tuned`); other combinations (e.g., `topology.microbatch.pstate.flush.path.count` or RocksDB block-cache tuning) were not swept.
7. **Unbounded `$$c_seen` / `event_log`:** Both engines kept all `event_id`s for exact replay verification and independent coverage checking; long-running production deployments would need TTL/compaction windows.
