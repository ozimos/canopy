# Reactive Financial Planning · Experiment Report (Revision 2)

> **Scope & integrity:** Public MIT Canopy experiment using only original code and synthetic data. No proprietary material, local paths, hostnames, IP addresses, or credentials are recorded in tracked artifacts. Timed measurements were serialized with `flock /tmp/canopy-experiment-benchmark.lock` alongside a concurrent experiment on the same host; host load is reported below. Measured data and hypotheses are separated explicitly.

## What Changed in Revision 2

Following review of PR #3, the harness and report were tightened to eliminate premature version-only timing claims:

1. **Oracle-verified state + DOM convergence for every timed edit:** Both the writer and remote observer (`payroll`) now verify **every** KPI (`[data-kpi]`), department cell (`[data-dept] [data-field]`), `by_currency`, and `by_quarter` value against an independent Python oracle series (`scripts/oracle.py` with `series: true`) AND verify delivery of authorized affected ElectricSQL shapes (`scripts/convergence.mjs`).
2. **Version heartbeat separated from true render convergence:** Records `version_seen_ms`, `shapes_seen_ms`, `render_converged_ms`, `version_before_data_count`, `convergence_timeouts`, and `oracle_state_or_dom_mismatches` separately for writer and observer.
3. **Delayed-row regression test (Test 6):** Injects a 350 ms delay on `planning_payroll` (Mode B) and `employee_comp` (Mode C) while letting `model_state` flow immediately, proving premature version-only checks are rejected until real rows converge in state + DOM.
4. **Verified Mode A skips projection maintenance (Test 7) + isolated write-cost microbenchmark:** Programmatically asserts `planning_buckets` checksum stays unchanged on Mode A writes (while Mode A snapshots see the edit and Mode B updates `planning_buckets` atomically), and adds 3 alternating isolated A-vs-B write trials (`72` writes per mode, zero browser/ElectricSQL fan-out).
5. **Distinguished Mode D preview from Mode D approval:** Reports uncommitted local staging (`D-preview`: 0 DB writes, 0 bytes wire, observer unchanged) separately from atomic transactional batch commit (`D-approve`: 23 deltas, server revalidation, and remote observer oracle-verified convergence).
6. **Three real bugs caught & fixed during tightening:**
   - Mode A DOM currency label rendered keyword prefix `:USD:81,600` instead of `USD:81,600` (fixed with `(name c)` in `src-cljs/rp/app.cljs`).
   - Mode D local preview lacked `hiring_plan_update` and suffered a `$1 USD` rounding drift on `CAD` `salary_edit` because `to_usd(old + delta, r) ≠ to_usd(old, r) + to_usd(delta, r)` when both round half-up (fixed by computing `to_usd(new, new_rate) - to_usd(old, old_rate)` when `old_salary` is known).
   - Mode C `payroll` observer waited on unauthorized `vacancies`/`vacancy_comp` shapes (`403`) on hiring edits; `affectedShapesForEdit` now intersects required shapes with the viewer's actual grants, and DOM convergence checks are gated by `:render-rev` so polling does not starve Mode C's main thread.

---

## Executive Summary

Across an 8,000-employee, 2,000-vacancy, 5-department, 5-currency financial planning model running on real **PostgreSQL 16.15**, **ElectricSQL 1.8.1**, a **Clojure 1.12.6** HTTP server + authenticated Shape Proxy, a **ClojureScript** browser app (`shadow-cljs 3.7.1` + `@electric-sql/client 1.5.28`), and headless **Chromium**:

- **Premature version heartbeats are real and common:** In this run, `model_state.version` arrived **before** state+DOM converged on **19/20 writer & 20/20 observer** edits in Mode A (gap **28.0 ms** writer / **14.1 ms** observer), **2/20 writer & 6/20 observer** edits in Mode B (gap **4.1 ms** writer / **6.7 ms** observer), **3/20 observer** edits in Mode C (gap **50.3 ms**), and on **Mode D batch approval** (`43.2 ms` heartbeat vs `106.4 ms` observer state+DOM convergence — **63.2 ms** gap).
- **Best overall live collaborative baseline:** **Mode B (synchronous transactional projections)**. Fastest true oracle-verified convergence for both writer (**29.3 ms p50**, vs 44.4 ms A and 385.3 ms C) and remote observer (**24.2 ms p50**, vs 25.0 ms A and 214.4 ms C), **49% smaller** incremental payloads than A (3,880 vs 7,647 B p50), and modest **224 KB** initial load.
- **Best for sandbox / what-if planning:** **Mode D**. Uncommitted **D-preview** rendered locally in **10.9 ms p50** (0 bytes wire, 0 DB writes, observer untouched). Atomic **D-approve** committed all **23 deltas** with full server transactional revalidation in **24.8 ms** client-to-ack (**21.72 ms** server tx, **26.9 KB**), with remote observer state+DOM convergence in **106.4 ms**.
- **Lowest initial footprint:** **Mode A (on-demand SQL)** — **15.1 KB** initial payload and **7.47 MB** JS heap, at the cost of a second HTTP round-trip on every version bump.
- **Highest cost in this un-indexed implementation:** **Mode C (browser-side ClojureScript full rollup)** — **6,493.9 KB** initial load, **64.42 MB** JS heap, **179.5 ms p50** optimistic local render, and **385.3 ms p50** authoritative ElectricSQL convergence (with `0` timeouts and `0` oracle mismatches).
- **Pure PostgreSQL write cost (isolated A vs B):** Across 3 alternating trials × 24 edits with zero browser/ElectricSQL fan-out, **A = 3.339 ms p50 (3.555 ms mean)** vs **B = 3.313 ms p50 (3.556 ms mean)** — indistinguishable within `fsync`/WAL commit noise on this 309-row summary table.

---

## Measured Benchmark Results (Revision 2)

Raw sanitized samples: [`results/raw-bench.json`](results/raw-bench.json) · Summary: [`results/summary.json`](results/summary.json) · Run date: `2026-12-23T12:17:22Z`

### Environment & Host Load (Measured)

| Metric | Value |
|---|---|
| Logical CPUs | 12 |
| RAM (total / free start / free end) | 24,576 MB / 15,307 MB / 14,994 MB |
| Host load average (start → end) | `1m: 7.62 → 6.69`, `5m: 16.41 → 15.34`, `15m: 16.02 → 15.68` |
| Platform / arch | `linux` / `x64` |
| Serialization lock | `flock /tmp/canopy-experiment-benchmark.lock` |
| Fixture size | 8,000 employees, 2,000 vacancies, 5 departments, 5 currencies (`USD`, `EUR`, `GBP`, `CAD`, `JPY`) |
| PostgreSQL database size | 11.17 MB total; `planning_buckets` = **120 KB (309 rows)** |
| Timed browser edits per mode | 3 warmups + 20 measured (deterministic mix across all 5 edit ops) |

> Note: Elevated host load (`1m: 7.62 → 6.69`, `5m: 16.41 → 15.34`) reflects concurrent background activity on the shared machine; the lock serialized the timed benchmark run itself, not unrelated host processes.

### Main Browser Convergence Table (Oracle-Verified State + DOM, Measured)

| Mode | Init Load (ms) | Init KB | W.Opt p50 | W.Ver p50 | W.Conv p50 / p95 (ms) | W `v<data` / TO / MM | Ack p50 (ms) | Srv Tx p50 (ms) | Rem.Ver p50 | Rem.Conv p50 / p95 (ms) | R `v<data` / TO / MM | Incr B p50 | JS Heap (MB) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **A** · PG on-demand SQL | 176 | **15.1** | n/a | 16.4 | 44.4 / 45.1 | 19 / 0 / 0 | **5.4** | **3.45** | 10.9 | 25.0 / 25.9 | 20 / 0 / 0 | 7,647 | **7.47** |
| **B** · PG sync projection | **153** | 224.0 | n/a | 25.2 | **29.3 / 44.3** | 2 / 0 / 0 | 5.6 | 3.88 | 17.5 | **24.2 / 41.3** | 6 / 0 / 0 | 3,880 | 10.77 |
| **C** · Browser CLJS rollup | 571 | 6,493.9 | 179.5 | 327.4 | 385.3 / 395.8 | 0 / 0 / 0 | 120.3 | 10.37 | 164.1 | 214.4 / 273.3 | 3 / 0 / 0 | **3,309** | 64.42 |
| **D-preview** · local deltas | 157 | 224.0 | n/a | n/a | **10.9 / 11.7** | 0 / 0 / 0 | n/a | n/a | n/a | n/a | n/a | **0** | 9.33 |

Legend: `W.Opt` = Mode C optimistic local state+DOM match · `W.Ver` / `Rem.Ver` = `model_state.version >= targetV` heartbeat · `W.Conv` / `Rem.Conv` = full oracle-verified state + DOM + authorized affected shapes match · `v<data` = edits where version heartbeat arrived before state/DOM/shapes matched oracle · `TO` = convergence timeouts (15 s limit) · `MM` = oracle state/DOM mismatches.

- Notice **A's writer vs observer convergence** (`44.4 ms` vs `25.0 ms`): the writer tab waits for its own `POST /api/edit` + ElectricSQL `model_state` + `/api/snapshot/a` round-trip, while the observer starts its timer when `obsPage` receives the trigger in parallel with the write request.
- **Mode C `W.Opt` vs `W.Conv`:** Writer optimistic state+DOM matched the oracle at **179.5 ms p50**, while authoritative ElectricSQL convergence (`version` + affected normalized shapes + oracle state+DOM) completed at **385.3 ms p50**.
- **Mode C `srv_p50` (10.37 ms) vs `ack_p50` (120.3 ms):** Server transaction cost remained ~10 ms (with `p95 = 86.44 ms` under load), while client main-thread work from the un-indexed 10k-row `rollup-normalized` fold + full `innerHTML = ""` DOM rebuild stretched browser `ack_p50` to **120.3 ms** and grew JS heap to **64.42 MB**.
- **Mode D preview vs approval (separated explicitly):**
  - **D-preview (uncommitted local staging):** `db_version_unchanged_during_preview: true`, `observer_version_unchanged_during_preview: true`, `deltas_staged: 23`, `local_preview_render_ms` p50/p95 = **10.9 / 11.7 ms**, `incremental_payload_bytes` p50 = **0 B**, **0 timeouts**, **0 oracle mismatches**.
  - **D-approve (atomic transactional revalidation & commit of 23 deltas):** `client_ack_ms = 24.8 ms`, `server_tx_ms = 21.721 ms`, `wire_bytes = 26,916 B`, `observer_version_seen_ms = 43.2 ms`, `observer_shapes_seen_ms = 88.4 ms`, `observer_render_converged_ms = 106.4 ms`, `observer_version_before_data: true`, `observer_timed_out: false`, `observer_state_and_dom_match_oracle: true`.
- **Server & ElectricSQL RSS (measured):** Single sequential JVM (`A: 344.5 → B: 466.3 → C: 507.2 → D: 508.7 MB`) and single ElectricSQL node (`A: 317.7 → B: 321.4 → C: 330.3 → D: 336.1 MB`). Because modes shared one JVM/ElectricSQL process sequentially, RSS growth does not isolate per-mode steady-state memory.

### Isolated A vs B Write-Cost Microbenchmark (Measured)

3 alternating trials (`A→B`, `B→A`, `A→B`) × 24 edits per trial (**72 writes per mode**), direct `POST /api/edit` with zero browsers and zero ElectricSQL shape long-polls:

| Mode | Projection Maintenance | Trials `buckets_unchanged` | Tx p50 (ms) | Tx p95 (ms) | Tx Mean (ms) | `salary_edit` p50 | `transfer` p50 | `hiring_plan_add` p50 | `hiring_plan_update` p50 | `budget_edit` p50 |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **A** | Skipped (`skip-projection=true`) | `true, true, true` | 3.339 | 4.403 | 3.555 | 3.330 | 3.337 | 3.275 | 3.285 | 3.374 |
| **B** | Atomic `planning_buckets` delta | `false, false, false` | 3.313 | 4.256 | 3.556 | 3.321 | 3.425 | 3.334 | 3.250 | 3.201 |

**Interpretation:** Trial 1 (`A=3.992 / B=4.090 ms`) showed cold-JVM/PG warmup; Trials 2–3 (`B=3.267 / A=3.255 ms` and `A=3.269 / B=3.271 ms`) converged tightly. On a 309-row summary table with single-writer sequential commits, PostgreSQL transaction commit / WAL `fsync` + `model_state` + `edit_log` dominate write latency (~3.3 ms), masking the sub-0.1 ms cost of upserting 1–2 bucket rows. In an earlier high-load run (`load_1m ~59`), single-trial jitter swung B up by ~0.5 ms — confirming that per-write A-vs-B differences under ~0.5 ms should be treated as noise unless measured with sustained multi-writer contention or larger bucket cardinality.

---

## Verification Evidence (Measured)

Raw sanitized test report: [`results/verification.json`](results/verification.json)

- **Clojure unit tests (`test/rp/core_test.clj`):** 4 tests, 22 assertions, 0 failures.
- **Test 1 — Deterministic edit parity vs independent Python oracle:** **19/19 checks** across Modes `A`, `B`, `C`, `D` and 6 users (`director`, `partner`, `payroll`, `recruiter`, `staff`, `planner_df`).
- **Test 2 — Two-user live collaboration (ElectricSQL):** **PASS** (`director` Mode C → `payroll` Mode B, **219 ms** end-to-end, exact oracle match).
- **Test 3 — Live revocation & zero hidden pay wire audit:** **PASS** — `0` hidden pay leaks for `staff` initial load and `partner` post-revocation responses; `409` on stale epoch, `403` on revoked access and client `where`/`table` overrides.
- **Test 4 — Offline / reconnect & reconciliation:** **PASS** — reconciled all 8 missed edits to `v9` matching the Python oracle in **13,568 ms** *(note: reconnect timing is sensitive to shared-host load; earlier runs measured `920–964 ms` under light load and `178 s` during a `load_1m ≈ 59` spike)*.
- **Test 5 — Sandbox scenario server revalidation (Mode D):** **PASS** (`200` happy approval, `409 stale_base`, `422 budget_exceeded`, `403` revoked mid-draft actor; baseline remained at `v2`).
- **Test 6 — Delayed-row regression (detects premature heartbeat):** **PASS** — injecting a 350 ms delay on the live financial shape update while letting `model_state` flow immediately triggered `version_before_data: true` on **both** Mode B (`planning_payroll`: `version_seen=55.4 ms`, `shapes_seen=405.7 ms`, `render_converged=413.7 ms`, gap **358.3 ms**) and Mode C (`employee_comp`: `version_seen=110.2 ms`, `shapes_seen=404.7 ms`, `render_converged=451.2 ms`, gap **341.0 ms**).
- **Test 7 — Mode A skips `planning_buckets` maintenance:** **PASS** — Mode A `salary_edit` left `planning_buckets` checksum completely unchanged (`646,606,131 → 646,606,131`) while Mode A snapshot reflected the edit and Mode B snapshot remained stale; applying the same edit in Mode B updated `planning_buckets` atomically (`646,606,131 → 646,608,631`).

---

## Implementation Complexity (Measured SLOC)

| File | SLOC | Role |
|---|---:|---|
| `resources/schema.sql` | 173 | Normalized tables, split comp/roster tables, `planning_buckets`, exact integer `to_usd()`, `planning_facts_v`, `replica identity full` |
| `src/rp/core.clj` | 242 | Exact FX math, deterministic fixture (`chart.fixture`), ABAC SQL builder (`chart.access/allowed?`) |
| `src/rp/db.clj` | 550 | Mode A SQL, Mode B transactional delta projection, edit commit, policy updates, scenario revalidation |
| `src/rp/proxy.clj` | 187 | Authenticated ElectricSQL Shape Proxy, epoch checks, long-poll cancellation, response-boundary recheck |
| `src/rp/server.clj` | 288 | HTTP server, sessions, SSE policy invalidation, loopback proxy origins, checksum/admin endpoints |
| `src-cljs/rp/app.cljs` | 1,216 | Interactive UI, ElectricSQL `ShapeStream` client, Modes A/B/C/D, exact FX deltas, revocation purge |
| **Total** | **2,656** | Entire self-contained experiment |

---

## Measured Facts vs Hypotheses

### Measured Facts
1. Version heartbeats routinely arrive before full state+DOM convergence (`19/20` writer & `20/20` observer in A; `2/20` & `6/20` in B; `3/20` observer in C; and D-approve observer `43.2 ms` vs `106.4 ms`).
2. Mode A truly skips `planning_buckets` maintenance (`buckets_unchanged: true` across all 3 isolated trials and Test 7).
3. Under isolated sequential writes (`72` per mode), Mode A and Mode B commit latencies are virtually identical (`3.555 ms` vs `3.556 ms` mean).
4. Naive delta FX conversion (`to_usd(delta, r)`) drifts by `$1 USD` on non-additive half-up rounding boundaries (e.g., `CAD` `rate_micro = 735000`); computing `to_usd(new, new_rate) - to_usd(old, old_rate)` restores bit-for-bit oracle parity.
5. Mode C's un-indexed full-table fold + full DOM rebuild dominates client latency (`W.Opt = 179.5 ms`, `Ack = 120.3 ms`, `W.Conv = 385.3 ms`, JS heap `64.42 MB`).

### Hypotheses (Not Tested in This Run)
1. Replacing Mode C's full 10k-row fold and `innerHTML = ""` rebuild with an incremental bucket index and keyed DOM diffing would likely reduce Mode C's client latency and heap churn substantially, though initial **6.49 MB** raw sync payload would remain without filtering/pagination.
2. Under multi-writer contention or high-cardinality projections (tens of thousands of bucket rows instead of 309), synchronous `planning_buckets` upserts in Mode B would likely exhibit measurable write amplification relative to Mode A.
3. TLS + HTTP/2 in production would remove the need for multiple loopback proxy origins in Mode C.

---

## Caveats & Disclosed Gaps

1. **Shared-host load:** Even under `flock`, external host load was elevated (`load_1m = 7.62 → 6.69`; earlier transient spike up to `59.2`). Repeat on an idle host for tight micro-latency comparisons.
2. **Single-machine loopback & uncompressed HTTP/1.1:** WAN latency would amplify Mode A's refetch round-trip and Mode C's 6.49 MB initial snapshot, while HTTP gzip/brotli would shrink Mode C's wire bytes (not its parse/heap cost).
3. **Mode D preview metadata:** Self-contained preview deltas include old/new entity metadata (`old_salary`, `old_usd_salary`, `unit_id`, `job_track`, `job_level`, `currency`) so Mode D avoids syncing 8k/2k raw rows and avoids half-up FX rounding drift. **Server approval (`POST /api/scenario/approve`) strictly ignores client metadata** and revalidates every delta against authoritative PostgreSQL rows.
4. **Sequential JVM/ElectricSQL RSS:** Process RSS grew monotonically across modes run inside the same JVM/ElectricSQL instances; it does not isolate per-mode steady-state memory.
5. **Scope limits:** Single writer in timed loops; no FX-rate-edit live race benchmark; no ElectricSQL crash/restart recovery mid-stream; in-memory UUID session tokens for this synthetic local demo only.

---

## Conclusions

- **Use B** as the default live collaborative architecture: best true oracle-verified convergence (writer **29.3 ms**, observer **24.2 ms** p50), 224 KB initial load, ~10.8 MB JS heap, 49% smaller incremental payloads than A, and negligible write overhead on low-cardinality projections.
- **Layer D** on top of B for sandbox planning and bulk edits: **10.9 ms p50** zero-network local previews with exact non-additive FX math, cleanly separated from **24.8 ms** atomic transactional batch approval (23 deltas, server revalidated).
- **Use A** when minimizing initial payload (**15.1 KB**) and backend projection state matters most.
- **Reserve C** for offline-first row-level analysis over full authorized datasets — and pair it with incremental client-side indexes, keyed DOM rendering, compression, HTTP/2, and strict proxy-enforced row/column authorization.
