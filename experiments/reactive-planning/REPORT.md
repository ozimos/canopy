# Reactive Financial Planning · Experiment Report

> **Scope & integrity:** Public MIT Canopy experiment using only original code and synthetic data. No proprietary material, local paths, hostnames, IP addresses, or credentials are recorded in tracked artifacts. Timed measurements were serialized with `flock /tmp/canopy-experiment-benchmark.lock` alongside a concurrent experiment on the same host; host load is reported below. Measured data and hypotheses are separated explicitly.

## Executive Summary

Across an 8,000-employee, 2,000-vacancy, 5-department, 5-currency financial planning model running on real **PostgreSQL 16.15**, **ElectricSQL 1.8.1**, a **Clojure 1.12.6** HTTP server + authenticated Shape Proxy, a **ClojureScript** browser app (`shadow-cljs 3.7.1` + `@electric-sql/client 1.5.28`), and headless **Chromium**:

- **Best overall live collaborative baseline:** **Mode B (synchronous transactional projections)**. It beat Mode A by **33% on edit input-to-render** (36.3 vs 54.4 ms p50), **32% on remote viewer propagation** (38.4 vs 56.6 ms p50), and **49% on incremental payload** (3,881 vs 7,647 B p50), while adding zero write-latency penalty (server tx p50 **3.67 ms** vs **4.02 ms** for A) and maintaining a tiny **120 KB / 309-row** `planning_buckets` table in PostgreSQL.
- **Best for sandbox planning / what-if workflows:** **Mode D (PostgreSQL baseline + local scenario deltas)**. It matched Mode B's modest **224 KB** initial load (vs **6.5 MB** for C), rendered every local delta in **26.3 ms p50** (mostly the 2× `requestAnimationFrame` measurement floor) with **0 bytes** of incremental wire traffic, and committed a full **23-delta batch atomically** with server-side transactional revalidation in **29.8 ms** (26.1 ms server time, 26.8 KB).
- **Lowest initial footprint:** **Mode A (PostgreSQL on-demand SQL)**. Only **15.1 KB** initial payload and **5.73 MB** browser JS heap, at the cost of an extra read round-trip and 2× larger per-edit refresh payload.
- **Highest cost in this implementation:** **Mode C (authorized browser-side ClojureScript full rollup over normalized shapes)**. Syncing raw normalized tables required **6.49 MB** initial payload (**29× Mode B**, **429× Mode A**), **32.5 MB** JS heap, and **70.0 ms p50** input-to-render because every edit re-folded all 10,000 rows in the browser (details and untested optimization hypothesis below).
- **Security & correctness:** All **19/19** deterministic edit checks matched an independent Python oracle bit-for-bit across all 4 modes and 6 personas. Live revocation delivered **0 hidden pay bytes** across all inspected post-revocation responses (`staff`: 12 responses, `partner` after revoke: 17 responses), rejected stale-epoch proxy requests with `409`, rejected revoked requests and client `where`/`table` override attempts with `403`, and reconciled **8 missed edits** after disconnect in **942 ms**.

---

## Measured Benchmark Results

Raw sanitized samples: [`results/raw-bench.json`](results/raw-bench.json) · Summary: [`results/summary.json`](results/summary.json) · Run date: `2026-12-23T11:51:26Z`

### Environment & Host Load (Measured)

| Metric | Value |
|---|---|
| Logical CPUs | 12 |
| RAM (total / free start / free end) | 24,576 MB / 16,408 MB / 15,233 MB |
| Host load average (start → end) | `1m: 4.03 → 3.51`, `5m: 2.34 → 2.31`, `15m: 1.42 → 1.43` |
| Platform / arch | `linux` / `x64` |
| Serialization lock | `flock /tmp/canopy-experiment-benchmark.lock` |
| Fixture size | 8,000 employees, 2,000 vacancies, 5 departments, 5 currencies (`USD`, `EUR`, `GBP`, `CAD`, `JPY`) |
| PostgreSQL database size | 11.17 MB total; `planning_buckets` = **120 KB (309 rows)** |
| Edits per mode | 3 warmups + 20 measured (deterministic mix of `salary_edit`, `transfer`, `hiring_plan_add`, `hiring_plan_update`, `budget_edit`) |

> Note: Elevated host load (`~3.5–4.0` on 12 CPUs) reflects concurrent background activity on the shared machine; the lock serialized the timed benchmark run itself, not unrelated host processes.

### Latency, Payload, Memory, and Consistency (Measured)

| Mode | Init Load (ms) | Init Payload (KB) | API Reqs (init) | I2R p50 / p95 (ms) | Ack p50 / p95 (ms) | Server Tx p50 / p95 (ms) | Remote p50 / p95 (ms) | Incr Payload p50 (B) | Browser JS Heap (MB) | Server RSS (MB) | Electric RSS (MB) | Stale / Inconsistent |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **A** · PG on-demand SQL | 171 | **15.1** | 10 | 54.4 / 55.6 | 6.0 / 6.4 | 4.02 / 4.35 | 56.65 / 57.70 | 7,647 | **5.73** | 349.6 | 331.8 | 0 / 0 |
| **B** · PG sync projection | **162** | 224.0 | 14 | 36.3 / 37.5 | **5.5 / 6.3** | **3.67 / 4.46** | **38.37 / 39.54** | 3,881 | 12.46 | 469.8 | 327.7 | 0 / 0 |
| **C** · Browser CLJS rollup | 586 | 6,493.9 | 18 | 70.0 / 74.7 | 40.5 / 42.5 | 10.16 / 11.03 | 98.76 / 122.55 | 3,306 | 32.50 | 514.0 | 325.5 | 0 / 0 |
| **D** · PG baseline + local deltas | 195 | 224.0 | 14 | **26.3 / 26.5** | n/a (local) | n/a (local) | n/a (local) | **0** | 10.14 | 545.6 | 334.4 | 0 / 0 |

- Every mode passed `final_totals_match_pg_a: true` at the end of its edit loop.
- **Mode D batch approval (measured):** submitting all **23 staged deltas** (3 warmups + 20 measured) to `POST /api/scenario/approve` with transactional server revalidation took **29.8 ms** client-to-ack (**26.15 ms** server time, **26,764 B** wire payload).
- **Server RSS note:** modes ran sequentially inside one JVM process (`A → B → C → D`), so `server_rss_mb` grew monotonically across phases (`349.6 → 469.8 → 514.0 → 545.6 MB`) due to JVM heap warmup/retention and does **not** isolate per-mode steady-state server memory.

---

## Verification Evidence (Measured)

Raw sanitized test report: [`results/verification.json`](results/verification.json) · Run date: `2026-12-23T11:50:31Z`

| Test Suite | Result | Key Measured Evidence |
|---|---|---|
| Clojure unit tests (`test/rp/core_test.clj`) | **PASS** | 4 tests, 22 assertions, 0 failures (exact FX rounding, Canopy `chart.access/allowed?` reuse, SQL clause injection rejection, oracle rollup) |
| **1. Deterministic edit parity vs independent Python oracle** | **PASS** | **19/19 checks** across Modes `A`, `B`, `C` × 6 users (`director`, `partner`, `payroll`, `recruiter`, `staff`, `planner_df`) + Mode `D` (all 4 op kinds, DB version unchanged) |
| **2. Two-user live collaboration (ElectricSQL)** | **PASS** | Writer `director` (Mode C) → observer `payroll` (Mode B) live propagation in **213 ms** (exact oracle match on both browsers) |
| **3. Live revocation & zero hidden pay wire audit** | **PASS** | `staff` initial load: **0 leaks** across 12 inspected wire responses. `partner`: saw canary salary before revoke (`true`), cleared from store & DOM after revoke (`false`), **0 hidden pay leaks** across 17 post-revocation responses. Stale epoch proxy status: **`409`**. Revoked `employee_comp` status: **`403`**. Client `where`/`table` override attempt: **`403`**. |
| **4. Offline / reconnect & reconciliation** | **PASS** | Disconnected browser stayed at `v1` during 8 concurrent edits; reconnected and converged to `v9` matching Python oracle in **942 ms**. |
| **5. Sandbox scenario server revalidation (Mode D)** | **PASS** | Happy approval: **`200`** (oracle match). Stale `base_version`: **`409 stale_base`**. Budget guardrail breach: **`422 budget_exceeded`**. Revoked mid-draft actor: **`403`**. Baseline stayed at `v2` after all 3 rejections. |

### Real Protocol Bug Caught & Fixed During Testing

During Test 2, ElectricSQL 1.8 delivered `operation: "update"` messages containing **only primary key + changed columns** (partial row deltas), not full rows. Replacing the cached map on `"update"` wiped untouched columns (`unit_id`, `job_track`, `job_level`, `currency`, `quarter`). Changing `"update"` in [`src-cljs/rp/app.cljs`](src-cljs/rp/app.cljs) to `merge` into existing rows fixed all shapes immediately and passed full parity against the Python oracle.

---

## Implementation Complexity (Measured SLOC)

Non-blank, non-comment line counts from the measured run:

| File | SLOC | Role |
|---|---:|---|
| `resources/schema.sql` | 173 | Normalized tables, split comp/roster tables, `planning_buckets`, exact integer `to_usd()`, `planning_facts_v`, `replica identity full` |
| `src/rp/core.clj` | 242 | Exact FX math, deterministic fixture (reusing `chart.fixture`), ABAC SQL builder (reusing `chart.access/allowed?`) |
| `src/rp/db.clj` | 550 | Mode A SQL, Mode B transactional delta projection, edit commit, policy updates, transactional scenario revalidation |
| `src/rp/proxy.clj` | 187 | Authenticated ElectricSQL Shape Proxy, epoch checks, in-flight long-poll cancellation, response-boundary recheck |
| `src/rp/server.clj` | 278 | HTTP server, sessions, SSE policy invalidation, multi-origin loopback proxy listeners, admin endpoints |
| `src-cljs/rp/app.cljs` | 1,140 | Interactive UI + ElectricSQL `ShapeStream` client + rollup engines for A, B, C, D + revocation purge + harness hooks |
| **Total** | **2,570** | Entire self-contained experiment |

**Qualitative complexity by architecture:**
- **A** is simplest to reason about on the backend (no projection table or delta logic), requiring only a version heartbeat and read-only SQL aggregation.
- **B** adds modest, localized SQL complexity (`apply-bucket-delta!` inside the write transaction, same pattern as Canopy's `chart.worker/transactional!`) and avoids worker queues, receipts, and replay pipelines.
- **C** carries the highest operational complexity: 8 concurrent shapes (requiring HTTP/2 in production or multi-origin loopback locally to avoid Chromium's 6-connection HTTP/1.1 cap), full-table initial sync, client-side ABAC defense-in-depth, and partial-update merge semantics.
- **D** layers compact local scenario deltas + transactional server revalidation onto B, keeping both payload and write contention low until approval.

---

## Measured Facts vs Hypotheses

### Measured Facts
1. Synchronous bucket maintenance in Mode B did **not** hurt write latency relative to Mode A (`3.67 ms` vs `4.02 ms` p50 server time) on this single-writer workload.
2. Mode C transferred **6.49 MB** on initial load (8k employees + 2k vacancies + comp shapes) vs **224 KB** for Mode B/D and **15.1 KB** for Mode A.
3. Mode C's `confirm_ms` p50 jumped to **40.5 ms** (vs `5.5 ms` in B) while its `server_ms` p50 was **10.16 ms** (bimodal: ~4.4 ms for `budget_edit`, ~10.2 ms for row+bucket edits). The remaining ~30 ms gap sits on the client side while JS executes during the submit flow.
4. Mode D's local edit `input_to_render_ms` clustered tightly at **25.8–26.5 ms** (p50 **26.3 ms**) despite zero network I/O because the harness awaits two `requestAnimationFrame` callbacks in headless Chromium.

### Hypotheses (Not Tested in This Run)
1. **Incremental Mode C rollup:** Replacing Mode C's full 10,000-row `rollup-normalized` fold and full `innerHTML = ""` re-render with an incremental bucket index and keyed DOM updates would likely reduce Mode C's `input_to_render_ms` and client-side `confirm_ms` stall dramatically. Initial **6.49 MB** payload and raw-table JS heap overhead would remain unless rows were paginated or filtered.
2. **Mode C `server_ms` gap (~10 ms vs ~3.7 ms in B):** Likely caused by ElectricSQL fan-out and WAL/shape processing across 16 concurrent long-poll streams (8 writer + 8 observer) plus larger `replica identity full` updates under host load `~4.0`, rather than SQL execution cost alone. Isolating PG write cost with observer streams paused would test this directly.
3. **Production HTTP/2:** Running behind TLS + HTTP/2 would eliminate the need for multiple loopback proxy origins in Mode C and reduce connection overhead.

---

## Caveats & Disclosed Gaps

1. **Single-machine loopback deployment:** PostgreSQL, ElectricSQL, Clojure server, and Chromium all ran on one host. Real WAN/LAN RTT would amplify Mode A's extra round-trip on edit and Mode C's 6.5 MB initial load penalty, while making Mode D's zero-network local deltas even more advantageous.
2. **ElectricSQL multi-shape ordering:** `model_state`, `planning_headcount`, and `planning_payroll` are separate shapes. In Mode B benchmarks, readiness triggered on `model_state.version >= targetV`; Test 2 explicitly verified exact oracle equality on the observer (`payroll` totals), but brief cross-shape tearing (a few milliseconds between heartbeat and bucket row arrival) is possible in multi-shape ElectricSQL setups unless a single combined shape or version-stamped rows are used.
3. **Mode D local delta metadata:** To avoid downloading 8,000 employee rows in Mode D, local preview deltas for `salary_edit` and `transfer` carry target metadata (`unit_id`, `job_track`, `job_level`, `currency`). The **server approval endpoint strictly ignores client-supplied metadata** and revalidates every delta against authoritative PostgreSQL rows. In a production UI, selecting an employee to edit would fetch that single entity's authorized metadata lazily on demand.
4. **Mode C un-indexed rollup:** As disclosed above, Mode C folds the full normalized store on render rather than maintaining an incremental client-side bucket index. Results measure this straightforward baseline, not the fastest possible ClojureScript engine.
5. **Uncompressed payload bytes:** `encodedDataLength` reflects uncompressed HTTP/1.1 loopback responses (no gzip/brotli). With HTTP compression, Mode C's 6.49 MB JSON snapshot would shrink significantly, though CPU parsing and JS heap memory remain higher than B/D.
6. **Concurrent host load & single trial:** Timed runs executed once per mode (20 edits after 3 warmups) with host `load_1m = 3.51–4.03`. Small differences (e.g., `3.67 ms` vs `4.02 ms`) should not be over-interpreted without repeated trials on an idle machine.
7. **Policy & auth boundaries:** Session tokens are in-memory UUIDs for this synthetic local demo. Revocation checks run against PostgreSQL on every Shape Proxy request and recheck `policy_epoch` before emitting upstream bytes, plus cancel in-flight polls. Production deployments should additionally enforce HTTP/2, persistent session storage, TLS, CSRF protection, and database-level RLS as defense-in-depth.
8. **Scope limits:** Did not test concurrent multi-writer conflicts on the same employee row beyond `stale_base` optimistic concurrency, FX rate edits under live multi-user race conditions (FX edits are implemented in `core.clj`, `db.clj`, `oracle.clj`, and `oracle.py`, not timed in the edit loop), mobile/low-memory browsers, or crash recovery during mid-replication ElectricSQL restarts.
9. **No external CDN / proprietary assets:** All JS/CSS assets are built locally; no proprietary material was referenced.

---

## Conclusions

For collaborative financial planning backed by PostgreSQL and ElectricSQL:

- **Default to B (synchronous transactional projections)** for live shared baseline views. You get sub-40 ms live collaboration, small initial payloads (~224 KB), modest browser memory, exact consistency with zero background worker queues, and clean column/row authorization via an authenticated Shape Proxy.
- **Layer D (local scenario deltas + transactional server revalidation)** on top of B for interactive planning, sandbox edits, and bulk approval workflows. It keeps drafts instantaneous and conflict-safe without exposing raw compensation tables or polluting baseline projections.
- **Use A (on-demand SQL)** when minimizing initial client footprint and server projection code matters more than per-edit latency or incremental wire efficiency.
- **Reserve C (full normalized client-side sync)** for offline-first workflows requiring arbitrary ad-hoc row-level computation over the full authorized dataset—and invest in **incremental client-side indexes, HTTP compression, HTTP/2, and strict row/column proxy authorization** from day one.
