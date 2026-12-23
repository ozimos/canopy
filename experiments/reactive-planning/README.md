# Canopy · Reactive Financial Planning Lab

Self-contained MIT experiment comparing four architectures for an interactive, multi-currency, permission-aware financial planning model backed by **real PostgreSQL 16**, **real ElectricSQL 1.8.1**, a **Clojure 1.12.6** HTTP server + authenticated Shape Proxy, and a **ClojureScript** browser app tested in headless **Chromium**.

See **[REPORT.md](REPORT.md)** for full benchmark tables, verification evidence, measured-vs-hypothesis breakdown, conclusions, and disclosed gaps.

## Architectures Compared

| Mode | Name | Read / Sync Mechanism | Write / Edit Path |
|---|---|---|---|
| **A** | PostgreSQL on-demand SQL | ElectricSQL `model_state` heartbeat → `GET /api/snapshot/a` (`GROUP BY` over `planning_facts_v`) | Normalized tables only |
| **B** | Synchronous transactional projections | ElectricSQL streams `planning_headcount` (no pay) + ABAC-filtered `planning_payroll` + `dept_budgets` | Atomic source + `planning_buckets` delta in one PG tx |
| **C** | Authorized browser-side ClojureScript compute | ElectricSQL streams authorized normalized tables (`employees`, `employee_comp`, `vacancies`, `vacancy_comp`, `dept_budgets`, `fx_rates`, `org_units`, `model_state`) | Optimistic local apply in CLJS + authoritative PG commit |
| **D** | PostgreSQL baseline + local scenario deltas | Baseline from Mode B via ElectricSQL; sandbox edits staged locally in CLJS | Zero server writes until `POST /api/scenario/approve` transactional revalidation |

## Canopy Reuse

Directly reuses Canopy's existing namespaces from `../../src` via `deps.edn` (no shared files modified):
- `chart.access` (`allowed?`, `users`) — attribute-based grant tuple matching (`action`, `team`, `track`, `maxLevel`)
- `chart.fixture` (`teams`, `eid`, `parent`, `person`) — deterministic org tree and department structure

## Security Model

- Public roster tables (`employees`, `vacancies`) contain **zero salary columns**.
- Sensitive compensation tables (`employee_comp`, `vacancy_comp`, `dept_budgets`) and pay columns of `planning_buckets` are accessible **only** via the authenticated server-side ElectricSQL Shape Proxy (`src/rp/proxy.clj`).
- The proxy ignores client-supplied `table`, `where`, and `columns`, enforces DB-backed `user_profiles.grants_json` and `policy_epoch` on every request, aborts in-flight long-polls on grant change, and rechecks `policy_epoch` before emitting upstream bytes.
- Live revocation pushes a control event over SSE, triggers `409 policy_changed` on stale epochs, wipes browser caches synchronously, and resubscribes strictly under the new epoch.

## Quick Start

Prerequisites: JDK 25, Clojure CLI (`1.12.6+`), PostgreSQL 16 binaries (`/usr/lib/postgresql/16/bin`), Node.js 22+, Python 3. No Docker daemon required.

```sh
cd experiments/reactive-planning

# 1. Install JS dependencies (shadow-cljs, @electric-sql/client, playwright-core)
npm install

# 2. Build the ClojureScript browser app -> public/js/main.js
npx shadow-cljs release app

# 3. Fetch official ElectricSQL 1.8.1 OTP release into /tmp/canopy-rp-electric
bash scripts/setup-electric.sh

# 4. Run fast Clojure unit tests
clojure -M:test -e "(require '[clojure.test :as t] 'rp.core-test) (let [r (t/run-tests 'rp.core-test)] (System/exit (+ (:fail r) (:error r))))"

# 5. Run the interactive app on a disposable PG16 + ElectricSQL + Clojure stack
python3 scripts/stack.py
# Open the printed app_url (e.g. http://127.0.0.1:<port>)
# Press Ctrl-C to stop and remove all temporary databases and directories.
```

> If your Playwright Chromium binary lives in a non-default path, set `CHROME_PATH=/path/to/chrome`. Set `RP_EMP_COUNT` / `RP_VAC_COUNT` to adjust fixture scale (default: `8000` / `2000`).

## Reproduce Verification & Benchmarks

```sh
cd experiments/reactive-planning

# End-to-end verification (oracle parity across A/B/C/D, 2-user ElectricSQL collab,
# live revocation wire audit, reconnect reconciliation, scenario revalidation)
python3 scripts/stack.py exec node scripts/test-suite.mjs

# Reproducible timed benchmark (serialized via flock if other experiments run concurrently)
flock /tmp/canopy-experiment-benchmark.lock python3 scripts/stack.py exec node scripts/run-bench.mjs

# Print Markdown summary table and write results/summary.json
python3 scripts/summarize.py
```

## Directory Layout

- `resources/schema.sql` — normalized schema, exact integer `to_usd()`, projection table `planning_buckets`, publication config
- `src/rp/` — `core.clj`, `oracle.clj`, `db.clj`, `proxy.clj`, `server.clj`
- `src-cljs/rp/app.cljs` — interactive ClojureScript SPA for Modes A, B, C, and D
- `public/` — `index.html`, `style.css` (compiled `public/js/` is gitignored)
- `test/rp/core_test.clj` — fast unit tests
- `scripts/` — `setup-electric.sh`, `stack.py`, `oracle.py` (independent Python oracle with `--series` support), `convergence.mjs` (oracle-verified state + DOM + shape convergence), `test-suite.mjs` (7 tests including delayed-row regression & Mode A skip-projection check), `run-bench.mjs`, `summarize.py`
- `results/` — sanitized `verification.json`, `raw-bench.json`, and `summary.json`
- `REPORT.md` — full findings, tables, caveats, and conclusions
