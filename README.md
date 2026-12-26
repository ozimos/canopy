# Canopy · Org Chart Lab

[Open the interactive site](https://ozimos.github.io/canopy/) · [Architecture & Methodology](https://ozimos.github.io/canopy/#method) · [Cluster workflow](https://github.com/ozimos/canopy/actions/workflows/benchmark.yml)

A small Clojure app for investigating one read pattern. A user opens an organization chart to depth two. What is the best way to fetch that slice from a Rama cluster? The app compares a PostgreSQL closure query with two access patterns on the same Rama PState.

## Declarative projection experiment

[Results and reproduction](PROJECTIONS.md) · [Explore the measurements](https://ozimos.github.io/canopy/#projections). Compare handwritten PostgreSQL, generated PostgreSQL and Rama across four projection definitions. Use the **declarative** cluster workflow option.

## Three-way projection experiment

[Recorded results, recovery and fourth-dimension tests](THREE-WAY.md) · [Mixed workloads](https://ozimos.github.io/canopy/#mixed). Choose **three** in the cluster workflow or run `clojure -M:+default:dev -m chart.main bench-three` on a disposable Phase 2 cluster and database.

## Read-after-write experiment

[Compare acknowledgement modes](https://ozimos.github.io/canopy/#mixed). Choose **strict** in the cluster workflow or run `clojure -M:+default:dev -m chart.main bench-strict` with the Phase 2 cluster and database below. The default **all** includes this paired experiment. Use **mixed** for the earlier protocol alone.

The experiment replays each mix and reader twice in one job. Each pair uses identical input events and restores the fixture between modes. The order varies by reader and mix. Each mode measures 1,800 reads and 600 writes across 12 profiles. The writer is sequential and there are four concurrent readers. Compare the two modes of the same reader and mix before comparing engines.

| Mode | PostgreSQL | Rama |
| --- | --- | --- |
| Original | Commit source and outbox, signal worker | Wait for stream processing |
| Strict | Also wait for the worker’s projection transaction to commit | Wait for stream processing |

Both PostgreSQL read paths use the same writer. In strict mode a promise on the FIFO queue links each change to the worker's commit. A failure or 30-second timeout aborts the benchmark. The single writer cannot offer another change until acknowledged. This limits batching. Rama uses the existing `:ack` for both modes, so variation between its runs is a control for measurement noise. Run `clojure -M:+default:dev scripts/test-strict.clj` to check blocking and worker failure propagation.

The freshness threshold is the number of writes acknowledged before a read begins. The returned financial snapshot must match a known event prefix at least that recent. A concurrent in-flight write can be visible early. Strict profiles also require each burst’s first follow-up probe to see the final version, with no retry. The probe is outside acknowledgement latency. The recorded JSON includes per-read versions and probe attempts. The publisher rejects stale strict results.

These checks exercise successful writes and a single local reader application. They do not establish linearizability, durability across crashes, replica behavior or consistency across unrelated chart and financial mutations. Timing includes different underlying work per backend. Use the repeated Rama measurements to judge how much weight to put on small timing differences.

## Phase 3 · Concurrent reads and writes

[Explore mixed workloads](https://ozimos.github.io/canopy/#mixed). With the Phase 2 module running, use `clojure -M:+default:dev -m chart.main bench-mixed` or select **mixed** in the cluster workflow. The default **all** includes prior workloads. Run on a dedicated disposable database and cluster. The CLI restores changes between profiles. The web server does not expose a mutation endpoint.

Each of the four financial readers runs three mixes independently, in fixed order. Each profile starts with five warmups, then ten synchronized bursts. Four reader clients and one sequential writer start together. A burst ends after all readers finish and a separate probe sees the final financial version. Every profile uses 200 measured operations.

| Reads / writes | Reads per burst | Writes per burst |
| --- | ---: | ---: |
| 95 / 5 | 19 | 1 |
| 80 / 20 | 16 | 4 |
| 50 / 50 | 10 | 10 |

The [driver](src/chart/mixed.clj) replays a deterministic sequence of pay raises, employee department transfers, vacancy budget increases and vacancy department changes. Transfers move records into Engineering. These changes occur below the displayed depth and affect subtree summaries. Direct reporting edges stay fixed. Each round toggles a synthetic viewer between Engineering HR and no grants, outside the data operation count. The first round revokes access. A separate deterministic check pauses a response after assembly, revokes access and requires it to be rebuilt before release.

- Both runtime and projected reads run with maintenance enabled. PostgreSQL commits the source update and signed outbox rows together, then signals a single asynchronous worker. Rama sends a replacement financial page and waits for stream acknowledgement. The page update and SQL update have different sizes and completion guarantees.
- Read latency includes chart and group retrieval, policy evaluation and the final policy version check. A stale read has a financial version below the acknowledged watermark captured at read start. It may still have identical visible output. The driver verifies the entire dimension map against a known event prefix and compares the response with that version's authorized chart. Violations fail the run. A stale but internally consistent version counts separately.
- Burst visibility starts at the first write. Catch-up starts at the final acknowledgement. Both stop after a chart and financial probe sees the final version. Probes retry after 2 ms. These are upper bounds including probe time, with ten observations per path. They do not measure per-event lag for intermediate changes.
- Throughput divides 200 by summed burst duration in seconds. It includes probe and verification overhead, excludes warmup and restoration, and does not count probes or policy changes as data operations. The raw trace groups reads by client within each burst.
- Policy changes use a versioned in-process gate. This tests the harness response boundary, not distributed policy propagation. There is no sustained overload, arbitrary reparenting, network partition or authorization service in this experiment. Do not infer a production freshness guarantee from one run.

## Phase 2 · Incremental subtree financials

[Try the chart](https://ozimos.github.io/canopy/#chart). Choose Engineering HR and focus a manager. The summary includes the manager and all descendants regardless of display depth. Each visible card has employee count, authorized vacancies and visible annual cost. Expand the focused summary to see payroll and budgets by track and grade. The Pages simulation uses synthetic dimension groups that anyone can inspect.

On a fresh cluster, redeploy with `bash deploy.sh` and run `clojure -M:+default:dev -m chart.main bench-finance`. Omit `bench-finance` for the local UI. The old module lacks the finance depot. For a policy-only check use `clojure -M:+default:dev scripts/test-rollup.clj`.

| Reader | Financial computation |
| --- | --- |
| pg-live | SQL groups active employments and approved vacancies via the reporting closure |
| pg-view | A PostgreSQL worker drains signed deltas and updates indexed totals atomically |
| rama-live | A query topology folds raw financial pages in the worker |
| rama-view | A stream topology maintains ancestor totals and a query reads the requested range |

All four return the same chart plus summaries. Both databases group by ancestor, department, track and grade. The application applies ABAC before sending any amounts to the browser. Changing personas needs no rebuild. The fixture's breadth-first IDs make each requested depth a contiguous prefix. Rama facts carry the first five ancestors including the owner when visible. PostgreSQL uses the equivalent closure. Both maintain only summary keys for the 341 people selectable at depths 0–4.

The [driver](src/chart/finance.clj) checks all four group maps at five depths and validates a salary increase, a vacancy moving out of Engineering, duplicate Rama page delivery and restoration. The PG worker drains on demand. The Rama finance stream uses replacement pages separate from the chart index. Only below-display facts change in these checks. The driver restores them before timing. No writes race the two reads that assemble each response. This phase does not establish concurrent snapshot consistency, projection freshness or write costs.

The timer includes the bounded chart read, financial query, transport, ABAC and response assembly. Engine order is fixed as above. The benchmark records 50 serial and 40 concurrent reads per path. Compare runtime against projection within each backend first. The organization occupies one Rama partition.

## Phase 1 · Permission-aware charts

[Try the policy editor](https://ozimos.github.io/canopy/#chart). Start with Mira, then change the compensation ceiling from level 5 to 8. The budget on req-00008 becomes visible while the number of openings stays the same. Switch to Ari to remove every opening and pay field while retaining the employee hierarchy.

The fixture has five departments, two job tracks (IC and management), grades 1–8 and annual amounts in USD. Employees and approved headcounts have their own attributes. An opening can belong to a different department from its manager. Reporting depth is independent of grade.

| Synthetic viewer | Openings | Pay |
| --- | --- | --- |
| Ari · Employee | None | None |
| Nia · Recruiter | All IC | None |
| Mira · Engineering HR | Engineering IC | Engineering IC through grade 5 |
| Sam · Payroll | None | All employees |
| Lou · People director | All | All |

Each grant requires a matching action, department, track and inclusive grade ceiling. Multiple grants combine by union. Vacancy budgets require both opening and pay access on the vacancy itself. The server omits unauthorized salary keys and openings. The opening count covers only authorized positions attached to employees in the requested slice. All employees in that slice remain visible.

The loopback server uses synthetic persona selection, without login. Try `/chart/pg/2/partner`, `/chart/bounded/2/partner` or `/chart/broad/2/partner`. Omitting the persona defaults to staff. Unknown persona names are rejected. The static Pages editor is a browser simulation with public synthetic data. Its temporary changes affect only the preview. Never use real personnel data with either demo.

The original CLI commands `bench` and `verify` use the unrestricted fixture. Use `verify-access` to compare the three readers for all five viewers at depths 0–4, or `bench-access` for the timed Engineering HR workload. Run `clojure -M:+default:dev scripts/test-access.clj` for fast policy checks without a cluster. The standalone UI now benchmarks financials for the selected viewer. The optional external SQL adapter supports only the original workload.

## Run locally

Requirements are JDK 25, the Clojure CLI, an empty disposable PostgreSQL database, and a **running, dedicated Rama 1.10.0 cluster**. There is no in-process fallback. Install Rama separately under its own license. For this single-machine experiment we used a separate ZooKeeper 3.9.6 daemon (Rama's dev-zookeeper), conductor, supervisor and one worker. Configure the distribution's rama.yaml for your host. Use an isolated development machine.

1. Start ZooKeeper, the conductor and supervisor with the Rama distribution. Wait for the supervisor to register. Set RAMA_HOME to the distribution directory if different from /opt/rama.
2. From this directory run `bash deploy.sh` once. It packages the topology and launches chart.module/Chart with four tasks, four threads, one worker and replication factor one. Wait for the launch to complete. Use a clean cluster for changed module code.
3. Configure a PostgreSQL login that can create schemas. The default local database is chart_demo. Override the connection and start the app as follows.

```sh
export ORG_PG_URL=jdbc:postgresql://localhost:5432/chart_demo
export ORG_PG_USER=postgres
# Set ORG_PG_PASSWORD in your environment.
export RAMA_HOST=127.0.0.1
clojure -M:+default:dev -m chart.main
```

Open http://127.0.0.1:8088 or set PORT before starting. Choose a backend and depth. Click a person to focus their subtree. Under **Benchmarks**, choose the viewer and depth, run all eight financial phases and download the raw samples as JSON. The latest run stays in memory until shutdown. Ctrl-C closes the client and drops its generated SQL schema. Cluster data persists with a unique key per launch. Retire your dedicated cluster when finished.

For headless checks, append `verify` to the command for a parity check or `bench` for the depth-two benchmark. The last stdout line of a successful benchmark is JSON. See [example.json](example.json) for a measured run.

## Original benchmark methodology

The deterministic fixture has 8,000 employees in a four-way tree plus 2,000 approved openings. Each visible manager includes direct report IDs even across the depth boundary. At depth two the response has 21 employees and 21 openings. At startup we check the counts and compare the full display payload across all readers at depths zero through four. We repeat parity at the chosen depth before timing.

- **PostgreSQL** stores a reporting closure indexed by organization, ancestor and depth. Five queries in one read transaction fetch the visible employees, outgoing edges, jobs, departments and totals.
- **Rama bounded** reads a sorted range of level pages. The seed groups at most 128 managers with their edges and roles per page. The depot partitions by organization. The stream topology writes each page into a subindexed map. The root page carries metadata. No viewer-specific response is cached.
- **Rama broad** reads every page and discards deeper levels in the client. This is a controlled variant of the same layout. It isolates the effect of reducing the returned data.

Both clients assemble the same display structure. Serial runs warm up ten times and measure 50 reads. Four clients warm up twice each, start together and measure ten reads each. Order is SQL, bounded, broad within each phase. Times include client calls, deserialization and assembly, excluding fixture creation, HTTP and rendering. Throughput counts successful reads per wall second. Percentiles use nearest rank, so p99 equals the maximum for these small samples. Report errors separately. Repeat on a quiet machine before drawing conclusions.

The baseline and Phase 1 workloads are read-only and use a single root and organization. In Phase 1 the application applies [one runtime policy](src/chart/access.clj) after each backend returns its data, inside the timer. It tests authorization and response assembly. It does not measure incremental projections, revocation latency or database-side authorization. The baseline runs first and uses a smaller record shape. Compare readers within each workload, since subtracting latencies across workloads cannot isolate policy cost. Both the cluster and database in the example were local.

## Questions for a Rama reviewer

1. Does grouping levels in a subindexed PState under one organization key serialize too much work for concurrent requests?
2. Would a query topology, different page layout or a client-side proxy improve this read while preserving a fresh view? How should we measure the corresponding update cost?
3. How would you separate serialization time from task queue and transport time for the small bounded response?

Start with [module.clj](src/chart/module.clj), [reads.clj](src/chart/reads.clj), [pg.clj](src/chart/pg.clj) and [bench.clj](src/chart/bench.clj).

[MIT license](LICENSE) for this demo. Third-party software retains its own terms.

## GitHub Pages and Actions

Pages serves recorded data. The local server remains the way to switch live backends. Use the run selector to compare local and hosted results, and download the exact samples behind the dashboard. Hardware and load vary across hosted runners.

To refresh the site on a fork, enable Actions and choose GitHub Actions as the Pages source in repository settings. Run **Cluster benchmark** manually on the default branch (`demo`). The workflow needs permission to push new JSON files under `runs/`. Each run starts a fresh PostgreSQL service and a real Rama cluster on an ephemeral Linux VM. The full workflow validates the baseline, ABAC, financial and mixed results before recording them. Each must have zero read errors. **Publish Canopy** rebuilds on successful completion, on pushes to demo and on manual dispatch.

To regenerate the chart after fixture changes, run `clojure -M:+default:dev scripts/export.clj`. Build with `python3 scripts/pages.py` and serve locally with `python3 -m http.server 8080 --bind 127.0.0.1 --directory target/pages`. The static site uses relative paths and only the synthetic display snapshot, run history and viewer assets.
