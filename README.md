# Canopy · Org Chart Lab

A small Clojure app for investigating one read pattern. A user opens an organization chart to depth two. What is the best way to fetch that slice from a Rama cluster? The app compares a PostgreSQL closure query with two access patterns on the same Rama PState.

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

Open http://127.0.0.1:8088 or set PORT before starting. Choose a backend and depth. Click a person to focus their subtree. Under **Benchmarks**, choose the depth, run all six phases and download the raw samples as JSON. The latest run stays in memory until shutdown. Ctrl-C closes the client and drops its generated SQL schema. Cluster data persists with a unique key per launch. Retire your dedicated cluster when finished.

For headless checks, append `verify` to the command for a parity check or `bench` for the depth-two benchmark. The last stdout line of a successful benchmark is JSON. See [example.json](example.json) for a measured run.

## What is being timed?

The deterministic fixture has 8,000 employees in a four-way tree plus 2,000 approved openings. Each visible manager includes direct report IDs even across the depth boundary. At depth two the response has 21 employees and 21 openings. At startup we check the counts and compare the full display payload across all readers at depths zero through four. We repeat parity at the chosen depth before timing.

- **PostgreSQL** stores a reporting closure indexed by organization, ancestor and depth. Five queries in one read transaction fetch the visible employees, outgoing edges, jobs, departments and totals.
- **Rama bounded** reads a sorted range of level pages. The seed groups at most 128 managers with their edges and roles per page. The depot partitions by organization. The stream topology writes each page into a subindexed map. The root page carries metadata. No viewer-specific response is cached.
- **Rama broad** reads every page and discards deeper levels in the client. This is a controlled variant of the same layout. It isolates the effect of reducing the returned data.

Both clients assemble the same display structure. Serial runs warm up ten times and measure 50 reads. Four clients warm up twice each, start together and measure ten reads each. Order is SQL, bounded, broad within each phase. Times include client calls, deserialization and assembly, excluding fixture creation, HTTP and rendering. Throughput counts successful reads per wall second. Percentiles use nearest rank, so p99 equals the maximum for these small samples. Report errors separately. Repeat on a quiet machine before drawing conclusions.

The workload is read-only and intentionally uses a single organization, a single root and an unrestricted viewer. It does not measure updates, reparenting cost, authorization, durability under failure or horizontal scaling. Both the cluster and database in the example were local.

## Questions for a Rama reviewer

1. Does grouping levels in a subindexed PState under one organization key serialize too much work for concurrent requests?
2. Would a query topology, different page layout or a client-side proxy improve this read while preserving a fresh view? How should we measure the corresponding update cost?
3. How would you separate serialization time from task queue and transport time for the small bounded response?

Start with [module.clj](src/chart/module.clj), [reads.clj](src/chart/reads.clj), [pg.clj](src/chart/pg.clj) and [bench.clj](src/chart/bench.clj).

[MIT license](LICENSE) for this demo. Third-party software retains its own terms.
