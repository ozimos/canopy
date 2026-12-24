# Can a Clojure specification replace hand-maintained projection SQL?

This experiment isolates financial groups. It uses Canopy's synthetic 8,000 employees and 2,000 openings. The [earlier comparison](THREE-WAY.md) measured chart reads, policy checks and concurrent bursts. Here we time one edit and the subsequent projection read in isolation.

## What changes?

```clojure
{:dimensions [:team :track :grade :band]
 :measures [:n :vacancies :payroll :budget [:benefits 15]]}
```

Start with team, track and grade, employee and vacancy counts, payroll and vacancy budget. Add a band for each 10,000 units of salary or opening budget. Add benefits of 10% of employee payroll, then revise the rate to 15%. Truncate to integer units per employee before summing. The pay band is an internal key. This harness has no external authorization surface.

| Change | Handwritten PostgreSQL | Generated PostgreSQL | Rama |
|---|---|---|---|
| Initial implementation | Explicit SQL strings and row decoder | Compile a closed vocabulary into a SQL plan and a pure reference evaluator | Existing topology and tuple fold, plus fact construction |
| Pay band | View, table, grouping and conflict keys, subtraction, decoding | Register a type, SQL expression and Clojure calculation, then append the key | Extend the dimension tuple |
| Benefits | Extend input, aggregate, storage, subtract, merge and decoder | Register a parameterized additive measure and include it in the spec | Extend fact values and generalize the original fixed-width accumulator |
| Rate change | Change a parameter in the hand-built plan | Change one integer in the spec | Change a fact expression |
| Historical values | Rebuild from retained source rows | Same rebuild from a generated query | Populate a new organization from source facts |

The PostgreSQL adapters share a normalized facts view, transaction driver, hierarchy closure, staging protocol and query transport. Only the plan and decoder differ. Each transaction stages the old negative and new positive contributions, groups by visible ancestors, upserts totals and removes empty groups. Inserting or deleting an opening contributes on one side only. All source changes **must** use the driver. There is no database trigger protecting direct writes here.

The compiler supports only the named, non-null dimensions and additive integer measures. Both population counts are required for empty-group detection. There is no arbitrary SQL input. A new concept still requires defining semantics in SQL and Clojure. Currency conversion, non-additive aggregates, policy-aware release, online migrations, concurrent updates to one source row, and changes to reporting edges are outside this experiment.

## Results

[Raw run](runs/local-declarative.json) · 23 December 2026 UTC · One Linux host, 12 logical processors, JDK 25, PostgreSQL 16.15, Rama 1.10.0 with separate ZooKeeper, conductor, supervisor and one worker. Four tasks, four threads, replication factor one. Synthetic, single-tenant trials.

| Definition | Engine | Write p50 / p95 ms | Read p50 / p95 ms | Build median ms | SQL rows/edit |
|---|---|---:|---:|---:|---:|
| base | manual | 8.70 / 9.69 | 1.98 / 2.70 | 79 | 10.375 |
| base | generated | 8.74 / 9.52 | 2.25 / 8.62 | 81 | 10.375 |
| base | rama | 20.01 / 23.62 | 3.57 / 5.65 | 2502 | — |
| band | manual | 10.72 / 11.48 | 26.54 / 31.01 | 158 | 13.225 |
| band | generated | 10.54 / 11.23 | 28.08 / 33.33 | 152 | 13.225 |
| band | rama | 28.29 / 33.50 | 25.64 / 31.83 | 2731 | — |
| benefits | manual | 10.62 / 11.50 | 27.93 / 32.86 | 136 | 13.225 |
| benefits | generated | 10.57 / 11.57 | 30.21 / 35.14 | 151 | 13.225 |
| benefits | rama | 28.67 / 32.29 | 28.63 / 32.95 | 2779 | — |
| revised | manual | 10.62 / 11.28 | 27.71 / 32.82 | 160 | 13.225 |
| revised | generated | 10.56 / 11.30 | 29.98 / 34.85 | 154 | 13.225 |
| revised | rama | 27.89 / 33.36 | 28.17 / 31.72 | 2743 | — |

### Interpretation

- **Writes.** Median differences between the SQL variants stayed below 0.2 ms. Both applied identical SQL row counts on each measured edit. This is consistent with generating the plan once outside the timed loop. It does not establish statistical equivalence.
- **Reads.** Adding bands increased initial group count across the first 21 managers from 1,261 to 16,643. A generated read went from 2.25 to 28.08 ms at the median. In the revised scenario the generated decoder path took 29.98 ms versus 27.71 ms for handwritten SQL and 28.17 ms for Rama. The generic decoder allocates vectors per row. Profile it before attributing the gap to a particular cause. The baseline generated p95 of 8.62 ms includes one rotation with a 10.09 ms p95.
- **Maintenance.** The [specs, compiler and reference evaluator](src/chart/projection.clj) occupy 68 physical lines including comments and blanks. The [handwritten plan and Rama adapter](src/chart/manual.clj) together occupy 39, reusing an existing topology. The compiler centralizes column order, keys and measure updates, but the up-front code here is larger. These counts exclude shared plumbing, testing and the existing runtimes. No developer hours were measured.
- **Decision.** Try the compiler on another independent additive projection before treating it as a reusable library. Measure how many changes can reuse the vocabulary without editing the compiler. First test whether a new dimension is needed in every read. A finer grain can dominate the cost of the abstraction.

### What was measured

Three trials rotate engine order within each definition. Seed 8217 drives the same 48 edits per profile, with eight warmups and 40 measured edits. Each cycle revises employee pay, moves or reprices an opening, inserts an opening and deletes it. IDs, amounts and units are seeded. The operation order stays fixed. One writer waits for SQL commit or Rama stream ACK. Each writable Rama fact has its own key. Unchanged facts are seeded in pages of up to 128. A read immediately retrieves all groups for the first 21 managers. No chart, browser or permission filtering is timed.

The [driver](src/chart/experiment.clj) checks all 1,728 post-edit reads, including warmups, against full Clojure recomputation. It also compares all 341 supported managers at the start and end of every profile. The reference shares the specification vocabulary and fixture normalization. The manual SQL and Rama adapters express the rules separately. The [tests](scripts/test-projection.clj) include explicit rounding and band-boundary examples, invalid definitions, transaction rollback, rebuilding on existing source facts, reordering columns and restoring the baseline.

Per cell the table pools 120 samples using nearest rank. Build times are medians of three fresh builds. PostgreSQL starts from existing indexed source tables and creates its views, tables and backfill. Rama receives normalized facts under a fresh organization, including transport and stream ACKs. These costs do not measure an online schema migration. SQL row counts include one source change, staging inserts and deletes, bucket upserts and cleanup. They do not measure WAL or physical disk writes. Rama storage amplification was not instrumented. The dash means unavailable.

### Reproduce

Use the **declarative** option in the cluster workflow, or follow the [cluster setup](README.md) on a disposable database and fresh cluster. Deploy the updated module with `bash deploy.sh` since the accumulator now supports variable measure widths. Never mix widths in an existing organization. The separate rebuild test replaces derived tables in an isolated fixture.

```bash
set -eo pipefail
clojure -M:+default:dev scripts/test-projection.clj
clojure -J-Xmx3g -M:+default:dev -m chart.experiment | tail -1 > runs/my-declarative.json
python3 scripts/declarative.py runs/my-declarative.json
python3 scripts/pages.py
```
