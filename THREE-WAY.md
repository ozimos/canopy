# When should a financial projection be acknowledged?

On this workload a single PostgreSQL transaction had the lowest median write latency among the three paths requiring fresh data in every mix. At 20% writes it took 8.98 ms, compared with 11.43 ms for the worker and 83.28 ms for Rama. The early control returned in 2.97 ms but 462 of its 640 reads missed an acknowledged edit.

## Local cluster recording

[Raw samples and version traces](runs/local-three.json) · 22 December 2026 UTC. One Linux host with 12 logical processors, JDK 25, PostgreSQL 16.15 and Rama 1.10.0. Separate ZooKeeper, conductor, supervisor and worker processes. Four tasks, four threads, one worker, replication factor one. One synthetic organization maps to one Rama partition.

| Writes | Path | Read p50 / p95 ms | Ack p50 / p95 ms | Ops/s | Stale / reads |
|---:|---|---:|---:|---:|---:|
| 5% | pg-tx | 3.84 / 6.12 | 7.91 / 14.97 | 830.3 | 0 / 760 |
| 5% | pg-worker | 3.83 / 5.86 | 12.92 / 17.79 | 862.3 | 0 / 760 |
| 5% | rama-view | 68.73 / 101.48 | 87.89 / 99.74 | 54.2 | 0 / 760 |
| 5% | pg-early | 3.88 / 5.55 | 3.14 / 4.57 | 853.6 | 328 / 760 |
| 20% | pg-tx | 4.04 / 5.70 | 8.98 / 12.58 | 515.0 | 0 / 640 |
| 20% | pg-worker | 3.98 / 5.68 | 11.43 / 14.44 | 406.0 | 0 / 640 |
| 20% | rama-view | 86.63 / 102.34 | 83.28 / 90.99 | 55.7 | 0 / 640 |
| 20% | pg-early | 3.94 / 5.59 | 2.97 / 4.04 | 677.6 | 462 / 640 |
| 50% | pg-tx | 4.27 / 6.01 | 8.97 / 10.88 | 229.3 | 0 / 400 |
| 50% | pg-worker | 4.10 / 5.89 | 11.73 / 13.21 | 177.4 | 0 / 400 |
| 50% | rama-view | 85.16 / 94.38 | 24.89 / 85.98 | 49.0 | 0 / 400 |
| 50% | pg-early | 4.06 / 5.71 | 2.97 / 4.03 | 405.3 | 235 / 400 |

The table pools raw observations across four rotations. Ops/s divides all 800 data operations per cell by summed burst time, including verification and probes. The viewer shows individual trials. At 5% writes there are only 40 pooled write observations. Small differences, including the worker throughput lead at 5%, need independent repetitions.

## Protocol

The fixture contains 8,000 employees and 2,000 openings. Each path reads the depth-two chart and precomputed totals for 21 managers. Four readers share 19, 16 or 10 requests per burst. One sequential writer applies 1, 4 or 10 changes. All paths replay the same salary, department, vacancy budget and vacancy transfer sequence below the visible boundary. Each trial rotates the path order. Each profile checks a forced permission revocation, warms five reads, runs ten bursts alternating grants, then restores and checks the original state across all financial readers.

- **pg-tx** stages the old and new contributions, applies them and commits once. The staging rows stay inside the transaction. Both PostgreSQL variants use identical delta SQL to isolate the extra commit and coordination. A specialized trigger could perform differently.
- **pg-worker** commits source and pending rows, signals a FIFO consumer and waits for the projection transaction to commit.
- **rama-view** replaces a page of up to 128 facts and waits for the stream acknowledgement. The stream adjusts grouped PStates. It sends more than one changed row and operates on previously built pages.
- **pg-early** signals the same worker and returns without waiting. It permits stale reads and retries its final probe. It is a control only.

The oracle enumerates every valid event prefix. An authoritative read must include every edit acknowledged before it started. All three strict paths passed 5,400 reads and 360 first probes in total. The control missed 1,025 of 1,800 reads. No response mismatched the authorized result for its returned version. Policy enforcement is in-process. These are application calls without HTTP or rendering. The run cannot establish distributed scalability, multi-writer safety or intrinsic database speed.

## Recovery and implementation effort

In a separate run we terminated the PostgreSQL session after applying the delta but before commit. The single transaction rolled back both changes and accepted a retry. Interrupting the worker transaction preserved the committed source and two pending rows. An explicit drain recovered the result and another drain had no effect. Production restart logic would have to schedule that drain and reconcile lost in-memory receipts.

After a confirmed write we forcibly stopped the dedicated Rama worker. The supervisor restarted it. Both queries returned the acknowledged state, duplicate page delivery left it unchanged and a subsequent edit succeeded. These are different fault boundaries. We did not test losing the host, an ambiguous acknowledgement or replica failover.

The [fourth-dimension patch](scripts/pay-band.patch) adds a 10,000-unit pay band to internal grouping. A synthetic salary crossing and reversal passed across both PostgreSQL paths and Rama. This took one changed fact-construction line for Rama, with its generic tuple fold and PState schema unchanged, and ten changed lines shared by both PostgreSQL paths across SQL, keys and decoding. The worker also has a queue, receipt and consumer lifecycle to maintain. Line counts measure this small edit only. The test starts with empty state and keeps display and permission rules unchanged. Existing data would need backfill or replay. No migration or engineering time was measured.

## Reproduce

Use the [cluster setup](README.md) with the Phase 2 module and an isolated disposable database. Choose **three** in Actions or run locally.

```sh
set -o pipefail
clojure -J-Xmx3g -M:+default:dev -m chart.main bench-three | tail -1 > runs/my-three.json
python3 scripts/pages.py
python3 scripts/summarize-three.py runs/my-three.json
clojure -M:+default:dev scripts/test-recovery.clj
```

For the optional Rama check add `--restart` to the recovery command. Only on a dedicated disposable cluster, wait for the ACK prompt, stop the benchmark worker process, verify the supervisor has launched a new worker and press Enter. The script never signals a cluster process itself.

Run the dimension experiment using a separate classpath overlay from the repository root. The deployed generic fold is unchanged.

```sh
mkdir -p target/band/src/chart
cp src/chart/finance.clj src/chart/worker.clj target/band/src/chart/
patch -p1 -d target/band < scripts/pay-band.patch
clojure -Sdeps '{:aliases {:band {:extra-paths ["target/band/src"]}}}' -M:+default:dev:band scripts/test-dimension.clj
```
