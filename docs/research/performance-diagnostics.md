# Implementation performance diagnostics

These are short calibration and bottleneck investigations, not M3 release results.

## Local SQL diagnosis

The harness executed all six families at one and four connections with a 4,096-row database, resident 1,024-row active set, about 256 bytes of payload, 16 MiB cache budget and short measurement intervals. All 72 initial trials reconciled their business state. The linked SQLite was 3.54.1 and the local Turso SDK was 0.8.4 with WAL and FULL synchronization readbacks. The filesystem was local btrfs with Zstandard compression. The host was an AMD EPYC 9474F (Linux x86_64).

The subsequent point/range/single-write diagnostic used the same workload and a 0.6 s measurement interval. Each optimization run completed 36 reconciled trials.

| Workload | mqldb before optimization (requests/s) | mqldb after prepared-plan, row-buffer and cached-root work | SQLite in the latter run | Turso in the latter run |
|---|---:|---:|---:|---:|
| Point, 1 connection | 465,035 (small initial point run) | 1,392,563 | 411,949 | 882,978 |
| Point, 4 connections | 532,525 (prior row-buffer run) | 1,732,776 | 689,345 | 1,296,540 |
| Range, 1 connection | 115,283 | 262,387 | 277,617 | 260,362 |
| Single write, 1 connection | 1,402 (prior row-buffer run) | 1,385 | 2,321 | 2,422 |
| Single write, 4 connections | 887 (prior row-buffer run) | 873 | 1,727 | 1,672 |

The figures are illustrative, from individual short runs. They do not establish confidence bounds or the individual-regression cap. The durable single-row write remains a material shortfall.

## Native storage investigation

Run the storage-only diagnostic on the same filesystem:

```sh
cargo run --release --locked --manifest-path benchmarks/Cargo.toml --features storage-study --bin storage-study -- /path/to/local/scratch 1.5
```

Each writer performs independent blind updates on its own key with 256-byte values. Native redb uses Immediate and MMDB 6.0.5 uses one atomic WalSync batch per logical request. Each engine is checked for the last confirmed value of every key. Three short rounds were alternated per connection count. Medians on the host above were:

| Concurrent writers | redb commits/s | MMDB commits/s | redb p99 (us) | MMDB p99 (us) |
|---:|---:|---:|---:|---:|
| 1 | 1,753 | 2,642 | 1,265 | 830 |
| 4 | 1,495 | 5,925 | 1,156 | 1,515 |
| 16 | 1,492 | 15,187 | 1,320 | 1,958 |

MMDB's concurrent raw batches share synchronization work, and redb's native writer serializes entire transactions. MMDB's raw results cannot substitute for SQL isolation or tail latency under an equal offered load. They justify the storage decision's next prototype stage: exercise a snapshot plus serializable validation and durable grouped commits through the same SQL workloads, while retaining the verified redb implementation. Neither backend is declared a release winner here.
