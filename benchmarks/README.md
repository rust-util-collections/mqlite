# Local SQL benchmark package

The standalone benchmark crate exercises the public mqldb Rust API, upstream SQLite from rusqlite's bundled amalgamation, and the official local Turso Rust SDK. It is separate from the library's dependency graph. The current baseline locks rusqlite 0.43.0 and Turso 0.8.4. Turso's FTS feature is disabled because these workloads do not require FTS and its default FTS build has a type error on the current stable compiler. Its mimalloc feature remains enabled. SQLite and Turso use WAL, FULL synchronous mode with readback checks, and BEGIN IMMEDIATE for explicit writers. mqldb uses native Immediate commits. Record the actual linked SQLite version from each run.

## Diagnostic run

```sh
cargo build --release --locked --manifest-path benchmarks/Cargo.toml
benchmarks/target/release/mqldb-benchmarks smoke-manifest smoke.json
benchmarks/target/release/mqldb-benchmarks run smoke.json diagnostic-results
```

Use a fresh output directory on the target local filesystem. Trial databases are temporary and each starts with freshly initialized data. The output keeps the original manifest, environment and all per-trial records, including errors. This deliberately short smoke workload diagnoses API and performance problems. It cannot establish the release gate.

## Formal release trial

```sh
benchmarks/target/release/mqldb-benchmarks manifest template.json
benchmarks/target/release/mqldb-benchmarks calibrate template.json calibration-results release-manifest.json
# Review and freeze the calibrated manifest before the formal trial.
benchmarks/target/release/mqldb-benchmarks run release-manifest.json release-results
python3 benchmarks/score.py release-results > release-score.json
```

Calibration uses independent data and sets each open-loop rate below the slowest observed sustained throughput. The formal manifest defines all 60 scenarios, 12 paired rounds, durability, timeouts, warmup, clock intervals and sample counts. A formal run takes substantial time. Run one engine at a time on an otherwise idle host. The command refuses existing output directories.

Each business operation checks returned values or mutation counts. Actual row counts, sum of balances, and ledger entry count must match acknowledged operations after warmup and measurement. Confirmed writes and retries are accounted for separately. A terminal failure, omitted request, late completion or unknown commit invalidates the trial. Read and write workloads use the same generated schema and values. Resident and large profiles vary the active key set; both start from the same initial database. The manifest records cache configuration and the output records checkpoint drain cost separately.

The scorer requires a release manifest, complete and unique paired cells, matching hashes and seeds, successful checks, and sufficient samples. It reconstructs p99 from every measured open-loop request, compares throughput and reciprocal p99 against each baseline, resamples entire rounds, and applies the aggregate and individual-regression rules in [the performance contract](../docs/reference/performance-acceptance.md). Correctness, physical fault testing, actual process RSS and application-specific resource budgets remain separate release checks.
