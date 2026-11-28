# SQL query operator measurements

On Linux x86_64 the MMDB measurements improved across four targeted query shapes. Filtering on the index reduced 256 base-row lookups to eight.

The baseline is `de53441b7498b640ffe44d50de931465446a927f`. The candidate changed the shared SQL planner, executor and projection decoder, and those changes are in the current sources. Both builds used the same native storage versions, row format and commit policy. The survey that proposed the changes is historical. [Design survey](go-sql-engines.md) · [Current query engine](../reference/query-engine.md) · [Diagnostic source](../../benchmarks/examples/query_operators.rs)

## Paired operator timings

One process runs a single connection on CPU 16 of an AMD EPYC 9474F. Both binaries were built in Cargo release mode with rustc 1.100.0, the benchmark package lockfile and the published MMDB crate. Each invocation creates deterministic data on local Btrfs, checkpoints, closes and reopens it. There are 2,048 rows with 1,024-byte notes, eight buckets and a secondary index on bucket. A second 64-column integer table exercises wide projections. The two builds use the same SQL, parameters and expected outputs. Each timed operation includes the prepared query call, iteration, verification of every returned field and cursor close.

The archived MMDB rows cover eight before/after rounds with alternating binary order. Point queries warm up with two full key sweeps, then measure 10,000 calls per case. Other cases discard 32 warmup calls and measure 120–2,000 calls per case. Times are single-client service times. The table shows medians of round medians in microseconds. Relative changes are medians of the eight **paired** candidate/baseline ratios minus one, so they may differ from the ratio of the displayed absolute medians. Negative changes mean lower latency. Short-run tail estimates are descriptive. [All round percentiles and work counters](results/query-operators/paired.csv)

| Backend | Query | Before p50 (µs) | After p50 (µs) | Paired p50 change | Paired p99 change |
|---|---|---:|---:|---:|---:|
| mmdb | Narrow primary-key point | 0.530 | 0.520 | -1.9% | -4.2% |
| mmdb | Wide primary-key projection | 1.490 | 0.700 | -52.9% | -19.0% |
| mmdb | Already-covered range | 1.075 | 1.080 | +0.5% | +0.0% |
| mmdb | Selective index residual | 244.640 | 71.435 | -70.8% | -71.1% |
| mmdb | All candidates qualify | 9.660 | 9.690 | +0.1% | -0.3% |
| mmdb | Eight groups with COUNT | 602.890 | 404.400 | -32.7% | -33.7% |
| mmdb | Unordered top eight, offset four | 858.380 | 705.065 | -18.1% | -19.5% |

An earlier [pilot](results/query-operators/pilot.csv) used 32 warmup calls on a newly seeded database. Its narrow-point p99 regressed by 37.1%. The final study measures a different cache regime.

## What changed

- **Secondary-index filtering.** The planner recognizes when the entire residual reads index columns or the primary-key suffix. A single-table read-only scan checks it before fetching unindexed output columns. The selective case went from 256 to eight row lookups, the unselective case stayed at eight, and the covered control stayed at zero. The regression exercises typed and streaming results, reverse order, OFFSET, NULL bounds, expression errors and an old snapshot. Read-write transactions keep their original dependency tracking.
- **Grouping.** Final projections, HAVING and sort expressions read the group key and aggregate totals. The hash table no longer copies the first entire source row into every group. The planner checks the grouping expressions, aggregate arguments and predicate for index coverage. The measured group query changed from 2,048 base-row visits to 2,048 index visits and zero base-row lookups. With a 16 KiB logical statement budget, 64 rows with unused 4 KiB notes now produce eight groups with or without an index. The earlier indexed probe returned a resource error on MMDB.
- **Bounded sorting.** An ungrouped unordered finite LIMIT can retain the best OFFSET + LIMIT candidates in a max-heap. The measured query examines all 2,048 rows and retains up to 12 between iterations. Both output and sort expressions are evaluated even on discarded candidates. The 64-row LIMIT 3 regression now completes under a 1 KiB budget, while a larger sort still raises the resource error. These are statement-budget results, distinct from process RSS.
- **Point projection.** A prepared exact primary-key plan stores the output positions for each projected column in source-column order. The decoder makes one pass and still validates all fields. The wide case requests 33 positions out of 64 columns in reverse order with a duplicate. Both versions perform exactly one logical row lookup.

[Query regressions](../../tests/queries.rs) · [Statement-budget regressions](../../tests/resource_limits.rs) · [Execution guide](../reference/query-engine.md)

## Same-host SQLite and Turso controls

The existing three-engine runner exercised one resident connection, 10,000 rows, 4,096 hot keys and a 16 MiB cache setting. MMDB was compared against bundled SQLite 3.54.1 and local Turso 0.8.4. Two rounds used independent closed-loop throughput and open-loop latency trials, 0.4 s warmup and 1.2 s measurement, pinned to CPUs 16–19. The chosen open-loop rates were 3,000 requests/s for reads and 400 for individual durable writes. Each engine executed and reconciled the same logical work within each paired trial.

Each cell gives median throughput in requests/s and the range of round p99s in µs. These are historical observations from the MMDB run. [Manifest, environment and samples](results/query-operators/mmdb/)

| mqlite backend | Workload | mqlite | SQLite | Turso |
|---|---|---:|---:|---:|
| mmdb | point | 1,392,231 / 13.6–13.7 | 400,217 / 9.1–9.3 | 748,071 / 4.2–5.8 |
| mmdb | range | 458,229 / 7.7–7.7 | 301,735 / 25.7–28.6 | 266,863 / 12.6–12.7 |
| mmdb | single write | 499 / 3,035.7–75,589.1 | 498 / 3,472.2–5,034.1 | 497 / 3,415.1–3,975.7 |

All 36 MMDB/SQLite/Turso observations passed verification. MMDB's write p99 varied from 3.04 to 75.59 ms across the two rounds. At 200 scheduled writes/s, MMDB p99 was 3.09–3.15 ms in a separate 12-observation comparison. Request schedules differed between the two load levels. [Lower-load results](results/query-operators/mmdb-200/)

These short comparisons cover one machine, a warm resident subset and two diagnostic rounds. A valid independent calibration, large working sets, higher concurrency and the complete registered matrix are required for the [release decision](../reference/performance-acceptance.md).

## Reproduce

Run `cargo run --locked --release --manifest-path benchmarks/Cargo.toml --example query_operators` for current MMDB operator timings. The paired CSVs above contain only MMDB observations. The JSONL, input manifests and environment records in the MMDB run directories retain their historical identities.

To repeat an archived diagnostic with the current runner, copy its manifest to scratch, remove the historical `mmdb_candidate` field and set `"storage_engine": "mmdb"`. Use a fresh results directory. See the [benchmark commands](../../benchmarks/README.md). Historical results describe the recorded binaries and offer rates.
