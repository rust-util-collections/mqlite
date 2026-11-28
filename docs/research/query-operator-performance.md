# SQL query operator measurements

On Linux x86_64, the candidate reduced median latency in the four targeted prepared-query shapes on both redb and MMDB. The largest reduction was a selective secondary-index scan on MMDB. It read the same 256 index entries and returned the same eight rows with eight base-row lookups instead of 256. The small controls had mixed, generally much smaller changes.

The baseline is `de53441b7498b640ffe44d50de931465446a927f`. The candidate changes the shared SQL planner, executor and projection decoder. Both use the same native storage versions, row format and commit policy. [Design survey](go-sql-engines.md) · [Diagnostic source](../../benchmarks/examples/query_operators.rs)

## Paired operator timings

One process runs a single connection on CPU 16 of an AMD EPYC 9474F. Both binaries were built in Cargo release mode with rustc 1.100.0, the benchmark package lockfile and `mmdb-candidate`. Each invocation creates deterministic data on local Btrfs, checkpoints, closes and reopens it. There are 2,048 rows with 1,024-byte notes, eight buckets and a secondary index on bucket. A second 64-column integer table exercises wide projections. Both builds use the same SQL, parameters and expected outputs. Each timed operation includes the prepared query call, iteration, verification of every returned field and cursor close.

Each backend/build pair ran eight rounds. The binary and backend order alternated between rounds. Point queries warm up with two full key sweeps, then measure 10,000 calls per case. Other cases discard 32 warmup calls and measure 120–2,000 calls per case. Times are single-client service times. The table shows medians of round medians in microseconds. Relative changes are medians of the eight **paired** candidate/baseline ratios minus one, so they may differ from the ratio of the displayed absolute medians. Negative changes mean lower latency. Short-run tail estimates are descriptive. [All round percentiles and work counters](results/query-operators/paired.csv)

| Backend | Query | Before p50 (µs) | After p50 (µs) | Paired p50 change | Paired p99 change |
|---|---|---:|---:|---:|---:|
| redb | Narrow primary-key point | 0.700 | 0.695 | -1.4% | +0.0% |
| redb | Wide primary-key projection | 1.605 | 0.805 | -49.7% | -46.3% |
| redb | Already-covered range | 1.770 | 1.740 | -2.3% | -3.4% |
| redb | Selective index residual | 138.980 | 65.905 | -53.1% | -54.2% |
| redb | All candidates qualify | 5.810 | 5.615 | -3.4% | -0.8% |
| redb | Eight groups with COUNT | 496.835 | 382.485 | -23.1% | -26.4% |
| redb | Unordered top eight, offset four | 797.835 | 637.410 | -19.8% | -20.2% |
| mmdb | Narrow primary-key point | 0.530 | 0.520 | -1.9% | -4.2% |
| mmdb | Wide primary-key projection | 1.490 | 0.700 | -52.9% | -19.0% |
| mmdb | Already-covered range | 1.075 | 1.080 | +0.5% | +0.0% |
| mmdb | Selective index residual | 244.640 | 71.435 | -70.8% | -71.1% |
| mmdb | All candidates qualify | 9.660 | 9.690 | +0.1% | -0.3% |
| mmdb | Eight groups with COUNT | 602.890 | 404.400 | -32.7% | -33.7% |
| mmdb | Unordered top eight, offset four | 858.380 | 705.065 | -18.1% | -19.5% |

An earlier [pilot](results/query-operators/pilot.csv) queried the newly seeded open handle with only 32 warmup calls for each point case. On MMDB the narrow point p99 regressed by 37.1% in that setup. The pilot mixes initial admission and post-seeding activity into the timed window. The final candidate also has additional budget checks on the index-filter and Top-N paths. The pilot remains evidence of variability in that regime. Neither experiment establishes a cold-start or a large-working-set improvement.

## What changed

- **Secondary-index filtering.** The planner recognizes when the entire residual reads index columns or the primary-key suffix. A single-table read-only scan checks it before fetching unindexed output columns. The selective case went from 256 to eight row lookups, the unselective case stayed at eight, and the covered control stayed at zero. The regression exercises typed and streaming results, reverse order, OFFSET, NULL bounds, expression errors and an old snapshot. Read-write transactions keep their original dependency tracking.
- **Grouping.** Final projections, HAVING and sort expressions read the group key and aggregate totals. The hash table no longer copies the first entire source row into every group. The planner checks the grouping expressions, aggregate arguments and predicate for index coverage. The measured group query changed from 2,048 base-row visits to 2,048 index visits and zero base-row lookups. With a 16 KiB logical statement budget, 64 rows with unused 4 KiB notes now produce eight groups with or without an index. The earlier indexed probe returned a resource error on both backends.
- **Bounded sorting.** An ungrouped unordered finite LIMIT can retain the best OFFSET + LIMIT candidates in a max-heap. The measured query examines all 2,048 rows and retains up to 12 between iterations. Both output and sort expressions are evaluated even on discarded candidates. The 64-row LIMIT 3 regression now completes under a 1 KiB budget, while a larger sort still raises the resource error. These are statement-budget results, distinct from process RSS.
- **Point projection.** A prepared exact primary-key plan stores the output positions for each projected column in source-column order. The decoder makes one pass and still validates all fields. The wide case requests 33 positions out of 64 columns in reverse order with a duplicate. Both versions perform exactly one logical row lookup.

[Query regressions](../../tests/queries.rs) · [Statement-budget regressions](../../tests/resource_limits.rs) · [Execution guide](../reference/query-engine.md)

## Same-host SQLite and Turso controls

The existing three-engine runner exercised one resident connection, 10,000 rows, 4,096 hot keys and a 16 MiB cache setting. Each backend was run separately against bundled SQLite 3.54.1 and local Turso 0.8.4. Two rounds used independent closed-loop throughput and open-loop latency trials, 0.4 s warmup and 1.2 s measurement, pinned to CPUs 16–19. The chosen open-loop rates were 3,000 requests/s for reads and 400 for individual durable writes. Each engine executed and reconciled the same logical work within each paired trial.

Each cell gives **median throughput in requests/s** followed by the **range of the two round p99 values in µs**, measured from scheduled arrival through acknowledgment. SQLite and Turso values belong to the matching run. [redb run](results/query-operators/redb/) · [MMDB run](results/query-operators/mmdb/)

| mqlite backend | Workload | mqlite | SQLite | Turso |
|---|---|---:|---:|---:|
| redb | point | 1,200,130 / 4.1–5.6 | 392,667 / 9.4–9.5 | 753,814 / 6.0–6.1 |
| redb | range | 272,496 / 12.1–12.2 | 302,269 / 25.0–27.4 | 269,203 / 12.8–12.9 |
| redb | single write | 435 / 5,927.2–83,769.1 | 496 / 3,528.4–3,539.1 | 498 / 3,503.0–3,518.7 |
| mmdb | point | 1,392,231 / 13.6–13.7 | 400,217 / 9.1–9.3 | 748,071 / 4.2–5.8 |
| mmdb | range | 458,229 / 7.7–7.7 | 301,735 / 25.7–28.6 | 266,863 / 12.6–12.7 |
| mmdb | single write | 499 / 3,035.7–75,589.1 | 498 / 3,472.2–5,034.1 | 497 / 3,415.1–3,975.7 |

All 72 observations passed the harness checks. The MMDB point throughput was high, but its two open-loop point p99s were slower than both baselines. redb also trailed SQLite in range throughput. Individual durable writes had particularly variable tails. In the slower redb round, the 480 acknowledged commits spent 1.244 s inside native commit in a nominal 1.2 s arrival window. Its native commit p99 was in the bucket ending at 4.194 ms, while end-to-end request p99 reached 83.77 ms. The intervals measure different work, including client backlog in the end-to-end result. They cannot identify a specific slow fsync.

The write tail prompted a separate load-sensitivity run at 200 scheduled requests/s. It used the same table size, deadlines, affinity and timing windows. Selecting only the write scenario changes its scenario index and request seed. All 24 observations passed. Round p99 ranges in milliseconds were as follows. [redb load probe](results/query-operators/redb-200/) · [MMDB load probe](results/query-operators/mmdb-200/)

| Backend in comparison | mqlite | SQLite | Turso |
|---|---:|---:|---:|
| redb | 3.96–4.08 | 3.05–3.07 | 2.98–3.05 |
| mmdb | 3.09–3.15 | 2.97–3.02 | 3.01–3.02 |

These short comparisons cover one machine, a warm resident subset and two diagnostic rounds. A valid independent calibration, large working sets, higher concurrency and the complete registered matrix are required for the [release decision](../reference/performance-acceptance.md).

## Reproduce

Run from the repository root. Use the same host, toolchain, Cargo features, CPU and TMPDIR for both builds. Copying the same diagnostic into the baseline archive keeps the SQL, oracle and timing code identical.

```sh
scratch=$(mktemp -d)
mkdir -p "$scratch/base"
git archive de53441 | tar -x -C "$scratch/base"
mkdir -p "$scratch/base/benchmarks/examples"
cp benchmarks/examples/query_operators.rs "$scratch/base/benchmarks/examples/"
for variant in base candidate; do
    manifest=benchmarks/Cargo.toml
    if [ "$variant" = base ]; then manifest="$scratch/base/$manifest"; fi
    CARGO_TARGET_DIR="$scratch/target" cargo build --offline --locked --release \
        --manifest-path "$manifest" --features mmdb-candidate --example query_operators
    cp "$scratch/target/release/examples/query_operators" "$scratch/$variant-bin"
done
for round in 1 2 3 4 5 6 7 8; do
    variants='base candidate'
    engines='redb mmdb'
    if [ $((round % 2)) -eq 0 ]; then variants='candidate base'; engines='mmdb redb'; fi
    for engine in $engines; do
        for variant in $variants; do
            taskset -c 16 "$scratch/$variant-bin" "$engine" > "$scratch/$round-$variant-$engine.csv"
        done
    done
done
```

For the three-engine diagnostics, build the release runner with the same features and use each archived manifest with a fresh output directory. The environments and unmodified JSONL observations sit alongside the manifests.

```sh
cargo build --release --locked --manifest-path benchmarks/Cargo.toml --features mmdb-candidate --bin mqlite-benchmarks
for run in redb mmdb redb-200 mmdb-200; do
    taskset -c 16-19 benchmarks/target/release/mqlite-benchmarks run \
        "docs/research/results/query-operators/$run/manifest.json" "$scratch/run-$run"
    python3 benchmarks/summarize_diagnostic.py "$scratch/run-$run" > "$scratch/$run-summary.json"
done
```

The measured baseline executable had SHA-256 `b6e858c802d93964736deb7776bbf22d31510eb0fb2cd88de087ff2bae4b3242`, and the candidate `666be643c0fa2094c81d2fc8ad2f3bb5962bd14759eb4f9a2a935eec9bf5cb12`. The diagnostic source had SHA-256 `c0e90bac8156147e8262fdc11cefb018f5e2eb0b0505a62220fec01195aafdd0`. The engine patch from `git diff --binary de53441 -- src` had SHA-256 `807779ab31bf24aa9cbe7c6cf95667dd19d5c7d469a97ac6ab46216bf8ea937f`.
