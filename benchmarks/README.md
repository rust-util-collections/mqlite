# SQL benchmark guide

This standalone Cargo package exercises the public mqlite API, upstream SQLite through bundled `rusqlite` and the local Turso SDK. The [manifest](Cargo.toml) pins rusqlite 0.43.0 and Turso 0.8.4 with mimalloc and FTS disabled for this workload. The [release protocol](../docs/reference/performance-acceptance.md) defines the workloads, scoring and acceptance thresholds. [Recorded diagnostics](../docs/research/performance-diagnostics.md) identify completed experiments.

Run from the repository root on the target filesystem. Use fresh output directories in local scratch space outside the repository or in an ignored directory.

## Diagnostic run

```sh
scratch=/path/to/local/scratch
cargo build --release --locked --manifest-path benchmarks/Cargo.toml
runner=benchmarks/target/release/mqlite-benchmarks
"$runner" smoke-manifest "$scratch/smoke.json"
"$runner" run "$scratch/smoke.json" "$scratch/diagnostic-results"
```

Each trial opens its own copy of a closed MMDB, SQLite or Turso seed in a bounded child process. Manifests identify the mqlite storage engine with `"storage_engine": "mmdb"`. For a journal infrastructure check use the `journal_smoke` purpose.

## Formal release trial

```mermaid
flowchart TD
    T["Generate template on the measurement host"] --> C["Calibrate all three engines on independent data"]
    C --> F["Register the calibrated manifest and rebuild"]
    F --> R["Run and seal all paired rounds"]
    R --> A["Audit calibration, seeds and round journals"]
    A --> S["Score mqlite against SQLite and Turso independently"]
```

Start with a clean release build on an idle host. Keep CPU affinity, memory placement, filesystem and build settings fixed. The default matrix has 60 scenarios and 12 paired rounds.

**Generate and register the manifest.** Calibration measures closed-loop throughput on separate data. It then tests a common open-loop rate at 70% of the slowest engine's throughput. A known capacity failure or completion below 98% of the offered rate halves the rate for the next attempt, up to six attempts total. Wrong results, unknown commits and unclassified failures stop calibration. Late successes still enter the final-state oracle. For a capacity reduction, the runner retains the per-worker ordinal ranges for known failures and omissions, generates the entire registered input stream, and reconciles the effects of every acknowledged request. An unverified slow attempt invalidates calibration. Each accepted rate must yield at least 100 scheduled tail observations.

```sh
scratch=/path/to/local/scratch
cargo build --release --locked --manifest-path benchmarks/Cargo.toml
runner=benchmarks/target/release/mqlite-benchmarks
"$runner" manifest "$scratch/template.json"
"$runner" calibrate "$scratch/template.json" "$scratch/calibration-results" "$scratch/release-manifest.json"
mkdir -p benchmarks/manifests
cp "$scratch/release-manifest.json" benchmarks/manifests/local-release.json
git add benchmarks/manifests/local-release.json
git commit -m 'Register the local release benchmark manifest'
```

**Measure and score.** Rebuild at the registered revision. The runner verifies source, build and platform identity. Each complete round is sealed under `rounds/`. After the last round the runner publishes `samples.jsonl` and `release-complete.json`. Keep both the release and calibration directories, including `seed-images/`.

```sh
cargo build --release --locked --manifest-path benchmarks/Cargo.toml
"$runner" run benchmarks/manifests/local-release.json "$scratch/release-results"
python3 benchmarks/score.py "$scratch/release-results" "$scratch/calibration-results" > "$scratch/release-score.json"
```

**Resume an external interruption.** Use the same executable, registered revision, environment, output directory and physical seed images. The runner retains the interrupted attempt and reason, repeats its entire round on the original schedule, and skips sealed rounds. A recorded engine failure, invalid observation or changed seed disqualifies a resume.

```sh
"$runner" resume-release benchmarks/manifests/local-release.json "$scratch/release-results" 'Documented external interruption of the runner'
```

## Trial settings and outputs

| Concern | How the harness handles it |
|---|---|
| Durability and contention | MMDB uses serializable validation and WalSync. SQLite and Turso use WAL, FULL synchronization and BEGIN IMMEDIATE with the registered writer-admission policy. Waiting and retries count toward end-to-end latency. |
| Dataset and caches | Confirm schema, indexes, deterministic payload and rows per commit. Resident and large working sets share one starting database. Before prewarm or opening any engine, the runner synchronizes each trial copy, including any WAL/journal sidecars or MMDB files, then the MMDB, trial and run directory entries as applicable. The resource report records this setup time in `seed_copy_ns`. Warm profiles separately pre-read the copied files and record `prewarm_ns`. This controls for writeback from the input reset. Its contribution to historical admission stalls is unproven. Set `prewarm_files=false` for a cold diagnostic. |
| Environment | Record CPU and NUMA-memory affinity, host memory and cache limits. The Turso build supplies mimalloc for Rust allocations across adapters. SQLite also uses its native C allocation path. On Linux the parent launches children from its executable inode and records its SHA-256. |
| Correctness and latency | Check each result and affected count. After the timed interval, replay expected rows, index membership and ledger IDs and verify the digest. Count each business request once, including backlog and retries. A terminal failure, omission, late completion or unknown commit invalidates the trial. |
| Resources | Sample PSS and RSS with workers connected. Track file high-water, open, close and disconnect separately. Record cache, compaction or WAL gauges around checkpoint and drain. SQLite keeps a control connection for the measured checkpoint. Writer histograms give bucket upper bounds. The scored request p99 uses exact nanosecond observations. |

## Audit or summarize existing runs

| Command | Result |
|---|---|
| `python3 benchmarks/verify_calibration.py CALIBRATED_MANIFEST CALIBRATION_DIRECTORY` | Reconstruct accepted rates, check every attempted progression and verify the registered digests. |
| `python3 benchmarks/verify_rounds.py RELEASE_DIRECTORY` | Check each seed file, sealed round, interrupted attempt and the concatenated final samples. |
| `python3 benchmarks/summarize_calibration.py CALIBRATED_MANIFEST CALIBRATION_DIRECTORY` | Inspect attempted rates, stage identity, observed p99, digests and resource readings. |
| `python3 benchmarks/score.py RELEASE_DIRECTORY CALIBRATION_DIRECTORY` | Audit both directories, compute separate SQLite and Turso scores, and report per-scenario regressions and resources. |

New datasets use the `mqlite-oltp-dataset-v1` hash prefix. Archived samples use the current engine label and the dataset digests recorded by their producing revisions. The [one-scenario fixture](../docs/research/results/calibration-smoke/) exercises the calibration audit. Formal scoring requires the complete matrix.

## Query operators

For a focused before/after check of point projection, filtered index scans, grouping and bounded sorting, use the [query operator diagnostic](../docs/research/query-operator-performance.md). It runs through the public SQL API on MMDB and checks every result.

## Native storage diagnosis

```sh
cargo run --release --locked --manifest-path benchmarks/Cargo.toml --features storage-study --bin storage-read-study -- /path/to/local/scratch 1000000 1.2
```

Use this study to vary native SST block size, restart interval and cache admission on a closed, verified MMDB dataset. It reports point throughput and sampled latency. [Native read experiments](../docs/research/performance-diagnostics.md#native-mmdb-sst-point-read-layout)
