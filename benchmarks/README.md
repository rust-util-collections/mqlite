# Local SQL benchmark package

The standalone benchmark crate exercises the public mqlite Rust API, upstream SQLite from rusqlite's bundled amalgamation, and the official local Turso Rust SDK. It is separate from the library's dependency graph. The current baseline locks rusqlite 0.43.0 and Turso 0.8.4. Turso's FTS feature is disabled because these workloads do not require FTS and its default FTS build has a type error on the current stable compiler. Its mimalloc feature remains enabled. SQLite and Turso use WAL, FULL synchronous mode with readback checks, and BEGIN IMMEDIATE for explicit writers. mqlite uses native Immediate commits. Record the actual linked SQLite version from each run.

## Diagnostic run

```sh
cargo build --release --locked --manifest-path benchmarks/Cargo.toml
benchmarks/target/release/mqlite-benchmarks smoke-manifest /path/to/local/scratch/smoke.json
benchmarks/target/release/mqlite-benchmarks run /path/to/local/scratch/smoke.json /path/to/local/scratch/diagnostic-results
```

Use a fresh output directory on the target local filesystem. Each engine's deterministic seed database is initialized, checkpointed and closed in a separate process. Every trial opens an independent copy of that seed and runs in its own bounded child process. This excludes unrelated engines and prior trials from the process RSS measurement. The output keeps the original manifest, build revision, environment and all per-trial records, including errors. This deliberately short smoke workload diagnoses API and performance problems. It cannot establish the release gate.

To diagnose the optional comparison backend, build the benchmark package with `--features mmdb-candidate` and set `mmdb_candidate` to `true` in a diagnostic manifest. This uses the same SQL interface and the candidate's serializable WalSync commits; redb remains the default. Do not mix the two backend configurations inside a paired report.

## Formal release trial

```sh
scratch=/path/to/local/scratch
cargo build --release --locked --manifest-path benchmarks/Cargo.toml
benchmarks/target/release/mqlite-benchmarks manifest "$scratch/template.json"
benchmarks/target/release/mqlite-benchmarks calibrate "$scratch/template.json" "$scratch/calibration-results" "$scratch/release-manifest.json"
# Review the output. Register the unchanged calibrated manifest on a clean branch.
mkdir -p benchmarks/manifests
cp "$scratch/release-manifest.json" benchmarks/manifests/local-release.json
git add benchmarks/manifests/local-release.json
git commit -m 'Register the local release benchmark manifest'
cargo build --release --locked --manifest-path benchmarks/Cargo.toml
benchmarks/target/release/mqlite-benchmarks run benchmarks/manifests/local-release.json "$scratch/release-results"
python3 benchmarks/score.py "$scratch/release-results" "$scratch/calibration-results" > "$scratch/release-score.json"
```

The formal runner keeps the closed physical seed files and their checksums in `seed-images/`, and seals each fully reconciled paired round under `rounds/`. It publishes the combined `samples.jsonl` and `release-complete.json` only after every registered round has sealed. If the runner was interrupted externally, retain the original output and resume with the identical registered executable, source revision, local environment and seed images:

```sh
benchmarks/target/release/mqlite-benchmarks resume-release benchmarks/manifests/local-release.json "$scratch/release-results" 'Documented external interruption of the runner'
```

The unfinished round is repeated in full using its original input schedule. Its earlier attempt and reason/hash record remain intact. Completed rounds are never replayed, and a recorded engine failure, wrong result, missing evidence, or changed seed cannot be classified as a harmless interruption. The runner locks the output, prevents overlap with earlier child processes and checks its own parent lifetime on Linux. `verify_rounds.py` independently verifies the retained round/seed journal and final sample concatenation before the scoring command will establish a release decision. Keep the entire release and calibration directories: the frozen seed images and raw observations are part of the evidence.

For a short end-to-end infrastructure check, change a smoke manifest's `purpose` to `journal_smoke`. The same journal, persistent seeds and process ownership paths run without requiring the full calibrated matrix, and `verify_rounds.py` can audit the result. The release scorer rejects this purpose regardless of the measured values.

Calibration uses independent data with a distinct seed. It first measures sustained closed-loop throughput on every engine, then tries a common open-loop rate at 70% of the slowest observed throughput. A trial must reconcile its complete request schedule. If any engine has known capacity failures or completes the finite schedule at less than 98% of the offered rate (excess drain), halve that common rate, at most six attempts. Wrong results, unknown commits and unclassified failures stop calibration instead of triggering a rate cut. Every attempt and accepted stage manifest is retained with SHA-256 digests. The final calibrated configuration requires at least 100 scheduled tail observations and is hashed. The runner verifies the committed manifest, release build options, platform and filesystem, clean source revision, and the absence of implementation changes since calibration. Calibration and results belong in local scratch outside the source tree or an already ignored directory.

The formal manifest defines all 60 scenarios, 12 paired rounds, durability, timeouts, warmup, clock intervals and sample counts. A formal run takes substantial time. Run one engine at a time on an otherwise idle host. The command refuses existing output directories. The manifest's `native_wait_ms` defaults to 20 ms; all engines use the same two-second end-to-end request deadline and bounded deterministic retry jitter. SQLite and Turso read back the configured WAL, synchronization, native busy wait and cache budget. Short native waits avoid starving another connection in a single native busy handler while still charging the retries to the business request. Open-loop workers use the registered spin window before the scheduled arrival; sleep and backlog time remain part of latency.

The environment fingerprint includes Linux CPU and NUMA-memory affinity and total host memory. If using an external CPU affinity command, keep the identical allowed processor set for calibration, every engine's child process and all resumed measurements. Prefer separate physical cores rather than placing concurrent workers on the same SMT core. The compiled Turso `mimalloc` feature supplies the benchmark process's global Rust allocator for all three adapters; SQLite retains its native C allocation path. Record these conditions rather than silently varying them between engines.

The manifest also records `baseline_fair_writes`. The default uses the same optional FIFO application-side admission for both native single-writer baselines. It covers an entire business write transaction, does not queue readers, and includes admission wait in the end-to-end deadline. This avoids unfairly treating long native busy-handler starvation as useful benchmark evidence. Earlier native-admission diagnostics remain archived; a changed admission policy requires a new complete calibration and paired run. The mqlite paths are unchanged: redb supplies its own FIFO and the MMDB prototype validates overlapping writers.

By default the formal warm profiles pre-read the closed trial seed files into the OS page cache before any engine opens its database. The resident and large active sets still differ relative to the registered engine cache capacity. The pre-read cost is reported separately and does not allocate engine buffers or count toward the request interval. A separate cold diagnostic can set `prewarm_files` to `false`; the earlier cold-copy results are not discarded.

Each business operation checks returned values or mutation counts. Payload bytes are deterministic from the seed and row ID. Explicit 16-row batches change both the stored value and its secondary-index key. After the timed phase, an independent request replay computes all expected task rows, secondary-index membership and ledger IDs, then checks every returned row and records a canonical digest. Confirmed writes and retries are accounted for separately. A terminal failure, omitted request, late completion or unknown commit invalidates the trial. Read and write workloads use the same generated schema and values. Resident and large profiles vary the active key set; both start from the same initial database. The manifest records cache configuration. The output records checkpoint drain, open, seed copy, close, process high-water RSS, periodic physical file high-water, and native mqlite writer counters separately. Writer wait, hold and commit have exact cumulative durations and reconstructible fixed base-two nanosecond timing histograms, with separate admitted, rejected and cancelled wait distributions. Histogram-derived writer quantiles are bucket upper bounds; the independent scored end-to-end request latency retains exact nanoseconds.

The runner also snapshots native cache and compaction gauges (or baseline WAL bytes) immediately after the measured workers disconnect, before the untimed oracle scan. It records worker disconnect time separately from the request clock, then records gauges again after the checkpoint and after a separately timed forced native compaction if background work remains pending. SQLite retains an idle, small-cache control connection so the last measured worker cannot implicitly checkpoint the WAL before the explicit, measured drain. On Linux the child is launched from the executing `/proc/self/exe` inode, and the environment includes its SHA-256; a concurrent replacement of the build output path cannot silently mix versions among trials.

At the end of the request interval every worker reports completion while retaining its connection. This permits a common Linux process PSS, clean/dirty residency and high-water RSS sample before disconnecting the workers; these resource probes are outside the request clock. A worker panic is converted into an explicit failed phase notification so other workers do not remain waiting for a missing completion event. The bounded child timeout remains a final guard against an engine call that never returns.

The scorer requires a release manifest, a matching clean source revision, complete and unique paired cells, matching hashes and seeds, identical oracle digests for identical open-loop schedules, successful checks, and sufficient samples. It reconstructs p99 from exact nanosecond histograms without quantization, compares throughput and reciprocal p99 against each baseline, resamples entire rounds, and applies the aggregate and individual-regression rules in [the performance contract](../docs/reference/performance-acceptance.md). Correctness, physical fault testing, and application-specific resource budgets remain separate release checks.

The score report includes a separate per-engine/per-scenario resource summary of file high-water, RSS/PSS, checkpoint, disconnect, open and close durations. It merges the native writer timing distributions across paired rounds, verifies their event counts against the recorded admission outcomes, and reports p50/p95/p99 upper bounds. These diagnostics are not included in either baseline's weighted throughput/tail score.

The scoring command also audits the retained calibration directory. `verify_calibration.py` can run that audit independently, reconstructing each accepted rate from the archived three-engine trials, checking every attempted rate progression and verifying all registered digests. New runs identify generated datasets with the `mqlite-oltp-dataset-v1` hash prefix. Archived fixtures use the current engine label and retain the dataset digests recorded by their producing revisions. A [real calibration smoke fixture](../docs/research/results/calibration-smoke) exercises the protocol for one scenario only; it is deliberately ineligible for the complete release score.

Use `python3 benchmarks/summarize_calibration.py CALIBRATED_MANIFEST CALIBRATION_DIRECTORY` for an auditable diagnostic summary with every attempted rate, accepted stage identity, observed p99, raw-sample digests, resource gauges, and available writer timing. It computes no release score. The analysis scripts also recognize the isolated native MMDB candidate's recorded geometry and source identity; a performance score for an unpublished native experiment is identified separately from production release approval.

## Native storage diagnosis

```sh
cargo run --release --locked --manifest-path benchmarks/Cargo.toml --features storage-study --bin storage-read-study -- /path/to/local/scratch 1000000 1.2
```

The raw study varies SST block size, key restart interval and native cache admission on a closed, verified MMDB dataset. It reports native point throughput and sampled tail latency. It is not a substitute for the public SQL comparison or the full release p99.
