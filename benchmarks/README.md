# Run one SQL comparison

The benchmark compares the public mqlite API with bundled SQLite and local Turso. Each invocation runs one workload on all three engines in sequence and writes a complete Markdown report to a new directory outside Git.

On Linux, use a host with all online CPUs available to the process and at least 1 GiB per engine at one third of total physical RAM. The runner leaves scheduling to the OS. Run from the repository root:

```sh
cargo build --release --locked --manifest-path benchmarks/Cargo.toml
python3 benchmarks/run_round.py /path/to/new/round-01
```

The default round selects uniform primary-key lookups over one million rows with 256-byte payloads. It opens one SQL connection per available logical CPU. Each engine gets the same total cache budget and the same logical data and request stream. For SQLite and Turso the adapter divides the cache setting among the worker connections. The report gives actual process memory separately.

Each engine prepares and closes a seed database. Each window starts from a synchronized copy with its files pre-read. The runner measures saturated throughput and then end-to-end p99 at a common 100,000 requests/s. Each window has a 30-second warmup and 30 seconds of measurement. A lookup consumes and checks the returned row. After timing, the runner verifies the complete table, index and ledger.

Read `report.md` before deciding on another round. It contains the absolute measurements, request outcomes, memory, CPU use and a separate verdict against each baseline. The raw records and the exact executable identity stay alongside it. An incomplete or invalid comparison produces a report and a nonzero exit status.

To choose a different workload, generate a manifest with `benchmarks/target/release/mqlite-benchmarks manifest /tmp/round.json`, edit its single scenario, then pass `--manifest /tmp/round.json` to `run_round.py`. The input stays with that round's report. See the [comparison criteria](../docs/reference/performance-acceptance.md).
