# Research and verification records

The [system design](../design.md) describes supported behavior. The records below identify the revisions, platforms, experiments and tests behind it. M0–M2 functional acceptance is complete. Formal M3 performance measurement and deployment-specific power-loss validation remain open.

| Question | Record |
|---|---|
| Where is the M3 release measurement and recovery evidence? | [Frozen run and gate status](m3-acceptance.md) · [VM power-loss trials](m3-vm-recovery/README.md) |
| Which application contracts have passed? | [Functional acceptance matrix and test counts](functional-completion.md) |
| What happened under commit faults, process termination and interrupted backup? | [MMDB verification matrix](release-verification.md#recovery-and-consistency-evidence) · [Native MMDB fault reproduction](native-mmdb-faults/README.md) |
| Why MMDB, and what could improve the integration? | [Storage decision](../decisions/0001-storage-engine.md) · [Durable write tracing](../proposals/mmdb-durable-write-report.md) · [Cold SST point reads](../proposals/mmdb-cold-point-read.md) · [Native storage research](storage-evaluation.md) |
| Which Go SQL engine designs are worth testing in mqlite? | [Index lookups, group state, Top-N, row layout and commit timings](go-sql-engines.md) |
| What did the SQL operator optimizations change in measured workloads? | [Paired before/after results and SQLite/Turso diagnostics](query-operator-performance.md) |
| What changed after independent review? | [Design review and experiments](design-review.md) · [Engineering reference review](technical-reference-review.md) · [Implementation review log](implementation-review.md) |
| Which measurements exist, and what do they establish? | [SQL and storage diagnostics](performance-diagnostics.md) · [Retained result files](results/) · [Formal release gate](../reference/performance-acceptance.md) |

## Reproduce a result

- Run the [test guide](../../tests/README.md) and verify the [archived MMDB directory](../../tests/fixtures/README.md).
- Follow the [design experiments](design-review.md#experiments-performed) for native probes and the savepoint model. The [reference checks](technical-reference-review.md#checks-performed-for-the-reference) cover physical access paths and cursor lifetimes.
- The current MMDB release run has a complete independent calibration, a frozen manifest and a recoverable round journal. Earlier candidate diagnostics are retained for comparison. [M3 run record](m3-acceptance.md) · [Benchmark guide](../../benchmarks/README.md) · [Earlier diagnostic](performance-diagnostics.md#complete-60-scenario-candidate-diagnostic)
