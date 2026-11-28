# Research and verification records

These records describe the revisions they name. Supported behavior stays in the [system design](../design.md). The [documentation map](../README.md) says which document wins a disagreement.

M0–M2 functional acceptance is complete and is recorded in the [functional acceptance matrix](functional-completion.md). The [M3 run record](m3-acceptance.md) is the only release-comparison status: independent calibration is complete, there is no accepted score, and deployment-specific power-loss validation remains open.

| Question | Record |
|---|---|
| Where is the M3 release measurement and recovery evidence? | [M3 run record](m3-acceptance.md) · [VM power-loss trials](m3-vm-recovery/README.md) |
| Which application contracts have passed? | [Functional acceptance matrix](functional-completion.md) |
| What happened under commit faults, process termination and interrupted backup? | [MMDB verification matrix](release-verification.md#recovery-and-consistency-evidence) · [Native MMDB fault reproduction](native-mmdb-faults/README.md) |
| Why MMDB, and what could improve execution and storage? | [Storage decision](../decisions/0001-storage-engine.md) · [Execution structures](../proposals/execution-structures.md) · [Durable write tracing](../proposals/mmdb-durable-write-report.md) · [Cold SST point reads](../proposals/mmdb-cold-point-read.md) · [Native storage research](storage-evaluation.md) |
| What did the Go SQL survey propose, and what was adopted? | [Historical survey](go-sql-engines.md) · [Operator measurements](query-operator-performance.md) |
| What did the SQL operator optimizations change in measured workloads? | [Paired before/after results and SQLite/Turso diagnostics](query-operator-performance.md) |
| What changed after independent review? | [Design review and experiments](design-review.md) · [Engineering reference review](technical-reference-review.md) · [Implementation review log](implementation-review.md) |
| Which measurements exist, and what do they establish? | [SQL and storage diagnostics](performance-diagnostics.md) · [Retained result files](results/) · [Formal release gate](../reference/performance-acceptance.md) |

## Reproduce a result

- Run the [test guide](../../tests/README.md) and verify the [archived MMDB directory](../../tests/fixtures/README.md).
- Follow the [design experiments](design-review.md#experiments-performed) for native probes and the savepoint model. The [reference checks](technical-reference-review.md#checks-performed-for-the-reference) cover physical access paths and cursor lifetimes.
- The registered M3 manifest and its calibration record are in the [M3 run](m3-acceptance.md). Earlier candidate diagnostics, including the [60-scenario candidate](performance-diagnostics.md#complete-60-scenario-candidate-diagnostic), are retained for comparison. The [benchmark guide](../../benchmarks/README.md) gives the commands for a new run. The checked-in [journal smoke](performance-diagnostics.md#actual-release-journal-interruption-smoke) shows that the harness can resume an interrupted round. It is not the release comparison.
