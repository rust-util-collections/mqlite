# Research and verification records

The [system design](../design.md) describes supported behavior. The records below identify the revisions, platforms, experiments and tests behind it. M0–M2 functional acceptance is complete. Formal M3 performance measurement and deployment-specific power-loss validation remain open.

| Question | Record |
|---|---|
| Which application contracts have passed? | [Functional acceptance matrix and test counts](functional-completion.md) |
| What happened under commit faults, process termination and interrupted backup? | [Verification matrix by backend](release-verification.md#recovery-and-consistency-evidence) · [Native MMDB fault reproduction](native-mmdb-faults/README.md) |
| Why is redb the default? | [Adopted storage decision](../decisions/0001-storage-engine.md) · [Original comparison of redb, MMDB and VSDB](storage-evaluation.md) |
| Which Go SQL engine designs are worth testing in mqlite? | [Index lookups, group state, Top-N, row layout and commit timings](go-sql-engines.md) |
| What did the SQL operator optimizations change in measured workloads? | [Paired before/after results and SQLite/Turso diagnostics](query-operator-performance.md) |
| What changed after independent review? | [Design review and experiments](design-review.md) · [Engineering reference review](technical-reference-review.md) · [Implementation review log](implementation-review.md) |
| Which measurements exist, and what do they establish? | [SQL and storage diagnostics](performance-diagnostics.md) · [Retained result files](results/) · [Formal release gate](../reference/performance-acceptance.md) |

## Reproduce a result

- Run the shared SQL, transaction and recovery suites using the [test guide](../../tests/README.md). The [redb format fixture](../../tests/fixtures/README.md) includes the producer revision, input SQL and image checksum.
- Follow the [design experiments](design-review.md#experiments-performed) for native probes and the savepoint model. The [reference checks](technical-reference-review.md#checks-performed-for-the-reference) cover physical access paths and cursor lifetimes.
- Follow the [benchmark guide](../../benchmarks/README.md) to generate and audit new trials. The [complete candidate diagnostic](performance-diagnostics.md#complete-60-scenario-candidate-diagnostic) and the subsequent incomplete calibration record the limits of the available performance evidence.
