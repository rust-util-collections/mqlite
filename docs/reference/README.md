# Engineering reference

Use the [system design](../design.md) for mqlite's public contract and the guides below to trace its implementation. Both storage backends share the SQL frontend, catalog, logical encoding and application API.

| Question | Guide |
|---|---|
| What owns a connection, prepared statement, cursor or snapshot? | [Rust modules and ownership](architecture.md) |
| When does a writer acquire its view? What can the caller infer from a commit error? | [Transactions, admission and savepoints](transactions.md) |
| Which keys does a query visit? When can a scan stop at `LIMIT`? | [Planning and execution](query-engine.md) |
| How does a database become durable, and how is a backup or import published? | [File lifecycle and recovery](lifecycle.md) |
| What counts as a release performance pass? | [Workloads, scoring and thresholds](performance-acceptance.md) |

## Implementation milestones

| Milestone | What it establishes | Where to check |
|---|---|---|
| M0 · Files and transactions | Exclusive creation, format recognition, stable snapshots, writer admission and commit outcomes | [Lifecycle](../../tests/lifecycle.rs) · [Admission tests](../../src/txn/tests.rs) |
| M1 · First SQL workload | Prepared primary-key access, a cross-table transaction, rollback and a durable receipt | [Account transfer workflow](../../tests/application_workflow.rs) |
| M2 · Application workflows | Indexes, constraints, joins, aggregation, savepoints, bounded execution and verified restore | [Functional acceptance matrix](../research/functional-completion.md#acceptance-matrix) |
| M3 · Release verification | Fault and recovery evidence, format fixtures, platform resource reports and two independent SQL performance comparisons | [Verification matrix and open work](../research/release-verification.md) |

The [test guide](../../tests/README.md) gives commands for both backends and PostgreSQL 18 comparisons. The [storage decision](../decisions/0001-storage-engine.md) explains when the team would reconsider redb. Use the [research index](../research/README.md) to find the original reviews, probes and measured results.
