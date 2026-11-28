# Functional verification

The supported SQL subset, transaction semantics and directory format are defined in the system design. Verification uses the public Rust API and the published MMDB engine. [System design](../design.md) · [Test commands](../../tests/README.md)

## Acceptance matrix

| Contract | Verification |
|---|---|
| Create, open, close and restore a database directory | [Lifecycle](../../tests/lifecycle.rs) · [Verified backup and restore](../../tests/backup.rs) · [Format compatibility](../../tests/format_compatibility.rs) |
| Prepare, bind and consume queries through the Rust API | [Application transfer workflow](../../tests/application_workflow.rs) · [Borrowing contracts](../../tests/borrow_contracts.md) |
| Preserve SQL results across access paths | [SQL and type cases](../../tests/queries.rs) · [Indexed versus full scans](../../tests/access_paths.rs) · [PostgreSQL 18 comparison](../../tests/postgres18.rs) |
| Enforce constraints and serializable transactions | [Constraint checks](../../tests/constraints.rs) · [Concurrent MMDB transactions](../../tests/mmdb.rs) · [Serial histories](../../tests/serial_histories.rs) |
| Restore transaction state after savepoint rollback | [Transaction cases](../../tests/transactions.rs) · [Savepoint reference model](../../tests/savepoint_sequences.rs) |
| Bound statement work and expose resource use | [Statement budgets](../../tests/resource_limits.rs) · [Storage statistics](../../tests/storage_stats.rs) |
| Preserve acknowledged writes across faults and format transfer | [Crash recovery](../../tests/recovery.rs) · [Logical migration](../../tests/logical_migration.rs) · [Recovery results and limits](release-verification.md) |
