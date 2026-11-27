# Test guide

The [engineering reference](../docs/reference/README.md) defines the milestone requirements. The crate's public API is in [src/lib.rs](../src/lib.rs). SQL operations run through parsing, transaction-scoped catalog binding, physical planning and execution. Native types remain inside storage.

Run `cargo test --locked` for unit, integration and rustdoc tests.

| Area | Tests |
|---|---|
| File lifecycle and identity | [lifecycle.rs](lifecycle.rs) checks exclusive creation, invalid files, aliases, close and reopen. |
| Admission and native snapshots | [txn/tests.rs](../src/txn/tests.rs) checks FIFO, cancellation, timeout, fault wakeup and durable snapshot visibility. |
| Native failures and encoded formats | [storage tests](../src/storage/tests.rs) inject native write and sync failures. [codec tests](../src/storage/codec.rs) check key order and row boundaries. |
| SQL results and access paths | [queries.rs](queries.rs) covers prepared statements, rebinds, coverage, ordering, types, joins and grouping. |
| Constraints and SQL transactions | [constraints.rs](constraints.rs) and [transactions.rs](transactions.rs) cover unique and foreign keys, write targets, savepoints, RETURNING, rollback, and concurrent increments. |
| Recovery and backup | [recovery.rs](recovery.rs) reconciles external receipts after terminating the writer. [backup.rs](backup.rs) verifies cold copy, work-copy verification, publication and source availability. |
| API borrowing | [borrow_contracts.md](borrow_contracts.md) includes a compiling example and three deliberate borrow-check failures. |

To compare with PostgreSQL 18, install or build PostgreSQL 18 including `initdb`, `pg_ctl` and `psql`. The test creates an isolated cluster with C collation and a Unix socket:

```sh
MQLDB_PG18_BIN=/path/to/postgresql18/bin cargo test --locked --test postgres18 -- --ignored
```

See [postgres18.rs](postgres18.rs) for the exact shared syntax and expected error states. The native research probes and Python savepoint reference model in [docs/research](../docs/research/design-review.md) are independent evidence. The [implementation review record](../docs/research/implementation-review.md) describes the actual CLI reviews and their dispositions.

Performance evaluation is a separate package under `benchmarks/`. Its release gate requires a verified comparison against both upstream baselines.
