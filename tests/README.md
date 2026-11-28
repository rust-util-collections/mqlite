# Test guide

The [engineering reference](../docs/reference/README.md) defines the milestone requirements. The crate's public API is in [src/lib.rs](../src/lib.rs). SQL operations run through parsing, transaction-scoped catalog binding, physical planning and execution. Native types remain inside storage.

Run `cargo test --locked` for unit, integration and rustdoc tests.

| Area | Tests |
|---|---|
| File lifecycle and identity | [lifecycle.rs](lifecycle.rs) checks exclusive creation, invalid files, aliases, close and reopen. |
| Admission and native snapshots | [txn/tests.rs](../src/txn/tests.rs) checks FIFO, cancellation, timeout, fault wakeup and durable snapshot visibility. |
| Native failures and encoded formats | [storage tests](../src/storage/tests.rs) inject native write and sync failures. [codec tests](../src/storage/codec.rs) check key order and row boundaries. |
| SQL results and access paths | [queries.rs](queries.rs) covers prepared statements, rebinds, coverage, ordering, types, joins and grouping. |
| Optimizer reference | [access_paths.rs](access_paths.rs) compares seeded indexed execution with an unindexed table that must scan and sort, including bounded ranges, residuals, NULL ordering, grouping and writes. |
| Constraints and SQL transactions | [constraints.rs](constraints.rs) and [transactions.rs](transactions.rs) cover unique and foreign keys, write targets, savepoints, RETURNING, rollback, and concurrent increments. |
| Bounded execution | [resource_limits.rs](resource_limits.rs) verifies sort, grouping, and general mutation target budget exhaustion with explicit savepoint recovery and no partial writes. [queries.rs](queries.rs) checks entry-point mismatch, cardinality, streaming cursor errors and prepared bindings across private schema rollback. |
| Application transaction | [application_workflow.rs](application_workflow.rs) tests a prepared conditional debit, credit and durable request receipt, business rejection before and after a successful debit, duplicate receipt rollback, an old reader and close/reopen. |
| Serializable histories | [serial_histories.rs](serial_histories.rs) executes seeded concurrent read/write SQL histories and enumerates real-time-compatible serial orders for every acknowledged transaction, comparing read results, affected counts, and final state. |
| Savepoint model | [savepoint_sequences.rs](savepoint_sequences.rs) replays seeded transaction sequences against a complete reference snapshot model and verifies row and index results. |
| MMDB prototype | [mmdb_prototype.rs](mmdb_prototype.rs) exercises overlapping writers, conflicts, range overlays, schema and foreign-key races, snapshots, reopen and directory backup. |
| Recovery and backup | [recovery.rs](recovery.rs) reconciles external receipts after terminating the writer. [backup.rs](backup.rs) verifies cold copy, work-copy verification, publication and source availability. |
| Writer and DDL activity | [transactions.rs](transactions.rs) exercises the public FIFO queue and [storage_stats.rs](storage_stats.rs) checks separate DDL writer hold/commit observations. [storage tests](../src/storage/tests.rs) verify single invocation of a public closure during an actual native commit synchronization failure. |
| Format compatibility | [format_compatibility.rs](format_compatibility.rs) opens a checked, [archived physical redb image](fixtures/README.md) with the mqlite v1 identity marker, verifies typed results, restores a backup, and commits new data. |
| Logical transfer | [logical_migration.rs](logical_migration.rs) verifies exact deterministic exports, fresh offline targets, index reconstruction, constraint/allocator preservation, rejection of damaged streams and transfer between both native formats. |
| API borrowing | [borrow_contracts.md](borrow_contracts.md) includes a compiling example and three deliberate borrow-check failures. |

To compare with PostgreSQL 18, install or build PostgreSQL 18 including `initdb`, `pg_ctl` and `psql`. The test creates an isolated cluster with C collation and a Unix socket:

```sh
MQLITE_PG18_BIN=/path/to/postgresql18/bin cargo test --locked --test postgres18 -- --ignored
```

See [postgres18.rs](postgres18.rs) for the exact shared syntax and expected error states. The native research probes and Python savepoint reference model in [docs/research](../docs/research/design-review.md) are independent evidence. The [implementation review record](../docs/research/implementation-review.md) describes the actual CLI reviews and their dispositions.

Run the same frontend, constraint, savepoint, backup, process recovery and PostgreSQL comparison tests with the optional MMDB prototype:

```sh
cargo test --locked --features mmdb-prototype
MQLITE_TEST_BACKEND=mmdb cargo test --locked --features mmdb-prototype
MQLITE_TEST_BACKEND=mmdb MQLITE_PG18_BIN=/path/to/postgresql18/bin \
  cargo test --locked --features mmdb-prototype --test postgres18 -- --ignored
```

Tests that explicitly require native redb writer serialization or its I/O fault hooks remain redb-specific. The MMDB coordinator has separate conflict, worker-panic and before-write/after-WalSync fault-injection tests. Neither process termination nor a coordinator injection constitutes a physical power-loss test. The [verification matrix](../docs/research/release-verification.md) records the current evidence and gaps.

Performance evaluation is a separate package under `benchmarks/`. Its release gate requires a verified comparison against both upstream baselines.
