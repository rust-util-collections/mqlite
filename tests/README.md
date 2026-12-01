# Test guide

From the repository root:

- `make ci` runs formatting, compilation, Clippy and the default tests.
- `cargo test --locked` runs library, integration and documentation tests alone.
- To run one integration suite, append `--test` and its filename stem, for example `cargo test --locked --test transactions`.

## Compare with PostgreSQL 18

- Set `MQLITE_PG18_BIN` to a PostgreSQL 18 installation containing `initdb`, `pg_ctl` and `psql`.
- The [differential test](postgres18.rs) creates a temporary cluster with C collation and a Unix socket. It is ignored in the default suite.
- Compare ordered results in sequence, rows within ties as multisets, and unordered results as multisets.

```sh
export MQLITE_PG18_BIN=/path/to/postgresql18/bin
cargo test --locked --test postgres18 -- --ignored
```

## Find a test by contract

| I changed… | What to verify |
|---|---|
| Statements, types or cursors | [SQL results, grouping and prepared statements](queries.rs) · [Integer extrema, COALESCE and IN lists](sql_expressions.rs) · [Borrow and compile-fail examples](borrow_contracts.md) |
| Query planning or resource limits | [Indexed versus full scans in the same snapshot](access_paths.rs) · [Sort, grouping, mutation and RETURNING budgets](resource_limits.rs) |
| Optimized execution paths | [Point updates, cache invalidation, streaming aggregates, hash joins and batched index fetches](optimizations.rs) |
| Constraints or business transactions | [Keys, checks and foreign keys](constraints.rs) · [Targeted upsert and cardinality](upsert.rs) · [Account transfer, rejection and durable receipts](application_workflow.rs) |
| Admission, savepoints or isolation | [Transaction-visible table names](table_names.rs) · [Optimistic SQL transactions](transactions.rs) · [Native admission](../src/txn/tests.rs) · [Savepoint reference model](savepoint_sequences.rs) · [Concurrent histories checked against serial executions](serial_histories.rs) |
| Storage backend or metrics | [MMDB conflicts, snapshots and directory backup](mmdb.rs) · [Storage and DDL statistics](storage_stats.rs) · [Native faults and interrupted backups](../src/storage/tests.rs) |
| File formats or recovery | [Create, reopen and close](lifecycle.rs) · [Ordered key encoding](../src/storage/codec.rs) · [External crash receipts](recovery.rs) |
| Backup, restore or migration | [Physical backup](backup.rs) · [Archived format compatibility](format_compatibility.rs) and [fixture reproduction](fixtures/README.md) · [Logical round trips and corruption rejection](logical_migration.rs) |

- The [verification matrix](../docs/research/release-verification.md) lists the observed outcomes and outstanding platform checks.
- For formatting, Clippy and other change-specific checks, use the [maintenance guide](../docs/ai/workflows.md#choose-checks-by-change).
