# Test guide

Run these commands from the repository root. The default library suite uses redb. Compiling the MMDB feature also enables its backend-specific tests. Select `MQLITE_TEST_BACKEND=mmdb` to run the shared cases against MMDB.

```sh
cargo test --locked
cargo test --locked --features mmdb-prototype
MQLITE_TEST_BACKEND=mmdb cargo test --locked --features mmdb-prototype
```

To run one integration suite, append `--test` and its filename stem, for example `cargo test --locked --test transactions`. Tests for redb's single writer and native fault hooks explicitly select redb.

## Compare with PostgreSQL 18

Set `MQLITE_PG18_BIN` to a PostgreSQL 18 installation containing `initdb`, `pg_ctl` and `psql`. The [differential test](postgres18.rs) creates a temporary cluster with C collation and a Unix socket. It is ignored in the ordinary test runs.

```sh
export MQLITE_PG18_BIN=/path/to/postgresql18/bin
cargo test --locked --test postgres18 -- --ignored
MQLITE_TEST_BACKEND=mmdb cargo test --locked --features mmdb-prototype --test postgres18 -- --ignored
```

## Find a test by contract

| I changed… | What to verify |
|---|---|
| Statements, types or cursors | [SQL results, grouping and prepared statements](queries.rs) · [Borrow and compile-fail examples](borrow_contracts.md) |
| Query planning or resource limits | [Indexed versus full-scan results](access_paths.rs) · [Sort, grouping, mutation and RETURNING budgets](resource_limits.rs) |
| Constraints or business transactions | [Keys, checks and foreign keys](constraints.rs) · [Account transfer, rejection and durable receipts](application_workflow.rs) |
| Admission, savepoints or isolation | [FIFO grants and SQL transactions](transactions.rs) · [Native admission](../src/txn/tests.rs) · [Savepoint reference model](savepoint_sequences.rs) · [Serializable histories](serial_histories.rs) |
| Storage backend or metrics | [MMDB conflicts, snapshots and directory backup](mmdb_prototype.rs) · [Storage and DDL statistics](storage_stats.rs) · [Native faults and interrupted backups](../src/storage/tests.rs) |
| File formats or recovery | [Create, reopen and close](lifecycle.rs) · [Ordered key encoding](../src/storage/codec.rs) · [External crash receipts](recovery.rs) |
| Backup, restore or migration | [Physical backup](backup.rs) · [Archived format compatibility](format_compatibility.rs) and [fixture reproduction](fixtures/README.md) · [Logical round trips and corruption rejection](logical_migration.rs) |

The [verification matrix](../docs/research/release-verification.md) lists the observed outcomes and outstanding platform checks. For the benchmark harness, use its [commands and auditors](../benchmarks/README.md). For formatting, Clippy and other change-specific checks, use the [maintenance guide](../docs/ai/workflows.md#choose-checks-by-change).
