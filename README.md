# mqlite

mqlite is an embedded SQL database for Rust applications. Open one local database, share its handle across threads, and give each caller its own connection. It supports a PostgreSQL-style SQL subset with serializable transactions, secondary indexes, foreign keys and savepoints.

The default redb backend stores the database in one file. Snapshot readers can continue reading while a writer commits. The optional `mmdb-prototype` backend uses optimistic validation and durable grouped writes. Functional verification is complete for the documented subset on Linux x86_64. Formal performance comparisons with SQLite and Turso are pending. [Storage decision](docs/decisions/0001-storage-engine.md) · [Verification status](docs/research/release-verification.md)

## Use from Rust

From a Rust application, add the local checkout with `cargo add --path /path/to/mqlite`. This example takes a fresh database path. Use `Database::open` on subsequent runs.

```rust
use mqlite::{Database, Mode, ValueRef};
use std::path::Path;

fn create_jobs(path: &Path) -> mqlite::Result<()> {
    let db = Database::create_new(path, Default::default())?;
    let mut conn = db.connect()?;
    conn.execute(
        "CREATE TABLE job (id INTEGER PRIMARY KEY, title TEXT NOT NULL)",
        &[],
    )?;

    let insert = conn.prepare("INSERT INTO job VALUES ($1, $2)")?;
    conn.with_transaction(Mode::ReadWrite, |tx| {
        tx.execute(&insert, &[ValueRef::Integer(1), ValueRef::Text("first job")])?;
        Ok(())
    })?;

    let row = conn.query_optional(
        "SELECT title FROM job WHERE id=$1",
        &[ValueRef::Integer(1)],
    )?;
    assert_eq!(row.unwrap().get(0), Some(ValueRef::Text("first job")));
    drop(conn);
    db.close()
}
```

Use `execute` for statements without result columns and `query` for `SELECT` or DML with `RETURNING`. A prepared statement belongs to the connection that created it. A transaction closure runs once after admission. Returning `Err` rolls back its writes. If commit returns `CommitUnknown`, look up the business request ID after reopening before retrying. [Account transfer example](tests/application_workflow.rs)

## Documentation

| I want to… | Start here |
|---|---|
| Look up supported SQL, types and constraints | [SQL contract](docs/design.md#6-sql-semantics-and-execution) |
| Understand execution, transactions or storage | [Engineering reference](docs/reference/README.md) |
| Back up, restore or migrate a database | [File lifecycle and recovery](docs/reference/lifecycle.md) |
| Build and test a change | [Test guide](tests/README.md) · [Contributor guide](AGENTS.md) |
| Run the SQL benchmark or check its release criteria | [Benchmark commands](benchmarks/README.md) · [Performance acceptance](docs/reference/performance-acceptance.md) |
| Find a design decision, test result or experiment | [Research and verification records](docs/research/README.md) |

Run `cargo test --locked` from this checkout for the default backend's unit, integration and Rust documentation tests.
