# mqlite

[![CI](https://github.com/rust-util-collections/mqlite/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/rust-util-collections/mqlite/actions/workflows/ci.yml)
[![Crates.io](https://img.shields.io/crates/v/mqlite.svg)](https://crates.io/crates/mqlite)
[![Docs.rs](https://docs.rs/mqlite/badge.svg)](https://docs.rs/mqlite)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-2024_edition-orange.svg)](https://www.rust-lang.org/)

mqlite is an embedded SQL database for Rust applications. Open one local database, share its handle across threads, and give each caller its own connection. It supports a PostgreSQL-style SQL subset with serializable transactions, secondary indexes, foreign keys and savepoints.

Each database is a directory managed by the published MMDB 6.0.7 crate. Readers use committed snapshots. Writers can overlap and validate before durable group commit. A conflict returns `SerializationFailure`. [Storage decision](docs/decisions/0001-storage-engine.md)

## Use from Rust

From a Rust application, add the local checkout with `cargo add --path /path/to/mqlite`. This example takes a fresh database path. Use `Database::open` on subsequent runs. Both methods accept `DatabaseOptions` for cache size, memory limits and writer admission. Plan for at least 1 GiB of memory per database. The default cache budget is 1 GiB and grows on demand.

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

The [documentation map](docs/README.md) states which document owns a question. Use this table to choose a starting point.

| I want to… | Start here |
|---|---|
| Look up supported SQL, types and constraints | [SQL contract](docs/design.md#6-sql-semantics-and-execution) |
| Understand execution, transactions or storage | [Engineering reference](docs/reference/README.md) |
| Back up, restore or migrate a database | [File lifecycle and recovery](docs/reference/lifecycle.md) |
| Build and test a change | [Test guide](tests/README.md) · [Contributor guide](AGENTS.md) |
| Find a design decision, test result or experiment | [Research and verification records](docs/research/README.md) |

Run `make ci` to check formatting, compile all targets, run Clippy and execute the tests. Use `make bench` to measure mqlite’s own query operators.

`make update` refreshes the Cargo lockfile. `make package` builds and verifies the library archive locally. `make publish` releases it to crates.io.
