# mqlite

[![CI](https://github.com/rust-util-collections/mqlite/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/rust-util-collections/mqlite/actions/workflows/ci.yml)
[![Crates.io](https://img.shields.io/crates/v/mqlite.svg)](https://crates.io/crates/mqlite)
[![Docs.rs](https://docs.rs/mqlite/badge.svg)](https://docs.rs/mqlite)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-2024_edition-orange.svg)](https://www.rust-lang.org/)

mqlite is a concurrency-friendly embedded SQL database with PostgreSQL-style syntax.

- Readers keep a consistent snapshot while writers run concurrently.
- A conflict at commit returns `SerializationFailure`.

## Use from Rust

1. Add the published crate with `cargo add mqlite`.
2. Use `Database::create_new` for a fresh database directory and `Database::open` on subsequent runs.
3. Share the database handle across threads and give each caller its own connection.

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

## Documentation

- [API reference](https://docs.rs/mqlite) — Rust API documentation.
- [SQL manual](https://github.com/rust-util-collections/mqlite/blob/master/docs/sql.md) — supported statements and examples.
- [SQL and transaction contracts](https://github.com/rust-util-collections/mqlite/blob/master/docs/design.md) — the public SQL, isolation and resource guarantees.
- [Project documentation](https://github.com/rust-util-collections/mqlite/blob/master/docs/README.md) — the documentation map.
