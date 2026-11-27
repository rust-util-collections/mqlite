# mqldb

mqldb is an embedded SQL database for Rust applications that share one local database across threads and connections. It uses a PostgreSQL-style SQL subset and redb native transactions.

Use English for source files, documentation and Git commit messages.

## Example

```rust
use mqldb::{Database, Mode, ValueRef};

fn example(path: &std::path::Path) -> mqldb::Result<()> {
    let db = Database::create_new(path, Default::default())?;
    let mut conn = db.connect()?;
    conn.execute("CREATE TABLE job (id INTEGER PRIMARY KEY, title TEXT NOT NULL)", &[])?;

    let insert = conn.prepare("INSERT INTO job VALUES ($1, $2)")?;
    conn.with_transaction(Mode::ReadWrite, |tx| {
        tx.execute(&insert, &[ValueRef::Integer(1), ValueRef::Text("example")])?;
        Ok(())
    })?;

    let row = conn.query_optional("SELECT title FROM job WHERE id=$1", &[ValueRef::Integer(1)])?;
    assert_eq!(row.unwrap().get(0), Some(ValueRef::Text("example")));
    drop(conn);
    db.close()
}
```

## Verification

```sh
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
```

The [test guide](tests/README.md) explains the public API, recovery and PostgreSQL differential tests. Release performance is evaluated independently against SQLite and Turso using the [benchmark protocol](docs/reference/performance-acceptance.md), and remains under evaluation.

The default backend is redb. An optional `mmdb-prototype` feature enables a separate serializable, durable MMDB comparison backend. It is not yet a release storage decision. See the [storage decision](docs/decisions/0001-storage-engine.md) and the [diagnostic results](docs/research/performance-diagnostics.md).

Physical cold backup and verified restore are supported. A [versioned logical export and offline import](docs/reference/lifecycle.md#logical-export-and-offline-import) preserve typed rows, catalog identity and constraints across compatible backend implementations.

- [System design 0.2](docs/design.md)
- [Implementation architecture, control flow and milestones](docs/reference/README.md)
- [Independent implementation reviews](docs/research/implementation-review.md)
- [Independent design reviews, decisions and experiments](docs/research/design-review.md)
- [Storage decision and the long-term MMDB option](docs/decisions/0001-storage-engine.md)
- [Storage evaluation and evidence](docs/research/storage-evaluation.md)
