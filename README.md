# mqlite

mqlite is an embedded SQL database for Rust applications that share one local database across threads and connections. It uses a PostgreSQL-style SQL subset and redb native transactions.

Use English for source files, documentation and Git commit messages.

## Example

```rust
use mqlite::{Database, Mode, ValueRef};

fn example(path: &std::path::Path) -> mqlite::Result<()> {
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

## Application contract

- Share a `Database` handle across the process. Each thread or caller obtains its own `Connection`; a live row cursor exclusively borrows its session.
- Use owned prepared statements on the connection that prepared them. SQL parameters are positional `$1`, `$2`, and so on. Results expose borrowed typed values and can be copied to `OwnedRow` when required.
- The first SQL subset supports BOOLEAN, INTEGER, BIGINT, TEXT, BYTEA, NULL, primary and secondary indexes, row-local checks and immediate foreign keys, transactional DDL, CRUD, joins, grouping, ordering, LIMIT, RETURNING, and targeted DO NOTHING.
- Autocommit and explicit transactions use the same native durability boundary. The Rust transaction guard rolls back on drop. SQL controls and named savepoints are also supported. The application must reconcile `CommitUnknown` before deciding whether to retry a business write. The optional optimistic backend may return `SerializationFailure` for a known rejected transaction.
- Return `Err(mqlite::Error::application("business rejection"))` from a transaction closure to abort application-level work without inventing a database failure. The [account transfer workflow](tests/application_workflow.rs) demonstrates a conditional debit, credit, durable request receipt, and rollback after business rejection.
- Database initialization is explicit and never overwrites an existing path. A cold backup requires the connections and snapshots to drain. Verified restore and logical import always create fresh destinations.

This is a PostgreSQL-style embedded subset, not a PostgreSQL server or a SQLite-compatible file format. See the [SQL and transaction design](docs/design.md#6-sql-semantics-and-execution) and [lifecycle contract](docs/reference/lifecycle.md).

The default backend is redb. An optional `mmdb-prototype` feature enables a separate serializable, durable MMDB comparison backend. It is not yet a release storage decision. See the [storage decision](docs/decisions/0001-storage-engine.md) and the [diagnostic results](docs/research/performance-diagnostics.md).

Physical cold backup and verified restore are supported. A [versioned logical export and offline import](docs/reference/lifecycle.md#logical-export-and-offline-import) preserve typed rows, catalog identity and constraints across compatible backend implementations.

- [System design 0.2](docs/design.md)
- [Project review, fix and commit skills](AGENTS.md#project-skills)
- [Implementation architecture, control flow and milestones](docs/reference/README.md)
- [Independent implementation reviews](docs/research/implementation-review.md)
- [Completed functional implementation and acceptance checklist](docs/research/functional-completion.md)
- [Current verification and remaining release evidence](docs/research/release-verification.md)
- [Reproducible performance diagnostics](docs/research/performance-diagnostics.md)
- [Independent design reviews, decisions and experiments](docs/research/design-review.md)
- [Storage decision and the long-term MMDB option](docs/decisions/0001-storage-engine.md)
- [Storage evaluation and evidence](docs/research/storage-evaluation.md)
