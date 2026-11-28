# Rust modules and ownership

The `mqlite` crate exposes a synchronous SQL interface. Applications share a `Database` handle and obtain a separate `Connection` for each caller. Backend selection happens at database creation or open. [Public exports](../../src/lib.rs) · [SQL call path](../design.md#2-modules-and-call-path)

## Module boundaries

| Module | Responsibility |
|---|---|
| [Database](../../src/database.rs) | Own the shared store, options and admission state. Register connections and coordinate close, backup, restore and maintenance. |
| [Session](../../src/session.rs) | Classify API calls, check prepared statement ownership and manage transaction guards, cursors and completion tags. |
| [SQL](../../src/sql/mod.rs) and [planner](../../src/plan/mod.rs) | Parse the supported syntax, bind names and types to the visible catalog, and select physical access paths. |
| [Executor](../../src/exec/mod.rs) and [catalog](../../src/catalog.rs) | Run operators and mutations, enforce constraints, and maintain table and index definitions inside the transaction. |
| [Transactions](../../src/txn/mod.rs) | Hold admission permits and storage views, track failed state and savepoints, and classify commit and rollback outcomes. |
| [Storage](../../src/storage/dispatch.rs) | Dispatch point reads, ranges, writes and lifecycle operations to redb or the optional MMDB adapter. Keep native handles behind this boundary. |
| [Logical transfer](../../src/logical.rs) | Export a consistent snapshot and import a verified database using the selected backend. |

## Calling conventions

```mermaid
flowchart TD
    DB["Database · shared handle"] -->|connect| C["Connection · one statement at a time"]
    C -->|prepare| P["PreparedStatement · owned by caller"]
    C -->|transaction| T["Transaction · borrows connection"]
    C -->|query| R["Rows · borrows its executor"]
    T -->|query| R
    R -->|next| V["RowRef · borrows current row"]
    V -->|to_owned| O["OwnedRow · can outlive cursor"]
```

A prepared statement retains the SQL, parsed statement and connection identity. Preparing it leaves the connection free. Pass the handle back to that connection or to a transaction on it. The cached plan is reusable when the parameter types and visible catalog generation match. Private schema changes bind against the transaction's own catalog. [Prepared statement implementation](../../src/session.rs)

A Rust transaction guard owns transaction termination. Use `tx.execute`, `tx.query` or `tx.prepare` while it borrows the connection. `commit(self)` and `rollback(self)` consume the guard. Dropping an unfinished guard aborts its work. SQL transaction control on a connection uses the same session state. [Transaction states](transactions.md#session-state-and-result-delivery)

## Ownership of query results

| Result source | What the cursor holds | When resources are released |
|---|---|---|
| Autocommit `SELECT` | Its own read transaction and cursor state | Exhaustion, `close()` or drop releases the snapshot. A later query can see newer commits. |
| `SELECT` in an explicit transaction | A borrow of the existing transaction, including a writer's private changes | Closing the cursor allows the next statement. The transaction keeps its view until it ends. |
| DML with `RETURNING` | Owned rows buffered within the statement budget | Explicit transactions deliver after the statement succeeds. Autocommit releases the writer after a successful commit and before the caller iterates. |

`Rows::next` lends a row for the current step. An application that needs the values across steps can copy selected values or call `to_owned()`. The compiler enforces the borrow when a caller advances the cursor, modifies its transaction or consumes the transaction to commit. [Compiling and compile-fail examples](../../tests/borrow_contracts.md)

At the storage boundary, redb read cursors can retain a snapshot range. A scan in a write transaction uses scoped native borrows and a continuation key. Resuming after the last examined key preserves forward or reverse order even when a batch contains only filtered rows. Joins track the two inputs separately. [Scan implementation](../../src/exec/scan.rs) · [redb range access](../../src/storage/redb_store.rs)
