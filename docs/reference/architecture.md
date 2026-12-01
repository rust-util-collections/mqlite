# Rust modules and ownership

The `mqlite` crate exposes a synchronous SQL interface. Applications share a `Database` handle and obtain a separate `Connection` for each caller. Clones of a handle share the same store. [Public exports](../../src/lib.rs) · [SQL call path](../design.md#2-modules-and-call-path)

## Module boundaries

| Module | Responsibility |
|---|---|
| [Database](../../src/database.rs) | Own the shared store, options and admission state. Register connections and coordinate close, backup, restore and maintenance. |
| [Session](../../src/session.rs) | Classify API calls, check prepared statement ownership and manage transaction guards, cursors and completion tags. |
| [SQL](../../src/sql/mod.rs) and [planner](../../src/plan/mod.rs) | Parse the supported syntax, bind names and types to the visible catalog, and select physical access paths. |
| [Executor](../../src/exec/mod.rs) and [catalog](../../src/catalog.rs) | Run operators and mutations, enforce constraints, and maintain table and index definitions inside the transaction. |
| [Transactions](../../src/txn/mod.rs) | Hold admission permits and storage views, track failed state and savepoints, and classify commit and rollback outcomes. |
| [MMDB storage](../../src/storage/mmdb_store.rs) | Own directory lifecycle, point and range access, conflict validation, grouped writes and publication of committed snapshots. |
| [Logical transfer](../../src/logical.rs) | Export a consistent snapshot and import a verified database in a fresh directory. |

## Calling conventions

```mermaid
flowchart TD
    DB["Database · shared handle"] -->|connect| C["Connection · one statement at a time"]
    C -->|prepare| P["PreparedStatement · owned by caller"]
    C -->|transaction| T["Transaction · borrows connection"]
    C -->|query| R["Rows · borrows its executor"]
    T -->|query| R
    R -->|next_row| V["RowRef · borrows current row"]
    V -->|to_owned| O["OwnedRow · can outlive cursor"]
```

A prepared statement belongs to its connection. It can also execute through a transaction on that connection. [Plan cache validity](query-engine.md#compilation-products-and-validity)

- A Rust transaction guard owns transaction termination.
- Use `tx.execute`, `tx.query` or `tx.prepare` while it borrows the connection.
- `commit(self)` and `rollback(self)` consume the guard. Dropping an unfinished guard aborts its work.
- SQL transaction control on a connection uses the same session state.

[Transaction states](../design.md#4-transactions-admission-and-errors)

## Ownership of query results

| Result source | What the cursor holds | When resources are released |
|---|---|---|
| Autocommit `SELECT` | Its own read transaction and cursor state | Exhaustion, `close()` or drop releases the snapshot. A later query can see newer commits. |
| `SELECT` in an explicit transaction | A borrow of the existing transaction, including a writer's private changes | Closing the cursor allows the next statement. The transaction keeps its view until it ends. |
| DML with `RETURNING` | Owned rows buffered within the statement budget | Explicit transactions deliver after the statement succeeds. Autocommit releases the writer after a successful commit and before the caller iterates. |

`Rows::next_row` lends a row for the current step. An application that needs the values across steps can copy selected values or call `to_owned()`. The compiler enforces the borrow when a caller advances the cursor, modifies its transaction or consumes the transaction to commit. [Compiling and compile-fail examples](../../tests/borrow_contracts.md)
