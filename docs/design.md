# mqlite system design

mqlite provides local relational storage to Rust applications with multiple threads and connections in one process. PostgreSQL 18 is the reference for its supported SQL subset. The acceptance platform is Linux x86_64 on a local filesystem.

## 1. Goals and architecture

The target workload combines primary-key lookups, short index scans and small transactions spanning multiple tables. A task claim, its event record and its index entries must commit together. A reader that already holds a snapshot can finish reading the previous state.

| Component | Application consequence |
|---|---|
| Synchronous Rust API | Each connection executes one statement at a time. Other threads can use their own connections to the same database. |
| SQL frontend and logical format | The SQL layer owns binding, planning, constraints and savepoints. MMDB supplies snapshots, ordered keys and atomic writes. |
| MMDB storage engine | Each database occupies one MMDB directory. A transaction keeps its snapshot across commits by other connections. |

## 2. Modules and call path

```mermaid
flowchart TD
    App["Rust application"] --> Session["Connection or transaction guard"]
    Session --> Parse["Parse SQL or reuse a prepared statement"]
    Parse --> Plan["Bind and plan against the transaction catalog"]
    Plan --> Exec["Execute reads, constraints and mutations"]
    Exec --> View["Transaction view over catalog, rows and indexes"]
    View --> Mmdb["MMDB directory · optimistic writers"]
```

SQL text can be parsed before admission. Binding and every data-dependent operation use the executing transaction's view, including uncommitted changes from its earlier statements. [Module ownership](reference/architecture.md) · [Query paths](reference/query-engine.md)

## 3. Rust API and connection lifecycle

| Operation | Contract |
|---|---|
| `Database::create_new` / `Database::open` | Claim a fresh path exclusively or validate an existing database. Share the resulting handle and call `connect()` for each independent session. |
| `prepare` | Return an owned statement associated with its connection. Execution rechecks the parameter types and the visible catalog before using a cached plan. |
| `execute` / `query` | Pass SQL text or a prepared handle plus parameters. `execute` returns an affected count. `query` returns rows for reads and DML with `RETURNING`. An entry mismatch fails before mutation. |
| `table_names` | List the SQL table names visible to this connection or transaction, in UTF-8 byte order. |
| `query_optional` | Run a read-only query. Zero rows yield `None`, one row yields `Some(OwnedRow)` even for a NULL column, and a second row raises a cardinality error. |
| `transaction` / `with_transaction` | A guard borrows its connection until commit, rollback or drop. The closure runs once after admission. Returning an application error aborts its writes. |
| `Rows::next_row` | Borrow a row until the cursor advances. Use `to_owned()` to retain it. Exhausting, closing or dropping an autocommit read cursor releases its snapshot. An explicit transaction keeps its snapshot. |
| `Database::close` | Close the shared handle after all connections and active work drain. A live connection causes `InUse`. |

- A write in a read-only transaction returns `25006`.
- DML with `RETURNING` buffers all output within the statement budget.
- In an explicit transaction, `RETURNING` delivers rows after the statement succeeds. Autocommit delivers them after durable commit.

[Rust example](../README.md#use-from-rust) · [Borrowing examples](../tests/borrow_contracts.md)

## 4. Transactions, admission and errors

Readers acquire an immutable committed root. Each writer sees a snapshot plus its private edits. At commit, the coordinator validates point reads, range reads and writes against intervening commits and earlier accepted group members. Conflicting transactions receive SQLSTATE 40001.

| Event | Outcome |
|---|---|
| Writer admission | A pre-cancelled request yields `Cancelled` (57014). A positive timeout that expires during admission yields `Busy` (55P03). Other active writers can be admitted concurrently. |
| Ordinary statement error | Autocommit aborts the write. An explicit transaction enters Failed. Ordinary statements then return `25P02`. |
| `ROLLBACK TO s` | Restore rows, indexes and catalog entries to the most recent savepoint named `s`. Discard younger frames, retain `s` and resume the transaction. |
| `RELEASE s` | Merge the released frames into the enclosing one, retaining its earliest before-image per key. Repeated writes to a key in one frame need only one before-image. |
| `COMMIT` in Failed | Abort the transaction. SQL reports a rollback completion. The Rust commit API reports rollback to its caller. |
| Native commit outcome unknown | Return `CommitUnknown` (`40003`). After reopening, reconcile the unique request ID written with the business change before deciding whether to retry. |

- Use `Error::kind()` and the optional `sqlstate()` to distinguish failed admission, a known rollback and an unknown commit.
- Return `Error::application(message)` from a closure for a business rejection.
- The default wait policy is `Wait`; a timeout bounds admission only.
- An application that loses a reply may still have committed. The SDK never replays the closure.

[Admission sequence, state transitions and commit error mapping](reference/transactions.md) · [Crash receipts](reference/lifecycle.md#application-receipts-and-crash-recovery)

## 5. Physical layout and catalog

DDL updates the catalog, rows and indexes atomically. Dropping and recreating a committed object assigns a fresh ID. Each transaction resolves names against its own catalog, including its private DDL and savepoint changes. [Physical storage format](reference/storage-format.md) · [Open and restore checks](reference/lifecycle.md)

## 6. SQL semantics and execution

The [SQL manual](sql.md) gives statement syntax and examples for the subset available through the Rust API. PostgreSQL wire-protocol clients, SQLite file interchange, outer joins and CTEs are outside its scope.

| Area | Supported behavior |
|---|---|
| Types and names | BOOLEAN, INTEGER (32-bit), BIGINT (64-bit), TEXT, BYTEA and NULL. Positional `$1` parameters and supported `::` casts. Unquoted ASCII identifiers fold to lowercase. Quoted identifiers preserve case; identifiers must be non-empty and free of NUL bytes. |
| Schema | Transactional `CREATE TABLE`, `DROP TABLE` and `CREATE [UNIQUE] INDEX`. Each table requires an explicit single or composite primary key. Constraints include NOT NULL, UNIQUE, row-local CHECK and immediate foreign keys to another table's primary key with RESTRICT. |
| Reads | Projection, WHERE, INNER JOIN, ORDER BY, LIMIT/OFFSET, basic GROUP BY, HAVING, COUNT, SUM(INTEGER), integer MIN/MAX and EXPLAIN. Scalar expressions include COALESCE and literal or parameter IN lists. GROUP BY supports output positions and unambiguous aliases. COUNT and SUM(INTEGER) return BIGINT. For empty input COUNT yields 0 and SUM, MIN and MAX yield NULL. |
| Writes | INSERT, UPDATE, DELETE, RETURNING and targeted `ON CONFLICT (columns...) DO NOTHING` or `DO UPDATE SET`. The target must match a primary or unique key. A violation solely of another unique constraint returns `23505`. |
| Transactions | Autocommit, explicit read-only or read-write transactions, SERIALIZABLE, SAVEPOINT, ROLLBACK TO and RELEASE. Other requested isolation levels return `0A000`. |

- **Filtering and constraints.** WHERE keeps TRUE. CHECK rejects FALSE and accepts UNKNOWN. Primary keys require non-NULL components. Ordinary UNIQUE permits multiple NULL tuples.
- **Foreign keys.** A NULL component of a composite foreign key skips the parent lookup under MATCH SIMPLE.
- **Ordering.** ORDER BY defaults to NULLS LAST ascending and NULLS FIRST descending. Without ORDER BY the result order is unspecified.

[SQL differential tests](../tests/postgres18.rs)

- Updates and deletes visit each target in the statement-start view at most once.
- A same-value UPDATE counts its match.
- Moving a primary key also updates its index entries.

[Read and write paths](reference/query-engine.md)

## 7. Resources, recovery and backup

Plan for at least 1 GiB of memory per database. The default cache budget is 1 GiB.

- `DatabaseOptions::cache_size` accepts any positive value and partitions it across native block caches, write buffers, logical read and catalog caches, and conflict history.
- Partitions have floors: each native block-cache tier keeps at least 512 KiB, the write buffer and conflict history keep at least 1 MiB, and the catalog budget keeps at least 64 KiB.
- The logical read cache accounts for at least 8 KiB of fixed metadata, so `storage_stats().logical_cache_bytes` never reports less, and a smaller requested budget reserves more than its nominal size.
- `DatabaseOptions` separately limits statement working data and savepoint undo. Execution charges concurrently live lookup keys and range bounds (including both the logical key and its one-byte-prefixed native MMDB key across point reads, misses, unique/conflict probes, foreign-key probes, index builds and point updates), decoded input rows, grouping keys, pending groups, sort keys and buffered output against the statement limit. When a cold point read cannot fit a second copy for the logical read cache beside those live keys, it pins the row natively from the snapshot.
- A streaming cursor owns its parameter values, and `query_optional` retains its first projected row while probing for a second. Both are charged beside each candidate before it is decoded or filtered.
- Reused scan input buffers release the previous decoded candidate before validating or decoding the next row or index entry, and index-side residual probes clear decoded index columns before fetching the base row.
- A join sizes each source's decode allowance from the accumulated outer rows, live hash tables and caller-owned state rather than from an equal share of the statement limit; a lazy hash build charges its partial table before decoding the next candidate and drops it for a nested-loop replay when the next hash entry or skipped candidate no longer fits beside the partial table even though the decoded row alone still fits; a completed table held by a deeper source is released before decoding or probing when the next outer candidate or probe key needs its budget, and before the first match a completed table at the current source also drops to a nested-loop replay when the probe key or cloned match cannot fit beside it, while hash state above the current source stays charged. The statement is rejected only when the candidate cannot fit beside the hash state that stays live.
- A buffered sort releases its input stream—including any retained join hash state and probe key—before charging the destination result-row headers while the sorted output is still owned; moved value storage is counted once.
- A short-range scan reserves its output slots for the whole scan and charges them beside every candidate, including candidates an index-side residual rejects.
- Streaming cursors clear the previously projected row on reentry; sort and projection scratch is cleared before the next pull where applicable, and single-source exhaustion clears the decoded row.
- A streaming aggregate can retain a decoded boundary row while the previous group is projected, until the next pull folds it into its group and releases the buffer.
- The MMDB writer also bounds private mutation and dependency data.
- `Database::stats` exposes writer wait, hold and commit time and reader activity. `storage_stats` reports backend gauges.
- Measure process memory and peak file size separately.

[Options and defaults](../src/storage/mod.rs)

Use a cold backup to restore the native directory format at a fresh path. Use logical export/import to rebuild a fresh database from one committed snapshot. [Backup publication, restore and logical stream format](reference/lifecycle.md)
