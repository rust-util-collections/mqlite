# mqlite system design

Design version 0.2 · 2026-11-27 · `ktmlm <hui.fan@mail.ru>`

mqlite provides local relational storage to Rust applications with multiple threads and connections in one process. PostgreSQL 18 is the reference for its supported SQL subset. Linux x86_64 on a local filesystem is the first acceptance platform. [Functional acceptance](research/functional-completion.md) · [Release verification](research/release-verification.md)

## 1. Goals and architecture decisions

The target workload combines primary-key lookups, short index scans and small transactions spanning multiple tables. A task claim, its event record and its index entries must commit together. A reader that already holds a snapshot can finish reading the previous state.

| Decision | Application consequence |
|---|---|
| Synchronous Rust API | Each connection executes one statement at a time. Other threads can use their own connections to the same database. |
| Shared SQL frontend and logical format | Binding, planning, relational constraints, savepoints and errors have the same application contract across backends. |
| redb 5.0.0 by default | A database is one file. Snapshot readers and one writer can be active together. A successful write waits for native `Immediate` commit. |
| Optional `mmdb-prototype` | A database is a directory. Optimistic writers can overlap, with read dependencies validated before durable publication. A rejected conflict can surface as `SerializationFailure`. |

Building with `mmdb-prototype` makes `Backend::MmdbPrototype` available. Select it through `DatabaseOptions::backend` when creating or opening the directory. The [storage decision](decisions/0001-storage-engine.md) sets the conditions for reconsidering the default, including writer contention, recovery cost and resource budgets.

## 2. Modules and call path

```mermaid
flowchart TD
    App["Rust application"] --> Session["Connection or transaction guard"]
    Session --> Parse["Parse SQL or reuse a prepared statement"]
    Parse --> Plan["Bind and plan against the transaction catalog"]
    Plan --> Exec["Execute reads, constraints and mutations"]
    Exec --> View["Transaction view over catalog, rows and indexes"]
    View --> Redb["redb file · native snapshots and one writer"]
    View --> Mmdb["Optional MMDB directory · optimistic writers"]
```

SQL text can be parsed before admission. Binding and every data-dependent operation use the executing transaction's view, including uncommitted changes from its earlier statements. [Module ownership](reference/architecture.md) · [Query paths](reference/query-engine.md)

## 3. Rust API and connection lifecycle

| Operation | Contract |
|---|---|
| `Database::create_new` / `Database::open` | Claim a fresh path exclusively or validate an existing database. Share the resulting handle and call `connect()` for each independent session. |
| `prepare` | Return an owned statement associated with its connection. Execution rechecks the parameter types and the visible catalog before using a cached plan. |
| `execute` / `query` | Pass SQL text or a prepared handle plus parameters. `execute` returns an affected count. `query` returns rows for reads and DML with `RETURNING`. An entry mismatch fails before mutation. |
| `query_optional` | Run a read-only query. Zero rows yield `None`, one row yields `Some(OwnedRow)` even for a NULL column, and a second row raises a cardinality error. |
| `transaction` / `with_transaction` | A guard borrows its connection until commit, rollback or drop. The closure runs once after admission. Returning an application error aborts its writes. |
| `Rows::next` | Borrow a row until the cursor advances. Use `to_owned()` to retain it. Exhausting, closing or dropping an autocommit read cursor releases its snapshot. An explicit transaction keeps its snapshot. |
| `Database::close` | Close the shared handle after all connections and active work drain. A live connection causes `InUse`. |

A write in a read-only transaction returns `25006`. DML with `RETURNING` buffers all output within the statement budget. In an explicit transaction it delivers rows after the statement succeeds. Autocommit delivers them after durable commit. [Rust example](../README.md#use-from-rust) · [Borrowing examples](../tests/borrow_contracts.md)

## 4. Transactions, admission and errors

On redb, `BEGIN READ ONLY` acquires a snapshot. `BEGIN` and `BEGIN READ WRITE` join the same writer queue as autocommit DDL and DML. A writer holds the slot until commit or abort, including time the application spends between statements. Readers bypass the queue. Eligible writers receive admission in FIFO order.

| Event | Outcome |
|---|---|
| `NoWait` finds the slot busy, or a deadline expires before grant | `Busy` (`55P03`). Cancellation before grant yields `Cancelled` (`57014`). The request has made no changes. |
| Ordinary statement error | Autocommit aborts the write. An explicit transaction enters Failed. Ordinary statements then return `25P02`. |
| `ROLLBACK TO s` | Restore rows, indexes and catalog entries to the most recent savepoint named `s`. Discard younger frames, retain `s` and resume the transaction. |
| `RELEASE s` | Merge the released frames into the enclosing one, retaining its earliest before-image per key. Repeated writes to a key in one frame need only one before-image. |
| `COMMIT` in Failed | Abort the transaction. SQL reports a rollback completion. The Rust commit API reports rollback to its caller. |
| Native commit outcome unknown | Return `CommitUnknown` (`40003`). After reopening, reconcile the unique request ID written with the business change before deciding whether to retry. |

Use `Error::kind()` and the optional `sqlstate()` to distinguish failed admission, a known rollback and an unknown commit. Return `Error::application(message)` from a closure for a business rejection. The default wait policy is `Wait`. A timeout bounds admission only. An application that loses a reply may still have committed. The SDK never replays the closure. [Admission sequence, state transitions and commit error mapping](reference/transactions.md) · [Crash receipts](reference/lifecycle.md#application-receipts-and-crash-recovery)

## 5. Physical layout and catalog

redb stores five fixed tables of byte strings. DDL changes the catalog and its associated data in the same transaction. The MMDB adapter maps the same logical key spaces into its native store.

| Table | Key | Value |
|---|---|---|
| `mq_meta` | Metadata key | Store identity, logical format version, required features, next object ID and catalog version |
| `mq_catalog` | Object kind plus normalized name or ID | Table and index mappings, column definitions, primary key and constraints |
| `mq_rows` | Table ID and primary-key tuple | Row layout version, NULL bitmap and column values |
| `mq_indexes` | Index ID, index tuple and primary-key tuple | Empty value. The suffix orders duplicate entries and identifies the row. |
| `mq_unique` | Unique index ID and tuple of non-NULL values | Primary key of the owning row. Entries with NULL remain in the ordinary query index. |

**Key encoding.** Object IDs are big-endian `u64`. Each non-NULL component starts with `00` and NULL with `01`. Flip the sign bit of signed integers before big-endian encoding. BOOL uses one payload byte. TEXT uses UTF-8 byte order and BYTEA uses raw byte order. Escape embedded zero bytes as `00 FF` and terminate variable-length components with `00 00`.

Scans use half-open bounds. To find a prefix's exclusive upper bound, increment its last byte below `FF` and discard the suffix. An all-`FF` prefix has no finite upper bound. Encode every equality-bound component, including variable-length terminators, before computing the bound. [Worked scan example](reference/query-engine.md#verify-a-limit-with-four-index-entries)

**Row encoding.** A big-endian `u32` layout version precedes the NULL bitmap in column order, least significant bit first. A set bit means NULL. The remaining values follow in column order. Integers use big-endian two's complement, BOOL uses 0 or 1, and TEXT/BYTEA use a big-endian `u32` length followed by the payload. [Codec and test vectors](../src/storage/codec.rs)

**Catalog identity.** Dropping and recreating a committed object assigns a fresh ID. A writer's private DDL and savepoint rollback can change bindings within a transaction. A read snapshot continues to resolve the catalog it opened. Database open validates the native and logical formats independently. [Lifecycle and format checks](reference/lifecycle.md)

## 6. SQL semantics and execution

The crate implements the following subset through its Rust API. PostgreSQL wire-protocol clients, SQLite file interchange, outer joins, CTEs and `ON CONFLICT DO UPDATE` are outside its scope.

| Area | Supported behavior |
|---|---|
| Types and names | BOOLEAN, INTEGER (32-bit), BIGINT (64-bit), TEXT, BYTEA and NULL. Positional `$1` parameters and supported `::` casts. Unquoted ASCII identifiers fold to lowercase. Quoted identifiers preserve case. |
| Schema | Transactional `CREATE TABLE`, `DROP TABLE` and `CREATE [UNIQUE] INDEX`. Each table requires an explicit single or composite primary key. Constraints include NOT NULL, UNIQUE, row-local CHECK and immediate foreign keys to another table's primary key with RESTRICT. |
| Reads | Projection, WHERE, INNER JOIN, ORDER BY, LIMIT/OFFSET, basic GROUP BY, HAVING, COUNT, SUM(INTEGER) and EXPLAIN. GROUP BY supports output positions and unambiguous aliases. COUNT and SUM(INTEGER) return BIGINT. For empty input COUNT yields 0 and SUM yields NULL. |
| Writes | INSERT, UPDATE, DELETE, RETURNING and targeted `ON CONFLICT (columns...) DO NOTHING`. The target must match a primary or unique key. A violation solely of another unique constraint returns `23505`. |
| Transactions | Autocommit, explicit read-only or read-write transactions, SERIALIZABLE, SAVEPOINT, ROLLBACK TO and RELEASE. Other requested isolation levels return `0A000`. |

WHERE keeps TRUE. CHECK rejects FALSE and accepts UNKNOWN. Primary keys require non-NULL components. Ordinary UNIQUE permits multiple NULL tuples. A NULL component of a composite foreign key skips the parent lookup under MATCH SIMPLE. ORDER BY defaults to NULLS LAST ascending and NULLS FIRST descending. Without ORDER BY the result order is unspecified. [SQL differential tests](../tests/postgres18.rs)

**Reading.** Full primary-key equality can read one row directly. A non-NULL unique lookup can find its owner through `mq_unique`. A covering scan can satisfy projection, filtering and ordering from an index alone. Count rows toward LIMIT after the applicable filters, joins, grouping and sorting. [Read path and operation counts](reference/query-engine.md#read-path)

**Writing.** Updates and deletes identify targets from the statement-start view and visit each target at most once. A same-value UPDATE counts its match. A primary-key move updates the row and every associated index entry. Foreign-key checks and index maintenance share the writer's transaction. [Write path](reference/query-engine.md#write-path)

## 7. Resources, recovery and backup

`DatabaseOptions` sets separate limits for native cache, statement working data and savepoint undo. The optional MMDB writer also bounds private mutation and dependency data. `Database::stats` exposes writer wait, hold and commit time and reader activity. `storage_stats` reports backend gauges. Measure process memory and peak file size separately. [Options and defaults](../src/storage/mod.rs)

Use a cold backup to restore the same native format at a fresh path. Use logical export/import to move a committed snapshot across backends. During migration, stop application writes before exporting and keep them stopped until the verified target takes over. [Backup publication, restore and logical stream format](reference/lifecycle.md)

## 8. Implementation and acceptance

M0 covers file and transaction lifecycle. M1 adds the first prepared SQL and cross-table write path. M2 adds the application query, constraint, savepoint and backup contracts. The [functional acceptance matrix](research/functional-completion.md#acceptance-matrix) maps each contract to its tests.

| Boundary case | Required observation |
|---|---|
| Two writers claim an empty range, reserve a unique key, or check whether another worker is on duty | The committed history admits a serial ordering. A rejected writer makes no partial change. |
| A child insert races a parent delete, or a unique index build finds duplicates | The committed state has no orphan rows or partially built index. |
| DDL and DML roll back to nested or duplicate savepoints | Rows, indexes and catalog agree at the target. Repeated rollback works. A partial undo failure cannot commit. |
| A cursor outlives a statement or a writer moves an indexed key | The reader keeps its snapshot. Each mutation target changes at most once and obsolete index entries disappear. |
| A request times out, a commit faults or a reply is lost | Distinguish admission failure, confirmed rollback and uncertain commit. Compare external receipts with recovered state. |

Verification compares indexed plans with a full scan in the same snapshot and shared SQL behavior with PostgreSQL 18 under C collation. Check sequences for total orders, multisets within ties, and multisets for unordered queries. Recovery tests reconcile external receipts with the catalog, rows and indexes after reopening. [Test guide](../tests/README.md) · [Recovery evidence](research/release-verification.md)

M3 requires a valid performance comparison with upstream SQLite and local Turso independently on each proposed release platform. The protocol defines the workloads, paired rounds, confidence bound and per-metric regression limits. Deployment-specific power-loss validation also remains open. [Performance acceptance](reference/performance-acceptance.md) · [Research records](research/README.md)
