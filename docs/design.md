# mqlite system design

Design version 0.3 · 2026-11-29 · `ktmlm <hui.fan@mail.ru>`

mqlite provides local relational storage to Rust applications with multiple threads and connections in one process. PostgreSQL 18 is the reference for its supported SQL subset. Linux x86_64 on a local filesystem is the first acceptance platform. [Functional acceptance](research/functional-completion.md) · [Release verification](research/release-verification.md)

## 1. Goals and architecture decisions

The target workload combines primary-key lookups, short index scans and small transactions spanning multiple tables. A task claim, its event record and its index entries must commit together. A reader that already holds a snapshot can finish reading the previous state.

| Decision | Application consequence |
|---|---|
| Synchronous Rust API | Each connection executes one statement at a time. Other threads can use their own connections to the same database. |
| SQL frontend and logical format | The SQL layer owns binding, planning, constraints and savepoints. MMDB supplies snapshots, ordered keys and atomic writes. |
| MMDB storage engine | Each database occupies a directory managed by published MMDB 6.0.7. Optimistic writers overlap and validate reads and writes before a fused `WalSync` batch and snapshot capture. Conflicts return `SerializationFailure`. |

The [storage decision](decisions/0001-storage-engine.md) describes the SQL/storage boundary.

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
| `query_optional` | Run a read-only query. Zero rows yield `None`, one row yields `Some(OwnedRow)` even for a NULL column, and a second row raises a cardinality error. |
| `transaction` / `with_transaction` | A guard borrows its connection until commit, rollback or drop. The closure runs once after admission. Returning an application error aborts its writes. |
| `Rows::next` | Borrow a row until the cursor advances. Use `to_owned()` to retain it. Exhausting, closing or dropping an autocommit read cursor releases its snapshot. An explicit transaction keeps its snapshot. |
| `Database::close` | Close the shared handle after all connections and active work drain. A live connection causes `InUse`. |

A write in a read-only transaction returns `25006`. DML with `RETURNING` buffers all output within the statement budget. In an explicit transaction it delivers rows after the statement succeeds. Autocommit delivers them after durable commit. [Rust example](../README.md#use-from-rust) · [Borrowing examples](../tests/borrow_contracts.md)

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

Use `Error::kind()` and the optional `sqlstate()` to distinguish failed admission, a known rollback and an unknown commit. Return `Error::application(message)` from a closure for a business rejection. The default wait policy is `Wait`. A timeout bounds admission only. An application that loses a reply may still have committed. The SDK never replays the closure. [Admission sequence, state transitions and commit error mapping](reference/transactions.md) · [Crash receipts](reference/lifecycle.md#application-receipts-and-crash-recovery)

## 5. Physical layout and catalog

MMDB stores four active logical key spaces in one ordered keyspace (`FORMAT_VERSION = 2`). A one-byte prefix identifies each space, and native SST prefix filters extract the 9-byte `[table_prefix: 1B][object_id: 8B]` prefix for `Rows` and `Indexes`. DDL updates catalog and data atomically.

| Key space and prefix byte | Key suffix | Value |
|---|---|---|
| Meta (`00`) | Metadata key | Store identity, format version (`2`), required features, next object ID and catalog version |
| Catalog (`01`) | Object kind plus normalized name or ID | Table and index mappings, column definitions, primary key and constraints |
| Rows (`02`) | Table ID and primary-key tuple | Optional compact NULL bitmap, constant-offset fixed fields, variable end-offsets and payloads |
| Indexes (`03`) | Secondary index ID and index tuple (plus primary-key suffix for non-unique or NULL-containing entries) | Encoded primary-key tuple for non-NULL unique entries; empty value otherwise |

**Key encoding.** Object IDs are big-endian `u64`. Columns declared `NOT NULL` (including all primary-key columns) omit the nullability tag; nullable columns start with `00` when non-NULL and `01` when NULL. Signed integers flip the sign bit before big-endian encoding. BOOL uses one payload byte. TEXT uses UTF-8 byte order and BYTEA uses raw byte order, escaping embedded zero bytes as `00 FF` and terminating variable-length components with `00 00`. Because nullable non-NULL keys carry `00` and NULL carries `01`, non-NULL unique keys (`[index_id][idx_cols] -> [pk_cols]`) and NULL-containing unique keys (`[index_id][idx_cols][pk_cols] -> b""`) are strictly disjoint within `Indexes` while preserving SQL ordering.

Scans use half-open bounds. To find a prefix's exclusive upper bound, increment its last byte below `FF` and discard the suffix. An all-`FF` prefix has no finite upper bound. Encode every equality-bound component, including variable-length terminators, before computing the bound. [Worked scan example](reference/query-engine.md#verify-a-limit-with-four-index-entries)

**Row encoding.** Format version 2 omits per-row version headers and uses a precomputed per-table `RowLayout`. Tables without nullable columns omit the NULL bitmap; otherwise a bitmap of `ceil(nullable_count / 8)` bytes precedes the column data in nullable-column order, least significant bit first. Fixed-width columns (`BOOLEAN` 1B, `INTEGER` 4B little-endian, `BIGINT` 8B little-endian) occupy constant byte offsets, followed by `u32` little-endian end-offsets and contiguous payloads for variable-width (`TEXT`, `BYTEA`) columns. Validated cached rows support `O(projection)` random-access field projection, column-masked scan decoding (`ColumnMask`) and in-place fixed-column patching. [Codec and test vectors](../src/storage/codec.rs)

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

**Reading.** Full primary-key equality can read one row directly. A non-NULL unique lookup resolves its owning primary key directly from the unified `Indexes` entry payload. A covering scan can satisfy projection, filtering and ordering from an index alone, while uncovered scans decode only columns referenced by predicates, joins or projections. Count rows toward LIMIT after the applicable filters, joins, grouping and sorting. [Read path and operation counts](reference/query-engine.md#read-path)

**Writing.** Updates and deletes identify targets from the statement-start view and visit each target at most once. A same-value UPDATE counts its match. A primary-key move updates the row and every associated index entry. Foreign-key checks and index maintenance share the writer's transaction. [Write path](reference/query-engine.md#write-path)

## 7. Resources, recovery and backup

`DatabaseOptions` sets separate limits for native cache, statement working data and savepoint undo. The MMDB writer also bounds private mutation and dependency data. `Database::stats` exposes writer wait, hold and commit time and reader activity. `storage_stats` reports backend gauges. Measure process memory and peak file size separately. [Options and defaults](../src/storage/mod.rs)

Use a cold backup to restore the native directory format at a fresh path. Use logical export/import to rebuild a fresh database from one committed snapshot. During migration, stop application writes before exporting and keep them stopped until the verified target takes over. [Backup publication, restore and logical stream format](reference/lifecycle.md)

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

mqlite targets databases with a memory budget of at least 1 GiB. Performance comparisons give each engine one third of the host’s total physical RAM and access to all cores without CPU pinning. Each round reports throughput and end-to-end p99 for representative SQL workloads against SQLite and Turso separately. Finish the report before starting another round. Deployment-specific power-loss verification remains open. [Performance comparison](reference/performance-acceptance.md)
