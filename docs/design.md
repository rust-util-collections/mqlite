# mqlite embedded SQL database design

| Field | Value |
|---|---|
| Document version | 0.2 |
| Status | Functional subset implemented and verified; comparative release performance remains pending. Redb is the default backend. |
| Author | `ktmlm <hui.fan@mail.ru>` |
| Date | 2026-11-27 |
| Scope | An embedded Rust library with multiple threads and connections in one application process |
| Implementation baseline | redb 5.0.0 on a local filesystem. Linux x86_64 is the first acceptance platform. |

The [engineering reference](reference/README.md) describes the proposed Rust modules, transaction sequence, query and mutation paths, file recovery, and deliverables for each milestone.

## 1. Goals and architecture decisions

mqlite provides PostgreSQL-style relational queries and ACID transactions to Rust applications that need local persistence. For example, one commit can update a task's status, record its claim, and maintain a unique index. Other connections can continue reading previously committed data while the write transaction is active.

| Decision | Implementation and observable behavior |
|---|---|
| One redb file per database | The application opens the database once. Connections share the database handle. Tables, indexes, and the catalog share an atomic commit boundary. |
| Native serializable redb transactions | A database supports multiple concurrent snapshot readers and one writer. While W1 is active, W2 waits even if it will update another table. Existing and newly started read-only transactions can read committed data. |
| `Immediate` durability | mqlite acknowledges a write only after the native transaction commits successfully. The filesystem and device must honor local synchronization guarantees. |
| SQL implemented in Rust | mqlite handles binding, type checking, relational constraints, execution, SQL savepoints, and errors. redb handles snapshots, page reclamation, whole-transaction commits, and crash recovery. |

The target workload consists of point lookups, short range scans, and small transactions spanning multiple tables. The first release implements the PostgreSQL 18 syntax, types, and behaviors listed below. The client interface is the Rust API, and the file format combines redb with mqlite's logical encodings. A native write transaction holds the database's write slot even while waiting for the application between statements. The API, monitoring, and performance tests account for that time. [Pinned redb design](https://github.com/cberner/redb/blob/0d53424a7e0a38b2665e4d41f40bb6372da953ad/docs/design.md) and [storage evaluation](research/storage-evaluation.md).

| Goal | Acceptance criterion |
|---|---|
| High performance | A prepared primary-key point lookup locates one row directly. Applications can explicitly batch writes into one durable commit. Overall SQL performance must beat upstream SQLite and local Turso separately, with only a few small individual regressions allowed. Record key accesses, successful business throughput, and end-to-end tail latency. |
| Concurrency | New readers can acquire snapshots while writers queue. Measure admission wait, slot hold time, and commit time separately. Attribute snapshots pinned by long-lived cursors to their connections. |
| Ease of use | Applications can execute parameterized SQL directly. A single Rust closure groups related writes, rolls back the group on a business error, and distinguishes admission failure from an unknown commit outcome. |

The project team fully owns MMDB. redb's native serializable transactions reduce the work needed for the first release. MMDB would give the team direct control over validation, group commit, compaction, and recovery. Stable SQL and Rust contracts, a logical format, and reusable transaction acceptance tests preserve that option. The decision record defines when to revisit the engine, which costs to compare, and how to migrate existing databases. [Storage engine decision and reassessment criteria](decisions/0001-storage-engine.md).

## 2. Modules and call path

```mermaid
flowchart TD
    A["Rust application with multiple connections"] --> B["Session, parameters, and transaction control"]
    B --> C["Parsing, binding, and type checking"]
    C --> D["Relational plan and row executor"]
    D --> E["Catalog, row, and index operations in the transaction"]
    E --> R["redb ReadTransaction"]
    E --> W["redb WriteTransaction"]
    R --> F["Shared database file"]
    W --> F
```

| Rust modules | Responsibilities |
|---|---|
| `database`, `session` | File creation and opening, shared handles, writer admission policy, connection state, parameters, results, and errors |
| `sql`, `plan` | Parse with `sqlparser::dialect::PostgreSqlDialect`, bind supported AST nodes against the feature set, and build typed plans |
| `exec` | Scan, filter, project, and join rows. Identify update targets and account for sort and aggregation memory. |
| `catalog`, `storage` | Manage objects and format versions, encode and decode order-preserving keys, and access the fixed redb tables through the current transaction. |
| `txn` | Map SQL boundaries to native transactions, track savepoints, undo records, and failed states, and report commit outcomes. |

Every data-dependent operation receives the current transaction view. This includes binding table definitions, checking unique keys, fetching base rows, and enforcing foreign keys. Parsing can happen earlier. At execution, the binding of a prepared statement must match the catalog visible to the transaction. A parsed statement must pass binding and feature checks before it can run. [sqlparser syntax and semantics](https://github.com/apache/datafusion-sqlparser-rs#syntax-vs-semantics).

## 3. Rust API and connection lifecycle

The following table defines the intended behavior. The Rust library implements these interfaces. The [test guide](../tests/README.md) identifies verification commands and acceptance cases.

| Interface | Contract |
|---|---|
| `Database::create_new(path, options)` / `Database::open(path, options)` | Exclusively create a new database or open an existing database, respectively. Return a handle shareable across threads. |
| `db.connect()` | Create an independent session. Connections to one database share the native handle and page cache, and separately own their transactions and prepared statements. |
| `conn.execute(sql_or_stmt, params)` / `conn.query(sql_or_stmt, params)` | Pass SQL and parameters directly for a one-off call. Use `conn.prepare(sql)` for reuse. Ordinary DML returns an affected-row count. Queries return typed results. Each connection executes one statement at a time. |
| `conn.transaction(mode)` | Start a read-only or read-write transaction and return a guard borrowing the connection. `commit(self)` and `rollback(self)` consume it. Dropping an uncommitted guard aborts the transaction. |
| `conn.query_optional(sql_or_stmt, params)` | Return `Option<OwnedRow>` for a read-only query. Zero rows gives `None`, and one row containing SQL NULL still gives `Some(row)`. On finding a second row, return a cardinality error and release the cursor. |
| `conn.with_transaction(mode, f)` | Open a native transaction and invoke a synchronous closure exactly once. Roll back if the closure returns an error or the transaction is failed. Return the business result only after successful execution and commit. Surface an unknown commit outcome as its own error. |
| `Rows<'a>` | A streaming SELECT exclusively borrows its executor. An autocommit SELECT holds its read snapshot. A cursor inside an explicit transaction borrows that transaction. Exhausting, closing, or dropping the cursor releases it. The explicit transaction keeps its snapshot to transaction end. DML RETURNING reads buffered results. |
| `db.close()` | Success means all connections, cursors, and transactions have drained and the native handle has closed. Return `InUse` while the database is in use. |

The first release provides a synchronous API. Rust transaction guards and SQL `BEGIN` use the same session state machine. Data statements run through the guard, which owns transaction termination. All writes with `RETURNING` buffer their rows within a memory limit. An explicit transaction delivers the rows after the entire statement succeeds. A later rollback can still undo the write. Autocommit also waits for the native durable commit before delivering results.

Dispatch according to the statement's actual access requirements. `execute` accepts statements with no result columns. `query` accepts SELECT and DML with RETURNING. An entry-point mismatch must fail before producing mutations. DML issued through `query` uses a write transaction. After an autocommit succeeds, its buffered rows can outlive the native transaction. `prepare` returns an owned, connection-specific handle with the statement text and reusable plan. Execution checks its owner and the current transaction's catalog version, and preparing it leaves the connection free for further operations.

Connections and explicit transactions offer the same `execute`, `query`, and `query_optional` operations. Queries exclusively borrow their executor. While a cursor from `tx.query(&mut self, ...)` remains in use, Rust's borrow rules prevent writes or commits through the same transaction. Streaming `rows.next()` returns `Result<Option<RowRef<'_>>>`. Variable-length columns can borrow the current row's storage. Call `to_owned()` to retain projected values across rows or transactions. This permits demand-driven decoding and borrowing TEXT/BYTEA. Sorts, expression evaluation, and RETURNING buffers charge the memory they actually own.

Applications that need an entire batch to succeed or fail together can prepare inputs first and acquire the write slot once. In this proposed API example, the application prepares `jobs` before the closure and performs only local database work inside it. The application chooses batch size. Independent autocommit calls retain separate commit boundaries.

```rust
let mut conn = db.connect()?;
let insert = conn.prepare("INSERT INTO job (id, title) VALUES ($1, $2)")?;
let inserted = conn.with_transaction(Mode::ReadWrite, |tx| {
    let mut count = 0;
    for (id, title) in &jobs {
        count += tx.execute(&insert, &[ValueRef::Integer(*id), ValueRef::Text(title.as_str())])?;
    }
    Ok(count)
})?;
```

The API returns `Result<T, mqlite::Error>`. Applications use `kind()` and the optional `sqlstate()` to distinguish contention, constraint violations, and unknown commit outcomes. `source()` exposes the underlying cause. `Error::application(message)` creates an application-level rejection without a SQLSTATE or engine fault; returning it from a transaction closure aborts all its writes, including successfully executed earlier statements. The SDK never automatically replays the closure after an execution or commit error. A caller can reschedule after a `Busy` known to precede admission, or reconcile a lost response using the business request ID.

## 4. Transactions, admission and errors

### 4.1 Acquiring a snapshot or a write slot

| SQL entry | Native operation | Visibility and waiting |
|---|---|---|
| Autocommit `SELECT`, `EXPLAIN` | `begin_read()` | One snapshot per statement. Its cursor can extend the snapshot lifetime. |
| `BEGIN READ ONLY` | `begin_read()` | All statements share the snapshot obtained at transaction start. A write returns `25006`. |
| `BEGIN`, `BEGIN READ WRITE` | Acquire admission through the database's write queue, then open the native write transaction | BEGIN succeeds only after admission. The transaction starts from the committed state at that point and sees its own earlier changes. |
| Autocommit DML or DDL | One `WriteTransaction` | Read data and catalog, validate, mutate, and commit durably within the same native transaction. |
| `COMMIT` / `ROLLBACK` | Commit or abort the native writer, or release the reader's snapshot | A read transaction started after a successful commit sees that commit. Previously acquired read snapshots retain their earlier state. |

The database uses redb's default `ExclusiveWriter` process mode. All explicit write transactions, autocommit DML, and DDL enter through one in-process admission point. An uncontended request takes the slot directly. Contending requests acquire it in enqueue order. Read transactions bypass this queue. redb supplies blocking and immediate acquisition, and mqlite supplies FIFO ordering and deadlines. [redb write transaction entry](https://github.com/cberner/redb/blob/0d53424a7e0a38b2665e4d41f40bb6372da953ad/src/db.rs#L1887-L1920) and [redb write slot](https://github.com/cberner/redb/blob/0d53424a7e0a38b2665e4d41f40bb6372da953ad/src/transaction_tracker.rs#L273-L345).

| Write admission policy | Behavior |
|---|---|
| `Wait` (default) | The first eligible request opens its native transaction. Return the slot after native commit, abort, or drop completes. |
| `NoWait` | If the slot is held or a waiter is already eligible, return `Busy` (`55P03`) and leave the connection idle. Respect previously queued waiters. |
| `Timeout(duration)` | Use a monotonic deadline. If it expires before grant, remove the request, notify its successor, and return `Busy` with the elapsed wait. An admission request can also carry a cancellation token. Cancellation before grant removes the request and returns `Cancelled` (`57014`). |

The queue mutex protects enqueue, grant, and removal. Notifications wake waiters. SQL execution, application code, redb calls, and durable commit all run outside this mutex. Resolve grant and expiry in the same critical section. The deadline covers only the wait for admission. Once native commit starts, timeout or cancellation of the caller's wait cannot establish that a rollback occurred. An RAII guard returns the slot and wakes successors on native open failure, early return, or unwind. When entering maintenance, shutdown, or a persistent storage fault, mark admission closed before waking waiters with the appropriate error.

For autocommit writes, parse, check placeholder shape, and perform reusable preparation before queuing. After acquiring the writer, validate table definitions, final parameter types, constraints, and target rows against that same transaction. An explicit read-write `BEGIN` reports success after acquiring write admission. Subsequent statements share its view.

### 4.2 Session states and commit outcomes

| State | Input or event | Result and next state |
|---|---|---|
| Idle | Begin or autocommit statement | Obtain the appropriate native transaction. Autocommit commits or aborts at statement end and returns to Idle. |
| Active, read-only or read-write | Successful SQL statement | Remain Active. A writer sees its own changes to rows, indexes, and catalog objects. |
| Active | Syntax, binding, constraint, resource, or execution error in an explicit transaction | Return the original error and enter Failed. Execution errors encountered later while advancing a cursor follow the same rule. |
| Failed | Ordinary statement or `RELEASE` | Return `25P02`. A full `ROLLBACK` returns to Idle. A successful `ROLLBACK TO` a valid savepoint returns to Active. |
| Failed | `COMMIT` | Abort the whole transaction. SQL reports the `ROLLBACK` completion tag. The Rust commit API reports that the transaction rolled back. |
| Active | Successful commit or rollback | Return to Idle. Ending a read-only transaction releases its snapshot. |
| Storage fault | Poisoned redb transaction, I/O error, or undo replay failure | Terminate the affected transaction. Disable and reopen a handle with a persistent storage error. Preserve the original cause. |

A successful write commits with `Durability::Immediate`. An operation explicitly rejected before commit, or a transaction confirmed aborted, can be reported as uncommitted. A commit-time I/O fault or interruption between commit and the application's receipt of its response can leave the caller uncertain. The SDK distinguishes this outcome from `Busy` and constraint failures and never automatically retries a business write that may have succeeded. An application can record a unique request ID in the same transaction as its changes and look it up after reopening. [redb transaction and error handling](https://github.com/cberner/redb/blob/0d53424a7e0a38b2665e4d41f40bb6372da953ad/src/transactions.rs) and [PostgreSQL error codes](https://www.postgresql.org/docs/18/errcodes-appendix.html).

In redb 5.0.0, `commit()` returning `TransactionPoisoned` confirms rollback of this transaction. Any persistent corruption that caused the poisoning still requires investigation. Treat other native commit errors as `CommitUnknown` (`40003`), suspend new writes, and close and reopen the database. When reconciling by request ID, handle both a complete commit and complete absence of the operation. [redb commit error contract](https://github.com/cberner/redb/blob/0d53424a7e0a38b2665e4d41f40bb6372da953ad/src/transactions.rs#L1647-L1659).

### 4.3 SQL savepoints

The SQL interface supports `SAVEPOINT s`, `ROLLBACK TO [SAVEPOINT] s`, and `RELEASE [SAVEPOINT] s`. redb 5.0.0 requires a clean native write transaction to create a savepoint. Even opening a user table can make savepoint creation return `InvalidSavepoint`. mqlite uses **transaction-local undo records for physical keys** so a SQL savepoint can be established between any two completed statements. [redb savepoint restrictions](https://docs.rs/redb/5.0.0/redb/struct.WriteTransaction.html#method.ephemeral_savepoint) and [PostgreSQL savepoints](https://www.postgresql.org/docs/18/sql-savepoint.html).

1. Each savepoint records the first before-image of each changed physical key and the order of first modification. Names may repeat. Lookup selects the most recent matching name. Read-only transactions may also set markers and recover from a statement error.
2. Before changing a key, check only the innermost savepoint. If the key has no entry there, reserve memory and save the physical table, key, and old value. Represent absence separately from an empty byte string. Repeated writes in the same frame reuse that entry. Cover rows, indexes, unique-key entries, catalog data, and object allocation metadata. A transaction without savepoints delegates full rollback to redb and takes no before-image copies.
3. `ROLLBACK TO` replays frames from the innermost through the target, restoring keys in reverse order of first modification within each frame. Replay bypasses SQL constraint execution and does not create fresh undo entries. Remove younger frames, retain and clear the target frame, and invalidate private catalog and plan caches. The same marker can be reused. An unknown name returns `3B001`.
4. `RELEASE` merges frames outward through the named frame. A parent takes a child's earliest before-image only if the parent lacks that key. A parent's earlier value always takes precedence. Releasing the outermost frame frees its memory. Account for keys, old values, lookup structures, and temporary merge space. On failure preserve complete rollback information, or abort the native transaction. A failed explicit transaction can resume ordinary work only after confirmed rollback or successful rollback to a savepoint.
5. The undo log exists for the active transaction. After a process crash redb discards all uncommitted changes. The application remains responsible for previously delivered results and external side effects. [ROLLBACK TO](https://www.postgresql.org/docs/18/sql-rollback-to.html) and [RELEASE SAVEPOINT](https://www.postgresql.org/docs/18/sql-release-savepoint.html).

A key changed 1,000 times within one frame must use one before-image. Compare random sequences of writes, deletions, duplicate names, releases, and repeated rollbacks with a full-snapshot reference after each step. [Savepoint model and reproduction instructions](research/savepoint_model.py).

## 5. Physical layout and catalog

Each mqlite file contains five fixed redb tables with byte-string keys and values. The logical catalog stores SQL table and index names. DDL updates the catalog and associated keys inside one native write transaction. Fixed physical tables allow the same savepoint mechanism to undo both DDL and DML.

| Physical table | Key | Value |
|---|---|---|
| `mq_meta` | Fixed metadata key | mqlite marker, logical format version, required feature bits, next object ID, catalog version |
| `mq_catalog` | Object kind and normalized name, or object kind and ID | Name-to-ID mapping, column definitions, primary key, constraints, and index descriptors |
| `mq_rows` | Table ID followed by the order-preserving primary-key tuple | Row layout version, NULL bitmap, and column values in layout order |
| `mq_indexes` | Index ID, order-preserving index tuple, and primary-key tuple | Empty in the first release. The primary-key suffix orders duplicate index values and identifies the base row. |
| `mq_unique` | Unique index ID and tuple of non-NULL values | Primary key of the unique entry. Tuples containing NULL under ordinary UNIQUE still appear in the query index. |

**Encoding.** Object IDs are fixed-width big-endian `u64` values. For primary keys and index components, flip the sign bit of a signed integer at its declared width, then encode it big-endian. A non-NULL component starts with tag `00` and a NULL component with `01`, so NULL sorts last in a forward scan. TEXT uses UTF-8 byte order and BYTEA uses raw byte order. Escape `00` in a variable-length component as `00 FF` and terminate the component with `00 00`. BOOL occupies one byte containing 0 or 1. Index scans use half-open intervals. An all-`FF` prefix has no finite upper bound.

A row starts with its big-endian `u32` layout version and a NULL bitmap in column order. Bits run from least to most significant within a byte, with 1 denoting NULL. Encode the remaining non-NULL columns in layout order. Integers use big-endian two's complement at their declared width, BOOL uses one byte, and TEXT/BYTEA use a big-endian `u32` byte length followed by the payload. Validate lengths and layout boundaries when decoding.

For a byte prefix `p`, find its last byte other than `FF`, increment it, and discard the bytes that follow. If no such byte exists, leave the upper end unbounded. The result serves as an **exclusive B+ tree comparison bound** and need not decode as a valid SQL key. Fully encode all equality-bound columns of a composite prefix, including variable-length terminators. Test NULLs, integer extremes, empty strings, BYTEA containing `00` or runs of `FF`, duplicates, and composite primary keys. Compare each ordered index result with a full scan, filter, and sort in the same transaction.

**Objects and caches.** An explicit primary key identifies each SQL row. Recreating an object after a committed drop assigns a fresh ID. Catalog versions advance in the DDL transaction. On execution, compare a prepared plan's object IDs and catalog version with the active transaction's catalog and rebind when necessary. Plans bound against uncommitted DDL remain private to that transaction. DDL, rollback to a savepoint, and transaction completion invalidate affected plans. This also handles reuse of catalog version values or unpublished object IDs after rollback. SQL object identity is independent of redb pages, tree roots, and file offsets.

**Opening and upgrading.** `create_new` reserves a new filename exclusively. In that new file, create the five physical tables and write the mqlite marker in a single `Immediate` transaction, then sync the parent directory before reporting success. Opening a file left incomplete by interrupted initialization produces a diagnosable error. `open` requires an existing file. Check the marker, required tables, key/value types, versions, and feature bits using a native read transaction. Opening a table in a write transaction can implicitly create it, so format inspection must use the read path. Handle redb physical versions and mqlite logical versions separately. For a migration that changes key ordering or introduces an incompatible layout, export to a new file, validate it, then switch. Retain the original for rollback. [redb table opening semantics](https://docs.rs/redb/5.0.0/redb/struct.WriteTransaction.html#method.open_table).

## 6. SQL semantics and execution

PostgreSQL 18 is the reference for the subset below. The first application-ready release must provide these features. Earlier milestones may provide smaller subsets. Full PG protocol support, system catalog emulation, distributed access, user-defined functions, and online index creation require separate future designs.

| Area | First-release contract |
|---|---|
| Types and parameters | BOOLEAN, signed 32-bit INTEGER, signed 64-bit BIGINT, TEXT, BYTEA, and NULL. Positional parameters use `$1`. Explicit `::` casts work for supported types. Report type mismatches and numeric overflow. |
| Names and ordering | Unquoted ASCII identifiers fold to lowercase. Double-quoted identifiers preserve case. ORDER BY selects an order. The default is NULLS LAST ascending and NULLS FIRST descending. Honor explicit NULL placement. Without ORDER BY the result order is unspecified. |
| DDL and constraints | Transactional CREATE TABLE, DROP TABLE, and CREATE [UNIQUE] INDEX. Require an explicit single-column or composite primary key. Support NOT NULL, UNIQUE, deterministic row-local CHECK, and immediate foreign keys referencing another table's primary key with RESTRICT. |
| Reads | SELECT, WHERE, projection, INNER JOIN, ORDER BY, LIMIT, basic GROUP BY (including output positions and aliases), COUNT, SUM(INTEGER), and EXPLAIN. COUNT and SUM(INTEGER) return BIGINT. On an empty input COUNT yields 0 and SUM yields NULL. |
| Writes | INSERT, UPDATE, DELETE, RETURNING, and `ON CONFLICT (columns...) DO NOTHING`. The conflict target must match a primary key or the column set of a unique index, including one created by a UNIQUE constraint. A violation solely of another unique constraint returns `23505`. |
| Transactions | Autocommit, BEGIN, READ ONLY / READ WRITE, COMMIT, ROLLBACK, and SQL savepoints. Accept explicit SERIALIZABLE. Other requested isolation levels return `0A000`. |

SQL uses three-valued logic. WHERE retains TRUE, and CHECK rejects FALSE and accepts UNKNOWN. All primary-key components must be non-NULL. By default UNIQUE allows multiple tuples containing NULL. Foreign keys use MATCH SIMPLE, so a NULL in any composite foreign-key component skips the parent lookup. The binder enumerates supported casts, functions, and implicit conversions. SUM(BIGINT) in PostgreSQL returns NUMERIC and is deferred until mqlite supports NUMERIC. [Constraint semantics](https://www.postgresql.org/docs/18/ddl-constraints.html), [ordering](https://www.postgresql.org/docs/18/queries-order.html), and [aggregate result types](https://www.postgresql.org/docs/18/functions-aggregate.html).

### 6.1 Point lookups and short range scans

| Query shape | Execution and acceptance |
|---|---|
| Equality on the full primary key | Encode one physical key using the current catalog and issue one `get` against `mq_rows`. Parameterized prepared plans reuse column metadata and the encoding buffer. Residual predicates and casts use the common expression executor. Eligible cases perform zero row-table range scans. |
| Equality on a full non-NULL unique key | Locate the primary key in `mq_unique`. Fetch the base row at most once if other columns are needed. An `IS NULL` predicate that can match multiple rows is ineligible for this lookup. |
| Secondary index range and covering queries | Recover available columns from the index tuple and primary-key suffix in `mq_indexes`. Use `IndexOnlyScan` with zero base-row visits when those values can supply the projection, residual predicates, and ordering losslessly. Otherwise fetch missing columns from the row in the same native transaction. The initial design uses the existing index format. [Index-only scans](https://www.postgresql.org/docs/18/indexes-index-only-scans.html) |
| `ORDER BY ... LIMIT n` | Establish effective order after fixing the leading equality prefix. Skip sorting only when the forward or reverse scan satisfies the comparison rules, direction, and NULL ordering. Count rows toward LIMIT after all applicable filters. Stop after n rows at a point where joins, grouping, or global sorting can no longer change the output. Otherwise execute the necessary operators. |

For example, an index on `(project_id, state, id)` can serve `SELECT id FROM task WHERE project_id = $1 AND state = $2 ORDER BY id LIMIT 20`. Compare the result with a forced full scan and assert zero row-table reads. Adding `owner_id = $3` when owner_id exists only in the row requires base-row filtering and may require visiting more than 20 index entries. EXPLAIN shows the table or index, covered columns, bounds, residual filter, sort, and stopping condition. Internal operation counters verify what actually executed.

The executor opens physical tables as needed. Operators using the same physical table inside one write transaction reuse a single open handle in an execution scope. Keep table and `Range` borrows within that scope. A point lookup obtains the fields needed for computation and releases its guard before mutation. Prefer an indexed nested-loop join where applicable. The other supported cases can use a regular nested loop.

### 6.2 Keeping write transactions short

A primary-key equality UPDATE or DELETE finds its target, reads old values, evaluates expressions, and checks constraints inside the native writer. For a general index-driven modification, first collect a bounded set of target primary keys and required old values from the statement-start view. Release scan borrows and then apply changes, touching each target row at most once. Follow the statement error rules in section 4 on resource exhaustion.

For each matching row, validate types and constraints and compute return values, then compare the affected indexes' **physical keys and values**. Delete an old entry or write a new one only when its representation changes. This also covers uniqueness guards and foreign-key helper indexes. An unchanged indexed value and unchanged primary key require zero index writes. Moving a primary key updates every index carrying its old value and checks parent/child references. An UPDATE whose encoded row is unchanged may skip the data write. Its matched-row count and RETURNING output still follow SQL semantics.

Inserting a child or changing its foreign key looks up the parent primary key. Deleting or updating a referenced parent key checks the corresponding child-index range. Ensure a suitable child index exists when adding the foreign key. Dropping a referenced parent table fails with a dependency error. Dropping an eligible table removes rows, index entries, uniqueness guards, and catalog records in one transaction. CREATE INDEX scans existing rows, checks uniqueness, and installs its catalog entry inside one write transaction. Failure rolls the build back. Report the duration it holds the write slot separately.

Two connections can claim a job using the following sequence. The application binds the two DML statements separately. Roll back if UPDATE returns zero rows. If it returns one row, record the claim and commit.

```sql
BEGIN;
UPDATE task SET owner_id = $2, state = 'running'
 WHERE id = $1 AND state = 'ready' RETURNING id;
INSERT INTO claim_event (id, task_id, owner_id) VALUES ($1, $2, $3);
COMMIT;
```

After the first writer commits, the queued second writer starts a native transaction, observes the claimed task, and gets zero rows from UPDATE. The claim event ID is a primary key that identifies the committed result if the caller loses the response.

## 7. Resources, recovery and backup

- **Memory and waiting.** Set the redb page cache budget explicitly at open. Limit per-statement sort space, aggregation, target rows, and RETURNING buffers, and per-transaction savepoint undo bytes. Expose writer wait time, hold time, commit time, age of the oldest read transaction, peak RSS, and file size. Long-lived readers delay reuse of old pages. Initial benchmarks compare 16 MiB and 64 MiB page-cache configurations. Measure the process's total memory separately.
- **Recovery.** Use native redb commits and recovery. After an unclean shutdown the default mode can verify pages and rebuild the allocator. Start with default repair, measure reopen time on large databases, and use the results to decide whether to adopt quick repair. Validate the logical format on reopening. Report corruption or incompatibility and preserve the source file. Report SIGKILL evidence separately from power-loss tests on the target filesystem. [redb commit and repair design](https://github.com/cberner/redb/blob/0d53424a7e0a38b2665e4d41f40bb6372da953ad/docs/design.md).
- **Cold backup.** Block new connections, transactions, and reopens using mqlite's lifecycle controls. An ordinary `close()` with active borrows returns `InUse` before calling the consuming native close. For cold backup, wait for connections, cursors, and transactions to drain and confirm native `close()` succeeded. Keep the source file quiescent, copy it to a fresh temporary target, record a checksum, sync the file, publish atomically, and sync its parent directory. A failed backup must preserve the previous valid backup.
- **Restore.** Restore to a new path. Open a working copy for verification with a writable handle and `set_check_integrity_on_open(true)`. Retain the backup itself. Check the mqlite catalog, row decoding, row/index consistency in both directions, uniqueness, and foreign keys. Make the restored path available only after verification. Offline compaction also requires draining transactions. Measure reclaimed space from the resulting file size. [redb integrity checks and maintenance](https://github.com/cberner/redb/blob/0d53424a7e0a38b2665e4d41f40bb6372da953ad/src/db.rs).

## 8. Implementation and acceptance

| Milestone | Deliverable | Release gate |
|---|---|---|
| M0 - File and transaction lifecycle | Database creation and format recognition, connections, read-only and read-write transactions, commit outcomes, and admission policies | Repeated creation of the same path fails. While writer A is paused, B's immediate write returns Busy and readers can acquire snapshots. After A commits, an old reader retains the old value and a new reader sees the new value. |
| M1 - SQL execution path | Catalog, order-preserving encoding, type binding, basic DDL and DML, point and range queries | Execute parameterized SQL through Rust. Two simultaneous increment requests each read and modify after admission, commit in succession, and produce a final value of 2. Cross-table transfers conserve the balance. If a failure aborts the transaction, both sides retain their original values. |
| M2 - First application-ready release | Indexes, constraints, savepoints, RETURNING, query operators, resource limits, and cold backup and restore | Pass the SQL cases below. Reopen a backup at a new path, perform physical and logical checks, and continue writing. |
| M3 - Release verification | Fault injection, compatibility fixtures, resource and performance reports | Confirmed transactions survive recovery. An unconfirmed transaction may be wholly present or wholly absent. Each release platform must pass both the SQLite and Turso overall performance comparisons, respect individual regression limits, and publish reproducible data. |

**Correctness.** Exercise the public SQL and Rust interfaces and compare the shared SQL subset with PostgreSQL 18. Fix the C collation and parameter types. Compare ordered sequences if sorting determines a unique order. For ties, compare multisets within each tied group or add a primary-key tiebreaker to the test. Compare multisets for queries without ORDER BY.

| Scenario | Required observation |
|---|---|
| Two inserts of the same unique key, two claims on an empty range, and two on-duty workers deciding whether to leave | The later writer sees the earlier commit. A duplicate yields `23505` or matches the specified DO NOTHING target. Business rules allow one reservation and leave at least one worker on duty. |
| Mid-statement SQL failure | Autocommit aborts the whole write. An explicit transaction enters Failed and rejects ordinary statements until rollback or successful rollback to a savepoint. |
| Nested or duplicate savepoint names and repeated edits of the same key | The most recent name wins. The target remains available for repeated rollback, and an outer marker remains available after RELEASE. Cover simultaneous undo of DDL, unique entries, and row data, undo budget exhaustion, and read transaction error recovery. |
| Updating an index while scanning, concurrent DDL, and prepared plans | Each matching row changes once. Old readers complete against their original catalog. A plan cannot access the wrong object after a drop and recreate under the same name or after savepoint rollback. |
| Child insert racing a parent delete, unique index build encountering duplicates | Every committed state is free of orphans. A failed unique index build leaves no visible index or catalog entry. |
| Interrupt before commit, during commit, before response, and after a successful response | Collect receipts outside the process and reconcile rows, indexes, and catalog entries after recovery. Repeated reopen is idempotent. Cover process termination, rejected writes, disk full, sync failure, and simulated power loss separately. |

**Additional gates for version 0.2**

| Scenario | Required observation |
|---|---|
| Eight writers arriving in a known order with immediate attempts, cancellations, and expiry | Eligible requests receive the slot in enqueue order. Immediate attempts cannot jump the queue. Cancelled and expired requests make zero writes, and the next valid waiter proceeds. A newly started reader can see the last committed state. |
| Cursor lifetime and transaction closures | Compile-fail cases prevent mutation or commit through an executor while its cursor remains in use. Dropping the cursor permits further writes. Explicit readers retain their original snapshot. A closure error aborts everything. With an injected commit error the closure still ran exactly once. |
| Point lookup, covering scan, and LIMIT after filtering | Key-access counts verify that a point lookup avoids a table scan, a covering query avoids base-row reads, and a non-covering predicate fetches rows correctly. Repeat in an old read snapshot and compare with the full-scan plan in that snapshot under SQL ordering rules. |
| Updating only non-indexed columns, same-value UPDATE, and a primary-key move | The first two avoid rewriting unchanged secondary and unique index entries. Check matched-row count, RETURNING, and constraints. A primary-key move removes every obsolete index entry. Rollback and ROLLBACK TO restore the original row and indexes. |
| Admission, hold, and commit timing | Use a monotonic clock to measure enqueue to grant, grant to release, and the native commit call. Commit duration is part of hold time. Distinguish success, failure before admission, confirmed rollback, and unknown commit. Track DDL and long read snapshots separately. |
| Savepoint before-image merging | Compare each step with a full-snapshot oracle after nested RELEASE and rollback to duplicate names. Inject exhaustion while reserving undo space and failures during replay. Partially restored changes cannot commit. |

**Performance.** Start with one million rows, approximately 256 B of payload per row, a primary key, and one secondary index. At 1/2/4/8/16 connections, test read-only, 95:5, and 50:50 read/write mixes, updates to the same and distinct keys, short transactions, long read cursors, and deliberate application pauses inside write transactions. Use upstream SQLite WAL + FULL and local Turso Database as separate SQL release baselines on the same host. Use raw redb Immediate to diagnose engine overhead. Report successful business transactions per second, end-to-end p50/p95/p99, write wait/hold/commit time, RSS, file growth, and recovery time. Release requires a demonstrated overall win against each baseline. Disclose each small individual regression. Freeze absolute application latency and memory budgets separately. [Overall performance acceptance rules](reference/performance-acceptance.md).

**Design-time evidence.** On Linux x86_64 the redb 5.0.0 probe exercised native single-writer admission, read snapshots, and native savepoint restrictions on ten fresh databases. After terminating the process, the committed row and index entry both recovered, and both uncommitted entries were absent. These native probes established the initial hypotheses rather than certifying the SQL engine. [Reproducible redb probe](research/redb_probe.rs) and [synchronous commit baseline](research/serial_kv_probe.rs).

The version 0.2 investigation also measured explicit batching with four writers and compared the optimized savepoint algorithm with a full-snapshot reference. [Independent reviews, decisions, and experiments](research/design-review.md).

**Current implementation evidence.** The M0-M2 SQL, transaction, and lifecycle implementation and shared acceptance tests are complete within the defined functional subset, alongside the optional serializable MMDB comparison path. See the [functional acceptance checklist](research/functional-completion.md) and [actual verification record](research/release-verification.md), including the PostgreSQL 18 differential, fault injection, format transfer and serial-history evidence. Comparative tuning and formal M3 performance measurement follow functional review; the short diagnostic results do not waive any release criterion.
