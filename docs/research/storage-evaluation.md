# Storage engine evaluation

> Historical MMDB design study. The [storage decision](../decisions/0001-storage-engine.md) and [system design](../design.md) describe the shipped engine and API. Sections 3 and 4 record the API and layout proposed during the study.

## 2. Candidate engines and experiments

### MMDB and VSDB

The published crates and their recorded source revisions establish the dependency chain `vsdb 19.0.4 -> vsdb_core 19.0.4 -> mmdb 6.0.5`. VSDB adds persistent Rust collections, ordered maps, namespaces, shards, and version trees. The relevant relational design question is the scope over which a caller can control a snapshot, write batch, and durability fence. [VSDB release](https://crates.io/crates/vsdb/19.0.4), [dependency declarations](https://github.com/rust-util-collections/vsdb/blob/dd0a9ab97f778420dba86bdb9645db5197a6edae/Cargo.toml), and [VSDB storage architecture](https://github.com/rust-util-collections/vsdb/blob/dd0a9ab97f778420dba86bdb9645db5197a6edae/docs/architecture.md)

| SQL requirement | Direct MMDB access | VSDB |
|---|---|---|
| Commit two tables and one index | A batch may include arbitrary logical prefixes in one DB. | One map supports synchronous batches. Raw maps on the same engine and shard support colocated batches. Each shard has its own WAL. The colocated API rejects a write spanning shards. |
| Repeat a query in one transaction | One `ArcSnapshot` covers point and range reads throughout the DB. | A map's `read_view()` fixes its state. Independently acquired views can capture different sequence numbers. Database-wide views require deliberate layout and acquisition rules. |
| Acknowledge durable writes | Explicit `WalSync` confirms durability for a successful batch. | A single map has `commit_sync()`. A colocated write can be followed by a shard WAL fence. A namespace fence synchronizes shards individually. |
| Integration and resource use | One directory and engine. The SQL layer controls key prefixes and resource settings. | A process-wide universe contains namespaces, each managing multiple engines. The default namespace configures 16 shards and a 2 GiB budget. RSS requires separate measurement. |
| Additional product value | Snapshots, WAL, compaction, atomic batches, and ordered scans all serve the SQL workload directly. | VerMap can serve products that need Git-like branches, historical commits, or tree snapshots. SQL transactions still require their own concurrency design. |

One workable VSDB design would put the entire database in a single `MapxRaw`, assign internal table and index prefixes, and commit a single-map batch. This retains atomicity but leaves key encoding, the SQL catalog, and transaction validation to mqlite. VerMap publishes working-root edits and historical commits at separate points. Mapping the historical commit directly to SQL `COMMIT` would give other handles incorrect visibility. Direct MMDB access simplified the transaction boundary. Relative throughput under the same SQL workload had yet to be measured. [VSDB batches, cross-prefix writes, and fences](https://github.com/rust-util-collections/vsdb/blob/dd0a9ab97f778420dba86bdb9645db5197a6edae/docs/storage.md) and [VerMap working tree and history](https://github.com/rust-util-collections/vsdb/blob/dd0a9ab97f778420dba86bdb9645db5197a6edae/strata/docs/versioned.md)

### Observed behavior

On Linux x86_64, two threads each acquired an MMDB snapshot and finished reading before meeting at a barrier and issuing writes. Every batch used `WalSync`. All ten repetitions produced the outcomes below. The measurements exercise the released KV engine. [Reproducible MMDB probe](mmdb_probe.rs)

| Experiment | Result | Implication for the proposed SQL layer |
|---|---|---|
| Each thread reads and writes a different key | Both batches succeeded and both keys survived. | Independent short transactions should be able to overlap and both commit under the OCC proposal. |
| Both increment the same counter | Both read 0 and successfully wrote 1. Final value was 1. | Detect lost updates in read-modify-write operations. |
| Two on-call workers each see both on duty and leave | Both batches succeeded. Nobody remained on duty. | Validate other rows on which a decision depended to prevent write skew. |
| Both observe an empty range and insert different keys into it | Both keys were present afterward. | Track scanned ranges, including empty ones. |
| One batch inserts a primary row and an index entry | Neither key appeared in the old snapshot. Both appeared after commit in a new view. | Store table and index updates within one physical commit. |
| An external process kills the writer after acknowledged batches and opens the database in a fresh process | All nine expected keys survived in each of ten rounds. | The test covers process termination after acknowledgement. Power failure, interruption during writes, and media errors require separate tests. |

The matching VSDB release source also passed all three cases in `cargo test --locked --offline -p vsdb_core --test colocated`. The tests cover snapshots before and after same-shard writes across prefixes, rejection of cross-shard and cross-namespace requests with both sides intact, and recovery in a new process after a same-shard write, fence, and process exit. [Upstream colocated tests](https://github.com/rust-util-collections/vsdb/blob/dd0a9ab97f778420dba86bdb9645db5197a6edae/core/tests/colocated.rs)

### Lessons from existing systems

| Project | Verified behavior | Design implication at the time |
|---|---|---|
| SQLite | WAL permits concurrent readers and one writer. With SQLite 3.53.4, WAL + FULL, two connections read different primary keys. A updated and committed, and B's attempt to update another key from its old snapshot returned `SQLITE_BUSY_SNAPSHOT` (517). | Baseline for packaging, size, and single-writer latency. The OCC design would test that these disjoint updates can both commit. [Isolation](https://sqlite.org/isolation.html) and [WAL](https://sqlite.org/wal.html) |
| Turso | The experimental PostgreSQL frontend translates a PG syntax tree to the shared execution core and supports the PG wire protocol. Its concurrent transaction documentation describes snapshot isolation, and its PG feature matrix lists Serializable coverage. | The closest existing system. Borrow separation of frontend and executor, a public feature matrix, and concurrency tests. Demonstrate differentiation through serializability, the Rust embedded interface, and footprint. [Pinned source](https://github.com/tursodatabase/turso/tree/cb9b44ae15143c4f55a74ec55c7f5b455c37e7cf), [PG feature matrix](https://github.com/tursodatabase/turso/blob/cb9b44ae15143c4f55a74ec55c7f5b455c37e7cf/postgres/COMPAT.md), and [transaction manual](https://github.com/tursodatabase/turso/blob/cb9b44ae15143c4f55a74ec55c7f5b455c37e7cf/docs/manual.md) |
| PostgreSQL | Default Read Committed takes a new snapshot per statement. Serializable can require transaction retries. | Use PostgreSQL 18 as the reference for the shared SQL subset. State the chosen Serializable default explicitly and use differential tests. [Isolation levels](https://www.postgresql.org/docs/18/transaction-iso.html) |
| FoundationDB | Logical read and write conflict ranges track transaction dependencies in an ordered KV store. | Adapt point, empty-range, and scan validation to a single process. Use MMDB's existing WAL. [Conflict ranges](https://apple.github.io/foundationdb/developer-guide.html#conflict-ranges) |

## 3. Transaction semantics proposed for applications

- **Atomicity.** One autocommit statement or an explicit multistatement transaction can span tables, indexes, and supported DDL. All effects commit together or roll back. Savepoints undo part of the transaction.
- **Consistency.** The database enforces supported types and constraints. A successful transaction preserves the validity of reads on which the application based its updates.
- **Isolation.** Serializable by default. A transaction reads the most recently published state at `BEGIN`, plus its own completed edits. A transaction started after another connection has received commit success must see that commit. In the OCC design, writers execute independently and serialize at publication. A reader can serialize at snapshot acquisition.
- **Durability.** MMDB `WalSync` must complete successfully before acknowledgement, subject to the filesystem and device honoring synchronization. An interruption after data is written and before the response can leave the caller uncertain. Payments and task claims can store a unique business request ID and the result together, then look them up after reopen.

The proposed synchronous Rust API included `Database::open(path, options)`, `db.connect()`, `conn.prepare(sql)`, `conn.transaction()`, and `tx.commit()`. Database handles could be cloned across threads. Each connection owned its session, with mutable borrows enforcing one statement at a time. Connections would share the engine, coordinator, and cache without requiring an async runtime. Streaming read cursors would pin a snapshot until closed or dropped. Dropping an active transaction before submission would roll it back. Once handed to the committer, a timeout or cancelled wait could leave the outcome unknown.

An ordinary SQL execution error inside an explicit transaction would enter a failed state, recoverable by `ROLLBACK` or a rollback to an existing savepoint. In the OCC proposal a validation conflict would end the transaction with `40001`, requiring retry from `BEGIN`. Constraint violations distinguish `23505` for uniqueness and `23503` for a foreign key. Unsupported syntax returns `0A000`. An autocommit write must wait for durability before reporting success, buffering bounded `RETURNING` rows if required. Explicit-transaction results remain subject to rollback. Errors also distinguish rejected operations, unknown commit outcomes, and corruption. Retrying can rerun application code, so the caller controls effects outside the transaction. [PostgreSQL error codes](https://www.postgresql.org/docs/18/errcodes-appendix.html)

## 4. Proposed MMDB architecture and layout

```mermaid
flowchart TD
    A["Rust application connections"] --> B["PG-style parsing and binding"]
    B --> C["Typed relational plan and row executor"]
    C --> D["Transaction snapshot, read ranges and private writes"]
    D -->|Point and range reads| E["Published MMDB snapshot"]
    D -->|Commit request| F["Ordered conflict validation"]
    F -->|One WalSync batch| G["Catalog, rows and indexes in one mmdb::DB"]
    G -->|Publish after sync| E
```

Physical keys would use a category byte, fixed-width object ID, and order-preserving tuple. Readable labels below stand for binary prefixes.

| Key | Value or purpose |
|---|---|
| `meta/format`, `meta/head` | Format version, required feature bits, last durable SQL commit number. Engine-owned metadata. |
| `catalog/name/<name>`, `catalog/table/<id>`, `catalog/index/<id>` | Names, columns, constraints, indexes, and schema version. A rename preserves the ID. A new object gets a new ID. |
| `row/<table_id>/<primary_key>` | Row layout version, NULL bitmap, and typed payload interpreted by column ID or layout version. The key supports primary-key order scans. |
| `index/<index_id>/<indexed_tuple>/<primary_key>` | Ordered secondary entry. The suffix supports duplicates and lookup of the base row. |
| `unique/<index_id>/<non_null_tuple>` | Primary key for uniqueness checks and conflict validation. A regular UNIQUE permits repeated tuples containing NULL. Those still get ordinary secondary entries for queries. |

Signed fixed-width integers flip their sign bit before big-endian encoding. Variable-length strings and bytes use an escaped terminator to preserve order and tuple boundaries. A leading length would change SQL ordering. Property tests should cover NULL, type, direction, and prefix upper bounds. Values may evolve independently. Key ordering remains fixed for a format version. The first release would require an explicit primary key with all components non-null. Application-supplied keys avoid a database-wide auto-increment hotspot. Object IDs are transactionally allocated and survive renames. Dropping and recreating an object with the same name gives it a new ID.

An update reads the old row and table descriptor, derives old and new index entries and unique keys, and commits them with the row. The global `meta/head` counter is internal publication metadata. Including it in every business transaction's conflict set would make unrelated tables contend. For SQL range deletion, enumerate rows and maintain their indexes before applying point deletes. A range tombstone over the table alone would leave related entries behind.

## 5. Proposed MMDB concurrency control and commit protocol

The study proposed serializable optimistic concurrency control (OCC) with MMDB snapshots. At commit, compare all reads and intended writes with changes committed since the starting snapshot. This allows disjoint primary-key work within one table and protects decisions based on an empty range.

### Begin, read, and savepoint

1. A shared `Published` object holds a SQL commit number paired with a whole-DB `ArcSnapshot`. Begin copies the pair. A potential writer registers its starting number in the same short critical section used for conflict-history reclamation. `BEGIN READ ONLY` needs no validation-history registration. Ordinary `BEGIN` registers immediately because it can later write.
2. The private ordered write set maps a key to `Put(value)` or `Delete`. Point reads consult it before the fixed snapshot. A range read merges the snapshot iterator with private changes, shadows old values, suppresses deleted keys, and returns each key once. Propagate iterator errors, for example with `step_next()?`. MMDB 6.0.5 `DB::iter_with_batch` captures the current state at the call, which would violate the fixed interstatement snapshot if used directly. [Scan implementation](https://github.com/rust-util-collections/mmdb/blob/bbfd67e314a799f48863be8ad5bf6819d17f22e8/src/db.rs) and [snapshot implementation](https://github.com/rust-util-collections/mmdb/blob/bbfd67e314a799f48863be8ad5bf6819d17f22e8/src/db/snapshot.rs)
3. Track every point and range `R` that can affect a result. Point equality includes misses. An index scan includes the complete search range, its gaps, and any base-row lookups. A full scan covers the whole table's row prefix. Initially use conservative ranges for `LIMIT`, aggregation, JOIN, and residual filters, accepting false conflicts. Every new access path must define its read dependencies.
4. Select modification targets from the statement's starting view, then change the private write set. Updating a scanned index must affect each target row at most once. A savepoint records the undo position for writes and catalog edits. Rollback restores those edits but can conservatively retain observed reads, including values the application might already have used. Later statements see earlier successful edits in the same transaction.

### Commit, publish, and recover

1. Let only the committer call MMDB mutation APIs. For a candidate with start number `s` and final logical write set `W`, check the write set `H` of every transaction committed after `s`. Reject the whole candidate with `40001` if `H` intersects `R` or `W`. The initial policy may reject conflicting blind writes. Track old and new index keys and deletions with consistent half-open interval comparisons.
2. On validation success, assign a SQL commit number. Encode rows, indexes, catalog changes, and `meta/head` in one `WriteBatch`. Call `DB::write_with_options(&WriteOptions::default().with_durability(DurabilityMode::WalSync), batch)`. MMDB assigns physical sequence numbers per operation, so one SQL commit can span multiple numbers.
3. After the successful write, acquire a new `ArcSnapshot`. In a short critical section append conflict history, replace `Published`, and unregister the completing writer. Acknowledge afterward. New readers can still take the previous published snapshot during synchronization. All reads, including catalog binding, use a transaction view. Never fetch a snapshot and its SQL commit number independently from mutable locations.
4. If synchronization fails after data may have reached storage, stop accepting transactions, return an unknown outcome to affected callers, and reopen. Pressure refusal that clearly happened before sequence assignment can be treated as rejection. MMDB reconstructs the state from `CURRENT`, MANIFEST, valid SSTs, and WAL. mqlite reads its format, catalog, and `meta/head` from that recovered view. Initialize the marker, format, and catalog of a new database in one synchronous batch. Reject initialization over existing data that lacks an mqlite marker. In-flight transactions end when the process dies, so in-memory conflict history restarts empty. Report corruption in the middle of records and missing required files, preserving the evidence. [MMDB write order and failure boundaries](https://github.com/rust-util-collections/mmdb/blob/bbfd67e314a799f48863be8ad5bf6819d17f22e8/docs/architecture/writes.md) and [recovery protocol](https://github.com/rust-util-collections/mmdb/blob/bbfd67e314a799f48863be8ad5bf6819d17f22e8/docs/architecture/recovery.md)

**Correctness argument.** Order successful writers by publication. A candidate's observations are unchanged between its snapshot and the previously accepted state, so the candidate can run at the end of the serial schedule with the same result. This requires every read path to register all dependencies and every write path to go through the same committer. A read-only transaction can serialize when it takes its published snapshot. DDL, base-row lookups, uniqueness, foreign keys, empty ranges, and previously admitted transactions in the same group all need explicit tests.

**Reclamation and overload.** Retain the history needed by the oldest active potential writer. Coordinate deregistration with reclamation. When history or age limits are reached, terminate affected transactions or stop admitting new writers before truncating the evidence. Read-only snapshots do not need conflict history but keep older MMDB versions alive during compaction. Expose transaction age, history bytes, L0 file count, write stall duration, and oldest cursor age. Bound transaction writes, read ranges, query memory, and the commit queue. An overlarge read set may be widened to the entire table prefix. [MMDB compaction and snapshots](https://github.com/rust-util-collections/mmdb/blob/bbfd67e314a799f48863be8ad5bf6819d17f22e8/docs/architecture/compaction.md)

**Group commit.** Start with one synchronous batch per SQL transaction and measure sync latency. Submitting only one batch at a time denies the lower-level group commit implementation the opportunity to combine SQL requests. If sync dominates, dequeue a bounded group in SQL order. Validate each record against both published history and prior accepted transactions in the group. Combine successful transactions into one physical batch with individual SQL commit numbers. After synchronization publish one group-end snapshot and acknowledge each transaction. Check capacity before the WAL write. Keep each SQL transaction intact in a single visible batch. Grouping amortizes sync costs. Competing business decisions about the same hot row still conflict.

### Constraint, index, and DDL examples

| Concurrent activity | Dependencies and expected result |
|---|---|
| Different primary keys insert the same email | Both transactions look up and write the same unique guard, which omits the primary-key suffix. At most one concurrent transaction succeeds. A retry sees the duplicate and returns `23505`. |
| Insert a child while deleting its parent | Initially, foreign keys reference the parent primary key and require a child index starting with the FK columns. Child insertion reads the parent key. Parent deletion scans its entire child-index prefix, including a possible empty result. No ordering may leave an orphan. |
| Both see no reservation in a period and insert different primary keys | Both register the same index range and insert into it. At least one receives `40001`. A retry sees the accepted reservation. |
| Build an index while another transaction updates the table | The builder reads the full table row range and writes the index and descriptor. DML reads that descriptor and writes rows. Whichever commits second validates those dependencies. Large builds can be scheduled in a maintenance window. |
| Execute a cached plan while another connection drops and recreates the table under the same name | Recheck the stable object ID and schema version in the current transaction. An old reader can finish with its snapshot. A stale write plan must rebind or fail. |

## 6. Scope of the proposed PostgreSQL-style dialect

The proposed frontend uses Rust `sqlparser` and `PostgreSqlDialect`. The binder checks supported AST forms, names, parameters, and types and emits an engine-owned typed relational plan. The parser checks syntax. Document the accepted forms, semantics, and tests for each feature. A row iterator executor would initially cover primary-key lookup, ordered index scan, base-row lookup, filter, projection, and index nested-loop JOIN. Consider primary-key equality, unique equality, leftmost index prefix, then full scan. `EXPLAIN` should describe the access path and source of any cardinality estimate. Bound sorting and aggregation memory. Return a resource error on overflow until external sorting is available. [sqlparser syntax and semantics](https://github.com/apache/datafusion-sqlparser-rs#syntax-vs-semantics)

| Stage | Capabilities |
|---|---|
| First vertical slice | `CREATE TABLE` with explicit primary key, BOOLEAN, INTEGER, BIGINT, TEXT, BYTEA, positional parameters such as `$1`, explicit `::` casts, primary-key and range SELECT, INSERT/UPDATE/DELETE, autocommit, BEGIN/COMMIT/ROLLBACK. |
| First application trial | Transactional `CREATE INDEX` and `DROP TABLE`, composite keys, ordinary and unique indexes, NOT NULL, CHECK, immediate FK RESTRICT, savepoints, RETURNING, `ON CONFLICT (unique_columns) DO NOTHING`, INNER JOIN, ORDER BY, LIMIT, COUNT/SUM, and basic GROUP BY. |
| Demand-led additions | `ON CONFLICT DO UPDATE`, online index build, more ALTER forms, NUMERIC, temporal types, JSONB, window functions, cascading or deferred foreign keys. PG wire compatibility, ORM catalog emulation, and server deployment merit separate decisions. |

Use strict types, with 32-bit INTEGER, 64-bit BIGINT, and errors on arithmetic overflow. Compare UTF-8 text in byte order. Fold unquoted ASCII identifiers to lowercase and preserve double-quoted case. WHERE keeps only TRUE. CHECK accepts UNKNOWN. Regular UNIQUE allows repeated tuples containing NULL, while every primary-key component is non-null. Ascending order defaults to NULLS LAST and descending to NULLS FIRST. Results without ORDER BY have no order guarantee. Reject unsupported casts, isolation levels, and syntax. Use PostgreSQL 18, C collation, and UTC for compatibility checks. [Constraints and NULL](https://www.postgresql.org/docs/18/ddl-constraints.html), [ordering](https://www.postgresql.org/docs/18/queries-order.html), and [INSERT and ON CONFLICT](https://www.postgresql.org/docs/18/sql-insert.html)

A queue worker could claim a task with two prepared DML statements on one connection. Bind the task ID and worker ID in the first statement, then the event ID, task ID, and worker ID in the second. Continue to the INSERT only if UPDATE returns exactly one row. Otherwise roll back.

```sql
BEGIN;

UPDATE task
   SET status = 'running', worker_id = $2
 WHERE id = $1 AND status = 'ready'
 RETURNING id;

INSERT INTO claim_event (id, task_id, worker_id)
VALUES ($1, $2, $3);

COMMIT;
```

Two writers that see the same claimable task validate against earlier accepted writes. A conflicting transaction can retry on 40001. A unique event ID lets the application reconcile a lost commit response.

## 7. Footprint, operations, and format evolution

- **Resource profile.** MMDB 6.0.5 defaults to a 64 MiB write buffer, at most four immutable memtables, and 64 MiB per evictable cache store, in addition to background workers, reader-pinned blocks, and SQL memory. Try a 4 MiB write buffer, one or two immutables, and 4 MiB per cache store alongside the defaults. Record idle and loaded RSS, file descriptor count, and thread count. Distinguish configured capacity from actual use. [MMDB defaults](https://github.com/rust-util-collections/mmdb/blob/bbfd67e314a799f48863be8ad5bf6819d17f22e8/docs/usage.md)
- **Processes.** Open a database once and clone the handle for connections. Unix writable open takes an exclusive file lock. Independent tools can open a closed database or a consistent backup. After the initial Linux target, verify locks, directory persistence, and recovery individually on macOS and Windows. The application needs write access to the local database directory. [MMDB opening and locking](https://github.com/rust-util-collections/mmdb/blob/bbfd67e314a799f48863be8ad5bf6819d17f22e8/docs/usage.md)
- **Backup.** For a cold backup, stop admitting connections, drain transactions and cursors, check that `close()` succeeds, and keep the database closed while copying its full directory. Restore into a new path and verify format, row counts, indexes, foreign keys, and business checksums before serving it. A live logical backup can read one published snapshot into a new directory and publish a completion marker last. Copying live files individually can mix generations during compaction. [Files and recovery dependencies](https://github.com/rust-util-collections/mmdb/blob/bbfd67e314a799f48863be8ad5bf6819d17f22e8/docs/architecture/recovery.md)
- **Format and upgrades.** Track mqlite key, row, and catalog versions separately from the MMDB physical format. Retain old-format samples for reopen tests. Use versioned decoders for compatible changes. Changes to sort rules or physical keys require exporting to a new database, checking it, and switching the path while keeping the source for rollback. Reject writes when required features or format versions are unknown. [MMDB migration constraints](https://github.com/rust-util-collections/mmdb/blob/bbfd67e314a799f48863be8ad5bf6819d17f22e8/docs/migration.md)

## 8. Historical milestones and acceptance criteria

The proposal concentrated initial work on transactions within one Rust library, starting with `storage`, `txn`, `catalog`, and `sql` modules.

| Milestone | Deliverable | Proposed gate |
|---|---|---|
| M0, serializable ordered KV | Fixed snapshot, private write set, point and range reads, reproducibly scheduled committer, synchronous batch, recovery. | Both disjoint writes commit. Two counter increments from a single old snapshot require a conflict and yield 2 after retry. Write skew and empty-range decisions cannot both commit. Acknowledged writes survive reopen. |
| M1, relational path | Order-preserving codec, catalog, primary key, basic SQL, Rust API, and failed-transaction state. | Transfers conserve balances. Failed statements produce no partial committed data. SQL ordering matches binary key ordering. Shared queries pass differential testing against PG. |
| M2, application trial | Indexes, constraints, savepoints, RETURNING, JOIN, resource limits, cold backup/restore, and EXPLAIN. | A concurrent index build and DML leave a complete index. Validate base rows and index entries in both directions, absence of orphans, forward progress during a long read, and independent restore. |
| M3, performance and release | Load and crash testing, performance report, and format compatibility matrix. | Publish only results for tested platforms and workloads. Use lock waits, conflicts, fsync time, and compaction costs to decide whether to implement group commit, finer validation, or storage tuning. |

### Correctness and fault testing

1. Use a simple serial in-memory model. For small concurrent histories enumerate serial orders consistent with real-time precedence. Compare return values, errors, and final states. Exercise empty reads, delete/reinsert, duplicate unique keys, secondary-key changes, savepoint rollback, stale plans, a reader beginning at publication, and registration racing with history trimming.
2. Fix clocks, random seeds, thread barriers, and injection points. Interrupt before and after WAL append, sync, publication, and reply, and during flush and MANIFEST installation. Record observed acknowledgements outside the tested process. After recovery every acknowledged operation must be present. An unacknowledged transaction can be wholly present or wholly absent. Reopening repeatedly must be idempotent.
3. Test disk full, short writes, sync failure, tail truncation, and missing required files in isolated directories or a fault simulator. Distinguish a killed process, simulated loss of unsynchronized data, and physical power failure. Middle-record corruption should report an error. A valid torn tail can recover its valid prefix. Verify indexes and constraints after each recovery. [SQLite testing](https://www.sqlite.org/testing.html) and [MMDB crash-recovery tests](https://github.com/rust-util-collections/mmdb/blob/bbfd67e314a799f48863be8ad5bf6819d17f22e8/tests/crash_recovery.rs)
4. Use expected-result SQL cases and PostgreSQL 18 differential tests. Compare multisets without ORDER BY and sequences for deterministic explicit ordering. Document the different default isolation, and compare allowed histories with both sides explicitly using Serializable. Conservative validation can cause extra retries. [sqllogictest-rs](https://github.com/risinglightdb/sqllogictest-rs)

### Measuring embedded OLTP

Compare mqlite, SQLite WAL + FULL, and local Turso on the same machine, filesystem, and synchronization guarantees. Benchmark native MMDB batches separately to locate SQL and validation overhead. Fix SQL, indexes, batch size, application results, and statement preparation strategy. Record engine versions, actual isolation, retry policy, and filesystem/device cache settings. Report Turso snapshot-isolation results separately when they provide different guarantees.

An initial common configuration proposed one million rows, approximately 256 B of payload per row, one primary and one secondary index, 30 seconds of warm-up, and at least 180 seconds of measurement per run. Exercise several compaction cycles at steady state and also run a workload larger than memory. For disjoint writes in SQLite record both `BEGIN` and `BEGIN IMMEDIATE`, use the better valid throughput strategy, and show the difference in waits and retries. Count acknowledged business transactions once and include retry time.

| Experiment | Workload | Metrics |
|---|---|---|
| Single-connection overhead | Empty database startup, prepared primary-key reads, synchronous one-row commit, 1/16/128 rows per transaction. | Startup, incremental release binary size, idle/peak RSS, time per acknowledged transaction, and fsync count. |
| Scaling with connections | 1/2/4/8/16 connections, disjoint-key updates, 95:5 and 50:50 read/write mixes, two-table transfers, hot and cold caches. | Successful business transactions/s, p50/p95/p99, time in the queue and validator, end-to-end latency including retries. |
| Hot keys and long reads | All writers update one key, skewed keys, concurrent scans, hold and release an old snapshot. | Conflict rate, starvation, growth of validation history, compaction or L0 stalls, reclamation after release. |
| Capacity and recovery | At least one dataset larger than memory, sustained updates, measure steady-state WAL/SST and crash reopen. | Write amplification, disk high-water mark, background compaction, recovery time, and post-recovery consistency. |

The early OCC prototype gate asked for zero logical conflicts across eight connections doing disjoint read-modify-write transactions when DDL and resource limits did not intervene. Its illustrative initial performance targets were eight-writer throughput of at least 1.5 times SQLite WAL + FULL and single-connection point-read p99 of at most twice the SQLite baseline. Retain dataset size, variation across at least five runs, retries, and timeouts. Attribute performance misses using the component metrics. Establish isolation and recovery correctness before publishing performance conclusions.

See the [current design](../design.md) and [release criteria](../reference/performance-acceptance.md) for the implemented contract.
