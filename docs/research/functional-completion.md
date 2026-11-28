# Functional implementation acceptance

Author: `ktmlm <hui.fan@mail.ru>`. Platform: Linux x86_64. Implemented and tested source checkpoint: `7107414`.

## Delivery order and scope

The implementation goal closes the M0-M2 functional contract in [system design 0.2](../design.md), together with the applicable software fault, logical-format, and recovery checks from M3. Comparative performance tuning and formal release performance measurement follow in a separate phase after functional review. This changes the order of work, not the performance requirement or its acceptance thresholds. No release is claimed.

Redb 5.0.0 remains the default native backend. The optional `mmdb-prototype` feature uses the published MMDB 6.0.5 crate and exercises the same supported SQL and Rust contracts with serializable optimistic writes. Unpublished native performance experiments are preserved in separate local worktrees; they are not prerequisites for using the main implementation or an adopted production storage decision.

## Acceptance matrix

| Design area | Implemented behavior | Actual verification |
|---|---|---|
| M0 local file lifecycle | Exclusive creation, validated reopen, process-local shared handle and file identity, explicit close and maintenance admission | [Lifecycle](../../tests/lifecycle.rs), [native format and failure tests](../../src/storage/tests.rs), repeated backup/restore and recovery tests |
| M0 transaction admission | Fixed read snapshots, FIFO redb writer admission, NoWait, deadline and cancellation, automatic permit cleanup and fault shutdown | [Native admission](../../src/txn/tests.rs), [eight queued public SQL writers](../../tests/transactions.rs), [MMDB serializable coordinator](../../tests/mmdb_prototype.rs) |
| M1 public application interface | Owned per-connection prepared statements, parameterized execute/query/query_optional, lending cursor, Rust transaction guard, one-call closure, typed application rejection and distinct commit outcomes | [Transfer application workflow](../../tests/application_workflow.rs), [borrow compile tests](../../tests/borrow_contracts.md), [actual native sync failure through a public closure](../../src/storage/tests.rs) |
| M1 typed SQL and catalog | BOOLEAN, INTEGER, BIGINT, TEXT, BYTEA, NULL, positional parameters, typed casts, three-valued logic, transactional table and index descriptors, explicit object IDs and format versions | [Parser](../../src/sql/tests.rs), [encoding and format tests](../../src/storage/codec.rs), [query and type tests](../../tests/queries.rs), [actual PostgreSQL 18.1 differential](../../tests/postgres18.rs) |
| M2 relational constraints | Single/composite primary keys, nullable UNIQUE semantics, NOT NULL, deterministic row-local CHECK, immediate foreign keys to another table's primary key with RESTRICT, transactional index creation and dependency checks | [Constraints](../../tests/constraints.rs), [foreign-key and concurrent schema races](../../tests/mmdb_prototype.rs), [relational integrity verification](../../src/exec/verify.rs) |
| M2 SQL mutations | INSERT, UPDATE, DELETE, targeted ON CONFLICT DO NOTHING, bounded statement-start targets, RETURNING, index/guard changes only when needed | [Constraints and index changes](../../tests/constraints.rs), [transaction and RETURNING tests](../../tests/transactions.rs), [forced-scan differential](../../tests/access_paths.rs) |
| M2 reads and plans | Projection, filtering, point and range access, covering indexes, INNER JOIN, ordering and NULL placement, LIMIT/OFFSET, basic GROUP BY, COUNT, SUM(INTEGER), HAVING, EXPLAIN without mutation | [Query operators and EXPLAIN](../../tests/queries.rs), [unindexed execution reference](../../tests/access_paths.rs), [reference SQL](../../tests/postgres18.rs) |
| M2 transaction state and savepoints | SQL BEGIN/COMMIT/ROLLBACK, READ ONLY/READ WRITE and SERIALIZABLE, nested/duplicate savepoints, failed-state recovery, transactional DDL undo and private prepared-plan invalidation | [Transaction cases](../../tests/transactions.rs), [seeded savepoint reference](../../tests/savepoint_sequences.rs), [prepared DDL/savepoint cases](../../tests/queries.rs), [injected partial undo replay failure](../../src/session.rs) |
| M2 execution budgets and activity | Bounded materialized sorting/grouping, mutation targets, RETURNING and savepoint data; separate writer wait/hold/commit and DDL transaction statistics, reader age and connection identity | [Execution resource limits](../../tests/resource_limits.rs), [storage and DDL gauges](../../tests/storage_stats.rs), [snapshot and cursor lifetime tests](../../tests/transactions.rs) |
| M2 application-level serializability | Concurrent read-modify-write, consistent point/range predicates, old and fresh snapshots, all-or-none cross-table transfers and receipts | [Serial histories](../../tests/serial_histories.rs) check real-time-compatible serial orders for every acknowledged transaction; [application workflow](../../tests/application_workflow.rs) and [conflict tests](../../tests/mmdb_prototype.rs) |
| M2 backup and format transfer | Cold verified backup, no-replace restore, post-close source recovery, checkpoints/compaction, versioned export/import with allocator and typed-row preservation and index reconstruction | [Backup](../../tests/backup.rs), [actual interrupted publication and race tests](../../src/storage/tests.rs), [offline maintenance](../../tests/storage_stats.rs), [logical migration](../../tests/logical_migration.rs), [archived format fixture](../../tests/format_compatibility.rs) |
| M3 software fault and recovery evidence | Confirmed versus unknown commit classification, actual native sync/disk-write faults, externally recorded process-termination receipts, repeated reopen and preservation of prior successful data | [Recovery](../../tests/recovery.rs), [native redb tests](../../src/storage/tests.rs), [native MMDB WAL fault reproduction](native-mmdb-faults/README.md), [verification matrix](release-verification.md) |

## Verification results

All counts below are actual test runs on the source checkpoint above, not benchmark trials. The ordinary test suites exclude the one explicit external PostgreSQL process test, which was run separately with the official PostgreSQL 18.1 reference executable and C collation.

| Verification | Result |
|---|---:|
| Default redb build: `cargo test --locked --offline` | 89 passed, 1 explicitly ignored, 0 failed |
| All-feature build: `cargo test --locked --offline --all-features` | 111 passed, 1 explicitly ignored, 0 failed |
| Shared tests with `MQLITE_TEST_BACKEND=mmdb` and all features | 111 passed, 1 explicitly ignored, 0 failed |
| PostgreSQL 18.1 external differential, redb and MMDB selected | Both passed |
| Rust formatting (library and benchmark package), all-target/all-feature clippy, and rustdoc | Passed |
| Benchmark infrastructure tests, without a performance comparison | 9 Rust tests and 20 Python tests passed |

The final functional review filled actual contract gaps: an application rejection constructor, effective EXPLAIN bounds and result access descriptions, completion state on rejected admission, separate DDL writer metrics, actual closure commit-fault and partial undo tests, and the typed grouping/ordering/cast boundary cases. The latter were checked against PostgreSQL 18.1. [Independent review dispositions](implementation-review.md).

## Remaining scope and release work

The supported language is the specified embedded subset, not full PostgreSQL compatibility. PostgreSQL networking, distributed execution, additional numeric/date types, general ALTER TABLE and DROP INDEX, outer joins, subqueries/CTEs, arbitrary functions, deferrable constraints, and ON CONFLICT DO UPDATE are outside this first functional contract. Statement budgets account for owned logical working data and buffered results; they are not a process-wide allocator/RSS limit. Native cache and memory gauges are separate from deployment-level process measurement.

The software recovery checks do not constitute physical device power-loss validation. The target filesystem and device must honor the documented durability contract; actual hardware failure behavior remains a separate deployment validation item.

The next performance phase must use the reviewed functional code. Preserve prior [diagnostic evidence](performance-diagnostics.md), including the incomplete independent calibration and remaining tail gaps. Establish a valid independent calibration for all 60 scenarios and evaluate against upstream SQLite and local Turso independently, using the unchanged [M3 overall performance gate](../reference/performance-acceptance.md). Do not reinterpret the one-round diagnostic or any partial calibration as a release pass. The complete registered measurement and release resource report remain outstanding.
