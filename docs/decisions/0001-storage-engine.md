# ADR 0001 · Use redb as the default storage engine

Decision of 2026-11-27 · `ktmlm <hui.fan@mail.ru>`

Use redb 5.0.0 with native serializable transactions and `Immediate` durability for the first release. Keep MMDB 6.0.5 available as a comparison backend under `mmdb-prototype`. The project team owns MMDB and can change its concurrency protocol, file format and release schedule. Selecting it as the default requires the evidence below.

## Initial benefits and long-term costs

| Question | redb | MMDB |
|---|---|---|
| What does the storage engine provide? | One file, fixed snapshots, read-your-own-writes, cross-table atomic commits and rollback. | Ordered keys, snapshots and atomic write batches. The SQL adapter supplies private edits, dependency validation and visibility rules. |
| Where does contention appear? | A single writer holds the slot for the whole transaction, including application pauses. Long-lived readers delay page reuse. | Writers can execute concurrently. Validation and write ordering must preserve decisions based on individual keys and ranges, including empty ranges. |
| Who can change storage behavior? | Upstream maintains the engine. Cache, I/O and repair settings are configurable. Changing the writer protocol requires upstream changes or a maintained fork. | The team can tune WAL grouping, caches, key filters and compaction. It also owns the isolation proof, crash consistency, migration and long-term maintenance. |

The [original storage evaluation](../research/storage-evaluation.md) records the workload assumptions and probes. The native designs describe [redb snapshots and page reclamation](https://github.com/cberner/redb/blob/0d53424a7e0a38b2665e4d41f40bb6372da953ad/docs/design.md) and [MMDB group writes](https://github.com/rust-util-collections/mmdb/blob/bbfd67e314a799f48863be8ad5bf6819d17f22e8/docs/architecture/writes.md).

## When to reassess

1. An application needs writer B to commit unrelated data while writer A is paused between statements.
2. Repeated runs miss the latency or throughput budget because of writer wait or hold time. Measure application pauses, executor cost and sync time, then evaluate shorter transactions, indexing and explicit batching.
3. Memory, disk amplification, backup or recovery budgets require a storage change. Compare public redb tuning, a maintained fork and direct MMDB changes on the same workload and fault schedule.

A replacement must address the triggering workload with equivalent SQL behavior, isolation and durable acknowledgment. Compare successful business throughput, end-to-end p99, retries, peak RSS, peak disk usage and recovery time. Verify constraints, savepoints, empty-range conflicts, DDL, repeatable recovery, data migration and backup/restore on both paths. Each release platform must pass the [independent SQLite and Turso comparisons](../reference/performance-acceptance.md).

### Bounded MMDB comparison implementation

The prototype stores a database in a directory. Each writer maintains a private overlay and records read dependencies against a snapshot. Commit ordering validates against previously accepted writes, including earlier members of a group. The accepted group uses WalSync and publishes its new snapshot before replying. A conflicting writer receives SQLSTATE `40001`. An uncertain native write requires reopen and reconciliation. Overlay and dependency budgets are separate from savepoint undo space. [MMDB tests](../../tests/mmdb_prototype.rs) · [Independent review](../research/implementation-review.md#mmdb-serializable-comparison-backend)

Million-row diagnostics measured about 1,216 uncontended durable SQL requests/s for redb and more than 2,300 for the baselines. The tuned MMDB candidate reached about 2,314 in a neighboring run. Large point reads and some latency cells still need work. These measurements motivated further comparison. The formal release gate remains open. [Diagnostic results](../research/performance-diagnostics.md) · [Verification status](../research/release-verification.md)

## What the first release preserves

Applications use SQL types, logical object IDs, connections, transactions, cursors and typed errors. Engine-specific handles and page addresses stay inside the implementation. The logical catalog and row encoding are versioned independently of the native format.

Physical backups restore to a compatible backend. For a cross-engine migration, pause writes, export a single snapshot, rebuild and verify a fresh destination, then switch the application's write authority. Until the first destination write, the source is still current. After that point, returning to it requires a reverse migration or an explicit choice of recovery point. [Logical transfer contract](../reference/lifecycle.md#logical-export-and-offline-import) · [Cross-engine migration tests](../../tests/logical_migration.rs)
