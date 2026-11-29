# Execution, commit and storage structures

This branch implements SQL execution and transaction changes against the published MMDB 6.0.5 API. The companion native branch changes SST reads, replay and storage options. Either branch can be tested independently. The joint review identifies the specific operations that improved and the SQL behavior covered by regressions. [Joint findings](sql-mmdb-review.md) · [MMDB PR #4](https://github.com/rust-util-collections/mmdb/pull/4)

## SQL and transaction paths

| Operation | Design and contract |
|---|---|
| Primary-key projection and indexed update | Validate the entire encoded row before returning a point cursor. Keep selected variable-length data borrowed from the pinned row. An indexed update with a fixed primary key can update just the affected entries. [Row decoding](../../src/storage/codec.rs) · [Mutations](../../src/exec/mutate.rs) |
| Logical cache lookup | Sharded caches store point values and short covering ranges. Admission hints can miss, so the locked lookup checks the exact key and the snapshot epoch. Changed point keys are invalidated before new readers see a commit. [Read cache](../../src/storage/mmdb_cache.rs) |
| Writer range scan | Read through the transaction's private overlay, retaining a native iterator between steps. Track the full planned range as a dependency even when a limit stops iteration early. [Range cursor](../../src/storage/mmdb_store.rs) |
| Group commit and savepoints | Validate dependencies against newer retained history and earlier accepted group members. Keep the first before-image per physical key in each savepoint. Publish the complete SQL snapshot after the native durable write and before replying to writers. [Commit coordinator](../../src/storage/mmdb_store.rs) · [Savepoints](../../src/txn/savepoint.rs) |
| Joins and grouping | Build an inner hash table for qualifying equality joins, respecting NULL rules and the statement budget. Stream grouped rows only when the access path proves that equal group keys are contiguous. [Planner](../../src/plan/access.rs) · [Executor](../../src/exec/query.rs) |
| Uncovered index scans | Batch fixed-width primary lookups within the statement budget. Fetch variable-width base rows on demand so a caller stopping after one result does not pin a batch of unbounded values. Preserve index order and snapshot visibility. [Scan executor](../../src/exec/scan.rs) |

## Native storage decisions

The adapter sets an 8 KiB data block, restart interval four and a one-byte physical table prefix. An existing store records its prefix geometry. The published API remains the dependency for the SQL branch. Native opt-in writable geometry adoption and separate index-leaf admission can be verified with the companion branch. Default changes to prefix length, filter format or compaction geometry need evidence from a workload that exercises them. [Store configuration](../../src/storage/mmdb_store.rs) · [Cold point reads](mmdb-cold-point-read.md)

The branches also separate two WAL operations. Sequential replay can derive the position of each verified record from the bytes consumed. Durable write attribution concerns the foreground queue, append and sync. Changing seals, recycling WAL files or changing their recovery format would require separate attribution and a recovery design. [Durable write report](mmdb-durable-write-report.md)

## Measuring application impact

Use one third of physical host RAM per engine, with a minimum of 1 GiB. Give all engines access to all online CPUs. Choose one representative workload, run the engines in turn and complete its report before another round. Compare successful throughput and scheduled-arrival p99 separately against SQLite and Turso. Cache probes, retained bytes and syscall counts explain specific costs and can be checked independently of end-to-end timings. [Comparison protocol](../reference/performance-acceptance.md)

The original proposal records the design rationale for all twelve candidates, including deferred prefix filters, compaction tuning and WAL recycling. [Original design at the submitted revision](https://github.com/rust-util-collections/mqlite/blob/3c7efecfa640e4679fd98e587f968b7cfd3fddbe/docs/proposals/execution-structures.md)
