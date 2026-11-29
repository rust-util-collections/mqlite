# MMDB scalar SST reads

A SQL primary-key lookup can reach MMDB after a logical row-cache miss. A native cache miss first locates the data block through the SST index. Published MMDB 6.0.7 ([MMDB PR #4](https://github.com/rust-util-collections/mmdb/pull/4)) performs block validation and target selection in one ordered walk. It must continue validating through the end of the block, even after finding a visible key. The snapshot sequence, point deletions and covering range deletions still determine the result. [SQL adapter](../../src/storage/mmdb_store.rs)

| Read path | Proposal and verified scope |
|---|---|
| Cold index leaf | Probe the 64-shard Clock leaf cache once, with lock-free `verified_slot` ordered-bound caching. A cold scalar hit needs one leaf probe and one data probe. Index admission remains independent of data admission. |
| Uncached scalar value | `DB::with_value` / `Snapshot::with_value` borrow memtable, cached SST or thread-local `COLD_BLOCK_SCRATCH` slices; when the index leaf is already warm, the data block is uncompressed, and the block and key fit within reusable scratch/inline bounds, steady-state cold data probes allocate zero heap bytes. `get_many_pinned_into` reuses caller buffers across grouped index-to-row lookups. |
| Ordinary SQL point query | The mqlite adapter probes its sharded Clock `ReadCache` first, uses `DB::with_value` for uncached/writer scalar reads without double-caching row blocks (`fill_cache = false` when `ReadCache` admits the row), and uses `read_pinned` for zero-copy point cursors. |

Compare returned values at identical snapshots, including missing keys, empty values, deletes and versions across block boundaries. Validate cold, warm and independent index-admission paths. Translate an engine operation count into a SQL latency or throughput claim only after measuring that SQL workload. [SQL review](sql-mmdb-review.md) · [Comparison protocol](../reference/performance-acceptance.md)
