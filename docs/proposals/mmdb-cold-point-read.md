# MMDB scalar SST reads

A SQL primary-key lookup can reach MMDB after a logical row-cache miss. A native cache miss first locates the data block through the SST index. MMDB PR #4 performs block validation and target selection in one ordered walk. It must continue validating through the end of the block, even after finding a visible key. The snapshot sequence, point deletions and covering range deletions still determine the result. [MMDB PR #4](https://github.com/rust-util-collections/mmdb/pull/4) · [SQL adapter](../../src/storage/mmdb_store.rs)

| Read path | Proposal and verified scope |
|---|---|
| Cold index leaf | Probe the leaf cache once. A cold scalar hit needs one leaf probe and one data probe. Index admission remains independent of data admission. |
| Uncached scalar value | Small matches can use reusable scratch. When the read already owns a large decoded buffer, retain the matching slice without making another full value copy where that fits the native ownership policy. Verify compressed and uncompressed data and use the pin after closing the store. |
| Ordinary SQL point query | The proposed mqlite adapter requests data-cache admission on its published-snapshot scalar path. It benefits from a removed duplicate leaf probe on a miss. The native no-admission allocation result applies to calls that actually disable data admission. |

Compare returned values at identical snapshots, including missing keys, empty values, deletes and versions across block boundaries. Validate cold, warm and independent index-admission paths. Translate an engine operation count into a SQL latency or throughput claim only after measuring that SQL workload. [SQL review](sql-mmdb-review.md) · [Comparison protocol](../reference/performance-acceptance.md)
