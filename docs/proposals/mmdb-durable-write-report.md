# MMDB proposal · Report durable write groups

**Status:** Implemented in companion [MMDB PR #4](https://github.com/rust-util-collections/mmdb/pull/4) (`WriteReport`, `DB::write_with_report`, `DB::write_and_snapshot_with_report`). mqlite can group several SQL commits into one native write batch, and MMDB may then group native callers around one WAL sync. [SQL commit coordinator](../../src/storage/mmdb_store.rs)

`WriteReport` carries a monotonic `group_id`, `group_size` (excluding `WalFence` sync barriers), `is_leader`, the caller's `queue_wait`, and the leader's `wal_append`, `wal_sync` and `memtable_apply` durations while keeping the ordinary write API, its durability guarantees and `CommitUnknown` error classification intact. [Storage decision](../decisions/0001-storage-engine.md) · [Recovery contract](../reference/lifecycle.md#application-receipts-and-crash-recovery)
