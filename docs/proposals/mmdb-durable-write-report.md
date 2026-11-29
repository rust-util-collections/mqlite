# MMDB proposal · Report durable write groups

**Target:** the published MMDB 6.0.5 crate. mqlite can group several SQL commits into one native write batch. MMDB may then group native callers around one WAL sync. mqlite measures admission, hold and commit times, but those counters cannot tell which part of the native call delayed an acknowledgment. [SQL commit coordinator](../../src/storage/mmdb_store.rs) · [MMDB write path at the pinned revision](https://github.com/rust-util-collections/mmdb/blob/bbfd67e314a799f48863be8ad5bf6819d17f22e8/src/db.rs)

Add an opt-in native write report carrying a group identifier, the caller's queue wait and the leader's WAL append and sync durations. A follower should identify the shared group so that a SQL report counts its sync once. Keep the ordinary write API, its durability guarantees and its error classification intact. The existing thread-local write profile provides a starting point for collecting these timings. [MMDB write profile](https://github.com/rust-util-collections/mmdb/blob/bbfd67e314a799f48863be8ad5bf6819d17f22e8/src/profile.rs)

The proposal changes observability only. mqlite continues to use the published engine and reports an uncertain native commit as `CommitUnknown`; the caller reconciles its receipt after reopening. [Storage decision](../decisions/0001-storage-engine.md) · [Recovery contract](../reference/lifecycle.md#application-receipts-and-crash-recovery)

A future fixed-length WAL recycling experiment would need measurements tying foreground sync latency to file growth and a generation-aware recovery design. The companion read-path work changes replay bookkeeping. Its syscall count measures reopen work. [Execution and storage proposal](execution-structures.md)
