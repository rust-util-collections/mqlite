# Downstream native MMDB failure evidence

This study uses the pinned MMDB 6.0.5 source at `bbfd67e314a799f48863be8ad5bf6819d17f22e8`. Eight existing upstream unit tests exercised actual WAL sync and append injection, directory and MANIFEST sync errors, and recovery of valid records and interrupted tails. All passed.

The [test-only patch](mmdb-wal-test-hooks.patch) adds a one-shot native WAL error selector under the existing `test-utils` feature. It is applied only to a disposable source archive. The normal mqlite dependency remains the published, unmodified MMDB crate. The [downstream probe](probe.rs) exercises the actual native append/sync functions through the public SQL API. It runs one and eight independent writers, requires typed failure outcomes, verifies no new admission after the persistent fault, and reopens the directory to reconcile all rows, indexes and receipt IDs with the prior confirmed state.

- Fault 1: fail a native WAL synchronization after userspace buffers flush and before successful file synchronization. The outcome is intentionally unknown; the recovered group may be entirely present or absent.
- Fault 2: return `StorageFull` at the native WAL append entry. The tested group is entirely absent after reopening. mqlite conservatively reports CommitUnknown for the attempted native write, while requests rejected before that write return a known storage error.

See the [actual test results](results.txt), including the mqlite source revision. All previously confirmed rows survived. The eight-writer synchronization case in the recorded run returned unknown for all eight writers and recovered all eight complete transactions. The append-failure case returned four unknown and four known rejections, and no new transaction survived. Group membership can vary with scheduling; the reconciliation rules are invariant.

To reproduce using a local checkout of the pinned MMDB Git repository:

```sh
bash docs/research/native-mmdb-faults/run.sh /path/to/mmdb
```

The script archives native source into a new temporary directory and builds an independent probe with the recorded Rust dependency lock. No source in the MMDB checkout is modified. Keep the resulting scratch path and output with the development evidence. The test uses only its own temporary databases; it does not inject failures into the host device or other processes.

These native I/O injections and process-recovery tests are stronger than a mock coordinator error, but they are not a physical power-loss or hardware write-cache test. The latter remains a separate target-device verification requirement.
