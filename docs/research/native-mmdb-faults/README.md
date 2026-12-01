# Downstream native MMDB failure evidence

This study uses the pinned MMDB 6.0.5 source at `bbfd67e314a799f48863be8ad5bf6819d17f22e8`. Eight existing upstream unit tests exercised actual WAL sync and append injection, directory and MANIFEST sync errors, and recovery of valid records and interrupted tails. All passed.

- The [test-only patch](mmdb-wal-test-hooks.patch) adds a one-shot native WAL error selector under the existing `test-utils` feature. It is applied only to a disposable source archive; the normal mqlite dependency remains the published, unmodified MMDB crate.
- The [downstream probe](probe.rs) exercises the actual native append/sync functions through the public SQL API.
- It runs one and eight independent writers, requires typed failure outcomes, verifies no new admission after the persistent fault, and reopens the directory to reconcile all rows, indexes and receipt IDs with the prior confirmed state.

Two injected faults define the failure classes:

- **Fault 1 — synchronization failure:** Fail a native WAL synchronization after userspace buffers flush and before successful file synchronization. The outcome is intentionally unknown; the recovered group may be entirely present or absent.
- **Fault 2 — append failure:** Return `StorageFull` at the native WAL append entry. The tested group is entirely absent after reopening. mqlite conservatively reports CommitUnknown for the attempted native write, while requests rejected before that write return a known storage error.

At mqlite revision `1f8b286`, all previously confirmed rows survived. The eight-writer synchronization case in the recorded run returned unknown for all eight writers and recovered all eight complete transactions. The append-failure case returned four unknown and four known rejections, and no new transaction survived. Group membership can vary with scheduling; the reconciliation rules are invariant.

To rerun the historical probe, use the mqlite checkout that pins MMDB 6.0.5 and contains the matching probe lockfile. The runner also needs a local MMDB repository containing the revision above and the locked Cargo dependencies in the local cache.

```sh
git worktree add --detach ../mqlite-wal-study ff4d2b77652050e27ed0173b5a41455ed0383aad
bash ../mqlite-wal-study/docs/research/native-mmdb-faults/run.sh /path/to/mmdb
```

The runner patches a temporary archive of the native source and executes the probe against disposable databases. [Release evidence and limitations](../release-verification.md#recovery-and-consistency-evidence)
