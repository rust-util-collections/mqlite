# MMDB implementation verification

## Test run

On the Linux x86_64 development host, the MMDB-only library, integration and documentation suites passed, as did the explicitly invoked PostgreSQL 18.1 comparison and the benchmark harness suites. Reproduce them from the [test guide](../../tests/README.md). The scope is the [functional contract](functional-completion.md).

## Recovery and consistency evidence

| Scenario | Evidence |
|---|---|
| Concurrent writers, absent reads and overlapping ranges | Optimistic validation rejects stale decisions. Independent writes can commit. [Transaction acceptance](../../tests/mmdb.rs) · [Serial histories](../../tests/serial_histories.rs) |
| Future metadata or damaged logical exports | Invalid formats are rejected before publication. [Physical format tests](../../src/storage/tests.rs) · [Logical import](../../tests/logical_migration.rs) |
| Savepoint replay fails partway | The session abandons the transaction and a partial restore cannot commit. [Session regression](../../src/session.rs) |
| Commit fault before write or after durable sync | The coordinator distinguishes a rejected group from an uncertain receipt. Native append and sync hooks exercise real MMDB error paths in a disposable build. [Coordinator tests](../../src/storage/mmdb_store.rs) · [Native reproduction](native-mmdb-faults/README.md) |
| Process termination and interrupted backup | External receipts, verified directory backups and no-replace publication are checked after reopen. [Recovery](../../tests/recovery.rs) · [Backup](../../tests/backup.rs) |
| Existing data | The current library opens, backs up, restores, modifies and reopens a closed MMDB 6.0.5 fixture from mqlite revision `62fb936`. [Fixture](../../tests/fixtures/README.md) |
| Guest and volatile-device-cache loss | The remote QEMU fixture verified 12 abrupt cuts and 24 recovery reopens. [Recovery results](m3-acceptance.md#recovery-evidence) · [Test procedure](m3-vm-recovery/README.md) |
| Device power loss | Hardware-specific power-loss validation remains open. |

## Performance status

The [operator measurements](query-operator-performance.md) and [million-row diagnostics](performance-diagnostics.md) describe particular builds and workloads. The registered comparison's calibration and its lack of an accepted score are stated in the [M3 run record](m3-acceptance.md).
