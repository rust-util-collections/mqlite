# MMDB implementation verification

## Test run

On the Linux x86_64 development host, the MMDB-only build passed 107 unit, integration and documentation tests. The normally ignored external PostgreSQL 18.1 comparison also passed when invoked explicitly. The benchmark harness passed 13 Rust tests and 22 Python tests. [Commands](../../tests/README.md) · [Scope of the functional contract](functional-completion.md)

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

The [operator measurements](query-operator-performance.md) and [million-row diagnostics](performance-diagnostics.md) describe particular builds and workloads. The first full calibration stopped on a saturated SQLite batch-write trial. The second calibration passed the frozen audit for all 60 common arrival rates, with 180 saturated and 183 open-loop observations retained. The complete paired comparison against SQLite and Turso is running on clean registration `cedac30`. The final score and resource report remain open. [M3 acceptance run](m3-acceptance.md)
