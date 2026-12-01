# Recovery and release verification

The recorded Linux x86_64 run used MMDB 6.0.5 and compared the supported SQL subset with PostgreSQL 18.1. [Current test coverage and commands](../../tests/README.md)

## Recovery and consistency evidence

| Scenario | Result and verification |
|---|---|
| Conflicting writers, absent reads and overlapping ranges | Optimistic validation rejected conflicting writes while allowing independent commits. [MMDB acceptance tests](../../tests/mmdb.rs) · [Serial histories](../../tests/serial_histories.rs) |
| Commit faults | Fault injection covered a WAL append failure and a synchronization failure with uncertain acknowledgment. On reopen, prior acknowledged writes survived and each attempted transaction had a complete, reconcilable outcome. [Native WAL fault tests](native-mmdb-faults/README.md) |
| Process termination and backup interruption | Tests compare external receipts with recovered rows and indexes and verify that a partially published backup cannot replace a valid destination. `terminated_backup_preserves_last_copy_source_and_atomic_publication` interrupts a backup during the copy, before the rename and after the rename but before the parent sync; every phase preserves the last published copy and the source, and a published target restores completely. [Process recovery](../../tests/recovery.rs) · [Backup tests](../../tests/backup.rs) · [Interrupted backup tests](../../src/storage/tests.rs) |
| Persisted format | Tests create, close, reopen, back up, restore and logically migrate databases. [Lifecycle tests](../../tests/lifecycle.rs) · [Backup tests](../../tests/backup.rs) · [Logical migration tests](../../tests/logical_migration.rs) |
| Simulated power loss | In 12 QEMU guest cuts, all 123 confirmed commits recovered and all 12 explicit rollbacks remained absent. Of nine transactions with no reply, three recovered completely and six were absent. Two consecutive opens of the same recovery copy passed integrity checks for each cut. [VM recovery procedure](m3-vm-recovery/README.md) |

Physical device power remained on in the VM tests. Target-device power-loss behavior still requires deployment-specific verification. [Durability and receipts](../reference/lifecycle.md#application-receipts-and-crash-recovery)
