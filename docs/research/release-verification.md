# Recovery and release verification

The Linux x86_64 verification covered library, integration and documentation tests on published MMDB 6.0.5. The supported SQL subset was also checked against PostgreSQL 18.1. [Functional coverage](functional-completion.md) · [Test guide](../../tests/README.md)

## Recovery and consistency evidence

| Scenario | Result and verification |
|---|---|
| Conflicting writers, absent reads and overlapping ranges | Optimistic validation rejected conflicting writes while allowing independent commits. [MMDB acceptance tests](../../tests/mmdb.rs) · [Serial histories](../../tests/serial_histories.rs) |
| Commit faults | Fault injection covered a WAL append failure and a synchronization failure with uncertain acknowledgment. On reopen, prior acknowledged writes survived and each attempted transaction had a complete, reconcilable outcome. [Native WAL fault tests](native-mmdb-faults/README.md) |
| Process termination and backup interruption | Tests compare external receipts with recovered rows and indexes and verify that a partially published backup cannot replace a valid destination. [Process recovery](../../tests/recovery.rs) · [Backup tests](../../tests/backup.rs) |
| Persisted format | The current library opens, backs up, restores, modifies and reopens an archived MMDB fixture. [Format tests](../../tests/format_compatibility.rs) |
| Simulated power loss | In 12 QEMU guest cuts, all 123 confirmed commits recovered and all 12 explicit rollbacks remained absent. Of nine transactions with no reply, three recovered completely and six were absent. Two reopens of each cut passed integrity checks. [VM recovery procedure](m3-vm-recovery/README.md) |

Physical device power remained on in the VM tests. Target-device power-loss behavior still requires deployment-specific verification. [Durability and receipts](../reference/lifecycle.md#application-receipts-and-crash-recovery)

## Performance evidence

An earlier comparison of published MMDB, SQLite and Turso completed rate calibration but stopped during the first measured round. In the large batch-write case SQLite committed all 88,112 transactions and one acknowledgment exceeded that study’s two-second deadline. The study established no overall comparison result. The [current protocol](../reference/performance-acceptance.md) defines how to report parity on representative workloads.
