# Implementation verification status

This records functional implementation acceptance, not release approval. The supported SQL subset, transaction and lifecycle behavior have been implemented and verified. See the [functional completion checklist](functional-completion.md). The strict M3 performance gate and deployment-specific durability evidence remain separate, with comparative tuning and formal measurements following functional review.

## Test run

On the Linux x86_64 development host with redb 5.0.0, optional MMDB 6.0.5, and the official PostgreSQL 18.1 reference process:

| Command or configuration | Result |
|---|---:|
| `cargo test --locked --offline` | 89 passed, one PostgreSQL test excluded by its explicit external-process flag |
| `cargo test --locked --offline --all-features` | 111 passed, one external-process test excluded |
| `MQLITE_TEST_BACKEND=mmdb cargo test --locked --offline --all-features` | 111 passed, one external-process test excluded |
| PostgreSQL 18.1 differential test, explicitly run with redb | Passed |
| PostgreSQL 18.1 differential test, explicitly run with MMDB | Passed |
| `cargo clippy --locked --offline --all-targets --all-features -- -D warnings` | Passed |
| Benchmark workload, round journal and scoring tests | Nine Rust and twenty Python tests passed |

These counts include unit, integration and rustdoc tests. Backend-specific native tests retain the appropriate backend. The [test guide](../../tests/README.md) documents how to repeat each configuration. The [format fixture](../../tests/fixtures/README.md) uses the earlier implementation with the mqlite identity marker and records its build inputs and physical image digest. The separate local native experiment at `70e11de` passed 477 native library tests and the matching downstream candidate completed 93 shared/feature tests, PostgreSQL 18.1 differential, and a separate public-API serial-history test. An independent archived source copy at `1a0d18e` with the new test-only backup hooks and regressions also passed seven storage unit tests and eight backup/migration integration tests using the same local native dependency, without altering the frozen calibration tree. The final no-replace race and parent-sync boundary regressions also passed the targeted seven-test storage suite on both main configurations.

## Recovery and consistency evidence

| Scenario | redb default | Optional MMDB candidate |
|---|---|---|
| SQL rollback, failed explicit transaction, savepoint replay, DDL and secondary index consistency | Actual tests, including seeded full-snapshot reference | Same shared tests |
| Business rejection after an earlier successful SQL statement, successful cross-table transfer and duplicate receipt | Public application workflow, durable reopen and old-snapshot comparison | Same public workflow |
| Failure after two successful savepoint replay edits | Test-only injection during real SQL rollback-to-savepoint; the whole writer is abandoned, SQL COMMIT reports rollback, and reopen preserves all prior row/index/catalog state | Same shared test |
| Public closure during native commit sync failure | Actual native I/O injection, closure invoked exactly once, `CommitUnknown`, blocked new writes and all-or-none recovery | Separate native WAL/group-fault injection and application closure tests; the redb synchronization-hook regression is backend-specific |
| Read snapshots overlapping confirmed writers, fresh reads after acknowledgment | Actual concurrent tests | Actual concurrent tests plus stale cache insertion interleaving |
| Concurrent unique and foreign-key operations | Serialized native writer tests | Serializable dependency and group-conflict tests |
| Actual concurrent SQL history against a serial model | 32 seeds, four concurrent writers, eight operations each; all committed read/affected outcomes and final rows match a real-time-compatible serial order | Same history test on the published MMDB adapter and the isolated tuned native candidate, with primary/secondary ranges, writes, inserts and deletes |
| Conflict on missing point, empty range, stale read-modify-write and write skew | Native serializable writer model plus SQL tests | Deterministic conflicting histories rejected with SQLSTATE 40001 |
| Native commit synchronization error and disk-full write error | Actual injected redb StorageBackend errors, CommitUnknown, admission fault latch and reopen reconciliation | [Actual test-only native WAL injection](native-mmdb-faults/README.md) through public SQL with one and eight writers; eight pinned upstream native fault/recovery tests also passed |
| Failure before a grouped native write | Native redb failure tests cover unknown commit outcomes | Deterministic coordinator injection; no group rows or indexes become durable |
| Failure after an actual successful WalSync and before publication/acknowledgment | Not a separate native hook | Deterministic coordinator injection; all disjoint accepted rows and indexes are recovered, callers see CommitUnknown, subsequent admission requires reopen |
| Commit worker panic with a pending request | No separate coordinator thread | Deterministic poisoned-queue test; all callers complete and close attempts native cleanup |
| Process terminated before commit or after commit before receipt | Actual child termination with an external confirmed receipt, repeated reopen | Same recovery test with MMDB selected |
| Verified cold backup, corrupt backup rejection, restore and continued writing | Actual tests, including archived physical format | Actual directory backup and restore tests |
| Destination failure after a successful native close; interruption during copy, before rename and after rename before parent sync; competing backup and uncertain publication | Actual failed-destination test, three subprocess interruption points, no-replace race and injected parent-sync boundary error; old and new copies are independently verified and the source remains readable | Same tests with the selected directory backend and native publication path |
| Future physical or logical format, unknown required feature flags | Test-owned native metadata and a checksum-consistent future transfer stream; rejected repeatedly without rewriting the metadata or publishing the target | Same future physical metadata cases and cross-engine logical transfers |
| Versioned logical format and cross-engine migration | Real archived redb image, verified logical export and import | Bidirectional migration with byte-identical re-export, bounded offline batches and reconstructed indexes |
| Physical power loss or device write-cache failure | Not tested on physical hardware | Not tested on physical hardware |

The coordinator injections and native I/O hooks prove their respective classification and publication boundaries, not an actual device failure. Process termination is not physical power loss. The platform still needs target-device validation appropriate to the deployment filesystem and hardware. See the [implementation review](implementation-review.md) for independent source review dispositions.

## Performance status

The [diagnostics](performance-diagnostics.md) retain preliminary measurements and structural bottleneck investigations, including a complete, valid, 360-trial one-round candidate diagnosis. Its descriptive geometric gains are about 2.85 against SQLite and 3.09 against Turso, but isolated p99 cells still exceed the release magnitude cap. The [benchmark package](../../benchmarks/README.md) implements independent calibration, exact request verification, paired scoring, resource measurement and interruption-safe registered rounds. The first independent calibration stopped after 117 throughput observations because a saturated SQLite trial had admission deadline failures and a late success. Its complete observations remain archived; no accepted release manifest exists. At the revised implementation checkpoint, performance evaluation was deliberately deferred to the next phase while the functional contract was completed. No complete valid registered M3 matrix with both required confidence bounds and all regression caps has been produced yet. There is no release approval for either backend.
