# Module and test guide

The public crate entry point is [src/lib.rs](../src/lib.rs). A statement travels from the connection through parsing, transaction selection and catalog access, binding, physical planning and execution. The result is a cursor or an affected-row count. The session and transaction modules own access mode and transaction lifetime. Native redb types stay inside storage. Unfinished operations report `ErrorKind::NotImplemented`.

| Module | Unit test scope |
|---|---|
| [database](../src/database.rs), [session](../src/session.rs) | Local test modules cover shared handles, borrowed SQL input and the public statement boundary. |
| [error](../src/error.rs), [types](../src/types.rs) | Local tests cover error categories, SQLSTATE and ownership of projected values. |
| [sql](../src/sql/mod.rs), [catalog](../src/catalog.rs) | [SQL tests](../src/sql/tests.rs) cover statement access modes. The [catalog test](../src/catalog/tests.rs) ties each view to a borrow of the current transaction. |
| [plan](../src/plan/mod.rs), [exec](../src/exec/mod.rs) | [Planning](../src/plan/tests.rs) and [executor](../src/exec/tests.rs) tests cover owned plans and the distinction between a cursor error and end of results. |
| [txn](../src/txn/mod.rs), [storage](../src/storage/mod.rs) | [Transaction](../src/txn/tests.rs) and [storage](../src/storage/tests.rs) tests cover writer admission, terminal operations, shared storage and the five physical table definitions. |

Run `cargo test --locked` for unit, integration and rustdoc tests. The positive cursor example must compile and the [three borrow violations](borrow_contracts.md) must fail to compile. Until storage is implemented, the [public lifecycle tests](lifecycle.rs) also check that unsuccessful file operations leave paths and existing file contents untouched.

Each ignored acceptance test has inputs, expected results and a milestone in its ignore reason. It compiles with the rest of the suite. Enable it when the feature lands and replace temporary assertions about stub errors with the implemented contract.

| Milestone | Acceptance entry point |
|---|---|
| M0, file lifecycle | [lifecycle.rs](lifecycle.rs) closes and reopens a newly created database. |
| M1, SQL and transactions | [queries.rs](queries.rs) checks parameter rebinding and distinguishes no row from SQL NULL. [transactions.rs](transactions.rs) checks read-your-writes, visibility from a second connection and rollback. |
| M2 and M3 | The [delivery checklist](../docs/reference/README.md) covers indexes, savepoints and recovery. The [performance gate](../docs/reference/performance-acceptance.md) exercises public SQL calls. The existing native redb probes run independently of the SQL test suite. |

## Scaffold review

Grok Build 1.0.92 (`grok-4.7-build-fast`), Claude Code 2.1.332 (`moonshotai/kimi-k3.1-pro`) and OpenCode 2.4.2 (`omm/deepseek/deepseek-v4.1-flash`) independently reviewed the module interfaces and tests. The integrated shape gives the cursor a constructible borrowed view over owned values, reports a foreign prepared handle explicitly, and preserves both errors if rolling back a failed operation also fails. The native transaction precedes the writer permit in field declaration order so that native ownership ends first on drop. SQL transaction-control dispatch, persistent session failure state, admission scheduling, row decoding and acknowledged writes remain milestone work.
