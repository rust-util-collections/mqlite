# Independent design review by Claude Code

Version 2.1.332, configured model `deepseek/deepseek-v4.1-flash`. This is the public response to the 0.1 draft. The project disposition is in the [design review record](../design-review.md).

## Three improvements

**1. Rust API - make the transaction view the only statement surface**
*Spec.* Move statement methods onto the guard: `tx.query(&self, ...) -> Rows<'_>`, `tx.execute(&mut self, ...)`. `Connection` keeps only `prepare`, `transaction(mode)` and autocommit sugar. Because `Rows` borrows `&Transaction` and writes need `&mut`, the borrow checker enforces section 6's "release scan borrows before modifying" and redb's single-handle-per-table rule instead of runtime checks.
*Trade-off.* `&mut` rejects PG-legal "write while a cursor is open"; `RETURNING` must buffer (already specified); no `&self`-shared statements across threads.
*Test.* `trybuild` compile-fail for mutating under a live `Rows`; runtime test that `drop(rows)` then `execute` succeeds, and autocommit performs exactly one native commit.

**2. Performance - first-write-wins inverse undo log**
*Spec.* Log one entry per *(savepoint level, key)*, not per physical change: insert -> key only (inverse delete), delete/update -> key + old value. Repeated writes to the same key at the same level log once; replay per key is idempotent.
*Trade-off.* Needs a per-level key set (approximately  key bytes) and forbids releasing a middle log range - not required by the design. Updates still copy old values.
*Test.* 10k rows updated 10 times under one savepoint yields approximately 10k entries, not 100k; 1M inserts under a savepoint stay inside the undo budget (key bytes only); `ROLLBACK TO` still restores exactly, including nested/reused names.

**3. Concurrency - opt-in optimistic write transactions**
*Spec.* `BEGIN ... OPTIMISTIC`: acquire a read snapshot, stage mutations in a connection-local overlay, then at `COMMIT` acquire redb's write transaction (bounded retry on `Busy`), re-validate the tracked read set by value, recheck unique/FK claims and object-ID allocation against that later commit view, then apply and `Immediate`-commit. Conflicts return `40001` with no partial writes. Pessimistic remains the default.
*Trade-off.* Aborts move from `BEGIN` to `COMMIT`; read-set memory and validation scale with rows read; `RETURNING` delivered pre-commit may be discarded (unique request IDs already cover this); DDL and ID allocation must be commit-time.
*Test.* Two connections claim one task with a 50 ms think-time pause: neither waits at `BEGIN`, exactly one commits, loser gets `40001` with no `claim_event`; disjoint-table writers both commit with <1 ms writer-lock hold; an unrelated row change does not abort.
