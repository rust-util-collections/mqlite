# Reviewing mqlite

- Start with the public operation that observes the change. Follow its inputs through binding, execution, storage and the caller's result.
- For each proposed finding, identify the supported input or interleaving, the contract it violates, and the expected and observed result.
- Record whether the evidence comes from a regression test or a source trace.
- Group symptoms that share a root cause.

## Subsystem map

Use the rows touched by the selected change. Unit tests sit alongside their modules. The [test guide](../../tests/README.md#find-a-test-by-contract) maps the same contracts to integration suites.

| Source | Contract and review focus |
|---|---|
| [Session and cursors](../../src/session.rs), [errors](../../src/error.rs), [values](../../src/types.rs) | Check prepared-handle ownership, row borrows, late cursor errors and result delivery against the [Rust API](../design.md#3-rust-api-and-connection-lifecycle). |
| [Parser](../../src/sql/mod.rs), [planner](../../src/plan/mod.rs), [expressions](../../src/expr.rs), [executor](../../src/exec/mod.rs) | Trace NULLs, casts, overflow, grouping and residual filters. Follow LIMIT through joins and sorts. Compare indexed results with a full scan. [SQL contract](../design.md#6-sql-semantics-and-execution) · [Query paths](../reference/query-engine.md) |
| [Catalog](../../src/catalog.rs), [mutations](../../src/exec/mutate.rs), [codec](../../src/storage/codec.rs), [verifier](../../src/exec/verify.rs) | Follow an insert, key move or rollback across catalog IDs, primary rows, secondary indexes and foreign keys. Check the old snapshot and reopened state. [Physical format](../reference/storage-format.md) |
| [Transactions](../../src/txn/mod.rs), [admission](../../src/txn/admission.rs), [savepoints](../../src/txn/savepoint.rs) | Check cancellation, pinned snapshots, private writes, nested rollback and failure cleanup. [Admission and errors](../design.md#4-transactions-admission-and-errors) |
| [MMDB adapter](../../src/storage/mmdb_store.rs), [read caches](../../src/storage/mmdb_cache.rs), [limits and stats](../../src/storage/mod.rs) | Trace absent-key and range dependencies, conflicts within a commit group, durable publication before reply, and exhaustion of each memory budget. [Commit ordering](../reference/transactions.md#commit-ordering) |
| [Database](../../src/database.rs), [backup](../../src/storage/backup.rs), [logical transfer](../../src/logical.rs) | Check exclusive creation, source availability, rename and parent-directory sync, receipts, both directions of index consistency and the restored allocator watermark. [File lifecycle](../reference/lifecycle.md) |

## Vertical category order

Execute reviews, repairs, and overhauls **vertically, one fine-grained objective
category end-to-end at a time**, keeping all security-related categories last in
ascending adversarial order:

1. **Documentation, contracts & metadata** — guides, SQL/API specs, examples, and skill metadata.
2. **API, SQL semantics & boundaries** — session/cursor APIs, parser, planner, expressions, executor, catalog/FK invariants, and placeholders.
3. **Persistence, compatibility & crash recovery** — atomic row/index/FK updates, commit receipts, backup/rename/dir-sync lifecycle, logical transfer, allocator watermarks, and physical format compatibility.
4. **Error handling & resource lifecycle** — typed errors, late cursor errors, savepoint/nested rollback cleanup, memory/cache budget exhaustion, and handle/temp-file cleanup.
5. **Concurrency & ordering** — transaction admission, cancellation, pinned MVCC snapshots, absent-key/range dependencies, commit-group conflicts, and lock order.
6. **Performance, test fidelity & build/CI** — quantified query/storage regressions, regression & PostgreSQL differential coverage, `#[allow(...)]`, and `make ci` parity.
7. **Security I — Memory & aliasing safety (`unsafe`)** — any `unsafe` blocks, FFI/raw pointers, `Send`/`Sync`, provenance, and `// SAFETY:` invariants.
8. **Security II — Data storage, decoding & untrusted-record safety** — malformed SQL inputs, corrupted/truncated rows, codec frames, or backup/transfer payloads, integer/length/offset overflow & narrowing checks, and bounded decoding.
9. **Security III — Isolation, privilege & adversarial boundary safety (last)** — path traversal, symlink/FIFO/device substitution on DB/backup paths, exclusive-creation/lock/permission boundaries, secret/env hygiene, and any external-tooling boundary surfaces.

In `$x-review-audit` (and the audit phase of `$x-review` and `$x-overhaul`),
keep the checkout and [`docs/audit.md`](../audit.md) untouched and log confirmed
findings and registry verdicts per category; `$x-review-record` persists the
completed report in one registry-only commit. In `$x-fix` (and Phase 3 of
`$x-overhaul`), repair, validate, and commit **one root cause immediately at a
time** within each category before advancing to the next finding or category.
**Strict vertical isolation:** keep at most one category `C` active at a time;
never launch `run_workflow` scripts or parallel subagent matrices across
categories (`1..9` or `2..9`), and never begin Security categories `7`–`9`
until categories `1`–`6` have each completed (logged in the report for
`$x-review-audit`, or committed on a clean tree for `$x-fix`). Prefer direct
in-session inspection of active category `C` on the current `HEAD` (at most 1–2
read-only file-slice helpers scoped exclusively to `C` when `all` genuinely
needs splitting).

## Audit dispositions

- Give each new confirmed root cause a stable ID such as `MQ-0001`. Check existing IDs, including resolved IDs in Git history, before allocating the next one.
- Record severity, path and symbol, trigger, violated contract, observed consequence, evidence and a suggested regression.
- Use Critical for demonstrated corruption or loss of acknowledged data, High for wrong SQL results, isolation violations or deadlock, and Medium or Low for narrower contract failures according to impact.
- Reconcile only entries intersecting the selected scope.
- Keep an actionable or blocked defect under **Open**.
- Move a confirmed, consciously accepted limitation to **Won't Fix** with the decision and reason.
- Remove a resolved entry with its verified fix and preserve the ID in its commit message. Remove a disproven entry with its refutation in the report.

Registry handling follows these rules:

- `$x-review-audit` is strictly read-only and reports findings and revised in-scope dispositions; `$x-review-record` persists them in [the audit registry](../audit.md) as one registry-only commit. Empty `Open`, `Won't Fix` and `Rejected` sections keep `*None.*`.
- Preserve registry hunks owned by other work. When those edits cannot be separated, report the finding and the proposed entry instead of changing the file.
- A commit that fixes or accepts an entry includes that entry's disposition.
