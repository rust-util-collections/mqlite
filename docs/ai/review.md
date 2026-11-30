# Reviewing mqlite

Start with the public operation that observes the change. Follow its inputs through binding, execution, storage and the caller's result. For each proposed finding, identify the supported input or interleaving, the contract it violates, and the expected and observed result. Record whether the evidence comes from a regression test or a source trace. Group symptoms that share a root cause.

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

## Independent reviews

At significant design, correctness or compatibility decisions, give Grok Build, Claude Code and OpenCode the same scoped revision or diff, affected operation and contract. Use independent read-only CLI sessions. Ask for a concrete trigger, expected and observed consequences and a distinguishing test. Exclude credentials, local databases and unrelated user files.

Verify suggestions against local code and tests. In the change report, identify the reviewers and scope, confirmed and rejected claims with reasons, and any unavailable reviewer. Continue locally verified work when a client times out. Use the [audit registry](../audit.md) for unresolved confirmed defects.

## Audit dispositions

Give each new confirmed root cause a stable ID such as `MQ-0001`. Check existing IDs, including resolved IDs in Git history, before allocating the next one. Record severity, path and symbol, trigger, violated contract, observed consequence, evidence and a suggested regression. Use Critical for demonstrated corruption or loss of acknowledged data, High for wrong SQL results, isolation violations or deadlock, and Medium or Low for narrower contract failures according to impact.

Reconcile only entries intersecting the selected scope. Keep an actionable or blocked defect under **Open**. Move a confirmed, consciously accepted limitation to **Won't Fix** with the decision and reason. Remove a resolved entry with its verified fix and preserve the ID in its commit message. Remove a disproven entry with its refutation in the report. An empty review has no registry edit.

A review leaves its registry edits unstaged. Preserve registry hunks owned by other work. When those edits cannot be separated, report the finding and the proposed entry instead of changing the file. A read-only review returns findings and does not edit the registry. A commit that fixes or accepts an entry includes that entry's disposition.
