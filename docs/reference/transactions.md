# Transactions and writer admission

A read transaction pins a committed MMDB snapshot. Each writer reads its own changes over a fixed snapshot and records the points and ranges it consulted, including absent keys and empty ranges. Independent writers can make progress together.

## Commit ordering

```mermaid
sequenceDiagram
    participant W as SQL writer
    participant C as Commit coordinator
    participant M as MMDB
    W->>C: Submit dependencies and private writes
    C->>C: Validate against intervening and accepted writes
    alt Conflict
        C-->>W: SerializationFailure (40001)
    else Accepted
        C->>M: Write atomic batch with WalSync
        M-->>C: Native result
        alt Success
            C->>C: Publish snapshot, cache changes and conflict history
            C-->>W: Acknowledge commit
        else Uncertain write
            C-->>W: CommitUnknown, reconcile after reopen
        end
    end
```

A lone writer executes the commit path directly on its calling thread, and concurrent followers queue behind the active leader and take over inline via `BecomeLeader` without a background worker hop. The leader commits the combined `WriteBatch` and captures the resulting `ArcSnapshot` atomically through `DB::write_and_snapshot`, invalidating sharded `ReadCache` entries and carrying forward `CatalogCache` across non-DDL commits before publishing the next `Published` root. Per-connection atomic counters track reader/writer activity without taking the global admission mutex on normal read/write entry. Bounded history and private memory limits protect the process. A writer older than retained history may be rejected. Admission cancellation and positive timeouts apply before a writer starts. Maintenance separately waits for connections and transactions to drain. [Coordinator and snapshot publication](../../src/storage/mmdb_store.rs)

## Session state and result delivery

An explicit statement error enters Failed. Ordinary statements then return 25P02. A successful ROLLBACK TO restores the saved state; a full rollback or COMMIT on a failed transaction discards its work. Autocommit acknowledges DML RETURNING only after commit. A closure runs once after admission, and an uncertain native write requires reconciliation by business receipt after reopening.

## Savepoints and statement errors

Each frame stores its name, the keys first modified in the frame, and their prior overlay state (`Unmodified` relative to the transaction's snapshot, a private tombstone, or a private value including an empty byte string). A key includes the physical table. Reserve memory and record the first prior state before the edit. Rollback restores from youngest frame through target—removing keys that were `Unmodified` before the savepoint from the write overlay rather than writing snapshot values or tombstones back into it—clears the target, and preserves its name. RELEASE merges a child's first states into its parent, retaining an existing parent entry. Search for the most recent matching name. A missing name returns `3B001`. Invalidate affected private catalog plans on rollback. Reserve merge memory before changing frames. Failure must preserve all needed images or end the native transaction. [Savepoint model tests](../../tests/savepoint_sequences.rs)

| Operation | Observable state |
|---|---|
| Start with balance 10, create s, set balance to 11 | Outer s records 10. |
| Create another s, set balance to 12, insert event E | Inner s records 11 and the original absence of E. |
| RELEASE s | The outer s keeps 10 and inherits the original absence of E. Balance remains 12. |
| A later statement violates uniqueness | Session enters Failed. Any partial physical writes are covered by the native transaction and outer before-images. |
| ROLLBACK TO s, set balance to 13, ROLLBACK TO s again | Each rollback restores balance 10 and removes E. The same s remains usable. The transaction may continue or commit. |

## Verification

The [MMDB acceptance tests](../../tests/mmdb.rs) exercise overlapping writers and conflicts. [Savepoint model tests](../../tests/savepoint_sequences.rs) cover nested release and rollback. The [native fault probe](../research/native-mmdb-faults/README.md) reconciles affected requests after injected WAL append and sync failures.
