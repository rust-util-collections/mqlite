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

- A lone writer runs the commit on its own thread. Under contention, followers queue and one takes over as the next leader.
- The leader calls `DB::write_and_snapshot` to write the accepted batch and capture the resulting snapshot.
- It invalidates affected read-cache entries, retains the catalog cache across non-DDL commits and publishes the new root before replying.
- If MMDB rejects a batch before WAL append with `InvalidArgument`, the coordinator retries accepted group members individually and reports `ResourceLimit` (`54000`) to only the offending writer(s) without faulting the store.
- A writer whose snapshot predates retained conflict history can receive a serialization failure.

[Commit coordinator](../../src/storage/mmdb_store.rs) · [Admission and error contract](../design.md#4-transactions-admission-and-errors)

## Savepoints and statement errors

- Each frame records the first change to each physical key. Before editing, reserve space for the prior overlay state.
- A key can be unmodified, deleted or set to a private value, including an empty value.
- `ROLLBACK TO` restores these states from the youngest frame through the most recent matching name, clears that frame and keeps its name. Previously unmodified keys leave the overlay and read from the original snapshot again.
- `RELEASE` merges each earliest before-image into its parent and aborts the transaction if merge allocation fails.
- A missing name returns `3B001`. A partial undo failure prevents commit.

[Savepoint implementation](../../src/txn/savepoint.rs)

| Operation | Observable state |
|---|---|
| Start with balance 10, create s, set balance to 11 | Outer s records 10. |
| Create another s, set balance to 12, insert event E | Inner s records 11 and the original absence of E. |
| RELEASE s | The outer s keeps 10 and inherits the original absence of E. Balance remains 12. |
| A later statement violates uniqueness | Session enters Failed. Any partial physical writes are covered by the native transaction and outer before-images. |
| ROLLBACK TO s, set balance to 13, ROLLBACK TO s again | Each rollback restores balance 10 and removes E. The same s remains usable. The transaction may continue or commit. |

## Verification

The [MMDB acceptance tests](../../tests/mmdb.rs) exercise overlapping writers and conflicts. [Savepoint model tests](../../tests/savepoint_sequences.rs) cover nested release and rollback. The [native fault probe](../research/native-mmdb-faults/README.md) reconciles affected requests after injected WAL append and sync failures.
