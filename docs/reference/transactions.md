# Transactions and writer admission

Author: `ktmlm <hui.fan@mail.ru>`. Design baseline 0.2, Linux x86_64, redb 5.0.0.

Reading business state, testing it, updating indexes, and committing must share one transaction view. Use claiming a job and recording the claim as a running example. While A has updated the job without committing, B can still read the last committed job. B can decide whether to claim it in a write transaction only after obtaining writer admission. [Transaction contract](../design.md#4-transactions-admission-and-errors)

## Ownership and synchronization

| Owner | State and resources | Release |
|---|---|---|
| Shared database | Lifecycle, active connection and transaction counts, writer FIFO, current ticket, condition variable | All connections share it. Ordinary close with active users returns InUse and leaves the database usable. |
| Session | Idle/active/failed state, current native read/write transaction, savepoint stack, private catalog plans | SQL BEGIN and Rust guards enter the same state machine. Ending the transaction invalidates its private plans. |
| Admitted writer | Unique permit containing its ticket and grant time, kept with the native transaction | End the native transaction, release admission, then notify the next waiter. |
| Statement | Scoped table handles, scan borrows, target rows, result budget | Drop all table handles and borrows before native commit. A streaming cursor exclusively borrows its executor. Closing releases only the snapshot it owns. |

**Lock order.** One short-lived mutex protects lifecycle, registration, queuing, and grants. An exclusive Rust borrow protects the connection. Readers briefly register activity and then open native snapshots outside the lock. Callbacks, native transaction creation, SQL execution, synchronous commit, rollback, and close execute outside this mutex. An activity guard spans the gap between unlocking and native acquisition so close cannot invalidate the handle in that interval. All native write transactions enter through the admission path. [redb writer entry points](https://github.com/cberner/redb/blob/0d53424a7e0a38b2665e4d41f40bb6372da953ad/src/db.rs#L1887-L1920)

## Waiting, grants, and faults

```mermaid
sequenceDiagram
    participant A as Writer A
    participant G as Admission
    participant S as redb
    participant B as Writer B
    participant R as Reader
    A->>G: Obtain permit
    A->>S: Begin write and modify
    B->>G: Join queue
    R->>S: Begin read
    S-->>R: Snapshot preceding A's commit
    opt B cancels or expires before grant
        G-->>B: Remove ticket and return Cancelled or Busy
    end
    A->>S: Commit or abort
    S-->>A: Native outcome
    A->>G: Publish database state and release permit
    alt Database writable and B still first
        G-->>B: Grant permit
        B->>S: Begin native transaction on current view
    else Writes stopped
        Note over G,B: Wake waiting writers with an error
    else Queue empty
        Note over G: Writer slot is free
    end
```

Grant, expiry, and cancellation are decided in the same critical section. Assign a unique ticket, deadline, and optional cancellation token to each waiter. On each wakeup, recheck lifecycle, ticket, cancellation, and monotonic time under the lock. Discard invalid requests before granting. NoWait returns Busy when a permit is held or a valid waiter precedes it. Remove expired or cancelled tickets before notifying successors. Reserve the slot for the granted ticket, then call redb outside the lock. On a native open failure, undo the registration, publish the appropriate database state, and wake successors.

With a shared condition variable, broadcast on head removal and permit release and let waiters recheck their predicates. An alternative is a targeted notification to the valid head. Waking an arbitrary single thread can leave the head asleep. A waiter registers for cancellation and rechecks the token to prevent lost notifications. Wait, NoWait, and Timeout apply to admission.

Maintenance stops new admissions and wakes waiters before draining granted transactions and snapshots. Ordinary close may report InUse. A persistent storage fault marks the database as requiring reopen before clearing the owner ticket and broadcasting, all in one critical section. Measure wait, hold, and commit with a monotonic clock. Hold includes commit. The FIFO is an mqlite facility. [redb native writer wait](https://github.com/cberner/redb/blob/0d53424a7e0a38b2665e4d41f40bb6372da953ad/src/transaction_tracker.rs#L273-L345)

`DatabaseStats` includes bounded cumulative timing histograms for admission success, Busy rejection, cancellation, granted-writer hold and commit attempts. The histograms preserve exact event counts in inclusive base-two nanosecond buckets and expose quantile upper bounds independently of the exact cumulative durations. Snapshot metrics before and after a completed measurement window to obtain the window's distribution. The performance harness retains these histograms; they do not replace exact end-to-end business-request latency.

Writers executing at least one bound DDL statement are also counted separately by `ddl_writers`, `ddl_writer_hold`, `ddl_writer_commit`, and their matching duration histograms. These are transaction metrics, not a sum of individual DDL statement times. They include the entire granted hold duration of a writer that executes DDL, including rolled-back DDL, and count a commit attempt only when the native commit is attempted. Ordinary data-only transactions do not change the DDL subset. This provides an application-visible indication of schema-change occupancy without changing writer admission or durability.

## Session state and result delivery

```mermaid
stateDiagram-v2
    [*] --> Idle
    Idle --> Waiting: Request writer admission
    Waiting --> Idle: Busy, cancelled or recoverable open error
    Waiting --> Fault: Open error requires shutdown
    Waiting --> Active: Native write transaction opened
    Idle --> Active: Read snapshot acquired
    Active --> Failed: Explicit statement failed
    Failed --> Active: ROLLBACK TO succeeded
    Active --> Idle: Commit or confirmed rollback
    Active --> Idle: Autocommit error and successful abort
    Failed --> Idle: Full rollback completed
    Active --> Fault: Persistent storage fault
    Failed --> Fault: Persistent error during rollback
    Fault --> [*]: Retire handle and reopen
```

Failed retains the transaction, its mode, and valid savepoint frames. A failed explicit write transaction still owns its permit. A successful ROLLBACK TO resumes that transaction with the permit. Full rollback or COMMIT in Failed clears the frames and releases the permit after the native abort completes. Ordinary statements and RELEASE in Failed return `25P02`. COMMIT in Failed reports a rollback. An autocommit statement error ends its native transaction.

The same explicit-transaction failure policy applies to rejected statement entry methods, parameter shape and result-cardinality errors. No mutation occurs from an execute/query mismatch. For a successfully classified ordinary statement in Failed, the failure-state check precedes parameter and entry-point validation. Parsing or prepared-owner errors that prevent classification retain their own error kind. A rejected Rust transaction admission does not invoke its closure or leave a stale completion tag.

| Event | Known outcome | Result |
|---|---|---|
| Timeout or cancellation before admission | No transaction, no changes | Busy `55P03` or Cancelled `57014` |
| Statement budget exhausted | Discard statement output and preserve complete undo frames | Abort autocommit work. An explicit transaction enters Failed. Abandon the native transaction and report its outcome if undo can no longer be completed safely. |
| DML with RETURNING | Buffer all rows within the statement budget and discard them on a row error | Deliver after statement success in an explicit transaction or after successful Immediate commit in autocommit. Buffered rows can outlive the writer. |
| Normal commit or confirmed abort | Committed or rolled back | Report the native outcome even if cancellation arrived after commit began. |
| CommitError::TransactionPoisoned | redb has rolled the transaction back | Release the permit and preserve the cause. Mark persistent corruption before reopening admission. |
| Other native commit error | Changes may already be durable, but remain atomic | Return `CommitUnknown / 40003`. redb refuses further native writes. Close and reopen, then reconcile by unique request ID and payload. |
| Native commit succeeded but the caller missed the reply | Committed in the engine, unknown to the caller | Record observed success as success. The caller checks its request ID. A lost reply alone leaves a healthy database writable. The SDK does not replay the closure. |

Propagate storage errors during rollback. Report a confirmed rollback only when the outcome is known. Failure during undo replay abandons the entire transaction. A rollback following TransactionPoisoned does not repair preexisting corruption. [redb commit error contract](https://github.com/cberner/redb/blob/0d53424a7e0a38b2665e4d41f40bb6372da953ad/src/transactions.rs#L1647-L1659)

## Savepoints and statement errors

Each frame stores its name, the ordered keys first modified in the frame, and their before-images. A key includes the physical table. A before-image distinguishes absence from any value, including an empty byte string. Reserve memory and record the first image before the edit. Rollback restores from youngest frame through target, clears the target, and preserves its name. RELEASE merges a child's first images into its parent, retaining an existing parent image. Search for the most recent matching name. A missing name returns `3B001`. Invalidate affected private catalog plans on rollback. Reserve merge memory before changing frames. Failure must preserve all needed images or end the native transaction. [Undo reference model](../research/savepoint_model.py)

| Operation | Observable state |
|---|---|
| Start with balance 10, create s, set balance to 11 | Outer s records 10. |
| Create another s, set balance to 12, insert event E | Inner s records 11 and the original absence of E. |
| RELEASE s | The outer s keeps 10 and inherits the original absence of E. Balance remains 12. |
| A later statement violates uniqueness | Session enters Failed. Any partial physical writes are covered by the native transaction and outer before-images. |
| ROLLBACK TO s, set balance to 13, ROLLBACK TO s again | Each rollback restores balance 10 and removes E. The same s remains usable. The transaction may continue or commit. |

## Delivery and acceptance

M0 delivers the queue, native transaction guard, database lifecycle, and commit error mapping. Use barriers and a controlled clock for head cancellation, deadline/grant races, NoWait fairness, native open failure, and wakeup on storage shutdown. M1 exercises the same state machine through Rust and SQL and checks explicit and autocommit delivery. M2 exercises duplicate names, failure recovery, DDL undo, and budget exhaustion against physical tables. After rollback to a savepoint, read balances, events, and indexes inside that transaction and repeat the rollback. Observation by another reader tests isolation only. M3 reconciles confirmed, rolled-back, and unknown requests using external receipts and fault injection. Existing probes cover native snapshots, writer admission, and process termination. The SQL queue and statement rollback require engine-level tests. [Native transaction probe](../research/redb_probe.rs), [system acceptance](../design.md#8-implementation-and-acceptance)

The public acceptance suite queues eight SQL writers in a known order while holding a native writer. It cancels one queued request, expires another, rejects an immediate closure without invoking it, and verifies the exact grant order from committed rows. A recoverable native `try_begin_write` failure releases the permit. An actual injected native commit sync error invokes the public transaction closure once, returns `CommitUnknown`, and reconciles all related rows after reopening. A test-only error after two successful undo edits demonstrates that a partially restored savepoint cannot commit. Additional tests verify prepared bindings across private DDL rollback and reuse of unpublished object IDs, early cursor release, and deferred cursor errors. See the [test guide](../../tests/README.md).

## Reusing committed read roots

Each logical read transaction keeps its own snapshot lease and connection activity registration. The redb adapter can reuse one immutable native read root and its opened read-only physical tables while the committed state has not changed. A writer marks publication in progress before calling native commit. Readers overlapping the commit may acquire the previous committed root. Native commit completion clears that cached root before publishing a new generation and acknowledging the writer. A reader beginning after the acknowledgment cannot acquire the preceding generation. Existing leases still see their original snapshot. The cache is cleared before native close, compaction, and cold maintenance.

The schema cache uses a separate generation that spans native DDL commit. A read that overlaps DDL binds against its actual transaction-scoped catalog and does not publish a shared prepared-plan cache entry. A writer that changes or restores private catalog state likewise binds privately. Every connection has an independently registered read activity slot; short reads need no writer queue lock to start or finish, and the lifecycle cannot close the native database while that connection remains registered. Reader age and connection identity are available through database statistics.
