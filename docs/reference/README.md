# mqlite engineering reference

| Baseline | Details |
|---|---|
| Author and date | `ktmlm <hui.fan@mail.ru>`, 2026-11-27 |
| Specification | [System design 0.2](../design.md), redb 5.0.0, multiple connections in one process |
| Purpose | Define each implementation stage, its inputs and outputs, and the evidence needed to verify it |
| Current status | The [functional implementation acceptance](../research/functional-completion.md) records completed M0-M2 SQL, transaction and lifecycle verification using redb, with an optional MMDB comparison backend. Actual concurrent histories, native fault injection, backup and logical transfer, and PostgreSQL 18 differential cases have been exercised. Formal M3 performance tuning and measurement follow separately; the release gate remains open. |

## Where to start

| Area | Reference | Output for the next stage |
|---|---|---|
| Rust crate, connections, storage | [Module boundaries and ownership](architecture.md) | Transaction-scoped catalog and data access, owned prepared handles, cursor borrowing contracts |
| Atomic reads and writes | [Transactions, writer admission, and savepoints](transactions.md) | Admitted writer, fixed read snapshot, distinct commit outcomes, restored savepoint state |
| SQL input to results and changes | [SQL planning and execution](query-engine.md) | Bound statements, physical access paths, streaming rows or bounded mutation sets, buffered RETURNING rows |
| Files, recovery, backup | [File lifecycle and recovery](lifecycle.md) | Identifiable, complete files, reconcilable business receipts, physically and logically verified backups and restored copies |

The initial production backend is redb. The SQL catalog, transaction semantics, and logical data can be verified independently. The team owns MMDB. If an application needs behavior beyond redb's native writer model, these interfaces and tests can also exercise an MMDB prototype and its migration path. [Backend decision and reevaluation criteria](../decisions/0001-storage-engine.md)

## Implementation dependencies

An arrow means that the downstream deliverable consumes the upstream one. Binding requires a transaction-scoped catalog. An index scan requires both bound ranges and order-preserving key encoding. Individual modules can be verified against fixtures before integration.

```mermaid
flowchart TD
    File["M0 File creation, identity, lifecycle"] --> Tx["M0 Transaction view, admission, commit result"]
    Tx --> Catalog["M1 Catalog and row key encoding"]
    Syntax["M1 Parsing, parameters, typing"] --> Bound["M1 Binding and physical plan"]
    Catalog --> Bound
    Bound --> Vertical["M1 Primary-key access and cross-table transaction"]
    Vertical --> Index["M2 Indexes, constraints, query operators"]
    Vertical --> Undo["M2 SQL savepoints and failure recovery"]
    Tx --> Backup["M2 Cold backup and restore"]
    Index --> App["M2 Application workloads"]
    Undo --> App
    Backup --> App
    App --> Release["M3 Fault, compatibility, resource, performance reports"]
```

## Milestone deliverables

| Milestone | Inputs and deliverables | Acceptance evidence |
|---|---|---|
| M0: Files and transactions | A new path or existing file, connection mode, and wait policy. Deliver create/open/close, the five fixed tables, read/write views, the write permit guard, and error mapping. | Only one concurrent create succeeds. Readers see the old snapshot while W1 holds a write transaction. W2 can cancel its wait. NoWait cannot bypass the queue. A recoverable open failure after admission permits the next writer to proceed. A fault requiring reopen rejects new writes and wakes waiters with a failure. Reopen distinguishes confirmed changes from uncommitted work. |
| M1: First SQL path | SQL, parameters, and the transaction's catalog. Deliver CREATE TABLE, primary-key CRUD, typed results, prepared statements, and the transaction closure. | Transfer between two accounts through the public Rust API. Insufficient funds roll back that operation. Both sides of a successful transfer become visible together. Two concurrent increments from zero produce two. A prepared point lookup addresses its target key. A compile-fail case demonstrates the exclusive borrow held by a live cursor. |
| M2: Application trial | Add indexes, constraints, joins, aggregation, bounded sort, SQL savepoints, RETURNING, resource limits, and cold backup/restore. | Optimized and forced full scans agree. Covered queries perform zero row lookups. Budget errors expose no partial mutation. Verify savepoints against the reference model, competing unique inserts, foreign-key races, DDL rollback, and writing to a restored database. |
| M3: Release candidate | Fixed dataset, fault schedule, prior-format fixtures, and release builds. Produce a fault matrix and per-platform compatibility, environment, and performance reports. | Reconcile external receipts with recovered state. Report successful business transaction rate, end-to-end p99, writer wait/hold/commit duration, RSS, and peak file size. Overall SQL performance must beat upstream SQLite and local Turso separately, within the allowed per-metric regressions. [M3 performance acceptance](performance-acceptance.md) |

**First end-to-end workload.** Create an account table and two rows through the public API. Read with a prepared primary-key query, update both rows in one explicit transaction, exercise both commit and rollback, then reopen in a fresh process and verify the rows and catalog. At M2, extend the same workload with a unique event ID, index, savepoint, and audit entry.

## Verification at each stage

- **Interfaces.** Check dependency direction and ownership. Keep a compiling example and compile-fail examples that retain a live cursor while trying to write. Use temporary database files to exercise concurrent create, second open, close, and maintenance.
- **State transitions.** Use barriers, a controllable clock, and storage failure points in test builds. Record request arrival, grant, native commit outcome, and permit release. Count transaction-local logical gets and range visits, row lookups, and physical key edits. Compare optimized execution with a reference plan on the same snapshot.
- **Results and cost.** Check business outcomes and durability before comparing timings. Report plan construction, prepared statement execution, snapshot lifetime, and writer wait separately. Fix cache, data size, filesystem, connections, rows per transaction, warmup, and repetitions. Report both transactions and rows for explicit batches and single-row autocommit.
- **Review.** Grok, Claude Code, and OpenCode independently reviewed the architecture, execution paths, and deliverables. For each substantial M0-M3 deliverable, freeze the same code, interfaces, diagrams, and test output for all three reviews. Record the actual clients and models, findings, verification evidence, decisions, and remaining implementation gates. [Review record](../research/technical-reference-review.md)

### M3 performance and release report

Starting with the M1 primary-key path, keep the workload manifest and raw samples with the build. At M2, archive an identified logical-format fixture with SQL, expected results, and checksums. Replay the same manifest after cold restore. Smoke-test the fixture with the next supported build. M3 covers the versions and platforms the product supports. Before the first release, use an explicitly versioned fixture and label the result accordingly.

Record the build revision, Rust/redb versions, host, kernel, filesystem and mount options, device, durability, cache budget, data seed, and checksum. Start with one million rows, approximately 256 B per row, and one secondary index. Measure read-only, 95:5, and 50:50 mixes by request at 1/2/4/8/16 connections. For single-row and explicit batch writes (for example, 16 rows per transaction), keep the total rows constant and record hot-key versus disjoint-key distributions. Report cold and warm runs separately. For initial measurements, warm for 30 seconds, measure at least 180 seconds, and repeat independently at least five times per group. Retain the actual parameters and every round. Formal release trials follow the separate paired-round rules.

Record exactly one terminal outcome per attempt: confirmed success, business rejection, admission Busy, admission Cancelled, known rollback, or unknown commit. Successful business transactions per second count confirmed business operations divided by elapsed wall time. Also report attempts and confirmed rows. Report end-to-end latency percentiles for successes and wait percentiles for admission rejections separately. A granted writer's hold duration includes its commit duration. Compare SQLite WAL + FULL and local Turso independently using equivalent data, logical transaction boundaries, and acknowledgment guarantees. Raw redb Immediate timings diagnose storage overhead. Freeze the formal manifest and trial rules at M2. M3 must publish both [performance decisions](performance-acceptance.md). Application budgets, correctness, and reproducibility have separate gates.

Existing probes cover [cursor behavior, index visits, and reopening a copy](../research/reference_probe.rs), [redb concurrency and process recovery](../research/redb_probe.rs), [savepoints against complete snapshots](../research/savepoint_model.py), and [four writers with explicit batches](../research/redb_batch_probe.rs). Their scope and results are in the [experiment record](../research/design-review.md).
