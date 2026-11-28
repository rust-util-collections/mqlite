# Grok Build design review

> Historical excerpts relevant to SQL and transaction design.

Grok Build 1.0.92, `grok-4.7-build-fast`. English translation of its public 0.1 design review and follow-up. Recommendations are the reviewer's proposals. The [integration record](../design-review.md) explains which ones were adopted or corrected.

Defer async APIs, quick repair, two-phase commit, a separate physical tree per SQL table, statement undo without savepoints, online compaction and NUMERIC. Use measured large-database reopen time to decide whether to enable quick repair.

## Follow-up from the same client

1. Move autocommit preparation out of the writer slot. An initial short read can bind a plan, but the real WriteTransaction must revalidate the catalog version before applying and synchronously committing the operation. Explicit BEGIN READ WRITE still acquires the slot immediately. Test 16 connections on independent keys and confirm that successful increments are never lost. A lower hold time is a hypothesis.
3. Route complete primary-key equality to mq_rows.get. Use mq_unique and a row lookup for eligible unique equality. The fast path shares the regular type, NULL and constraint rules. Compare point-read p99 on one million rows to a full scan and compare results against PostgreSQL 18 with C collation.
4. Reuse write-table handles within their valid scopes. Collect update/delete targets before changing the scanned index. Test self-joins and updates to indexed columns for duplicate changes and panics.
6. Reserve memory for savepoint records before physical modification. Read-only savepoints just mark positions. Repeated changes followed by an outer rollback should restore all data, indexes and catalog entries. Exceeding the budget must not allow a partial commit.

Also defer group commit, weaker durability, multi-process writes, native savepoints as SQL savepoints, mixed-direction indexes, deferred constraints, online index building and cross-connection plan caching. Start with leftmost-prefix access and the supported NULL ordering.
