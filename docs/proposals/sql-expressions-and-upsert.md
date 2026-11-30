# Targeted upsert, table discovery and SQL expressions

Implemented in the working source after mqlite 0.1.1. This proposal records the decisions motivated by roami-server and TTstack. PostgreSQL 18 supplies the reference SQL behavior. The [SQL manual](../sql.md) describes the implemented forms.

## Implementation scope

Prioritize targeted upsert as the next write feature. Both applications independently implemented the same update-or-insert branch. In parallel, expose table names from the active transaction. This closes a startup correctness gap and can ship independently of the SQL executor work. Keep the smaller expression extensions independently shippable. [Current SQL contract](../design.md#6-sql-semantics-and-execution)

| Priority | Feature | Evidence and implementation cost |
|---|---|---|
| First (writes) | `ON CONFLICT (columns) DO UPDATE` | One vote per key in roami-server and four families of keyed state writes in TTstack. Moderate to high cost in conflict resolution, constraint checks and multi-row behavior. |
| First (discovery) | Transaction-visible table names | Probing two expected names gives identical results for an empty schema and one containing only an unfamiliar table. Low to moderate cost using the existing catalog and transaction machinery. |
| Next | Integer `MIN/MAX` and scalar `COALESCE` | Compose group extrema and a typed fallback in SQL. Low to moderate cost in binding and evaluation. Each can ship independently. |
| Next | Scalar `IN` and `NOT IN` with a value list | One reported membership filter became a chain of equalities. Low to moderate cost for a filter over literals and parameters. Index acceleration is a separate decision. |

If one contributor takes these on sequentially, start with `table_names()`. It resolves the observed startup ambiguity and needs only a bounded catalog read. Take up targeted upsert next. Both high-priority features can proceed in parallel. Integer extrema, `COALESCE` and list membership can ship separately. The session-number example needs both `MAX` and `COALESCE`. Add each public form to the [SQL manual](../sql.md) or Rust API docs when its acceptance cases pass. Use the [PostgreSQL differential suite](../../tests/postgres18.rs) for shared SQL semantics and mqlite integration tests for the Rust API, budgets and transaction behavior.

## Targeted ON CONFLICT DO UPDATE

Roami records one feedback vote per `(user_id, cue_id)`. Its current implementation updates by that key, then inserts on a miss in the same transaction. TTstack reported the same branch for `hosts`, `envs`, `vms` and `_meta`. Wrapping both statements in one database transaction makes the pair atomic. A mutex around two autocommit calls only coordinates callers sharing the mutex. A targeted upsert would give callers one atomic statement, one parameter list and the same `RETURNING` projection for either outcome.

Batch behavior is observable even with a single writer. If a caller submits two separate upserts for the same key, the second can overwrite the first. Within one multi-row statement, a later input that would update a row already inserted or updated by this statement raises a cardinality error. A key move can change which input finds that row.

```sql
INSERT INTO feedback (user_id, cue_id, session_id, vote, lat, lng, ts)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (user_id, cue_id) DO UPDATE SET
    session_id = excluded.session_id,
    vote = excluded.vote,
    lat = excluded.lat,
    lng = excluded.lng,
    ts = excluded.ts
RETURNING user_id, cue_id, vote;
```

For a key/document table, the common case needs only `ON CONFLICT (id) DO UPDATE SET document = excluded.document`. Existing columns omitted from `SET` retain their values. SQLite's `INSERT OR REPLACE` can delete rows that violate a primary or unique key before inserting the proposed row. With a second unique key that can remove another logical record. Adopt update semantics and test that a conflicting update preserves both original records after rollback. [SQLite conflict resolution](https://sqlite.org/lang_conflict.html) · [PostgreSQL INSERT](https://www.postgresql.org/docs/18/sql-insert.html)

**Binding.** Extend the current `INSERT … VALUES` conflict action. Reuse the `DO NOTHING` matching rules for an explicit, unordered set of primary or unique key columns, including composite keys. A primary key and a second unique index on the same columns are a valid match. Exercise this case and keep existing `DO NOTHING` behavior intact. The initial update action accepts a comma-separated list of distinct, unqualified assignment targets and scalar right-hand expressions. In those expressions, the target name (or its alias) denotes the old row and `excluded` denotes the candidate with defaults applied. Use qualification when a name resolves to both sources (`42702` for an ambiguous reference). Evaluate all assignments on these two original rows. Bind `RETURNING` against the final target row alone. Reject an update-action `WHERE` or a conflict-target predicate as unsupported in this increment. [Conflict target binding](../../src/plan/mod.rs)

**Execution.** Build the candidate row and check its types, `NOT NULL` and `CHECK` constraints before probing the arbiter. For an ordinary nullable unique key, a NULL component does not identify a conflicting row. On a miss use the existing insert path, including the remaining unique and foreign-key checks. On a hit, resolve the owner through the primary key or the unique index payload and validate the resulting updated row. A candidate value discarded by `SET` can conflict with another row's unique key or refer to a missing parent without invalidating the final update. Reuse update logic for simultaneous assignments, key moves, index maintenance and immediate foreign keys. Charge affected-row tracking and live candidate, target and `RETURNING` data together against the statement budget. [Mutation executor](../../src/exec/mutate.rs) · [Resource-limit tests](../../tests/resource_limits.rs)

**Distinguishing cases.** Start each case from its stated rows and compare supported SQL results and errors with PostgreSQL 18.

| Setup and operation | Expected result |
|---|---|
| Existing rows `(id,email) = (1,'a'), (2,'b')`. Propose `(1,'b')` with target `(id)`. | Updating only a payload field succeeds and preserves email `'a'`. Assigning `email = excluded.email` raises `23505`. Both original rows survive rollback. |
| The candidate hits the target but has a NULL in a required column, a failed check, or a missing referenced parent. | The first two cases raise `23502` and `23514` even if the update would discard the offending value. A missing parent raises `23503` when the update copies that foreign key. Keeping the valid old foreign key succeeds. |
| Seed only `id = 1`. For each input use `ON CONFLICT (id) DO UPDATE SET id = target.id + 1`, with the table aliased as `target`. | Inputs `(1),(2)` hit the same row twice and raise `21000`. Inputs `(1),(1)` move the original to 2 and insert a new row at the vacated key 1. Also cover a repeated hit after a same-value update and after the first input inserted a new row. |
| Target a composite secondary unique key, including a case with its columns in reversed order. Repeat with a NULL component in an ordinary unique key. | The matching key updates the owning row once. Two rows with distinct primary keys and a NULL in the unique key can both be inserted. |

Count each successful insert or update once, including a same-value update. Return the resulting row if requested. Race independent writers under the existing serializable contract (`40001` on a serialization failure). [Constraint tests](../../tests/constraints.rs) · [Transaction contract](../reference/transactions.md)

For the mqlite Rust API, make a later input violate a constraint. Verify that the caller receives the statement error before it can consume any `RETURNING` row, then roll back to a savepoint and check that all earlier edits from the statement were undone. Include a budget failure while processing a later input. [Savepoint and transaction tests](../../tests/transactions.rs) · [Concurrent history tests](../../tests/serial_histories.rs)

## Discovering tables in a transaction

An initializer needs to distinguish an empty schema from a recognized or unfamiliar schema. In a fresh mqlite 0.1.1 database containing one empty table called `foreign_only`, both `SELECT * FROM _meta LIMIT 0` and the same probe for `vms` reported table-not-found (`42P01`). Those two answers are also correct in an empty schema. The integrity checker reported one table, but obtains its own read snapshot and verifies row and index contents. Initialization needs only catalog names in the transaction that may create the schema. [Integrity check](../../src/database.rs) · [Verification work](../../src/exec/verify.rs)

**Rust API.** Expose `table_names(&mut self) -> Result<Vec<String>>` to `Connection` and `Transaction`. Return the stored names of all SQL tables, including empty tables and names beginning with an underscore, sorted by UTF-8 byte order. Index names and engine metadata are outside the result. An autocommit call takes a read snapshot. An explicit transaction uses its existing snapshot and sees its own creates, drops and savepoint rollbacks. An initializer can enumerate and conditionally create tables inside one read-write transaction. The caller decides which schemas it recognizes.

**Implementation.** Scan the catalog's table-name key prefix through the active transaction view. The keys already contain the stored UTF-8 names in result order. This scan also handles private DDL and empty ranges. It avoids fetching descriptors or scanning rows and indexes. Use the existing writer dependency on the schema generation for serializable validation. Account for each name's UTF-8 bytes and its `String` slot before adding it to the result, using checked size arithmetic. Return `ResourceLimit` on overflow, with normal statement-error handling. A connection in an explicit transaction uses that transaction, a guard delegates to the same operation, and an autocommit call releases its read snapshot before returning. A failed transaction yields `25P02`. [Catalog keys](../../src/catalog.rs) · [Snapshot and commit validation](../../src/storage/mmdb_store.rs) · [Session entry points](../../src/session.rs)

**Acceptance.**

- Enumerate a fresh database, an unfamiliar empty table, and a mix of ordinary, underscore-prefixed and quoted mixed-case names. Assert exact spelling and byte order. Creating a secondary index leaves the list identical.
- Inside a savepoint, drop an existing table and create a new one. List before and after rollback to verify both changes reverse. A reader pinned before a peer's DDL commit keeps its old list. A fresh reader sees the new one.
- A wide table with a short name fits a budget sufficient for its name alone and the result slot. Many names can exceed that budget and raise `54000`. Verify autocommit snapshot cleanup on success and error, and recovery by `ROLLBACK TO` after failure in an explicit transaction.
- With a marker row already present, let writer A list the tables. Writer B reads the old marker, creates a new table and commits. A then writes the marker and attempts to commit on its original snapshot. Expect `40001` for A. This test separates discovery followed by an ordinary row write from the write/write conflict of two concurrent DDL statements. [Table discovery tests](../../tests/table_names.rs)

## Integer extrema and a scalar fallback

Roami numbers sessions from zero within each user. Its primary key is `(user_id, id)`. The following expression would return zero for a user's first session and a `BIGINT` successor for a user with existing sessions.

```sql
SELECT COALESCE(MAX(id), -1) + 1
FROM sessions
WHERE user_id = $1;
```

In 0.1.1, `WHERE user_id = $1 ORDER BY id DESC LIMIT 1` already reads the primary-key range backwards and stops at the first match. The application handles the empty result. Keep that query as the performance baseline. The ordinary aggregate implementation may visit the whole range. An endpoint optimization can be evaluated separately using visited-row counts for both forms. Either query needs the surrounding write transaction when allocating an ID and inserting a session. [Query access paths](../reference/query-engine.md)

**Aggregate contract.** Accept one `INTEGER` or `BIGINT` expression, retain its type, and skip NULLs. An ungrouped aggregate over zero rows returns one row containing NULL. An existing group with only NULL inputs also yields NULL. Grouping an empty input yields no groups. Reuse the aggregate binder and both streaming and materialized grouping paths. The current binder assigns `BIGINT` to every aggregate, so result typing must depend on the aggregate. A bare NULL or a parameter bound to `ValueRef::Null` has no integer width. For this integer-only feature, require a cast in that case (`0A000` otherwise). `MAX(NULL::BIGINT)` yields a typed NULL expression. Retain the existing aggregate contexts and modifier restrictions. [Binding](../../src/plan/expressions.rs) · [Grouped execution](../../src/exec/query.rs)

**Scalar contract.** Accept one or more arguments and bind every argument. Ignore untyped NULLs when selecting a common type. If all arguments are untyped NULL, choose `TEXT`. If all concrete types agree, use that type. If the concrete types are `INTEGER` and `BIGINT`, choose `BIGINT`. Apply the existing binder rules for literals and parameters, including `TEXT` for a plain string literal. Reject incompatible typed arguments during binding (`42804`). At execution, evaluate scalar arguments from left to right through the first non-NULL value and coerce it to the result type. All-NULL input yields NULL. Short-circuiting applies to scalar evaluation. Aggregates used by the projection have already consumed their inputs.

The initial scope covers query and DML expressions. Include every argument when finding aggregates, remapping grouped columns and choosing columns for an index-only scan. Persisting a new expression kind in a column default or `CHECK` would require a catalog compatibility decision, so reject even nested uses in those DDL expressions during binding. Keep existing serialized expression tags stable. The archived catalog fixture must still reopen and round-trip through logical export and import. [Expression evaluation](../../src/expr.rs) · [PostgreSQL conditional expressions](https://www.postgresql.org/docs/18/functions-conditional.html)

**Acceptance.** Compare the example with PostgreSQL 18 for an absent user, two users with different maxima and a maximum at the `BIGINT` limit (addition must report overflow). Check both integer result types, NULL-only groups, and extrema in `HAVING`. Use unsorted positive and negative values to compare streaming and materialized grouping. A covering scan must include columns used only inside an aggregate argument. For `COALESCE`, test mixed integer widths, typed and untyped NULLs, an incompatible typed argument after a non-NULL literal, and a row-dependent division by zero in a later argument. That division must run only for rows that need the fallback. Assert `COALESCE(1, 2::BIGINT)` returns the Rust value `Value::BigInt(1)`. Execute the same prepared statement with changed parameter types, including NULL, and check grouped projections as well as direct SQL. [SQL result tests](../../tests/queries.rs) · [PostgreSQL comparison suite](../../tests/postgres18.rs)

## Membership in a list of values

TTstack reported replacing `WHERE key IN ('a', 'b')` with two equality comparisons. A probe on mqlite 0.1.1 confirmed that the list form returns `0A000` and the equivalent `OR` predicate executes. Propose `expr [NOT] IN (value, ...)` for a nonempty list of scalar literals or positional parameters in query and DML expressions. For example, `WHERE key IN ($1, $2)` binds two scalar values. This scope can use the existing scalar types and integer-width comparison rules.

Accept NULL, Boolean, signed integer and text literals and positional parameters on the right, including parentheses and supported explicit casts of these atoms. Reject right-hand column references, arithmetic and subqueries at bind time in this increment. Apply the same recursive exclusion in stored defaults and checks as for `COALESCE`. Bind every item using the existing equality rule against the left operand before evaluating membership, even when the first item would match. An untyped NULL left operand permits each comparison and yields unknown for the list. Evaluate the left expression once per row. A matching item yields true even if another item is NULL. With no match, any NULL in the comparisons gives unknown. When all the comparisons are false, the result is false. `NOT IN` negates the result and preserves unknown. Repeated values select or update a row once. Start with a residual predicate using the existing comparison evaluator. Multi-key index probes, subqueries and catalog encoding for persisted expressions have separate implementation costs. [Expression binding](../../src/plan/expressions.rs) · [Access paths](../../src/plan/access.rs) · [PostgreSQL list comparisons](https://www.postgresql.org/docs/18/functions-comparisons.html)

**Acceptance.** Compare hits, misses, singleton and duplicate lists, mixed integer widths and incompatible typed operands with PostgreSQL 18. Verify `2 IN (NULL, 2)` is true, `2 NOT IN (3, NULL)` is NULL, and a NULL left operand yields NULL. Run the same prepared filter with different parameter values and check an `UPDATE` with repeated list entries counts each matching row once. Check `NULL IN (1, TRUE)` yields unknown and `1 IN (1, TRUE)` fails binding under mqlite's existing comparison type checks. An empty list is a syntax error (`42601`). Use row-visit counts before promising any advantage over the equivalent equality predicates.

## What 0.1.1 already covers and what can wait

| Reported form | Verified behavior and disposition |
|---|---|
| `INSERT INTO t VALUES (...)` | Works when each values row supplies all columns in declaration order. An explicit column list permits omissions and applies defaults. [INSERT syntax](../sql.md#insert) |
| `SELECT EXISTS(SELECT ...)` | The subquery form returns `0A000`. For a standalone Boolean check in Rust, `query_optional("SELECT 1 FROM t WHERE ... LIMIT 1", params)?.is_some()` answers the same question. Revisit subqueries when a caller needs existence inside a larger SQL expression. [Query entry points](../sql.md#running-a-statement) |
| Batch execution | A call containing two statements returns `42601`. A sequence of individual `execute` calls in one write transaction already gives atomic schema migration. A script runner would be a separate API convenience. [Transactions](../sql.md#transactions) |
| SQLite pragmas | WAL and synchronous-mode switches are specific to the backend. mqlite already durably commits writes and enforces declared foreign keys. For writer admission, `WriteWait::Timeout` is available through `DatabaseOptions` or `Connection::set_write_wait`. Its deadline covers admission only. These needs do not require a PRAGMA dialect. [Commit ordering](../reference/transactions.md#commit-ordering) · [Connection settings](../../src/session.rs) |

The released 0.1.1 crate already accepts column defaults such as `TEXT NOT NULL DEFAULT '{}'` when an insert omits that column, and repeated `CREATE INDEX IF NOT EXISTS`. The [SQL manual](../sql.md#tables-and-indexes) covers both forms. Roami's old index declaration also specified `created_at DESC`, a separate index-column option. With `user_id` fixed, its current ascending index can serve the descending session-list query by scanning backwards. [DDL binder](../../src/plan/ddl.rs) · [DDL tests](../../tests/constraints.rs)

## Results in application storage paths

Both consumers exercised this checkout through a Cargo path dependency. The comparison used their former storage code linked to mqlite 0.1.1 as the baseline, with release builds and durable commits on local Btrfs databases.

| Operation | Baseline p50 | New p50 | Baseline p99 | New p99 |
|---|---:|---:|---:|---:|
| TTstack controller saving one environment and 20 existing VMs | 0.992 ms | 0.810 ms | 2.054 ms | 1.240 ms |
| TTstack controller saving one environment and 20 new VMs | 1.144 ms | 0.844 ms | 1.666 ms | 1.045 ms |
| Roami inserting one feedback vote | 0.955 ms | 0.933 ms | 1.417 ms | 1.275 ms |
| Roami overwriting one feedback vote | 0.915 ms | 0.940 ms | 1.159 ms | 1.143 ms |

TTstack's controller prepares the VM upsert once per batch. Each timing includes serializing the environment and VM documents, maintaining the VM indexes and committing the transaction. The percentiles summarize 360 timed operations per version and case across 12 paired runs. A separate three-way comparison found that executing fresh SQL for every VM made batch updates slower than the baseline. The agent initialization test also demonstrated a functional change. Where the old initializer added two tables to a database containing only an unfamiliar table, the new initializer rejected it and preserved its original contents on reopen.

Roami's figures are the medians of five run-level percentiles, with 256 durable writes per run and case. The main benefit was a single atomic statement for inserting and updating votes. Measured single-write latency stayed close to baseline. Roami uses the aggregate fallback for the short migration history and keeps the ordered endpoint read for session numbering. With 2,000 sessions for one user, the reverse primary-key scan visited one row and the ordinary `MAX(id)` aggregate visited 2,000. These measurements cover local storage methods, including their SQL work.
