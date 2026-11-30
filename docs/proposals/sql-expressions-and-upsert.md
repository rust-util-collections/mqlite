# Integer MIN/MAX, COALESCE and targeted upsert

Proposed against mqlite 0.1.1. PostgreSQL 18 supplies the reference behavior for the forms below.

## Decision requested

Implement integer `MIN` and `MAX` and scalar `COALESCE` first. Each can ship independently. Together they let a caller compute a per-user maximum and supply an initial value in one SQL expression. Consider targeted `ON CONFLICT … DO UPDATE` as a separate write feature. Accepting that part would expand the current SQL contract and requires a larger correctness review. [Current SQL contract](../design.md#6-sql-semantics-and-execution)

| Feature | Value demonstrated by roami-server | Main implementation cost |
|---|---|---|
| `MIN` and `MAX` on integers | A query can return an extremum per group or combine it with other aggregates. | Low to moderate. Reuse grouping and aggregate slots, preserve the argument type and track one fixed-width value per extremum per group. |
| Scalar `COALESCE` | The query can choose a fallback before further arithmetic, filtering or projection. | Low to moderate for query and DML expressions. Bind a common result type and evaluate arguments lazily. |
| Targeted upsert | One statement identifies the feedback row, chooses insert or update and can return the resulting row. | Moderate to high. Resolve the conflicting row, bind two row sources, and enforce constraints and statement-level cardinality. |

## Integer extrema and a scalar fallback

Roami numbers sessions from zero within each user. Its primary key is `(user_id, id)`. The following expression would return zero for a user's first session and a `BIGINT` successor for a user with existing sessions.

```sql
SELECT COALESCE(MAX(id), -1) + 1
FROM sessions
WHERE user_id = $1;
```

In 0.1.1, `WHERE user_id = $1 ORDER BY id DESC LIMIT 1` already reads the primary-key range backwards and stops at the first match. The application handles the empty result. Keep that query as the performance baseline. The ordinary aggregate implementation may visit the whole range. An endpoint optimization can be evaluated separately using visited-row counts for both forms. Either query needs the surrounding write transaction when allocating an ID and inserting a session. [Query access paths](../reference/query-engine.md)

**Aggregate contract.** Accept one `INTEGER` or `BIGINT` expression, retain its type, and skip NULLs. An ungrouped aggregate over zero rows returns one row containing NULL. An existing group with only NULL inputs also yields NULL. Grouping an empty input yields no groups. Reuse the aggregate binder and both streaming and materialized grouping paths. The current binder assigns `BIGINT` to every aggregate, so result typing must depend on the aggregate. [Binding](../../src/plan/expressions.rs) · [Grouped execution](../../src/exec/query.rs)

**Scalar contract.** Accept one or more arguments. Bind every argument, preserve a common supported type, and widen mixed `INTEGER` and `BIGINT` to `BIGINT`. Untyped NULL takes the common type of the other arguments. All untyped NULLs resolve to `TEXT`. Reject incompatible typed arguments during binding. At execution, evaluate scalar arguments from left to right through the first non-NULL value and coerce it to the result type. All-NULL input yields NULL.

The initial scope covers query and DML expressions. Include every argument when finding aggregates, remapping grouped columns and choosing columns for an index-only scan. Persisting a new expression kind in a column default or `CHECK` would require a catalog compatibility decision, so reject even nested uses in those DDL expressions during binding. [Expression evaluation](../../src/expr.rs) · [PostgreSQL conditional expressions](https://www.postgresql.org/docs/18/functions-conditional.html)

**Acceptance.** Compare the example with PostgreSQL 18 for an absent user, two users with different maxima and a maximum at the `BIGINT` limit (addition must report overflow). Check both integer result types, NULL-only groups, and extrema in `HAVING`. For `COALESCE`, test mixed integer widths, typed and untyped NULLs, an incompatible typed argument after a non-NULL literal, and a row-dependent division by zero in a later argument. That division must run only for rows that need the fallback. Exercise prepared parameters and grouped projections as well as direct SQL. [SQL result tests](../../tests/queries.rs) · [PostgreSQL comparison suite](../../tests/postgres18.rs)

## Targeted ON CONFLICT DO UPDATE

Roami records one feedback vote per `(user_id, cue_id)`. Today it updates by that key, then inserts on a miss in the same transaction. This already gives atomic writes. A targeted upsert would remove the application's affected-count branch and its second parameter list. For a batch, the engine can also enforce a rule that the two-statement loop leaves to the caller. If two input votes address the same row, a loop can overwrite the first vote. PostgreSQL rejects the entire upsert with a cardinality error. Both the insert and update branches can use the same `RETURNING` projection.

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

Start with the existing `INSERT … VALUES` form, an explicit column conflict target matching a primary or unique key, and ordinary `SET column = expression` assignments. Resolve target-row values and `excluded` (the proposed input row, including applied defaults) separately. Evaluate assignments against their pre-update inputs. Optional update predicates and additional conflict-target syntax can be considered separately. [Conflict target binding](../../src/plan/mod.rs) · [PostgreSQL INSERT](https://www.postgresql.org/docs/18/sql-insert.html)

The current `DO NOTHING` probe can stop once it knows a target is occupied. Updating via a secondary unique key requires the owning primary key and its row. Reuse the update path for key moves, foreign keys, checks and index maintenance. Charge any per-statement record of affected rows to the statement memory budget. Preserve the existing serializable transaction and `RETURNING` delivery rules, including the possibility of a serialization failure (`40001`) under contention. [Mutation executor](../../src/exec/mutate.rs) · [Transaction contract](../reference/transactions.md)

**Acceptance.** Compare insert, update, same-value update and secondary-unique-key conflicts with PostgreSQL 18. Each successful input insert or update counts once and returns the resulting row when requested. A violation solely of a different unique key raises `23505`. Two input rows that would affect the same target row raise `21000`, including when the first input just inserted that row.

For the mqlite Rust API, make a later input violate a constraint. Verify that the caller receives the statement error before it can consume any `RETURNING` row, then roll back to a savepoint and check that all earlier edits from the statement were undone. Race two transactions on the same key and verify that committed results admit a serial ordering. [Constraint tests](../../tests/constraints.rs) · [Concurrent history tests](../../tests/serial_histories.rs)

## Existing features relevant to the migration

The released 0.1.1 crate already accepts column defaults such as `TEXT NOT NULL DEFAULT '{}'` when an insert omits that column, and repeated `CREATE INDEX IF NOT EXISTS`. The [SQL manual](../sql.md#tables-and-indexes) covers both forms. Roami's old index declaration also specified `created_at DESC`, a separate index-column option. With `user_id` fixed, its current ascending index can serve the descending session-list query by scanning backwards. [DDL binder](../../src/plan/ddl.rs) · [DDL tests](../../tests/constraints.rs)
