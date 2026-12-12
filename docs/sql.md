# mqlite SQL manual

This manual describes the SQL in the current checkout. Targeted conflict updates, integer extrema, scalar fallbacks and membership lists were added in 0.1.2. The examples build a project and task list in a fresh database. Run each statement separately on the same connection.

- [Types and expressions](#types-and-expressions)
- [Tables and indexes](#tables-and-indexes)
- [Writing rows](#writing-rows)
- [Reading rows](#reading-rows)
- [Transactions](#transactions)
- [Dropping tables](#dropping-tables)

## Running a statement

| To run | Rust method | Result |
|---|---|---|
| Schema changes, transaction commands, or writes without `RETURNING` | `execute(sql, params)` | Affected row count for writes |
| `SELECT`, `EXPLAIN`, or a write with `RETURNING` | `query(sql, params)` | A cursor. Call `rows.next_row()?` to read each row. |
| A read expected to return at most one row | `query_optional(sql, params)` | `None` for zero rows, `Some(row)` for one, a cardinality error for two or more |

- Pass values as `$1`, `$2`, and so on.
- Supply as many parameters as the highest position used, even when a position occurs more than once.
- Positions start at 1 and go up to 65535.
- Both direct calls and prepared statements use this convention. A trailing semicolon is optional.

[Rust quick start](../README.md#use-from-rust)

The syntax summaries use these conventions:

- Lowercase words stand for names or expressions.
- Square brackets enclose optional parts, and `...` indicates repetition.
- A vertical bar separates alternatives.
- The SQL examples use actual names and values.

## Types and expressions

| SQL type | Values | Example |
|---|---|---|
| `BOOLEAN` (`BOOL`) | True or false | `TRUE` |
| `INTEGER` (`INT`, `INT4`) | Signed 32-bit integer | `-12` |
| `BIGINT` (`INT8`) | Signed 64-bit integer | `3000000000` |
| `TEXT` | UTF-8 text without a NUL byte | `'Pat''s task'` |
| `BYTEA` | Arbitrary bytes | `'\x00ff'::BYTEA` |

- Use `NULL` for a missing value.
- A decimal integer literal takes the narrowest of the two integer types that can represent it.
- Single quotes delimit text. Double a single quote to include it in the value.
- PostgreSQL-style escape strings (`E'...'`) and dollar-quoted text (`$$...$$`) are also accepted.

Use these naming rules:

- Use unqualified names for tables and indexes.
- Unquoted identifiers fold ASCII letters to lowercase.
- Double quotes preserve the spelling of an identifier, as in `"TaskID"`. Identifiers must be non-empty and cannot contain a NUL byte.
- In queries, use `table.column` for an unaliased table and `alias.column` for an aliased one.

| Expression | Behavior |
|---|---|
| `+x`, `-x`, `x + y`, `x - y`, `x * y`, `x / y`, `x % y` | Integer arithmetic. Mixed integer widths produce `BIGINT`. Division truncates toward zero. Overflow and division by zero raise errors. |
| `=`, `<>` or `!=`, `<`, `<=`, `>`, `>=` | Compare values of the same type, or two integers of either width. Text and byte strings sort by byte order. A comparison involving NULL yields unknown. |
| `x [NOT] BETWEEN low AND high` | Inclusive range test. |
| `x AND y`, `x OR y`, `NOT x` | Boolean logic with true, false and unknown. Use parentheses to group expressions. |
| `x IS [NOT] NULL` | Test any value for NULL. |
| `x IS [NOT] TRUE`, `x IS [NOT] FALSE`, `x IS [NOT] UNKNOWN` | Test a Boolean expression. Each test returns true or false even when `x` is NULL. |
| `x \|\| y` | Concatenate two text values or two byte strings. A NULL operand yields NULL. |

`COALESCE(a, b, ...)` applies in queries and data changes:

- It evaluates scalar arguments from left to right and returns the first non-NULL value, or NULL if all are NULL.
- All arguments must bind to a common type.
- Mixed integer widths give `BIGINT`, and a list of entirely untyped NULLs has type `TEXT`.

Use `x IN (v1, v2, ...)` or `x NOT IN (v1, v2, ...)` in those same contexts:

- Supply at least one scalar literal (including signed integer and typed string literals) or parameter, optionally parenthesized or explicitly cast.
- The left expression is evaluated once and every list item is evaluated per row. A match gives true for `IN`; with no match, a NULL comparison gives unknown. Otherwise the result is false.
- `NOT IN` negates true and false and preserves unknown. For example, `2 IN (NULL, 2)` is true and `2 NOT IN (3, NULL)` is unknown.

Casts follow these rules:

- Write a cast as `CAST(expression AS type)` or `expression::type`. A typed string literal such as `INTEGER '42'` also converts the enclosed text. A cast of NULL yields NULL.
- You can convert between integer widths if the value fits, and between `TEXT` and each of the other types. Integer text casts accept optional `0x`, `0o` or `0b` prefixes and single `_` digit separators.
- Boolean text accepts case-insensitive unambiguous prefixes of `true`, `false`, `yes`, `no`, `on`, `off`, as well as `1` and `0`. Integer and Boolean text casts trim leading and trailing ASCII whitespace, including vertical tabs.
- A cast between `BOOLEAN` and `INTEGER` maps false to 0 and true to 1. Casting any nonzero `INTEGER` to `BOOLEAN` yields true.
- For binary input use text beginning with `\x` followed by pairs of hex digits, or plain text without backslashes for its UTF-8 bytes. Converting `BYTEA` to `TEXT` produces lowercase hex with a `\x` prefix.

```sql
SELECT '42'::INTEGER + 1, CAST(FALSE AS INTEGER), NULL IS UNKNOWN;
```

This returns one row containing `43`, `0` and `TRUE`.

## Tables and indexes

```text
CREATE TABLE [IF NOT EXISTS] table_name (
    column_definition [, column_definition ...]
    [, table_constraint [, table_constraint ...]]
)

column_definition = column_name type [column_option ...]
```

- Give each table one explicit primary key.
- Use a column-level key for a single column or a table-level key for several columns.
- Primary-key columns are always non-NULL.
- Columns are otherwise nullable unless declared `NOT NULL`.

| Definition | How it applies |
|---|---|
| `NULL`, `NOT NULL` | Column options controlling whether a column accepts NULL. |
| `DEFAULT expression` | An omitted insert column receives its default, or NULL if it has none. The expression can use literals, casts and operators (excluding columns, parameters, aggregates, `COALESCE` and `IN`) and must be assignable to the column. Supplying NULL explicitly supplies that value. |
| `PRIMARY KEY`, `UNIQUE` | Apply to a column, or use `PRIMARY KEY (a, b)` or `UNIQUE (a, b)` at table level. For ordinary unique keys, rows can repeat a key containing NULL. Use `CONSTRAINT name PRIMARY KEY ...` or `CONSTRAINT name UNIQUE ...` to name the key. |
| `CHECK (predicate)` | A column or table constraint evaluated against the row (excluding parameters, aggregates, `COALESCE` and `IN`). False rejects the row. True and unknown pass. Explicit `CONSTRAINT name` names on a table must be distinct. |
| `REFERENCES parent [(columns)]` | Column-level foreign key. The table form is `FOREIGN KEY (columns) REFERENCES parent [(columns)]`. Create the parent first. Reference its entire primary key with matching column types. Omitting the parent column list selects its primary key in declared order. |

- Foreign keys use `MATCH SIMPLE`. A NULL in any child-key column skips the parent lookup; otherwise a matching parent row must exist.
- Checks are immediate.
- You can specify `ON DELETE` and `ON UPDATE` with `RESTRICT` or `NO ACTION`.
- A referenced parent key cannot be deleted or changed while a child still references it.

```sql
CREATE TABLE project (
    id BIGINT PRIMARY KEY,
    name TEXT NOT NULL UNIQUE
);

CREATE TABLE task (
    project_id BIGINT REFERENCES project(id),
    id INTEGER,
    title TEXT NOT NULL,
    done BOOLEAN NOT NULL DEFAULT FALSE,
    points INTEGER CHECK (points >= 0),
    PRIMARY KEY (project_id, id)
);
```

```text
CREATE [UNIQUE] INDEX [IF NOT EXISTS] [index_name]
    ON table_name [USING btree] (column [ASC] [NULLS LAST], ...)
```

- Index columns use ascending order with NULLs last. Queries can scan an index in either direction.
- A unique index also enforces uniqueness on its indexed columns.
- With unconditional creation you can omit the index name and let mqlite generate one; `IF NOT EXISTS` requires a name.
- Tables and indexes share a namespace.
- With `IF NOT EXISTS`, an existing name skips creation without checking that the existing definition matches. For an index, the named table and columns must still exist.

```sql
CREATE INDEX IF NOT EXISTS task_by_status ON task (project_id, done);
```

## Writing rows

### INSERT

```text
INSERT INTO table_name [[AS] alias] [(column, ...)]
VALUES (expression, ...) [, (expression, ...) ...]
[ON CONFLICT (column, ...) conflict_action]
[RETURNING item, ...]

conflict_action = DO NOTHING | DO UPDATE SET column = expression [, column = expression ...]
```

- With a column list, supply one value per listed column. With no list, supply one per table column in declaration order.
- Each values expression can use any supported scalar expression without column references or aggregates (including literals, parameters, casts, operators, `COALESCE` and `IN`); explicit `VALUES ROW(...)` syntax is not supported.
- A conflict target must name the columns of a primary key or a unique key.
- `DO NOTHING` skips an input that conflicts on the target and contributes zero to the affected count. A conflict solely on a different unique key raises a unique violation.

```sql
INSERT INTO project (id, name) VALUES (7, 'Release');

INSERT INTO task (project_id, id, title, points)
VALUES (7, 1, 'Build', 3), (7, 2, 'Test', NULL)
RETURNING id, done;

INSERT INTO task (project_id, id, title)
VALUES (7, 1, 'Build again')
ON CONFLICT (project_id, id) DO NOTHING;
```

The first task insert returns two rows, both with `done = FALSE` from the column default. The second insert skips the existing key and returns an affected count of zero.

With `DO UPDATE`, a conflict updates the existing row.

- Qualify old values with the target table name or its alias and proposed values with `excluded`. Omitted columns retain their old values.
- Each successful insert or update counts once, even when assigning the same values. `RETURNING` sees the result.
- A multi-row upsert that would update a row already affected by that statement fails with `21000`.

```sql
INSERT INTO task (project_id, id, title, points)
VALUES (7, 1, 'Build', 3)
ON CONFLICT (project_id, id) DO UPDATE SET points = excluded.points
RETURNING id, points;
```

### UPDATE and DELETE

```text
UPDATE table_name [[AS] alias] SET column = expression [, column = expression ...]
[WHERE predicate] [RETURNING item, ...]

DELETE FROM table_name [[AS] alias]
[WHERE predicate] [RETURNING item, ...]
```

- Both commands affect every row that matches `WHERE`, or every row in the table when you omit it.
- An update evaluates all assignments using the row's old values.
- Each matched row counts once, including a row whose values stay the same.

A `RETURNING` item can be an expression with an optional alias, `*`, or `table_or_alias.*`.

- Inserts and updates return the new values. Deletes return the removed values.
- Use `query` to obtain the rows. In autocommit mode they become available after commit. In an explicit transaction they become available after the statement succeeds.

```sql
UPDATE task SET done = TRUE
WHERE project_id = 7 AND id = 1
RETURNING id, title;

DELETE FROM task
WHERE project_id = 7 AND id = 99
RETURNING *;
```

The update returns `(1, 'Build')`. The delete returns an empty result.

## Reading rows

```text
SELECT [item [, item ...]]
[FROM source [, source ...]]
[WHERE predicate]
[GROUP BY group_key [, group_key ...]]
[HAVING predicate]
[ORDER BY sort_item [, sort_item ...]]
[LIMIT count_or_all] [OFFSET count]

sort_item = expression [ASC | DESC] [NULLS FIRST | NULLS LAST]
count_or_all = count | ALL
```

- Select an expression, `*` for all source columns, or `alias.*` for one source. Use `expression AS name` to name an output.
- A scalar query such as `SELECT 1 + 2` produces one row without a table.
- An empty output list, as in `SELECT FROM task`, returns one zero-column row per match.
- `WHERE` takes a Boolean predicate and keeps rows for which it is true.

### Joining tables

- Give a table an alias with `table_name AS alias` or `table_name alias`, and use that alias to qualify its columns.
- Combine sources with `JOIN ... ON predicate` or `INNER JOIN ... ON predicate` to select matching pairs.
- `CROSS JOIN` and comma-separated sources produce all pairs.
- An explicit join binds more tightly than a comma.

```sql
SELECT p.name, t.title
FROM project AS p
JOIN task AS t ON t.project_id = p.id
WHERE t.done IS FALSE
ORDER BY t.id;
```

This returns `('Release', 'Test')`.

### Groups and aggregates

| Aggregate | Result |
|---|---|
| `COUNT(*)` | Number of input rows, as `BIGINT`. |
| `COUNT(expression)` | Number of non-NULL input values, as `BIGINT`. |
| `MIN(expression)`, `MAX(expression)` | Least or greatest non-NULL input. The argument must have type `INTEGER` or `BIGINT`, and the result retains that type. Use a cast for an untyped NULL. |
| `SUM(integer_expression)` | Sum of the non-NULL `INTEGER` inputs, as `BIGINT`. |

- Use `GROUP BY` for one row per group. NULL grouping keys belong to the same group.
- Within a grouped result, refer to input columns through group keys or aggregates.
- `HAVING` keeps the groups for which its Boolean predicate is true. Write the grouping or aggregate expression itself in `HAVING`.
- Without an explicit grouping key, an aggregate over an empty input still produces one row with zero counts and NULL for `SUM`, `MIN` and `MAX`. These three aggregates also return NULL when every input value is NULL.
- With a grouping key, empty input produces zero groups.

```sql
SELECT project_id AS project, COUNT(*) AS tasks,
       COUNT(points) AS estimated, SUM(points) AS total_points
FROM task
GROUP BY project_id
HAVING COUNT(*) >= 2
ORDER BY project;
```

The example returns `(7, 2, 1, 3)`. Both `GROUP BY` and `ORDER BY` accept expressions, standalone output names and one-based output positions. If an input column and an output alias have the same name, `GROUP BY` prefers the input column and `ORDER BY` prefers the output name.

### Ordering and paging

- `ORDER BY` defaults to `ASC NULLS LAST`. With `DESC`, the default is `NULLS FIRST`. You can set NULL placement for each sort key.
- Result order is unspecified without `ORDER BY`. Include a unique tie-breaker when you need stable pages.
- `OFFSET` skips rows and `LIMIT` caps the number returned. Both accept nonnegative integer expressions or parameters independent of the current row.
- `OFFSET NULL` skips zero rows and either `LIMIT ALL` or `LIMIT NULL` leaves the result uncapped.

```sql
SELECT id, title FROM task
WHERE project_id = $1
ORDER BY points DESC NULLS LAST, id
LIMIT $2 OFFSET $3;
```

Pass `7`, `1` and `0`, respectively, to read the first task on the first page. You can use `EXPLAIN` before a query, a write or a schema statement to return one text row describing its plan. The inner statement is planned without executing it.

```sql
EXPLAIN SELECT id FROM task WHERE project_id = 7 ORDER BY id LIMIT 1;
```

## Transactions

- Individual statements use autocommit.
- Use `BEGIN` or `START TRANSACTION` on a connection to group several statements in one serializable transaction.
- The default access mode is `READ WRITE`. Specify `READ ONLY` for a read-only snapshot. You can specify `ISOLATION LEVEL SERIALIZABLE` explicitly.

| Command | Effect |
|---|---|
| `COMMIT` | Commit the active transaction. |
| `ROLLBACK` | Discard the transaction's changes. |
| `SAVEPOINT name` | Mark a point inside the transaction. |
| `ROLLBACK TO [SAVEPOINT] name` | Undo changes since the most recent savepoint with this name, discard younger savepoints and keep the named one available. |
| `RELEASE [SAVEPOINT] name` | Release that savepoint and younger ones, keeping their changes in the transaction. |

```sql
BEGIN ISOLATION LEVEL SERIALIZABLE READ WRITE;
SAVEPOINT editing;
UPDATE task SET points = 5 WHERE project_id = 7 AND id = 1;
ROLLBACK TO SAVEPOINT editing;
RELEASE SAVEPOINT editing;
COMMIT;
```

The task still has 3 points.

- After an ordinary statement error an explicit transaction enters the failed state. Use `ROLLBACK TO` a prior savepoint to resume, or `ROLLBACK` to end the transaction. SQL `COMMIT` in the failed state also rolls back.
- A serializable commit conflict reports SQLSTATE `40001`.
- When using a Rust transaction guard, end the transaction through the guard.

[Transaction behavior](design.md#4-transactions-admission-and-errors)

## Dropping tables

```text
DROP TABLE [IF EXISTS] table_name [, table_name ...] [RESTRICT]
```

- Dropping a table removes its rows and indexes.
- A foreign key from a table outside the drop list prevents the drop. You can name a parent and its dependent tables together.
- With `IF EXISTS`, absent names are skipped; naming an index still fails.

```sql
DROP TABLE IF EXISTS task, project;
```
