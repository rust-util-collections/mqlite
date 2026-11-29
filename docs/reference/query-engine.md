# From SQL to key access

Every statement binds against the transaction that will execute it. The physical plan selects the keys to visit, the columns to fetch and the operators that must finish before a result can be returned. [Supported SQL](../design.md#6-sql-semantics-and-execution)

## Compilation products and validity

| Stage | Inputs and output | Contract |
|---|---|---|
| Parse and check entry | SQL, parameter count, and API entry to `ParsedStatement` | Record AST, placeholders, and statement class. Reject missing or extra parameters and mismatched entry before mutation. DML with RETURNING enters through query and requests a writer. |
| Bind | AST, transaction catalog, and parameter types to `BoundStatement` | Resolve table, column, and conflict targets to stable object IDs and column positions. Attach types, nullability, and result layout. Use the catalog visible in this transaction. |
| Plan | Bound statement to `PhysicalPlan` | Specify access path, key bounds, required columns, residual predicate, ordering, sorting or aggregation, LIMIT, and old columns needed for DML. EXPLAIN displays this plan. |
| Execute | Plan, parameter values, and transaction view to row stream or bounded mutation set | Filter and project SELECT rows. Determine UPDATE/DELETE targets from statement-start state. Count row-table gets, index candidates visited, and physical writes separately. |
| Return | Rows, affected count, or RETURNING buffer to Rust result | Propagate cursor read errors. Deliver explicit RETURNING after full statement success. Autocommit also requires durable commit acknowledgment. |

A prepared statement retains its connection identity and parsed SQL. It caches up to four physical plans keyed by parameter types (including `NULL` specializations) and the cacheable catalog generation, while snapshots also cache decoded `Arc<Table>` descriptors across non-DDL commits. One-shot SQL statements keep their parsed AST and physical plan on the stack unless promoted to a streaming cursor. If there is no matching entry, bind and plan against the current transaction. Instantiate bounds from the actual values on every execution, including cache hits. A private DDL change or rollback must never expose a stale binding. [Session cache](../../src/session.rs) · [Binding and planning](../../src/plan/mod.rs)

## Read path

```mermaid
flowchart TD
    B["Obtain valid plan in current transaction"] --> P{"Access path?"}
    P -->|"Full primary key"| G["Get row"]
    P -->|"Index range"| I["Scan index entries"]
    P -->|"Table scan"| T["Scan row prefix"]
    P -->|"Full non-NULL unique key"| U["Lookup unique entry in Indexes"]
    U --> C
    I --> C{"Need columns from row?"}
    C -->|"Yes"| L["Fetch row by primary key"]
    C -->|"Covered"| F["Evaluate residual predicate"]
    G --> F
    L --> F
    T --> F
    F --> A["Project, join, or group as planned"]
    A --> O{"Output order satisfied?"}
    O -->|"Yes or unordered"| N["Count eligible output toward LIMIT"]
    O -->|"Sort required"| S["Complete sort"]
    S --> N
    N --> R["Yield qualifying row and stop at limit"]
```

A scan returns a candidate, exhaustion, or a read error. Ordinary index keys and their primary-key suffix (or primary-key value payload on non-NULL unique entries) may supply all columns needed by projection, the residual filter, and order comparison. If a residual predicate needs a column absent from the index, the scan fetches the base row and decodes only columns marked in the plan's per-source `ColumnMask`, skipping allocations for unreferenced variable-width fields. Predicates and integer aggregates evaluate leaf columns and parameters by reference without cloning payloads. A full non-NULL unique-key equality lookup reads the primary key directly from its `Indexes` entry payload. A child operator can stop early for LIMIT only when subsequent operators cannot discard rows, reorder them, or change cardinality in a way that affects the result. Both inputs of ordinary, hash and index nested-loop joins use the same transaction. The plan must prove any assumed JOIN or GROUP BY output order. Retain unselected filter and sort columns internally until the responsible operator consumes them.

For an uncovered single-table secondary-index range, a read-only transaction can test the whole residual on the index before looking up the base row. `EXPLAIN` labels this conditional path `ResidualFilter[index_before_fetch_if_read_only]`. A read-write transaction fetches the candidates through its usual transaction view.

Grouped queries retain the evaluated key and aggregate totals. Expressions in the final projection, HAVING and ordering read those values. A single-source grouping plan may use a covering index when the index supplies all inputs to the predicate, grouping keys and aggregate arguments.

An unordered input with a finite small LIMIT can use a bounded heap for an ungrouped sort. The executor visits all qualifying inputs and evaluates their expressions, keeping up to `OFFSET + LIMIT` candidates. A sort without a finite bound, a bound too large for the heap budget, or grouped output uses full sorting. Ordered scans still count qualifying rows and can stop early.

`EXPLAIN` returns a text row without executing the described SQL statement. It identifies the actual physical lookup key columns, effective equality and range terms, available columns, base-row versus index-only access, scan direction, residual/join/group filters, sorting, OFFSET, and the position of LIMIT. Parameter bounds remain `$n` references; outer-column bounds use their bound column position. Large literal text or binary values are summarized by length. A unique lookup reports only the unique index key as its address, even when an additional primary-key condition must be checked as a residual. A LIMIT after a sort or group is explicitly distinct from stopping after qualifying output. The [public EXPLAIN regression](../../tests/queries.rs) checks these descriptions and verifies that explaining an UPDATE does not mutate data.

Basic GROUP BY accepts bound expressions, output positions and unambiguous output aliases. When an input column and a projection alias have the same name, GROUP BY resolves the input column first; ORDER BY resolves an unambiguous output name first. Positional references must address an actual output column, and aggregate expressions cannot be grouping keys. Numeric conversion overflow is distinct from an invalid textual representation. The PostgreSQL 18.1 differential includes these cases and the minimum signed BIGINT remainder boundary.

### Verify a LIMIT with four index entries

The table `task(id INTEGER PRIMARY KEY, project_id INTEGER NOT NULL, picked BOOLEAN NOT NULL)` has an index on `project_id`. Its entries for project 7 are ordered by the primary-key suffix. The `picked` column lives in the base row.

| ID in index order | 10 | 20 | 30 | 40 |
|---|---|---|---|---|
| `picked` in the base row | false | false | true | true |

```sql
SELECT id FROM task WHERE project_id = $1 ORDER BY id LIMIT 2;
SELECT id FROM task WHERE project_id = $1 AND picked = TRUE ORDER BY id LIMIT 2;
```

| With `$1 = 7` | Returned IDs | Index visits | Row lookups |
|---|---|---:|---:|
| First query | 10, 20 | 2 | 0 |
| Second query | 30, 40 | 4 | 4 |

The first query reads IDs directly from the index. The second fetches each candidate's base row and counts only qualifying rows toward the limit. A fifth task, ID 25, belongs to project 8. Rebinding the first query to 8 returns only 25. Binding it to 9 returns no rows. [SQL regression](../../tests/queries.rs)

For index object ID 9 the logical suffix in `Indexes` is `00 00 00 00 00 00 00 09 | 80 00 00 07` (with physical 9-byte SST prefix `03 00 00 00 00 00 00 00 09`; `project_id` is `NOT NULL` and omits a nullability tag). The bar separates the big-endian object ID from the sign-flipped big-endian INTEGER 7. Scanning from this prefix to its exclusive successor includes all four suffixes and excludes project 8. The counters above measure logical entries and row lookups. [Key encoding](../design.md#5-physical-layout-and-catalog)

## Write path

```mermaid
flowchart TD
    T["Active writer and valid plan"] --> A["Fix target primary keys and required old values"]
    A --> B["Release scan and value borrows"]
    B --> M{"More targets?"}
    M -->|"Yes"| C["Compute new row and check constraints"]
    C -->|"Apply"| D["Derive row and index key edits"]
    C -->|"Target conflict: DO NOTHING"| M
    D --> E["Record required before-images and write"]
    E --> F["Count matched row and buffer RETURNING"]
    F --> M
    M -->|"Exhausted or initially empty"| Q{"Transaction mode?"}
    Q -->|"Explicit"| X["Return statement result and keep transaction active"]
    Q -->|"Autocommit"| K["Return after successful durable commit"]
    A -.->|"Budget or scan error"| Z["Handle statement failure"]
    C -.->|"Constraint failure"| Z
    E -.->|"Storage error"| Z
    F -.->|"Result budget exceeded"| Z
```

1. **Fix the targets.** A full primary-key equality UPDATE/DELETE locates one candidate. For index-driven modification, first store the target primary keys and data needed by SET, WHERE, RETURNING, and index maintenance. Process each target at most once. All right-hand SET expressions use the row's old values. The statement sees the transaction's previous statements. INSERT receives target rows from input and still verifies primary-key uniqueness.
2. **Derive changes.** Check NOT NULL, CHECK, primary key, non-NULL unique index entries, and foreign keys. Distinguish an unchanged unique key still owned by this row from a key owned by another primary key. DO NOTHING leaves a row alone when the specified conflict target matches. Child insertion probes the parent key. Parent deletion or key update probes the child index prefix. Keep checks and writes in one transaction.
3. **Apply edits.** Generate a bounded collection of key changes and projected result values per row. Skip an index when its components and the primary key remain equal. A primary-key move must relocate the row and every auxiliary entry carrying the old key. A matched same-value UPDATE retains its affected count and RETURNING rows. Route all physical mutations, including DDL catalog and index edits, through the savepoint-aware transaction entry. Reuse each physical table handle within an execution scope.
4. **Deliver or fail.** An ordinary error before autocommit commit causes rollback. A native commit error may be a confirmed rollback or an unknown outcome. An ordinary explicit statement error enters Failed until full rollback or a successful rollback to a savepoint. Handle persistent storage faults separately. Reserve the RETURNING buffer before delivery and expose rows only after full statement success, with the additional commit condition for autocommit. [Commit rules](transactions.md)

An exact primary-point UPDATE that does not move primary-key columns can bypass the multi-target materialization path, and when all assigned columns are fixed-width (`BOOLEAN`, `INTEGER`, `BIGINT`) without `CHECK` or `RETURNING`, it patches the constant-offset bytes directly inside a borrowed row slice without full row decoding or re-encoding, decoding only columns referenced by assignments, secondary indexes or outgoing foreign keys while leaving untouched variable-width payloads unallocated. The target key and any residual predicate still determine the same candidate, all assignments evaluate against the old row before replacements are installed, and row-local, unique and foreign-key constraints run before updating affected index entries. Reserve replacement, encoded-row and RETURNING memory at the phases when it is live. The ordinary transaction put still handles savepoint before-images and backend write dependencies. Rebind the proof after transactional catalog changes. Common fixed-width physical keys, range bounds and small encoded rows use inline buffers without changing their persisted byte format; wide values spill to owned heap allocations.

## Verify a plan

Compare returned rows with an unindexed table in the same snapshot. Check the counters as well as the result. A covered query should perform zero base-row lookups, an update to an unrelated column should perform zero index writes, and a moving index key should be updated exactly once. The SQL suites compare [indexed and full scans](../../tests/access_paths.rs), [covering and filtered reads](../../tests/queries.rs), and [row and index writes](../../tests/constraints.rs).
