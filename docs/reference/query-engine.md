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

- A prepared statement retains its connection identity and parsed SQL.
- It caches up to four physical plans keyed by parameter types (including `NULL` specializations) and the cacheable catalog generation, while snapshots also cache decoded `Arc<Table>` descriptors across non-DDL commits.
- A one-shot SQL statement boxes its parsed AST and allocates its physical plan once as a shared plan, so a streaming cursor takes it over without a second allocation. A prepared statement executes its cached plan by shared reference and clones the `Arc` only when a streaming cursor must keep it alive.
- If there is no matching entry, bind and plan against the current transaction.
- Instantiate bounds from the actual values on every execution, including cache hits.
- A private DDL change or rollback must never expose a stale binding.

[Session cache](../../src/session.rs) · [Binding and planning](../../src/plan/mod.rs)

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

- A scan returns a candidate, exhaustion, or a read error.
- Ordinary index keys and their primary-key suffix (or primary-key value payload on non-NULL unique entries) may supply all columns needed by projection, the residual filter, and order comparison.
- If a residual predicate needs a column absent from the index, the scan fetches the base row and decodes only columns marked in the plan's per-source `ColumnMask`, skipping allocations for unreferenced variable-width fields.
- Predicates and integer aggregates evaluate leaf columns and parameters by reference without cloning payloads.
- A full non-NULL unique-key equality lookup reads the primary key directly from its `Indexes` entry payload.
- A child operator can stop early for LIMIT only when subsequent operators cannot discard rows, reorder them, or change cardinality in a way that affects the result.
- Both inputs of ordinary, hash and index nested-loop joins use the same transaction.
- The plan must prove any assumed JOIN or GROUP BY output order.
- Retain unselected filter and sort columns internally until the responsible operator consumes them.

For an uncovered single-table secondary-index range, a read-only transaction can test the whole residual on the index before looking up the base row. `EXPLAIN` labels this conditional path `ResidualFilter[index_before_fetch_if_read_only]`. A read-write transaction fetches the candidates through its usual transaction view. Owned parameters, a retained cardinality-probe projection, pending groups and buffered output are charged beside each candidate before decoding, scan buffers release the previous decoded row before validating the next entry or fetching the base row, and a short-range scan charges its reserved output slots against candidates the index-side residual rejects.

Grouped queries retain the evaluated key and aggregate results. Expressions in the final projection, HAVING and ordering read those values. A single-source grouping plan may use a covering index when the index supplies all inputs to the predicate, grouping keys and aggregate arguments.

- An unordered input with a finite small LIMIT can use a bounded heap for an ungrouped sort.
- The executor visits all qualifying inputs and evaluates their expressions, keeping up to `OFFSET + LIMIT` candidates.
- Without a sort, a row discarded by OFFSET is projected before it is dropped, so its expression errors remain observable; LIMIT then stops the input without evaluating later rows.
- Grouped output evaluates each emitted group's projection before OFFSET discards it, and materialized grouping evaluates every retained group.
- A sort without a finite bound, a bound too large for the heap budget, or grouped output uses full sorting.
- Ordered scans still count qualifying rows and can stop early.

`EXPLAIN` returns one text row without executing the described SQL statement. The row describes:

- The actual physical lookup key columns, effective equality and range terms, available columns, base-row versus index-only access, scan direction, residual/join/group filters, sorting, OFFSET, and the position of LIMIT.
- Parameter bounds remain `$n` references; outer-column bounds use their bound column position.
- Large literal text or binary values are summarized by length.
- A unique lookup reports only the unique index key as its address, even when an additional primary-key condition must be checked as a residual.
- A LIMIT after a sort or group is explicitly distinct from stopping after qualifying output.

The [public EXPLAIN regression](../../tests/queries.rs) checks these descriptions and verifies that explaining an UPDATE does not mutate data.

When an input column and a projection alias have the same name, GROUP BY resolves the input column first; ORDER BY resolves an unambiguous output name first. Positional references must address an actual output column, bare non-integer constants are rejected, and aggregate expressions cannot be grouping keys. [SQL differential cases](../../tests/postgres18.rs)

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

For index object ID 9 the logical suffix in `Indexes` is `00 00 00 00 00 00 00 09 | 80 00 00 07` (with physical 9-byte SST prefix `03 00 00 00 00 00 00 00 09`; `project_id` is `NOT NULL` and omits a nullability tag). The bar separates the big-endian object ID from the sign-flipped big-endian INTEGER 7. Scanning from this prefix to its exclusive successor includes all four suffixes and excludes project 8. The counters above measure logical entries and row lookups. [Key encoding](storage-format.md)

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
2. **Derive changes.** Check NOT NULL, CHECK, primary key, non-NULL unique index entries, and foreign keys. Distinguish an unchanged unique key still owned by this row from a key owned by another primary key. DO NOTHING leaves a row alone when the specified conflict target matches. DO UPDATE resolves the owner of that key and evaluates its assignments against the existing row and proposed input. Each resulting row may be affected once in a multi-row upsert. Child insertion probes the parent key. Parent deletion or key update probes the child index prefix. Keep checks and writes in one transaction.
3. **Apply edits.** Generate a bounded collection of key changes and projected result values per row. Skip an index when its components and the primary key remain equal. A primary-key move must relocate the row and every auxiliary entry carrying the old key. A matched same-value UPDATE retains its affected count and RETURNING rows. Route all physical mutations, including DDL catalog and index edits, through the savepoint-aware transaction entry.
4. **Deliver or fail.** An ordinary error before autocommit commit causes rollback. A native commit error may be a confirmed rollback or an unknown outcome. An ordinary explicit statement error enters Failed until full rollback or a successful rollback to a savepoint. Handle persistent storage faults separately. Reserve the RETURNING buffer before delivery and expose rows only after full statement success, with the additional commit condition for autocommit. [Commit rules](transactions.md)

- A primary-key point UPDATE that leaves the key unchanged can process one row directly.
- This fast path requires an exact predicate, all assignments fixed-width, a table with no CHECK constraints and a statement with no RETURNING clause.
- The executor validates the borrowed bytes, evaluates assignments against the old values and patches a private copy of the encoded row.
- It decodes the primary key and the columns needed for assignments and affected indexes or foreign keys.
- The ordinary transaction write records dependencies and savepoint before-images.

[Point update implementation](../../src/exec/mutate.rs)

## Verify a plan

- Compare returned rows with an unindexed table in the same snapshot.
- Check the counters as well as the result.
- A covered query should perform zero base-row lookups.
- An update to an unrelated column should perform zero index writes.
- Each target row should be updated once, and each changed index key should count as two index writes: one deletion of the old entry and one insertion of the new entry.

The SQL suites compare [indexed and full scans](../../tests/access_paths.rs), [covering and filtered reads](../../tests/queries.rs), and [row and index writes](../../tests/constraints.rs).
