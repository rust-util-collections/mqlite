# From SQL to key access

Author: `ktmlm <hui.fan@mail.ru>`. This page gives the proposed plan and execution stages and worked examples with observable results. The [system design](../design.md) specifies the SQL subset, public API, and encoding.

## Compilation products and validity

| Stage | Inputs and output | Contract |
|---|---|---|
| Parse and check entry | SQL, parameter count, and API entry to `ParsedStatement` | Record AST, placeholders, and statement class. Reject missing or extra parameters and mismatched entry before mutation. DML with RETURNING enters through query and requests a writer. |
| Bind | AST, transaction catalog, and parameter types to `BoundStatement` | Resolve table, column, and conflict targets to stable object IDs and column positions. Attach types, nullability, and result layout. Use the catalog visible in this transaction. |
| Plan | Bound statement to `PhysicalPlan` | Specify access path, key bounds, required columns, residual predicate, ordering, sorting or aggregation, LIMIT, and old columns needed for DML. EXPLAIN displays this plan. |
| Execute | Plan, parameter values, and transaction view to row stream or bounded mutation set | Filter and project SELECT rows. Determine UPDATE/DELETE targets from statement-start state. Count row-table gets, index candidates visited, and physical writes separately. |
| Return | Rows, affected count, or RETURNING buffer to Rust result | Propagate cursor read errors. Deliver explicit RETURNING after full statement success. Autocommit also requires durable commit acknowledgment. |

An owned PreparedStatement carries its connection identity, SQL, and reusable compilation products. On reuse, check bound object IDs, catalog version, and parameter type signature inside the execution transaction. Rebind from retained SQL if stale. Plans hold parameter slots or key-bound expressions. Instantiate bounds from current values every time. Rebinding project_id from 7 to 8 must address the new range. Before admission, an uncached autocommit write may parse and check parameter shape. Confirm names and final types after obtaining its transaction. Private DDL and rollback to a savepoint invalidate affected private plans. A transaction-local generation counter or clearing local bindings prevents reuse of stale column positions after DDL rollback. Old read transactions bind against their own snapshots. Initial plan reuse is connection-local.

## Read path

```mermaid
flowchart TD
    B["Obtain valid plan in current transaction"] --> P{"Access path?"}
    P -->|"Full primary key"| G["Get row"]
    P -->|"Index range"| I["Scan index entries"]
    P -->|"Table scan"| T["Scan row prefix"]
    P -->|"Full non-NULL unique key"| U["Get unique guard"]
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

A scan returns a candidate, exhaustion, or a read error. Ordinary index keys and their primary-key suffix may supply all columns needed by projection, the residual filter, and order comparison. Apply filters that depend only on the index before fetching additional columns. A full non-NULL unique-key equality lookup can get the primary key from `mq_unique`. A child operator can stop early for LIMIT only when subsequent operators cannot discard rows, reorder them, or change cardinality in a way that affects the result. Both inputs of ordinary and index nested-loop joins use the same transaction. The plan must prove any assumed JOIN or GROUP BY output order. Retain unselected filter and sort columns internally until the responsible operator consumes them.

`EXPLAIN` returns a text row without executing the described SQL statement. It identifies the actual physical lookup key columns, effective equality and range terms, available columns, base-row versus index-only access, scan direction, residual/join/group filters, sorting, OFFSET, and the position of LIMIT. Parameter bounds remain `$n` references; outer-column bounds use their bound column position. Large literal text or binary values are summarized by length. A unique lookup reports only the unique guard key as its address, even when an additional primary-key condition must be checked as a residual. A LIMIT after a sort or group is explicitly distinct from stopping after qualifying output. The [public EXPLAIN regression](../../tests/queries.rs) checks these descriptions and verifies that explaining an UPDATE does not mutate data.

Basic GROUP BY accepts bound expressions, output positions and unambiguous output aliases. When an input column and a projection alias have the same name, GROUP BY resolves the input column first; ORDER BY resolves an unambiguous output name first. Positional references must address an actual output column, and aggregate expressions cannot be grouping keys. Numeric conversion overflow is distinct from an invalid textual representation. The PostgreSQL 18.1 differential includes these cases and the minimum signed BIGINT remainder boundary.

### Verify a LIMIT with four index entries

Take `task(id INTEGER PRIMARY KEY, project_id INTEGER NOT NULL, picked BOOLEAN NOT NULL)` and ordinary index `task_project(project_id)`, object ID 9. The rows in `(id, project_id, picked)` order are `(10,7,false)`, `(20,7,false)`, `(25,8,true)`, `(30,7,true)`, and `(40,7,true)`.

Let `E(x)` encode a non-NULL INTEGER index component. For example, `E(7) = 00 80 00 00 07` and `E(10) = 00 80 00 00 0A`. Object IDs are big-endian u64, so the prefix is `P = 00 00 00 00 00 00 00 09 | 00 80 00 00 07` with the vertical bar marking a field boundary. The minimum INTEGER encodes as `00 00 00 00 00`, -1 as `00 7F FF FF FF`, and 0 as `00 80 00 00 00`. A nullable index component encodes NULL as the single byte `01`, after all non-NULL integers. Scanning `[P, successor(P))` produces suffixes `E(10), E(20), E(30), E(40)`. With project_id fixed, primary-key suffix order satisfies ascending id.

```sql
SELECT id FROM task WHERE project_id = $1 ORDER BY id LIMIT 2;
SELECT id FROM task WHERE project_id = $1 AND picked = TRUE ORDER BY id LIMIT 2;
```

Bind 7 to both. The first query returns 10 and 20 after two index visits and zero row gets. The second returns 30 and 40 after four visits and four row gets. The entry for 25 is outside this prefix. Rebind 8 to the first prepared query to get only 25 and bind 9 for an empty result. Count logical records obtained by the operator. Tree-page visits and comparisons used to position the iterator are separate. A forced table scan must produce the same answer. Injecting an error into a required row fetch must return a read error.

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
    Q -->|"Autocommit"| K["Return after successful Immediate commit"]
    A -.->|"Budget or scan error"| Z["Handle statement failure"]
    C -.->|"Constraint failure"| Z
    E -.->|"Storage error"| Z
    F -.->|"Result budget exceeded"| Z
```

1. **Fix the targets.** A full primary-key equality UPDATE/DELETE locates one candidate. For index-driven modification, first store the target primary keys and data needed by SET, WHERE, RETURNING, and index maintenance. Process each target at most once. All right-hand SET expressions use the row's old values. The statement sees the transaction's previous statements. INSERT receives target rows from input and still verifies primary-key uniqueness.
2. **Derive changes.** Check NOT NULL, CHECK, primary key, non-NULL unique guards, and foreign keys. Distinguish an unchanged unique key still owned by this row from a key owned by another primary key. DO NOTHING leaves a row alone when the specified conflict target matches. Child insertion probes the parent key. Parent deletion or key update probes the child index prefix. Keep checks and writes in one transaction.
3. **Apply edits.** Generate a bounded collection of key changes and projected result values per row. Skip an index when its components and the primary key remain equal. A primary-key move must relocate the row and every auxiliary entry carrying the old key. A matched same-value UPDATE retains its affected count and RETURNING rows. Route all physical mutations, including DDL catalog and index edits, through the savepoint-aware transaction entry. Reuse each physical table handle within an execution scope.
4. **Deliver or fail.** An ordinary error before autocommit commit causes rollback. A native commit error may be a confirmed rollback or an unknown outcome. An ordinary explicit statement error enters Failed until full rollback or a successful rollback to a savepoint. Handle persistent storage faults separately. Reserve the RETURNING buffer before delivery and expose rows only after full statement success, with the additional commit condition for autocommit. [Commit rules](transactions.md)

An exact primary-point, key-preserving UPDATE can bypass the multi-target materialization path. Binding proves that assignments cannot touch primary, secondary or foreign-key columns. The target key and any residual predicate still determine the same candidate, all assignments evaluate against the old row before replacements are installed, and row-local constraints run even for no-op updates. Reserve replacement, encoded-row and RETURNING memory at the phases when it is live. The ordinary transaction put still handles savepoint before-images and backend write dependencies. Rebind the proof after transactional catalog changes. Common fixed-width physical keys and small encoded rows use inline buffers without changing their persisted byte format; wide values spill to owned heap allocations.

## Milestone evidence

| Stage | Deliverables | First assertions |
|---|---|---|
| M1 | Parameter signature, bound object IDs, primary-key plan, and row-key vectors | A primary-key point lookup seeks one row. Scope errors precede mutation. The minimum INTEGER and NULL sort correctly. |
| M2 | EXPLAIN, operation counts, range, lookup, and covering scans, bounded DML and RETURNING | The example achieves 2/0 and 4/4 visits/gets. Updating an unrelated column causes zero index writes. Moving an indexed value during a scan updates each target once. |
| M3 | Differential results against full scan on the same snapshot and PostgreSQL 18, plus cross-table fault reports | Fix C collation and parameter types. Compare sequences for total order, multisets within tied groups, and multisets for unordered queries. Rows, indexes, and unique guards agree after recovery. |

Public SQL planning and its counters remain M2 acceptance items. A native probe ran the same two physical paths and checked their 2/0 and 4/4 counts against the key layout. [Reproducible probe](../research/reference_probe.rs)
