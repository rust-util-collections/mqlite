# Rust modules, dependencies, and ownership

Author: `ktmlm <hui.fan@mail.ru>`. The proposed implementation uses a single `mqlite` library crate. Application behavior follows the [system design](../design.md).

## Module boundaries

An arrow means the source module depends on the destination. Plans feed data to the executor, and errors propagate back to the session. The modules exchange typed values and transaction-scoped views.

```mermaid
flowchart TD
    API["lib: public API"] --> DB["database: file lifecycle"]
    API --> S["session: connections and results"]
    S --> DB
    S --> SQL["sql: parsing and entry classification"]
    S --> P["plan: binding and access paths"]
    S --> EX["exec: operators and mutations"]
    S --> TX["txn: admission and transaction views"]
    EX --> P
    EX --> C["catalog: SQL objects"]
    EX --> TX
    P --> SQL
    P --> C
    C --> TX
    DB --> TX
    DB --> ST["storage: files and byte access"]
    TX --> ST
    ST --> R["redb 5.0.0"]
```

| Location | Input and output | Responsibility |
|---|---|---|
| `src/database.rs` | Path and options to shared database handle and connection registration | Coordinate create, open, draining for cold backup, and close. Own the lifecycle, writer queue, and backend. |
| `src/session.rs` | SQL text or prepared handle, parameters, and entry method to row count, cursor, or error | Use a common state machine for SQL transaction commands and Rust guards. Select the transaction, release resources, and reply to the caller. |
| `src/sql/` | SQL text to `ParsedStatement` | Determine statement type, parameter positions, and presence of result columns. Parsing can precede writer admission. |
| `src/plan/` | AST, parameter types, and current catalog to `BoundStatement` and `PhysicalPlan` | Bind object IDs, types, and catalog versions. Choose predicates, projections, and physical operators. Plans own their data independently of pages and connections. |
| `src/exec/` | Plan, parameters, and current transaction to row stream or affected count and buffered results | Apply type rules, constraints, and statement budgets. Derive the old row, new row, and associated index changes for each mutation. |
| `src/catalog.rs` | Names or object IDs and current transaction to table and index descriptors | Modify catalog and row data in the same transaction. Plans bound against private DDL stay inside that transaction. |
| `src/txn/` | Session requests to admission guards, transactional reads and writes, savepoints, and commit results | Apply before-image handling to all five physical tables. Map native failures to distinct outcomes. |
| `src/storage/`, `src/types.rs`, `src/error.rs` | Logical keys and values to encoded bytes and bounded access | Share SQL types, object IDs, and public error types across modules. Keep redb transactions, tables, guards, and logical format handling inside the adapter. |

`txn` defines the admission state and guard. `database` owns the shared instance. Returning a ticket acts on that shared state, avoiding a dependency from `txn` back to `database`.

Planning and execution use logical identifiers such as `TableId` and `IndexId`, typed values, and encoded bounds. Read/write view enums and statically dispatched functions suffice for the initial backend. An MMDB prototype can reuse logical encoding, transaction histories, and public API tests. Any candidate must provide consistent point and range reads, atomic mutation, and explicit acknowledgment semantics within a transaction. [Storage decision](../decisions/0001-storage-engine.md)

## Calling conventions

These public signature sketches omit fields and method bodies. Examples and compile tests use the crate root. `Input` can reference SQL text or a prepared handle associated with a connection. `Params` borrows parameters for one call. `Result` carries mqlite's error type.

```rust
impl Database {
    pub fn create_new(path: &Path, options: DatabaseOptions) -> Result<Self>;
    pub fn open(path: &Path, options: DatabaseOptions) -> Result<Self>;
    pub fn connect(&self) -> Result<Connection>;
    pub fn close(&self) -> Result<()>;
}
impl Connection {
    pub fn prepare(&mut self, sql: &str) -> Result<PreparedStatement>;
    pub fn transaction(&mut self, mode: Mode) -> Result<Transaction<'_>>;
    pub fn with_transaction<T>(&mut self, mode: Mode,
        body: impl FnOnce(&mut Transaction<'_>) -> Result<T>) -> Result<T>;
    pub fn execute(&mut self, input: Input<'_>, args: Params<'_>) -> Result<u64>;
    pub fn query(&mut self, input: Input<'_>, args: Params<'_>) -> Result<Rows<'_>>;
}
impl Transaction<'_> {
    pub fn execute(&mut self, input: Input<'_>, args: Params<'_>) -> Result<u64>;
    pub fn query(&mut self, input: Input<'_>, args: Params<'_>) -> Result<Rows<'_>>;
    pub fn commit(self) -> Result<()>;
    pub fn rollback(self) -> Result<()>;
}
impl Rows<'_> {
    pub fn next(&mut self) -> Result<Option<RowRef<'_>>>;
}
```

The output lifetime of `Rows` borrows the executor mutably. The cursor owns any plan, instantiated bounds, or parameter values it needs across calls, so temporary SQL text and parameter slices can expire. A `PreparedStatement` owns its connection identity token independently of the connection. A dedicated `Arc` can preserve identity across close and reopen without pinning a native transaction. The caller can prepare a statement and later execute it in a transaction on the same connection. `with_transaction` and `query_optional` share the core dispatch and error mapping. [Public API behavior](../design.md#3-rust-api-and-connection-lifecycle)

The proposed internal signatures specify ownership at each stage.

```rust
// plan
fn bind(ast: &ParsedStatement, args: &ParamTypes, catalog: &CatalogView<'_>)
    -> Result<BoundStatement>;
fn plan(stmt: &BoundStatement) -> Result<PhysicalPlan>;

// txn: the callback reads while the native guard is valid. R can own decoded data.
impl TxnView<'_> {
    fn with_value<R>(&self, table: PhysicalTable, key: &[u8],
        read: impl for<'v> FnOnce(Option<&'v [u8]>) -> Result<R>) -> Result<R>;
}

// txn: reserve budget and capture any savepoint before-image before mutation.
impl WriteTxn {
    fn apply_edit(&mut self, edit: PhysicalEdit<'_>) -> Result<()>;
}
```

A prepared handle owns its SQL, parameter description, and connection identity. Before reading or writing application data, check ownership, object IDs, and the catalog version visible to the execution transaction. `Rows::next` lends the current row. Callers may copy selected values into `OwnedRow` to keep them beyond the next step. Account separately for working memory, result buffers, and savepoint before-images.

## Ownership of query results

| Source | Representation in safe Rust | Release |
|---|---|---|
| Autocommit or explicit read-only SELECT | Build `ReadOnlyTable::range_owned` on the fixed snapshot as needed. Retain the owned range and guards for the current row. `RowRef` borrows this step of the cursor. A point read can decode under a local guard. | Exhaustion, close, or drop releases the autocommit cursor's ranges and guards. An explicit read transaction continues to hold its snapshot. |
| SELECT in an explicit read/write transaction | `Rows` exclusively borrows the executor. Each operator saves its position. Across calls, buffer only a bounded batch of needed columns and the last complete physical key, then release the table borrow. Continue forward with an exclusive lower bound or backward with an exclusive upper bound, retaining the original opposite endpoint. Advance using the last examined key even when every candidate is filtered. Limit candidate count and working bytes, and reject a single item exceeding the budget. Track each side of a self-join separately. | Open one handle for a given write table per execution scope. `Rows` owns buffered data and controls the lifetime of each `RowRef`. End the cursor before issuing another statement in that transaction. |
| DML RETURNING | Buffer owned projected values within budget. Explicit transactions deliver after the whole statement succeeds. Autocommit also waits for a confirmed native commit. | The result buffer owns its rows. The autocommit writer has released admission before application iteration. |

A write table borrows its `WriteTransaction`, and its iterator borrows the table. Owning all three in one struct would require self-reference. Scoped table access and continuation keys keep the original transaction, including its own writes, visible between calls. A self-join can buffer an owned outer row, release that table handle, and reopen the same physical table for inner matches. Reset the inner range for each outer row and retain legitimate SQL duplicates. Nested-loop joins also retain the outer row and inner position. Sorting, grouping, and LIMIT preserve their own bounded state and any prefetched rows. An `OwnedRange` on a read transaction and its yielded guards can each keep the snapshot alive, so raw guards stay inside the adapter. [redb write table interface](https://github.com/cberner/redb/blob/0d53424a7e0a38b2665e4d41f40bb6372da953ad/src/transactions.rs#L1514-L1529), [owned read ranges and values](https://github.com/cberner/redb/blob/0d53424a7e0a38b2665e4d41f40bb6372da953ad/src/table.rs#L715-L755)

**Acceptance.** The public example must prepare a statement and then borrow its connection for a transaction. Compile-fail tests retain a row while advancing its cursor, retain a cursor while mutating its transaction, and retain a cursor while consuming its transaction for commit or rollback. Require the borrow rejection independently of diagnostic number. After release, writing and commit can proceed. Another connection may read while an explicit writer is active and can write alongside a read-only snapshot. Exercise forward and reverse continuation, read-your-writes, early drop, and an old snapshot during concurrent updates. Separate seeks, examined keys, and output rows in the read counters to expose batching costs.
