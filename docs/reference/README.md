# Engineering reference

Use the [system design](../design.md) for the public SQL contract and the guides below to trace its implementation.

| Question | Guide |
|---|---|
| What owns a connection, prepared statement, cursor or snapshot? | [Rust modules and ownership](architecture.md) |
| When does a writer acquire its view? What can the caller infer from a commit error? | [Transactions, admission and savepoints](transactions.md) |
| Which keys does a query visit? When can a scan stop at `LIMIT`? | [Planning and execution](query-engine.md) |
| How are catalog, row and index keys encoded? | [Physical storage format](storage-format.md) |
| How does a database become durable, and how is a backup or import published? | [File lifecycle and recovery](lifecycle.md) |
