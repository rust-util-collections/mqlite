# ADR 0001 · MMDB is the storage engine

mqlite builds against the published MMDB 6.0.5 crate. Creating a database exclusively claims a new directory. Opening the database checks its identity, logical version and required feature bits. The application supplies a path and resource limits through `DatabaseOptions`.

MMDB provides ordered binary keys, immutable read snapshots, atomic write batches, WAL synchronization, flush and compaction. mqlite owns SQL semantics, private writes, savepoints, predicate dependencies, serializable validation and reply classification. A successful write has crossed both durable commit and SQL snapshot publication. Independent writers may overlap; a conflict yields SQLSTATE 40001.

Physical restore and verified logical import publish fresh directories. Existing MMDB v1 stores retain their metadata, key-space prefixes and row encoding. [Transaction contract](../reference/transactions.md) · [Lifecycle](../reference/lifecycle.md) · [Compatibility fixture](../../tests/fixtures/README.md)

Native experiments and proposed APIs are evaluated separately from the pinned dependency. [Durable write tracing and WAL sealing](../proposals/mmdb-durable-write-report.md) · [Cold point-read proposal](../proposals/mmdb-cold-point-read.md) · [Release performance gate](../reference/performance-acceptance.md)
