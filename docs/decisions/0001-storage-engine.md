# ADR 0001 · MMDB is the storage engine

mqlite builds against the companion MMDB engine (`perf/cold-read-and-multicore-scaling`, [MMDB PR #4](https://github.com/rust-util-collections/mmdb/pull/4)). Creating a database exclusively claims a new directory. Opening the database checks its identity, logical format version (`2`) and required feature bits, adopting existing manifest prefix geometry when opening an initialized store. The application supplies a path and resource limits through `DatabaseOptions`.

MMDB provides ordered binary keys, 9-byte SST prefix filters, sharded Clock block caching, zero-allocation borrowed scalar reads (`with_value`), grouped pinned lookups (`get_many_pinned_into`), immutable read snapshots, fused durable batch commit plus snapshot capture (`write_and_snapshot`), WAL synchronization, flush and compaction. mqlite owns SQL semantics, snapshot-scoped `ReadCache` and `CatalogCache`, private writes, savepoints, predicate dependencies, serializable validation and reply classification. A successful write has crossed both durable commit and SQL snapshot publication. Independent writers may overlap; a conflict yields SQLSTATE 40001.

Physical restore and verified logical import publish fresh directories in format version 2 (`mmdb-v2`). [Transaction contract](../reference/transactions.md) · [Lifecycle](../reference/lifecycle.md) · [Compatibility fixture](../../tests/fixtures/README.md)

Native group-level commit telemetry is exposed through `WriteReport` (`write_with_report` / `write_and_snapshot_with_report`) without altering ordinary write semantics or `CommitUnknown` classification. [MMDB durable write report](../proposals/mmdb-durable-write-report.md)
