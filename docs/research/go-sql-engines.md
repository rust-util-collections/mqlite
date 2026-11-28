# What mqlite can learn from Go SQL engines

At mqlite revision `de53441`, the clearest opportunity is to evaluate an index-resident filter before fetching a row needed only for output. A second opportunity is to keep only the columns a group needs. Both showed up through the public Rust API on redb and MMDB. The observations below are operation counts and memory-limit outcomes. Latency and throughput gains still require measurement.

## Implementations examined

| Implementation | Why it is relevant |
|---|---|
| [ChaiSQL](https://github.com/chaisql/chai/blob/e53516f8185cac23ea7437592022c5852adc01fd/README.md) | Pure Go embedded SQL over Pebble. Its index cursor and lazy row separate identifying a candidate from reading the table. |
| [go-mysql-server v0.20.0](https://github.com/dolthub/go-mysql-server/blob/5d724882692f259bcd232753076f18e38343dec8/README.md) | A pure Go MySQL execution layer with pluggable storage. Its Top-N implementation is directly comparable to mqlite's sort operator. |
| [immudb v1.9.5](https://github.com/codenotary/immudb/blob/86e956fc33214c0f69154587908446d15cc22a88/embedded/sql/grouped_row_reader.go#L184-L228) | Its embedded Go SQL layer aggregates adjacent rows once the planner establishes their grouping order. |
| [Dolt v1.59.0 tuple codec](https://github.com/dolthub/dolt/blob/71a64fcacd1adc5f5b74c9b70c961707d60df6e7/go/store/val/tuple.go#L38-L64) | A Go storage implementation used with go-mysql-server. Its field offsets illustrate the space cost of random access within a row. |

With `CGO_ENABLED=0`, ChaiSQL's `TestEncoding` and `TestIndexScan` passed with its declared Go 1.25 toolchain, and immudb's `TestGroupedRowReader` passed with Go 1.27.3. The Dolt, go-mysql-server and Pebble observations are from the pinned source.

### Filter on the index before fetching the base row

ChaiSQL's index iterator returns a key-backed `LazyRow`. The first column access can load the base row, which the object then reuses. mqlite already goes further for fully covered queries. The missing case is **a covered filter with an uncovered projection**. Its secondary index entry already contains the indexed values and primary-key suffix. Both the streaming scan and the short-range scan fetch the base row as soon as `access.covered` is false. The residual predicate runs downstream. [ChaiSQL index scan](https://github.com/chaisql/chai/blob/e53516f8185cac23ea7437592022c5852adc01fd/internal/stream/index/scan.go#L148-L165) · [LazyRow](https://github.com/chaisql/chai/blob/e53516f8185cac23ea7437592022c5852adc01fd/internal/database/row.go#L25-L69) · [mqlite scans](../../src/exec/scan.rs)

**Local probe.** Create `t(id INTEGER PRIMARY KEY, bucket INTEGER, note TEXT)` with an index on `bucket`. Insert IDs 1 through 64, all in bucket 7, with notes `row-1` through `row-64`. Execute each query and exhaust its cursor. Read `Rows::stats()`. Both backends gave the same results.

```sql
SELECT id   FROM t WHERE bucket=7 AND id % 32=0 ORDER BY id LIMIT 2;
SELECT note FROM t WHERE bucket=7 AND id % 32=0 ORDER BY id LIMIT 2;
```

| Projection | Result | Index entries visited | Base-row lookups |
|---|---|---:|---:|
| `id` | 32, 64 | 64 | 0 |
| `note` | row-32, row-64 | 64 | 64 |
| Covered ID scan, then two primary-key lookups in one read-only transaction | row-32, row-64 | 64 | 2 |

The last row is a control using today's public API. Read and drop the ID cursor, then reuse `SELECT note FROM t WHERE id=$1` for each returned ID inside the same transaction. It returned identical notes with 62 fewer logical row lookups on each backend. A single-statement implementation could avoid the extra SQL calls.

**First experiment.** Start with single-table, read-only plans where the *whole* residual can be evaluated from the index and primary-key suffix. Keep its original expression and SQL NULL/error semantics. Fetch the base row only after the residual yields TRUE. The target for the second query is **64 visits and 2 lookups**. Check selective and unselective filters, both scan paths, reverse order, OFFSET and old snapshots. Count LIMIT after all applicable filters. Extending this to optimistic writers also requires verifying point and range dependencies. [Access selection](../../src/plan/access.rs) · [Expression evaluation](../../src/expr.rs) · [MMDB transaction view](../../src/storage/mmdb_store.rs)

### Keep group state proportional to the aggregate

immudb's planner checks whether index order covers the grouping columns and arranges a sort when needed. Its group reader updates one current group and emits it at the next boundary. mqlite currently disables covering access for grouped plans. Its hash table stores the group key, a clone of the entire first input row and the aggregate values for each group. [immudb scan selection](https://github.com/codenotary/immudb/blob/86e956fc33214c0f69154587908446d15cc22a88/embedded/sql/stmt.go#L3309-L3381) · [Group reader](https://github.com/codenotary/immudb/blob/86e956fc33214c0f69154587908446d15cc22a88/embedded/sql/grouped_row_reader.go#L184-L228) · [mqlite planner](../../src/plan/mod.rs) · [mqlite group state](../../src/exec/query.rs)

**Local probe.** Use the schema above and a 16 KiB statement memory budget. Insert 64 IDs with `bucket = id % 8` and index `bucket`. Run `SELECT bucket, COUNT(*) FROM t GROUP BY bucket ORDER BY bucket`. With one ASCII byte in each `note`, each backend returned eight groups of eight. With 4,096 ASCII bytes in each `note`, both returned `ResourceLimit`. Both plans showed `TableScan → Aggregate → Sort`. The query never references `note`.

**First experiment.** Retain only the bound values needed for grouping, projection, HAVING and final ordering, plus the aggregate state. Re-run both inputs under the same budget. A second experiment can exploit an index that proves each group is contiguous. Restrict the first streaming implementation to simple grouped columns on one source. Check nullable keys, empty input, aggregate overflow, HAVING and incompatible output order. Ordered input bounds the number of *active groups*. A later sort can still require output buffering.

### Bound sorting for a small LIMIT

go-mysql-server rewrites a sort followed by a finite limit into Top-N, with a heap capacity based on `OFFSET + LIMIT`. It consumes the input, discards worse candidates and puts the retained rows in output order. mqlite already stops early when an index supplies the required order. For an unordered input it currently builds every output row and sort key, sorts the entire vector and then applies OFFSET and LIMIT. [Go planner rule](https://github.com/dolthub/go-mysql-server/blob/5d724882692f259bcd232753076f18e38343dec8/sql/analyzer/topn.go#L24-L55) · [Go heap operator](https://github.com/dolthub/go-mysql-server/blob/5d724882692f259bcd232753076f18e38343dec8/sql/iters/rel_iters.go#L77-L109) · [mqlite materialization](../../src/exec/query.rs)

The existing resource test expects an unordered `ORDER BY score DESC LIMIT 3` over 64 rows to exceed a 1 KiB budget. It passed on both backends. A bounded operator still examines every qualifying input, but retains at most `OFFSET + LIMIT` candidates between iterations. Charge actual live bytes, including variable-width values and the incoming candidate. Use checked arithmetic and the existing ordering and NULL rules. Compare with full sort using a unique tie-breaker, and keep a separate case that genuinely exceeds the budget. Measure peak bytes and comparisons as well as elapsed time. [Resource-limit regression](../../tests/resource_limits.rs)

### Try a projection map before changing the row format

Dolt packs field data together and follows it with offsets and a field count. It can slice out field `i` by reading adjacent offsets. Its 16-bit offsets and NULL conventions are choices tied to that format. mqlite already borrows TEXT/BYTEA from pinned bytes for eligible read-only primary-key lookups. Its `project_fields` validates the entire row and scans the projection list for each physical column. A prepared mapping from physical column to output positions could reduce this bookkeeping from O(columns × projections) to O(columns + projections), preserve duplicate and reordered projections, and keep the v1 bytes and corruption checks. [Dolt tuple access](https://github.com/dolthub/dolt/blob/71a64fcacd1adc5f5b74c9b70c961707d60df6e7/go/store/val/tuple.go#L155-L181) · [mqlite projection decoder](../../src/storage/codec.rs) · [Point-read fast path](../../src/exec/mod.rs)

Compare the existing four-column benchmark row with 32- and 128-column rows. Vary projection width, position, NULL density and text length. Measure decode CPU, allocations and end-to-end p99 separately for resident and large working sets. A persisted offset directory would also increase bytes per row and affect cache density. Consider one only if the cheaper mapping leaves field location as a measured bottleneck.

### Attribute durable-write tails before tuning group size

Pebble v2.1.0, ChaiSQL's underlying Go KV engine, exposes per-batch durations for semaphore waits, write stalls, WAL rotation and commit waiting. mqlite already records writer admission, hold and commit histograms. Its MMDB coordinator already has a direct uncontended path and groups contended requests. For a slow commit, sample queue wait, validation and batch assembly, time inside the native WalSync write, snapshot publication and group size. A native write call includes work beyond the physical sync. Keep the successful acknowledgment after durability and publication. [Pebble batch statistics](https://github.com/cockroachdb/pebble/blob/451c77383b40f6ebe64f9e3163862641be965f1f/batch.go#L389-L427) · [mqlite writer counters](../../src/txn/admission.rs) · [MMDB coordinator](../../src/storage/mmdb_store.rs)

## Priorities for the project

For application queries, start with delayed base-row lookup and compact group state. Both have small, reproducible acceptance cases. Top-N is useful when a workload has bounded unordered sorts. For the release workloads, prioritize point-read profiling and commit-stage timing. The registered short-range query already projects only the indexed primary-key suffix. Grouping and unordered Top-N do not exercise that path. The archived 60-scenario MMDB candidate diagnostic exceeded its individual regression caps on latency cells, including large point reads and some durable writes. Its single short round cannot identify a cause or establish a release pass. [Benchmark SQL](../../benchmarks/src/adapter.rs) · [Candidate diagnostic](performance-diagnostics.md#complete-60-scenario-candidate-diagnostic) · [Release protocol](../reference/performance-acceptance.md)
