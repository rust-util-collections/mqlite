# Results for implemented SQL optimizations

An eight-round, single-connection Linux x86_64 comparison used the same data, queries and result checks before and after the SQL planner and executor changes. The table gives the median of the per-round median service times. The fixture contained 2,048 rows. Run the current diagnostic with `cargo run --release --locked --example query_operators`.

| Query in the paired study | Before | After | Change in the work performed |
|---|---:|---:|---|
| Selective predicate on a secondary index | 244.64 µs | 71.44 µs | Checking the predicate in the index reduced base-row lookups from 256 to eight. |
| Projection of 33 positions from a 64-column row | 1.49 µs | 0.70 µs | Prepared output positions let the decoder scan the row once, including duplicate and reordered projections. |
| Grouped `COUNT` | 602.89 µs | 404.40 µs | The covered plan visited 2,048 index entries with zero base-row lookups. |
| Unordered top eight with offset four | 858.38 µs | 705.07 µs | Sorting retained at most 12 candidates between iterations while examining all 2,048 rows. |

An already-covered range measured 1.075 µs before and 1.080 µs after. The implementation and its regression tests define when each optimization applies. [Query execution reference](../reference/query-engine.md) · [Access-path tests](../../tests/access_paths.rs) · [Resource-limit tests](../../tests/resource_limits.rs)
