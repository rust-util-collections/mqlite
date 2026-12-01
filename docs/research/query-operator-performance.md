# Results for implemented SQL optimizations

The MMDB 6.0.5 measurements used these conditions:

- One connection pinned to one AMD EPYC 9474F CPU on Linux x86_64.
- The baseline was `de53441`.
- Both builds ran the same prepared queries against reopened databases on local Btrfs, with 2,048 rows per table.
- Each sample included iteration, checking every returned field and closing the cursor.
- The table gives the median of eight round medians after warmup.

Run the current diagnostic with `cargo run --release --locked --example query_operators`. [Original study and paired measurements](https://github.com/rust-util-collections/mqlite/blob/62fb936b88ea4fea8ac979e15f3b64900a7cd3ec/docs/research/query-operator-performance.md)

| Query in the paired study | Before | After | Change in the work performed |
|---|---:|---:|---|
| Selective predicate on a secondary index | 244.64 µs | 71.44 µs | Checking the predicate in the index reduced base-row lookups from 256 to eight. |
| Projection of 33 positions from a 64-column row | 1.49 µs | 0.70 µs | Prepared output positions let the decoder scan the row once, including duplicate and reordered projections. |
| Grouped `COUNT` | 602.89 µs | 404.40 µs | The covered plan visited 2,048 index entries with zero base-row lookups. |
| Unordered top eight with offset four | 858.38 µs | 705.07 µs | Sorting retained at most 12 candidates between iterations while examining all 2,048 rows. |

An already-covered range measured 1.075 µs before and 1.080 µs after. The implementation and its regression tests define when each optimization applies. [Query execution reference](../reference/query-engine.md) · [Access-path tests](../../tests/access_paths.rs) · [Resource-limit tests](../../tests/resource_limits.rs)
