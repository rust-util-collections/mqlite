# Proposal · Execution, commit and MMDB storage structures

**Status.** Proposed. This document does not change supported SQL, isolation, durability, `#![forbid(unsafe_code)]`, or the pinned MMDB 6.0.5 dependency. Items 1–7 target `mqlite` and its store configuration. Items 8–12 integrate companion MMDB-side candidates derived from inspecting MMDB 6.0.5 (`bbfd67e`) and `5b10334`, linking the focused native proposals. [Cold point reads](mmdb-cold-point-read.md) · [Durable write tracing](mmdb-durable-write-report.md)

The question is which structures, defaults and algorithms across `mqlite` and MMDB account for the remaining gaps against SQLite and Turso, and which general SQL-engine gaps remain outside the six M3 families. Each item below names the structure, the operation that walks it, the evidence class, and the change to measure. A hypothesis is not a measured cause.

## What the current measurements already assign

The registered comparison uses one million rows, about 256 bytes of payload, a 16 MiB `cache_size`, and six families. Independent calibration is complete and has no accepted score. [M3 run](../research/m3-acceptance.md) · [Protocol](../reference/performance-acceptance.md)

| Observation | What it fixes in this proposal |
|---|---|
| Large-set point reads at one, two and four connections reached about 68–90% of SQLite and 68–75% of Turso. Four-reader scaling on stock MMDB 6.0.5 was only 2.58× (562k vs 218k rps) with an 18.2 µs p99. The hot set beat both baselines. | The large-set gap is driven by cold SST lookup CPU/allocation, multi-core read contention inside MMDB, and a starved 4 MiB native block cache. SQL-only operator work will not close this cell on its own. |
| A matched read that decoded and checked every payload byte put public SQL at 90.5–92.4% of a pre-bound native lookup. The single-reader gap was about 10.5%. | Per-statement SQL work is visible and bounded on that point shape (including double UTF-8 validation and autocommit read bookkeeping). Wider operators still decode every column into owned values. |
| Single-connection resident writes sit near both baselines on throughput, but single-write p99 trails SQLite (1.65–3.06 ms vs 1.06–1.35 ms), and occasional multi-millisecond spikes occurred. Batch writes at eight connections confirmed about 51,000 updated rows/s, left a 577 MiB file peak, and took 1.82 s to drain compaction. | Short commits are sync-bound, and upstream MMDB `5b10334` already tested and rejected skipping the same-group old-WAL seal. Batch write amplification is amplified by an LSM level-geometry mismatch and multi-target row cloning on indexed point updates. |
| Covered selective scans, grouping and wide point projection improved in the operator study after fewer base-row fetches and less copying. | Those wins are local. Owned-value decoding remains on joins, uncovered scans, short covered ranges, hash aggregation and sorts. [Operator study](../research/query-operator-performance.md) |

Default `cache_size` is 16 MiB. The store gives MMDB a write buffer and a block cache of `cache_size / 4` each (4 MiB in the release configuration) while leaving `target_file_size_base` (64 MiB), `max_bytes_for_level_base` (256 MiB) and `max_background_compactions` (1) at MMDB's 64 MiB-buffer defaults, and sizes a separate logical cache from `cache_size` (`cache_size / 8` = 2 MiB for points and `5/16` = 5 MiB for ranges). [Options](../../src/storage/mmdb_store.rs) · [Logical cache](../../src/storage/mmdb_cache.rs)

---

## Part I · mqlite execution, cache and commit structures

### 1. Owned values, duplicate UTF-8 validation and point-update materialization

`decode_row_into` turns every non-NULL TEXT and BYTEA into a new `String` or `Vec<u8>`, including columns the plan will not return. `Expr::eval` returns an owned `Value`, cloning on every column reference and allocating on variable-length parameters. [Codec](../../src/storage/codec.rs) · [Expressions](../../src/expr.rs)

One path avoids that copy: read-only exact primary-key projection stores `(source_column, output_slot)` pairs and decodes `Field` descriptors over pinned bytes. However, three concrete costs remain even on benchmarked paths:

- **Duplicate UTF-8 validation on `encoded_point`.** `project_fields` calls `std::str::from_utf8` on every `TEXT` column to validate the row, and `Field::value` calls `std::str::from_utf8(...).expect(...)` a second time on every `RowRef::get()` call. Because `mqlite` enforces `#![forbid(unsafe_code)]`, removing the second scan requires carrying the validated `&str` directly inside `RowRef` rather than re-validating byte offsets. [Field decoding](../../src/types.rs) · [Encoded point cursor](../../src/exec/mod.rs)
- **Covered `short_range` still builds full-width owned rows.** The M3 `range` path (`visit_range` + `short_range`) resizes a full-width `Vec<Value>` to `table.columns.len()` on every index entry, decodes equality-fixed columns that are not projected, runs recursive `Expr::eval`, and collects into a heap `Vec<Value>`. [Scan](../../src/exec/scan.rs) · [Short range](../../src/exec/query.rs)
- **Indexed `PrimaryPoint` `UPDATE` falls back to multi-target materialization.** `modify_rows` uses the single-target fast path only when `statement.key_preserving` is true. `BatchIncrement` (`UPDATE task SET value=value+1, bucket=bucket+1 WHERE id=$1`) updates an indexed column, so it materializes `targets: Vec<Vec<Value>>`, clones the full row (`old.clone()`, copying the 256-byte `payload` twice per row), and re-encodes `row_key` twice even though `PrimaryPoint` matches at most one row and the primary key does not move. [Mutations](../../src/exec/mutate.rs)
- **Other operators remain full-width owned.** `fetch_primary` allocates a fresh `Vec<u8>` key buffer on every candidate instead of reusing `KeyBytes`; nested loops allocate a new inner `Vec<Value>` on every step; `GROUP BY` hashes `Vec<Value>`; and `top_n` evaluates both output and sort expressions for every input before discarding losers. [Input rows and sort](../../src/exec/query.rs)

**Change.**

- In safe Rust, decode `encoded_point` (and small inline projections of at most four columns) during `Cursor` advance directly into inline `[ValueRef<'_>; 4]` slots borrowing the cursor's `StorageBytes`, keeping `std::str::from_utf8` to a single pass while still validating every unread column.
- Add compact index-column projection for `short_range` (skipping unused `Value::Null` slots and equality-fixed columns, using an inline `SmallVec` result buffer for small limits).
- Extend the single-target `PrimaryPoint` mutation path in `modify_rows` to cover non-PK indexed updates: mutate only changed columns in place, compute old/new index keys directly from the old/new column values without cloning untouched `TEXT`/`BYTEA` fields or allocating `targets`, and keep full validation and index maintenance intact.
- Extend `Field` / `ValueRef` evaluation to single-source scans and nested-loop levels, reuse `KeyBytes` in `fetch_primary`, and reuse one decode buffer per nested-loop level. Decode into an owned `Value` only when an operator must retain it past the current cursor step (group key, hash-join key, sort key, multi-target mutation, or caller-owned `OwnedRow`).

**Invariants.** `#![forbid(unsafe_code)]` stays enabled. A cursor step still validates the whole encoded row or index key before yielding, including unread columns. Expression errors, NULL ordering, integer overflow and `RowRef` borrow lifetimes stay unchanged. Read-write transactions continue to observe their private overlay before any subsequent `put`. Statement memory accounting still charges retained owned values and live borrowed bytes.

**Measure.** Repeat the operator study (narrow/wide point, covered range, selective index residual, eight-group aggregate, top-N sort), add a two-table indexed join and an uncovered selective range, and check M3 `point`, `range`, and `batch_write` CPU and allocations. Record allocated bytes, UTF-8 scan counts, and base-row gets.

### 2. Logical read cache: budget split, hint collisions, hashing and clock eviction

`ReadCache` keeps repeated row values and short index ranges. Point admission requires a second observation (`seen`) and fits half a shard; eviction removes `HashMap::keys().next()`, which repeatedly evicts whichever hot key happens to sit first in a shard's hash table. Range entries store at most 64 index keys with empty values and carry the snapshot epoch. [Cache](../../src/storage/mmdb_cache.rs)

Source inspection shows four structural problems larger than coverage alone:

- **Static budget misallocation.** Under the 16 MiB default, `ReadCache::ranges` claims **5 MiB** (`5/16`), larger than MMDB's entire **4 MiB** block cache (`1/4`). Because `ReadCache::publish` bumps the epoch on every commit, those 5 MiB are idle in `point`, `single_write`, and `batch_write` and invalidated on every commit of `read_heavy` and `transfer_mix`. Meanwhile, one million 280-byte rows across 8 KiB blocks require roughly 2.1–2.5 MiB for SST index leaves alone, leaving minimal room in MMDB's 4 MiB cache.
- **Direct-mapped `point_hints` thrashing (~11.7% of hot keys).** `point_hints` is a 1-way direct-mapped array of 32,768 `AtomicU64` tags. For 4,096 hot keys, birthday collisions affect roughly 481 keys (~11.7%). When two cached hot keys share a slot, `probe_point` skips the shard lookup on tag mismatch, falls through to MMDB, and on every second miss calls `insert_point` (which sees `contains_key == true` and overwrites the other key's hint), causing permanent ping-pong misses.
- **Repeated cryptographic hashing.** `ReadCache` uses `RandomState` (SipHash-1-3) twice per cache hit (`probe_point` and `HashMap::get`) and up to four times per insert (`probe_point`, `Cache::insert` shard selection, `HashMap::insert`, and `insert_point` hint update).
- **Narrow lookup coverage and `fill_cache` coupling.** `with_value` (used by index base-row fetches, unique guards, writer point reads, constraints and catalog reads) bypasses `ReadCache` and always passes MMDB's default `fill_cache = true`. However, simply passing `fill_cache = admit` on `fetch_primary` interacts with MMDB 6.0.5's `TableReader::point_value_with_probe`, where `fill_cache = false` also prevents cold SST index leaves from entering the native block cache (see item 9).

**Change.**

- Replace 1-way `point_hints` with a **4-way 16-bit tag bucket** packed into each `AtomicU64` (same 256 KiB footprint, reducing 4,096-key collision loss from ~11.7% to <0.001%).
- Compute one fast non-cryptographic hash per lookup (seeded per `ReadCache` instance) and reuse it across hint lookup, shard selection, and a pre-hashed shard table (`hashbrown::HashTable`).
- Rebalance the 16 MiB cache budget: shrink or adaptively cap `ReadCache::ranges` (e.g., 1–2 MiB, or share a unified logical cache pool) and give the recovered 3–4 MiB to MMDB's `block_cache_capacity` (measuring 4 vs 8 MiB native block cache within the same 16 MiB total budget).
- Widen `ReadCache::points` to `with_value` (after overlay miss and dependency recording) for `Rows` and `Unique` keys, keyed by full physical key (`table_byte || suffix`). Replace arbitrary eviction with a per-shard clock using a check-before-store `AtomicBool` (`if !refd.load(Relaxed) { refd.store(true, Relaxed); }`) so read hits stay under `RwLock::read()` without bouncing shared cache lines across 16 cores.
- Pass `fill_cache = admit` on `fetch_primary` **only after** MMDB decouples index-leaf caching from data-block `fill_cache` (item 9), so one-pass uncovered scans do not starve SST index leaves.

**Invariants.** A cached value is returned only when the caller's epoch is current and the full physical key matches. `publish` removes every changed `Rows` and `Unique` key before the new root is visible. Writer overlay and dependency tracking remain ahead of cache reads. Negative lookups stay uncached. Total logical + native cache stays within `cache_size`.

**Measure.** Hot-set hit rate (specifically verifying elimination of hint-collision misses), large-set point throughput/p99 across 1–16 connections, covered range throughput/p99, uncovered index residual `fill_cache` behavior, and `storage_stats` native/logical byte charges.

### 3. Writer scan cursor without 64-key batch copying

A read snapshot holds one `DBIterator` and lends borrowed native bytes. A writer's `RangeCursor` cannot hold a `RefCell` borrow of `Overlay` across steps, so it currently copies up to 64 `(Vec<u8>, Vec<u8>)` pairs per refill, re-seeks a fresh `DBIterator` on each refill, and appends a new dependency interval every 64 keys. [Overlay merge and writer cursor](../../src/storage/mmdb_store.rs)

Two observations from `session.rs` and `mutate.rs` simplify the fix:

- Public `Rows<'_>` holds `&mut TxnView`, so callers cannot execute a second write statement on the same transaction while a cursor is open. Within a single mutating statement, seeing that statement's own in-flight edits on the same table would violate statement-start snapshot semantics (Halloween problem); `modify_rows` therefore finishes scanning before writing, and `create_index` scans `Rows` while writing `Indexes`/`Unique`.
- Most writer scans touch a `PhysicalTable` that has **zero** uncommitted overlay edits in that transaction (for example, `create_index` scanning `Rows`, or a `SELECT` before a write).

**Change.**

- Maintain per-`PhysicalTable` edit counts (`edits_per_table: [usize; 5]`) on `Overlay`. When `edits_per_table[table] == 0`, let the writer's `RangeCursor` stream a retained `DBIterator` directly with zero key/value copies and zero overlay merge, recording one planned dependency interval at cursor creation.
- When `edits_per_table[table] > 0`, retain one `DBIterator` merged with lazy `BTreeMap::range` stepping over the overlay (tracking only the last yielded overlay key or a small lookahead chunk rather than eagerly snapshotting the entire interval, which wastes work under a small `LIMIT`). Record one planned dependency interval on open and stop copying native values unless retained under item 1.

**Invariants.** Merge order, tombstones (`None`), half-open bounds, statement budget enforcement, and planned-interval dependency tracking (covering early `LIMIT` stops and empty ranges) stay identical. If an internal caller ever modifies the same physical table while a cursor is open, detect the per-table generation change and fail explicitly or re-anchor deterministically without violating statement-start semantics.

**Measure.** An explicit write transaction scanning 1,024 index entries (with 0 local edits and with 64 local edits, with and without `LIMIT 20`) followed by a row update, plus `CREATE INDEX` build time. Compare service time, allocated bytes, and dependency interval count against the read-only scan control.

### 4. Commit coordination, lock traffic and conflict validation

On the write path, two distinct costs exist:

1. **Conflict validation scaling.** `Dependencies::intervals` is an unsorted `Vec<Interval>` checked linearly on insert and on every key in `observes`. `commit_group` clones every written key into a `BTreeSet<Vec<u8>>` while holding `Core.state`, then stores a `Vec<Vec<u8>>` per `History` record (one heap allocation per key). `Request::conflicts` always iterates `History.keys` to probe the request, even when a small request touches 3 keys and an intervening batch wrote 768 keys. [Dependencies and commit group](../../src/storage/mmdb_store.rs)
2. **Per-commit lock and allocation overhead on short writes.** A single-row write currently acquires `Admission.state` **four times** (`write`, `check_commit_allowed`, `finish_write`, `Permit::drop`) and `Core.state` **five to six times** (`begin_write`, `enqueue`, validate, publish, `release_commit`, `WriterLease::drop`). Even on the uncontended direct path (`writers == 1`), `commit()` heap-allocates `mpsc::sync_channel(1)` and `vec![request]` to reply to itself on the same thread. In `commit_group`, `Core.state` is also held while copying row payloads into `WriteBatch` and while `ReadCache::publish` acquires up to 32 shard write locks. [Admission](../../src/txn/admission.rs) · [Direct commit](../../src/storage/mmdb_store.rs)

Similarly, on the autocommit read path (`session.rs` + `txn/mod.rs` + `admission.rs`), each point query executes `Instant::now()`, `compare_exchange`, `Arc::clone(&connection.0)`, `Arc::clone(&admission)`, and `Arc::clone(&plan)`.

**Change.**

- Sort and merge overlapping or adjacent (`a.upper >= b.lower`, naturally bounded per `PhysicalTable` by byte 0) intervals in `Dependencies` on insert; test keys via binary search plus a short overlap check; coalesce past a per-writer interval cap into one conservative span per physical table and surface coalescing in stats.
- Pack each `History` record's sorted unique keys into one contiguous byte buffer plus an offset array, eliminating per-key heap allocations. Use **symmetric probing**: when `request.points.len() + request.overlay.len() < history.len()` and intervals are empty (or handled separately via merge-scan), binary-search the request's keys inside the packed `History` run instead of scanning all `History` keys.
- Move `WriteBatch` payload assembly out of `Core.state.lock()` (safe because `state.committing = true` serializes group commits) and keep `ReadCache::publish` out of the `Core.state` lock where ordering permits (preserving invalidation before `published.store`).
- On the uncontended direct commit path, execute validation, write, and publication returning `Result<()>` directly without allocating `mpsc::sync_channel(1)` or `vec![request]`. Fuse `finish_write` and `Permit::drop` in `Admission` into one lock acquisition, and check whether `check_commit_allowed` can be a lock-free `lifecycle` atomic load on the `Open` fast path.
- Trim autocommit read bookkeeping: avoid cloning `Admission` (`Arc`) on every `TxnView::begin` when borrowing the connection's registration, and evaluate whether `ReadActivity::started` can avoid per-query `Instant::now()` overhead or use a cheaper monotonic epoch.

**Invariants.** Conflict decisions (`40001`), absence dependencies, schema-version dependencies, history floor/trim fail-closed behavior, publish-before-reply ordering, `CommitUnknown` classification, and `Database::stats` / maintenance drain guarantees remain unchanged.

**Measure.** Concurrent disjoint point updates, 16-row indexed batches, single-connection `single_write` / `transfer_mix` CPU overhead, autocommit `point` SQL-vs-native gap (targeting reduction of the 10.5% single-reader gap), and a wide-scan writer committing under concurrent traffic.

### 5. Streaming aggregate and hash join

The planner currently passes `&[]` for ordering whenever `grouped == true`, forcing every `GROUP BY` through `HashMap<Vec<Value>, Group>`, and every multi-table join executes as a nested loop. [Planner](../../src/plan/mod.rs) · [Grouping and joins](../../src/exec/query.rs)

**Change.**

- **Streaming aggregate.** Recognize when the set of non-constant group columns matches a prefix of the chosen access path's remaining ordered columns **in any permutation** (stronger than `ORDER BY`, which requires exact order), using the same NULL/direction proof as `ordered`. Hold one active group, emit on key boundary, apply `HAVING` at flush, and allow **early `LIMIT` stop** when the scan also proves the requested `ORDER BY` (or no `ORDER BY` is present). Preserve empty-input behavior (1 row for ungrouped aggregates like `COUNT(*)`, 0 rows when `GROUP BY` is nonempty).
- **Hash join.** Use an in-memory hash join when the inner path is a scan, join predicates contain typed column equalities, and the build side fits within `statement_memory_limit` (retaining owned keys only from `ValueRef` where item 1 borrows them). If the build side exceeds budget mid-build (since `catalog.rs` has no table cardinality stats), drop the partial hash table cleanly before falling back to nested loop so memory is not double-charged.
- **Cross-width numeric hash canonicalization (required correctness invariant).** `Value` derives discriminant-sensitive `Hash` (`Value::Integer(1)` and `Value::BigInt(1)` hash differently), while `expr::compare` treats them as equal. Hash-join key building and probing **must** canonicalize mixed `INTEGER`/`BIGINT` join columns to a common `i64` representation before hashing and comparing, or `a.int_col = b.bigint_col` will silently drop matches.

**Invariants.** Output matches the nested-loop and hash-aggregate oracle on the same snapshot (ordered sequences for total orders, multisets otherwise). `COUNT`/`SUM` overflow, NULL-rejecting join equality, `HAVING`, `LIMIT`, `EXPLAIN` strategy labels, and plan-cache invalidation on private DDL stay unchanged.

**Measure.** Eight-group operator query, high-cardinality ordered `GROUP BY` (with and without `LIMIT`), selective and unselective two-table equality joins (including `INTEGER = BIGINT` join columns), and budget-fallback regressions. These improve general SQL coverage and do not move the M3 score.

### 6. Savepoint key deduplication and LSM level-geometry alignment

In `savepoint.rs`, each `Frame` stores `entries: Vec<BeforeImage>` plus a nested `seen: HashMap<PhysicalTable, HashMap<Vec<u8>, ()>>` that clones every key. Replacing `seen` with a single flat index table of offsets into `entries` (hashing `(table, key)`) removes both the duplicate key allocation and the nested map. [Savepoints](../../src/txn/savepoint.rs)

On the registered `batch_write` family, the dominant cost is **LSM write amplification**, and source inspection reveals a concrete configuration mismatch in `Store::options`:

- `mqlite` shrinks `write_buffer_size` **16×** below MMDB's default (from 64 MiB down to **4 MiB**), yet leaves `target_file_size_base` (**64 MiB**), `max_bytes_for_level_base` (**256 MiB**), and `max_background_compactions` (**1**) at MMDB's 64 MiB-memtable defaults. [Store options](../../src/storage/mmdb_store.rs) · [MMDB defaults](https://github.com/rust-util-collections/mmdb/blob/bbfd67e314a799f48863be8ad5bf6819d17f22e8/src/options.rs#L125-L146)
- At ~20 MB/s of indexed batch writes, MMDB flushes a 4 MiB L0 SST every ~0.2 s. Once four L0 files (16 MiB) accumulate, L0→L1 compaction overlaps the ~256–300 MiB L1 (sitting in 4–5 large 64 MiB SSTs), rewriting ~16× the incoming L0 bytes on a single compaction thread. That directly drives the 577 MiB peak disk usage, 1.82 s drain, and background I/O contention during concurrent writes.

**Change.**

- Remove the duplicate undo key and nested map in `savepoint.rs` using an offset index into `Frame::entries`.
- **Before** shrinking the 4 MiB block cache to enlarge `write_buffer_size`, test aligning MMDB's LSM level geometry with the 4 MiB write buffer (for example, `max_bytes_for_level_base = 16–32 MiB`, `target_file_size_base = 4–8 MiB`, `max_background_compactions = 2–4`, and evaluating `max_immutable_memtables` / `l0_compaction_trigger`). Only after establishing that baseline, run the paired write-buffer vs block-cache memory split trial across `batch_write` and `point large` together.

**Invariants.** Savepoint first-image, `RELEASE`, and `ROLLBACK TO` semantics stay unchanged. `WalSync` durability, v1 logical byte format, and disclosed compaction drain stay unchanged.

**Measure.** Undo bytes on repeated updates under a savepoint; paired runs reporting `batch_write` throughput, `bytes_written`, `compaction_bytes_written`, peak file bytes, drain time, `point large` throughput/p99, and `single_write` p99.

### 7. Prefix filter length and bounded-range prefix extraction

New databases currently set `native.prefix_len = 1` (the physical space byte: meta, catalog, rows, indexes, unique). That writes, loads, and probes a `filter.prefix` block containing at most five 1-byte prefixes while skipping almost nothing that SST `[smallest_key, largest_key]` bounds do not already skip. [Store options](../../src/storage/mmdb_store.rs)

Two further facts bound the upside of changing `prefix_len` to `9` (`space_byte || object_id`):

- In L1+, SST files are sorted and disjoint by key range, and `object_id` sits immediately after the space byte; file min/max bounds already prune unrelated tables and indexes. `prefix_len = 9` only prunes L0 SSTs in multi-table/multi-index databases where an L0 file's range spans an untouched object. On a single-table + single-index database (like M3), it prunes zero files.
- `Published::iter_range` calls `db.iter_with_prefix` only when `prefix_successor(lower) == upper`. A bounded range with inequalities (e.g., `WHERE bucket = $1 AND id >= $2`) falls into `iter_with_range` with `prefix = None`, never consulting the prefix Bloom filter even when `lower` and `upper` share the 9-byte `[space, object_id]` prefix. [Range iterator](../../src/storage/mmdb_store.rs)

**Change.**

- Measure `prefix_len = 0` (disabling the unproductive 1-byte prefix filter) versus `prefix_len = 9` on multi-table/multi-index workloads and on the M3 control.
- If `prefix_len = 9` justifies adoption on multi-object L0 overlap, pass the shared prefix on bounded range scans as well (requires MMDB range+prefix scan support or checking whether `lower[..9] == upper[..9]` when `upper` is inclusive-aligned), and adopt persisted MANIFEST geometry cleanly on reopen via item 12 rather than probing `DB::open` errors.

**Invariants.** Existing v1 directories (`prefix_len = 1`) open without rewriting SSTs. Logical keys, prefix successor bounds, and scans shorter than `prefix_len` remain exact.

**Measure.** SST files opened per scan on a multi-index database (compacted and with active L0 files), filter memory overhead, and single-table million-row negative controls.

---

## Part II · Companion MMDB storage-engine proposals

The items below target upstream `mmdb` (inspected at 6.0.5 `bbfd67e` and `5b10334`) and explain the native gaps left after Part I. They remain out of this release until evaluated independently in `mmdb` and qualified against the M3 protocol.

### 8. Cold data-block read path: 2-byte `vlen` fast path, fused lookup, and scratch-buffer reuse

On a cold data-block miss in MMDB 6.0.5, three separate costs stack on top of the 8 KiB positional `pread` and CRC32 check:

1. **Dead inline fast path for rows `>= 128` bytes.** `Block::decode_point_entry_monotonic` gates its inline fast path on `(b0 | b1 | b2) & 0x80 == 0`, where `b2` is the first byte of `value_len`. Every ~280-byte mqlite row has a 2-byte varint `vlen` (`b2 >= 0x80`), forcing **100% of entries** in every cold block through `#[inline(never)] decode_point_entry_monotonic_general` — even though `decode_entry_header` right above it already decodes 2-byte `vlen` inline. [Monotonic decode](https://github.com/rust-util-collections/mmdb/blob/bbfd67e314a799f48863be8ad5bf6819d17f22e8/src/sst/block.rs#L788-L818) · [Entry header](https://github.com/rust-util-collections/mmdb/blob/bbfd67e314a799f48863be8ad5bf6819d17f22e8/src/sst/block.rs#L673-L697)
2. **Two passes over the cold block.** `read_data_block_ordered` validates every entry in the block (`validate_point_block_ordered`), and `point_in_data_block` then binary-searches restarts and re-decodes the target segment (`point_in_block`). [Cold point proposal](mmdb-cold-point-read.md)
3. **Per-miss 8 KiB heap allocation, zero-fill, and `Arc` wrap on `fill_cache = false`.** `TableReader::read_block_data` allocates and zero-initializes `vec![0u8; size + BLOCK_TRAILER_SIZE]` before `pread` overwrites it, and `Block::from_vec` wraps it in `Arc::new(data)` even when `fill_cache` is false and the block will be dropped immediately. Notably, MMDB's internal `LazyValue` wrapped by `PinnedSlice` **already** has a `LazyValue::Inline(Vec<u8>)` variant. [Block read](https://github.com/rust-util-collections/mmdb/blob/bbfd67e314a799f48863be8ad5bf6819d17f22e8/src/sst/table_reader/mod.rs#L1447-L1451) · [LazyValue](https://github.com/rust-util-collections/mmdb/blob/bbfd67e314a799f48863be8ad5bf6819d17f22e8/src/types.rs#L611-L621)

**Change.**

- Extend `decode_point_entry_monotonic`'s inline fast path to handle 2-byte `vlen` (`b2 >= 0x80 && b3 < 0x80`), matching `decode_entry_header`.
- Fuse target candidate tracking into `validate_point_block_ordered` on cold scalar point lookups while still finishing full-block structural validation before returning (as specified in [Cold point reads](mmdb-cold-point-read.md)).
- On `fill_cache == false` cold misses, read and verify into a reusable thread-local scratch buffer (growing without per-call zero-fill), run the fused validation+lookup over the scratch slice, and on a match project small values into `PinnedSlice` via `LazyValue::Inline` (releasing the 8 KiB scratch buffer immediately without `Arc` allocation or 8 KiB pinning). Keep `BlockRef` zero-copy when `fill_cache == true` or on cache hits.

**Invariants.** Every corruption check (CRC32, restart framing, strict internal-key monotonicity, `[first_key, sep]` bounds, malformed entries after a matched key) remains mandatory. Snapshot visibility, point/range tombstones, empty values, and `PinnedSlice` lifetime semantics remain unchanged (note any `test-utils` `sst_backing_charge` test expectations for uncached reads).

**Measure.** Isolated cold-miss CPU ns/op on stock 8 KiB blocks (comparing each sub-change independently: 2-byte `vlen` alone, fused lookup, scratch buffer), plus 1/2/4/8/16-connection SQL `point large` throughput and p99.

### 9. Multi-core read scalability: sharded `DbStats`, index-leaf cache policy and small-cache segments

Stock MMDB 6.0.5 scaled only 2.58× from 1 to 4 readers on `point large` (218k → 562k rps, 18.2 µs p99) while SQLite scaled 4.41×. Three MMDB mechanisms contribute directly to multi-core read contention:

1. **False sharing and unsharded atomics in `DbStats`.** `bytes_read`, `block_cache_hits`, `block_cache_misses`, and `read_sample_counter` sit adjacent in **one 64-byte cache line**. Every cold L2+ point lookup executes four `fetch_add`s on that shared line plus `ReadState::read_counter.fetch_add(1)` — five global atomic RMWs per lookup across all reader cores. [DbStats layout](https://github.com/rust-util-collections/mmdb/blob/bbfd67e314a799f48863be8ad5bf6819d17f22e8/src/stats.rs#L13-L37)
2. **`fill_cache = false` starves SST index leaves.** `TableReader::point_value_with_probe` passes the caller's `fill_cache` directly to `self.index_leaf_block(part, fill_cache)`. When mqlite passes `fill_cache = false` on 99.2% of large-set reads to avoid data-block churn, any cold or evicted 64 KiB index leaf is read, CRC-checked, fully validated (`validate_index_leaf`), and immediately discarded instead of being cached. Even when warm, ~33 shared 64 KiB index leaves experience continuous `Arc<CachedBlock>` refcount bouncing across cores. [Index leaf lookup](https://github.com/rust-util-collections/mmdb/blob/bbfd67e314a799f48863be8ad5bf6819d17f22e8/src/sst/table_reader/mod.rs#L790-L818)
3. **Coarse `moka` segmentation for small caches.** `lru_segments(capacity)` enforces `MIN_LRU_SEGMENT_CAPACITY = 1 MiB`, giving a 4 MiB cache only **4** internal moka segments under 8–16 concurrent readers. [Block cache segments](https://github.com/rust-util-collections/mmdb/blob/bbfd67e314a799f48863be8ad5bf6819d17f22e8/src/cache/block_cache.rs#L175-L190)

**Change.**

- Replace the hot unsharded reader counters in `DbStats` (and `ReadState::read_counter`) with cache-line-padded sharded counters (e.g., 64 stripes indexed by a thread-local stripe ID, summed on `get_property` / `take_read_level_samples`).
- Decouple index/filter block admission from `ReadOptions::fill_cache` (e.g., `DbOptions::cache_index_leaves_on_miss` or a separate index-admission policy in `ReadOptions`, analogous to RocksDB's high-priority index caching), and evaluate either a bounded retained-index allowance (within the shared cache budget, extending the earlier 2 KiB retained-index evidence) or a callback/borrowed `BlockCache` lookup that avoids cloning `Arc<CachedBlock>` when probing an index leaf.
- Evaluate lowering `MIN_LRU_SEGMENT_CAPACITY` (e.g., 256 KiB when `block_size <= 16 KiB` and index leaves are <= 64 KiB) so 4–8 MiB caches expose 16–32 segments under high reader concurrency without rejecting 64 KiB index leaves into overflow.

**Invariants.** `get_property("stats.block_cache_hits" / "misses" / "bytes_read")` stays exact or monotonically consistent upon read; cache capacity accounting (`BlockCachePool::usage()`) and `DB::memory_usage()` remain accurate; no unbounded retention outside configured limits.

**Measure.** 1/2/4/8/16-connection `point large` throughput and service p99, scaling ratio from 1 to 4 and 16 cores, `block_cache_hits`/`misses`, and `perf stat` L1/LLC cache-miss and bus-lock counts.

### 10. Batched base-row fetches (`get_many_pinned`) and compaction-side SQL index churn

Two complementary improvements span the mqlite/MMDB boundary for index-heavy scans and sustained indexed writes:

- **Consume MMDB's existing `get_many_pinned_with_options` (no MMDB change required).** MMDB 6.0.5 already provides `DB::get_many_pinned_with_options` (up to `MAX_GROUPED_READ_KEYS = 32`), which sorts keys, deduplicates probes, and reuses `GroupedPointBlocks` (index leaf + data block) across adjacent keys in the same SST. Today `mqlite` calls scalar `with_value` one row at a time during uncovered index scans and nested-loop joins. Batching 16–32 qualifying primary keys before base-row fetch (preserving output order by slot index) amortizes SST index-leaf and data-block work — matching MyRocks' `MultiGet` pattern. [Grouped reads](https://github.com/rust-util-collections/mmdb/blob/bbfd67e314a799f48863be8ad5bf6819d17f22e8/src/db.rs#L2349-L2355)
- **MMDB-side compaction levers for indexed writes.** Beyond fixing mqlite's LSM level-geometry defaults (item 6), two upstream MMDB capabilities directly address high-rate secondary-index updates (like `batch_write`, where every update deletes the old unique index entry and inserts a new one):
  1. **`SingleDelete` (MyRocks pattern).** Secondary-index keys in mqlite include the primary-key suffix, so an index key created for `(old_val, pk)` is written once and deleted once when updated. A `SingleDelete` operation lets compaction drop both the tombstone and its matching entry as soon as they meet, instead of carrying tombstones to the bottommost level.
  2. **Parallel L0→L1 compaction (after correctness fix).** MMDB's own `l0-profile` study showed a 97.94% reduction in foreground L0 stall ms/GiB and 77.5% write p99 drop with two-range L0 compaction, blocked by a snapshot-stripe concurrency bug during overlapping flush and an unresolved read-p99 guard. Revisit only once upstream resolves that correctness invariant and cross-DB worker budgeting. [MMDB L0 profile](https://github.com/rust-util-collections/mmdb/blob/5b103346966ad0aa4a9cab6033f564dd554bfe28/docs/benchmarks/l0-profile/README.md)

**Invariants.** `get_many_pinned` batching must preserve statement memory budgets, exact output order, early `LIMIT` semantics (cap batch size to remaining `OFFSET + LIMIT`), and writer read dependencies. `SingleDelete` must be emitted only when mqlite proves strict single-put/single-delete discipline (never across repeated same-key re-inserts without compaction visibility proof).

**Measure.** Uncovered secondary-index range scans (selective and unselective) comparing scalar `fetch_primary` vs batched `get_many_pinned`; `batch_write` compaction bytes written, peak disk size, and drain time.

### 11. Durable write tail: attribution first, then fixed-length WAL file recycling

Upstream MMDB `5b10334` completed the same-group WAL-seal experiment proposed in [Durable write tracing](mmdb-durable-write-report.md) and **rejected** skipping the old-WAL seal: while it saved the redundant syscall, foreground arrival-to-ack p99 worsened in four of six paired rounds (4.839 → 5.183 ms median, geometric ratio 1.150). That study also verified that the two historical 400 writes/s mqlite trials (3.04 ms vs 75.59 ms p99) ended with **252 KiB of memtable data, zero immutable memtables, and zero flushes**, ruling out WAL rotation as their cause. [MMDB WAL seal trial](https://github.com/rust-util-collections/mmdb/blob/5b103346966ad0aa4a9cab6033f564dd554bfe28/docs/benchmarks/engine-profile/durable-write/README.md)

That leaves two concrete paths for durable write latency:

1. **Attribute foreground write tails before changing write algorithms.** Implement the SQL-side stage timing + MMDB `bench-metrics` / opt-in `write_with_report` attribution from [Durable write tracing](mmdb-durable-write-report.md) to separate dispatch delay, SQL lock/queue wait, `WalSync` `fdatasync`, immutable-queue wait, L0 slowdown/stop, and filesystem stalls on the actual 1/2/4/16-connection M3 write workloads.
2. **Evaluate fixed-length WAL file recycling in MMDB.** SQLite WAL overwrites pre-existing allocated blocks at a constant logical file size (`i_size`) after its first checkpoint cycle, so `fdatasync` flushes data blocks without journaling inode/extent metadata growth. By contrast, MMDB creates a new `.wal` on each rotation and appends, growing `i_size` on **every** `WalSync` commit — and the earlier rejected `mmdb-wal-preallocated` trial used `FALLOC_FL_KEEP_SIZE`, which kept logical length at 0 and therefore **still** grew `i_size` on every append. Recycling retired WAL files at a fixed pre-zeroed/pre-sized logical length (like RocksDB `recycle_log_file_num`, tagging each record/block with a generation log number so stale tail bytes from a previous cycle are cleanly distinguished from valid EOF on crash recovery) tests whether avoiding per-commit metadata sync closes the solo `single_write` p99 gap against SQLite (1.65–3.06 ms vs 1.06–1.35 ms).

**Invariants.** Crash recovery must strictly distinguish recycled-generation tail bytes from valid records, preserve torn-tail rejection within the active generation, retain fail-stop latches and `CommitUnknown` semantics, and pass QEMU abrupt power-cut recovery plus MMDB's `crash_recovery` suite.

**Measure.** Solo and 2/4/16-connection `single_write` and `transfer_mix` p99 and p99.9 on local Btrfs and ext4, syscall traces (`fdatasync` latency histogram), and end-of-run allocated disk blocks.

### 12. Opt-in read-write geometry adoption and conditional filter/block formats

- **Opt-in MANIFEST geometry adoption on writable `DB::open`.** Today `DB::open_read_only` adopts persisted `num_levels` and `prefix_len` from the MANIFEST, whereas writable `DB::open` rejects mismatches with `InvalidArgument`. Adding an opt-in `DbOptions` flag (default `false`, preserving the strict existing contract) lets `mqlite` adopt an existing directory's persisted `prefix_len` cleanly if new databases switch from `prefix_len = 1` to `0` or `9`, without error-probing retries. [DB::open geometry](https://github.com/rust-util-collections/mmdb/blob/bbfd67e314a799f48863be8ad5bf6819d17f22e8/src/db.rs#L1300-L1321)
- **Conditional format/memory options (measure only after items 2, 8 and 9).**
  - **Ribbon filters** (RocksDB-style): ~30% less filter RAM than 12-bit blocked Bloom at equal FPR (freeing ~450–500 KiB per million keys for index leaves/data blocks under the 16 MiB cap), traded against higher filter-evaluation CPU. Worth testing only if RAM pressure remains the bottleneck after rebalancing the 16 MiB cache and decoupling index leaves.
  - **Data-block hash index** (`kDataBlockBinaryAndHash`): appends a compact hash table to data blocks to replace binary search on warm/cached blocks. Only relevant if intra-block binary search dominates warm point reads; not needed for cold misses where full-block validation dominates.

---

## Order

Separate **M3 release-gate blockers** from **general SQL engine improvements**, and land each item on its own isolated measurements:

- **Tier 0 · Low-risk `mqlite` & store-config wins (pinned MMDB 6.0.5, no disk format change).**
  1. Single-pass safe UTF-8 decoding in `RowRef` (item 1) and autocommit read bookkeeping trim (item 4).
  2. `ReadCache` 4-way `point_hints` + single fast hash + 16 MiB budget rebalance between `ranges` and MMDB `block_cache_capacity` (item 2).
  3. LSM level-geometry alignment (`target_file_size_base`, `max_bytes_for_level_base`, `max_background_compactions`) for the 4 MiB write buffer (item 6) + single-target `PrimaryPoint` indexed `UPDATE` (item 1).
  4. Channel-free solo commit, fused `Admission` finish/drop lock, and moving `WriteBatch`/`cache.publish` out of `Core.state` (item 4).
- **Tier 1 · MMDB cold-read, multi-core scaling, and durable-write tail (evaluated in `../mmdb`, then qualified with M3).**
  5. MMDB 2-byte `vlen` fast path in `decode_point_entry_monotonic` + fused cold-block lookup + `fill_cache=false` scratch-buffer / `LazyValue::Inline` reuse (item 8).
  6. MMDB sharded `DbStats` counters + decoupling index-leaf caching from `fill_cache` + small-cache moka segment tuning (item 9).
  7. Write-tail phase attribution on M3 workloads, followed by a controlled trial of fixed-length WAL file recycling (item 11).
- **Tier 2 · General SQL execution and transaction structures (`mqlite`).**
  8. Compact `short_range` index projection, generalized `Field`/`ValueRef` scans/joins, and `get_many_pinned` batched base-row fetches (items 1, 2, 10).
  9. Sorted/merged `Dependencies::intervals`, contiguous `History` with symmetric small-into-large probing, and per-table fast-path writer scan cursor (items 3, 4).
  10. Streaming aggregate (with permutation matching and early `LIMIT`), hash join (with numeric-width hash canonicalization), and flat savepoint index (items 5, 6).
- **Tier 3 · Conditional storage-format / geometry changes.**
  11. `prefix_len = 0` vs `9` (paired with opt-in MMDB geometry adoption and bounded-range prefix extraction), and conditional `SingleDelete` / Ribbon filters only if earlier tiers leave compaction or filter RAM as a measured bottleneck (items 7, 10, 12).

Land each item on its own measurements. A gain that appears only when several of these change together is not evidence for any one of them.

## Already rejected

These stay rejected on the evidence already recorded. This proposal does not reopen them as implementation work.

| Experiment | Result |
|---|---|
| Full SST file mapping | Higher large-point throughput in one configuration, with a large resident set, and the tail target still missed. The release uses positional reads. |
| Caching full data-block validation | No gain, and the four-reader path slowed. |
| WAL physical preallocation (`FALLOC_FL_KEEP_SIZE`) | No consistent write gain, with extra allocated file blocks (logical `i_size` still grew on every append). |
| Skipping same-group old-WAL sealing at automatic rotation | Tested in upstream MMDB `5b10334` across six paired rounds: saved the syscall, but foreground arrival-to-ack p99 rose in four of six rounds (4.839 → 5.183 ms median, ratio 1.150) and missed the 2% service-p99 guard. Keep unconditional sealing. |
| Packing several rows into one native value | Worse missing-key lookups and a worse indexed-update write model. |
| Separating index-leaf cache admission (narrow prototype) | A small native gain at 8 KiB that did not justify an API change on its own (distinct from fixing `fill_cache = false` starvation and 4 MiB cache under-provisioning in items 2 and 9). |
| Bounded prefix cuts during flush | Tested in upstream MMDB `l0-profile`: doubled L0 files, increased L0 rewrites 35%, and worsened foreground stalls and write p99. |

[Diagnostics](../research/performance-diagnostics.md) · [MMDB WAL seal trial](https://github.com/rust-util-collections/mmdb/blob/5b103346966ad0aa4a9cab6033f564dd554bfe28/docs/benchmarks/engine-profile/durable-write/README.md)

## Adoption

A candidate is adoptable when the targeted microbenchmark shows the allocated-byte, lock, syscall or visit-count change this document predicts, the SQL and storage regression suites pass, and a paired three-engine run of the affected M3 families stays inside the release cell limits. Query-operator items that no scored family exercises still need an exact result comparison on one snapshot. Durability, `40001` conflicts, savepoint restore, `#![forbid(unsafe_code)]` in `mqlite`, and the v1 byte format are unchanged unless a numbered item above says otherwise. Any MMDB-side item requires independent upstream verification and a fresh release qualification before changing `mqlite`'s pinned dependency.
