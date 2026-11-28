# Proposal · Execution and commit data structures

**Status.** Proposed. This document does not change supported SQL, isolation, durability, or the pinned MMDB 6.0.5 dependency. Cold SST point lookup and redundant WAL sealing remain separate native proposals. [Cold point reads](mmdb-cold-point-read.md) · [Durable write tracing](mmdb-durable-write-report.md)

The question is which structures and algorithms inside mqlite still add cost after those native effects. Each item below names the structure, the operation that walks it, the evidence class, and the change to measure. A hypothesis is not a measured cause.

## What the current measurements already assign

The registered comparison uses one million rows, about 256 bytes of payload, a 16 MiB `cache_size`, and six families. Independent calibration is complete and has no accepted score. [M3 run](../research/m3-acceptance.md) · [Protocol](../reference/performance-acceptance.md)

| Observation | What it fixes in this proposal |
|---|---|
| Large-set point reads at one, two and four connections reached about 68–90% of SQLite and 68–75% of Turso. The hot set beat both baselines. | The working set that misses the 4 MiB native block cache is a storage-lookup problem. Do not spend the first SQL change on the hot primary-key path. |
| A matched read that decoded and checked every payload byte put public SQL at 90.5–92.4% of a pre-bound native lookup. The single-reader gap was about 10.5%. | Per-statement SQL work is visible and bounded on that point shape. Wider operators still decode every column into owned values. |
| Single-connection resident writes sit near both baselines. Batch writes at eight connections confirmed about 51,000 updated rows/s, left a 577 MiB file peak, and took 1.82 s to drain compaction. | Short commits are sync-bound. Indexed batches multiply physical keys and then pay flush and compaction. |
| Covered selective scans, grouping and wide point projection improved in the operator study after fewer base-row fetches and less copying. | Those wins are local. The same owned-value representation remains on joins, uncovered scans, hash aggregation and sorts. [Operator study](../research/query-operator-performance.md) |

Default `cache_size` is 16 MiB. The store gives MMDB a write buffer and a block cache of `cache_size / 4` each, so 4 MiB in the release configuration, and sizes a separate logical cache from `cache_size` (`cache_size / 8` for points and `5/16` for ranges). [Options](../../src/storage/mmdb_store.rs) · [Logical cache](../../src/storage/mmdb_cache.rs)

## 1. Owned values are the row representation outside one point path

`decode_row_into` turns every non-NULL TEXT and BYTEA into a new `String` or `Vec<u8>`, including columns the plan will not return. `Expr::eval` returns an owned `Value`. A column reference clones. Projections and predicate checks therefore allocate again for every variable-length field they touch. [Codec](../../src/storage/codec.rs) · [Expressions](../../src/expr.rs)

One path avoids that copy. A read-only exact primary-key plan stores output positions and decodes `Field` descriptors over the pinned bytes. `RowRef` lends TEXT and BYTEA from that buffer. [Encoded point cursor](../../src/exec/mod.rs) · [Field projection](../../src/storage/codec.rs)

Every other operator builds a `Vec<Value>` of table width:

- A covered or uncovered index step clears and resizes that vector to the full column count, then decodes the key components it needs. An uncovered step fetches the base row and decodes it again, overwriting the vector. `fetch_primary` also allocates a fresh primary-key buffer on every candidate. [Scan](../../src/exec/scan.rs)
- A nested loop moves each inner `Vec<Value>` into the join row. The join predicate evaluates by cloning the columns it reads. The inner scan buffer is not reused across outer rows. [Input rows](../../src/exec/query.rs)
- `GROUP BY` hashes `Vec<Value>` keys. A sort stores a projected row and a second vector of order keys. `top_n` still evaluates both for every input before it discards the loser. [Grouping and sort](../../src/exec/query.rs)
- `UPDATE` and `DELETE` materialize every target row before the first write to preserve statement-start targets before mutating rows or indexes. A key-preserving primary-key update already avoids that list. [Mutations](../../src/exec/mutate.rs)

The wide primary-key projection in the operator study dropped median latency by about half after the encoded path. That result covers one lookup of 64 integers. It does not measure index scans or joins. The cost model is still direct: a 256-byte note that survives only as a residual or a join key is copied at decode and again at evaluation.

**Change.** Extend the `Field` descriptor from the point cursor to a single-source scan and to the inner side of a nested loop.

- Decode a column into an owned `Value` when an operator must retain it past the current native cursor step: a group key, a hash-join key, a sort key, a mutation target, or a returned TEXT/BYTEA the caller owns.
- Evaluate a residual, a join condition and an aggregate argument through `ValueRef` while the encoded bytes or the index key are still borrowed.
- Project covered index keys without allocating `Value::Null` slots for columns absent from the key. Keep the full-width owned row for the write path and for any expression the planner cannot prove is covered.
- Reuse one decode buffer per nested-loop level.

**Invariants.** A cursor step must still validate the whole encoded row or index key before yielding, including unread columns. Expression errors, NULL ordering and integer overflow stay as they are. A `RowRef` must not outlive the bytes it borrows. Read-write transactions continue to observe the private overlay, so a borrowed field is copied before the next `put` on that transaction. Statement memory accounting counts retained owned values, and counts a borrowed field only while it is live.

**Measure.** Repeat the operator pairs for the selective index residual, the covered range, the eight-group aggregate and the top-N sort. Add a two-table indexed join and an uncovered range whose residual rejects most rows. Record allocated bytes and base-row gets. A change that only helps the already-encoded primary-key point is not adoption evidence. The large-set point family stays a control: its matched native gap is about 10%, and a larger gain there needs the cold-block work.

## 2. The logical read cache serves one getter

`ReadCache` keeps repeated row values and repeated short index ranges. Point admission stores a key only after a second observation, and only when the charge fits half a shard. Eviction removes `HashMap::keys().next()` until the shard budget holds. That victim is arbitrary among keys that already passed the second-hit test. Range entries store at most 64 index keys with empty values and 16 KiB, and the key contains the snapshot epoch. [Cache](../../src/storage/mmdb_cache.rs)

Call-path coverage is narrower than the cache's budget:

| Call | Cache |
|---|---|
| Read-only primary-key projection through `read_pinned` | Point probe, and native `fill_cache` follows the same second-hit decision. |
| `with_value`, used by index base-row fetches, unique guards, writer point reads, constraints and catalog reads | Direct native get with default read options. No logical point entry. |
| Read-only `RangeCursor` and ordinary `visit` | Native iterator with cache fill enabled. |
| `visit_bounded` on a read-only index range of at most 64 keys | Packed range cache. Native fill waits for a repeated identical range. |
| Any range inside a writer | No packed range. The writer cursor copies owned batches instead. Section 3. |

Publishing a commit stores the new epoch and deletes changed row points. Unchanged points remain. Every range key carries the old epoch, so one committed row drops the entire range cache for later readers. That preserves snapshot identity. It also means the range cache applies to repeated scans of a quiet snapshot, which is the hot covered-range shape, and expires on the first write of a mixed workload.

The point budget is `cache_size / 8` (2 MiB at the default, shared with the hint table), with a 96-byte overhead charge per entry. A few thousand hot rows fit. The million-row set does not, and one-pass keys are refused on purpose. That matches the calibration split between the hot point family and the large point family. Spending this cache on the large one-pass set would displace the hot set. The earlier native experiment that cached full block validation also failed to beat the stock path. [Rejected validation cache](../research/performance-diagnostics.md#rejected-native-point-cache-experiments)

**Change.** Keep second-hit admission and the epoch rule. Widen the lookup, and replace arbitrary eviction with a clock among keys that were admitted.

- After the writer overlay misses, consult the point cache from `with_value` for row and unique-guard gets, keying entries by full physical key (table byte plus suffix). Insert only under the same admission and epoch checks. A negative lookup stays uncached. Overlay and savepoint visibility remain ahead of the cache.
- Give `fetch_primary` the same `fill_cache` bit the point path already computes, so a one-pass uncovered scan does not admit every base-row block into the 4 MiB native cache.
- On each shard, store a clock hand and a referenced bit set on hit. Evict the first unreferenced key from the hand. A second-hit key that is still hot keeps its place against a new repeated cold key.
- Leave range identity tied to the epoch. A mixed workload should miss the range cache after a commit.

**Invariants.** A cached value is returned only when the caller's epoch is current and the key matches. Commit removes every changed row and unique-guard key before the new root is published. Unique-guard bytes identify a primary key, so they follow the same invalidation rule as row bodies. The cache stays optional: a shard lock failure or an oversize charge skips it and reads natively.

**Measure.** Hit rate and native `fill_cache` decisions for uncovered index residuals, unique lookups and read-write point gets. Compare hot point throughput and large one-pass point throughput against the stock cache. Adoption requires the hot family to hold its lead and the one-pass family to avoid extra native cache churn. Process memory stays inside the same `cache_size` story already reported for the logical cache.

## 3. A writer scan copies a window because the overlay borrow cannot stream

A read snapshot holds one `DBIterator` and yields borrowed native bytes. A writer cannot do that. Its overlay is a `BTreeMap<Vec<u8>, Option<Vec<u8>>>` inside a `RefCell`. `visit` holds a shared borrow of that map during a two-way merge with the native iterator. A pull cursor cannot hold that borrow across steps when callers may retain the cursor or write to the same transaction between steps. `RangeCursor` for a writer therefore copies up to 64 key/value pairs per refill, or stops earlier at the statement budget, and seeks again from the last key on the next window. [Overlay merge and writer cursor](../../src/storage/mmdb_store.rs)

The copy is required by the borrow, not by serializability. For a short transaction that touches a handful of keys the window is one batch and the durable sync dominates. A scan inside an explicit transaction, including the inner side of a join, pays an allocation per key and a fresh native seek every 64 entries. Index values are empty, so the wasted bytes there are mostly keys. Row values include the full encoded record.

**Change.** Give the writer scan a cursor that owns the merge position.

- Snapshot the overlay's relevant range into a compact ordered run once, when the cursor is opened: key suffix and a generation. Resolve the value from the live overlay on each step if the generation still matches, and restart the run if a later statement writes into the open interval.
- Yield one entry at a time from that run merged with a retained native iterator. Stop copying the native value except when the caller retains it under the rules in section 1.
- Record one dependency interval for the whole cursor, as `visit` does today, rather than one interval per 64-key window.

**Invariants.** The merge order, tombstones represented by `None`, and the half-open bounds stay the same. A write that lands inside an open cursor's interval becomes visible to the next step of that same transaction. Dependency tracking still covers every key the scan could have returned, including an early `LIMIT` stop, because the recorded interval is the planned bound. The statement budget still bounds retained batches.

**Measure.** An explicit transaction that scans 1,024 index entries and then updates one row. Compare service time and allocated bytes with a read-only scan of the same range as the control. The single-row and 16-row M3 write families should move only within the noise of the sync path.

## 4. Conflict checks walk a flat key log and a linear range list

Each writer records point keys in a `HashSet` and range bounds in a `Vec<Interval>`. Inserting a range scans that vector for an equal interval. `observes` hashes the point set and then tests every interval. At commit the coordinator, while holding its mutex, walks every newer history record and every key already accepted in the group. History stores those sorted unique keys as a `Vec<Vec<u8>>`. A `BTreeSet` collects the group's keys by cloning them, and then moves them into that `Vec` for the history record. The oldest active writer epoch pins history. The byte cap is `cache_size * 2`. [Dependencies, history and group commit](../../src/storage/mmdb_store.rs)

For the registered writes this is a small constant. A transfer records a few point reads. A 16-row batch records the keys it wrote and the points it read. WalSync and, under concurrency, compaction dominate those families. The structure becomes the cost when a statement scans, joins or holds its writer across many commits: each inner nested-loop scan appends an interval, and every later committed key is compared with every interval. A writer that stays open prevents `trim` from dropping history below its start epoch.

**Change.** Keep optimistic validation and the same conflict answer. Change the indexes used to compute it.

- Merge dependency intervals on insert. Store them sorted by lower bound so a point test is a binary search plus a short overlap run, and an equal or contained interval is not stored twice.
- In a history record, pack the sorted unique keys into one contiguous run. Check a request against that run by probing its point set and merge-scanning its sorted intervals, stopping at the first hit. Build the group's accepted-key run once instead of cloning each key into a `BTreeSet` under the mutex before the native write.
- Bound a single writer's interval count. Past the bound, coalesce the writer's reads into one conservative span per physical table and accept the extra serialization failures that span creates. Surface that coalescing in statement statistics so a workload can see it.

**Invariants.** A read key or a read interval that overlaps an intervening write still returns `40001`. Absence remains a dependency. Schema-version dependency stays on every writer. Coalescing may reject a transaction the precise intervals would have allowed. It must not accept one they would have rejected. History trim, the epoch floor and the rule that a writer older than retained history fails closed stay in place. Validation still finishes before `WalSync`, and an uncertain native error is still `CommitUnknown`.

**Measure.** Concurrent disjoint point updates, the 16-row indexed batch, and a writer that scans a wide index and then updates one row while other connections commit. Record validation time, history bytes, interval count and serialization failures. Adoption on the first two families is "no added tail." Adoption on the third is a lower validation time with no lost conflict.

## 5. Join and grouping have one physical strategy each

The planner picks a point, a unique guard or one ordered range per input. It can prove that an index order satisfies `ORDER BY`, and it can cover a residual from index columns. The executor then has two strategies. A streaming query is a nested loop. Grouping builds a `HashMap<Vec<Value>, Group>` for every grouped input, including an input the chosen index already orders by the group columns. A join whose inner side is an equality point lookup is the right nested loop for the transfer workload. A join whose inner side is a scan replays that scan for every outer row, with the decode cost from section 1. [Access choice](../../src/plan/access.rs) · [Loop and hash group](../../src/exec/query.rs)

There is no hash join and no streaming aggregate. Both are algorithm gaps for queries the engine already accepts. They are outside the six scored families. The operator study's grouped query still visited every index entry and hashed eight groups. Its gain came from skipping base-row copies, which is section 1.

**Change.** Add two plans the current order proof can already justify. Leave indexed point and unique inner lookups on the nested loop.

- Streaming aggregate when all group expressions (after equality-fixed columns) match a prefix of the chosen access path's ordered columns, using the same column-order and NULL proof as `ordered` in either scan direction. Hold one group, flush it when the key changes, and apply `HAVING` at the flush. Fall back to the hash table when the order proof fails or a join sits under the aggregate.
- Hash join when the inner path is a scan, the join predicates are equality on typed columns, and the build side fits the statement budget. Build from `ValueRef` keys where section 1 can borrow them, and own only the key the hash table retains. If the build side does not fit, keep the nested loop and the existing resource error for operators that must materialize.

**Invariants.** Output matches the unordered nested-loop result unless `ORDER BY` is proven. Join cardinality, NULL-rejecting equality and residual predicates stay in the same places. A streaming aggregate emits one row per group with the same `COUNT` and `SUM` overflow behavior. `LIMIT` still applies after grouping and after a sort. `EXPLAIN` names the strategy. A private catalog change rebinds the proof with the plan cache.

**Measure.** The existing eight-group operator query, plus a large ordered `GROUP BY` that today hashes every distinct key, and a two-table equality join whose inner side is selective and whose inner side is not. Compare results with the unindexed nested loop on the same snapshot. These measurements inform the SQL engine. They do not by themselves move the M3 score.

## 6. One SQL row becomes several physical keys, and each key is copied again

An insert writes the row, one index entry per secondary index, and a unique guard when the indexed columns are non-NULL. An update that changes an index key deletes the old entry and puts the new one. A key-preserving update of a non-indexed column skips index maintenance. That split is already in place. [Index maintenance](../../src/exec/mutate.rs)

The copies around those keys are separate from the LSM write:

- The overlay stores an owned key and an owned value in a `BTreeMap` node.
- The first savepoint image stores the key in the ordered undo vector and again in the per-frame `HashMap`.
- Commit clones accepted keys into the group set and the history vector, as section 4 describes.

On the registered batch family the larger effect is downstream of the key count. The write buffer is 4 MiB with two immutable memtables. Each SQL row contributes the encoded record plus every secondary-index key. Calibration then saw hundreds of mebibytes of files and a 1.82 s compaction drain after the timed window. Raising the write buffer inside a fixed memory budget shrinks the block cache that large point reads use. That trade is why this item is a measurement, not a default change. Row packing was already measured and rejected: missing keys inside a packed group collapsed, and the write model predicted about eight times the row bytes for an indexed update. [Packing note](../research/m3-acceptance.md#public-sql-and-lower-level-point-read-cost)

**Change.** Remove the duplicate undo key before touching buffer sizes.

- In a savepoint frame, keep one owned key. The ordered undo vector is the source of truth. Track membership with an index of offsets into that vector (cleared when rollback drains the frame). `RELEASE` still keeps the earliest image.
- Count physical keys, encoded bytes and flushes per SQL batch in the diagnostic harness. Compare the stock 4 MiB write buffer with a larger buffer taken from the same `cache_size`, on the batch family and on the large point family together.

**Invariants.** The first image of a key in a frame remains the restore value, including absence versus an empty byte string. Nested `RELEASE` and `ROLLBACK TO` follow the existing model. A larger write buffer must not change the WalSync acknowledgment. Compaction drain stays disclosed. The logical row format and the one-key-per-row layout stay.

**Measure.** Undo bytes for a transaction that updates the same key under a savepoint many times. For the buffer split, report batch throughput, compaction drain, large-point throughput and process memory in one paired run. Adopt a buffer change only when the batch gain and the point loss both fit the release cell limits.

## 7. The prefix filter names a key space, not an object

New databases set MMDB `prefix_len` to 1. That length is stored in the MANIFEST header. In published MMDB 6.0.5, only `DB::open_read_only` adopts the stored `prefix_len` automatically; read-write `DB::open` requires `DbOptions::prefix_len` to match the MANIFEST header and rejects a mismatch with `InvalidArgument`. The first key byte selects meta, catalog, rows, indexes or unique. `iter_with_prefix` asks the prefix bloom only for that configured length, so a prefix scan can skip an SST only when that SST contains no key from the same space. After the first flush that holds rows, a row scan of one table still opens every overlapping row SST. Point lookup uses the full-key bloom and the SST key bounds. This setting does not explain the large-point gap on a single-table database. It does extra file visits when many tables and indexes share a level and a prefix scan names one object. [Store options](../../src/storage/mmdb_store.rs) · [Key layout](../design.md#5-physical-layout-and-catalog)

**Change.** For a newly created database, set `prefix_len` to 9: the space byte plus the big-endian object id. Leave existing databases on the length recorded in their MANIFEST without rewriting SSTs, and teach `Store::open` and `cold_copy` to match the directory's stored geometry (probing between mqlite's supported `prefix_len` values on a geometry mismatch, or adopting MANIFEST geometry through an upstream MMDB read-write open option).

**Invariants.** Logical keys, row encoding and the v1 fixture stay valid. Prefix successor and scan bounds stay in the SQL layer. A prefix shorter than 9 bytes must still return a correct scan. The full-key bloom remains the point-lookup filter.

**Measure.** A database with several secondary indexes, compacted and uncompacted. Compare SST files opened for one index prefix and for one primary-key point. The single-table million-row point family is the negative control. Adoption is fewer SST visits on the multi-index scan with no point-read regression and no format change for an existing directory.

## Order

1. Borrowed scan fields and the wider point-cache lookup. They sit on the operators the engine already runs, and the encoded point path is the pattern to copy.
2. Writer scan cursor and dependency intervals. They remove copies and linear checks before a workload with large in-transaction scans depends on them.
3. Streaming aggregate, then hash join. Both need result-level comparisons against the current nested loop and hash group.
4. Savepoint key identity, then a paired write-buffer trial. The buffer trial includes the large point family because it spends the same memory.
5. Prefix length on new databases. Run it only after the scan measurements show SST visits that key bounds and the full-key bloom do not already avoid.

Land each item on its own measurements. A gain that appears only when several of these change together is not evidence for any one of them. Native cold-block lookup remains the candidate for the large-point gap that SQL decoding did not explain. WAL phase tracing remains the candidate for the durable-write tail.

## Already rejected

These stay rejected on the evidence already recorded. This proposal does not reopen them as implementation work.

| Experiment | Result |
|---|---|
| Full SST file mapping | Higher large-point throughput in one configuration, with a large resident set, and the tail target still missed. The release uses positional reads. |
| Caching full data-block validation | No gain, and the four-reader path slowed. |
| WAL physical preallocation | No consistent write gain, with extra allocated file blocks. |
| Packing several rows into one native value | Worse missing-key lookups and a worse indexed-update write model. |
| Separating index-leaf cache admission | A small native gain that did not justify an API change. |

[Diagnostics](../research/performance-diagnostics.md)

## Adoption

A candidate is adoptable when the targeted microbenchmark shows the allocated-byte or visit-count change this document predicts, the SQL regression suites pass, and a paired three-engine run of the affected M3 families stays inside the release cell limits. Query-operator items that no scored family exercises still need an exact result comparison on one snapshot. Durability, `40001` conflicts, savepoint restore and the v1 byte format are unchanged unless a numbered item above says otherwise. The prefix-length item applies only to databases created after it lands.
