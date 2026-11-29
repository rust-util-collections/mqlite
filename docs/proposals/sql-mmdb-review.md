# SQL execution and the MMDB storage boundary

This review follows a statement from its physical plan through MMDB reads, writes and publication. The findings were verified against the original execution proposal using published MMDB 6.0.5 and shipped in MMDB 6.0.7. The companion review covers the native engine changes. [Native implementation and regression results](https://github.com/rust-util-collections/mmdb/blob/v6.0.7/docs/proposals/mqlite-point-reads-and-replay.md)

## SQL execution

| Finding | Implemented change | Evidence |
|---|---|---|
| MQ-0101 · High · A primary-key lookup projecting up to four columns deferred validation to the first cursor step. Closing the cursor immediately could allow a transaction that read a damaged row to commit. | Validate the complete row during `query`. Keep the MMDB pin and validated field offsets in the cursor. Up to four descriptors fit inline. | The session regression reads a row with a truncated, unselected field. The original query returned a cursor. The corrected query reports `Corrupt` immediately and the explicit transaction rolls back. [Session regression](../../src/session.rs) |
| MQ-0102 · Medium · An equality hash join built the inner table even when every outer key contained NULL. The build path also looked up each non-NULL inner key twice. | Reject NULL probes before opening the inner scan. Use one hash-map entry lookup to account for and append each build row. | Two NULL outer rows and three inner rows took two scans and five row visits. The corrected query takes one scan and two visits. A mixed-key case still emits both matching inner rows and scans the inner table once. [Join regressions](../../tests/optimizations.rs) |
| MQ-0103 · Medium · An uncovered secondary-index scan prefetched up to 32 base rows while bounding only the keys. The encoded length of a TEXT or BYTEA payload is unknown until read. | Fetch one base row at a time for variable-width schemas. For fixed-width schemas, bound each batch using `RowLayout::max_fixed_row_len()` (optional NULL bitmap plus fixed column widths). Reserve up to one quarter of the scan budget for prefetched payloads, with a single candidate allowed to proceed to the usual row-budget check. | Before the first output, the variable-width cursor fetched four base rows. It now fetches one. The fixed-width case still fetches four and returns the rows in index order. Reverse scans, OFFSET, LIMIT and snapshot changes have regression coverage. [Index regressions](../../tests/optimizations.rs) |
| MQ-0104 · Medium · Streaming GROUP BY copied the entire first input row of each subsequent group, including any owned TEXT or BYTEA. | Retain the next group key. Read its values directly from the existing input buffer on the next advance, before stepping the scan. | The removed `row.to_vec()` executed once per group boundary reached. Existing streaming tests cover HAVING, OFFSET and an aggregate expression in the following group that must remain unevaluated after LIMIT. [Grouping implementation](../../src/exec/query.rs) · [Grouping regressions](../../tests/optimizations.rs) |
| MQ-0110 · Medium · Both COUNT(expr) and IS NULL cloned direct TEXT or BYTEA operands solely to inspect their NULL state. | Inspect the bound column, parameter, literal or aggregate by reference. Evaluate a computed operand normally, including any error it raises. | A prepared scan counting two 131,071-byte payloads per row and filtering both for non-NULL values returned 32 for each count. Query-thread allocations of exactly that payload size fell from 192 to 64, eliminating 16,777,088 allocated bytes. [Evaluator](../../src/expr.rs) · [Error and NULL regression](../../tests/optimizations.rs) |

## Transaction and storage integration

| Finding | Implemented change | Evidence |
|---|---|---|
| MQ-0105 · Medium · Commit validation scanned keys of unrelated writers while holding the coordinator lock. It also traversed history older than the writer's snapshot. | Probe the smaller key set, using exact membership and half-open range lookups against accepted writes. Stop history traversal at the snapshot epoch. | With an 8,192-key accepted writer, the next disjoint one-edit writer with a schema dependency went from 8,192 key visits to two B-tree lookups. Range endpoints, absent keys and write conflicts remain covered. [Coordinator](../../src/storage/mmdb_store.rs) |
| MQ-0106 · Medium · Releasing an empty child savepoint recounted all undo images in surviving frames. | Maintain each frame's charge as images enter, move or leave it. | Releasing 64 empty children above 4,096 saved images formerly visited those images 262,144 times to recalculate their charges. The revised releases visit zero retained images. [Savepoints](../../src/txn/savepoint.rs) |
| MQ-0107 · High · A SQL mutation exceeding MMDB's physical key or entry limit could reach grouped commit. Native rejection before WAL append could then fault admission and give accepted writers an uncertain outcome. | Validate the encoded physical key, including its key-space prefix, and entry size before staging an edit. Oversize edits return `ResourceLimit`. | Boundary tests cover the largest accepted length, the first rejected length and a later successful insert on the same database handle. [Adapter](../../src/storage/mmdb_store.rs) · [SQL regression](../../tests/resource_limits.rs) |

## Scope and limits

The SQL review traced parsing, binding, access selection, row decoding, joins, aggregation, sorting, DML, catalog integrity, cursor ownership and the lifecycle of backup and logical transfer. The storage review traced snapshot reads, cache participation, optimistic conflicts, savepoint undo and commit publication. The Rust suites exercise index plans against equivalent scans, concurrent transactions and recovery on independent database directories. [Test guide](../../tests/README.md)

The counts above describe SQL or storage operations on specific regression cases. End-to-end throughput and scheduled p99 for the combined changes require the project's separate serial comparison with unrestricted CPUs and one third of physical memory available to each engine. Raw measurements from earlier configurations do not establish that result.

## Cross-repository verification

The SQL and test files at `3688f77` matched the verified baseline before the format v2 and cache restructuring commits. On Linux x86-64, the builds below passed all Rust unit, integration and doc tests, the separate PostgreSQL 18.1 differential test, and all-target Clippy with warnings treated as errors.

| SQL build | MMDB implementation |
|---|---|
| Historical locked build (`3688f77`) | Published MMDB 6.0.5 |
| Historical combined PR build | [Native revision 15cb52b](https://github.com/rust-util-collections/mmdb/commit/15cb52bde1d22b42cc13ad12f2cc1972fa72c777), verified at that stage via a Cargo path override |
| Current locked build | Published MMDB 6.0.7 ([tag v6.0.7](https://github.com/rust-util-collections/mmdb/releases/tag/v6.0.7)), pinned as `mmdb = "=6.0.7"` in `Cargo.toml`, `Cargo.lock` and `benchmarks/Cargo.lock` |

The unchanged benchmark package passed 12 Rust tests and two Python report tests. Independent source reviews by Claude Code and OpenCode corroborated the coordinator and savepoint findings. The PostgreSQL differential and executor regressions checked fallible predicates and NULL join keys.
