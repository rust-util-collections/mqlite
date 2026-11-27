# Implementation reviews and verification

The implementation checkpoints use independent local CLI sessions. Each session received a frozen source packet and a short English review prompt. Reviewers were asked to identify concrete defects and did not run tests or edit repository files. The project verified or reproduced claims independently.

## M0: File lifecycle and transaction admission

Clients: Grok Build 1.0.92 (`grok-4.7-build-fast`), Claude Code 2.1.332 (`moonshotai/kimi-k3.1-pro[1m]`), and OpenCode 2.4.2 (`omm/deepseek/deepseek-v4.1-flash`).

The initial common packet contained the storage adapter, database lifecycle, writer admission, transaction entry and native lifetime tests. Its SHA-256 was `66dbd9e45315866176ad562bb7d307edbfb0cc1d50e3d23725b5efbc4bc16f54`. Claude Code and OpenCode completed normally. Grok's initial nonstreaming request timed out without a public answer. A second review of the critical lifecycle and admission source (SHA-256 `2cd23c6562b0f2deb9fd57a57a99fe3ae3fef2b0c011580e094a4496681cd35a`) completed normally.

| Finding | Disposition and evidence |
|---|---|
| Claude Code: a pathname replacement between identity registration and redb open could associate two different inodes. | Adopted. Existing paths are opened without create/truncate, the nonempty descriptor supplies the identity, and that descriptor is passed to redb. The pathname identity is checked again. redb 5.0.0 initializes an empty backend only. See `src/storage/redb_store.rs` and the [native entry points](https://github.com/cberner/redb/blob/0d53424a7e0a38b2665e4d41f40bb6372da953ad/src/db.rs#L2390-L2498). |
| Claude Code: remove the newly created file on any initialization or synchronization failure. | Rejected for uncertain publication. The lifecycle contract preserves a potentially committed file for reconciliation. Opening an incomplete file reports an error; repeated explicit creation never overwrites it. |
| OpenCode: the writer permit might drop before native ownership on an error. | Verified against native signatures. Both native terminal methods consume the write transaction. Rust destroys that ownership before returning their Result. Fault status is published before mqldb releases the permit. Tests inject actual native commit errors and verify that subsequent writers cannot enter. |
| OpenCode: native close with a live transaction might release file registration too early. | The public lifecycle rejects close before consuming the native handle while any connection, request, reader or writer remains. Cold maintenance keeps registration through close, copy and reopen. Lifecycle tests cover InUse, aliases and shared handle invalidation. |
| Grok: the reviewed cancellation notification and registration ordering do not lose the wakeup, and the native store drops before its file registration. | Confirmed. Cancellation publishes its flag and coordinates notifications with the state mutex. FIFO, timeout, cancellation, fatal wakeup and maintenance drain have deterministic tests. |

## SQL and relational consistency

The common packet covered savepoint frames, access-path selection, scans and mutation execution, with SHA-256 `b519027e1505eeadcb3740e5a4528cac6b8fe28b1103d619b26e03a64e9837b6`. All three clients returned public reviews successfully, with the same configured models as at M0.

| Finding | Disposition and evidence |
|---|---|
| Grok and Claude Code: a unique-value swap involving two rows should succeed when its final keys are distinct. | Rejected. The design implements nondeferrable PostgreSQL uniqueness, which can reject a conflicting intermediate row update. An actual PostgreSQL 18.1 reference process returns SQLSTATE 23505 for the tested swap. mqldb returns the same state and restores the original rows. |
| Claude Code: a conflict on both the specified DO NOTHING target and a different unique index must fail. | Rejected after differential verification. PostgreSQL 18.1 skips this row when the specified arbiter conflicts, and returns 23505 for a conflict solely on another index. mqldb matches both observations. |
| Grok: self-referential foreign keys and references to a non-primary unique key could be checked against the wrong row image. | These features are outside the first-release contract. The binder permits immediate references to the primary key of another table, and orders child components to match the parent key. Composite references and concurrent deletion/insertion have public SQL tests. |
| OpenCode: a leading prefix of a composite unique index could be selected as a unique point lookup. | The predicate already requires all index columns to have non-NULL equalities before choosing UniquePoint. Added an end-to-end regression for partial and complete keys, UPDATE and DELETE on the prefix. |
| OpenCode: releasing multiple savepoint frames should preserve the youngest before-image. | The retained ancestor needs the earliest image from the oldest released descendant when it has no previous image. The integration test releases an older marker with a younger descendant and restores rows and unique entries to the outer marker. Replay now processes frames individually in reverse order, reducing transient undo allocations. |

The reference process was built from the official PostgreSQL 18.1 distribution with C collation and exercised the shared query and constraint cases through `tests/postgres18.rs`. These reviews and regressions do not establish release performance or physical power-loss guarantees.

## Read-path concurrency optimization

The shared native-root and per-connection activity changes were reviewed independently by the same three CLI clients. Packet SHA-256: `a1daacd4ea2d2747f1c5295c54e8af19f6801441ad264c84bc4abe2e653d8f83`.

- Claude Code and Grok identified that an internal read permit retained only the activity slot while the connection registration could be dropped independently. The public borrowing contract prevented this through existing session calls, but the underlying lifecycle was made stronger: read leases now retain a reference-counted connection registration until release. A test drops the independent connection handle, verifies that maintenance and close remain InUse, then releases the lease and verifies close can start.
- OpenCode suggested holding a write lock through native commit so every overlapping read would receive the new root. This would block snapshot readers for the duration of synchronization and is unnecessary for linearizability. A reader overlapping the writer may legitimately observe the preceding committed state. The cache generation is published after native commit and before acknowledgment. A concurrent acknowledgment test requires every later read to see at least the acknowledged version, while a preexisting read-only transaction retains its original value.

## MMDB serializable comparison backend

Grok Build, Claude Code and OpenCode all completed the same frozen review packet, SHA-256 `7d52f63ef17f6b2e154841d951deaddd165fb0beb01a3b5a21096767b486e00f`, with the same clients and models as the previous checkpoints. It covered native snapshots, dependency validation, grouped commit, overlay range merging, and lifecycle. Their reviews were static; project tests below are independent.

| Finding | Disposition and evidence |
|---|---|
| Claude Code: a worker panic while holding the commit-state mutex can strand pending reply channels. | Adopted. The panic handler now recovers the poisoned queue, rejects new work, drains each pending request, and propagates the worker failure to close. Native close is attempted even when joining the worker fails. A deterministic gate forces a panic while a second commit is pending; both callers must return and the store must close. |
| Grok: the initial reverse native iterator step may fall below the requested range. | Rejected after examining the pinned native `ArcSnapshot::iter_with_range` and reverse iterator implementation. A regression checks forward and reverse scans across multiple 64-entry overlay pages with inserted, replaced and removed rows. |
| Grok: closing the underlying store while snapshots remain could invalidate readers. | The public database admission boundary prevents close with any live connection or transaction. An overlapping-writer test explicitly verifies InUse while the old reader retains its snapshot, then verifies its original contents. |
| OpenCode: write-write conflicts between accepted members of the same group could be missed. | The coordinator passes earlier accepted keys to `Request::conflicts`, which checks the incoming overlay and read dependencies. A barrier-started group of conflicting writers has exactly one successful commit. |
| OpenCode: reverse cursor continuation may skip or duplicate edits at a page boundary. | Covered by the forward/reverse range regression and a seeded savepoint reference-model test. The preserved lower bound and exclusive last-key continuation keep every returned logical key within the original range. |

The shared SQL and PostgreSQL 18.1 differential tests exercise the candidate's public interfaces, including typed point projections borrowed from native snapshots. The candidate retains a separate resource budget for private edits and read dependencies; this avoids treating a small savepoint budget as a ban on ordinary inserts. The alternative is experimental and these tests do not prove physical power-loss behavior or M3 performance.

## MMDB bounded snapshot read caches

The common packet (SHA-256 `033411e7aeff8d6a8a59bbf7fdf662c712967a7bc1e74c6092d0c0d543f64cf6`) covered the point and covering-index caches, native commit publication, eligibility, callback termination and memory charges. Claude Code and OpenCode returned public reviews; the initial Grok request timed out. Grok's focused follow-up (SHA-256 `9f963dd8a72ea35c93d6be601809900e236ca9fc7f2e6ec0e45b18a3db5666c2`) completed and confirmed the point invalidation and range epoch ordering.

- All three reviews ultimately found no concrete stale-read interleaving under the stated epoch-before-root protocol. The commit worker first advances the cache epoch, then removes every changed row suffix under the same shard locks used by inserts, then publishes the new snapshot. Old readers retain their native snapshot and cannot insert current entries. A deterministic project test pauses an old insertion while holding its shard lock, advances the epoch in the publisher, releases the insertion, and confirms that the old bytes cannot be acquired by the new epoch.
- The range cache stores only raw bounded physical index prefixes, not SQL results. The key includes the exact epoch, canonical bounds, direction and physical count. Ineligible residual/noncovering queries use the ordinary scan path. A callback stop before the requested count does not publish a partial prefix. Regression tests cover offset, both directions, inserted and deleted keys, exhausted empty ranges, rollback, and old snapshots.
- Claude Code noted that shard charges are an approximation of retained heap use, not process RSS. This is documented: the candidate allocates a quarter of the requested budget for point entries and an eighth for bounded range entries, plus fixed admission arrays. Native block caches, old snapshots and allocator overhead are accounted for separately in measured process RSS. The project verifies charge bounds under churn.

The optimization is confined to the optional comparison backend. It does not change commit durability, writer dependencies, or the default redb storage decision.

## Independent calibration and measurement protocol

Grok Build, Claude Code and OpenCode completed public reviews of the same frozen protocol packet, SHA-256 `083d34b39b45d179bb7051d76eee5135041d5d6dbc13493353d1c7bdfb35c0d9`. The packet covered registered manifests, two-stage calibration, retry/deadline accounting and scoring. No reviewer executed the benchmark.

| Finding | Disposition and evidence |
|---|---|
| Claude Code: throughput warmup should not require the open-loop schedule count. | Not a defect in this implementation. `measure` explicitly sends an open-loop warmup phase to every worker before either measurement mode; only the throughput measurement is closed-loop. The recorder checks the common warmup schedule, and real throughput and latency samples verify it. |
| Claude Code: path-filtered source comparisons could omit compiler configuration or a new input file. | Adopted. The registration compares the complete tracked tree against the calibration revision. Only the exact registered manifest and documentation Markdown may change. The runner records the release profile, compiler/options and features; its platform fingerprint binds those settings, the kernel, CPU, local filesystem and baseline versions to calibration. |
| OpenCode: the final manifest should identify each accepted latency attempt, and scratch-output validation should occur before creating files. | Adopted. The manifest records accepted attempt SHA-256 values, the exact configuration digest and hashes of the raw calibration artifacts and environment. All attempt manifests retain the independent calibration seed and rates. Release seed schedules are independently checked against the registered formula and paired across engines. Non-ignored scratch output inside the source tree is rejected before creating any files. |
| Grok: rate halving also occurs when valid requests finish at less than 98% of the common offered rate. | The finite-schedule drain criterion is deliberately a preregistered capacity test, independent of engine identity or comparative p99. A backlog still draining after the measurement window does not demonstrate a sustainable arrival rate. This criterion and the maximum number of halving attempts are explicit. |
| Grok: an absolute sample-count floor could exceed the number of scheduled requests in a shortened manifest. | Adopted. Calibration refuses a configuration with fewer than 100 scheduled tail observations and requires a longer measurement duration rather than producing an impossible or weakened release manifest. Manifest validation rejects a minimum exceeding the schedule. |

The scorer retains the design's two-baseline confidence and per-cell regression limits. Short diagnostics and calibration are not eligible release measurements.

## Native read-policy and packed index keys

Grok Build, Claude Code and OpenCode returned public static reviews for a frozen packet (SHA-256 `be41671d60a3922b7390d270268e9b734655259b3de0d7664e66507e0097d007`) covering explicit native cache fill policies, the pinned snapshot passed to native point and range calls, exact prefix-range eligibility and the bounded packed index cache. All three found no demonstrated wrong-result or lost-dependency case under the existing epoch protocol. Their conclusions preserve the rule that only read-only, covered, exact bounded scans can reuse a cached physical prefix; writers always register dependencies. The project independently exercises both scan directions, empty ranges, overlay edits, resource bounds and rollback. A subsequent refinement stores the common bytes of valid empty-payload index keys once and rejects nonempty payloads or over-budget captures without caching the incomplete result. Unit tests verify exact reconstruction, binary key bytes, wide prefixes and early termination.

## Versioned logical transfer

The three external CLI sessions all completed the same export/import packet (SHA-256 `1cd638cf3913050b64fe503e5960483e72c7bc6babf01928bbf82f3187911988`). Their principal concern was an imported allocator lower than existing object IDs. The catalog's preexisting `verified_tables` check already verifies **all** table and index IDs against that allocator, and `catalog::create_table` accepts allocated descriptor IDs without allocating replacements. For defense in depth, each imported descriptor now receives the high-water check before its staging transaction, and a regression covers a checksum-consistent stream with an invalid allocator. The import's approximate batch size is a soft flush target, not the hard statement/overlay/dependency budget; a large individual row may own one batch while still subject to each actual limit. Corrupt, truncated or trailing data never publishes a target. No reviewer ran the project tests.

## Uncontended caller commit path

The optional candidate uses the same serializable validation, native WalSync and snapshot-publication function on a caller thread when it is the only registered writer. Contended transactions still use the worker's grouped queue. The common packet (SHA-256 `c98551023da96e36b10e5907ec4697b4c598dea5dfaa593c22b2045f1aff54c5`) was reviewed by Claude Code and OpenCode; Grok's initial session ended without a public answer, and its focused follow-up (SHA-256 `cbab994fb162a8ea0a68c8ed4affb957a04142699435325c56b0e5415696cb61`) completed normally.

- Claude Code and Grok confirmed that caller and worker reserve the single commit owner under the state mutex and release it before waking the waiting queue. OpenCode's proposed separate-channel deadlock is not present: `StorageTxn::commit` creates the one request sender and paired receiver together, and unwinding drops the in-flight sender. The public admission prevents closing with a live transaction; native stop and worker exit use the same mutex-protected closing state.
- The project added a deterministic interleaving that pauses an uncontended caller before native write, queues both a disjoint and a conflicting writer, and verifies the old snapshot, two durable disjoint results and the conflicting writer's SQLSTATE 40001. A separate injected inline-commit panic verifies that the in-flight receiver returns CommitUnknown, the subsequently queued receiver receives a known storage failure, and reopening recovers the correct state. The existing worker-panic test still passes.

No durability guarantee, conflict rule or admission deadline was weakened for the optimization.

## Fair baseline writer admission and drain accounting

Grok Build, Claude Code and OpenCode completed public reviews of the common packet `c6dc4c1cb809263d91579a7d39846e94696d8cb41c8726a8eb53a156df38f4b5`. All confirmed that the baseline-only FIFO admission covers the complete business write, expires queued waiters under the same mutex, and charges wait and retries to the scheduled request. Their concerns about an unknown commit excluding remaining latency requests are handled by the preexisting fail-closed contract: `Counts::valid` requires zero unknown, omitted, late and failed requests; the scorer rejects the entire trial, not just those samples. The project never retries an unknown commit. The fixed 16-row batch size is encoded by the operation's array type, not a changing request detail.

An actual clean-build calibration of the initial FIFO adapter reconciled all six saturated/open-loop trials for 16 resident writers; the common accepted rate was 1,185 requests/s. The [raw calibration artifacts](results/calibration-fair-smoke) include executable fingerprints and native maintenance gauges. A follow-up reduces baseline admission overhead by waking only the FIFO head, while an expired head hands off under the same mutex. It retains the FIFO regression with an expired intervening waiter.

The new gauges also showed that SQLite's final worker disconnect could implicitly drain its WAL before the separate checkpoint measurement. The adapter now retains a small-cache idle control connection until after the explicit checkpoint, and the runner records worker disconnect time independently. This does not alter the timed durable commit or omit background work. The changes require a fresh calibration before a formal comparison.
