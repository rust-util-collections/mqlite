# Implementation performance diagnostics

These are short calibration and bottleneck investigations, not M3 release results.

The checked-in copies use `mqlite` as the engine label. Their sample-file checksums cover the relabelled bytes. Dataset, executable, seed-file and oracle digests identify the original runs. Git revision `74bd910` preserves the original archive bytes. Its research notes also list the paths and branches used on the measurement host.

| To inspect… | Start with |
|---|---|
| SQL results across engines | [Million-row diagnostics](#million-row-paired-diagnostics) · [Complete candidate matrix](#complete-60-scenario-candidate-diagnostic) |
| Changes to native storage | [SST point reads](#native-mmdb-sst-point-read-layout) · [Mapped reads and index retention](#mapped-sql-comparison-and-alternative-index-retention) |
| What the benchmark infrastructure verified | [Calibration smoke run](#actual-two-stage-calibration-smoke) · [Interrupted journal run](#actual-release-journal-interruption-smoke) · [Incomplete independent calibration](#first-independent-calibration-incomplete-saturation-stage) |

## Local SQL diagnosis

The harness executed all six families at one and four connections with a 4,096-row database, resident 1,024-row active set, about 256 bytes of payload, 16 MiB cache budget and short measurement intervals. All 72 initial trials reconciled their business state. The linked SQLite was 3.54.1 and the local Turso SDK was 0.8.4 with WAL and FULL synchronization readbacks. The filesystem was local btrfs with Zstandard compression. The host was an AMD EPYC 9474F (Linux x86_64).

The subsequent point/range/single-write diagnostic used the same workload and a 0.6 s measurement interval. Each optimization run completed 36 reconciled trials.

| Workload | mqlite before optimization (requests/s) | mqlite after prepared-plan, row-buffer and cached-root work | SQLite in the latter run | Turso in the latter run |
|---|---:|---:|---:|---:|
| Point, 1 connection | 465,035 (small initial point run) | 1,392,563 | 411,949 | 882,978 |
| Point, 4 connections | 532,525 (prior row-buffer run) | 1,732,776 | 689,345 | 1,296,540 |
| Range, 1 connection | 115,283 | 262,387 | 277,617 | 260,362 |
| Single write, 1 connection | 1,402 (prior row-buffer run) | 1,385 | 2,321 | 2,422 |
| Single write, 4 connections | 887 (prior row-buffer run) | 873 | 1,727 | 1,672 |

The figures are illustrative, from individual short runs. They do not establish confidence bounds or the individual-regression cap. The durable single-row write remains a material shortfall.

## Native storage investigation

Run the storage-only diagnostic on the same filesystem:

```sh
cargo run --release --locked --manifest-path benchmarks/Cargo.toml --features storage-study --bin storage-study -- /path/to/local/scratch 1.5
```

Each writer performs independent blind updates on its own key with 256-byte values. Native redb uses Immediate and MMDB 6.0.5 uses one atomic WalSync batch per logical request. Each engine is checked for the last confirmed value of every key. Three short rounds were alternated per connection count. Medians on the host above were:

| Concurrent writers | redb commits/s | MMDB commits/s | redb p99 (us) | MMDB p99 (us) |
|---:|---:|---:|---:|---:|
| 1 | 1,753 | 2,642 | 1,265 | 830 |
| 4 | 1,495 | 5,925 | 1,156 | 1,515 |
| 16 | 1,492 | 15,187 | 1,320 | 1,958 |

MMDB's concurrent raw batches share synchronization work, and redb's native writer serializes entire transactions. MMDB's raw results cannot substitute for SQL isolation or tail latency under an equal offered load. They justify the storage decision's next prototype stage: exercise a snapshot plus serializable validation and durable grouped commits through the same SQL workloads, while retaining the verified redb implementation. Neither backend is declared a release winner here.

## MMDB comparison through public SQL

A 72-trial diagnostic with closed seed databases, isolated child processes, a 4,096-row database, a 1,024-row active set, one and four connections, and 0.8 s measurements completed all business-state checks. It used the experimental MMDB adapter and the same SQLite and Turso versions. The [checked-in dataset](results/closed-seed-smoke) includes all samples, the input manifest and the environment. Its relabelled sample file has SHA-256 `f492ff50c4c74347f8def418c24749fc921bca18d384206d0224bb99c0d953ea`. This was deliberately a dirty-tree development run, before the full payload/index oracle and borrowed-row optimization; its binary is not a release candidate.

| Family | Connections | MMDB SQL requests/s | SQLite requests/s | Turso requests/s |
|---|---:|---:|---:|---:|
| Point | 1 | 803,483 | 419,291 | 849,872 |
| Point | 4 | 981,088 | 696,741 | 1,361,331 |
| Covered range | 1 | 232,560 | 264,304 | 257,990 |
| Covered range | 4 | 561,903 | 662,462 | 869,151 |
| Single-row durable write | 1 | 2,282 | 2,314 | 2,401 |
| Single-row durable write | 4 | 4,883 | 1,687 | 1,954 |
| 16-row indexed batch | 1 | 1,757 | 1,397 | 1,402 |
| 16-row indexed batch | 4 | 2,916 | 1,101 | 1,382 |
| 95:5 read/write mix | 1 | 47,070 | 41,932 | 46,202 |
| 95:5 read/write mix | 4 | 104,809 | 39,722 | 41,123 |
| 50:50 read/transfer mix | 1 | 4,307 | 4,656 | 4,421 |
| 50:50 read/transfer mix | 4 | 8,043 | 3,583 | 3,349 |

The write-concurrency benefit persists through SQL, while resident reads and single-connection transfers need further work. The matching latency trials offered only 100 requests/s for every family and lasted 0.8 s; they contain too few tail observations to support a release comparison. Subsequent calibration must use independent data and sustainable workload-specific offered rates, not these smoke defaults. The candidate is not a release replacement for redb.

## Million-row paired diagnostics

Two non-release runs used 1,000,000 rows, deterministic varied payloads, a 16 MiB requested cache budget, 4,096 resident keys and the full large key set. Both isolated each trial process and verified successful request replay. The second run also used the candidate's bounded immutable read caches, pre-read each closed seed copy into the OS page cache, and used a common 20 ms native wait with bounded retry jitter and precise arrival pacing.

| Diagnostic | Trials | Valid | Raw sample SHA-256 |
|---|---:|---:|---|
| Cold seed copy, 1.2 s measurement, 36 scenarios | 216 | 204 | `8b8a1e4828c48a0b51cd2f15c1e056ddb2f0a3a9b8cfae9e4031d1c6068c7fec` |
| Warm seed copy, 2.0 s measurement, 32 scenarios | 192 | 192 | `c70b875dcb9a64c1e656a6580f7f1c4002d80d22fbabd08842bdd92256dabac6` |

Every trial's compact metrics, failures, resource readings, manifest and environment are retained in the [cold summary](results/million-cold-summary.json) and [warm summary](results/million-warm-summary.json). The summaries record the content hashes of both raw JSONL files on the measurement host. `benchmarks/summarize_diagnostic.py` regenerates these reports without applying release scoring. Both binaries were development builds identified as dirty source trees; the warmed run changed several factors together and cannot isolate each optimization's benefit.

Selected warm-run successful requests per second:

| Family | Connections | Active set | MMDB SQL | SQLite | Turso |
|---|---:|---|---:|---:|---:|
| Point | 1 | Resident | 1,504,664 | 379,523 | 725,818 |
| Point | 1 | Large | 103,785 | 218,272 | 305,432 |
| Covered range | 4 | Resident | 1,270,112 | 1,336,556 | 901,799 |
| Covered range | 4 | Large | 210,307 | 867,920 | 630,012 |
| Single-row write | 16 | Large | 17,280 | 1,908 | 2,334 |
| Transfer mix | 1 | Large | 3,674 | 3,728 | 3,764 |
| Transfer mix | 16 | Large | 31,503 | 1,553 | 3,943 |

The warm diagnostic has an unweighted geometric mean gain across its 64 available throughput/p99 cells of about 2.04 against SQLite and 1.51 against Turso. These are **not** the registered six-family score or a confidence bound. Nineteen cells are below each baseline; 15 against SQLite and 17 against Turso exceed the individual regression magnitude caps. The large point and range cells and some mixed-workload tail observations remain substantial deficits. The next investigation isolates native SST block layout and admission policy under the same cache budget. The full M3 gate is unchanged.

## Native MMDB SST point-read layout

`storage-read-study` seeded and closed one million 280-byte rows and one million corresponding secondary-index keys, using native WalSync batches, a 4 MiB native cache and deterministic values. It pre-read the closed files, reopened each case, warmed for 0.5 s, and measured 1.2 s with one or four native snapshot readers. Every lookup checked the requested row ID and value size. This compares native I/O/layout and cache admission only, without SQL or the upper read cache. The tail samples cover every 16th lookup, so they are diagnostic rather than the release p99. All 60 samples are in [mmdb-block-layout.csv](results/mmdb-block-layout.csv), SHA-256 `bf140ffe8f30ccfaaf0e03fbe55d7765dbf710e46c54398f3fa5a722a6e3c0f0`.

| Block size / restart interval / fill policy | 1 large reader, requests/s | 4 large readers, requests/s | 1-reader sampled p99 (us) | 4-reader sampled p99 (us) |
|---|---:|---:|---:|---:|
| 4 KiB / 16 / always (initial setting) | 112,916 | 183,985 | 41.6 | 158.2 |
| 4 KiB / 16 / repeated-key admission | 131,166 | 416,810 | 28.2 | 41.1 |
| 8 KiB / 4 / always | 203,094 | 275,068 | 19.4 | 131.4 |
| 8 KiB / 4 / repeated-key admission | 256,532 | 811,088 | 7.2 | 13.3 |

The larger blocks and reduced cache admission on one-pass random keys materially improve the native large-read path. Smaller blocks performed worse in this dataset, likely because of increased index and cache pressure; that explanation is a hypothesis rather than a profiler result. The layout is a candidate for SQL-level tuning, not an adopted release setting. Further tests must confirm behavior under the complete SQL workload, budget and durability requirements.

A second native run extended the study to 16/32 KiB blocks, 4/8 MiB native caches, optional seed compaction and a two-second warmup. Its [20 raw cases](results/mmdb-block-tuning.csv) have SHA-256 `50e2ec318022a172098c2d2c4ef1d7575f80c5380db8baa36f5d4ac63e08c2b1`. For the 8 KiB, four-restart, 4 MiB setting, the uncompacted large set returned 284,216 and 777,632 lookups/s with one and four readers; the compacted files returned 279,277 and 840,192. Increasing the native cache did not materially improve the single-reader result in this uniform workload. The candidate therefore experiments with the measured 8 KiB layout and repeated-key admission without growing the native cache or requiring manual seed compaction. The native cache's weighted occupancy is recorded; it is not a complete process memory measure.

## Actual two-stage calibration smoke

The complete two-stage calibration command was exercised on a clean, identified release-profile build at `6c04c633f32710e3916893c6685f04edbd4a5f5c`, using one deliberately small scenario (16 connections, resident single-row writes, 4,096 rows). All six ten-second throughput and open-loop trials reconciled. The three throughput rates were 17,270 (MMDB SQL), 2,014 (SQLite), and 2,342 (Turso) requests/s. The first common rate of 1,410 requests/s completed successfully on all three engines and preserved the same business-state digest. This validates the calibration workflow and rate registration; the subset is not a full release matrix and cannot pass the release scorer. [Original manifest, environment and raw trial records](results/calibration-smoke) are retained and independently checked by `benchmarks/verify_calibration.py`.

## Tuned SQL paths and direct backend comparison

A focused million-row diagnostic using 8 KiB SST blocks, repeated-key admission, a three-second warmup and three-second measurements completed 72 of 72 verified trials. The [summary](results/tuned-sql-summary.json) records the raw SHA-256 `98c81fb03ca92625feb0699317527e7e5b5bc31af12bd2e7c6a2588bd0fc7ab6` and environment. For the candidate, large one-reader point throughput improved from the preceding short warm-run 103,785 to 231,452 requests/s. Large 16-reader point and range throughput reached 1,655,148 and 970,138 requests/s. These runs change both layout and timing, and are not an isolated causal estimate.

The next diagnostic compared both mqlite backends with the same baseline workloads, one million rows, five-second warmup, three-second intervals, and eight selected scenarios. The candidate included prefix-packed index captures, inline typed point keys and uncontended caller commits. Both runs verified 47 of 48 trials: one saturated Turso writer case and one saturated SQLite writer case failed their request deadline, respectively. Their incomplete pairings remain invalid, rather than being scored on the surviving requests. [MMDB summary](results/paired-mmdb-summary.json), raw SHA-256 `5c2259aaccd8f668abdc8e3974da66153c7662d48491b47fe9c7ef9c9a1a0a23`, and [redb summary](results/paired-redb-summary.json), raw SHA-256 `4492410ac16ec1fe843cec3d9482a88848e232d67d1f1ece0b910e5d0c735b2a`.

| Selected workload | Candidate MMDB SQL requests/s | Its SQLite / Turso baselines | Redb SQL requests/s |
|---|---:|---:|---:|
| Large point, 1 connection | 217,502 | 207,095 / 316,371 | 326,006 |
| Large point, 4 connections | 562,305 | 912,384 / 817,978 | 757,541 |
| Large covered range, 1 connection | 395,050 | 276,917 / 236,232 | 175,685 |
| Large covered range, 4 connections | 1,216,399 | 1,015,461 / 683,836 | 506,145 |
| Resident durable write, 1 connection | 2,314 | 2,267 / 2,211 | 1,216 |
| Resident durable write, 4 connections | 4,570 | 2,363 / 2,438 | 901 |
| Resident durable write, 16 connections | 17,692 | 1,946 / invalid | 846 |
| Large 50:50 transfer mix, 1 connection | 4,064 | 3,778 / 3,617 | 1,273 |

For the candidate's large covered ranges, the one- and four-reader p99 values were 4.3 and 5.0 us, versus the corresponding SQLite 7.7 and 10.1 us and Turso 8.3 and 10.4 us. Large point throughput and tail latency still regress against Turso; the one-writer durable p99 was 1,649 us versus 1,354 and 1,341 us. The redb read path remains competitive on large point throughput, but its native single-connection durable-write rate is substantially below both other engines. Merely grouping multiple logical redb writers would not remove that single-connection deficit. No backend passes the full registered release rules on these diagnostics.

The same study identifies native single-writer starvation in some saturated baseline runs. The next manifest uses an identical optional FIFO client write-admission policy for both baselines while keeping their native WAL/FULL acknowledgments. Wait is measured inside the business request. This strengthens the comparison and requires independent recalibration; earlier native-admission results remain intact.

## Rejected native point-cache experiments

Two scratch-only changes to the pinned upstream MMDB source were investigated without modifying that checkout or the released dependency. Both used the same million-row 8 KiB/four-restart dataset and repeated-key data admission:

- Separating index-leaf admission from data-block admission increased median one-reader native throughput from 249,595 to 262,678 requests/s across three short rounds; four-reader throughput changed from 797,768 to 813,188, with no convincing tail improvement. These small differences do not justify a native API change. See [the raw comparison](results/mmdb-index-admission.csv).
- Caching full structural data-block validation by file/block identity and an additional content/bounds fingerprint after native CRC verification did not yield an advantage. Median native one-reader throughput changed from 256,889 to 256,818; four-reader throughput fell from 887,304 to 798,886. The corresponding median sampled p99 worsened. The existing full validation path is retained unchanged. See [control](results/mmdb-validation-base.csv) and [experiment](results/mmdb-validation-experiment.csv).

## Native read I/O and WAL allocation experiments

A scratch-only read study changed only the immutable SST read transport from positional I/O to a read-only file mapping, retaining the existing copy and native integrity validation. With one million rows, the same 8 KiB/four-restart layout and 4 MiB native cache, the three-round medians were:

| Native read path | 1 reader, requests/s | 4 readers, requests/s | 1-reader sampled p99 (us) | 4-reader sampled p99 (us) |
|---|---:|---:|---:|---:|
| Positional | 280,162 | 792,627 | 6.26 | 13.82 |
| Mapped | 403,607 | 1,010,247 | 4.96 | 12.76 |

The mapped process reported a 377,572 KiB high-water RSS compared with 60,528 KiB at the end of the positional process's runs. Mapping file pages is distinct from retaining heap blocks, but the additional resident-address-space footprint is material. [Positional data](results/mmdb-native-read-buffered.csv), SHA-256 `822d0e80fc1f495d6d06e8791e4a5cea61ab5a824bb6f0324ffc446e247f73b5`; [mapped data](results/mmdb-native-read-mapped.csv), SHA-256 `e556c06125262be7ad13c07d33919bbcb9233afef2dd2d39769c3c3a7641d082`.

This justified the explicitly authorized **local, optional** native experiment. MMDB revision `e74abe5` adds a bounded read-only raw SST mapping budget, positional fallback, resource gauges, and exact copy/validation tests while preserving the ordinary reader as the default. The sibling mqlite branch `experiment/mmdb-mapped-sst` at `472b51a` compares buffered and mapping-enabled SQL against SQLite with an equivalent verified `mmap_size` allowance and the pinned Turso SDK (no configurable file mapping option). It samples live PSS as well as peak RSS. Neither branch is pushed; the original MMDB master and mqlite default dependency are unchanged. The explicit mapping-fault failure trade-off is documented in the native branch.

A separate scratch-only WAL experiment preallocated 8 MiB physical extents per new WAL without changing its logical length or sync policy. Medians over three raw native write rounds were:

| Native WalSync test | Normal requests/s | Preallocated requests/s | Normal p99 (us) | Preallocated p99 (us) |
|---|---:|---:|---:|---:|
| 1 saturated writer | 2,550 | 2,592 | 816 | 802 |
| 4 saturated writers | 5,802 | 5,872 | 1,595 | 1,513 |
| 16 saturated writers | 15,379 | 14,947 | 1,943 | 2,097 |
| 1 paced writer, 700 requests/s | 700 | 700 | 779 | 797 |
| 16 paced writers, 700 requests/s | 700 | 700 | 919 | 1,321 |

The preallocation did not consistently improve performance and consumed over 16 MiB of allocated file blocks in the one-writer trial instead of about 1.3 MiB. It is rejected; the native WAL path remains unchanged. [Normal raw data](results/mmdb-wal-base.csv) and [preallocation raw data](results/mmdb-wal-preallocated.csv) retain all cases.

### Mapped SQL comparison and alternative index retention

The isolated SQL experiment compared three independently seeded configurations with one million rows and the same five selected read scenarios. All 90 trials passed their exact business-state checks. SQLite's `mmap_size` was verified against each allowed mapping size, while Turso 0.8.4 used its ordinary local read path. The complete summaries preserve native revision, executable identity, request counts, file gauges and live process memory:

- [Buffered](results/mapped-sql-buffered-summary.json), raw SHA-256 `e458071a6d09c457ed4c18670bb25d395688f18d3a5f9fef165952f7877a31d4`.
- [512 MiB allowance](results/mapped-sql-mapped512-summary.json), raw SHA-256 `d95628e99508826c7a3560c9690bdd425c3a4a37fc1d982d220a9265b466b758`.
- [64 MiB allowance](results/mapped-sql-mapped64-summary.json), raw SHA-256 `b9fef2a4968dcc69b09d04d5f9dad2bcbd158fe7342467c2aaac3279e7561a27`.

| Large point, one connection | Candidate requests/s | SQLite | Turso | Candidate PSS (KiB) | Candidate p99 (us) |
|---|---:|---:|---:|---:|---:|
| Buffered | 199,441 | 238,742 | 292,901 | 30,182 | 10.55 |
| Mapping allowance 512 MiB | 289,586 | 316,179 | 280,490 | 328,510 | 8.91 |
| Mapping allowance 64 MiB | 228,852 | 263,069 | 328,252 | 63,216 | 10.12 |

Mapping alone does not resolve the large-point tail or four-reader shortfall; the full allowance also increases file-backed process residency substantially. It remains optional, not the recommended default.

Scratch-only native read experiments then separated index-leaf lookup from data-block I/O. Native 8 KiB blocks with the original leaf path, a flattened decoded index, and retained existing validated partitioned leaves were compared across smaller data-block sizes. All [raw study CSVs](results/native-retained-index) are preserved. The native seed and workload use the same million-row data shape and native 4 MiB block cache; the scratch retention variants were unbounded prototypes, so these are not equal-budget SQL results.

| Native index and data path | 1 reader requests/s | 4 readers requests/s | Sampled p99, 1 / 4 readers (us) | Maximum process RSS (KiB) |
|---|---:|---:|---:|---:|
| Original leaves, 8 KiB blocks | 271,247 | 733,028 | 6.71 / 14.91 | 45,764 |
| Flat index, 2 KiB blocks | 421,442 | 1,153,201 | 5.01 / 10.03 | 102,120 |
| Retained leaves, 4 KiB blocks | 365,279 | 1,149,955 | 5.43 / 9.21 | 70,728 |
| Retained leaves, 2 KiB blocks | 434,197 | 1,152,357 | 4.92 / 10.37 | 62,660 |
| Retained leaves, 1 KiB blocks | 448,941 | 1,210,266 | 4.92 / 10.60 | 73,376 |
| Retained leaves, mapped 2 KiB blocks | 680,851 | 1,677,435 | 3.93 / 9.11 | 356,988 |

Retaining the existing validated partitioned index is simpler and requires less metadata than flattening decoded index entries. The 2 KiB buffered path is the next measured candidate because it improves scalar throughput without requiring file mappings or the flattened metadata. The independent native experiment's commit `b27b963` implements an explicit whole-file index reservation and fallback, reconciles actual allocation sizes, and retains native CRC, structural validation and MVCC semantics. The downstream comparison reserves its index allowance within a common all-engine cache budget and records actual memory and retention coverage. None of these short studies is a formal M3 pass.

### Bounded retained-index SQL results

The local native revision `b27b963` and downstream revision `6511041` ran 12 selected million-row scenarios with a common 32 MiB requested cache budget, including a 12 MiB allowance for validated retained leaves subtracted from the candidate's ordinary cache budget. The SST block size was 2 KiB and file mapping was disabled. All 72 trials reconciled. See the [actual per-trial summary and resource data](results/retained-index-sql-summary.json), raw sample SHA-256 `c46e5b10962ef32f18807cab102ecbaf5cfabd71f9220835693777592917e54d`. The candidate reported approximately 11.1 MB of retained index and no capacity fallback in the one-reader point trial.

| Workload | Connections | Candidate throughput | SQLite | Turso | Candidate / SQLite / Turso p99 (us) |
|---|---:|---:|---:|---:|---:|
| Large point | 1 | 309,802 | 251,722 | 328,858 | 7.29 / 7.05 / 5.84 |
| Large point | 4 | 811,499 | 932,226 | 807,538 | 15.81 / 12.44 / 8.20 |
| Large point | 16 | 2,355,863 | 381,745 | 914,578 | 18.40 / 22.37 / 12.11 |
| Large covered range | 1 | 422,985 | 264,445 | 218,817 | 3.50 / 9.74 / 10.30 |
| Large covered range | 4 | 1,184,667 | 1,104,532 | 702,301 | 5.97 / 14.70 / 11.07 |
| Resident durable write | 1 | 2,218 | 2,131 | 2,025 | 1,271 / 1,893 / 2,012 |
| Resident durable write | 16 | 16,491 | 1,660 | 1,611 | 1,659 / 1,193 / 1,165 |
| Large read-heavy mix | 1 | 35,649 | 34,536 | 34,386 | 575 / 6,946 / 10,295 |
| Large transfer mix | 1 | 3,965 | 3,702 | 3,631 | 1,068 / 18,977 / 18,018 |

The selected regular read/write paths are closer to both baselines with much lower process residency than the full mapping configuration. Large point tail latency, some point-throughput cells and high-concurrency durable acknowledgment tails remain outside the strict individual cap. Subsequent candidate work avoids duplicate native cold-block validation/search work and hot shared read metrics/root acquisition overhead. Full-matrix diagnostics and independent calibration are still required.

### Actual release journal interruption smoke

An explicitly diagnostic, two-round journal smoke run with two workload scenarios terminated its own parent runner during the first round. The same frozen executable resumed with an external-interruption reason, retained the first two observations and their partial-round marker, repeated the full first round, and sealed both rounds. The independent auditor reported `verified=true`, two complete rounds, one interrupted attempt and original sample SHA-256 `30bfdaea79c333d763d0d9f3807204b13c9e5c4ae0fe285fcf90dd866fafd02f`. The [checked-in journal and audit](results/release-journal-smoke) use the current engine label. The measurement host retains the full physical seed images and original output. This demonstrates the infrastructure's recovery behavior, not a release comparison. The official scorer rejects the smoke purpose.

## Complete 60-scenario candidate diagnostic

The clean downstream revision `2b644f16fc01e009164b8d254339642180691b9f`, native revision `70e11de48ca0c3c3a04a470915e5af1523cb9702`, exercised every registered family, both working sets, and all five connection counts. It used one million rows, the bounded 12 MiB retained index allowance within the common 32 MiB cache configuration, 2 KiB blocks, no file mappings, and the same durable SQL adapters. It retained the requested two-second warmup and measurement intervals as **one diagnostic round**. All 360 trials verified their complete successful request and final data oracle. See the [full diagnostic summary](results/candidate-full-matrix-summary.json); the original 9,888,806-byte JSONL has SHA-256 `7d2cfc3397ae0173e23ed917eadab623f817365272f958bcd762683e46b22322`.

| Diagnostic measure | SQLite comparison | Turso comparison |
|---|---:|---:|
| One-round geometric overall gain | 2.849 | 3.090 |
| Throughput-only geometric gain | 3.023 | 2.955 |
| Reciprocal p99-only geometric gain | 2.684 | 3.232 |
| Cells below baseline (of 120) | 16 | 9 |
| Cells outside the individual magnitude cap (of 120) | 8 | 7 |

Every throughput cell was within the allowed magnitude cap; all out-of-cap cells in this short run were latency. They include large-point p99 and intermittent synchronous-write/transfer tails. One candidate four-connection resident writer trial had p99 about 22.5 ms while neighboring trials were substantially lower; this cannot establish a causal conclusion from a single two-second window. No samples were removed. These figures are descriptive and do not establish either required confidence bound or a release pass.

Selected large-set throughput at 16 connections (confirmed business requests/s):

| Family | Candidate | SQLite | Turso |
|---|---:|---:|---:|
| Point | 3,467,896 | 378,082 | 900,392 |
| Covered range | 4,920,968 | 1,026,526 | 932,371 |
| Single-row durable write | 16,872 | 1,272 | 1,248 |
| Indexed 16-row batch | 3,796 | 369 | 365 |
| 95:5 read/write mix | 359,484 | 25,386 | 26,278 |
| 50:50 cross-table transfer mix | 28,850 | 2,814 | 2,748 |

The subsequent independent calibration used the frozen follow-up downstream revision `1a0d18eedf07aacb3fb4b252f61612992fccbc35` (same native revision and storage geometry; writer distributions and host-affinity provenance added), the full 60-scenario template, distinct dataset seed, common FIFO baseline admission, and a fixed affinity of 24 distinct physical cores for all three engines. The run recorded its environment and every completed trial. The eventual registration retains 12 paired rounds, 30-second warmup and 180-second measurement intervals. The timed portions alone total about 252 hours for 4,320 trials, not counting data reset, verification, and maintenance. The official statistical and individual-regression gate is unchanged.

### First independent calibration: incomplete saturation stage

The calibration on the identified binary SHA-256 `32cd08952189c069e1dc4b8fd16de7f20573e49704938b5dfe11d59a9f7a9594` stopped according to the registered invalid-trial rule after all three observations of scenario 38 (`batch_write`, 16 connections, resident set). Of 117 completed throughput observations, 116 fully verified. SQLite's trial recorded 5,276 measured business requests, 5,261 successes, 15 known client-writer admission deadline failures, one late success, zero unknown outcomes and zero retries. All 16 worker counts were nearly identical. The candidate and Turso trials in that same scenario verified. No latency-stage manifest or calibrated release manifest was created.

The failure is consistent with one prolonged writer service interval (or a scheduling stall) delaying the other FIFO writers, rather than starvation by repeated successful acquisition. The raw sample does not attribute the stall to a particular syscall or engine stage. Do not score it using surviving successes, construct rates from the incomplete matrix, or select a favorable rerun. All [117 compact trial records](results/candidate-first-calibration-incomplete.json) are retained; raw 280,458-byte JSONL SHA-256 `0ff9d24d6eed434c122c2992e5414923c0c0d220b31580b36d61a8506e543a9c`. The original raw file, stderr, template and environment remain in the first calibration directory. Further targeted diagnosis and a new complete independent calibration are deferred until after the functional implementation goal. No performance measurements remain running under that goal.

The exact unpublished native and downstream source histories are also preserved in local Git bundles. Git bundle recovery into fresh bare repositories with the appropriate base histories reproduced their original commit identities; `git fsck` passed for both reconstructed candidate histories. The native bundle SHA-256 is `00593171c3a588a3e6d18f9d92ada16fc3d807bca574f1fd5fd9d9c31ccccab3`; the downstream bundle is `1290b75d3521cc0efeac857bd71ffc6e36f1290f88faf591dc80769a5d630fb8`. Both worktrees and the native master remain unchanged. The archives are not dependencies of the main branch and have not been pushed.
