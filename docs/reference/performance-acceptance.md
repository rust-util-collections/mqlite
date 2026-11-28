# M3 overall performance acceptance

Author: `ktmlm <hui.fan@mail.ru>`. Scope: local embedded OLTP. **Formal release measurements are pending and follow functional implementation review. The acceptance criteria remain unchanged.**

On each platform proposed for release, mqlite's end-to-end SQL performance must beat upstream SQLite and local Turso Database independently. A tie, a win against only one baseline, an advantage within measurement noise, or a missing valid baseline fails to establish a pass. A simpler implementation or lower development cost cannot waive the requirement. A small number of individual metrics may regress within the limits below. Correctness, isolation, and durability remain separate requirements.

## Independent baselines

| Engine | Configuration and adapter |
|---|---|
| Upstream SQLite | Pin the official release and compile flags. Use an in-process release build, local file, WAL, and `synchronous=FULL` on every write connection. Record pragma readbacks, transaction entry, checkpointing, and busy policy. [WAL](https://sqlite.org/wal.html), [synchronous pragma](https://sqlite.org/pragma.html#pragma_synchronous) |
| Turso Database | Pin the local embedded Rust engine, SDK, and release build. Record the logging and concurrency modes, sync settings, and evidence for their effective behavior. Use the local SQL interface. Exclude cloud round trips, remote replicas, and legacy libSQL. [Turso upstream](https://github.com/tursodatabase/turso) |
| mqlite | Use the application's public Rust SQL interface and redb Immediate. Raw redb point lookups and write batches measure storage overhead separately. |

Each engine may use its appropriate prepared interface, transaction entry, and officially supported optimized settings. Tune on independent calibration data and freeze the choices. Match host and filesystem, CPU and memory budgets, logical schema and indexes, parameter sequence, rows per commit, transaction boundaries, durability at acknowledgment, and required business outcomes. Allow necessary syntax adaptations such as placeholder spelling. Record isolation levels and verify concurrent outcomes. Select configurations that meet the same business guarantee. A cell without established equivalence remains unresolved and cannot be dropped or counted as a win.

## Workload and measurement

M1 establishes the benchmark manifest. At M2, calibrate on separate data and commit the manifest before the M3 trial. Include versions, seeds, working sets and caches, arrival rates, timeouts, retries, run order, number of rounds, and rules for invalid trials. Tune all baselines on equal terms. A later change requires a recorded reason, preservation of the old manifest and results, and a full three-engine rerun.

For the long formal measurement, the append-only round journal retains each original observation and the same closed, checksum-identified physical seed images across invocations. An externally interrupted, otherwise valid incomplete round may be replayed in full with its registered round seed and schedule, retaining the original partial attempt and documented interruption reason. A fully sealed round is never replayed. Recorded engine failures, incorrect results, invalid counts or changed evidence cannot use that rule. The final scorer also verifies the sealed-round journal and seed files.

The comparison may use the same FIFO application-side writer admission for both native single-writer baselines to avoid starvation under saturated load. It is a frozen manifest setting, not an exclusion of busy or waiting time: admission occurs inside the measured business request, readers remain independent, and every commit retains its native durable acknowledgment boundary. Compare and document this setting during calibration. Earlier native busy-handler trials are retained, including invalid runs.

| Equally weighted family | One business operation |
|---|---|
| Primary-key point read | Parameterized single-row query, consuming and checking the selected columns |
| Short secondary-index range | Identical prefix, ordering, and LIMIT, consuming the same ordered result |
| Single-row synchronous write | Update a row and acknowledge its individual transaction |
| Explicit batch write | Write 16 rows and associated indexes per transaction. Count the batch once when acknowledged |
| Read-heavy mix | 95:5 point reads and single-row updates by request count |
| Mixed reads and cross-table transactions | 50:50 queries and transfers by request count. Update both balances and insert the ledger entry atomically. Verify conservation |

Each family uses 1/2/4/8/16 connections and two preregistered working-set profiles, one resident and one larger than the agreed cache budget, for 60 scenarios by default. Start with one million rows with approximately 256 B of payload. Fix the actual size, key distribution, and cache warmup or reset procedure for each scenario in the manifest. Sustained writes must include routine checkpoint or compaction work. Disclose maintenance backlog and drain cost at the end. Cold start, writer wait under long reads, RSS, file growth, and recovery time serve as additional diagnostics and constraints. Any preregistered hard application budget must also pass.

Each scenario has two separately measured metrics:

- **Throughput.** Use a sustained closed-loop workload with fixed concurrency. Measure confirmed successful business transactions per second with a monotonic clock. Include queuing, retries, and the drain of outstanding requests in elapsed time. Report rows per second for batches as well.
- **Tail latency.** Replay the same open-loop arrival schedule and connection count on all three engines. Measure from scheduled arrival to final acknowledgment, including client backlog, queuing, and retries. Set the offered rate during calibration to a level all three can sustain. Record target and actual arrival rates. Compute nearest-rank p99 per round at position `ceil(0.99 * N)` in ascending business-request latency order. Freeze the minimum sample count and duration in advance.

Scored traffic consists of valid business requests expected to succeed. Charge transient Busy and conflict retries to the original request. Disclose terminal timeout, omitted requests, unconfirmed writes, unexpected business rejection, or wrong results. Remaining successes alone cannot establish a winning trial. A reproducible mqlite failure of this kind fails the gate. An invalid baseline or environment leaves the comparison inconclusive. Test deliberate faults and rejections separately.

## Score and release decision

Compute one score per platform for baseline `B = SQLite` and another for `B = Turso`. Test all three engines in each paired round using the same seed and reset conditions. Use `mqlite throughput / B throughput` and `B p99 / mqlite p99`, so a ratio above 1 favors mqlite for either metric. Take logs of positive, finite ratios. Weight scenarios equally within a family, give throughput and latency half the weight each, and weight all six families and all paired rounds equally. Exponentiate the weighted mean log ratio to obtain the overall gain against B.

| Gate | Decision |
|---|---|
| Overall superiority | For **each** baseline, the **one-sided 95% lower confidence bound must exceed 1.00**. Freeze the number of complete paired rounds (default 12) and balance the three engine orders. Bootstrap with replacement using whole rounds as clusters, a fixed seed, and 10,000 resamples. Retain all scenarios, metrics, and both baseline pairings in each sampled round, recompute the score, and take the 5th percentile as the lower bound. Decide on unrounded numbers. |
| Limited individual regressions | For each platform and baseline, take each metric cell's geometric mean gain across rounds. At most 10% of cells, rounded down, may be strictly below 1 (at most 12 of 120 by default). Every throughput cell must have gain >= 0.95, a maximum 5% throughput loss. Every p99 cell must have gain >= 1/1.05, a maximum 5% latency increase. Exceeding either limit fails. |
| Reproducibility | Publish absolute values and ratios per cell, raw round samples or reconstructible histograms, tail sample counts, overall scores and bounds, and every regression with an explanation. Incomplete runs, insufficient samples, and a bound that reaches 1 cannot pass. Rerun complete affected paired rounds for external faults only under preregistered rules. Preserve excluded runs and avoid selecting favorable reruns. |

A gain of 1.15 against SQLite and 0.99 against Turso fails. Even with both confidence bounds above 1, an individual 8% p99 increase against either baseline fails the default cell limit. The 10% count and 5% magnitude quantify the permitted minor trade-offs. Review and lock these values against application needs before formal measurement. Once the results are known, the release must meet the frozen rules.

If acceptance fails, analyze SQL execution, index maintenance, writer queuing, and synchronous commit separately. For a structural storage limitation, evaluate redb tuning or an MMDB prototype under the same baselines and rules. [Storage decision](../decisions/0001-storage-engine.md)

## Review of the protocol

Grok Build, Claude Code, and OpenCode independently reviewed this release gate. Grok identified the bias from removing slow or failed requests from p99, so retain every business request and terminal outcome. Claude Code identified the shared conditions within each round, motivating paired-round resampling and preregistered invalidation and retry rules. OpenCode's suggestions informed equal batch size, cache, and wall-clock measurement. The confidence bound applies to the overall score against each baseline. The count and magnitude caps apply to individual metrics. Compare the durability guarantee at acknowledgment across the engines' different storage implementations.
