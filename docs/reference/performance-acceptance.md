# Performance comparison

For each representative workload chosen before a round, compare mqlite separately with upstream SQLite and local Turso. **Parity with a baseline** means mqlite completes at least as many successful operations per second and its end-to-end p99 latency is no higher. Equality meets the target. Report the two comparisons side by side so readers can see where either metric falls short.

## Host resources

Give the engine under test a database memory budget of **one third of the host’s total physical RAM**, rounded down to whole bytes. The target is a database with **at least 1 GiB** of memory. Use a host with at least 3 GiB of physical RAM so that the one-third share meets that minimum. For example, on a 48 GiB host each engine receives a 16 GiB budget when it runs. Record total physical RAM, the per-engine budget and the cache settings used to implement it. Operating-system file caching and other process allocations can affect actual memory use.

## One round at a time

1. **Choose the work.** Name the workload, data size, query or transaction, concurrency and arrival rate. Specify what counts as a correct result or a durable commit. For example, a primary-key lookup consumes and checks the returned row, and a batch counts as one operation when its transaction commits.
2. **Run under comparable conditions.** Run each engine in turn on the same host and filesystem using that budget. Make all cores available and leave thread placement to the operating system. Use equivalent data, requests, transaction boundaries and durability settings. Record the versions, engine settings, warmup and measurement conditions so the comparison can be repeated.
3. **Finish the report before starting another round.** Include every selected workload and the result from each engine. Give the evidence and the conclusion for each baseline. Use the completed report to decide whether to change a setting, investigate a result or run another round.

## Results to report

| Metric | Measurement | Parity against each baseline |
|---|---|---|
| Throughput | Confirmed successful operations divided by elapsed time at the same concurrency. For a batch, state the rows per transaction. | mqlite operations/s ≥ baseline operations/s |
| End-to-end p99 | The 99th percentile from scheduled arrival to response or commit acknowledgment under the same offered load. Include waiting and retries. | mqlite p99 ≤ baseline p99 |

Give the absolute values and units for all three engines, the request and error counts, and whether the results or committed changes were verified. Report timeouts, omitted requests and unconfirmed writes alongside the successful operations. If a baseline is missing, work is incomplete, or variation leaves an apparent difference unresolved, mark the affected comparison **inconclusive** and explain why. Conclusions apply to the workload and conditions in that report.
