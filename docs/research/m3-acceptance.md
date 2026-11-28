# M3 acceptance on the Linux x86_64 reference host

**Release status.** mqlite completed independent calibration against SQLite and Turso. The registered comparison has no final performance verdict. Approval requires all 12 paired rounds, an audit of their sealed observations, and separate overall and per-scenario results against both baselines. [Registered manifest](../../benchmarks/manifests/m3-mmdb.json) · [Acceptance criteria](../reference/performance-acceptance.md)

The comparison uses published MMDB 6.0.5, bundled SQLite 3.54.1 and local Turso 0.8.4 on the same 24 physical cores. Its 60 scenarios span six workloads, five connection counts and two working sets. Each trial starts with a copy of a closed million-row database, a 16 MiB cache budget and 4,096 hot rows. Throughput counts successful business operations. End-to-end p99 runs a separate fixed-rate schedule and includes the wait from scheduled arrival to acknowledgment.

## Calibration findings

- **Large-set point reads** were the clearest throughput weakness. With one, two and four readers, mqlite reached 90%, 68% and 84% of SQLite throughput and 68%, 68% and 75% of Turso throughput in the second calibration. With eight and sixteen readers it exceeded both baselines. On the hot set it exceeded both at every tested connection count.
- **Batch writes** showed a trade-off between throughput and maintenance. At eight connections on the resident set, mqlite confirmed about 51,000 updated rows/s, compared with 10,900 for SQLite and 12,200 for Turso. Its database files peaked at 577 MiB, and clearing the remaining MMDB compaction took 1.82 seconds after the timed work.
- **Calibration integrity.** SQLite writer-admission timeouts stopped the first attempt. The second attempt synchronized each new trial copy before timing and established a common rate for all 60 scenarios. The original timeout's cause remains unresolved. These ten-second calibration measurements guide diagnosis. The registered scoring window is 180 seconds per trial.

## Public SQL and lower-level point-read cost

A matched diagnostic compared prepared SQL with a lower-level read that reused a pinned MMDB snapshot on an immutable database. Both paths decoded the row and checked its ID and all 256 payload bytes. With positive row caching disabled, SQL achieved 90.5%, 90.9% and 92.4% of the lower-level throughput at one, two and four readers. Bypassing per-statement SQL work improved the single-reader case by about 10.5%. The diagnostic used its own dataset and a fixed snapshot, which limits direct comparison with the release workload.

The release keeps 8 KiB blocks and one row per native key. A verified 4 KiB layout with a reallocated cache improved large-set hit throughput by only 3–4% and hurt covered range scans. Packing eight adjacent rows per key improved successful lookups, but four-reader throughput for missing rows inside a group fell to 2% of the unpacked rate. A model predicted roughly eight times the row-value bytes for indexed batch updates to packed rows. The packing study measured reads only.

## Scheduled arrival and SQL service

At eight readers and 267,331 requests/s, mqlite's full end-to-end p99 stayed near 15.5 µs in a separate replay with sampling on and off. At sixteen readers and 248,402 requests/s, it ranged from 25.8 to 397.6 µs. In the sampled run, waiting for dispatch accounted for 99.2% of elapsed time across the slowest 1% of sampled requests. The service interval also includes result validation and any descheduling after dispatch. The variation between runs leaves the cause of the earlier 2.47 ms calibration p99 unresolved.

## Recovery evidence

In 12 abrupt QEMU guest cuts, all 123 acknowledged transactions recovered and all 12 explicit rollbacks remained absent. Of nine attempts without a client receipt, three recovered in full and six were absent. The test discarded unflushed virtual sectors and passed integrity checks on reopen. Physical power stayed on at the hypervisor and storage devices. Deployment hardware still requires a separate power-loss test. [Software verification](release-verification.md) · [MMDB storage contract](../decisions/0001-storage-engine.md)
