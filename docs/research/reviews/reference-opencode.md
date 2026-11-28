# OpenCode review of the engineering reference draft

> Historical excerpts relevant to SQL and transaction design.

**C. M0-M3, acceptance and performance.** The deliverables are implementable, but a list of p99, queue, hold, commit, RSS and file-size metrics needs a reproducible comparison. From M1, keep a manifest for dataset size, connections, rows per transaction, warm-up and repetitions. Use identical settings when comparing batches and single-row autocommit. At M2, repeat the workload on a cold-backup restore and smoke-test an earlier supported format. Expand to a release matrix at M3. Both reports should use the same fields and explain material deviations. The native recovery and batching probes and the savepoint model already exist. The 2/0 and 4/4 operator counts were expected results in the reviewed draft; confirm them at the public SQL interface.

This was a document review. The reviewer did not run code. Check the cited contracts and fixtures before treating predictions as observations.
