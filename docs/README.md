# Documentation map

| Question | Start here |
|---|---|
| What SQL, transactions and Rust APIs does mqlite support? | [System design](design.md) |
| Why does mqlite use MMDB as its storage engine? | [Storage decision](decisions/0001-storage-engine.md) |
| Where is each contract implemented and tested? | [Engineering reference](reference/README.md) · [Test guide](../tests/README.md) |
| How should throughput and p99 be compared with SQLite and Turso? | [Performance comparison](reference/performance-acceptance.md) · [Benchmark guide](../benchmarks/README.md) |
| What has been verified? | [Verification and measured results](research/README.md) |
| Which SQL and MMDB costs did the joint review confirm? | [Review findings](proposals/sql-mmdb-review.md) · [Execution and storage proposal](proposals/execution-structures.md) |
| What native change would help explain slow durable commits? | [MMDB durable write report proposal](proposals/mmdb-durable-write-report.md) |
| How are changes reviewed and maintained? | [Contributor guide](../AGENTS.md) · [Audit registry](audit.md) |
