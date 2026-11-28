# Documentation map

Read the document that owns the question. A research note or proposal does not change the contract.

| Layer | What it owns | Start here |
|---|---|---|
| Product contract | Supported SQL, the Rust API, transactions, layout and recovery | [System design](design.md) |
| Decision | Why the engine is published MMDB 6.0.5 | [Storage decision](decisions/0001-storage-engine.md) |
| Implementation | How to trace that contract through the current source | [Engineering reference](reference/README.md) |
| Work | Tests, benchmarks, review and commits | [Test guide](../tests/README.md) · [Benchmark guide](../benchmarks/README.md) · [Contributor guide](../AGENTS.md) |
| Release status | Whether the registered M3 comparison has an accepted score | [M3 run](research/m3-acceptance.md). The rules are the [performance protocol](reference/performance-acceptance.md). |
| Evidence and history | Reviews, diagnostics and fault studies at the revisions they name | [Research index](research/README.md) |
| Proposals | Changes that are not in this release | [Execution structures](proposals/execution-structures.md) · [Durable write tracing](proposals/mmdb-durable-write-report.md) · [Cold point reads](proposals/mmdb-cold-point-read.md) |
| Defects | Confirmed open issues and accepted limitations | [Audit registry](audit.md) |

When two documents disagree about supported behavior, the system design wins. When they disagree about the M3 score, the M3 run record wins.
