# Independent design reviews

The initial SQL design received independent reviews from [Grok Build](reviews/grok.md), [Claude Code](reviews/claude-code.md) and [OpenCode](reviews/opencode.md). The retained excerpts document cursor ownership, index coverage, savepoint before-images and transaction receipts. The [implementation review log](implementation-review.md) records later dispositions.

## Experiments performed

The [savepoint reference model](savepoint_model.py) checks nested release, repeated rollback and duplicate names against complete snapshots. The [MMDB storage study](storage-evaluation.md) and [native probe](mmdb_probe.rs) cover snapshot and write-batch behavior. The [test guide](../../tests/README.md) points to the current SQL acceptance cases.
