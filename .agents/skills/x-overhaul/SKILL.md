---
name: x-overhaul
description: Run a scoped mqlite correctness audit, repair confirmed in-scope regressions, reconcile the audit registry, and commit validated units locally.
---

# Review and repair mqlite

Use `$x-overhaul [scope]`. The default is the latest commit. Use `all` for the tracked repository. Follow the [scope and ownership rules](../../../docs/ai/workflows.md) throughout the run.

1. Record the starting revision, selection and unrelated baseline edits. Map selected paths to the [subsystem map](../../../docs/ai/review.md#subsystem-map) and include intersecting Open entries from the [audit registry](../../../docs/audit.md). For broad work keep a scratch checklist of files, contracts, findings and dispositions.
2. Review normal application entry points, failure paths, concurrent visibility and persisted compatibility against the contract linked from each row. At important checkpoints invoke the three [independent CLI reviewers](../../../docs/ai/review.md#independent-reviews) and verify their findings locally.
3. Repair a confirmed defect only when its cause still exists at the revision being repaired, as required by the [scope section](../../../docs/ai/workflows.md#establish-the-scope). Demonstrate it with a targeted test or source trace, verify the repair through the affected SQL and MMDB paths, and commit the repair with its regression and [audit disposition](../../../docs/ai/review.md#audit-dispositions). For `staged` or `worktree`, also validate and commit the intended original change units. For `all`, attribute dirty tracked changes to their owner and commit only the repairs within scope.
4. Review the combined diff from the starting revision, check cross-commit interactions and run the [appropriate final checks](../../../docs/ai/workflows.md#choose-checks-by-change). Record concrete blockers for confirmed Open defects. Report unverified candidates as coverage gaps and continue independent repairs. A clean audit requires no commit.

Report the starting and final revisions, coverage, fixes and their local commits, checks, unresolved findings and any compatibility decision needing the maintainer.
