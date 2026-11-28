---
name: x-overhaul
description: Run a scoped mqlite correctness audit, repair confirmed in-scope regressions, reconcile the audit registry, and commit validated units locally.
---

# Review and repair mqlite

Use `$x-overhaul [scope]`. The default is the latest commit. Use `all` for the tracked repository. Follow the [scope and ownership rules](../../../docs/ai/workflows.md) throughout the run.

1. Record the starting revision, selection and unrelated baseline edits. Map selected paths to the [subsystem guide](../../../docs/ai/review.md#subsystem-map) and include intersecting Open entries from the [audit registry](../../../docs/audit.md). For broad work keep a scratch checklist of files, contracts, findings and dispositions.
2. Review normal application entry points, failure paths, concurrent visibility and persisted compatibility. At important checkpoints invoke the three [independent CLI reviewers](../../../docs/ai/review.md#independent-reviews) and verify their findings locally.
3. Recheck each defect on the selected tree and on the unit to be committed. Demonstrate the issue with a targeted test or source trace, verify the repair through the affected SQL and MMDB paths, and commit it with its test and audit disposition. For `staged` or `worktree`, also validate and commit the intended original change units. For commit, count or range scopes, the cause must still exist at the current repair target. For `all`, attribute dirty tracked changes to their owner and commit only the repairs within scope.
4. Review the combined diff from the starting revision, check cross-commit interactions and run the [appropriate final checks](../../../docs/ai/workflows.md#choose-checks-by-change). Record concrete blockers for confirmed Open defects. Report unverified candidates as coverage gaps and continue independent repairs. A clean audit requires no commit.

Report the starting and final revisions, coverage, fixes and their local commits, checks, unresolved findings and any compatibility decision needing the maintainer.
