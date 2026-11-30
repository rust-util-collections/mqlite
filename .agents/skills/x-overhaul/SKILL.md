---
name: x-overhaul
description: Reconcile mqlite documentation, audit scoped code, commit verified repairs and complete any eligible local patch release.
---

# Review and repair mqlite

Use `$x-overhaul [scope]`. The default is the latest commit. Use `all` for the entire tracked repository.

1. Run [`$x-tidy-docs`](../x-tidy-docs/SKILL.md) first. Before its first edit, capture the [starting revision, selected snapshot and existing changes](../../../docs/ai/workflows.md#establish-the-scope) and record the current package version. Pass that selection to the skill. For `all`, include all repository and skill documentation. For narrower scopes, check the selected changes, the contracts they affect and their references. Keep the original selection fixed for the remaining steps, even if documentation repairs advance HEAD.
2. Map the selection to the [subsystem contracts](../../../docs/ai/review.md#subsystem-map) and intersecting [Open findings](../../../docs/audit.md). Trace normal entry points, failure paths, concurrent visibility and persisted compatibility. Use the [independent review procedure](../../../docs/ai/review.md#independent-reviews) at significant decisions.
3. Verify each defect through a targeted test or source trace and repair causes that still exist. Commit validated documentation and code repairs in coherent units with their regressions and [audit dispositions](../../../docs/ai/review.md#audit-dispositions). For `staged` or `worktree`, also validate and commit the intended original units. For `all`, preserve unrelated dirty changes.
4. Review the combined diff from the starting revision and run the [final checks](../../../docs/ai/workflows.md#choose-checks-by-change). Leave blocked defects Open with their blockers and continue independent repairs.
5. Apply the [patch version and tag rules](../../../docs/ai/workflows.md#patch-version-and-tag) once after the last repair. An `all` review can finish a pending patch release even when it finds no new defects.

Report starting and final revisions, documentation and code coverage, local commits, checks, unresolved findings and decisions needing the maintainer. Give the new version and verified tag target, or explain why the release was unnecessary or blocked.
