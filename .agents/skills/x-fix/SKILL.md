---
name: x-fix
description: Repair confirmed mqlite issues recorded as Open in the audit registry, validate each repair, and create focused local commits.
---

# Fix recorded mqlite findings

Use `$x-fix` for all Open [audit entries](../../../docs/audit.md) or `$x-fix MQ-0001` for one ID. Report an empty selection or the actual state of a requested ID.

1. Record the [worktree baseline](../../../docs/ai/workflows.md#establish-the-scope). Start with the highest-impact entry. Trace its trigger through current callers and the [subsystem contract](../../../docs/ai/review.md#subsystem-map).
2. Reproduce the failure or establish the violating path. Repair a confirmed cause and add regression coverage where needed. Reconcile disproven, resolved and blocked entries using the [audit dispositions](../../../docs/ai/review.md#audit-dispositions).
3. Run the [affected checks](../../../docs/ai/workflows.md#choose-checks-by-change) and follow the [independent review procedure](../../../docs/ai/review.md#independent-reviews) where applicable. Commit each verified repair with its registry removal and finding ID. Preserve [unrelated changes](../../../docs/ai/workflows.md#preserve-the-selected-changes).

Continue independent entries after a blocker. Report dispositions, checks, commit hashes and remaining Open items.
