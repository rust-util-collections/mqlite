---
name: x-fix
description: Repair confirmed mqlite issues recorded as Open in the audit registry, validate each repair, and create focused local commits.
---

# Fix recorded mqlite findings

Use `$x-fix` for all Open entries or `$x-fix MQ-0001` for one recorded ID. An empty Open section requires no work. Report a requested ID's actual state, including an absent ID.

1. Capture the [worktree baseline](../../../docs/ai/workflows.md#establish-the-scope). Read the selected [audit entries](../../../docs/audit.md), starting with the highest impact. For each, trace the current implementation and its callers through the [subsystem map](../../../docs/ai/review.md#subsystem-map) and the contract linked from its row.
2. Reproduce the reported result or establish the violating path. If evidence disproves it, reconcile the registry under the [audit dispositions](../../../docs/ai/review.md#audit-dispositions). For a confirmed defect, add a focused regression where existing tests miss the trigger and repair the root cause. Check compatibility of the Rust API, SQL result or persisted format involved.
3. Validate the repair on the affected SQL and MMDB paths. Include verified registry removal in the same local commit and cite the ID in its message. Follow [ownership and validation](../../../docs/ai/workflows.md#preserve-the-selected-changes) and use [independent reviews](../../../docs/ai/review.md#independent-reviews) for important changes.
4. Leave blocked entries Open with the concrete blocker. Continue independent entries. Report the disposition of every selected ID, commit hashes, checks and remaining Open items.
