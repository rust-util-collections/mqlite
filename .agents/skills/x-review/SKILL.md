---
name: x-review
description: Review a scoped mqlite change or the whole repository for SQL, transaction, recovery, and compatibility defects. Reconcile confirmed findings with the audit registry.
---

# Review mqlite

Use `$x-review [scope] [--fix]`. The default scope is the latest commit. Resolve the scope and record baseline ownership using the [workflow guide](../../../docs/ai/workflows.md#establish-the-scope).

1. Read the selected changes, normal callers and tests. Choose the relevant rows of the [subsystem map](../../../docs/ai/review.md#subsystem-map). For `all`, reconcile the tracked-file inventory with the rows actually inspected.
2. Trace each candidate to a supported operation and the contract linked from its row. Trace SQL changes through the MMDB transaction and snapshot contracts. At significant checkpoints use the [independent review procedure](../../../docs/ai/review.md#independent-reviews).
3. Reconcile confirmed findings under the [audit dispositions](../../../docs/ai/review.md#audit-dispositions). A read-only request returns findings and skips registry edits and repairs.
4. With `--fix`, reproduce and validate against the selected snapshot. For a staged file with extra unstaged edits, apply the verified repair to its working copy only if the cause is still present and the fix can be applied and revalidated there without overwriting the extra edits. Report when the index remains affected but the working copy already contains the repair. Leave the original index intact.

Report scope and revision, findings ordered by impact, supporting tests or source traces, and coverage gaps. Include registry IDs and, with `--fix`, paths changed and validation results.
