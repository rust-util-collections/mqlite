---
name: x-review
description: Review a scoped mqlite change or the whole repository for SQL, transaction, recovery, and compatibility defects. Reconcile confirmed findings with the audit registry.
---

# Review mqlite

Use `$x-review [scope] [--fix]`. Resolve the [Git scope and starting snapshot](../../../docs/ai/workflows.md#establish-the-scope).

1. Map the selection to the [subsystems and contracts](../../../docs/ai/review.md#subsystem-map). Trace normal callers, SQL results, failure paths and concurrent visibility through the selected snapshot. For `all`, account for the tracked-file inventory. Follow the [independent review procedure](../../../docs/ai/review.md#independent-reviews) when applicable.
2. Reconcile confirmed findings with the [audit registry](../../../docs/audit.md) using the [audit dispositions](../../../docs/ai/review.md#audit-dispositions). A read-only request returns the report alone.
3. With `--fix`, verify each repair against the selected snapshot. Apply it to the working copy where its cause still exists and revalidate there. Preserve extra unstaged changes and the original index. Report when the index still contains a defect already fixed in the working copy.

Report the scope, revision, findings by impact, evidence and coverage gaps. Include registry IDs and any repaired paths and checks.
