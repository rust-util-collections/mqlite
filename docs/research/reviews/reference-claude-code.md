# Claude Code review of the engineering reference draft

> Historical excerpts relevant to SQL and transaction design.

Claude Code 2.1.332, `moonshotai/kimi-k3.1-pro`. Excerpts from the translated three-part follow-up. See the [verification record](../technical-reference-review.md) for the project's decisions.

**C. Deliverables and verification.** The draft is not yet sufficient for release approval. M0 needs a receipt format for distinguishing confirmed and uncertain outcomes, while business IDs are introduced later. M3 lists metrics without a frozen workload or decision rule. Define native receipts in M0 and business receipts in M1. Fix the benchmark dataset, connection count, durability, cache, warm-up, repetitions and application budget before the formal runs. Specify batch and single-row operations separately. Save raw results and configuration, reopen and reconcile against independent receipts, and apply the preregistered criteria. These are proposed tests; this review ran none.
