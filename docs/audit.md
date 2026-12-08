# Audit Findings

> Maintained by `$x-review`, `$x-fix`, `$x-commit` and `$x-overhaul`.
> Entry format and severities: [review guide](ai/review.md#audit-dispositions).

## Open

### MQ-0176 — The standalone review guide omits the required registry edit

- **Severity:** Low
- **Location:** `docs/ai/review.md:31–34` and `AGENTS.md:12`; compare `.agents/skills/x-review/SKILL.md`, “Record the findings.”
- **Trigger:** Follow the project guide's standalone-review instructions when a finding is confirmed.
- **Violated contract:** The skill requires entering confirmed findings under `Open` before reporting them. Its response-only fallback applies when there is no registry.
- **Observed consequence:** Following the guide's stated deliverable can leave a confirmed finding only in the response and unavailable to `$x-fix`.
- **Evidence:** Documentation trace. Both summaries describe response reporting; neither mentions the required edit. Commit `ee55a67` changed the standalone skill to update the registry by default.
- **Suggested regression:** Check the guide and invocation table against the skill for a repository with a registry and for the no-registry fallback.

---

## Won't Fix

*None.*

---

## Rejected

*None.*
