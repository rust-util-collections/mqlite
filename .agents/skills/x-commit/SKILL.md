---
name: x-commit
description: Review and validate intended mqlite working-tree changes and create atomic local commits, preserving unrelated index and working-tree edits.
---

# Commit intended mqlite changes

Use `$x-commit [pathspec ...]`. With no paths, select the changes intended by the current task. Treat paths as Git arguments following `--`. A clean or unmatched selection needs no commit.

1. Capture the [baseline](../../../docs/ai/workflows.md#establish-the-scope), including intended untracked files. Inspect the selected hunks, callers and relevant [subsystem contracts](../../../docs/ai/review.md#subsystem-map).
2. Group independently testable changes. Review each for regressions and include any directly necessary repair. Leave defective units pending and record confirmed outstanding defects under the [audit dispositions](../../../docs/ai/review.md#audit-dispositions).
3. Follow the [index isolation procedure](../../../docs/ai/workflows.md#preserve-the-selected-changes) for mixed or partially staged changes. Validate the exact candidate with the [change-specific checks](../../../docs/ai/workflows.md#choose-checks-by-change) and obtain [independent reviews](../../../docs/ai/review.md#independent-reviews) when applicable.
4. Commit each verified unit locally using the [project identity](../../../AGENTS.md#repository-conventions). Report hash, subject, checks and remaining index or worktree changes.
