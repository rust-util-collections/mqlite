---
name: x-commit
description: Review and validate intended mqlite working-tree changes and create atomic local commits, preserving unrelated index and working-tree edits.
---

# Commit intended mqlite changes

Use `$x-commit [pathspec ...]`. With no pathspec select the changes intended by the current task. Treat pathspecs as Git arguments following `--`. A clean or unmatched selection needs no commit.

1. Capture the [Git baseline](../../../docs/ai/workflows.md#establish-the-scope), including intended untracked files. Inspect whole changed functions, callers and the matching rows of the [subsystem map](../../../docs/ai/review.md#subsystem-map).
2. Split the intended changes into coherent, independently testable units. Review each for concrete regressions. A repair directly needed for a unit belongs with it. Keep an incompatible or still-defective unit pending and record confirmed outstanding defects under the [audit dispositions](../../../docs/ai/review.md#audit-dispositions).
3. Run the [checks appropriate to the unit](../../../docs/ai/workflows.md#choose-checks-by-change) against the exact contents to be committed. When a selected file is partially staged, preserve the staged unit first unless the user selected other hunks. Unrelated staged files require isolating the unit. Use the [alternate index example](../../../docs/ai/workflows.md#preserve-the-selected-changes) as appropriate and verify the resulting commit tree. For important changes use [independent reviews](../../../docs/ai/review.md#independent-reviews).
4. Commit each validated unit locally in English as `ktmlm <hui.fan@mail.ru>`. Report its hash, subject and checks, then identify any work left in the index or worktree.
