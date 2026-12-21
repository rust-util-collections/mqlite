# Working on mqlite

Start with the [system design](docs/design.md), [engineering reference](docs/reference/README.md) and [test guide](tests/README.md). The [documentation map](docs/README.md) links each topic to its owner.

## Project skills

Invoke skills from the checkout. The user's request determines which edits, commits or external actions are authorized.

| Invocation | Result |
|---|---|
| [`$x-tidy`](.agents/skills/x-tidy/SKILL.md) | Conservatively reconcile verified documentation and provably safe code duplicates, committing each validated topic or cluster locally (versions unchanged). Optional `docs`/`code` mode or paths narrow the pass. |
| [`$x-review`](.agents/skills/x-review/SKILL.md) | Composes `$x-review-audit` → `$x-review-record`: audits, then persists the findings in one registry-only local commit. |
| [`$x-review-audit`](.agents/skills/x-review-audit/SKILL.md) | Inspect the uncommitted changes (`git diff HEAD`; `N` selects `git diff HEAD~N`, a commit sha `git diff <sha>`) vertically by category (security last) and report structured findings; strictly read-only. |
| [`$x-review-record`](.agents/skills/x-review-record/SKILL.md) | Persist the review findings and dispositions into [`docs/audit.md`](docs/audit.md) as one registry-only local commit. |
| [`$x-fix`](.agents/skills/x-fix/SKILL.md) | Verify and resolve open audit entries (or owned uncommitted units) vertically by category, committing one validated local fix or unit atomically. An optional finding ID selects one entry. |
| [`$x-bump-version`](.agents/skills/x-bump-version/SKILL.md) | Check patch release eligibility and create at most one `chore: bump version to X.Y.Z` local commit and annotated tag. |
| [`$x-overhaul all`](.agents/skills/x-overhaul/SKILL.md) | Compose `$x-tidy` → `$x-review-audit` → `$x-fix` → `$x-review-record` → `$x-bump-version` over the repository. |

Review and overhaul default to the uncommitted changes (`git diff HEAD`); `N` selects `git diff HEAD~N` and a commit sha selects `git diff <sha>`. The [workflow guide](docs/ai/workflows.md) defines Git scopes, ownership and validation.

## Repository conventions

- Use English for source, documentation, audit entries and Git messages. Use `ktmlm <hui.fan@mail.ru>` for project commits.
- `master` is the default branch and the sole integration branch. Merge useful changes and retire completed work branches. Keep a running measurement checkout detached at its registered commit.
- Commit verified units as work progresses when the task includes committing. Preserve unrelated staged and unstaged changes.
- Keep functional verification focused on the supported SQL subset. Native MMDB experiments live in separate worktrees.
- Keep verified conclusions that explain a project decision. Keep per-run configurations, logs, raw observations and experimental database images outside the repository. Compatibility fixtures belong with their tests.
