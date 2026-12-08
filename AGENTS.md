# Working on mqlite

Start with the [system design](docs/design.md), [engineering reference](docs/reference/README.md) and [test guide](tests/README.md). The [documentation map](docs/README.md) links each topic to its owner.

## Project skills

Invoke skills from the checkout. The user's request determines which edits, commits or external actions are authorized.

| Invocation | Result |
|---|---|
| [`$x-tidy-docs`](.agents/skills/x-tidy-docs/SKILL.md) | Reconcile repository documentation and skill instructions with their sources. Optional paths narrow the pass. |
| [`$x-review staged`](.agents/skills/x-review/SKILL.md) | Inspect the index snapshot, update [`docs/audit.md`](docs/audit.md) without committing, and report confirmed findings in the response. |
| [`$x-fix`](.agents/skills/x-fix/SKILL.md) | Verify open audit entries and commit repairs locally. An optional finding ID selects one entry. |
| [`$x-commit src/session.rs tests/transactions.rs`](.agents/skills/x-commit/SKILL.md) | Validate and commit the intended changes under the selected paths. |
| [`$x-overhaul all`](.agents/skills/x-overhaul/SKILL.md) | Reconcile documentation, review the repository, commit verified repairs and tag any patch release due locally. |
| [`$x-tidy-code`](.agents/skills/x-tidy-code/SKILL.md) | Merge duplicated and redundant code into its owner without changing behavior. A path or module narrows the pass. |

Review and overhaul default to the latest commit. The [workflow guide](docs/ai/workflows.md) defines Git scopes, ownership and validation.

## Repository conventions

- Use English for source, documentation, audit entries and Git messages. Use `ktmlm <hui.fan@mail.ru>` for project commits.
- `master` is the default branch and the sole integration branch. Merge useful changes and retire completed work branches. Keep a running measurement checkout detached at its registered commit.
- Commit verified units as work progresses when the task includes committing. Preserve unrelated staged and unstaged changes.
- Keep functional verification focused on the supported SQL subset. Native MMDB experiments live in separate worktrees.
- Keep verified conclusions that explain a project decision. Keep per-run configurations, logs, raw observations and experimental database images outside the repository. Compatibility fixtures belong with their tests.
