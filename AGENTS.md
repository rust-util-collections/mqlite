# Working on mqlite

Start with the [system design](docs/design.md), [engineering reference](docs/reference/README.md) and [test guide](tests/README.md). The [documentation map](docs/README.md) states which document owns a question. MMDB is the sole engine. The [storage decision](docs/decisions/0001-storage-engine.md) defines the boundary between SQL transactions and native storage.

## Project skills

Use these from the repository checkout. Examples are prompts. Arguments follow the skill name. Apply the actions authorized by the user's invocation or plain-language request. Discovery of a skill on its own grants no permission to edit, commit or publish.

| Invocation | Result |
|---|---|
| [`$x-review staged`](.agents/skills/x-review/SKILL.md) | Review the index and record confirmed findings in the audit registry. Use `--fix` for working-tree repairs. |
| [`$x-fix`](.agents/skills/x-fix/SKILL.md) | Recheck open audit entries and commit verified repairs locally. An optional finding ID selects one entry. |
| [`$x-commit src/session.rs tests/transactions.rs`](.agents/skills/x-commit/SKILL.md) | Review, validate and commit the intended changes under the selected paths. |
| [`$x-overhaul all`](.agents/skills/x-overhaul/SKILL.md) | Review the whole tracked repository, repair confirmed defects and commit each coherent repair locally. With no scope, review the latest commit. |

The [workflow guide](docs/ai/workflows.md) defines Git scopes, ownership and validation. The [review guide](docs/ai/review.md) maps each current subsystem to its contract, source and tests. The [audit registry](docs/audit.md) tracks actionable findings and accepted limitations. `$x-review` and `$x-overhaul` default to the latest commit.

## Repository conventions

- Use English for source, documentation, audit entries and Git messages. Use `ktmlm <hui.fan@mail.ru>` for project commits.
- `master` is the default branch and the sole integration branch. Merge useful changes and retire completed work branches. Keep a running measurement checkout detached at its registered commit.
- Commit verified units as work progresses when the task includes committing. Preserve unrelated staged and unstaged changes.
- At significant design, correctness or compatibility decisions, obtain independent reviews from Grok Build, Claude Code and OpenCode. Verify their suggestions against local code, tests and the supported contract. See the [review procedure](docs/ai/review.md#independent-reviews).
- Keep functional verification focused on the supported SQL subset. Run comparative performance trials as a separate task under the [release performance protocol](docs/reference/performance-acceptance.md). Native MMDB experiments live in separate worktrees.
- Keep one complete report per comparison round outside Git. Commit maintained benchmark code, its usage guide and verified conclusions that explain a project decision. Keep exploratory proposals, per-run configurations, logs, raw observations and database images outside the repository.
