# Working on mqlite

mqlite is the embedded Rust SQL library in this repository. The default backend uses redb native transactions. The optional `mmdb-prototype` feature runs the same SQL frontend with optimistic validation and durable grouped writes. Start from the [design](docs/design.md), [storage decision](docs/decisions/0001-storage-engine.md) and [test guide](tests/README.md).

## Project skills

Use these from the repository checkout. Examples are prompts. Arguments follow the skill name. Apply the actions authorized by the user's invocation or plain-language request. Discovery of a skill on its own grants no permission to edit, commit or publish.

| Invocation | Result |
|---|---|
| [`$x-review staged`](.agents/skills/x-review/SKILL.md) | Review the index and record confirmed findings in the audit registry. Use `--fix` for working-tree repairs. |
| [`$x-fix`](.agents/skills/x-fix/SKILL.md) | Recheck open audit entries and commit verified repairs locally. An optional finding ID selects one entry. |
| [`$x-commit src/session.rs tests/transactions.rs`](.agents/skills/x-commit/SKILL.md) | Review, validate and commit the intended changes under the selected paths. |
| [`$x-overhaul all`](.agents/skills/x-overhaul/SKILL.md) | Review the whole tracked repository, repair confirmed defects and commit each coherent repair locally. With no scope, review the latest commit. |

The [workflow guide](docs/ai/workflows.md) defines Git scopes, ownership and validation. The [review guide](docs/ai/review.md) maps database contracts to source and tests. The [audit registry](docs/audit.md) tracks actionable findings and accepted limitations.

## Repository conventions

- Use English for source, documentation, audit entries and Git messages. Use `ktmlm <hui.fan@mail.ru>` for project commits.
- Commit verified units as work progresses when the task includes committing. Preserve unrelated staged and unstaged changes.
- At significant design, correctness or compatibility decisions, obtain independent reviews from Grok Build, Claude Code and OpenCode. Verify their suggestions against local code, tests and the supported contract. See the [review procedure](docs/ai/review.md#independent-reviews).
- Keep functional verification focused on the supported SQL subset. Run comparative performance trials as a separate task under the [release performance protocol](docs/reference/performance-acceptance.md). Native MMDB experiments live in separate worktrees.
