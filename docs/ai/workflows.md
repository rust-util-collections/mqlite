# Maintenance scopes and validation

## Establish the scope

Run these from the Git root before staging or editing. Record the starting revision and distinguish the staged, unstaged and untracked parts of the user's work.

```sh
git rev-parse --show-toplevel
git rev-parse HEAD
git status --short --branch
git diff --cached --name-status
git diff --name-status
git ls-files --others --exclude-standard
```

For `x-review` and `x-overhaul`, resolve a single scope using the table. Keep a historical finding actionable only when its cause still exists at the revision being repaired. Report a historical regression already fixed as such.

| Scope | Evidence |
|---|---|
| Omitted, `HEAD`, or a commit ID | Review that commit against its first parent. Use the empty tree as the base for a root commit. |
| Positive integer `N` | Review the last N commits on the first-parent chain as one change. If the oldest selected commit is the root, compare with the empty tree. |
| `A..B` | Resolve A and B as commits. Use `git diff A B` for endpoint changes and `git log A..B` for context. |
| `staged` | Use `git diff --cached`. Read selected files, callers and tests from index blobs via `git show :path` or export the full index to a fresh directory. Run staged checks in that snapshot when the worktree differs. |
| `worktree` | Use `git diff HEAD` and read intended untracked files listed by `git ls-files --others --exclude-standard`. |
| `all` | Inventory tracked files with `git ls-files`. Review their current working-tree contents, account for pending deletions, and identify deviations from HEAD. Recheck findings against that selected tree. |

For an integer token use count semantics. To select an all-digit commit ID, append `^{commit}` to the ID. Verify that each revision resolves to a commit with `git rev-parse --verify --end-of-options` and a quoted commit expression. Report invalid scopes or counts outside the available history. For `all`, track coverage by subsystem and account for archived reports, fixtures and tooling. Inspect fixture contents or raw reports when the claim under review depends on them.

## Preserve the selected changes

- Report-only review may inspect other revisions and dirty trees. Attribute evidence to the tree actually read. A `--fix` review leaves repairs in the worktree for inspection.
- For a commit, use the task's intended files and hunks. Inspect the index before committing. A plain `git commit` includes previously staged changes. Conversely, `git commit -- paths` takes the current contents of those paths and can include additional unstaged edits. Use either only when its exact contents match the intended unit.
- When the source tree or index contains unrelated changes, use a temporary worktree or an alternate index based on the current HEAD to assemble and validate the exact unit. For an index-only test, export the index via `git checkout-index --all --prefix="$snapshot/"` into a fresh absolute scratch directory. Use a temporary Git worktree when the tool under test needs Git metadata. Leave unrelated index entries and worktree hunks intact. If a hunk cannot be separated safely, report that item and continue independent units.
- Group the implementation, its regression, contract documentation and associated audit disposition in the same local commit. Recheck the staged diff, author and resulting commit. Inspect final status against the original baseline. Publishing, release tags, version changes and history rewrites require a separate user instruction.

For example, to assemble an already-staged subset while a file has extra unstaged edits and the real index contains other units, run the following from the repository root. Here `selected_path` stands for an intended path. Include both paths of any rename. Keep the temporary index scoped to individual commands.

```sh
base=$(git rev-parse HEAD)
scratch=$(mktemp -d)
git diff --cached --full-index --binary --no-ext-diff --no-textconv "$base" -- "$selected_path" > "$scratch/unit.patch"
GIT_INDEX_FILE="$scratch/index" git read-tree "$base"
GIT_INDEX_FILE="$scratch/index" git apply --cached --binary "$scratch/unit.patch"
GIT_INDEX_FILE="$scratch/index" git diff --cached --check "$base"
candidate=$(GIT_INDEX_FILE="$scratch/index" git write-tree)
mkdir "$scratch/candidate"
GIT_INDEX_FILE="$scratch/index" git checkout-index --all --prefix="$scratch/candidate/"
```

Inspect the candidate diff and run the relevant checks on the exported files. For a commit-producing invocation, recheck HEAD and the selected real-index blobs against the baseline. Use the same alternate index for the local commit, then verify `git rev-parse 'HEAD^{tree}'` equals `$candidate`. Check the real index and worktree against their recorded baseline. This recipe assumes the selected blobs were already staged. Reconcile only the owned index hunks when committing newly created repairs.

## Choose checks by change

The root library and `benchmarks/` have their own Cargo manifests and lockfiles. Run from the repository root. The examples assume dependencies are available. Add `--offline` when working from a populated local cache.

| Change | Useful validation |
|---|---|
| One SQL, API, or transaction behavior | Run its named test target or test filter first. For shared behavior repeat with `MQLITE_TEST_BACKEND=mmdb cargo test --locked --all-features --test <target>`. |
| Shared Rust contracts or repository-wide overhaul | `cargo fmt --check`, `cargo clippy --locked --all-targets --all-features -- -D warnings`, `cargo test --locked`, `cargo test --locked --all-features`, and `MQLITE_TEST_BACKEND=mmdb cargo test --locked --all-features`. Explicit redb-only tests retain redb. |
| PostgreSQL-facing behavior | Run the shared SQL differential on the affected backend using an installed PostgreSQL 18 bin directory. See the [exact commands](../../tests/README.md). Report an unavailable reference process separately from a passing test. |
| Backup, recovery, format or migration | Select the [recovery and compatibility cases](review.md#subsystem-map). Use test-owned temporary databases and the archived fixture. Preserve the original fixture and verify an independent reopen. |
| Benchmark harness implementation | `cargo fmt --manifest-path benchmarks/Cargo.toml --check`, `cargo test --locked --manifest-path benchmarks/Cargo.toml --all-features` and `python3 -m unittest discover -s benchmarks -p 'test_*.py'` exercise the harness. Formal performance measurement follows its own protocol. |
| Documentation, registry or skills | Check the exact diff for whitespace and English text. Resolve local links, parse changed YAML, and validate any changed skill metadata and examples. |

Reuse passing checks for the same revision and configuration. Report the actual command, backend and result, plus any remaining gap.
