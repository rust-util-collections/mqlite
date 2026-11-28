# Maintenance scopes and validation

## Establish the scope

From the Git root, record HEAD and inspect staged, unstaged and untracked changes before editing or staging.

```sh
git rev-parse --show-toplevel HEAD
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

A report-only review can inspect other revisions and dirty trees. Attribute each finding to the tree actually read. A `--fix` review leaves its repairs in the worktree.

For a commit, select the task's intended files **and hunks**. A plain `git commit` includes everything staged. `git commit -- paths` takes the working-tree versions of those paths. Check the candidate against the intended unit before committing it. Group a repair with its regression, contract documentation and audit disposition. Publishing, tagging, changing versions and rewriting history require separate instructions.

### Isolate an already-staged change

When unrelated changes share the index or selected paths, use a worktree or alternate index. The example builds a candidate from the already-staged hunks at `selected_path`. Include both paths for a rename. A temporary worktree also provides Git metadata for checks that require it.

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

Inspect the candidate diff and validate the exported files. Before committing, recheck HEAD and the selected blobs in the real index. Commit with the same alternate index and verify that `git rev-parse 'HEAD^{tree}'` equals `$candidate`. Check the real index and worktree against the starting baseline. For an unstaged unit, select and reconcile only its owned hunks. If a hunk cannot be separated safely, report it and continue with independent units.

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
