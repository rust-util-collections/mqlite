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

- For `x-review` and `x-overhaul`, resolve a single scope before making changes. Their default is the latest commit.
- Keep a historical finding actionable only when its cause still exists at the revision being repaired.
- Report a historical regression already fixed as such.

| Scope | Evidence |
|---|---|
| Omitted, `HEAD`, or a commit ID | Review that commit against its first parent. Use the empty tree as the base for a root commit. |
| Positive integer `N` | Review the last N commits on the first-parent chain as one change (`1 <= N <= count` from `git rev-list --first-parent --count HEAD`). When `N` equals that count, compare with the empty tree only if the oldest selected commit is genuinely parentless; stop and report if it is a shallow boundary that still records a parent. |
| `A..B` | Resolve A and B as commits. Use `git diff A B` for endpoint changes and `git log A..B` for context. |
| `staged` | Use `git diff --cached`. Read selected files, callers and tests from index blobs via `git show :path` or export the full index to a fresh directory. Run staged checks in that snapshot when the worktree differs. |
| `worktree` | Use `git diff HEAD` and read intended untracked files listed by `git ls-files --others --exclude-standard`. |
| `all` | Inventory tracked files with `git ls-files`. Review their current working-tree contents, account for pending deletions, and identify deviations from HEAD. Recheck findings against that selected tree. |

- For an integer token use count semantics. To select an all-digit commit ID, append `^{commit}` to the ID.
- Verify that each revision resolves to a commit with `git rev-parse --verify --end-of-options` and a quoted commit expression.
- Stop before any review or overhaul work when a requested scope cannot be honored—including unknown options, unresolvable revisions, counts outside the available first-parent history, or a shallow boundary commit that still records a parent—and report the rejection instead of clamping, substituting or widening the scope.
- For `all`, track coverage by subsystem, including archived reports, fixtures and tooling.

## Preserve the selected changes

- Attribute findings to the tree actually inspected. Recheck a proposed repair against the current destination before editing.
- For a commit, select the task's intended files **and hunks**.
- In a partially staged file, select the staged unit first unless the request identifies other hunks. A plain `git commit` includes everything staged. `git commit -- paths` takes the working-tree versions of those paths.
- Check the candidate against the intended unit before committing it.
- Group a repair with its regression, contract documentation and audit disposition.
- Commit each validated root-cause fix, documentation topic, or deduplication cluster **immediately as work progresses**—never accumulate edits across multiple issues or categories in the working tree to classify at the end. For `staged` or `worktree` overhauls, settle and commit coherent owned units one by one first before running the vertical category passes.
- An explicit `$x-overhaul` invocation authorizes the [local patch version and tag](#patch-version-and-tag). Other version or tag changes, pushing, publishing and rewriting history require separate instructions.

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

- Inspect the candidate diff and validate the exported files.
- Before committing, recheck HEAD and the selected blobs in the real index.
- Commit with the same alternate index and verify that `git rev-parse 'HEAD^{tree}'` equals `$candidate`.
- Check the real index and worktree against the starting baseline.
- For an unstaged unit, select and reconcile only its owned hunks. If a hunk cannot be separated safely, report it and continue with independent units.

## Choose checks by change

Run checks from the repository root against the selected snapshot. The [Makefile](../../Makefile) also defines the bench, dependency update, packaging and publication commands.

| Change | Useful validation |
|---|---|
| One SQL, API or transaction behavior | Run its named test target or test filter first, for example `cargo test --locked --test transactions`. |
| Shared Rust contracts or repository-wide overhaul | `make ci` runs the same checks locally and in GitHub Actions. |
| PostgreSQL-facing behavior | Run the [PostgreSQL 18 differential](../../tests/README.md#compare-with-postgresql-18). Ordinary `cargo test` ignores it. Report an unavailable reference process separately from a passing test. |
| Backup, recovery, format or migration | Select the [recovery and compatibility cases](review.md#subsystem-map). Use test-owned temporary databases and verify an independent reopen. |
| Documentation, registry or skills | Check the exact diff for whitespace and English text. Resolve local links and heading anchors, parse changed YAML and validate skill metadata and examples. |

Reuse passing checks for the same revision and configuration. Report the actual command, backend and result, plus any remaining gap.

## Patch version and tag

At overhaul preflight, record the committed `mqlite` package version and any existing changes in the root `Cargo.toml` and `Cargo.lock`. After the last repair, compare the final commit with the most recent first-parent commit that changed `[package].version` in the root manifest (including its introduction).

- A compatible change to production Rust code under `src/`, a library dependency (including target-specific dependencies), or a Cargo feature makes one patch release due.
- Changes confined to documentation, tests, examples or tooling do not trigger a release.
- For `all`, include earlier eligible changes since that version commit.
- For a narrower scope, require that the frozen selection includes an unreleased eligible change or that the invocation committed one.
- Finish the release after the review covers the selection, the required checks pass and there are no in-scope Open findings.
- Report any public API or persisted-format break for the maintainer's version decision.

1. Confirm the version still matches preflight and both release files are free of unowned edits. Increment the patch component once. Before editing, check that the intended local `vX.Y.Z` tag is available. On a conflict, preserve the existing tag and report its target.
2. Update `[package].version` in the root manifest and the matching `mqlite` package entry in the tracked lockfile. Run `make ci` on the release candidate and verify the package version with `cargo metadata --locked --no-deps --format-version 1`. Inspect the diff and commit just those two version changes as `chore: bump version to X.Y.Z`.
3. Create a local annotated tag with `git tag -a "v$version" "$release_commit" -m "v$version"`, using the new version and the release commit's hash. Verify that `git cat-file -t "refs/tags/v$version"` returns `tag` and `git rev-parse "refs/tags/v$version^{commit}"` returns that hash. If tagging was interrupted after the version commit, resume at this step for that commit. An existing annotated tag on the correct commit completes the step.
