# Audit Findings

> Maintained by `$x-review`, `$x-fix`, `$x-commit` and `$x-overhaul`.
> Entry format and severities: [review guide](ai/review.md#audit-dispositions).

## Open

### MQ-0177 — Dollar signs in identifiers desynchronize escape-string extraction

- **Severity:** High
- **Location:** `src/sql/mod.rs:222–250,305–328`, `tokenize` and the `$` arm of `extract_escape_strings`.
- **Trigger:** An unquoted identifier containing a complete `$…$` or `$$` sequence precedes an escape string. For table `t` with `a$b$c = 1`, `SELECT E'hi', a$b$c FROM t` returns `('hi', 1)`, whereas `SELECT a$b$c, E'hi' FROM t` returns `InvalidState` (`25000`).
- **Violated contract:** `docs/sql.md:47,52–53` supports unquoted identifiers, escape strings and dollar-quoted text; supported expressions must retain their values.
- **Observed consequence:** The second query should return `(1, 'hi')` but fails. `SELECT 1 AS a$$, E'REAL', '$$ E''x'` should return `1`, `REAL`, and `$$ E'x`; it instead returns an empty second value.
- **Evidence:** Disposable probes observed the token-order outcomes, corrupted literal, and `SELECT a$$ FROM t WHERE s = E'hi'` returning `25000`. The `$` scanner does not check whether the apparent delimiter is inside an identifier; `tokenize` later reconciles extracted literals with tokens. Single-dollar and early-closed-delimiter controls succeeded.
- **Suggested regression:** Assert both token orders return correct rows, and test the corrupted-literal and predicate cases alongside the controls. Recognize identifier boundaries when detecting dollar-quote delimiters.

### MQ-0178 — Conflict probes omit their live lookup keys from the statement budget

- **Severity:** Medium
- **Location:** `src/exec/mutate.rs:314–333,469–485,507–516,544–565`, `unique_occupied` and `insert_rows`.
- **Trigger:** At a 4,000-byte statement limit, insert a duplicate 3,000-zero-byte `BYTEA` key with `ON CONFLICT (...) DO NOTHING`, using a primary or secondary unique key as arbiter.
- **Violated contract:** `docs/design.md:103` requires concurrently live lookup keys to be charged against the statement limit.
- **Observed consequence:** Expected `ResourceLimit` (`54000`) at 4,000 bytes, but the statement returns `Ok(0)`. At 30,000 bytes `Ok(0)` is expected and confirms the duplicate took the `DO NOTHING` branch. For the primary fixture the approximately 3,088-byte row, 6,010-byte logical key and 6,011-byte native key total approximately 15,109 bytes; a secondary unique arbiter also builds an uncharged 6,010-byte prefix.
- **Evidence:** Disposable probes reproduced `Ok(0)` for the primary arbiter at both limits and for `w(id INTEGER PRIMARY KEY, k BYTEA NOT NULL UNIQUE)` with `ON CONFLICT(k)` at 4,000. The branch at lines 507–516 continues before the later primary-key charge. The plain-insert and non-arbiter unique checks at lines 544–553 call the same unbudgeted helper.
- **Suggested regression:** Test both arbiter types, asserting `54000` at `statement_memory_limit = 4_000` and `Ok(0)` at `30_000`, with the latter taking the conflict-continue branch at lines 507–516. Also exercise the plain-insert unique check, and charge lookup keys and their simultaneously live native forms before probing.

### MQ-0179 — Primary-point UPDATE paths omit simultaneously live keys from the budget

- **Severity:** Medium
- **Location:** `src/exec/mutate.rs:669–684,721–788,892–928,1090–1102,1105–1275`, `can_raw_patch_point`, `modify_fixed_point_in_place`, `modify_rows`, `store_payload`, `modify_key_preserving_point` and `modify_primary_point`.
- **Trigger:** Update a row with a 3,000-zero-byte `BYTEA` primary key. At a 6,400-byte limit, use a value-changing fixed-width assignment or a same-value non-fixed assignment, including a `RETURNING` or `CHECK` path. For value-changing non-fixed paths, use a boundary such as 12,500 bytes.
- **Violated contract:** `docs/design.md:103` requires live lookup keys and working data to be charged together.
- **Observed consequence:** The restrictive cases should return `ResourceLimit` (`54000`), but the plain updates can return `Ok(1)`; a `RETURNING n` variant can return a cursor row containing `Integer(0)` for the same-value case. On the fixed-width path the caller's 6,010-byte point key and 6,010-byte `expected_key` coexist: 12,020 bytes, before raw or patched buffers.
- **Evidence:** `modify_rows` returns through `modify_fixed_point_in_place` at lines 892–896, before the fallback checks. Lines 727–735 construct and compare `expected_key` while the caller's key remains live; line 741 charges only `raw.len()`. Disposable probes returned `Ok(1)` for a real fixed-width change and for same-value non-fixed cases at 6,400, whereas value-changing non-fixed cases fail at 6,400 (because `store_payload` or `modify_primary_point` charges the key during encoding) but succeed at 12,500 despite earlier coexisting keys exceeding that cap.
- **Suggested regression:** Use independent fixtures: assert `54000` at 6,400 for a fixed-width change and same-value non-fixed, `CHECK` and `RETURNING` cases; use 12,500 for value-changing non-fixed cases so the test fails on the current implementation. Use a roomy control and verify the returned row or committed value. Account for the live caller, comparison and native keys at their allocation boundaries.

### MQ-0180 — CREATE INDEX does not charge generated secondary keys

- **Severity:** Medium
- **Location:** `src/exec/mutate.rs:154–189`, `create_index`.
- **Trigger:** On a table with an `INTEGER PRIMARY KEY`, create an index over a 3,000-zero-byte `BYTEA NOT NULL` at a 4,000-byte statement limit, using `CREATE INDEX` or `CREATE UNIQUE INDEX`.
- **Violated contract:** `docs/design.md:103` requires live decoded rows and lookup keys to be charged.
- **Observed consequence:** Expected `ResourceLimit` (`54000`); both creations return `Ok(0)` although the generated 6,010-byte prefix or 6,014-byte key exceeds the limit.
- **Evidence:** Disposable probes reproduced both at 4,000 and success at 30,000. Instrumented inspection measured a 12-byte source key and 3,008-byte encoded row: a 3,020-byte initial scan charge followed by a 3,076-byte decoded-row charge. The unique branch probes with `exists`; the ordinary branch writes its generated key directly. Neither charges that key beside the row.
- **Suggested regression:** Build both index forms on independent fixture copies; assert `54000` at 4,000 and success when the row, generated key and coexisting native key fit.

### MQ-0181 — Hash-join fallback omits the probe key from its pre-clone decision

- **Severity:** Medium
- **Location:** `src/exec/query.rs:611–621,1004–1028,1040–1048`, `JoinLevel::hash_bytes` and `InputRows::next`.
- **Trigger:** A hash join has enough budget after releasing its completed hash table, but its retained probe key makes the post-clone total exceed the cap. Reproducible at the first-match fallback boundary (for example, an 11,000-byte cap with 2,000-character join and padding values).
- **Violated contract:** `docs/design.md:106` requires releasing completed hash state when needed and rejecting only when the candidate cannot fit beside state that remains live.
- **Observed consequence:** Expected the join to fall back and return its row; it instead returns `ResourceLimit` (`54000`) on cursor pull.
- **Evidence:** Source trace and disposable probe (selecting `HashJoin`, which failed while an equivalent nested-loop expression returned `1`). The `needed` calculation at lines 1005–1010 omits `join_key_size(key)`, so fallback is skipped when `needed <= cap`; the subsequent check at lines 1043–1048 calls `self.total_hash_bytes()` (which includes `probe_key`) and rejects. Replay is permitted only while `match_index == 0`.
- **Suggested regression:** Construct and retain a fixture at this boundary, with matching hash and nested-loop queries; assert both return the same row. Include `join_key_size(key)` in the fallback decision while continuing to charge the key after cloning.

### MQ-0182 — Point and uncovered-index reads omit live lookup keys from the statement budget

- **Severity:** Medium
- **Location:** `src/exec/mod.rs:254–284,289–317`, `try_query_optional` and `encoded_point`; `src/exec/query.rs:455–484`, `single_point`; `src/exec/scan.rs:745–779,842–862,876–928`, `next_into_budget`, `decode_checked_row`, `get_row_into` and `fetch_primary`; `src/storage/codec.rs:106–121`, `escaped_len` and `escaped`; `src/storage/mmdb_store.rs:122–132,2139–2167,2182–2185,2281–2330`, `Published::get_pinned`, `StorageTxn::with_point_row` and `StorageTxn::with_value`.
- **Trigger:** Read a row with a 3,000-zero-byte `BYTEA` primary key at a 6,400-byte limit through `query_optional`, ordinary `query`, a read-write transaction, or an uncovered index scan. A point miss also allocates the key. A covered unique lookup on `w(id INTEGER PRIMARY KEY, k BYTEA NOT NULL UNIQUE)` with the same key exercises the unique-point path.
- **Violated contract:** `docs/design.md:103–104` requires live lookup keys and retained query output to be charged.
- **Observed consequence:** Expected `ResourceLimit` (`54000`); hit queries return a row and a miss returns `None`. The 6,010-byte logical key and 6,011-byte native key alone total 12,021 bytes; the live total is approximately 18 KB including the encoded row and projected value.
- **Evidence:** Disposable probes reproduced `query_optional` hits at 6,400, 9,100 and 15,000, as well as ordinary read-only and read-write queries, an expression projection, an uncovered-index read and an empty-table miss. `escaped_len`/`escaped` derive the logical key from an 8-byte table ID, 6,000 escaped zero bytes and a two-byte terminator. In `StorageTxn::with_point_row`, the native key stays live across the cached and storage callbacks at lines 2149 and 2166–2167, including projection at `src/exec/mod.rs:263–284`. The unique-point path charges the logical key and primary suffix after a hit but omits the native key; a miss returns before that charge.
- **Suggested regression:** Test hits and misses through `query_optional`, ordinary and read-write `query`, an uncovered index lookup, and a covered unique lookup. At 6,400 assert `54000`; at 30,000 assert the expected row or `None`. Apply the combined key charge before lookup, including misses.

### MQ-0183 — Full-sort final accounting omits retained hash state

- **Severity:** Low
- **Location:** `src/exec/query.rs:1060–1063,1439–1708`, `InputRows::next` and `materialize`, specifically the ungrouped full-sort branch.
- **Trigger:** Execute a hash join followed by a full `ORDER BY` without `LIMIT` at a cap where every input iteration fits, but the final destination headers fit only because retained hash state is omitted.
- **Violated contract:** `docs/design.md:103,107` requires live hash tables and buffered-sort destination headers to be charged.
- **Observed consequence:** Expected the completed hash state to be released or included in final accounting; the final check omits it. The boundary is reachable when every iteration, including the final decoded row, satisfies `used + hash + last_row_bytes <= cap`, while `delivered * 24 > last_row_bytes`, `used + delivered * 24 <= cap`, and `used + hash + delivered * 24 > cap`.
- **Evidence:** The input loop charges `used + row_bytes + output_bytes + input.total_hash_bytes()` at lines 1677–1685. Unlike the other materialization branches, this branch does not drop `input` before the destination-header check at lines 1694–1701. Instrumented probing with 30 matching left rows, one right row and a 4,200-byte cap measured 3,360 buffered bytes and 264 retained hash bytes; the modeled 720-byte header charge gives 4,344, while the final check uses 4,080. A separate allocator probe found the collection can reuse the source allocation, so this establishes an accounting omission rather than an independently demonstrated extra physical peak.
- **Suggested regression:** Construct the reachable header-band boundary and assert `ResourceLimit`, or assert zero retained hash bytes after explicitly dropping `input` before the final check.

### MQ-0184 — NUL-containing identifiers produce invalid TEXT output

- **Severity:** Low
- **Location:** `src/sql/mod.rs:98–121`, `parse`; `src/catalog.rs:131–171`, `validate_table`; `src/exec/mod.rs:80–89`, `query`.
- **Trigger:** Create a table whose quoted name contains an actual NUL byte, for example `CREATE TABLE "a\0b"(id INTEGER PRIMARY KEY)` with an actual NUL in the identifier, then run `EXPLAIN SELECT id FROM "a\0b"`.
- **Violated contract:** `docs/sql.md:41` defines `TEXT` without NUL bytes, and `docs/sql.md:305` describes `EXPLAIN` as returning text.
- **Observed consequence:** The identifier is accepted and `EXPLAIN` returns a `TEXT` value containing NUL; rebinding it as a text parameter is rejected with `InvalidParameter` (`22023`).
- **Evidence:** Disposable probes observed successful DDL, integrity checking, NUL-containing `EXPLAIN`, and `22023` when rebinding the actual `EXPLAIN` output; logical export/import also succeeded and the restored `table_names()` retained the name. Parameter and literal paths have separate NUL guards at `src/sql/mod.rs:53–61` and `src/plan/expressions.rs:360–365`.
- **Suggested regression:** Reject NUL-containing identifiers at input or ensure no returned `TEXT` contains NUL; include export/import and rebinding of the actual `EXPLAIN` result.

### MQ-0185 — Direct aggregates in GROUP BY receive the wrong error classification

- **Severity:** Low
- **Location:** `src/plan/mod.rs:716–727,809–857`, `bind_select` and `group_expression`; `src/plan/expressions.rs:388–390`, `Binder::function`.
- **Trigger:** Execute `SELECT id FROM t GROUP BY MAX(id)`, `GROUP BY COUNT(*)`, or `GROUP BY MAX(id)+1`.
- **Violated contract:** `docs/reference/query-engine.md:79` prohibits aggregate grouping keys; PostgreSQL 18 is the reference under `docs/design.md:3`.
- **Observed consequence:** Expected grouping error `42803`; direct forms return `NotImplemented` (`0A000`). The positional form `SELECT MAX(id) FROM t GROUP BY 1` returns `42803`.
- **Evidence:** Disposable probes reproduced those results. The binder disables aggregates before binding direct grouping expressions, so it returns `NotImplemented` before the grouping check. `tests/queries.rs:747–753` covers the positional route, which returns `42803`.
- **Suggested regression:** Assert `42803` for each direct form and the positional form; separately test an aggregate output alias as a grouping key. Classify aggregate calls during direct grouping-expression binding without leaving aggregate slots behind.

### MQ-0186 — Numeric-prefixed escape strings are reported as internal state errors

- **Severity:** Low
- **Location:** `src/sql/mod.rs:236–254,346–352`, `tokenize`, `is_word_or_dollar` and `extract_escape_strings`.
- **Trigger:** Execute `SELECT 1E'a'`, `SELECT 1e'a'`, or `SELECT 1.0E'a'`.
- **Violated contract:** `docs/design.md:3` identifies PostgreSQL 18 as the reference; invalid SQL should receive a syntax classification rather than an internal-state error.
- **Observed consequence:** Expected syntax error `42601`; all three return `InvalidState` (`25000`).
- **Evidence:** Disposable probes reproduced all three. The extractor treats the preceding digit as a word character and skips extraction, while the tokenizer later finds an escape-string token without a matching extracted literal.
- **Suggested regression:** Assert `42601` for these malformed forms and retain successful ordinary escape-string controls. Distinguish numeric-token boundaries from identifier words during extraction.

---

## Won't Fix

*None.*

---

## Rejected

*None.*
