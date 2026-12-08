# Audit Findings

> Maintained by `$x-review`, `$x-fix`, `$x-commit` and `$x-overhaul`.
> Entry format and severities: [review guide](ai/review.md#audit-dispositions).

## Open

### MQ-0164 — `DROP TABLE IF EXISTS` drops tables when another target is an index

- **Severity:** High
- **Location:** `src/plan/ddl.rs:529–541`, `drop_tables`.
- **Trigger:** Create tables `a` and `b`, an index `ix` on `b`, and a row in `a`. Execute `DROP TABLE IF EXISTS a, ix`.
- **Violated contract:** `IF EXISTS` skips absent names. An index exists in the shared relation namespace but is the wrong object type; the statement must fail before dropping any target.
- **Observed consequence:** Autocommit reports success and removes `a` and its row.
- **Evidence:** Reproduced through `Connection::execute`; the subsequent `SELECT * FROM a` failed with `TableNotFound`. PostgreSQL 18.1 returned `42809` and the same `SELECT` returned the original row. The binder checks only `table_optional` before skipping the name.
- **Suggested regression:** Compare the mixed list on both engines, verify the row survives, and keep a control where the second name really is absent.

### MQ-0165 — Encoded lookup keys and range bounds bypass the statement limit

- **Severity:** Medium
- **Location:** `src/plan/access.rs:385–432,435–539`, `Access::point_key` and `Access::range`.
- **Trigger:** With a 1,024-byte statement limit and an empty `t(k TEXT PRIMARY KEY)`, query `SELECT k FROM t WHERE k = …` or `WHERE k > …` using a 4,096-byte text literal.
- **Violated contract:** An encoded search key is owned statement working data even when the lookup misses.
- **Observed consequence:** Both queries return zero rows successfully despite constructing a key larger than the entire limit. Range construction also copies the key into bounds.
- **Evidence:** Reproduced both predicates through `Connection::query`. Encoding appends to `KeyBytes` without a budget; checks on returned entries never run on a miss.
- **Suggested regression:** Exercise oversized equality and range bounds on an empty table, including `query_optional` for the point lookup. Assert `ResourceLimit` and keep a fitting-key control.

### MQ-0166 — Single-point SELECT discards an owned sort value without charging it

- **Severity:** Medium
- **Location:** `src/exec/query.rs:475–482`, `single_point`.
- **Trigger:** With one row and a 1,024-byte limit, select `id` by primary-key equality and order by a 4,096-byte text literal cast to `TEXT`.
- **Violated contract:** An owned sort value must fit beside the decoded input while both are live.
- **Observed consequence:** The point query returns the row even though the sort value alone exceeds the cap.
- **Evidence:** Reproduced through `Connection::query`. Changing `id=1` to `id>0` returned `ResourceLimit`. The point path evaluates the expression and drops its result without checking its size.
- **Suggested regression:** Exercise both plans in `tests/resource_limits.rs`; require the small cap to hold while preserving evaluation errors from the sort expression.

### MQ-0167 — Moving point-projected columns leaves two live slot arrays charged as one

- **Severity:** Medium
- **Location:** `src/exec/query.rs:494–506`, distinct-column branch in `single_point`.
- **Trigger:** With eight integer columns, a 384-byte cap and one matching row, run `SELECT * FROM t WHERE c0=1 AND c1=2`, where `c0` is the primary key.
- **Violated contract:** Transferring a value's payload avoids a copy, but the decoded row and projection still own separate `Value` slots.
- **Observed consequence:** The query succeeds while both eight-slot vectors are live; their combined slot storage on the tested build exceeds 384 bytes.
- **Evidence:** Reproduced through `Connection::query`. Changing only the first projection to `c0+0` returned `ResourceLimit`. `mem::replace` leaves the original vector at full length, while the budget check counts only `output`.
- **Suggested regression:** Exercise the distinct-column branch with a cap between the cost of one slot array and two; also test a cap that fits both.

### MQ-0168 — Duplicate explicit CHECK constraint names are silently accepted

- **Severity:** Medium
- **Location:** `src/plan/ddl.rs:122,147,322–328`, `create_table` and `checked_expr`.
- **Trigger:** Execute `CREATE TABLE t(id INT PRIMARY KEY, CONSTRAINT ck CHECK(id>0), CONSTRAINT ck CHECK(id<2))`.
- **Violated contract:** Two distinct checks on one table cannot have the same explicit constraint name.
- **Observed consequence:** The table is created. The binder retains the predicates but discards their names before it can detect the collision.
- **Evidence:** The public API reported success; PostgreSQL 18.1 rejected the same DDL with `42710`.
- **Suggested regression:** Verify that duplicate named checks fail without creating the table; retain coverage for multiple unnamed checks.

### MQ-0169 — Bare non-integer constants are accepted as ORDER BY and GROUP BY items

- **Severity:** Medium
- **Location:** `src/plan/mod.rs:809–835,866–884,920–923`, `group_expression`, `projection_position` and `order_expression`.
- **Trigger:** Run `SELECT 7 ORDER BY TRUE` or `SELECT 7 GROUP BY NULL`.
- **Violated contract:** PostgreSQL distinguishes a bare constant in these positions from a typed expression. A bare non-integer constant is invalid.
- **Observed consequence:** Both statements return `7`; a mistyped sort or grouping item is silently treated as constant.
- **Evidence:** PostgreSQL 18.1 returned `42601` for both. `SELECT 7 ORDER BY TRUE::BOOLEAN` succeeded on both engines. The binder falls back to ordinary expression binding when `projection_position` does not recognize an integer.
- **Suggested regression:** Compare bare Boolean, NULL and text constants in both clauses with PostgreSQL, alongside valid ordinal and explicit-cast controls.

### MQ-0170 — Valid multibyte PostgreSQL escape strings fail tokenization

- **Severity:** Medium
- **Location:** `src/sql/mod.rs:103–106`, `parse` (the `sqlparser` tokenizer); `docs/sql.md:47`.
- **Trigger:** Run `SELECT E'\xC3\xA9'` or `SELECT E'\uD83D\uDE00'` in a UTF-8 database.
- **Violated contract:** The manual supports PostgreSQL-style escape strings. The first literal encodes one UTF-8 character as two bytes; the second encodes one character as a surrogate pair.
- **Observed consequence:** mqlite reports an unterminated string for both complete literals.
- **Evidence:** Reproduced through the public API; PostgreSQL 18.1 returned `é` and `😀`, respectively. The tokenizer rejects the literals before the expression binder sees them.
- **Suggested regression:** Compare both forms with PostgreSQL and retain negative cases for invalid UTF-8 and an unpaired surrogate.

### MQ-0171 — Text-to-integer casts reject PostgreSQL base prefixes and digit separators

- **Severity:** Medium
- **Location:** `src/expr.rs:564–573`, `cast`.
- **Trigger:** Cast the text `'0x2a'` to `INTEGER` or `'1_000'` to `BIGINT`.
- **Violated contract:** These are valid PostgreSQL inputs to the supported integer casts from `TEXT`; SQL numeric-literal syntax is not involved.
- **Observed consequence:** Both casts return `InvalidTextRepresentation`.
- **Evidence:** PostgreSQL 18.1 returned `42` and `1000`, respectively. mqlite delegates these conversions to Rust's decimal parser.
- **Suggested regression:** Add differential cases for the quoted inputs, with malformed separators and out-of-range values as error controls.

### MQ-0172 — A vertical tab is not trimmed from integer or Boolean cast input

- **Severity:** Medium
- **Location:** `src/expr.rs:564–577`, whitespace trimming in `cast`.
- **Trigger:** Cast `12` followed by a literal vertical tab to `INTEGER`, or `TRUE` followed by the same character to `BOOLEAN`.
- **Violated contract:** PostgreSQL accepts this ASCII whitespace around the input to these conversions.
- **Observed consequence:** Both casts return `InvalidTextRepresentation`.
- **Evidence:** Reproduced through the public API; PostgreSQL 18.1 returned `12` and `TRUE`. Rust's `char::is_ascii_whitespace` excludes vertical tab.
- **Suggested regression:** Compare leading and trailing vertical tabs on both engines while retaining rejection of non-ASCII spacing characters.

### MQ-0173 — The recovery archive audit can verify receipts from a different revision

- **Severity:** Medium
- **Location:** `docs/research/m3-vm-recovery/audit_trial_set.py:64–92`, `audit`.
- **Trigger:** Supply internally consistent journals and exports for revision A with matching run IDs, but case metadata, summary and timing records identifying revision B.
- **Violated contract:** The application receipts must identify the same revision as the trial being verified.
- **Observed consequence:** The auditor returns `verified: true` for B using only application receipts for A.
- **Evidence:** Reproduced on a generated 12-case fixture using the real journal capture, receipt verifier and archive auditor. `audit` compares the case and timing revisions with the summary, but compares only the receipt's run ID with the case. This finding concerns the verifier; it does not establish a mismatch in the historical capture.
- **Suggested regression:** Audit a matching fixture, then change the claimed revision across the case, summary and timing metadata while leaving the journals and exports intact. Require rejection.

### MQ-0174 — INSERT accepts the unsupported `VALUES ROW(...)` form and writes the row

- **Severity:** Medium
- **Location:** `src/plan/mod.rs:1007–1014`, `bind_insert`.
- **Trigger:** Execute `INSERT INTO t VALUES ROW(11)` on `t(id INT PRIMARY KEY)`.
- **Violated contract:** The supported syntax is `VALUES (expression, ...)`; a foreign-dialect modifier must be rejected before mutation.
- **Observed consequence:** mqlite reports one affected row and `SELECT * FROM t` returns `11`.
- **Evidence:** PostgreSQL 18.1 returned `42601` and the table remained empty. `bind_insert` uses `values.rows` without checking the parser's `explicit_row` flag.
- **Suggested regression:** Add this to the unsupported INSERT cases and assert that the table stays empty.

### MQ-0175 — A failed initramfs archive build can replace the last image and report success

- **Severity:** Low
- **Location:** `docs/research/m3-vm-recovery/build-initrd.sh:11–13`, archive generation and publication.
- **Trigger:** `cpio` fails while `gzip` can still finish writing the compressed stream.
- **Violated contract:** The recovery procedure needs a complete guest initramfs. A failed archive stage must not publish the output or its checksum as a successful build.
- **Observed consequence:** The script replaces `guest.cpio.gz`, writes the asset hashes and exits zero even when no archive entries were emitted.
- **Evidence:** Ran the script in a disposable fixture with a failing `cpio` and a previous image. It exited zero and the replacement decompressed to zero bytes. `sh` sees only `gzip`'s status for the pipeline.
- **Suggested regression:** Fail the archive producer and check for a nonzero exit with the previous image and hashes intact.

### MQ-0176 — The standalone review guide omits the required registry edit

- **Severity:** Low
- **Location:** `docs/ai/review.md:31–34` and `AGENTS.md:12`; compare `.agents/skills/x-review/SKILL.md`, “Record the findings.”
- **Trigger:** Follow the project guide's standalone-review instructions when a finding is confirmed.
- **Violated contract:** The skill requires entering confirmed findings under `Open` before reporting them. Its response-only fallback applies when there is no registry.
- **Observed consequence:** Following the guide's stated deliverable can leave a confirmed finding only in the response and unavailable to `$x-fix`.
- **Evidence:** Documentation trace. Both summaries describe response reporting; neither mentions the required edit. Commit `ee55a67` changed the standalone skill to update the registry by default.
- **Suggested regression:** Check the guide and invocation table against the skill for a repository with a registry and for the no-registry fallback.

---

## Won't Fix

*None.*

---

## Rejected

*None.*
