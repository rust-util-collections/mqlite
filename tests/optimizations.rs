//! Regression tests for execution, cache, transaction, and planner optimizations.

use mqlite::{Database, DatabaseOptions, ErrorKind, Mode, Result, Value, ValueRef};

fn collect_rows(
    conn: &mut mqlite::Connection,
    sql: &str,
    params: &[ValueRef<'_>],
) -> Result<Vec<Vec<Value>>> {
    let mut rows = conn.query(sql, params)?;
    let mut out = Vec::new();
    while let Some(row) = rows.next_row()? {
        out.push(row.to_owned().values().to_vec());
    }
    Ok(out)
}

#[test]
fn indexed_primary_point_update_preserves_indexes_constraints_returning_and_savepoints()
-> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), DatabaseOptions::default())?;
    let mut conn = db.connect()?;
    conn.execute("CREATE TABLE dept (id INTEGER PRIMARY KEY)", &[])?;
    conn.execute("INSERT INTO dept VALUES (1), (2)", &[])?;
    conn.execute(
        "CREATE TABLE item (
            id INTEGER PRIMARY KEY,
            dept_id INTEGER REFERENCES dept(id),
            code TEXT UNIQUE,
            tag INTEGER,
            payload TEXT,
            blob BYTEA,
            CHECK (tag >= 0)
        )",
        &[],
    )?;
    conn.execute("CREATE INDEX item_tag_idx ON item (tag)", &[])?;

    let wide = "x".repeat(4096);
    let raw_blob = vec![0xABu8; 2048];
    conn.execute(
        "INSERT INTO item VALUES (1, 1, 'c1', 10, $1, $2), (2, 1, 'c2', 20, 'small', $2)",
        &[ValueRef::Text(&wide), ValueRef::Bytea(&raw_blob)],
    )?;

    // 1. Update indexed + unique columns via primary-point fast path with RETURNING,
    //    leaving untouched wide TEXT and BYTEA columns intact.
    let ret = collect_rows(
        &mut conn,
        "UPDATE item SET dept_id = 2, code = 'c1-new', tag = 30 WHERE id = 1 RETURNING id, code, tag",
        &[],
    )?;
    assert_eq!(
        ret,
        vec![vec![
            Value::Integer(1),
            Value::Text("c1-new".into()),
            Value::Integer(30),
        ]]
    );
    assert!(
        conn.query_optional("SELECT id FROM item WHERE code = 'c1'", &[])?
            .is_none()
    );
    assert_eq!(
        conn.query_optional("SELECT id FROM item WHERE code = 'c1-new'", &[])?
            .unwrap()
            .values(),
        &[Value::Integer(1)]
    );
    assert!(
        conn.query_optional("SELECT id FROM item WHERE tag = 10", &[])?
            .is_none()
    );
    assert_eq!(
        conn.query_optional("SELECT id, payload, blob FROM item WHERE tag = 30", &[])?
            .unwrap()
            .values(),
        &[
            Value::Integer(1),
            Value::Text(wide.clone()),
            Value::Bytea(raw_blob.clone())
        ]
    );

    // 2. No-op update succeeds cleanly and keeps row/indexes intact.
    assert_eq!(
        conn.execute("UPDATE item SET tag = 30 WHERE id = 1", &[])?,
        1
    );

    // 3. Constraint violations (UNIQUE, CHECK, FK) must fail atomically without
    //    leaving partial index mutations behind.
    assert_eq!(
        conn.execute("UPDATE item SET code = 'c2' WHERE id = 1", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::UniqueViolation
    );
    assert_eq!(
        conn.execute("UPDATE item SET tag = -5 WHERE id = 1", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::CheckViolation
    );
    assert_eq!(
        conn.execute("UPDATE item SET dept_id = 999 WHERE id = 1", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::ForeignKeyViolation
    );

    // 4. Savepoint rollback undoes primary-point indexed updates completely.
    let mut tx = conn.transaction(Mode::ReadWrite)?;
    tx.execute("SAVEPOINT sp", &[])?;
    tx.execute("UPDATE item SET code = 'temp', tag = 99 WHERE id = 1", &[])?;
    assert_eq!(
        tx.query_optional("SELECT id FROM item WHERE tag = 99", &[])?
            .unwrap()
            .values(),
        &[Value::Integer(1)]
    );
    tx.execute("ROLLBACK TO sp", &[])?;
    assert!(
        tx.query_optional("SELECT id FROM item WHERE tag = 99", &[])?
            .is_none()
    );
    assert_eq!(
        tx.query_optional("SELECT code, tag FROM item WHERE id = 1", &[])?
            .unwrap()
            .values(),
        &[Value::Text("c1-new".into()), Value::Integer(30)]
    );
    tx.commit()?;

    assert_eq!(db.check_integrity()?.rows, 4);
    Ok(())
}

#[test]
fn unique_lookup_uses_read_cache_and_invalidates_on_commit() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), DatabaseOptions::default())?;
    let mut writer = db.connect()?;
    let mut reader = db.connect()?;
    writer.execute(
        "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT UNIQUE, name TEXT)",
        &[],
    )?;
    writer.execute(
        "INSERT INTO users VALUES (1, 'a@example.com', 'Alice'), (2, 'b@example.com', 'Bob')",
        &[],
    )?;

    // Covered unique lookup (`SELECT id FROM users WHERE email = ...`) touches ONLY
    // PhysicalTable::Indexes (zero base-row gets). After two observations the unique
    // entry enters ReadCache and strictly increases `logical_cache_bytes`.
    let bytes_before = db.storage_stats()?.logical_cache_bytes;
    for _ in 0..3 {
        assert_eq!(
            reader
                .query_optional("SELECT id FROM users WHERE email = 'a@example.com'", &[])?
                .unwrap()
                .values(),
            &[Value::Integer(1)]
        );
        assert_eq!(reader.last_statement_stats().row_gets, 0);
        assert_eq!(reader.last_statement_stats().unique_gets, 1);
    }
    let bytes_after_unique = db.storage_stats()?.logical_cache_bytes;
    assert!(
        bytes_after_unique > bytes_before,
        "covered unique lookup must admit unique entry into ReadCache (before={bytes_before}, after={bytes_after_unique})"
    );
    // Uncovered unique lookup also admits and reads the base row.
    for _ in 0..3 {
        assert_eq!(
            reader
                .query_optional("SELECT name FROM users WHERE email = 'a@example.com'", &[])?
                .unwrap()
                .values(),
            &[Value::Text("Alice".into())]
        );
    }
    assert!(db.storage_stats()?.logical_cache_bytes > bytes_after_unique);

    // Hold a read-only snapshot before updating the unique key.
    let mut snap = reader.transaction(Mode::ReadOnly)?;
    assert_eq!(
        snap.query_optional("SELECT name FROM users WHERE email = 'a@example.com'", &[])?
            .unwrap()
            .values(),
        &[Value::Text("Alice".into())]
    );

    writer.execute(
        "UPDATE users SET email = 'alice2@example.com', name = 'Alice2' WHERE id = 1",
        &[],
    )?;

    // Snapshot still sees old email and name; fresh reader sees invalidated/updated state.
    assert_eq!(
        snap.query_optional("SELECT name FROM users WHERE email = 'a@example.com'", &[])?
            .unwrap()
            .values(),
        &[Value::Text("Alice".into())]
    );
    assert!(
        snap.query_optional(
            "SELECT name FROM users WHERE email = 'alice2@example.com'",
            &[]
        )?
        .is_none()
    );
    snap.commit()?;

    assert!(
        reader
            .query_optional("SELECT name FROM users WHERE email = 'a@example.com'", &[])?
            .is_none()
    );
    assert_eq!(
        reader
            .query_optional(
                "SELECT name FROM users WHERE email = 'alice2@example.com'",
                &[],
            )?
            .unwrap()
            .values(),
        &[Value::Text("Alice2".into())]
    );
    Ok(())
}

#[test]
fn writer_range_cursor_handles_zero_edits_and_local_overlay_shadowing() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), DatabaseOptions::default())?;
    let mut conn = db.connect()?;
    conn.execute("CREATE TABLE a (id INTEGER PRIMARY KEY, v INTEGER)", &[])?;
    conn.execute("CREATE TABLE b (id INTEGER PRIMARY KEY, v INTEGER)", &[])?;
    conn.execute("INSERT INTO a VALUES (1,10),(2,20),(3,30),(4,40)", &[])?;
    conn.execute("INSERT INTO b VALUES (2,20),(4,40),(6,60),(8,80)", &[])?;

    let mut tx = conn.transaction(Mode::ReadWrite)?;
    // Scan `a` BEFORE making any writes to PhysicalTable::Rows so the zero-edit
    // fast path is genuinely exercised in both directions.
    assert_eq!(
        tx.query("SELECT id, v FROM a ORDER BY id ASC", &[])?
            .collect_vec()?,
        vec![
            vec![Value::Integer(1), Value::Integer(10)],
            vec![Value::Integer(2), Value::Integer(20)],
            vec![Value::Integer(3), Value::Integer(30)],
            vec![Value::Integer(4), Value::Integer(40)],
        ]
    );
    assert_eq!(
        tx.query("SELECT id, v FROM a ORDER BY id DESC LIMIT 2", &[])?
            .collect_vec()?,
        vec![
            vec![Value::Integer(4), Value::Integer(40)],
            vec![Value::Integer(3), Value::Integer(30)],
        ]
    );

    // Now mutate `b` with inserts, updates shadowing native keys, and tombstones
    // hiding native keys to exercise the merged overlay cursor.
    tx.execute("INSERT INTO b VALUES (1,10),(5,50),(9,90)", &[])?;
    tx.execute("UPDATE b SET v = 400 WHERE id = 4", &[])?;
    tx.execute("DELETE FROM b WHERE id = 6", &[])?;

    // Forward and reverse merged overlay scans on modified table `b`.
    let expected_fwd = vec![
        vec![Value::Integer(1), Value::Integer(10)],
        vec![Value::Integer(2), Value::Integer(20)],
        vec![Value::Integer(4), Value::Integer(400)],
        vec![Value::Integer(5), Value::Integer(50)],
        vec![Value::Integer(8), Value::Integer(80)],
        vec![Value::Integer(9), Value::Integer(90)],
    ];
    assert_eq!(
        tx.query("SELECT id, v FROM b ORDER BY id ASC", &[])?
            .collect_vec()?,
        expected_fwd
    );
    let mut expected_rev = expected_fwd.clone();
    expected_rev.reverse();
    assert_eq!(
        tx.query("SELECT id, v FROM b ORDER BY id DESC", &[])?
            .collect_vec()?,
        expected_rev
    );
    assert_eq!(
        tx.query(
            "SELECT id, v FROM b WHERE id >= 2 AND id <= 8 ORDER BY id DESC LIMIT 2 OFFSET 1",
            &[],
        )?
        .collect_vec()?,
        vec![
            vec![Value::Integer(5), Value::Integer(50)],
            vec![Value::Integer(4), Value::Integer(400)],
        ]
    );
    tx.commit()?;
    Ok(())
}

trait CollectRowsExt {
    fn collect_vec(self) -> Result<Vec<Vec<Value>>>;
}

impl CollectRowsExt for mqlite::Rows<'_> {
    fn collect_vec(mut self) -> Result<Vec<Vec<Value>>> {
        let mut out = Vec::new();
        while let Some(row) = self.next_row()? {
            out.push(row.to_owned().values().to_vec());
        }
        Ok(out)
    }
}

#[test]
fn many_range_dependencies_coalesce_and_detect_ssi_conflicts() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), DatabaseOptions::default())?;
    let mut c1 = db.connect()?;
    let mut c2 = db.connect()?;
    c1.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)", &[])?;
    let ins = c1.prepare("INSERT INTO t VALUES ($1, 0)")?;
    c1.with_transaction(Mode::ReadWrite, |tx| {
        for i in 1..=250 {
            tx.execute(&ins, &[ValueRef::Integer(i)])?;
        }
        Ok(())
    })?;

    // Start two concurrent optimistic writers. `tx1` performs 75 NON-ADJACENT
    // range scans on `t` (id in [1,1], [4,4], [7,7], ... leaving gaps at 2,3,5,6,...)
    // so adjacent intervals never touch and the 64-interval coalescing threshold
    // genuinely fires, collapsing the intervals into one bounding span [1, 223].
    // `tx2` then updates gap key `id = 50` (not directly scanned, only covered by
    // the coalesced span), and `tx1` MUST still fail with SerializationFailure (40001).
    let mut tx1 = c1.transaction(Mode::ReadWrite)?;
    for i in 0..75 {
        let k = i * 3 + 1;
        let _ = tx1
            .query(
                "SELECT id FROM t WHERE id >= $1 AND id <= $2",
                &[ValueRef::Integer(k), ValueRef::Integer(k)],
            )?
            .collect_vec()?;
    }
    tx1.execute("UPDATE t SET v = 1 WHERE id = 250", &[])?;

    c2.execute("UPDATE t SET v = 9 WHERE id = 50", &[])?;

    let err = tx1.commit().unwrap_err();
    assert_eq!(err.kind(), ErrorKind::SerializationFailure);
    assert_eq!(err.sqlstate(), Some("40001"));
    Ok(())
}

#[test]
fn streaming_aggregate_handles_permutations_constants_early_limit_and_empty_tables() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = DatabaseOptions::default();
    opts.statement_memory_limit = 1024;
    let db = Database::create_new(&dir.path().join("db"), opts)?;
    let mut conn = db.connect()?;
    conn.execute(
        "CREATE TABLE s (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, v INTEGER)",
        &[],
    )?;
    conn.execute("CREATE INDEX s_ab_idx ON s (a, b)", &[])?;

    // Empty table: ungrouped COUNT(*) yields 1 row ([0]), grouped yields 0 rows.
    assert_eq!(
        collect_rows(&mut conn, "SELECT COUNT(*), SUM(v) FROM s", &[])?,
        vec![vec![Value::BigInt(0), Value::Null]]
    );
    assert!(collect_rows(&mut conn, "SELECT a, COUNT(*) FROM s GROUP BY a", &[])?.is_empty());

    let ins = conn.prepare("INSERT INTO s VALUES ($1, $2, $3, $4)")?;
    conn.with_transaction(Mode::ReadWrite, |tx| {
        for i in 0..120 {
            let a = i / 4; // 30 groups of 4 rows each
            let b = (i / 2) % 2;
            tx.execute(
                &ins,
                &[
                    ValueRef::Integer(i),
                    ValueRef::Integer(a),
                    ValueRef::Integer(b),
                    ValueRef::Integer(i + 1),
                ],
            )?;
        }
        Ok(())
    })?;

    // EXPLAIN confirms StreamAggregate for indexed prefix, permutation, and equality-fixed prefix.
    for sql in [
        "EXPLAIN SELECT a, COUNT(*) FROM s GROUP BY a",
        "EXPLAIN SELECT b, a, COUNT(*) FROM s GROUP BY b, a",
        "EXPLAIN SELECT b, COUNT(*) FROM s WHERE a = 3 GROUP BY b",
    ] {
        let plan = conn.query_optional(sql, &[])?.unwrap();
        let text = match plan.get(0) {
            Some(ValueRef::Text(s)) => s.to_owned(),
            other => panic!("unexpected EXPLAIN value: {other:?}"),
        };
        assert!(
            text.contains("StreamAggregate"),
            "expected StreamAggregate in plan for `{sql}`, got: {text}"
        );
    }

    // O(1) memory: 30 groups would exceed a tiny 1 KiB hash-aggregate budget,
    // yet streaming over `s_ab_idx` succeeds cleanly.
    let grouped = collect_rows(&mut conn, "SELECT a, COUNT(*) FROM s GROUP BY a", &[])?;
    assert_eq!(grouped.len(), 30);
    assert_eq!(grouped[0], vec![Value::Integer(0), Value::BigInt(4)]);
    assert_eq!(grouped[29], vec![Value::Integer(29), Value::BigInt(4)]);

    // Permutation GROUP BY b, a produces all 60 (b, a) groups with exact counts.
    let perm = collect_rows(&mut conn, "SELECT b, a, COUNT(*) FROM s GROUP BY b, a", &[])?;
    assert_eq!(perm.len(), 60);
    for row in &perm {
        assert_eq!(row[2], Value::BigInt(2));
    }

    // Early LIMIT stop with HAVING on streaming aggregate must not scan all 120 rows.
    let limited = collect_rows(
        &mut conn,
        "SELECT a, COUNT(*) FROM s GROUP BY a HAVING COUNT(*) = 4 LIMIT 2",
        &[],
    )?;
    assert_eq!(
        limited,
        vec![
            vec![Value::Integer(0), Value::BigInt(4)],
            vec![Value::Integer(1), Value::BigInt(4)],
        ]
    );
    let stats = conn.last_statement_stats();
    assert!(
        stats.index_visits <= 12,
        "streaming aggregate LIMIT 2 should stop early, visited {} index entries",
        stats.index_visits
    );

    // Streaming aggregate followed by ORDER BY aggregate value.
    let mut opts_big = DatabaseOptions::default();
    opts_big.statement_memory_limit = 64 * 1024;
    let dir2 = tempfile::tempdir().unwrap();
    let db2 = Database::create_new(&dir2.path().join("db2"), opts_big)?;
    let mut c2 = db2.connect()?;
    c2.execute("CREATE TABLE g (id INTEGER PRIMARY KEY, k INTEGER)", &[])?;
    c2.execute("CREATE INDEX g_k_idx ON g (k)", &[])?;
    c2.execute(
        "INSERT INTO g VALUES (1,1),(2,2),(3,2),(4,2),(5,3),(6,3)",
        &[],
    )?;
    assert_eq!(
        collect_rows(
            &mut c2,
            "SELECT k, COUNT(*) FROM g GROUP BY k ORDER BY COUNT(*) DESC, k ASC",
            &[],
        )?,
        vec![
            vec![Value::Integer(2), Value::BigInt(3)],
            vec![Value::Integer(3), Value::BigInt(2)],
            vec![Value::Integer(1), Value::BigInt(1)],
        ]
    );
    Ok(())
}

#[test]
fn hash_join_handles_cross_width_ints_nulls_predicates_errors_and_budget_fallback() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), DatabaseOptions::default())?;
    let mut conn = db.connect()?;
    conn.execute(
        "CREATE TABLE l (id INTEGER PRIMARY KEY, k INTEGER, y TEXT, v INTEGER)",
        &[],
    )?;
    conn.execute(
        "CREATE TABLE r (id INTEGER PRIMARY KEY, k BIGINT, y TEXT, v INTEGER, d INTEGER)",
        &[],
    )?;
    conn.execute(
        "INSERT INTO l VALUES
            (1, -5, 'a', 10),
            (2, 0, 'b', 20),
            (3, 2147483647, 'c', 30),
            (4, NULL, 'd', 40),
            (5, 7, 'e', 50)",
        &[],
    )?;
    conn.execute(
        "INSERT INTO r VALUES
            (10, -5, 'a', 15, 1),
            (11, -5, 'a', 5, 1),
            (12, 0, 'b', 25, 1),
            (13, 2147483647, 'c', 35, 1),
            (14, 9223372036854775807, 'c', 99, 1),
            (15, NULL, 'd', 45, 1),
            (16, 7, 'e', 60, 0)",
        &[],
    )?;

    // EXPLAIN confirms HashJoin on unindexed equi-join.
    let plan = conn
        .query_optional("EXPLAIN SELECT l.id, r.id FROM l JOIN r ON l.k = r.k", &[])?
        .unwrap();
    let plan_text = match plan.get(0) {
        Some(ValueRef::Text(s)) => s.to_owned(),
        other => panic!("unexpected EXPLAIN: {other:?}"),
    };
    assert!(
        plan_text.contains("HashJoin"),
        "expected HashJoin in plan, got: {plan_text}"
    );

    // Cross-width INTEGER = BIGINT + multi-key + NULL non-match + residual non-equi ON predicate.
    let rows = collect_rows(
        &mut conn,
        "SELECT l.id, r.id FROM l JOIN r ON l.k = r.k AND l.y = r.y AND l.v < r.v ORDER BY l.id, r.id",
        &[],
    )?;
    assert_eq!(
        rows,
        vec![
            vec![Value::Integer(1), Value::Integer(10)],
            vec![Value::Integer(2), Value::Integer(12)],
            vec![Value::Integer(3), Value::Integer(13)],
            vec![Value::Integer(5), Value::Integer(16)],
        ]
    );

    // Fallible WHERE predicate (1 / r.d) must still report DivisionByZero on joined row.
    let err = collect_rows(
        &mut conn,
        "SELECT l.id, r.id FROM l JOIN r ON l.k = r.k WHERE 1 / r.d > 0",
        &[],
    )
    .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::DivisionByZero);

    // Budget fallback: tiny statement_memory_limit drops partial hash table and
    // falls back cleanly to NestedLoop without returning ResourceLimit.
    let dir_small = tempfile::tempdir().unwrap();
    let mut small_opts = DatabaseOptions::default();
    small_opts.statement_memory_limit = 512;
    let db_small = Database::create_new(&dir_small.path().join("small"), small_opts)?;
    let mut sc = db_small.connect()?;
    sc.execute("CREATE TABLE a (id INTEGER PRIMARY KEY, k INTEGER)", &[])?;
    sc.execute(
        "CREATE TABLE b (id INTEGER PRIMARY KEY, k BIGINT, pad TEXT)",
        &[],
    )?;
    let ins_a = sc.prepare("INSERT INTO a VALUES ($1, $2)")?;
    let ins_b = sc.prepare("INSERT INTO b VALUES ($1, $2, $3)")?;
    sc.with_transaction(Mode::ReadWrite, |tx| {
        for i in 1..=30 {
            tx.execute(&ins_a, &[ValueRef::Integer(i), ValueRef::Integer(i % 10)])?;
            tx.execute(
                &ins_b,
                &[
                    ValueRef::Integer(i),
                    ValueRef::BigInt(i64::from(i % 10)),
                    ValueRef::Text("padding-exceeding-512-byte-hash-budget"),
                ],
            )?;
        }
        Ok(())
    })?;
    let joined = collect_rows(&mut sc, "SELECT a.id, b.id FROM a JOIN b ON a.k = b.k", &[])?;
    // 10 distinct keys, 3 rows per key on each side => 10 * 3 * 3 = 90 joined rows.
    assert_eq!(joined.len(), 90);
    Ok(())
}

#[test]
fn null_checks_preserve_parameters_computed_errors_and_aggregate_results() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), DatabaseOptions::default())?;
    let mut conn = db.connect()?;
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, p TEXT)", &[])?;
    conn.execute("INSERT INTO t VALUES (0, 'value'), (1, NULL)", &[])?;
    let sql = "SELECT COUNT(p), COUNT($1), COUNT(p IS NULL), SUM(id) IS NULL FROM t";
    for (param, expected) in [(ValueRef::Bytea(b"x"), 2), (ValueRef::Null, 0)] {
        assert_eq!(
            collect_rows(&mut conn, sql, &[param])?,
            [vec![
                Value::BigInt(1),
                Value::BigInt(expected),
                Value::BigInt(2),
                Value::Boolean(false)
            ]]
        );
    }
    for sql in [
        "SELECT COUNT(10 / id) FROM t",
        "SELECT (10 / id) IS NULL FROM t",
    ] {
        assert_eq!(
            collect_rows(&mut conn, sql, &[]).unwrap_err().kind(),
            ErrorKind::DivisionByZero
        );
    }
    Ok(())
}

#[test]
fn null_hash_join_probes_skip_the_inner_scan() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), DatabaseOptions::default())?;
    let mut conn = db.connect()?;
    conn.execute("CREATE TABLE l (id INTEGER PRIMARY KEY, k INTEGER)", &[])?;
    conn.execute("CREATE TABLE r (id INTEGER PRIMARY KEY, k INTEGER)", &[])?;
    conn.execute("INSERT INTO l VALUES (1, NULL), (2, NULL)", &[])?;
    conn.execute("INSERT INTO r VALUES (1, 7), (2, 7), (3, NULL)", &[])?;
    let sql = "SELECT l.id, r.id FROM l JOIN r ON l.k = r.k ORDER BY l.id, r.id";
    assert!(collect_rows(&mut conn, sql, &[])?.is_empty());
    let stats = conn.last_statement_stats();
    assert_eq!((stats.row_scans, stats.row_visits), (1, 2));
    conn.execute("INSERT INTO l VALUES (3, 7), (4, NULL)", &[])?;
    assert_eq!(
        collect_rows(&mut conn, sql, &[])?,
        [
            vec![Value::Integer(3), Value::Integer(1)],
            vec![Value::Integer(3), Value::Integer(2)],
        ]
    );
    let stats = conn.last_statement_stats();
    assert_eq!((stats.row_scans, stats.row_visits), (2, 7));
    Ok(())
}

#[test]
fn variable_width_index_fetch_preserves_order_and_zero_overfetch_under_limit() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), DatabaseOptions::default())?;
    let mut conn = db.connect()?;
    let mut writer = db.connect()?;
    conn.execute(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, k INTEGER, payload TEXT)",
        &[],
    )?;
    conn.execute("CREATE INDEX t_k_idx ON t (k)", &[])?;
    let ins = conn.prepare("INSERT INTO t VALUES ($1, $2, $3)")?;
    conn.with_transaction(Mode::ReadWrite, |tx| {
        for i in 1..=200 {
            let label = format!("row-{i:03}");
            tx.execute(
                &ins,
                &[
                    ValueRef::Integer(i),
                    ValueRef::Integer(i),
                    ValueRef::Text(&label),
                ],
            )?;
        }
        Ok(())
    })?;

    // Forward uncovered index range with OFFSET + LIMIT must fetch exact OFFSET + LIMIT base rows.
    let fwd = collect_rows(
        &mut conn,
        "SELECT id, payload FROM t WHERE k >= 1 ORDER BY k ASC LIMIT 5 OFFSET 10",
        &[],
    )?;
    assert_eq!(fwd.len(), 5);
    assert_eq!(
        fwd[0],
        vec![Value::Integer(11), Value::Text("row-011".into())]
    );
    assert_eq!(
        fwd[4],
        vec![Value::Integer(15), Value::Text("row-015".into())]
    );
    assert_eq!(conn.last_statement_stats().row_gets, 15);

    // Reverse uncovered index range with OFFSET + LIMIT must preserve descending order and zero overfetch.
    let rev = collect_rows(
        &mut conn,
        "SELECT id, payload FROM t WHERE k <= 200 ORDER BY k DESC LIMIT 4 OFFSET 3",
        &[],
    )?;
    assert_eq!(rev.len(), 4);
    assert_eq!(
        rev[0],
        vec![Value::Integer(197), Value::Text("row-197".into())]
    );
    assert_eq!(
        rev[3],
        vec![Value::Integer(194), Value::Text("row-194".into())]
    );
    assert_eq!(conn.last_statement_stats().row_gets, 7);

    // Index-residual filter with LIMIT + OFFSET fetches only qualifying rows.
    let filtered = collect_rows(
        &mut conn,
        "SELECT id, payload FROM t WHERE k >= 10 AND k % 2 = 0 ORDER BY k ASC LIMIT 3 OFFSET 2",
        &[],
    )?;
    assert_eq!(
        filtered,
        vec![
            vec![Value::Integer(14), Value::Text("row-014".into())],
            vec![Value::Integer(16), Value::Text("row-016".into())],
            vec![Value::Integer(18), Value::Text("row-018".into())],
        ]
    );
    assert_eq!(conn.last_statement_stats().row_gets, 5);

    // A cursor over variable-width rows reads its first payload on demand.
    let mut cursor = conn.query("SELECT id, payload FROM t WHERE k >= 1 ORDER BY k ASC", &[])?;
    let first = cursor.next_row()?.unwrap().to_owned().values().to_vec();
    assert_eq!(cursor.stats().row_gets, 1);
    assert_eq!(
        first,
        vec![Value::Integer(1), Value::Text("row-001".into())]
    );
    writer.execute("UPDATE t SET payload = 'mutated' WHERE id = 150", &[])?;
    let mut seen_150 = None;
    let mut count = 1usize;
    while let Some(row) = cursor.next_row()? {
        count += 1;
        if row.get(0) == Some(ValueRef::Integer(150)) {
            seen_150 = Some(row.to_owned().values().to_vec());
        }
    }
    assert_eq!(count, 200);
    assert_eq!(
        seen_150,
        Some(vec![Value::Integer(150), Value::Text("row-150".into())])
    );
    Ok(())
}

#[test]
fn fixed_width_index_fetch_batches_bounded_rows_in_index_order() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), DatabaseOptions::default())?;
    let mut conn = db.connect()?;
    conn.execute(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, k INTEGER, n BIGINT)",
        &[],
    )?;
    conn.execute("CREATE INDEX by_k ON t (k)", &[])?;
    conn.execute(
        "INSERT INTO t VALUES (1,3,10), (2,4,20), (3,2,30), (4,1,40), (5,5,50)",
        &[],
    )?;
    let mut rows = conn.query("SELECT n FROM t WHERE k > 0 ORDER BY k", &[])?;
    assert_eq!(rows.next_row()?.unwrap().get(0), Some(ValueRef::BigInt(40)));
    assert_eq!(rows.stats().row_gets, 4);
    let mut rest = Vec::new();
    while let Some(row) = rows.next_row()? {
        rest.push(row.to_owned().values()[0].clone());
    }
    assert_eq!(rest, [30, 10, 20, 50].map(Value::BigInt));
    rows.close()?;
    let limited = collect_rows(
        &mut conn,
        "SELECT n FROM t WHERE k > 0 ORDER BY k DESC LIMIT 2 OFFSET 1",
        &[],
    )?;
    assert_eq!(limited, [vec![Value::BigInt(20)], vec![Value::BigInt(10)]]);
    assert_eq!(conn.last_statement_stats().row_gets, 3);
    Ok(())
}

#[test]
fn review_regressions_error_observability_offset_batches_and_budgets() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("err_obs"), DatabaseOptions::default())?;
    let mut conn = db.connect()?;

    // MQ-0001: HashJoin must not suppress DivisionByZero in a fallible ON clause.
    conn.execute("CREATE TABLE jl (id INTEGER PRIMARY KEY, k INTEGER)", &[])?;
    conn.execute(
        "CREATE TABLE jr (id INTEGER PRIMARY KEY, k INTEGER, d INTEGER)",
        &[],
    )?;
    conn.execute("INSERT INTO jl VALUES (1, 1)", &[])?;
    conn.execute("INSERT INTO jr VALUES (1, 2, 0)", &[])?;
    assert_eq!(
        collect_rows(
            &mut conn,
            "SELECT jl.id FROM jl JOIN jr ON 1 / jr.d > 0 AND jl.k = jr.k",
            &[],
        )
        .unwrap_err()
        .kind(),
        ErrorKind::DivisionByZero
    );

    // MQ-0141: The same fallible ON clause must still raise after an index
    // provides an equality bound on the join key; the bound may not prune the
    // inner row before the division is evaluated.
    conn.execute("CREATE INDEX jr_k_idx ON jr (k)", &[])?;
    let error = collect_rows(
        &mut conn,
        "SELECT jl.id FROM jl JOIN jr ON 1 / jr.d > 0 AND jl.k = jr.k",
        &[],
    )
    .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::DivisionByZero);
    assert_eq!(error.sqlstate(), Some("22012"));
    // An infallible ON predicate keeps its indexed join access.
    let plan = conn
        .query_optional("EXPLAIN SELECT jl.id FROM jl JOIN jr ON jl.k = jr.k", &[])?
        .unwrap();
    match plan.get(0) {
        Some(ValueRef::Text(text)) => assert!(
            text.contains("IndexScan(jr.jr_k_idx)"),
            "expected indexed join access, got: {text}"
        ),
        other => panic!("unexpected EXPLAIN value: {other:?}"),
    }

    // MQ-0002: OFFSET crossing a 32-row batch boundary must recompute remaining
    // so key 34's division-by-zero is never touched by LIMIT 1 OFFSET 32.
    conn.execute(
        "CREATE TABLE bt (id INTEGER PRIMARY KEY, k INTEGER, payload TEXT)",
        &[],
    )?;
    conn.execute("CREATE INDEX bt_k_idx ON bt (k)", &[])?;
    let ins = conn.prepare("INSERT INTO bt VALUES ($1, $1, $2)")?;
    conn.with_transaction(Mode::ReadWrite, |tx| {
        for i in 1..=64 {
            tx.execute(&ins, &[ValueRef::Integer(i), ValueRef::Text("p")])?;
        }
        Ok(())
    })?;
    let rows = collect_rows(
        &mut conn,
        "SELECT id, payload FROM bt WHERE k >= 1 AND 1 / (34 - k) >= 0 ORDER BY k LIMIT 1 OFFSET 32",
        &[],
    )?;
    assert_eq!(
        rows,
        vec![vec![Value::Integer(33), Value::Text("p".into())]]
    );
    assert_eq!(conn.last_statement_stats().row_gets, 33);

    // MQ-0003: Batched index residual must yield row 1 before surfacing row 2's error.
    {
        let mut cursor = conn.query(
            "SELECT id, payload FROM bt WHERE k >= 1 AND 1 / (2 - k) > 0 ORDER BY k",
            &[],
        )?;
        assert_eq!(
            cursor.next_row()?.unwrap().to_owned().values(),
            &[Value::Integer(1), Value::Text("p".into())]
        );
        assert_eq!(
            cursor.next_row().unwrap_err().kind(),
            ErrorKind::DivisionByZero
        );
    }

    // MQ-0004: StreamAggregate LIMIT 1 must deliver group 1 without evaluating
    // aggregate expressions on group 2's boundary row.
    conn.execute("CREATE TABLE sa (id INTEGER PRIMARY KEY, d INTEGER)", &[])?;
    conn.execute("INSERT INTO sa VALUES (1, 1), (2, 0)", &[])?;
    assert_eq!(
        collect_rows(
            &mut conn,
            "SELECT id, SUM(10 / d) FROM sa GROUP BY id ORDER BY id LIMIT 1",
            &[],
        )?,
        vec![vec![Value::Integer(1), Value::BigInt(10)]]
    );

    // MQ-0005 & MQ-0006 & MQ-0014 & MQ-0015 under tight 1 KiB statement budget.
    let dir_tight = tempfile::tempdir().unwrap();
    let path_tight = dir_tight.path().join("tight");
    {
        let db_seed = Database::create_new(&path_tight, DatabaseOptions::default())?;
        let mut c = db_seed.connect()?;
        c.execute(
            "CREATE TABLE big (id INTEGER PRIMARY KEY, k INTEGER, p TEXT)",
            &[],
        )?;
        let huge = "x".repeat(64 * 1024);
        c.execute(
            "INSERT INTO big VALUES (2, 10, $1)",
            &[ValueRef::Text(&huge)],
        )?;
        // 40-column table for MQ-0014 provably empty covered range.
        let cols: Vec<String> = (0..40).map(|i| format!("c{i} INTEGER")).collect();
        let ddl = format!(
            "CREATE TABLE wide (id INTEGER PRIMARY KEY, {})",
            cols.join(", ")
        );
        c.execute(ddl.as_str(), &[])?;
        c.execute("CREATE INDEX wide_c0_idx ON wide (c0)", &[])?;
    }
    let mut tight_opts = DatabaseOptions::default();
    tight_opts.statement_memory_limit = 1024;
    let db_tight = Database::open(&path_tight, tight_opts)?;
    let mut tc = db_tight.connect()?;

    // MQ-0005: Writer lookahead must not reject committed key 2 (64 KiB) when
    // private key 1 satisfies LIMIT 1.
    let mut wtx = tc.transaction(Mode::ReadWrite)?;
    wtx.execute("INSERT INTO big VALUES (1, 5, 'ok')", &[])?;
    let got = wtx
        .query("SELECT p FROM big ORDER BY id LIMIT 1", &[])?
        .collect_vec()?;
    assert_eq!(got, vec![vec![Value::Text("ok".into())]]);
    wtx.rollback()?;

    // MQ-0006: CREATE INDEX over a 64 KiB row must respect the 1 KiB statement limit.
    assert_eq!(
        tc.execute("CREATE INDEX big_k_idx ON big (k)", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::ResourceLimit
    );

    // MQ-0014: Provably empty covered range (`WHERE c0 = NULL`) must return 0 rows, not ResourceLimit.
    assert!(
        collect_rows(
            &mut tc,
            "SELECT id FROM wide WHERE c0 = $1 LIMIT 1",
            &[ValueRef::Null],
        )?
        .is_empty()
    );

    // MQ-0015: Zero-limit streaming aggregate with oversized parameter must return 0 rows immediately.
    let big_param = "p".repeat(2048);
    assert!(
        collect_rows(
            &mut tc,
            "SELECT id, COUNT($1) FROM wide GROUP BY id LIMIT 0",
            &[ValueRef::Text(&big_param)],
        )?
        .is_empty()
    );

    // MQ-0011: Repeated ROLLBACK TO savepoints must release slot vector capacity.
    let dir_undo = tempfile::tempdir().unwrap();
    let mut undo_opts = DatabaseOptions::default();
    undo_opts.undo_memory_limit = 256 * 1024;
    let db_undo = Database::create_new(&dir_undo.path().join("undo"), undo_opts)?;
    let mut uc = db_undo.connect()?;
    uc.execute("CREATE TABLE u (id INTEGER PRIMARY KEY, v INTEGER)", &[])?;
    let ins_u = uc.prepare("INSERT INTO u VALUES ($1, 0)")?;
    uc.with_transaction(Mode::ReadWrite, |tx| {
        for i in 1..=300 {
            tx.execute(&ins_u, &[ValueRef::Integer(i)])?;
        }
        Ok(())
    })?;
    let mut utx = uc.transaction(Mode::ReadWrite)?;
    for round in 0..12 {
        let sp = format!("SAVEPOINT sp_{round}");
        let rb = format!("ROLLBACK TO sp_{round}");
        utx.execute(sp.as_str(), &[])?;
        utx.execute("UPDATE u SET v = v + 1 WHERE id <= 300", &[])?;
        utx.execute(rb.as_str(), &[])?;
    }
    utx.commit()?;
    Ok(())
}

#[test]
fn codex_review_regressions_hold() -> mqlite::Result<()> {
    // 1. MQ-0113: Point lookups evaluate residual WHERE and ORDER BY before OFFSET / return.
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("pt"), DatabaseOptions::default())?;
    let mut conn = db.connect()?;
    conn.execute(
        "CREATE TABLE pt_err (id INTEGER PRIMARY KEY, d INTEGER)",
        &[],
    )?;
    conn.execute("INSERT INTO pt_err VALUES (1, 0)", &[])?;
    for sql in [
        "SELECT id FROM pt_err WHERE id = 1 AND 1 / d > 0 OFFSET 1",
        "SELECT id FROM pt_err WHERE id = 1 ORDER BY 1 / d",
        "SELECT id FROM pt_err WHERE id = 1 ORDER BY 1 / d OFFSET 1",
    ] {
        let err = collect_rows(&mut conn, sql, &[]).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DivisionByZero, "sql: {sql}");
        assert_eq!(err.sqlstate(), Some("22012"), "sql: {sql}");
        let err_opt = conn.query_optional(sql, &[]).unwrap_err();
        assert_eq!(err_opt.kind(), ErrorKind::DivisionByZero, "sql: {sql}");
    }
    drop(conn);
    db.close()?;

    // 2. MQ-0118: Cursor accounting charges simultaneously live input + output payloads.
    let mut budget_opts = DatabaseOptions::default();
    budget_opts.statement_memory_limit = 1024 * 1024;
    let budget_path = dir.path().join("budget");
    let db_b = Database::create_new(&budget_path, DatabaseOptions::default())?;
    let mut bc = db_b.connect()?;
    bc.execute(
        "CREATE TABLE big_row (id INTEGER PRIMARY KEY, payload BYTEA)",
        &[],
    )?;
    let payload_600k = vec![0xABu8; 600 * 1024];
    bc.execute(
        "INSERT INTO big_row VALUES (1, $1)",
        &[ValueRef::Bytea(&payload_600k)],
    )?;
    drop(bc);
    db_b.close()?;
    let db_b = Database::open(&budget_path, budget_opts)?;
    let mut bc = db_b.connect()?;
    // Streaming projection (`ORDER BY id` forces `QueryStream` rather than `Encoded`):
    // 600 KiB input row + 600 KiB projected output exceeds 1 MiB statement limit.
    assert_eq!(
        collect_rows(
            &mut bc,
            "SELECT payload || $1 FROM big_row ORDER BY id",
            &[ValueRef::Bytea(&[])]
        )
        .unwrap_err()
        .kind(),
        ErrorKind::ResourceLimit
    );
    // Encoded `query_optional` projecting three 400+ KiB copies exceeds 1 MiB before cloning.
    assert_eq!(
        bc.query_optional(
            "SELECT payload, payload, payload FROM big_row WHERE id = 1",
            &[]
        )
        .unwrap_err()
        .kind(),
        ErrorKind::ResourceLimit
    );
    // Projecting only the integer ID fits comfortably within 1 MiB.
    assert_eq!(
        bc.query_optional("SELECT id FROM big_row WHERE id = 1", &[])?
            .unwrap()
            .values(),
        &[Value::Integer(1)]
    );
    drop(bc);
    db_b.close()?;

    // 3. MQ-0120: Referencing column 63 on a 65-column table does not alias column 64.
    let wide_path = dir.path().join("wide65");
    {
        let db_w = Database::create_new(&wide_path, DatabaseOptions::default())?;
        let mut wc = db_w.connect()?;
        let mut cols: Vec<String> = (1..=63).map(|i| format!("c{i} INTEGER NOT NULL")).collect();
        cols.push("c64 BYTEA NOT NULL".to_string());
        wc.execute(
            format!(
                "CREATE TABLE wide65 (id INTEGER PRIMARY KEY, {})",
                cols.join(", ")
            )
            .as_str(),
            &[],
        )?;
        let vals: Vec<String> = (1..=63).map(|i| i.to_string()).collect();
        let blob_64k = vec![0x5Au8; 64_000];
        wc.execute(
            format!("INSERT INTO wide65 VALUES (1, {}, $1)", vals.join(", ")).as_str(),
            &[ValueRef::Bytea(&blob_64k)],
        )?;
        // Also verify BYTEA with embedded NUL round-trips cleanly (MQ-0115 preserve BYTEA NUL).
        wc.execute(
            format!("INSERT INTO wide65 VALUES (2, {}, $1)", vals.join(", ")).as_str(),
            &[ValueRef::Bytea(b"x\0y")],
        )?;
        drop(wc);
        db_w.close()?;
    }
    let mut wide_opts = DatabaseOptions::default();
    wide_opts.statement_memory_limit = 65_536;
    let db_w = Database::open(&wide_path, wide_opts)?;
    let mut wc = db_w.connect()?;
    assert_eq!(
        collect_rows(&mut wc, "SELECT c63 FROM wide65 WHERE id = 1", &[])?,
        vec![vec![Value::Integer(63)]]
    );
    assert_eq!(
        collect_rows(
            &mut wc,
            "SELECT c63 FROM wide65 WHERE id >= 1 AND id <= 1",
            &[]
        )?,
        vec![vec![Value::Integer(63)]]
    );
    // Selecting c64 (64,000 B + 2,080 B > 65,536 B) exceeds the 64 KiB budget,
    // proving c63 succeeded only because bit 63 no longer aliases column 64.
    assert_eq!(
        collect_rows(
            &mut wc,
            "SELECT c64 FROM wide65 WHERE id >= 1 AND id <= 1",
            &[]
        )
        .unwrap_err()
        .kind(),
        ErrorKind::ResourceLimit
    );
    drop(wc);
    db_w.close()?;

    // Under a 160 KiB budget, fixed-column `UPDATE ... SET c63 = c63 + 36` fits
    // (64,260 B raw + 2,080 B row_vals + 64,260 B patched = 130,600 B <= 163,840 B)
    // only because `c64` (another 64,000 B -> 194,600 B) is not decoded.
    let mut wide_upd_opts = DatabaseOptions::default();
    wide_upd_opts.statement_memory_limit = 160 * 1024;
    let db_w = Database::open(&wide_path, wide_upd_opts)?;
    let mut wc = db_w.connect()?;
    wc.execute("UPDATE wide65 SET c63 = c63 + 36 WHERE id = 1", &[])?;
    assert_eq!(
        wc.query_optional("SELECT c63 FROM wide65 WHERE id = 1", &[])?
            .unwrap()
            .values(),
        &[Value::Integer(99)]
    );
    assert_eq!(
        wc.query_optional("SELECT c64 FROM wide65 WHERE id = 2", &[])?
            .unwrap()
            .values(),
        &[Value::Bytea(b"x\0y".to_vec())]
    );
    drop(wc);
    db_w.close()?;

    // 4. MQ-0117: `CatalogCache` charges descriptor bytes into `logical_cache_bytes` and bounds retention.
    let mut cat_opts = DatabaseOptions::default();
    cat_opts.cache_size = 2 * 1024 * 1024; // CatalogCache limit = clamp(64 KiB, 64 KiB..32 MiB) = 64 KiB
    let db_cat = Database::create_new(&dir.path().join("cat"), cat_opts)?;
    let mut cc = db_cat.connect()?;
    let big_default = "d".repeat(20 * 1024);
    for i in 0..8 {
        cc.execute(
            format!(
                "CREATE TABLE cat_{i} (id INTEGER PRIMARY KEY, s TEXT DEFAULT '{big_default}')"
            )
            .as_str(),
            &[],
        )?;
    }
    let baseline = db_cat.storage_stats()?.logical_cache_bytes;
    for i in 0..8 {
        assert!(
            cc.query_optional(format!("SELECT id FROM cat_{i} WHERE id = 1").as_str(), &[],)?
                .is_none()
        );
    }
    let cat_delta = db_cat
        .storage_stats()?
        .logical_cache_bytes
        .saturating_sub(baseline);
    assert!(
        cat_delta > 0 && cat_delta <= 64 * 1024,
        "cat_delta={cat_delta}"
    );
    drop(cc);
    db_cat.close()?;

    // 5. In-place fixed-column primary-point UPDATE across >= 9 nullable columns
    // (2-byte NULL bitmap) toggles NULL <-> non-NULL accurately.
    let db_nulls =
        Database::create_new(&dir.path().join("null_patch"), DatabaseOptions::default())?;
    let mut nc = db_nulls.connect()?;
    nc.execute(
        "CREATE TABLE wide_nulls (
            id INTEGER PRIMARY KEY,
            c0 BOOLEAN, c1 INTEGER, c2 BIGINT, c3 BOOLEAN, c4 INTEGER,
            c5 BIGINT, c6 BOOLEAN, c7 INTEGER, c8 BIGINT, c9 INTEGER,
            note TEXT
        )",
        &[],
    )?;
    nc.execute(
        "INSERT INTO wide_nulls VALUES (1, TRUE, 10, 100, NULL, NULL, 500, FALSE, NULL, 800, NULL, 'keep')",
        &[],
    )?;
    nc.execute(
        "UPDATE wide_nulls SET c0 = NULL, c3 = FALSE, c7 = 77, c8 = NULL, c9 = 99 WHERE id = 1",
        &[],
    )?;
    assert_eq!(
        nc.query_optional(
            "SELECT c0, c1, c3, c7, c8, c9, note FROM wide_nulls WHERE id = 1",
            &[],
        )?
        .unwrap()
        .values(),
        &[
            Value::Null,
            Value::Integer(10),
            Value::Boolean(false),
            Value::Integer(77),
            Value::Null,
            Value::Integer(99),
            Value::Text("keep".into()),
        ]
    );
    assert_eq!(db_nulls.check_integrity()?.rows, 1);
    drop(nc);
    db_nulls.close()?;

    // 6. Nullable index interval upper bound (`prefix ++ [0x01]`) skips trailing NULL entries
    // in both ascending and descending index scans.
    let db_nb = Database::create_new(&dir.path().join("null_bound"), DatabaseOptions::default())?;
    let mut nbc = db_nb.connect()?;
    nbc.execute("CREATE TABLE nb (id INTEGER PRIMARY KEY, k INTEGER)", &[])?;
    nbc.execute("CREATE INDEX idx_nb_k ON nb(k)", &[])?;
    nbc.with_transaction(Mode::ReadWrite, |tx| {
        tx.execute("INSERT INTO nb VALUES (1, 10), (2, 20)", &[])?;
        let ins = tx.prepare("INSERT INTO nb VALUES ($1, NULL)")?;
        for id in 3..=102 {
            tx.execute(&ins, &[ValueRef::Integer(id)])?;
        }
        Ok(())
    })?;
    {
        let mut asc = nbc.query("SELECT id FROM nb WHERE k > 15 ORDER BY k ASC", &[])?;
        assert_eq!(asc.next_row()?.unwrap().get(0), Some(ValueRef::Integer(2)));
        assert!(asc.next_row()?.is_none());
        assert_eq!(asc.stats().index_visits, 1);
    }
    {
        let mut desc = nbc.query("SELECT id FROM nb WHERE k >= 10 ORDER BY k DESC", &[])?;
        assert_eq!(desc.next_row()?.unwrap().get(0), Some(ValueRef::Integer(2)));
        assert_eq!(desc.next_row()?.unwrap().get(0), Some(ValueRef::Integer(1)));
        assert!(desc.next_row()?.is_none());
        assert_eq!(desc.stats().index_visits, 2);
    }
    drop(nbc);
    db_nb.close()?;

    Ok(())
}

#[test]
fn fixed_point_update_evaluates_all_assignments_before_not_null_check() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), DatabaseOptions::default())?;
    let mut c = db.connect()?;
    c.execute(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER NOT NULL, b INTEGER)",
        &[],
    )?;
    c.execute("INSERT INTO t VALUES (1, 1, 1)", &[])?;
    assert_eq!(
        c.execute("UPDATE t SET a = NULL, b = 1 / 0 WHERE id = 1", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::DivisionByZero
    );
    assert_eq!(
        c.execute("UPDATE t SET a = NULL, b = 2 WHERE id = 1", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::NotNullViolation
    );
    assert_eq!(
        c.query_optional("SELECT a, b FROM t WHERE id = 1", &[])?
            .unwrap()
            .values(),
        &[Value::Integer(1), Value::Integer(1)]
    );
    Ok(())
}
