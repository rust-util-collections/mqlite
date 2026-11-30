//! Bounded execution must preserve statement and transaction boundaries.

use mqlite::{Database, ErrorKind, Mode, Result, ValueRef};

#[test]
fn sort_group_and_mutation_target_limits_fail_without_partial_results_or_writes() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let mut options = mqlite::DatabaseOptions::default();
    options.statement_memory_limit = 1024;
    let db = Database::create_new(&dir.path().join("db"), options)?;
    let mut connection = db.connect()?;
    connection.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, score INTEGER, note TEXT)",
        &[],
    )?;
    let insert = connection.prepare("INSERT INTO t VALUES($1,$1,$2)")?;
    connection.with_transaction(Mode::ReadWrite, |tx| {
        for id in 1..=64 {
            tx.execute(
                &insert,
                &[ValueRef::Integer(id), ValueRef::Text("bounded row")],
            )?;
        }
        Ok(())
    })?;
    {
        let mut top = connection.query("SELECT id,note FROM t ORDER BY score DESC LIMIT 3", &[])?;
        for id in [64, 63, 62] {
            assert_eq!(top.next()?.unwrap().get(0), Some(ValueRef::Integer(id)));
        }
        assert!(top.next()?.is_none());
    }
    for sql in [
        "SELECT id,note FROM t ORDER BY score DESC LIMIT 10",
        "SELECT score,COUNT(*) FROM t GROUP BY score",
    ] {
        assert_eq!(
            connection.query(sql, &[]).err().unwrap().kind(),
            ErrorKind::ResourceLimit
        );
        assert_eq!(db.stats().active_readers, 0);
    }
    let mut reader = connection.transaction(Mode::ReadOnly)?;
    reader.execute("SAVEPOINT before_sort", &[])?;
    assert_eq!(
        reader
            .query("SELECT id FROM t ORDER BY score", &[])
            .err()
            .unwrap()
            .kind(),
        ErrorKind::ResourceLimit
    );
    assert_eq!(
        reader
            .query_optional("SELECT COUNT(*) FROM t", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::FailedTransaction
    );
    reader.execute("ROLLBACK TO before_sort", &[])?;
    assert_eq!(
        reader
            .query_optional("SELECT COUNT(*) FROM t", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::BigInt(64))
    );
    reader.commit()?;

    assert_eq!(
        connection
            .execute("UPDATE t SET score=score+1 WHERE id>0", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::ResourceLimit
    );
    assert_eq!(
        connection
            .query_optional("SELECT SUM(score) FROM t", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::BigInt(2080))
    );
    let mut writer = connection.transaction(Mode::ReadWrite)?;
    writer.execute("UPDATE t SET score=100 WHERE id=1", &[])?;
    writer.execute("SAVEPOINT before_bulk", &[])?;
    assert_eq!(
        writer
            .execute("DELETE FROM t WHERE id>0", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::ResourceLimit
    );
    writer.execute("ROLLBACK TO before_bulk", &[])?;
    assert_eq!(
        writer
            .query_optional("SELECT COUNT(*) FROM t", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::BigInt(64))
    );
    assert_eq!(
        writer
            .query_optional("SELECT SUM(score) FROM t", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::BigInt(2179))
    );
    writer.commit()?;
    assert_eq!(db.check_integrity()?.rows, 64);
    Ok(())
}

#[test]
fn grouped_output_keeps_key_and_totals_under_a_small_budget() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = mqlite::DatabaseOptions::default();
    opts.statement_memory_limit = 16 * 1024;
    let db = Database::create_new(&dir.path().join("groups"), opts)?;
    let mut c = db.connect()?;
    c.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER, note TEXT)",
        &[],
    )?;
    let insert = c.prepare("INSERT INTO t VALUES($1,$2,$3)")?;
    let text = "w".repeat(4096);
    c.with_transaction(Mode::ReadWrite, |tx| {
        for id in 0..64 {
            tx.execute(
                &insert,
                &[
                    ValueRef::Integer(id),
                    ValueRef::Integer(id % 8),
                    ValueRef::Text(&text),
                ],
            )?;
        }
        Ok(())
    })?;
    for indexed in [false, true] {
        if indexed {
            c.execute("CREATE INDEX by_k ON t(k)", &[])?;
        }
        let mut rows = c.query(
            "SELECT (k+1)*2, COUNT(*) FROM t GROUP BY k+1 HAVING k+1>2 ORDER BY k+1 DESC",
            &[],
        )?;
        for n in (3..=8).rev() {
            let row = rows.next()?.unwrap();
            assert_eq!(row.get(0), Some(ValueRef::Integer(n * 2)));
            assert_eq!(row.get(1), Some(ValueRef::BigInt(8)));
        }
        assert!(rows.next()?.is_none());
        let stats = rows.stats();
        assert_eq!(
            (stats.index_visits, stats.row_visits),
            if indexed { (64, 0) } else { (0, 64) }
        );
    }
    // An aggregate argument that needs the base row cannot use this covering index.
    let row = c.query_optional("SELECT COUNT(note) FROM t", &[])?.unwrap();
    assert_eq!(row.get(0), Some(ValueRef::BigInt(64)));
    Ok(())
}

#[test]
fn oversized_index_key_leaves_the_database_available_for_a_later_write() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut connection = db.connect()?;
    connection.execute("CREATE TABLE docs(id BIGINT PRIMARY KEY, label TEXT)", &[])?;
    connection.execute("CREATE INDEX labels ON docs(label)", &[])?;
    let insert = connection.prepare("INSERT INTO docs VALUES($1,$2)")?;
    // The value fits a row. Its secondary index key also needs the object
    // identifier, type framing and primary-key suffix.
    let large = "x".repeat(mmdb::MAX_USER_KEY_SIZE);
    let error = connection
        .execute(&insert, &[ValueRef::BigInt(1), ValueRef::Text(&large)])
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ResourceLimit);
    connection.execute(&insert, &[ValueRef::BigInt(2), ValueRef::Text("ok")])?;
    let report = db.check_integrity()?;
    assert_eq!((report.rows, report.index_entries), (1, 1));
    Ok(())
}

#[test]
fn fast_paths_and_streaming_params_enforce_statement_memory_limit() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    {
        let setup_db = Database::create_new(&path, Default::default())?;
        let mut setup = setup_db.connect()?;
        setup.execute(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, u TEXT UNIQUE, k TEXT, n INTEGER)",
            &[],
        )?;
        setup.execute("CREATE INDEX idx_k ON t(k)", &[])?;
        let big = "w".repeat(4_096);
        setup.execute(
            "INSERT INTO t VALUES (1, $1, $1, 10), (2, 'small', 'small', 20)",
            &[ValueRef::Text(&big)],
        )?;
        drop(setup);
        setup_db.close()?;
    }

    let mut tight = mqlite::DatabaseOptions::default();
    tight.statement_memory_limit = 1_024;
    let db = Database::open(&path, tight)?;
    let mut conn = db.connect()?;
    let big = "w".repeat(4_096);

    // Covered unique lookup and covered index range scan over an oversized key.
    assert_eq!(
        conn.query_optional("SELECT id FROM t WHERE u = $1", &[ValueRef::Text(&big)])
            .unwrap_err()
            .kind(),
        ErrorKind::ResourceLimit
    );
    assert_eq!(
        conn.query("SELECT id FROM t WHERE k >= 'w' LIMIT 1", &[])
            .err()
            .unwrap()
            .kind(),
        ErrorKind::ResourceLimit
    );

    // short_range and single_point must enforce row_size before residual predicate / OFFSET.
    assert_eq!(
        conn.query("SELECT id FROM t WHERE n = 999 LIMIT 2", &[])
            .err()
            .unwrap()
            .kind(),
        ErrorKind::ResourceLimit
    );
    assert_eq!(
        conn.query("SELECT id FROM t LIMIT 1 OFFSET 1", &[])
            .err()
            .unwrap()
            .kind(),
        ErrorKind::ResourceLimit
    );
    assert_eq!(
        conn.query_optional("SELECT id FROM t WHERE id = 1 AND n = 999", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::ResourceLimit
    );

    // modify_rows point and scan paths must enforce row_size before residual predicates.
    assert_eq!(
        conn.execute("UPDATE t SET n = 1 WHERE id = 1 AND n = 999", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::ResourceLimit
    );
    assert_eq!(
        conn.execute("DELETE FROM t WHERE n = 999", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::ResourceLimit
    );

    // QueryStream::new and StreamAggCursor::new must reject oversized params before cloning.
    assert_eq!(
        conn.query("SELECT $1::TEXT FROM t", &[ValueRef::Text(&big)])
            .err()
            .unwrap()
            .kind(),
        ErrorKind::ResourceLimit
    );
    assert_eq!(
        conn.query(
            "SELECT k, COUNT($1::TEXT) FROM t WHERE id = 2 GROUP BY k",
            &[ValueRef::Text(&big)],
        )
        .err()
        .unwrap()
        .kind(),
        ErrorKind::ResourceLimit
    );

    // Administrative integrity verification decodes oversized rows under a tight statement_memory_limit.
    assert_eq!(db.check_integrity()?.rows, 2);
    Ok(())
}

#[test]
fn mutations_budget_encoded_rows_and_returning_with_live_values() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let mut options = mqlite::DatabaseOptions::default();
    options.statement_memory_limit = 4096;
    let db = Database::create_new(&dir.path().join("db"), options)?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, body TEXT)", &[])?;
    let wide = "w".repeat(2600);
    assert_eq!(
        c.execute("INSERT INTO t VALUES (1, $1)", &[ValueRef::Text(&wide)])
            .unwrap_err()
            .kind(),
        ErrorKind::ResourceLimit
    );
    c.execute("INSERT INTO t VALUES (1, 'before')", &[])?;
    assert_eq!(
        c.execute(
            "UPDATE t SET body=$1 WHERE id >= 1",
            &[ValueRef::Text(&wide)]
        )
        .unwrap_err()
        .kind(),
        ErrorKind::ResourceLimit
    );
    // Three projected copies fit on their own. The new row is still live.
    let medium = "m".repeat(1200);
    let updating = "UPDATE t SET body=$1 WHERE id >= 1 RETURNING body,body,body";
    assert_eq!(
        c.query(updating, &[ValueRef::Text(&medium)])
            .err()
            .unwrap()
            .kind(),
        ErrorKind::ResourceLimit
    );
    assert_eq!(
        c.query_optional("SELECT body FROM t WHERE id=1", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::Text("before"))
    );
    // Exceeding the output budget stops evaluation before the next expression.
    assert_eq!(
        c.query(
            "UPDATE t SET body=$1 WHERE id >= 1 RETURNING body,body,body,1/0",
            &[ValueRef::Text(&medium)]
        )
        .err()
        .unwrap()
        .kind(),
        ErrorKind::ResourceLimit
    );
    let small = "s".repeat(600);
    {
        let mut output = c.query(updating, &[ValueRef::Text(&small)])?;
        assert_eq!(output.next()?.unwrap().get(2), Some(ValueRef::Text(&small)));
        assert!(output.next()?.is_none());
    }

    // The first projected row remains buffered as the second row is encoded.
    let body = "b".repeat(1650);
    let returned = "r".repeat(900);
    assert_eq!(
        c.query(
            "INSERT INTO t VALUES (2, 'ok'), (3, $1) RETURNING $2::TEXT",
            &[ValueRef::Text(&body), ValueRef::Text(&returned)]
        )
        .err()
        .unwrap()
        .kind(),
        ErrorKind::ResourceLimit
    );
    assert_eq!(db.check_integrity()?.rows, 1);
    Ok(())
}

#[test]
fn point_query_optional_budgets_duplicate_projections_before_decoding() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let mut options = mqlite::DatabaseOptions::default();
    options.statement_memory_limit = 4096;
    let db = Database::create_new(&dir.path().join("db"), options)?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, body TEXT)", &[])?;
    let body = "x".repeat(1500);
    c.execute("INSERT INTO t VALUES (1, $1)", &[ValueRef::Text(&body)])?;
    assert_eq!(
        c.query_optional("SELECT body FROM t WHERE id = 1", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::Text(&body))
    );
    // Duplicate column projections must be rejected by prospective budget before cloning.
    assert_eq!(
        c.query_optional("SELECT body, body, body FROM t WHERE id = 1", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::ResourceLimit
    );
    // OFFSET > 0 skips owned allocation when the base row itself fits the budget.
    assert!(
        c.query_optional("SELECT body, body, body FROM t WHERE id = 1 OFFSET 1", &[])?
            .is_none()
    );
    Ok(())
}

#[test]
fn streaming_index_residual_clears_previous_base_row_before_next_probe() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    // Row 1's projection keeps input + output live (~7 KiB <= 8 KiB). Row 2's
    // index key (~5.5 KiB) fits alone, but exceeds 8 KiB if row 1's base payload leaks.
    let note1 = "n".repeat(3500);
    let key2 = format!("b{}", "k".repeat(5500));
    {
        let db = Database::create_new(&path, Default::default())?;
        let mut c = db.connect()?;
        c.execute(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, k TEXT, note TEXT)",
            &[],
        )?;
        c.execute("CREATE INDEX by_k ON t (k)", &[])?;
        c.execute(
            "INSERT INTO t VALUES (1, 'a', $1), (2, $2, 'x')",
            &[ValueRef::Text(&note1), ValueRef::Text(&key2)],
        )?;
        drop(c);
        db.close()?;
    }
    let mut options = mqlite::DatabaseOptions::default();
    options.statement_memory_limit = 8192;
    let db = Database::open(&path, options)?;
    let mut c = db.connect()?;
    let plan = c
        .query_optional(
            "EXPLAIN SELECT id, note FROM t WHERE k >= 'a' AND id % 2 = 1",
            &[],
        )?
        .unwrap();
    assert!(matches!(
        plan.get(0),
        Some(ValueRef::Text(text)) if text.contains("ResidualFilter[index_before_fetch_if_read_only]")
    ));
    let mut rows = c.query("SELECT id, note FROM t WHERE k >= 'a' AND id % 2 = 1", &[])?;
    let first = rows.next()?.unwrap().to_owned();
    assert_eq!(first.get(0), Some(ValueRef::Integer(1)));
    assert_eq!(first.get(1), Some(ValueRef::Text(&note1)));
    assert!(rows.next()?.is_none());
    Ok(())
}

#[test]
fn top_n_evictions_do_not_leak_spare_capacity_into_retained_budget() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let mut options = mqlite::DatabaseOptions::default();
    options.statement_memory_limit = 2048;
    let db = Database::create_new(&dir.path().join("db"), options)?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, ord INTEGER)", &[])?;
    let insert = c.prepare("INSERT INTO t VALUES ($1, $2)")?;
    c.with_transaction(mqlite::Mode::ReadWrite, |tx| {
        for id in 1..=300i32 {
            tx.execute(
                &insert,
                &[ValueRef::Integer(id), ValueRef::Integer(300 - id)],
            )?;
        }
        Ok(())
    })?;
    // Escaped string literals carry spare String capacity before cloning; 300 evictions
    // must keep retained heap accounting flat under a 2 KiB statement budget.
    let row = c
        .query_optional(
            "SELECT 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa''b', id FROM t ORDER BY ord LIMIT 1",
            &[],
        )?
        .unwrap();
    assert_eq!(
        row.get(0),
        Some(ValueRef::Text("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'b"))
    );
    assert_eq!(row.get(1), Some(ValueRef::Integer(300)));
    Ok(())
}
