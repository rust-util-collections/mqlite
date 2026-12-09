//! Bounded execution must preserve statement and transaction boundaries.

use mqlite::{Database, ErrorKind, Mode, Result, Value, ValueRef};

/// Assert that a statement is rejected by the statement memory budget. A build
/// without the accounting under test returns a row; report it instead of
/// unwrapping the missing error. Streaming plans can surface the rejection on
/// the first pull rather than while opening the cursor.
fn expect_resource_limit(
    connection: &mut mqlite::Connection,
    sql: &str,
    context: &str,
) -> Result<()> {
    expect_param_resource_limit(connection, sql, &[], context)
}

/// Parameterized variant of [`expect_resource_limit`].
fn expect_param_resource_limit(
    connection: &mut mqlite::Connection,
    sql: &str,
    params: &[ValueRef<'_>],
    context: &str,
) -> Result<()> {
    let mut rows = match connection.query(sql, params) {
        Ok(rows) => rows,
        Err(error) => {
            assert_eq!(error.kind(), ErrorKind::ResourceLimit, "{context}");
            assert_eq!(error.sqlstate(), Some("54000"), "{context}");
            return Ok(());
        }
    };
    match rows.next_row() {
        Err(error) => {
            assert_eq!(error.kind(), ErrorKind::ResourceLimit, "{context}");
            assert_eq!(error.sqlstate(), Some("54000"), "{context}");
            Ok(())
        }
        Ok(returned) => {
            panic!(
                "{context}: expected ResourceLimit, query returned {:?}",
                returned.map(|row| row.to_owned())
            );
        }
    }
}

/// DML variant of [`expect_param_resource_limit`].
fn expect_execute_param_resource_limit(
    connection: &mut mqlite::Connection,
    sql: &str,
    params: &[ValueRef<'_>],
    context: &str,
) -> Result<()> {
    match connection.execute(sql, params) {
        Ok(affected) => panic!("{context}: expected ResourceLimit, affected {affected}"),
        Err(error) => {
            assert_eq!(error.kind(), ErrorKind::ResourceLimit, "{context}");
            assert_eq!(error.sqlstate(), Some("54000"), "{context}");
            Ok(())
        }
    }
}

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
            assert_eq!(top.next_row()?.unwrap().get(0), Some(ValueRef::Integer(id)));
        }
        assert!(top.next_row()?.is_none());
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
            let row = rows.next_row()?.unwrap();
            assert_eq!(row.get(0), Some(ValueRef::Integer(n * 2)));
            assert_eq!(row.get(1), Some(ValueRef::BigInt(8)));
        }
        assert!(rows.next_row()?.is_none());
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
fn hash_aggregation_charges_live_input_rows_and_temporary_group_keys() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let payload = "w".repeat(4_096);
    let query = "SELECT k || '', k || '' FROM t GROUP BY k || ''";
    // The count-only projection keeps the output row small, so the tight caps
    // below observe the aggregation accounting instead of the output charge.
    let count_query = "SELECT COUNT(*) FROM t GROUP BY k || ''";
    {
        let db = Database::create_new(&path, mqlite::DatabaseOptions::default())?;
        let mut c = db.connect()?;
        c.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, k TEXT)", &[])?;
        c.execute(
            "INSERT INTO t VALUES (1, $1), (2, $1)",
            &[ValueRef::Text(&payload)],
        )?;
        drop(c);
        db.close()?;
    }

    // MQ-0142: the input row, the temporary grouping key and the retained group
    // state are concurrently live. At 6 KiB the expression-keyed hash aggregate
    // must reject the row instead of admitting roughly 12 KiB. The small count
    // projection also rejects here; a baseline that only charges the temporary
    // key on the new-group path returns `BigInt(2)`.
    let mut tight = mqlite::DatabaseOptions::default();
    tight.statement_memory_limit = 6 * 1024;
    let db = Database::open(&path, tight)?;
    let mut c = db.connect()?;
    let error = c.query(query, &[]).err().unwrap();
    assert_eq!(error.kind(), ErrorKind::ResourceLimit);
    assert_eq!(error.sqlstate(), Some("54000"));
    expect_resource_limit(&mut c, count_query, "count aggregate at 6 KiB")?;
    // A single qualifying row isolates the new-group charge: the two-row
    // fixture would reject its second row through the existing-group check even
    // if the first group were admitted without its decoded row.
    expect_resource_limit(
        &mut c,
        "SELECT COUNT(*) FROM t WHERE id < 2 GROUP BY k || ''",
        "new-group row charge at 6 KiB",
    )?;
    drop(c);
    db.close()?;

    // The new-group peak (~8 KiB: retained key and state plus the decoded row)
    // fits here, but the repeated-key peak (~12 KiB: the same state plus the
    // temporary lookup key beside the decoded row) does not, so the rejection
    // isolates the existing-group charge.
    let mut between = mqlite::DatabaseOptions::default();
    between.statement_memory_limit = 10 * 1024;
    let db = Database::open(&path, between)?;
    let mut c = db.connect()?;
    expect_resource_limit(&mut c, count_query, "existing-group charge at 10 KiB")?;
    drop(c);
    db.close()?;

    // The shared key is a single retained group. Releasing the temporary lookup
    // key before projecting leaves room for the two owned output copies.
    let mut moderate = mqlite::DatabaseOptions::default();
    moderate.statement_memory_limit = 14 * 1024;
    let db = Database::open(&path, moderate)?;
    let mut c = db.connect()?;
    let mut rows = c.query(query, &[])?;
    let row = rows.next_row()?.unwrap();
    assert_eq!(row.get(0), Some(ValueRef::Text(&payload)));
    assert_eq!(row.get(1), Some(ValueRef::Text(&payload)));
    assert!(rows.next_row()?.is_none());
    drop(rows);
    // The existing-group charge still fits at the repeated-key peak, and the
    // small count projection returns the aggregated row.
    assert_eq!(
        c.query_optional(count_query, &[])?.unwrap().get(0),
        Some(ValueRef::BigInt(2))
    );
    drop(c);
    db.close()?;

    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 64 * 1024;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    let row = c.query_optional(query, &[])?.unwrap();
    assert_eq!(row.get(0), Some(ValueRef::Text(&payload)));
    assert_eq!(row.get(1), Some(ValueRef::Text(&payload)));
    assert_eq!(
        c.query_optional(count_query, &[])?.unwrap().get(0),
        Some(ValueRef::BigInt(2))
    );
    drop(c);
    db.close()?;
    Ok(())
}

#[test]
fn hash_aggregation_retires_projected_group_charges() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let left = "a".repeat(3 * 1024);
    let right = "b".repeat(3 * 1024);
    {
        let db = Database::create_new(&path, mqlite::DatabaseOptions::default())?;
        let mut c = db.connect()?;
        c.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, k TEXT)", &[])?;
        c.execute(
            "INSERT INTO t VALUES (1, $1), (2, $2)",
            &[ValueRef::Text(&left), ValueRef::Text(&right)],
        )?;
        drop(c);
        db.close()?;
    }

    let query = "SELECT k || '' FROM t GROUP BY k || ''";
    let mut options = mqlite::DatabaseOptions::default();
    options.statement_memory_limit = 10 * 1024;
    let db = Database::open(&path, options)?;
    let mut c = db.connect()?;
    let explain = format!("EXPLAIN {query}");
    let plan = c.query_optional(explain.as_str(), &[])?.unwrap();
    match plan.get(0) {
        Some(ValueRef::Text(text)) => assert!(
            text.contains("Aggregate") && !text.contains("StreamAggregate"),
            "expected a hash aggregate, got: {text}"
        ),
        other => panic!("unexpected EXPLAIN value: {other:?}"),
    }
    // MQ-0150: both 3 KiB groups fit beside the buffered output once the
    // first group's key and state are retired as it is dropped. Charging every
    // group until the end of the projection loop rejects the second group even
    // though its predecessor is gone.
    let mut rows = c.query(query, &[])?;
    let mut keys = Vec::new();
    while let Some(row) = rows.next_row()? {
        match row.get(0) {
            Some(ValueRef::Text(text)) => keys.push(text.to_owned()),
            other => panic!("unexpected group key: {other:?}"),
        }
    }
    keys.sort_unstable();
    assert_eq!(keys, vec![left, right]);
    drop(rows);
    drop(c);
    db.close()?;
    Ok(())
}

#[test]
fn hash_join_charges_the_retained_probe_key_through_projection() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let key = "j".repeat(4 * 1024);
    {
        let db = Database::create_new(&path, mqlite::DatabaseOptions::default())?;
        let mut c = db.connect()?;
        c.execute("CREATE TABLE l (id INTEGER PRIMARY KEY, k TEXT)", &[])?;
        c.execute("CREATE TABLE r (id INTEGER PRIMARY KEY, k TEXT)", &[])?;
        c.execute("INSERT INTO l VALUES (1, $1)", &[ValueRef::Text(&key)])?;
        c.execute("INSERT INTO r VALUES (1, $1)", &[ValueRef::Text(&key)])?;
        drop(c);
        db.close()?;
    }

    let query = "SELECT l.k, l.k FROM l JOIN r ON l.k = r.k";
    let mut tight = mqlite::DatabaseOptions::default();
    tight.statement_memory_limit = 26 * 1024;
    let db = Database::open(&path, tight)?;
    let mut c = db.connect()?;
    let explain = format!("EXPLAIN {query}");
    let plan = c.query_optional(explain.as_str(), &[])?.unwrap();
    match plan.get(0) {
        Some(ValueRef::Text(text)) => assert!(
            text.contains("HashJoin"),
            "expected a hash join, got: {text}"
        ),
        other => panic!("unexpected EXPLAIN value: {other:?}"),
    }
    // MQ-0151: the probe key is retained while the matched row is projected.
    // At 26 KiB the joined row, hash table, probe key and two copied 4 KiB
    // projection values exceed the budget, so the row must be rejected.
    expect_resource_limit(&mut c, query, "join probe key at 26 KiB")?;
    drop(c);
    db.close()?;

    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 32 * 1024;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    let mut rows = c.query(query, &[])?;
    let row = rows.next_row()?.unwrap().to_owned();
    assert_eq!(row.get(0), Some(ValueRef::Text(&key)));
    assert_eq!(row.get(1), Some(ValueRef::Text(&key)));
    assert!(rows.next_row()?.is_none());
    drop(rows);
    drop(c);
    db.close()?;
    Ok(())
}

#[test]
fn full_sort_charges_the_decoded_input_row_beside_buffered_output() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let payload = "s".repeat(4_096);
    {
        let db = Database::create_new(&path, mqlite::DatabaseOptions::default())?;
        let mut c = db.connect()?;
        c.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, k TEXT)", &[])?;
        c.execute("INSERT INTO t VALUES (1, $1)", &[ValueRef::Text(&payload)])?;
        drop(c);
        db.close()?;
    }

    // MQ-0145: the decoded input row coexists with the buffered output row and
    // its sort key. At 6 KiB the full sort must reject the row.
    let mut tight = mqlite::DatabaseOptions::default();
    tight.statement_memory_limit = 6 * 1024;
    let db = Database::open(&path, tight)?;
    let mut c = db.connect()?;
    let error = c
        .query("SELECT k FROM t ORDER BY id + 0", &[])
        .err()
        .unwrap();
    assert_eq!(error.kind(), ErrorKind::ResourceLimit);
    assert_eq!(error.sqlstate(), Some("54000"));
    drop(c);
    db.close()?;

    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 64 * 1024;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    let row = c
        .query_optional("SELECT k FROM t ORDER BY id + 0", &[])?
        .unwrap();
    assert_eq!(row.get(0), Some(ValueRef::Text(&payload)));
    drop(c);
    db.close()?;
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
        assert_eq!(
            output.next_row()?.unwrap().get(2),
            Some(ValueRef::Text(&small))
        );
        assert!(output.next_row()?.is_none());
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
    options.statement_memory_limit = 12_000;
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
    let first = rows.next_row()?.unwrap().to_owned();
    assert_eq!(first.get(0), Some(ValueRef::Integer(1)));
    assert_eq!(first.get(1), Some(ValueRef::Text(&note1)));
    assert!(rows.next_row()?.is_none());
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

#[test]
fn streaming_group_sort_charges_the_live_boundary_row() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let wide_key = "a".repeat(3 * 1024);
    let wide_value = "v".repeat(6 * 1024);
    {
        let db = Database::create_new(&path, mqlite::DatabaseOptions::default())?;
        let mut c = db.connect()?;
        c.execute("CREATE TABLE t (k TEXT PRIMARY KEY, v TEXT)", &[])?;
        c.execute(
            "INSERT INTO t VALUES ($1, NULL), ('b', $2)",
            &[ValueRef::Text(&wide_key), ValueRef::Text(&wide_value)],
        )?;
        drop(c);
        db.close()?;
    }

    let query = "SELECT k, k, COUNT(v) FROM t GROUP BY k ORDER BY COUNT(v)";
    let mut tight = mqlite::DatabaseOptions::default();
    tight.statement_memory_limit = 10 * 1024;
    let db = Database::open(&path, tight)?;
    let mut c = db.connect()?;
    let explain = format!("EXPLAIN {query}");
    let plan = c.query_optional(explain.as_str(), &[])?.unwrap();
    match plan.get(0) {
        Some(ValueRef::Text(text)) => {
            assert!(
                text.contains("StreamAggregate"),
                "expected streaming aggregation, got: {text}"
            );
            assert!(
                text.contains("Sort"),
                "expected a post-aggregate sort, got: {text}"
            );
        }
        other => panic!("unexpected EXPLAIN value: {other:?}"),
    }
    // MQ-0147: emitting the first group projects both copies of its 3 KiB key
    // while the decoded boundary row (holding the second row's 6 KiB value),
    // the next group state and any join hashes stay live. Charging the next
    // group and hashes alone admits the query.
    expect_resource_limit(&mut c, query, "streaming group emit at 10 KiB")?;
    drop(c);
    db.close()?;

    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 32 * 1024;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    let mut rows = c.query(query, &[])?;
    let first = rows.next_row()?.unwrap().to_owned();
    assert_eq!(first.get(0), Some(ValueRef::Text(&wide_key)));
    assert_eq!(first.get(1), Some(ValueRef::Text(&wide_key)));
    assert_eq!(first.get(2), Some(ValueRef::BigInt(0)));
    let second = rows.next_row()?.unwrap().to_owned();
    assert_eq!(second.get(0), Some(ValueRef::Text("b")));
    assert_eq!(second.get(1), Some(ValueRef::Text("b")));
    assert_eq!(second.get(2), Some(ValueRef::BigInt(1)));
    assert!(rows.next_row()?.is_none());
    drop(rows);
    drop(c);
    db.close()?;
    Ok(())
}

#[test]
fn top_n_releases_discarded_scratch_and_preserves_ranking() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let mut options = mqlite::DatabaseOptions::default();
    options.statement_memory_limit = 64 * 1024;
    let db = Database::create_new(&dir.path().join("db"), options)?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, k TEXT)", &[])?;
    let wide = |letter: char| letter.to_string().repeat(1024);
    let insert = c.prepare("INSERT INTO t VALUES ($1, $2)")?;
    c.with_transaction(mqlite::Mode::ReadWrite, |tx| {
        for (index, letter) in ['d', 'e', 'f', 'c', 'b', 'b', 'z'].into_iter().enumerate() {
            tx.execute(
                &insert,
                &[
                    ValueRef::Integer(index as i32 + 1),
                    ValueRef::Text(&wide(letter)),
                ],
            )?;
        }
        Ok(())
    })?;

    // MQ-0148: the bounded heap discards `f` and `z`, replaces with `c`, `b`
    // and `b`, and ranks the duplicate `b` keys in input order. Every candidate
    // builds a wide computed sort key and wide computed projection in scratch,
    // which must be released before the next pull and the final heap conversion.
    let mut rows = c.query("SELECT id, k || '' FROM t ORDER BY k || '' LIMIT 2", &[])?;
    let first = rows.next_row()?.unwrap().to_owned();
    assert_eq!(first.get(0), Some(ValueRef::Integer(5)));
    assert_eq!(first.get(1), Some(ValueRef::Text(&wide('b'))));
    let second = rows.next_row()?.unwrap().to_owned();
    assert_eq!(second.get(0), Some(ValueRef::Integer(6)));
    assert_eq!(second.get(1), Some(ValueRef::Text(&wide('b'))));
    assert!(rows.next_row()?.is_none());
    drop(rows);

    // The error row is discarded by the ranking, but its projection is still
    // evaluated before the heap decision.
    let error = c
        .query("SELECT 1 / (id - 3) FROM t ORDER BY k || '' LIMIT 1", &[])
        .err()
        .unwrap();
    assert_eq!(error.kind(), ErrorKind::DivisionByZero);
    assert_eq!(error.sqlstate(), Some("22012"));
    drop(c);
    db.close()?;
    Ok(())
}

#[test]
fn streaming_group_releases_rows_across_calls_and_at_eof() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let wide_value = "w".repeat(6 * 1024);
    {
        let db = Database::create_new(&path, mqlite::DatabaseOptions::default())?;
        let mut c = db.connect()?;
        c.execute(
            "CREATE TABLE t (k TEXT PRIMARY KEY, id INTEGER, v TEXT)",
            &[],
        )?;
        c.execute(
            "INSERT INTO t VALUES ('a', 1, 'x'), ('b', 2, $1)",
            &[ValueRef::Text(&wide_value)],
        )?;
        drop(c);
        db.close()?;
    }

    let mut options = mqlite::DatabaseOptions::default();
    options.statement_memory_limit = 32 * 1024;
    let plan = {
        let db = Database::open(&path, options.clone())?;
        let mut c = db.connect()?;
        let plan = c
            .query_optional("EXPLAIN SELECT k, COUNT(v) FROM t GROUP BY k", &[])?
            .unwrap();
        let plan = match plan.get(0) {
            Some(ValueRef::Text(text)) => text.to_owned(),
            other => panic!("unexpected EXPLAIN value: {other:?}"),
        };
        drop(c);
        db.close()?;
        plan
    };
    assert!(
        plan.contains("StreamAggregate") && !plan.contains("Sort"),
        "expected an ordered streaming aggregate, got: {plan}"
    );

    let db = Database::open(&path, options)?;
    let mut c = db.connect()?;
    // MQ-0149: each call releases the previously projected row before pulling,
    // and the boundary row of the final group is consumed before the pull that
    // clears the decoded row at EOF.
    let mut rows = c.query("SELECT k, COUNT(v) FROM t GROUP BY k", &[])?;
    let first = rows.next_row()?.unwrap().to_owned();
    assert_eq!(first.get(0), Some(ValueRef::Text("a")));
    assert_eq!(first.get(1), Some(ValueRef::BigInt(1)));
    let second = rows.next_row()?.unwrap().to_owned();
    assert_eq!(second.get(0), Some(ValueRef::Text("b")));
    assert_eq!(second.get(1), Some(ValueRef::BigInt(1)));
    assert!(rows.next_row()?.is_none());
    drop(rows);

    // LIMIT stops the streaming cursor before the next group is consumed.
    let mut limited = c.query("SELECT k, COUNT(v) FROM t GROUP BY k LIMIT 1", &[])?;
    let row = limited.next_row()?.unwrap().to_owned();
    assert_eq!(row.get(0), Some(ValueRef::Text("a")));
    assert!(limited.next_row()?.is_none());
    drop(limited);

    // The ungrouped projection stream releases its previous row across
    // consecutive calls the same way.
    let mut streamed = c.query("SELECT k, v FROM t", &[])?;
    let first = streamed.next_row()?.unwrap().to_owned();
    assert_eq!(first.get(0), Some(ValueRef::Text("a")));
    assert_eq!(first.get(1), Some(ValueRef::Text("x")));
    let second = streamed.next_row()?.unwrap().to_owned();
    assert_eq!(second.get(0), Some(ValueRef::Text("b")));
    assert_eq!(second.get(1), Some(ValueRef::Text(&wide_value)));
    assert!(streamed.next_row()?.is_none());
    drop(streamed);

    // A late aggregate-argument error surfaces on the second call, after the
    // first group was delivered.
    let mut failing = c.query("SELECT k, COUNT(id / (id - 2)) FROM t GROUP BY k", &[])?;
    let row = failing.next_row()?.unwrap().to_owned();
    assert_eq!(row.get(0), Some(ValueRef::Text("a")));
    let error = failing.next_row().unwrap_err();
    assert_eq!(error.kind(), ErrorKind::DivisionByZero);
    assert_eq!(error.sqlstate(), Some("22012"));
    drop(failing);
    drop(c);
    db.close()?;
    Ok(())
}

/// A one-column TEXT projection over a full scan. The first row passes the
/// residual and is returned; the second is rejected by the same predicate.
fn streamed_projection_fixture(
    path: &std::path::Path,
    returned: &str,
    rejected: &str,
) -> Result<()> {
    let db = Database::create_new(path, Default::default())?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, k TEXT)", &[])?;
    c.execute(
        "INSERT INTO t VALUES (1, $1), (2, $2)",
        &[ValueRef::Text(returned), ValueRef::Text(rejected)],
    )?;
    drop(c);
    db.close()
}

/// A group key with two short rows and a wide row that the residual rejects.
fn aggregate_fixture(path: &std::path::Path, rejected: &str) -> Result<()> {
    let db = Database::create_new(path, Default::default())?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, k TEXT)", &[])?;
    c.execute(
        "INSERT INTO t VALUES (1, 'ok'), (2, 'ok'), (3, $1)",
        &[ValueRef::Text(rejected)],
    )?;
    drop(c);
    db.close()
}

#[test]
fn query_optional_charges_retained_stream_projection() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let returned = "a".repeat(200);
    let rejected = "b".repeat(360);
    streamed_projection_fixture(&path, &returned, &rejected)?;

    // MQ-0153/MQ-0158: `Cursor::take_optional` keeps the 232-byte first
    // projection live across the second pull. Because the scan buffer releases
    // the 264-byte decoded first row before validating the 369-byte rejected
    // row (424 bytes decoded), ordinary iteration peaks at 496 bytes (264 + 232
    // during row 1's projection). Retaining the projection raises the second
    // pull to 656 bytes (232 + 424), so at 496 the optional probe must fail
    // while ordinary iteration succeeds.
    let mut options = mqlite::DatabaseOptions::default();
    options.statement_memory_limit = 496;
    let db = Database::open(&path, options)?;
    let mut c = db.connect()?;
    let sql = "SELECT k FROM t WHERE k < 'b'";
    {
        let mut rows = c.query(sql, &[])?;
        assert_eq!(
            rows.next_row()?.unwrap().get(0),
            Some(ValueRef::Text(&returned))
        );
        assert!(rows.next_row()?.is_none());
        drop(rows);
    }
    // LIMIT stops the cursor before the second candidate is pulled.
    {
        let mut rows = c.query("SELECT k FROM t WHERE k < 'b' LIMIT 1", &[])?;
        assert_eq!(
            rows.next_row()?.unwrap().get(0),
            Some(ValueRef::Text(&returned))
        );
        assert!(rows.next_row()?.is_none());
        drop(rows);
    }
    let error = c.query_optional(sql, &[]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ResourceLimit);
    assert_eq!(error.sqlstate(), Some("54000"));
    assert_eq!(db.stats().active_readers, 0);

    // Two matching rows still surface the cardinality contract rather than a
    // budget error when the retained projection fits with the candidates.
    c.execute("CREATE TABLE m(id INTEGER PRIMARY KEY, k TEXT)", &[])?;
    c.execute("INSERT INTO m VALUES (1, 'a'), (2, 'a')", &[])?;
    let error = c.query_optional("SELECT k FROM m", &[]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Cardinality);
    assert_eq!(error.sqlstate(), Some("21000"));

    // An explicit read-only transaction enters Failed and recovers through a
    // savepoint after the same budget rejection.
    let mut reader = c.transaction(Mode::ReadOnly)?;
    reader.execute("SAVEPOINT before_stream", &[])?;
    assert_eq!(
        reader.query_optional(sql, &[]).unwrap_err().kind(),
        ErrorKind::ResourceLimit
    );
    assert_eq!(
        reader
            .query_optional("SELECT COUNT(*) FROM m", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::FailedTransaction
    );
    reader.execute("ROLLBACK TO before_stream", &[])?;
    assert_eq!(
        reader
            .query_optional("SELECT COUNT(*) FROM m", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::BigInt(2))
    );
    reader.commit()?;
    drop(c);
    db.close()?;

    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 656;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    assert_eq!(
        c.query_optional(sql, &[])?.unwrap().get(0),
        Some(ValueRef::Text(&returned))
    );
    drop(c);
    db.close()?;
    Ok(())
}

#[test]
fn query_optional_charges_retained_stream_aggregate_projection() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let rejected = "z".repeat(400);
    let literal = "L".repeat(120);
    aggregate_fixture(&path, &rejected)?;
    let sql = format!(
        "SELECT id, '{literal}', COUNT(*) FROM t WHERE k < 'zzz' GROUP BY id HAVING id = 1"
    );

    // MQ-0153/MQ-0155: the 216-byte first projection stays owned across the
    // second pull of the cardinality probe. The boundary row of the second
    // group is folded into that group and released before the next pull, so the
    // ordinary second pull peaks at 576 bytes (the pending second group beside
    // the rejected row); 576 admits the row and EOF for `Rows::next_row`, while
    // retaining the projection raises the second pull to 792 and must fail.
    // The first emission alone peaks at 474.
    let mut options = mqlite::DatabaseOptions::default();
    options.statement_memory_limit = 576;
    let db = Database::open(&path, options)?;
    let mut c = db.connect()?;
    let explain = c
        .query_optional(format!("EXPLAIN {sql}").as_str(), &[])?
        .unwrap();
    match explain.get(0) {
        Some(ValueRef::Text(text)) => assert!(
            text.contains("StreamAggregate") && !text.contains("Sort"),
            "expected an ordered streaming aggregate, got: {text}"
        ),
        other => panic!("unexpected EXPLAIN value: {other:?}"),
    }
    {
        let mut rows = c.query(sql.as_str(), &[])?;
        let row = rows.next_row()?.unwrap();
        assert_eq!(row.get(0), Some(ValueRef::Integer(1)));
        assert_eq!(row.get(1), Some(ValueRef::Text(&literal)));
        assert_eq!(row.get(2), Some(ValueRef::BigInt(1)));
        assert!(rows.next_row()?.is_none());
        drop(rows);
    }
    // LIMIT stops the streaming aggregate before the second candidate group.
    {
        let mut rows = c.query(format!("{sql} LIMIT 1").as_str(), &[])?;
        assert_eq!(rows.next_row()?.unwrap().get(0), Some(ValueRef::Integer(1)));
        assert!(rows.next_row()?.is_none());
        drop(rows);
    }
    let error = c.query_optional(sql.as_str(), &[]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ResourceLimit);
    assert_eq!(error.sqlstate(), Some("54000"));
    assert_eq!(db.stats().active_readers, 0);

    drop(c);
    db.close()?;

    // At the first-emission threshold only the first row is delivered; the
    // pending group plus the rejected row must fail on the second pull.
    let mut tight = mqlite::DatabaseOptions::default();
    tight.statement_memory_limit = 474;
    let db = Database::open(&path, tight)?;
    let mut c = db.connect()?;
    {
        let mut rows = c.query(sql.as_str(), &[])?;
        assert_eq!(rows.next_row()?.unwrap().get(0), Some(ValueRef::Integer(1)));
        assert_eq!(
            rows.next_row().unwrap_err().kind(),
            ErrorKind::ResourceLimit
        );
        drop(rows);
    }
    drop(c);
    db.close()?;

    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 792;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    let row = c.query_optional(sql.as_str(), &[])?.unwrap();
    assert_eq!(row.get(0), Some(ValueRef::Integer(1)));
    assert_eq!(row.get(1), Some(ValueRef::Text(&literal)));
    assert_eq!(row.get(2), Some(ValueRef::BigInt(1)));
    // Without HAVING both groups qualify, so one row plus a second group is a
    // cardinality error rather than a resource error.
    let all_groups = "SELECT COUNT(*) FROM t WHERE k < 'zzz' GROUP BY id";
    let error = c.query_optional(all_groups, &[]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Cardinality);
    assert_eq!(error.sqlstate(), Some("21000"));
    drop(c);
    db.close()?;
    Ok(())
}

#[test]
fn streaming_charges_owned_params_before_residual() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let stored = "d".repeat(360);
    {
        let db = Database::create_new(&path, Default::default())?;
        let mut c = db.connect()?;
        c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, k TEXT)", &[])?;
        c.execute("INSERT INTO t VALUES (1, $1)", &[ValueRef::Text(&stored)])?;
        drop(c);
        db.close()?;
    }
    let param = "e".repeat(150);

    // MQ-0154: the streaming cursor clones its parameters into owned values
    // (32-byte slot plus 150 payload bytes). The rejected 424-byte candidate
    // coexists with those owned parameters during the first pull, so 560
    // bytes must reject it instead of returning EOF.
    let mut options = mqlite::DatabaseOptions::default();
    options.statement_memory_limit = 560;
    let db = Database::open(&path, options)?;
    let mut c = db.connect()?;
    let sql = "SELECT id FROM t WHERE k = $1";
    {
        let mut rows = c.query(sql, &[ValueRef::Text(&param)])?;
        assert_eq!(
            rows.next_row().unwrap_err().kind(),
            ErrorKind::ResourceLimit
        );
        drop(rows);
    }
    assert_eq!(db.stats().active_readers, 0);
    let error = c
        .query_optional(sql, &[ValueRef::Text(&param)])
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ResourceLimit);
    assert_eq!(error.sqlstate(), Some("54000"));
    drop(c);
    db.close()?;

    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 4096;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    {
        let mut rows = c.query(sql, &[ValueRef::Text(&param)])?;
        assert!(rows.next_row()?.is_none());
        drop(rows);
    }
    assert!(c.query_optional(sql, &[ValueRef::Text(&param)])?.is_none());
    drop(c);
    db.close()?;
    Ok(())
}

#[test]
fn aggregate_charges_pending_groups_before_residual() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let rejected = "z".repeat(400);
    let literal = "L".repeat(120);
    aggregate_fixture(&path, &rejected)?;
    // MQ-0155: the second group remains pending while the third, rejected row
    // is read. Its 112-byte key and totals beside the 464-byte row exceed the
    // 560-byte budget, before the group can be projected.
    let streamed = format!(
        "SELECT id, '{literal}', COUNT(*) FROM t WHERE k < 'zzz' GROUP BY id HAVING id = 2"
    );
    let ordered = format!("{streamed} ORDER BY COUNT(*)");
    let hashed = format!(
        "SELECT id + 0, '{literal}', COUNT(*) FROM t WHERE k < 'zzz' GROUP BY id + 0 HAVING id + 0 = 2"
    );
    let ungrouped = "SELECT COUNT(*) FROM t WHERE k < 'zzz'";

    let mut options = mqlite::DatabaseOptions::default();
    options.statement_memory_limit = 560;
    let db = Database::open(&path, options)?;
    let mut c = db.connect()?;
    for (sql, expected) in [
        (streamed.as_str(), "StreamAggregate"),
        (ordered.as_str(), "Sort"),
        (hashed.as_str(), "Aggregate"),
    ] {
        let explain = c
            .query_optional(format!("EXPLAIN {sql}").as_str(), &[])?
            .unwrap();
        match explain.get(0) {
            Some(ValueRef::Text(text)) => {
                assert!(text.contains(expected), "expected {expected}, got: {text}");
                if expected == "Aggregate" {
                    assert!(
                        !text.contains("StreamAggregate"),
                        "expected a hash aggregate, got: {text}"
                    );
                }
            }
            other => panic!("unexpected EXPLAIN value: {other:?}"),
        }
        expect_resource_limit(&mut c, sql, "pending group before residual")?;
    }
    // MQ-0155: the ungrouped group state (80 bytes) beside the rejected row
    // exceeds 520 bytes.
    let mut ungrouped_options = mqlite::DatabaseOptions::default();
    ungrouped_options.statement_memory_limit = 520;
    drop(c);
    db.close()?;
    let db = Database::open(&path, ungrouped_options)?;
    let mut c = db.connect()?;
    expect_resource_limit(&mut c, ungrouped, "ungrouped pending group")?;
    assert_eq!(db.stats().active_readers, 0);
    drop(c);
    db.close()?;

    // With room each plan projects the second group's single count.
    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 4096;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    for sql in [streamed.as_str(), ordered.as_str(), hashed.as_str()] {
        let row = c.query_optional(sql, &[])?.unwrap();
        assert_eq!(row.get(0), Some(ValueRef::Integer(2)));
        assert_eq!(row.get(1), Some(ValueRef::Text(&literal)));
        assert_eq!(row.get(2), Some(ValueRef::BigInt(1)));
    }
    assert_eq!(
        c.query_optional(ungrouped, &[])?.unwrap().get(0),
        Some(ValueRef::BigInt(2))
    );
    drop(c);
    db.close()?;
    Ok(())
}

/// Two rows that both satisfy the index-side residual. Each base row carries
/// the projected `note` and an unprojected 500-byte `pad`, so the encoded base
/// row is much wider than the masked decoded row the projection needs.
fn index_residual_fixture(path: &std::path::Path, note: &str, pad: &str) -> Result<()> {
    let db = Database::create_new(path, Default::default())?;
    let mut c = db.connect()?;
    c.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, k TEXT, n INTEGER, note TEXT, pad TEXT)",
        &[],
    )?;
    c.execute("CREATE INDEX by_k ON t(k)", &[])?;
    c.execute(
        "INSERT INTO t VALUES (1, 'a', 10, $1, $2), (3, 'a', 20, $1, $2)",
        &[ValueRef::Text(note), ValueRef::Text(pad)],
    )?;
    drop(c);
    db.close()
}

fn assert_index_residual_plan(
    c: &mut mqlite::Connection,
    sql: &str,
    args: &[ValueRef<'_>],
) -> Result<()> {
    let explain = c
        .query_optional(format!("EXPLAIN {sql}").as_str(), args)?
        .unwrap();
    match explain.get(0) {
        Some(ValueRef::Text(text)) => assert!(
            text.contains("ResidualFilter[index_before_fetch_if_read_only]"),
            "expected an index-side residual, got: {text}"
        ),
        other => panic!("unexpected EXPLAIN value: {other:?}"),
    }
    Ok(())
}

#[test]
fn index_residual_fetch_charges_retained_projection_before_decode() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let note = "n".repeat(150);
    let pad = "p".repeat(500);
    index_residual_fixture(&path, &note, &pad)?;
    {
        let db = Database::open(&path, Default::default())?;
        let mut c = db.connect()?;
        c.execute(
            "UPDATE t SET pad = $1 WHERE id = 3",
            &[ValueRef::Text(&"p".repeat(800))],
        )?;
        drop(c);
        db.close()?;
    }
    let sql = "SELECT note FROM t WHERE k >= 'a' AND id % 2 = 1";

    // Corrupt only the second base row. Its encoded bytes and the retained
    // first projection exceed the tight allowance before validation starts.
    {
        let native = mmdb::DB::open(
            mmdb::DbOptions::default()
                .with_create_if_missing(false)
                .with_adopt_manifest_geometry(true),
            &path,
        )
        .unwrap();
        let mut iter = native
            .iter_with_prefix(&[2], &mmdb::ReadOptions::default())
            .unwrap();
        iter.seek_to_first();
        iter.next();
        let key = iter.key().unwrap().to_vec();
        let mut value = iter.value().unwrap().to_vec();
        let pos = value.windows(10).position(|w| w == b"pppppppppp").unwrap();
        value[pos] = 0;
        drop(iter);
        let mut batch = mmdb::WriteBatch::new();
        batch.put(&key, &value);
        native
            .write_with_options(
                &mmdb::WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
                batch,
            )
            .unwrap();
        native.close().unwrap();
    }
    let mut options = mqlite::DatabaseOptions::default();
    options.statement_memory_limit = 1100;
    let db = Database::open(&path, options)?;
    let mut c = db.connect()?;
    assert_index_residual_plan(&mut c, sql, &[])?;
    {
        let mut rows = c.query(sql, &[])?;
        assert_eq!(
            rows.next_row()?.unwrap().get(0),
            Some(ValueRef::Text(&note))
        );
    }
    let error = c.query_optional(sql, &[]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ResourceLimit);
    assert_eq!(error.sqlstate(), Some("54000"));
    assert_eq!(db.stats().active_readers, 0);
    drop(c);
    db.close()?;

    // With room the second entry reaches validation and reports corruption.
    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 4096;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    let error = c.query_optional(sql, &[]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Corrupt);
    drop(c);
    db.close()?;
    Ok(())
}

#[test]
fn index_residual_fetch_charges_owned_params_before_decode() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let note = "n".repeat(150);
    let pad = "p".repeat(500);
    index_residual_fixture(&path, &note, &pad)?;
    let sql = "SELECT n FROM t WHERE k >= $1 AND id % 2 = 1";
    let bound = "A".repeat(200);

    // MQ-0154: the streaming cursor owns a copy of the 200-byte bound (232
    // bytes with its slot). The first base-row fetch must charge those owned
    // parameters beside the 672-byte encoded row before decoding it.
    let mut options = mqlite::DatabaseOptions::default();
    options.statement_memory_limit = 800;
    let db = Database::open(&path, options)?;
    let mut c = db.connect()?;
    assert_index_residual_plan(&mut c, sql, &[ValueRef::Text(&bound)])?;
    let error = c
        .query(sql, &[ValueRef::Text(&bound)])?
        .next_row()
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ResourceLimit);
    assert_eq!(error.sqlstate(), Some("54000"));
    assert_eq!(db.stats().active_readers, 0);
    drop(c);
    db.close()?;

    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 4096;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    let mut rows = c.query(sql, &[ValueRef::Text(&bound)])?;
    assert_eq!(
        rows.next_row()?.unwrap().get(0),
        Some(ValueRef::Integer(10))
    );
    assert_eq!(
        rows.next_row()?.unwrap().get(0),
        Some(ValueRef::Integer(20))
    );
    assert!(rows.next_row()?.is_none());
    drop(rows);
    drop(c);
    db.close()?;
    Ok(())
}

#[test]
fn short_range_index_prefilter_charges_retained_output() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let key = "k".repeat(600);
    {
        let db = Database::create_new(&path, Default::default())?;
        let mut c = db.connect()?;
        c.execute(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, k TEXT, n INTEGER)",
            &[],
        )?;
        c.execute("CREATE INDEX by_k ON t(k)", &[])?;
        c.execute("INSERT INTO t VALUES (1, $1, 7)", &[ValueRef::Text(&key)])?;
        drop(c);
        db.close()?;
    }
    // MQ-0157: the short-range path reserves `LIMIT * width` value slots, here
    // 64 bytes for `LIMIT 2` over one projected INTEGER. The index-side
    // residual rejects the candidate before the visit closure runs, so the
    // 696-byte decoded index entry plus the 64-byte reservation must fail at
    // 700 bytes before the residual is evaluated.
    let sql = "SELECT n FROM t WHERE k >= 'A' AND id % 2 = 0 LIMIT 2";
    let mut options = mqlite::DatabaseOptions::default();
    options.statement_memory_limit = 700;
    let db = Database::open(&path, options)?;
    let mut c = db.connect()?;
    assert_index_residual_plan(&mut c, sql, &[])?;
    let error = c.query(sql, &[]).err().unwrap();
    assert_eq!(error.kind(), ErrorKind::ResourceLimit);
    assert_eq!(error.sqlstate(), Some("54000"));
    assert_eq!(db.stats().active_readers, 0);
    drop(c);
    db.close()?;

    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 4096;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    assert!(c.query_optional(sql, &[])?.is_none());
    drop(c);
    db.close()?;
    Ok(())
}

#[test]
fn sort_charges_retained_output_before_residual() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let returned = "a".repeat(200);
    let rejected = "b".repeat(360);
    streamed_projection_fixture(&path, &returned, &rejected)?;

    // MQ-0156: a buffered sort keeps the first 312-byte output row while the
    // rejected 424-byte candidate is read. At 600 bytes the retained output
    // plus the candidate exceed the limit.
    let sort_sql = "SELECT k FROM t WHERE k < 'b' ORDER BY id + 0";
    let top_sql = "SELECT k FROM t WHERE k < 'b' ORDER BY id + 0 LIMIT 1";
    let mut options = mqlite::DatabaseOptions::default();
    options.statement_memory_limit = 600;
    let db = Database::open(&path, options)?;
    let mut c = db.connect()?;
    let explain = c
        .query_optional(format!("EXPLAIN {sort_sql}").as_str(), &[])?
        .unwrap();
    match explain.get(0) {
        Some(ValueRef::Text(text)) => assert!(
            text.contains("Sort") && !text.contains("bounded_if_finite_limit"),
            "expected a full sort, got: {text}"
        ),
        other => panic!("unexpected EXPLAIN value: {other:?}"),
    }
    expect_resource_limit(&mut c, sort_sql, "full sort retained output")?;
    assert_eq!(
        c.query_optional(sort_sql, &[]).unwrap_err().kind(),
        ErrorKind::ResourceLimit
    );
    assert_eq!(db.stats().active_readers, 0);
    drop(c);
    db.close()?;

    // MQ-0156: the bounded heap retains its candidate and capacity across the
    // second pull. At 720 bytes the retained candidate plus heap slot and the
    // rejected candidate exceed the budget.
    let mut top_options = mqlite::DatabaseOptions::default();
    top_options.statement_memory_limit = 720;
    let db = Database::open(&path, top_options)?;
    let mut c = db.connect()?;
    let explain = c
        .query_optional(format!("EXPLAIN {top_sql}").as_str(), &[])?
        .unwrap();
    match explain.get(0) {
        Some(ValueRef::Text(text)) => assert!(
            text.contains("bounded_if_finite_limit"),
            "expected a bounded top-N sort, got: {text}"
        ),
        other => panic!("unexpected EXPLAIN value: {other:?}"),
    }
    expect_resource_limit(&mut c, top_sql, "top-N retained output")?;
    assert_eq!(db.stats().active_readers, 0);
    drop(c);
    db.close()?;

    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 1024;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    assert_eq!(
        c.query_optional(sort_sql, &[])?.unwrap().get(0),
        Some(ValueRef::Text(&returned))
    );
    assert_eq!(
        c.query_optional(top_sql, &[])?.unwrap().get(0),
        Some(ValueRef::Text(&returned))
    );
    drop(c);
    db.close()?;
    Ok(())
}

#[test]
fn scans_release_previous_row_before_next_candidate() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let wide_path = dir.path().join("wide");
    let first = "a".repeat(400);
    let second = "b".repeat(400);
    let note = "n".repeat(400);
    {
        let db = Database::create_new(&wide_path, Default::default())?;
        let mut c = db.connect()?;
        c.execute(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, k TEXT, note TEXT, n INTEGER, m INTEGER)",
            &[],
        )?;
        c.execute("CREATE INDEX by_kn ON t(k, n)", &[])?;
        c.execute(
            "INSERT INTO t VALUES (1, $1, $2, 10, 100), (3, $3, $2, 20, 200)",
            &[
                ValueRef::Text(&first),
                ValueRef::Text(&note),
                ValueRef::Text(&second),
            ],
        )?;
        drop(c);
        db.close()?;
    }

    // MQ-0158: releasing the previous decoded row before reading the next
    // candidate keeps streaming and short-range scans bounded to one live row
    // at a time instead of holding previous decoded + next encoded together.
    // 1. Streaming full scan: 821-byte encoded rows fit comfortably at 821
    //    bytes without needing 2x row size for previous decoded + next encoded.
    let stream_sql = "SELECT id FROM t WHERE k IS NOT NULL";
    {
        let mut opts = mqlite::DatabaseOptions::default();
        opts.statement_memory_limit = 821;
        let db = Database::open(&wide_path, opts)?;
        let mut c = db.connect()?;
        let mut rows = c.query(stream_sql, &[])?;
        assert_eq!(rows.next_row()?.unwrap().get(0), Some(ValueRef::Integer(1)));
        assert_eq!(rows.next_row()?.unwrap().get(0), Some(ValueRef::Integer(3)));
        assert!(rows.next_row()?.is_none());
        drop(rows);
        drop(c);
        db.close()?;
    }
    // 2. Covered streaming index scan: 560-byte decoded row (5 slots + 400B k)
    //    + 464-byte projection = 1,024 bytes (succeeds at 1,024, fails at 1,023).
    let covered_sql = "SELECT k, n FROM t WHERE k >= 'a'";
    {
        let mut opts = mqlite::DatabaseOptions::default();
        opts.statement_memory_limit = 1024;
        let db = Database::open(&wide_path, opts)?;
        let mut c = db.connect()?;
        let mut rows = c.query(covered_sql, &[])?;
        assert_eq!(
            rows.next_row()?.unwrap().get(1),
            Some(ValueRef::Integer(10))
        );
        assert_eq!(
            rows.next_row()?.unwrap().get(1),
            Some(ValueRef::Integer(20))
        );
        assert!(rows.next_row()?.is_none());
        drop(rows);
        drop(c);
        db.close()?;

        let mut tight = mqlite::DatabaseOptions::default();
        tight.statement_memory_limit = 1023;
        let db = Database::open(&wide_path, tight)?;
        let mut c = db.connect()?;
        let mut rows = c.query(covered_sql, &[])?;
        assert_eq!(
            rows.next_row().unwrap_err().kind(),
            ErrorKind::ResourceLimit
        );
        drop(rows);
        drop(c);
        db.close()?;
    }
    // 3. Short-range scans (covered index, uncovered index, and index-side
    //    residual fetch) all release the previous row before the next candidate
    //    and clear decoded index columns before `fetch_primary`.
    let short_covered = "SELECT n FROM t WHERE k >= 'a' LIMIT 2";
    {
        // Covered index entry is 560 bytes decoded; 64-byte flat output -> 624.
        let mut opts = mqlite::DatabaseOptions::default();
        opts.statement_memory_limit = 624;
        let db = Database::open(&wide_path, opts)?;
        let mut c = db.connect()?;
        let mut rows = c.query(short_covered, &[])?;
        assert_eq!(
            rows.next_row()?.unwrap().get(0),
            Some(ValueRef::Integer(10))
        );
        assert_eq!(
            rows.next_row()?.unwrap().get(0),
            Some(ValueRef::Integer(20))
        );
        assert!(rows.next_row()?.is_none());
        drop(rows);
        drop(c);
        db.close()?;

        let mut tight = mqlite::DatabaseOptions::default();
        tight.statement_memory_limit = 623;
        let db = Database::open(&wide_path, tight)?;
        let mut c = db.connect()?;
        assert_eq!(
            c.query(short_covered, &[]).err().unwrap().kind(),
            ErrorKind::ResourceLimit
        );
        drop(c);
        db.close()?;
    }
    let short_uncovered = "SELECT n FROM t WHERE k >= 'a' AND note IS NOT NULL LIMIT 2";
    {
        // The live index entry and base-row lookup keys (418 + 25 bytes) are
        // charged beside the 960-byte decoded row and 64-byte projection, still
        // far below the ~1,845 bytes needed if previous row + encoded coexisted.
        let mut opts = mqlite::DatabaseOptions::default();
        opts.statement_memory_limit = 2350;
        let db = Database::open(&wide_path, opts)?;
        let mut c = db.connect()?;
        let mut rows = c.query(short_uncovered, &[])?;
        assert_eq!(
            rows.next_row()?.unwrap().get(0),
            Some(ValueRef::Integer(10))
        );
        assert_eq!(
            rows.next_row()?.unwrap().get(0),
            Some(ValueRef::Integer(20))
        );
        assert!(rows.next_row()?.is_none());
        drop(rows);
        drop(c);
        db.close()?;
    }
    let index_residual_sql = "SELECT m FROM t WHERE k >= 'a' AND id % 2 = 1";
    {
        // Uncovered index-side residual: the decoded index entry is released
        // before fetching the 821-byte encoded base row, but the live index
        // entry and base-row lookup keys stay charged beside it.
        let mut opts = mqlite::DatabaseOptions::default();
        opts.statement_memory_limit = 2100;
        let db = Database::open(&wide_path, opts)?;
        let mut c = db.connect()?;
        assert_index_residual_plan(&mut c, index_residual_sql, &[])?;
        let mut rows = c.query(index_residual_sql, &[])?;
        assert_eq!(
            rows.next_row()?.unwrap().get(0),
            Some(ValueRef::Integer(100))
        );
        assert_eq!(
            rows.next_row()?.unwrap().get(0),
            Some(ValueRef::Integer(200))
        );
        assert!(rows.next_row()?.is_none());
        drop(rows);
        drop(c);
        db.close()?;
    }

    // 4. Batched fixed-width index refill reuses the cleared row buffer and
    //    charges the retained optional projection exactly once: ordinary
    //    iteration fits in 672 bytes (640 decoded row + 32 projection), while
    //    `query_optional` peaks at 704 bytes (640 + 32 retained + 32 second
    //    projection) and fails at 703.
    let batch_path = dir.path().join("batch");
    let columns = (0..19)
        .map(|i| format!("c{i} INTEGER"))
        .collect::<Vec<_>>()
        .join(", ");
    {
        let db = Database::create_new(&batch_path, Default::default())?;
        let mut c = db.connect()?;
        c.execute(
            format!("CREATE TABLE t(id INTEGER PRIMARY KEY, {columns})").as_str(),
            &[],
        )?;
        c.execute("CREATE INDEX by_c0 ON t(c0)", &[])?;
        let mut values = vec!["0".to_owned(); 19];
        values[1] = "10".to_owned();
        c.execute(
            format!("INSERT INTO t VALUES (1, {})", values.join(", ")).as_str(),
            &[],
        )?;
        values[1] = "20".to_owned();
        c.execute(
            format!("INSERT INTO t VALUES (2, {})", values.join(", ")).as_str(),
            &[],
        )?;
        drop(c);
        db.close()?;
    }
    let batch_sql = "SELECT c1 FROM t WHERE c0 >= 0 AND c0 % 2 = 0";
    {
        let mut opts = mqlite::DatabaseOptions::default();
        opts.statement_memory_limit = 672;
        let db = Database::open(&batch_path, opts)?;
        let mut c = db.connect()?;
        assert_index_residual_plan(&mut c, batch_sql, &[])?;
        {
            let mut rows = c.query(batch_sql, &[])?;
            assert_eq!(
                rows.next_row()?.unwrap().get(0),
                Some(ValueRef::Integer(10))
            );
            assert_eq!(
                rows.next_row()?.unwrap().get(0),
                Some(ValueRef::Integer(20))
            );
            assert!(rows.next_row()?.is_none());
            drop(rows);
        }
        let error = c.query_optional(batch_sql, &[]).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ResourceLimit);
        assert_eq!(error.sqlstate(), Some("54000"));
        drop(c);
        db.close()?;

        let mut opt_tight = mqlite::DatabaseOptions::default();
        opt_tight.statement_memory_limit = 703;
        let db = Database::open(&batch_path, opt_tight)?;
        let mut c = db.connect()?;
        let error = c.query_optional(batch_sql, &[]).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ResourceLimit);
        assert_eq!(error.sqlstate(), Some("54000"));
        drop(c);
        db.close()?;

        let mut opt_roomy = mqlite::DatabaseOptions::default();
        opt_roomy.statement_memory_limit = 704;
        let db = Database::open(&batch_path, opt_roomy)?;
        let mut c = db.connect()?;
        let error = c.query_optional(batch_sql, &[]).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Cardinality);
        assert_eq!(error.sqlstate(), Some("21000"));
        drop(c);
        db.close()?;
    }
    Ok(())
}

#[test]
fn sort_charges_result_row_headers_before_collection() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    {
        let db = Database::create_new(&path, Default::default())?;
        let mut c = db.connect()?;
        c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)", &[])?;
        c.execute("INSERT INTO t VALUES (1), (2), (3), (4)", &[])?;
        drop(c);
        db.close()?;
    }
    let sql = "SELECT id FROM t ORDER BY id + 0";

    // MQ-0159: four INTEGER rows retain 448 bytes of sorted output (112 bytes
    // per OutputRow). Collecting the result allocates one 24-byte header per
    // row while those rows are still owned, so creation needs 544 bytes; at
    // 480 the destination headers do not fit beside the retained output.
    let mut options = mqlite::DatabaseOptions::default();
    options.statement_memory_limit = 480;
    let db = Database::open(&path, options)?;
    let mut c = db.connect()?;
    let error = c.query(sql, &[]).err().unwrap();
    assert_eq!(error.kind(), ErrorKind::ResourceLimit);
    assert_eq!(error.sqlstate(), Some("54000"));
    assert_eq!(db.stats().active_readers, 0);
    drop(c);
    db.close()?;

    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 544;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    {
        let mut rows = c.query(sql, &[])?;
        for id in 1..=4 {
            assert_eq!(
                rows.next_row()?.unwrap().get(0),
                Some(ValueRef::Integer(id))
            );
        }
        assert!(rows.next_row()?.is_none());
        drop(rows);
    }
    drop(c);
    db.close()?;
    Ok(())
}

/// A join whose inner source decodes a 496-byte payload for its residual.
/// `l` holds only its row key (32 bytes); `r` holds the key and a 496-byte
/// payload (a 560-byte decoded row encoded as 505 bytes).
fn join_probe_fixture(path: &std::path::Path) -> Result<()> {
    let payload = "z".repeat(496);
    let db = Database::create_new(path, Default::default())?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE l(id INTEGER PRIMARY KEY)", &[])?;
    c.execute("CREATE TABLE r(id INTEGER PRIMARY KEY, k TEXT)", &[])?;
    c.execute("INSERT INTO l VALUES (1), (2)", &[])?;
    c.execute(
        "INSERT INTO r VALUES (1, $1), (2, $1)",
        &[ValueRef::Text(&payload)],
    )?;
    drop(c);
    db.close()
}

#[test]
fn join_scans_charge_live_state_not_equal_source_shares() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    join_probe_fixture(&path)?;
    let sql = "SELECT l.id FROM l JOIN r ON l.id = r.id WHERE r.k IS NOT NULL";

    // MQ-0160: dividing the budget equally between sources rejected the
    // 505-byte encoded inner row at 1,000 bytes even though the 32-byte outer
    // row and the 560-byte inner row together fit. Both probes must size each
    // scan from the bytes actually live in the join.
    let mut options = mqlite::DatabaseOptions::default();
    options.statement_memory_limit = 1_200;
    let db = Database::open(&path, options)?;
    let mut c = db.connect()?;
    {
        let mut rows = c.query(sql, &[])?;
        assert_eq!(rows.next_row()?.unwrap().get(0), Some(ValueRef::Integer(1)));
        assert_eq!(rows.next_row()?.unwrap().get(0), Some(ValueRef::Integer(2)));
        assert!(rows.next_row()?.is_none());
        drop(rows);
    }
    let error = c.query_optional(sql, &[]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Cardinality);
    assert_eq!(error.sqlstate(), Some("21000"));
    assert_eq!(db.stats().active_readers, 0);
    drop(c);
    db.close()?;

    // The combined live state genuinely exceeds the cap: the two source rows
    // alone need 592 bytes, so the same join must be rejected at 560.
    let mut tight = mqlite::DatabaseOptions::default();
    tight.statement_memory_limit = 560;
    let db = Database::open(&path, tight)?;
    let mut c = db.connect()?;
    expect_resource_limit(&mut c, sql, "join live state overflow")?;
    assert_eq!(db.stats().active_readers, 0);
    drop(c);
    db.close()?;
    Ok(())
}

#[test]
fn parameterized_join_charges_live_state_before_source_allowance() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    join_probe_fixture(&path)?;
    let sql = "SELECT l.id FROM l JOIN r ON l.id = r.id WHERE r.id = $1 AND r.k IS NOT NULL";

    // MQ-0160: the owned INTEGER parameter (32 bytes) is charged beside the
    // two source rows, and the 1,200-byte budget must still find the
    // first row instead of rejecting the inner source.
    let mut options = mqlite::DatabaseOptions::default();
    options.statement_memory_limit = 1_200;
    let db = Database::open(&path, options)?;
    let mut c = db.connect()?;
    {
        let mut rows = c.query(sql, &[ValueRef::Integer(1)])?;
        assert_eq!(rows.next_row()?.unwrap().get(0), Some(ValueRef::Integer(1)));
        assert!(rows.next_row()?.is_none());
        drop(rows);
    }
    // A 400-byte text parameter (432 owned bytes) lifts the combined live
    // state over the same cap, so the first pull must report the overflow.
    let mut rows = c.query(
        "SELECT l.id FROM l JOIN r ON l.id = r.id WHERE r.k = $1",
        &[ValueRef::Text(&"q".repeat(400))],
    )?;
    let error = rows.next_row().err().unwrap();
    assert_eq!(error.kind(), ErrorKind::ResourceLimit);
    assert_eq!(error.sqlstate(), Some("54000"));
    drop(rows);
    assert_eq!(db.stats().active_readers, 0);
    drop(c);
    db.close()?;
    Ok(())
}

#[test]
fn hash_join_falls_back_before_overbudget_build_decode() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    {
        let db = Database::create_new(&path, Default::default())?;
        let mut c = db.connect()?;
        c.execute("CREATE TABLE l(id INTEGER PRIMARY KEY, k INTEGER)", &[])?;
        c.execute(
            "CREATE TABLE r(id INTEGER PRIMARY KEY, k INTEGER, pad TEXT)",
            &[],
        )?;
        c.execute("INSERT INTO l VALUES (1, 10), (2, 20)", &[])?;
        c.execute(
            "INSERT INTO r VALUES (1, 10, $1), (2, 20, $2)",
            &[
                ValueRef::Text(&"a".repeat(100)),
                ValueRef::Text(&"b".repeat(1000)),
            ],
        )?;
        drop(c);
        db.close()?;
    }
    let sql = "SELECT l.id FROM l JOIN r ON l.k = r.k";

    // MQ-0161: the lazy hash build charges its partial table (296 bytes after
    // row 1) beside the 64-byte outer row before validating the 1,013-byte
    // second inner row.
    // 1. At 1,076 bytes (1 byte below the nested-loop peak of 64 + 1,013), the
    //    hash build falls back to nested-loop, row 1 matches row 1 (fitting in
    //    1,076), and pulling row 2 of `r` must fail with ResourceLimit.
    let mut below_nl = mqlite::DatabaseOptions::default();
    below_nl.statement_memory_limit = 1076;
    let db = Database::open(&path, below_nl)?;
    let mut c = db.connect()?;
    match c
        .query_optional(format!("EXPLAIN {sql}").as_str(), &[])?
        .unwrap()
        .get(0)
    {
        Some(ValueRef::Text(text)) => assert!(
            text.contains("HashJoin"),
            "expected a hash join, got: {text}"
        ),
        other => panic!("unexpected EXPLAIN value: {other:?}"),
    }
    {
        let mut rows = c.query(sql, &[])?;
        assert_eq!(rows.next_row()?.unwrap().get(0), Some(ValueRef::Integer(1)));
        let error = rows.next_row().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ResourceLimit);
        assert_eq!(error.sqlstate(), Some("54000"));
        drop(rows);
    }
    assert_eq!(db.stats().active_readers, 0);
    drop(c);
    db.close()?;

    // 2. At 1,100 bytes (fits nested-loop at 1,077, but partial hash table +
    //    1,013-byte candidate = 1,373 exceeds the limit), the build must drop
    //    the partial table BEFORE decoding row 2 and fall back to nested-loop,
    //    returning both rows without exceeding the budget.
    let mut fallback_opts = mqlite::DatabaseOptions::default();
    fallback_opts.statement_memory_limit = 1100;
    let db = Database::open(&path, fallback_opts)?;
    let mut c = db.connect()?;
    {
        let mut rows = c.query(sql, &[])?;
        assert_eq!(rows.next_row()?.unwrap().get(0), Some(ValueRef::Integer(1)));
        assert_eq!(rows.next_row()?.unwrap().get(0), Some(ValueRef::Integer(2)));
        assert!(rows.next_row()?.is_none());
        drop(rows);
    }
    // Outer scan (1) + aborted hash build (1) + 2 nested-loop scans of `r` = 4.
    assert!(
        c.last_statement_stats().row_scans > 2,
        "expected nested-loop fallback when partial hash table + candidate exceeds budget, got {} scans",
        c.last_statement_stats().row_scans
    );
    drop(c);
    db.close()?;

    // 3. At 1,373 bytes (exact peak 64 + 296 + 1,013), the hash table builds
    //    without fallback and probes both outer rows in 2 total scans.
    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 1373;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    {
        let mut rows = c.query(sql, &[])?;
        assert_eq!(rows.next_row()?.unwrap().get(0), Some(ValueRef::Integer(1)));
        assert_eq!(rows.next_row()?.unwrap().get(0), Some(ValueRef::Integer(2)));
        assert!(rows.next_row()?.is_none());
        drop(rows);
    }
    assert_eq!(c.last_statement_stats().row_scans, 2);
    drop(c);
    db.close()?;
    Ok(())
}

#[test]
fn hash_join_falls_back_when_its_entry_exceeds_the_remaining_budget() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let pad = "p".repeat(1200);
    {
        let db = Database::create_new(&path, Default::default())?;
        let mut c = db.connect()?;
        c.execute("CREATE TABLE l(id INTEGER PRIMARY KEY, k INTEGER)", &[])?;
        c.execute(
            "CREATE TABLE r(id INTEGER PRIMARY KEY, k INTEGER, pad TEXT)",
            &[],
        )?;
        c.execute("INSERT INTO l VALUES (1, 10), (2, 20)", &[])?;
        c.execute(
            "INSERT INTO r VALUES (1, 10, $1), (2, 20, $1)",
            &[ValueRef::Text(&pad)],
        )?;
        drop(c);
        db.close()?;
    }
    // The residual decodes `pad`, so each inner row owns 1,296 bytes and the
    // outer row 64. The hash entry additionally owns its Vec header, key and
    // map slot, which lifts the first build entry above the 1,436 bytes the
    // 1,500-byte statement budget leaves after the outer row. The 1,296-byte
    // row itself still fits, so the build must release the partial table and
    // replay the source as a nested loop instead of failing the statement.
    let hashed = "SELECT l.id FROM l JOIN r ON l.k = r.k WHERE r.pad IS NOT NULL";
    let nested = "SELECT l.id FROM l JOIN r ON l.k = r.k + 0 WHERE r.pad IS NOT NULL";
    let mut options = mqlite::DatabaseOptions::default();
    options.statement_memory_limit = 1500;
    let db = Database::open(&path, options)?;
    let mut c = db.connect()?;
    for (sql, marker) in [(hashed, "HashJoin"), (nested, "NestedLoop")] {
        let explain = format!("EXPLAIN {sql}");
        match c.query_optional(explain.as_str(), &[])?.unwrap().get(0) {
            Some(ValueRef::Text(text)) => assert!(
                text.contains(marker),
                "expected a {marker} plan, got: {text}"
            ),
            other => panic!("unexpected EXPLAIN value: {other:?}"),
        }
        let mut rows = c.query(sql, &[])?;
        assert_eq!(rows.next_row()?.unwrap().get(0), Some(ValueRef::Integer(1)));
        assert_eq!(rows.next_row()?.unwrap().get(0), Some(ValueRef::Integer(2)));
        assert!(rows.next_row()?.is_none());
        drop(rows);
    }
    // At 1,350 bytes the outer and inner rows alone exceed the budget, so the
    // fallback must still report ResourceLimit rather than bypass the limit.
    drop(c);
    db.close()?;
    let mut tight = mqlite::DatabaseOptions::default();
    tight.statement_memory_limit = 1350;
    let db = Database::open(&path, tight)?;
    let mut c = db.connect()?;
    for (sql, context) in [
        (hashed, "hash join oversize row"),
        (nested, "nested-loop oversize row"),
    ] {
        expect_resource_limit(&mut c, sql, context)?;
    }
    assert_eq!(db.stats().active_readers, 0);
    drop(c);
    db.close()?;
    Ok(())
}

#[test]
fn hash_join_releases_a_completed_table_for_a_wider_outer_row() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let pad = "w".repeat(1200);
    {
        let db = Database::create_new(&path, Default::default())?;
        let mut c = db.connect()?;
        c.execute(
            "CREATE TABLE l(id INTEGER PRIMARY KEY, k INTEGER, pad TEXT)",
            &[],
        )?;
        c.execute("CREATE TABLE r(id INTEGER PRIMARY KEY, k INTEGER)", &[])?;
        c.execute("INSERT INTO l VALUES (1, 10, 'a')", &[])?;
        c.execute("INSERT INTO l VALUES (2, 20, $1)", &[ValueRef::Text(&pad)])?;
        c.execute("INSERT INTO r VALUES (1, 10), (2, 20), (3, 20)", &[])?;
        drop(c);
        db.close()?;
    }
    // The first outer row is narrow, so the 64-byte rows of `r` build a hash
    // table while it probes. Its match is emitted, then the 1,296-byte second
    // outer row arrives while that completed table is still live. The executor
    // must release the completed deeper table before decoding the wide outer
    // row and replay `r` as a nested loop, returning both matches exactly once.
    let hashed = "SELECT l.id FROM l JOIN r ON l.k = r.k WHERE l.pad IS NOT NULL";
    let nested = "SELECT l.id FROM l JOIN r ON l.k = r.k + 0 WHERE l.pad IS NOT NULL";
    let mut options = mqlite::DatabaseOptions::default();
    options.statement_memory_limit = 1500;
    let db = Database::open(&path, options)?;
    let mut c = db.connect()?;
    for (sql, marker) in [(hashed, "HashJoin"), (nested, "NestedLoop")] {
        let explain = format!("EXPLAIN {sql}");
        match c.query_optional(explain.as_str(), &[])?.unwrap().get(0) {
            Some(ValueRef::Text(text)) => assert!(
                text.contains(marker),
                "expected a {marker} plan, got: {text}"
            ),
            other => panic!("unexpected EXPLAIN value: {other:?}"),
        }
        let mut rows = c.query(sql, &[])?;
        for expected in [1, 2, 2] {
            assert_eq!(
                rows.next_row()?.unwrap().get(0),
                Some(ValueRef::Integer(expected))
            );
        }
        assert!(rows.next_row()?.is_none());
        drop(rows);
    }
    // At 1,350 bytes the wide row plus even the smallest inner row exceeds the
    // budget without hashing, so releasing the table must not bypass the limit.
    drop(c);
    db.close()?;
    let mut tight = mqlite::DatabaseOptions::default();
    tight.statement_memory_limit = 1350;
    let db = Database::open(&path, tight)?;
    let mut c = db.connect()?;
    for (sql, context) in [
        (hashed, "hash join wide outer row"),
        (nested, "nested-loop wide outer row"),
    ] {
        let mut rows = c.query(sql, &[])?;
        assert_eq!(
            rows.next_row()?.unwrap().get(0),
            Some(ValueRef::Integer(1)),
            "{context}"
        );
        let error = rows.next_row().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ResourceLimit, "{context}");
        assert_eq!(error.sqlstate(), Some("54000"), "{context}");
        drop(rows);
    }
    assert_eq!(db.stats().active_readers, 0);
    drop(c);
    db.close()?;
    Ok(())
}

#[test]
fn hash_join_falls_back_before_skipping_an_overbudget_null_key_candidate() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let pad = "p".repeat(1100);
    {
        let db = Database::create_new(&path, Default::default())?;
        let mut c = db.connect()?;
        c.execute("CREATE TABLE l(id INTEGER PRIMARY KEY, k INTEGER)", &[])?;
        c.execute(
            "CREATE TABLE r(id INTEGER PRIMARY KEY, k INTEGER, pad TEXT)",
            &[],
        )?;
        c.execute("INSERT INTO l VALUES (1, 10), (2, 20)", &[])?;
        c.execute("INSERT INTO r VALUES (1, 10, 'small')", &[])?;
        c.execute(
            "INSERT INTO r VALUES (2, NULL, $1)",
            &[ValueRef::Text(&pad)],
        )?;
        drop(c);
        db.close()?;
    }
    // The partial table holds the 10-keyed row before the NULL-key candidate
    // decodes. At 1,500 bytes that candidate's 1,196-byte row no longer fits
    // in the build allowance left beside the partial table, although it fits
    // beside the 64-byte outer row. The build must release the table and replay
    // the source, not reject the statement.
    let hashed = "SELECT l.id FROM l JOIN r ON l.k = r.k WHERE r.pad IS NOT NULL";
    let nested = "SELECT l.id FROM l JOIN r ON l.k = r.k + 0 WHERE r.pad IS NOT NULL";
    let mut options = mqlite::DatabaseOptions::default();
    options.statement_memory_limit = 1500;
    let db = Database::open(&path, options)?;
    let mut c = db.connect()?;
    let mut scans = Vec::new();
    for (sql, marker) in [(hashed, "HashJoin"), (nested, "NestedLoop")] {
        let explain = format!("EXPLAIN {sql}");
        match c.query_optional(explain.as_str(), &[])?.unwrap().get(0) {
            Some(ValueRef::Text(text)) => assert!(
                text.contains(marker),
                "expected a {marker} plan, got: {text}"
            ),
            other => panic!("unexpected EXPLAIN value: {other:?}"),
        }
        let mut rows = c.query(sql, &[])?;
        assert_eq!(rows.next_row()?.unwrap().get(0), Some(ValueRef::Integer(1)));
        assert!(rows.next_row()?.is_none());
        drop(rows);
        scans.push((marker, c.last_statement_stats().row_scans));
    }
    assert!(
        scans[0].1 > scans[1].1,
        "expected the hashed plan to replay the source as a nested loop, got {scans:?}"
    );
    drop(c);
    db.close()?;
    Ok(())
}

#[test]
fn hash_join_releases_skipped_null_key_candidate_before_next_pull() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    {
        let db = Database::create_new(&path, Default::default())?;
        let mut c = db.connect()?;
        c.execute("CREATE TABLE l(id INTEGER PRIMARY KEY, k INTEGER)", &[])?;
        c.execute(
            "CREATE TABLE r(id INTEGER PRIMARY KEY, k INTEGER, pad TEXT)",
            &[],
        )?;
        c.execute("INSERT INTO l VALUES (1, 10)", &[])?;
        c.execute(
            "INSERT INTO r VALUES (1, NULL, $1), (2, NULL, $1), (3, 10, $2)",
            &[
                ValueRef::Text(&"x".repeat(600)),
                ValueRef::Text(&"z".repeat(10)),
            ],
        )?;
        drop(c);
        db.close()?;
    }
    let sql = "SELECT r.pad FROM l JOIN r ON l.k = r.k";

    // MQ-0161: an inner row whose join key is NULL cannot match, so its
    // 696-byte decoded candidate is charged against the remaining allowance
    // and cleared before the next pull (exact peak 64 + 696 = 760 bytes).
    let mut tight = mqlite::DatabaseOptions::default();
    tight.statement_memory_limit = 759;
    let db = Database::open(&path, tight)?;
    let mut c = db.connect()?;
    match c
        .query_optional(format!("EXPLAIN {sql}").as_str(), &[])?
        .unwrap()
        .get(0)
    {
        Some(ValueRef::Text(text)) => assert!(
            text.contains("HashJoin"),
            "expected a hash join, got: {text}"
        ),
        other => panic!("unexpected EXPLAIN value: {other:?}"),
    }
    expect_resource_limit(&mut c, sql, "skipped hash candidate overflow")?;
    assert_eq!(db.stats().active_readers, 0);
    drop(c);
    db.close()?;

    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 760;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    {
        let mut rows = c.query(sql, &[])?;
        assert_eq!(
            rows.next_row()?.unwrap().get(0),
            Some(ValueRef::Text("zzzzzzzzzz"))
        );
        assert!(rows.next_row()?.is_none());
        drop(rows);
    }
    drop(c);
    db.close()?;
    Ok(())
}

#[test]
fn encoded_lookup_keys_and_range_bounds_enforce_statement_memory_limit() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let mut options = mqlite::DatabaseOptions::default();
    options.statement_memory_limit = 1024;
    let db = Database::create_new(&dir.path().join("db"), options)?;
    let mut c = db.connect()?;
    c.execute(
        "CREATE TABLE t(k TEXT PRIMARY KEY, u TEXT UNIQUE, g TEXT)",
        &[],
    )?;
    c.execute("CREATE INDEX idx_g ON t(g)", &[])?;

    let big = "k".repeat(4096);
    let fit = "k".repeat(200);

    // Oversized equality and range literals must fail even on an empty table.
    let eq_sql = format!("SELECT k FROM t WHERE k = '{big}'");
    let uq_sql = format!("SELECT k FROM t WHERE u = '{big}'");
    let gt_sql = format!("SELECT k FROM t WHERE k > '{big}'");
    let le_sql = format!("SELECT k FROM t WHERE g <= '{big}'");
    for (sql, context) in [
        (eq_sql.as_str(), "primary point literal"),
        (uq_sql.as_str(), "unique point literal"),
        (gt_sql.as_str(), "primary range literal"),
        (le_sql.as_str(), "secondary range literal"),
    ] {
        expect_resource_limit(&mut c, sql, context)?;
    }
    let err = c.query_optional(eq_sql.as_str(), &[]).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ResourceLimit);
    assert_eq!(err.sqlstate(), Some("54000"));
    let err = c
        .query_optional("SELECT k FROM t WHERE k = $1", &[ValueRef::Text(&big)])
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ResourceLimit);
    assert_eq!(err.sqlstate(), Some("54000"));
    for sql in [
        format!("UPDATE t SET g = 'x' WHERE k = '{big}'"),
        format!("DELETE FROM t WHERE k > '{big}'"),
    ] {
        let err = c.execute(sql.as_str(), &[]).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ResourceLimit, "{sql}");
        assert_eq!(err.sqlstate(), Some("54000"), "{sql}");
    }

    // Fitting-key controls succeed on the empty table.
    let fit_eq = format!("SELECT k FROM t WHERE k = '{fit}'");
    let fit_gt = format!("SELECT k FROM t WHERE k > '{fit}'");
    assert!(c.query_optional(fit_eq.as_str(), &[])?.is_none());
    {
        let mut rows = c.query(fit_gt.as_str(), &[])?;
        assert!(rows.next_row()?.is_none());
    }
    assert_eq!(
        c.execute(format!("DELETE FROM t WHERE k = '{fit}'").as_str(), &[])?,
        0
    );
    assert_eq!(db.stats().active_readers, 0);
    drop(c);
    db.close()?;
    Ok(())
}

#[test]
fn single_point_charges_evaluated_sort_values_against_statement_limit() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let mut options = mqlite::DatabaseOptions::default();
    options.statement_memory_limit = 1024;
    let db = Database::create_new(&dir.path().join("db"), options)?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)", &[])?;
    c.execute("INSERT INTO t VALUES (1)", &[])?;

    let big = "s".repeat(4096);
    let point_sql = format!("SELECT id FROM t WHERE id = 1 ORDER BY '{big}'::TEXT");
    let range_sql = format!("SELECT id FROM t WHERE id > 0 ORDER BY '{big}'::TEXT");
    expect_resource_limit(
        &mut c,
        point_sql.as_str(),
        "single-point oversized sort key",
    )?;
    expect_resource_limit(&mut c, range_sql.as_str(), "range oversized sort key")?;
    let err = c.query_optional(point_sql.as_str(), &[]).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ResourceLimit);
    assert_eq!(err.sqlstate(), Some("54000"));

    // Fitting sort expression succeeds and evaluation errors remain observable.
    assert_eq!(
        c.query_optional("SELECT id FROM t WHERE id = 1 ORDER BY 'ok'::TEXT", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(1))
    );
    let err = c
        .query_optional("SELECT id FROM t WHERE id = 1 ORDER BY 1 / (id - 1)", &[])
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::DivisionByZero);
    assert_eq!(err.sqlstate(), Some("22012"));
    assert_eq!(db.stats().active_readers, 0);
    drop(c);
    db.close()?;
    Ok(())
}

#[test]
fn single_point_distinct_projection_charges_both_live_slot_arrays() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    {
        let db = Database::create_new(&path, Default::default())?;
        let mut c = db.connect()?;
        c.execute(
            "CREATE TABLE t(c0 INTEGER PRIMARY KEY, c1 INTEGER, c2 INTEGER, c3 INTEGER, c4 INTEGER, c5 INTEGER, c6 INTEGER, c7 INTEGER)",
            &[],
        )?;
        c.execute("INSERT INTO t VALUES (1, 2, 3, 4, 5, 6, 7, 8)", &[])?;
        drop(c);
        db.close()?;
    }

    let sql = "SELECT * FROM t WHERE c0 = 1 AND c1 = 2";
    // Eight Value slots occupy 256 bytes; both the decoded row and the
    // distinct-column projection own slot arrays simultaneously (512 bytes).
    let mut tight = mqlite::DatabaseOptions::default();
    tight.statement_memory_limit = 384;
    let db = Database::open(&path, tight)?;
    let mut c = db.connect()?;
    expect_resource_limit(&mut c, sql, "two live 8-slot arrays exceed 384 bytes")?;
    let err = c.query_optional(sql, &[]).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ResourceLimit);
    assert_eq!(err.sqlstate(), Some("54000"));
    assert_eq!(db.stats().active_readers, 0);
    drop(c);
    db.close()?;

    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 512;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    let row = c.query_optional(sql, &[])?.unwrap();
    assert_eq!(row.get(0), Some(ValueRef::Integer(1)));
    assert_eq!(row.get(7), Some(ValueRef::Integer(8)));
    drop(c);
    db.close()?;
    Ok(())
}

#[test]
fn point_reads_charge_live_lookup_keys() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let key = vec![0u8; 3000];
    // Escaping doubles zero bytes, so keep the miss key zero-filled to share
    // the same encoded length while differing from the stored key.
    let mut missing = key.clone();
    missing[0] = 1;
    {
        let db = Database::create_new(&path, Default::default())?;
        let mut c = db.connect()?;
        c.execute("CREATE TABLE t(k BYTEA PRIMARY KEY, v INTEGER)", &[])?;
        c.execute("INSERT INTO t VALUES ($1, 7)", &[ValueRef::Bytea(&key)])?;
        c.execute(
            "CREATE TABLE w(id INTEGER PRIMARY KEY, k BYTEA NOT NULL UNIQUE, v INTEGER)",
            &[],
        )?;
        c.execute("INSERT INTO w VALUES (1, $1, 9)", &[ValueRef::Bytea(&key)])?;
        c.execute(
            "CREATE TABLE r(k BYTEA PRIMARY KEY, g INTEGER NOT NULL, v INTEGER)",
            &[],
        )?;
        c.execute("CREATE INDEX r_g ON r(g)", &[])?;
        c.execute("INSERT INTO r VALUES ($1, 1, 11)", &[ValueRef::Bytea(&key)])?;
        drop(c);
        db.close()?;
    }

    // MQ-0182: the logical and native lookup keys alone exceed 6,400 bytes, so
    // hits and misses fail before a row can be returned.
    let mut tight = mqlite::DatabaseOptions::default();
    tight.statement_memory_limit = 6_400;
    let db = Database::open(&path, tight)?;
    let mut c = db.connect()?;
    for (sql, context) in [
        ("SELECT v FROM t WHERE k = $1", "primary point hit"),
        ("SELECT v + 0 FROM t WHERE k = $1", "expression projection"),
    ] {
        expect_param_resource_limit(&mut c, sql, &[ValueRef::Bytea(&key)], context)?;
    }
    expect_param_resource_limit(
        &mut c,
        "SELECT v FROM t WHERE k = $1",
        &[ValueRef::Bytea(&missing)],
        "primary point miss",
    )?;
    expect_param_resource_limit(
        &mut c,
        "SELECT id FROM w WHERE k = $1",
        &[ValueRef::Bytea(&key)],
        "covered unique point hit",
    )?;
    expect_param_resource_limit(
        &mut c,
        "SELECT id FROM w WHERE k = $1",
        &[ValueRef::Bytea(&missing)],
        "covered unique point miss",
    )?;
    expect_param_resource_limit(
        &mut c,
        "SELECT v FROM w WHERE k = $1",
        &[ValueRef::Bytea(&key)],
        "uncovered secondary lookup",
    )?;
    // An uncovered index range keeps the outer index entry live beside both
    // base-row key forms, so even a single-entry scan must reject.
    for (sql, context) in [
        ("SELECT v FROM r WHERE g = 1", "uncovered index hit"),
        (
            "SELECT v FROM r WHERE g = 1 LIMIT 1",
            "uncovered index limit",
        ),
        (
            "SELECT v FROM r WHERE g >= 1 AND g < 5 AND g <> 2",
            "uncovered index residual",
        ),
    ] {
        expect_resource_limit(&mut c, sql, context)?;
    }
    {
        let mut tx = c.transaction(Mode::ReadWrite)?;
        let error = tx
            .query_optional("SELECT v FROM t WHERE k = $1", &[ValueRef::Bytea(&key)])
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ResourceLimit);
        assert_eq!(error.sqlstate(), Some("54000"));
        tx.rollback()?;
    }
    // The ordinary cursor path through `single_point` must charge the live keys
    // for a hit and a miss in a read-write transaction. The rejection can
    // surface while opening the cursor or on its first pull, so accept either.
    for (param, context) in [
        (&key, "read-write point hit"),
        (&missing, "read-write point miss"),
    ] {
        let mut tx = c.transaction(Mode::ReadWrite)?;
        let rejected = {
            match tx.query("SELECT v FROM t WHERE k = $1", &[ValueRef::Bytea(param)]) {
                Ok(mut rows) => rows.next_row().unwrap_err(),
                Err(error) => error,
            }
        };
        assert_eq!(rejected.kind(), ErrorKind::ResourceLimit, "{context}");
        assert_eq!(rejected.sqlstate(), Some("54000"), "{context}");
        tx.rollback()?;
    }
    // The fast-path miss must be bounded before the lookup as well.
    let error = c
        .query_optional("SELECT k FROM t WHERE k = $1", &[ValueRef::Bytea(&missing)])
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ResourceLimit);
    assert_eq!(error.sqlstate(), Some("54000"));
    assert_eq!(db.stats().active_readers, 0);
    drop(c);
    db.close()?;

    // MQ-0182 / IC-10: while the pinned lookup still holds the native key, the
    // encoded row joins both key forms. At 12,025 and 14,000 the logical key
    // passes the pre-lookup charge but the in-lookup combination overflows.
    for cap in [12_025usize, 14_000] {
        let mut options = mqlite::DatabaseOptions::default();
        options.statement_memory_limit = cap;
        let db = Database::open(&path, options)?;
        let mut c = db.connect()?;
        expect_param_resource_limit(
            &mut c,
            "SELECT v FROM t WHERE k = $1",
            &[ValueRef::Bytea(&key)],
            "in-lookup encoded row",
        )?;
        drop(c);
        db.close()?;
    }

    // Both key forms and the encoded row fit at 15,000? No: the in-lookup
    // combination still overflows, and the owned projection of the large key
    // overflows further. Exercise the autocommit fast path and the read-write
    // overlay callback, cold and repeated.
    let mut middle = mqlite::DatabaseOptions::default();
    middle.statement_memory_limit = 15_000;
    let db = Database::open(&path, middle)?;
    let mut c = db.connect()?;
    for _ in 0..2 {
        let error = c
            .query_optional("SELECT k FROM t WHERE k = $1", &[ValueRef::Bytea(&key)])
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ResourceLimit);
        assert_eq!(error.sqlstate(), Some("54000"));
    }
    expect_param_resource_limit(
        &mut c,
        "SELECT v FROM t WHERE k = $1",
        &[ValueRef::Bytea(&key)],
        "in-lookup encoded row at 15,000",
    )?;
    for (sql, context) in [
        ("SELECT k FROM w WHERE k = $1", "covered unique projection"),
        ("SELECT v FROM w WHERE k = $1", "uncovered unique lookup"),
    ] {
        expect_param_resource_limit(&mut c, sql, &[ValueRef::Bytea(&key)], context)?;
    }
    {
        let mut tx = c.transaction(Mode::ReadWrite)?;
        let error = tx
            .query_optional("SELECT k FROM t WHERE k = $1", &[ValueRef::Bytea(&key)])
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ResourceLimit);
        assert_eq!(error.sqlstate(), Some("54000"));
        tx.rollback()?;
    }
    drop(c);
    db.close()?;

    // Prime the point cache with a narrow hit, then reject a wide projection
    // through the cached callback at the same cap.
    let mut warm = mqlite::DatabaseOptions::default();
    warm.statement_memory_limit = 16_000;
    let db = Database::open(&path, warm)?;
    let mut c = db.connect()?;
    assert_eq!(
        c.query_optional("SELECT v FROM t WHERE k = $1", &[ValueRef::Bytea(&key)])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(7))
    );
    for _ in 0..2 {
        let error = c
            .query_optional("SELECT k FROM t WHERE k = $1", &[ValueRef::Bytea(&key)])
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ResourceLimit);
        assert_eq!(error.sqlstate(), Some("54000"));
    }
    // The pinned path released the native key with `read_pinned`, so field
    // descriptors alone must not re-charge it: a wide narrow-column projection
    // fits beside the logical key and the encoded row.
    let mut wide = String::from("SELECT ");
    for slot in 0..128 {
        if slot != 0 {
            wide.push(',');
        }
        wide.push('v');
    }
    wide.push_str(" FROM t WHERE k = $1");
    {
        let mut rows = c.query(wide.as_str(), &[ValueRef::Bytea(&key)])?;
        let row = rows.next_row()?.unwrap();
        assert_eq!(row.get(0), Some(ValueRef::Integer(7)));
        assert_eq!(row.get(127), Some(ValueRef::Integer(7)));
        assert!(rows.next_row()?.is_none());
    }
    drop(c);
    db.close()?;

    // With room the same paths return the expected row or empty result.
    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 30_000;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    assert_eq!(
        c.query_optional("SELECT v FROM t WHERE k = $1", &[ValueRef::Bytea(&key)])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(7))
    );
    assert!(
        c.query_optional("SELECT v FROM t WHERE k = $1", &[ValueRef::Bytea(&missing)])?
            .is_none()
    );
    assert_eq!(
        c.query_optional("SELECT v + 0 FROM t WHERE k = $1", &[ValueRef::Bytea(&key)])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(7))
    );
    {
        let mut rows = c.query("SELECT v FROM t WHERE k = $1", &[ValueRef::Bytea(&key)])?;
        assert_eq!(rows.next_row()?.unwrap().get(0), Some(ValueRef::Integer(7)));
        assert!(rows.next_row()?.is_none());
    }
    {
        let mut tx = c.transaction(Mode::ReadWrite)?;
        assert_eq!(
            tx.query_optional("SELECT v FROM t WHERE k = $1", &[ValueRef::Bytea(&key)])?
                .unwrap()
                .get(0),
            Some(ValueRef::Integer(7))
        );
        tx.rollback()?;
    }
    // The ordinary read-write cursor returns the hit and exhausts cleanly on a
    // miss at a roomy cap.
    {
        let mut tx = c.transaction(Mode::ReadWrite)?;
        let mut rows = tx.query("SELECT v FROM t WHERE k = $1", &[ValueRef::Bytea(&key)])?;
        assert_eq!(rows.next_row()?.unwrap().get(0), Some(ValueRef::Integer(7)));
        assert!(rows.next_row()?.is_none());
        drop(rows);
        let mut rows = tx.query("SELECT v FROM t WHERE k = $1", &[ValueRef::Bytea(&missing)])?;
        assert!(rows.next_row()?.is_none());
        drop(rows);
        tx.rollback()?;
    }
    assert_eq!(
        c.query_optional("SELECT id FROM w WHERE k = $1", &[ValueRef::Bytea(&key)])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(1))
    );
    assert!(
        c.query_optional(
            "SELECT id FROM w WHERE k = $1",
            &[ValueRef::Bytea(&missing)]
        )?
        .is_none()
    );
    assert_eq!(
        c.query_optional("SELECT v FROM w WHERE k = $1", &[ValueRef::Bytea(&key)])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(9))
    );
    assert_eq!(
        c.query_optional("SELECT v FROM r WHERE g = 1", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(11))
    );
    {
        let mut rows = c.query("SELECT v FROM r WHERE g = 1 LIMIT 1", &[])?;
        assert_eq!(
            rows.next_row()?.unwrap().get(0),
            Some(ValueRef::Integer(11))
        );
        assert!(rows.next_row()?.is_none());
    }
    assert_eq!(
        c.query_optional("SELECT k FROM t WHERE k = $1", &[ValueRef::Bytea(&key)])?
            .unwrap()
            .get(0),
        Some(ValueRef::Bytea(&key))
    );
    drop(c);
    db.close()?;
    Ok(())
}

#[test]
fn conflict_probes_charge_live_lookup_keys_before_deciding() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("conflicts");
    let key = vec![0u8; 3000];
    {
        let db = Database::create_new(&path, Default::default())?;
        let mut c = db.connect()?;
        c.execute("CREATE TABLE p(k BYTEA PRIMARY KEY, v INTEGER)", &[])?;
        c.execute("INSERT INTO p VALUES ($1, 1)", &[ValueRef::Bytea(&key)])?;
        c.execute(
            "CREATE TABLE s(id INTEGER PRIMARY KEY, k BYTEA NOT NULL UNIQUE, v INTEGER)",
            &[],
        )?;
        c.execute("INSERT INTO s VALUES (1, $1, 1)", &[ValueRef::Bytea(&key)])?;
        c.execute(
            "CREATE TABLE o(id INTEGER PRIMARY KEY, a BYTEA NOT NULL UNIQUE, b INTEGER NOT NULL UNIQUE, v INTEGER)",
            &[],
        )?;
        c.execute(
            "INSERT INTO o VALUES (1, $1, 5, 1)",
            &[ValueRef::Bytea(&key)],
        )?;
        drop(c);
        db.close()?;
    }

    // MQ-0178: duplicate probes must be charged before taking the DO NOTHING
    // continue branch or raising the unique violation.
    let mut tight = mqlite::DatabaseOptions::default();
    tight.statement_memory_limit = 4_000;
    let db = Database::open(&path, tight)?;
    let mut c = db.connect()?;
    for (sql, context) in [
        (
            "INSERT INTO p VALUES ($1, 2) ON CONFLICT (k) DO NOTHING",
            "primary arbiter DO NOTHING",
        ),
        (
            "INSERT INTO s VALUES (2, $1, 2) ON CONFLICT (k) DO NOTHING",
            "secondary arbiter DO NOTHING",
        ),
        (
            "INSERT INTO p VALUES ($1, 2) ON CONFLICT (k) DO UPDATE SET v = 99",
            "primary arbiter DO UPDATE",
        ),
        ("INSERT INTO p VALUES ($1, 2)", "plain primary duplicate"),
        (
            "INSERT INTO o VALUES (2, $1, 6, 2) ON CONFLICT (b) DO NOTHING",
            "non-arbiter unique conflict",
        ),
    ] {
        expect_execute_param_resource_limit(&mut c, sql, &[ValueRef::Bytea(&key)], context)?;
    }
    drop(c);
    db.close()?;

    // The primary-arbiter clone and its native lookup form must be charged;
    // 19,000 bytes is below their combined peak but above the pre-clone sum.
    let mut mid = mqlite::DatabaseOptions::default();
    mid.statement_memory_limit = 19_000;
    let db = Database::open(&path, mid)?;
    let mut c = db.connect()?;
    expect_execute_param_resource_limit(
        &mut c,
        "INSERT INTO p VALUES ($1, 2) ON CONFLICT (k) DO UPDATE SET v = 99",
        &[ValueRef::Bytea(&key)],
        "primary arbiter clone",
    )?;
    assert_eq!(
        c.query_optional("SELECT v FROM p WHERE k = $1", &[ValueRef::Bytea(&key)])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(1))
    );
    drop(c);
    db.close()?;

    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 31_000;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    assert_eq!(
        c.execute(
            "INSERT INTO p VALUES ($1, 2) ON CONFLICT (k) DO NOTHING",
            &[ValueRef::Bytea(&key)]
        )?,
        0
    );
    assert_eq!(
        c.execute(
            "INSERT INTO s VALUES (2, $1, 2) ON CONFLICT (k) DO NOTHING",
            &[ValueRef::Bytea(&key)]
        )?,
        0
    );
    for (sql, _) in [
        ("INSERT INTO p VALUES ($1, 2)", "plain"),
        (
            "INSERT INTO o VALUES (2, $1, 6, 2) ON CONFLICT (b) DO NOTHING",
            "other unique",
        ),
    ] {
        let error = c.execute(sql, &[ValueRef::Bytea(&key)]).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::UniqueViolation, "{sql}");
        assert_eq!(error.sqlstate(), Some("23505"), "{sql}");
    }
    assert_eq!(
        c.query_optional("SELECT v FROM p WHERE k = $1", &[ValueRef::Bytea(&key)])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(1))
    );
    assert_eq!(
        c.query_optional("SELECT v FROM s WHERE id = 1", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(1))
    );
    assert_eq!(
        c.query_optional("SELECT v FROM o WHERE id = 1", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(1))
    );
    assert_eq!(
        c.execute(
            "INSERT INTO p VALUES ($1, 2) ON CONFLICT (k) DO UPDATE SET v = 99",
            &[ValueRef::Bytea(&key)]
        )?,
        1
    );
    assert_eq!(
        c.query_optional("SELECT v FROM p WHERE k = $1", &[ValueRef::Bytea(&key)])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(99))
    );
    drop(c);
    db.close()?;

    // A DO UPDATE conflict target reaches `conflict_row` with distinct primary
    // keys and a duplicate secondary unique key.
    let path = dir.path().join("conflict_update");
    {
        let db = Database::create_new(&path, Default::default())?;
        let mut c = db.connect()?;
        c.execute(
            "CREATE TABLE u(id INTEGER PRIMARY KEY, k BYTEA NOT NULL UNIQUE, v INTEGER)",
            &[],
        )?;
        c.execute("INSERT INTO u VALUES (1, $1, 1)", &[ValueRef::Bytea(&key)])?;
        drop(c);
        db.close()?;
    }
    let mut tight = mqlite::DatabaseOptions::default();
    tight.statement_memory_limit = 10_000;
    let db = Database::open(&path, tight)?;
    let mut c = db.connect()?;
    let error = c
        .execute(
            "INSERT INTO u VALUES (2, $1, 2) ON CONFLICT (k) DO UPDATE SET v = 99",
            &[ValueRef::Bytea(&key)],
        )
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ResourceLimit);
    assert_eq!(error.sqlstate(), Some("54000"));
    assert_eq!(
        c.query_optional("SELECT v FROM u WHERE id = 1", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(1))
    );
    drop(c);
    db.close()?;

    // Once the secondary probe key is dropped, only the owner and its native
    // lookup form stay live; the old probe charge must not cause a false
    // rejection at 18,000 bytes.
    let mut middle = mqlite::DatabaseOptions::default();
    middle.statement_memory_limit = 18_000;
    let db = Database::open(&path, middle)?;
    let mut c = db.connect()?;
    assert_eq!(
        c.execute(
            "INSERT INTO u VALUES (2, $1, 2) ON CONFLICT (k) DO UPDATE SET v = 99",
            &[ValueRef::Bytea(&key)]
        )?,
        1
    );
    assert_eq!(
        c.query_optional("SELECT v FROM u WHERE id = 1", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(99))
    );
    assert!(
        c.query_optional("SELECT v FROM u WHERE id = 2", &[])?
            .is_none()
    );
    drop(c);
    db.close()?;

    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 30_000;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    assert_eq!(
        c.execute(
            "INSERT INTO u VALUES (2, $1, 2) ON CONFLICT (k) DO UPDATE SET v = 99",
            &[ValueRef::Bytea(&key)]
        )?,
        1
    );
    assert_eq!(
        c.query_optional("SELECT v FROM u WHERE id = 1", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(99))
    );
    assert!(
        c.query_optional("SELECT v FROM u WHERE id = 2", &[])?
            .is_none()
    );
    drop(c);
    db.close()?;
    Ok(())
}

#[test]
fn filtered_point_update_charges_the_decoded_row_and_lookup_key() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("filtered_point");
    let key = vec![0u8; 3000];
    let columns: String = (0..500).map(|slot| format!(", c{slot} INTEGER")).collect();
    {
        let db = Database::create_new(&path, Default::default())?;
        let mut c = db.connect()?;
        c.execute(
            format!("CREATE TABLE many(k BYTEA PRIMARY KEY{columns})").as_str(),
            &[],
        )?;
        c.execute("INSERT INTO many(k) VALUES ($1)", &[ValueRef::Bytea(&key)])?;
        drop(c);
        db.close()?;
    }

    // The 501-value decoded row owns about 19,000 bytes beside the 12,021-byte
    // logical and native key forms. The lookup must reject before the residual
    // predicate can filter the row out and return Ok(0).
    let mut tight = mqlite::DatabaseOptions::default();
    tight.statement_memory_limit = 30_000;
    let db = Database::open(&path, tight)?;
    let mut c = db.connect()?;
    expect_execute_param_resource_limit(
        &mut c,
        "UPDATE many SET c1 = 1 WHERE k = $1 AND c0 = 0",
        &[ValueRef::Bytea(&key)],
        "filtered decoded row",
    )?;
    drop(c);
    db.close()?;

    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 37_000;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    assert_eq!(
        c.execute(
            "UPDATE many SET c1 = 1 WHERE k = $1 AND c0 = 0",
            &[ValueRef::Bytea(&key)]
        )?,
        0
    );
    Ok(())
}

#[test]
fn secondary_conflict_probes_charge_the_stored_owner_key() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("conflict_owner");
    let key = vec![0u8; 3000];
    {
        let db = Database::create_new(&path, Default::default())?;
        let mut c = db.connect()?;
        c.execute(
            "CREATE TABLE u2(p BYTEA PRIMARY KEY, s BYTEA NOT NULL UNIQUE, v INTEGER)",
            &[],
        )?;
        c.execute(
            "INSERT INTO u2 VALUES ($1, $1, 1)",
            &[ValueRef::Bytea(&key)],
        )?;
        c.execute(
            "CREATE TABLE u3(p BYTEA PRIMARY KEY, s INTEGER NOT NULL UNIQUE, v INTEGER)",
            &[],
        )?;
        c.execute("INSERT INTO u3 VALUES ($1, 1, 1)", &[ValueRef::Bytea(&key)])?;
        c.execute(
            "CREATE TABLE u4(p INTEGER PRIMARY KEY, s INTEGER UNIQUE, payload TEXT, v INTEGER)",
            &[],
        )?;
        c.execute(
            "INSERT INTO u4 VALUES (1, 1, $1, 1)",
            &[ValueRef::Text(&"x".repeat(3000))],
        )?;
        drop(c);
        db.close()?;
    }

    // The stored index value carries the existing row's large primary suffix,
    // and it stays borrowed beside the copied owner key, the probe key and the
    // candidate row. The four-way peak exceeds 25,000 bytes.
    let mut tight = mqlite::DatabaseOptions::default();
    tight.statement_memory_limit = 25_000;
    let db = Database::open(&path, tight)?;
    let mut c = db.connect()?;
    expect_execute_param_resource_limit(
        &mut c,
        "INSERT INTO u2 VALUES ($2, $1, 2) ON CONFLICT (s) DO UPDATE SET v = 99",
        &[ValueRef::Bytea(&key), ValueRef::Bytea(b"short")],
        "secondary arbiter stored owner",
    )?;
    assert_eq!(
        c.query_optional("SELECT v FROM u2 WHERE p = $1", &[ValueRef::Bytea(&key)])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(1))
    );
    drop(c);
    db.close()?;

    // With a small arbiter key, the encoded owner fetch fits but the encoded
    // and decoded 3,000-byte owner row together exceed 5,000 bytes.
    let mut owner_tight = mqlite::DatabaseOptions::default();
    owner_tight.statement_memory_limit = 5_000;
    let db = Database::open(&path, owner_tight)?;
    let mut c = db.connect()?;
    expect_execute_param_resource_limit(
        &mut c,
        "INSERT INTO u4 VALUES (2, 1, '', 99) ON CONFLICT (s) DO UPDATE SET payload = EXCLUDED.payload, v = EXCLUDED.v",
        &[],
        "encoded and decoded conflict owner",
    )?;
    expect_execute_param_resource_limit(
        &mut c,
        "INSERT INTO u3 VALUES ($1, 1, 2) ON CONFLICT (s) DO UPDATE SET v = 99",
        &[ValueRef::Bytea(b"short")],
        "conflict-owner row at 5,000",
    )?;
    drop(c);
    db.close()?;

    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 37_000;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    assert_eq!(
        c.execute(
            "INSERT INTO u2 VALUES ($2, $1, 2) ON CONFLICT (s) DO UPDATE SET v = 99",
            &[ValueRef::Bytea(&key), ValueRef::Bytea(b"short")],
        )?,
        1
    );
    assert_eq!(
        c.query_optional("SELECT v FROM u2 WHERE p = $1", &[ValueRef::Bytea(&key)])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(99))
    );
    assert_eq!(c.execute("INSERT INTO u4 VALUES (2, 1, '', 99) ON CONFLICT (s) DO UPDATE SET payload = EXCLUDED.payload, v = EXCLUDED.v", &[])?, 1);
    assert_eq!(
        c.query_optional("SELECT v FROM u4 WHERE p = 1", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(99))
    );
    assert_eq!(
        c.execute(
            "INSERT INTO u3 VALUES ($1, 1, 2) ON CONFLICT (s) DO UPDATE SET v = 99",
            &[ValueRef::Bytea(b"short")],
        )?,
        1
    );
    assert_eq!(
        c.query_optional("SELECT v FROM u3 WHERE p = $1", &[ValueRef::Bytea(&key)])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(99))
    );
    Ok(())
}

#[test]
fn create_index_charges_the_source_key_copy_and_decoded_row() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("create_index");
    let key = vec![0u8; 3000];
    {
        let db = Database::create_new(&path, Default::default())?;
        let mut c = db.connect()?;
        c.execute("CREATE TABLE ci(k BYTEA PRIMARY KEY, s TEXT)", &[])?;
        c.execute("INSERT INTO ci VALUES ($1, 'x')", &[ValueRef::Bytea(&key)])?;
        drop(c);
        db.close()?;
    }

    // The iterator's native key, the cursor's logical key buffer, the borrowed
    // encoded entry, the decoded row and the key copy returned to the caller are
    // all live while the secondary entry is generated. At 15,000 bytes only the
    // pre-decode combination of the two source keys and the encoded value is
    // over budget; at 20,000 the full callback peak still exceeds the cap.
    for cap in [10_000usize, 15_000, 20_000] {
        let mut options = mqlite::DatabaseOptions::default();
        options.statement_memory_limit = cap;
        let db = Database::open(&path, options)?;
        let mut c = db.connect()?;
        let error = c
            .execute("CREATE UNIQUE INDEX ci_s ON ci(s)", &[])
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ResourceLimit, "at {cap}");
        assert_eq!(error.sqlstate(), Some("54000"), "at {cap}");
        // The failed DDL left no catalog object; the statement is still executable.
        assert!(c.table_names()?.iter().any(|name| name == "ci"));
        drop(c);
        db.close()?;
    }

    // The whole peak must fit before the build succeeds.
    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 30_000;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    assert_eq!(c.execute("CREATE UNIQUE INDEX ci_s ON ci(s)", &[])?, 0);
    assert_eq!(
        c.query_optional("SELECT k FROM ci WHERE s = 'x'", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::Bytea(&key))
    );
    Ok(())
}

#[test]
fn hash_join_miss_charges_the_retained_probe_key() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("hash_miss");
    let outer = "a".repeat(3000);
    {
        let db = Database::create_new(&path, Default::default())?;
        let mut c = db.connect()?;
        c.execute("CREATE TABLE o(id INTEGER PRIMARY KEY, v TEXT)", &[])?;
        c.execute("CREATE TABLE i(id INTEGER PRIMARY KEY, k TEXT)", &[])?;
        c.execute("INSERT INTO o VALUES (1, $1)", &[ValueRef::Text(&outer)])?;
        c.execute("INSERT INTO i VALUES (1, 'zzz')", &[])?;
        drop(c);
        db.close()?;
    }
    let sql = "SELECT o.v FROM o JOIN i ON o.v = i.k";

    // The probe key is sized before it is cloned. When the miss does not fit
    // beside the built table, the join releases that table and replays as a
    // nested loop, which fits narrowly and still returns no rows.
    let mut tight = mqlite::DatabaseOptions::default();
    tight.statement_memory_limit = 4_800;
    let db = Database::open(&path, tight)?;
    let mut c = db.connect()?;
    if let Some(ValueRef::Text(plan)) = c
        .query_optional("EXPLAIN SELECT o.v FROM o JOIN i ON o.v = i.k", &[])?
        .unwrap()
        .get(0)
    {
        assert!(plan.contains("HashJoin"), "expected HashJoin: {plan}");
    }
    {
        let mut rows = c.query(sql, &[])?;
        assert!(rows.next_row()?.is_none());
        assert!(rows.next_row()?.is_none());
    }
    drop(c);
    db.close()?;

    // A cap that cannot hold even the outer row after fallback still reports a
    // resource error instead of silently returning the wrong result.
    let mut extreme = mqlite::DatabaseOptions::default();
    extreme.statement_memory_limit = 2_000;
    let db = Database::open(&path, extreme)?;
    let mut c = db.connect()?;
    expect_resource_limit(&mut c, sql, "hash-join cannot fit")?;
    drop(c);
    db.close()?;

    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 7_000;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    let mut rows = c.query(sql, &[])?;
    assert!(rows.next_row()?.is_none());
    Ok(())
}

#[test]
fn primary_point_updates_charge_overlapping_keys_and_rows() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("point_updates");
    let key = vec![0u8; 3000];
    {
        let db = Database::create_new(&path, Default::default())?;
        let mut c = db.connect()?;
        for (table, definition) in [
            ("fixed", "n INTEGER"),
            ("same", "s TEXT"),
            ("checked", "n INTEGER, CHECK (n >= 0)"),
            ("returning", "n INTEGER"),
            ("changed", "s TEXT"),
        ] {
            c.execute(
                format!("CREATE TABLE {table}(k BYTEA PRIMARY KEY, {definition})").as_str(),
                &[],
            )?;
        }
        c.execute("INSERT INTO fixed VALUES ($1, 1)", &[ValueRef::Bytea(&key)])?;
        c.execute(
            "INSERT INTO same VALUES ($1, 'same')",
            &[ValueRef::Bytea(&key)],
        )?;
        c.execute(
            "INSERT INTO checked VALUES ($1, 1)",
            &[ValueRef::Bytea(&key)],
        )?;
        c.execute(
            "INSERT INTO returning VALUES ($1, 1)",
            &[ValueRef::Bytea(&key)],
        )?;
        c.execute(
            "INSERT INTO changed VALUES ($1, 'same')",
            &[ValueRef::Bytea(&key)],
        )?;
        // A secondary index on the assigned column makes the statement
        // key-changing; a non-fixed value additionally bypasses the in-place
        // raw patch, so this update takes `modify_primary_point`.
        c.execute("CREATE TABLE indexed(k BYTEA PRIMARY KEY, n INTEGER)", &[])?;
        c.execute("CREATE INDEX indexed_n ON indexed(n)", &[])?;
        c.execute(
            "INSERT INTO indexed VALUES ($1, 1)",
            &[ValueRef::Bytea(&key)],
        )?;
        c.execute(
            "CREATE TABLE indexed_text(k BYTEA PRIMARY KEY, s TEXT)",
            &[],
        )?;
        c.execute("CREATE INDEX indexed_text_s ON indexed_text(s)", &[])?;
        c.execute(
            "INSERT INTO indexed_text VALUES ($1, 'same')",
            &[ValueRef::Bytea(&key)],
        )?;
        drop(c);
        db.close()?;
    }

    // MQ-0179: the caller key, native lookup key and reconstructed comparison
    // key coexist, so these updates exceed 6,400 bytes before any write.
    let mut tight = mqlite::DatabaseOptions::default();
    tight.statement_memory_limit = 6_400;
    let db = Database::open(&path, tight)?;
    let mut c = db.connect()?;
    for (sql, context) in [
        (
            "UPDATE fixed SET n = n + 1 WHERE k = $1",
            "fixed-width value change",
        ),
        ("UPDATE same SET s = s WHERE k = $1", "same-value non-fixed"),
        ("UPDATE checked SET n = n + 1 WHERE k = $1", "CHECK path"),
        ("UPDATE checked SET n = n WHERE k = $1", "CHECK same-value"),
        (
            "UPDATE indexed_text SET s = 'y' WHERE k = $1",
            "non-fixed indexed path",
        ),
    ] {
        expect_execute_param_resource_limit(&mut c, sql, &[ValueRef::Bytea(&key)], context)?;
    }
    expect_param_resource_limit(
        &mut c,
        "UPDATE returning SET n = n + 1 WHERE k = $1 RETURNING n",
        &[ValueRef::Bytea(&key)],
        "RETURNING path",
    )?;
    expect_param_resource_limit(
        &mut c,
        "UPDATE returning SET n = n WHERE k = $1 RETURNING n",
        &[ValueRef::Bytea(&key)],
        "RETURNING same-value path",
    )?;
    // A point-update miss still holds the caller key and its native lookup
    // form, so it must be rejected before storage is touched.
    let mut missing = key.clone();
    missing[0] = 1;
    for (sql, context) in [
        (
            "UPDATE fixed SET n = n + 1 WHERE k = $1",
            "fixed-width miss",
        ),
        ("UPDATE changed SET s = 'x' WHERE k = $1", "non-fixed miss"),
    ] {
        expect_execute_param_resource_limit(&mut c, sql, &[ValueRef::Bytea(&missing)], context)?;
    }
    drop(c);
    db.close()?;

    // Value-changing non-fixed updates only expose the omitted overlap at a
    // wider cap: the keys and row coexist beyond 12,500 bytes.
    let mut middle = mqlite::DatabaseOptions::default();
    middle.statement_memory_limit = 12_500;
    let db = Database::open(&path, middle)?;
    let mut c = db.connect()?;
    expect_execute_param_resource_limit(
        &mut c,
        "UPDATE changed SET s = 'changed' WHERE k = $1",
        &[ValueRef::Bytea(&key)],
        "value-changing non-fixed",
    )?;
    expect_execute_param_resource_limit(
        &mut c,
        "UPDATE indexed SET n = n + 1 WHERE k = $1",
        &[ValueRef::Bytea(&key)],
        "secondary-indexed non-fixed",
    )?;
    expect_execute_param_resource_limit(
        &mut c,
        "UPDATE indexed_text SET s = 'y' WHERE k = $1",
        &[ValueRef::Bytea(&key)],
        "non-fixed primary-point path",
    )?;
    drop(c);
    db.close()?;

    // IC-5: the encoded entry and its decoded copy stay live beside both key
    // forms, so a value-changing non-fixed update also exceeds 16,000 bytes.
    let mut overlap = mqlite::DatabaseOptions::default();
    overlap.statement_memory_limit = 16_000;
    let db = Database::open(&path, overlap)?;
    let mut c = db.connect()?;
    expect_execute_param_resource_limit(
        &mut c,
        "UPDATE changed SET s = 'changed' WHERE k = $1",
        &[ValueRef::Bytea(&key)],
        "encoded and decoded row overlap",
    )?;
    drop(c);
    db.close()?;

    // Every failed mutation left its row unchanged.
    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 30_000;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    for (sql, expected) in [
        (
            "SELECT n FROM fixed WHERE k = $1",
            Some(ValueRef::Integer(1)),
        ),
        (
            "SELECT s FROM same WHERE k = $1",
            Some(ValueRef::Text("same")),
        ),
        (
            "SELECT n FROM checked WHERE k = $1",
            Some(ValueRef::Integer(1)),
        ),
        (
            "SELECT n FROM returning WHERE k = $1",
            Some(ValueRef::Integer(1)),
        ),
        (
            "SELECT s FROM changed WHERE k = $1",
            Some(ValueRef::Text("same")),
        ),
        (
            "SELECT s FROM indexed_text WHERE k = $1",
            Some(ValueRef::Text("same")),
        ),
    ] {
        assert_eq!(
            c.query_optional(sql, &[ValueRef::Bytea(&key)])?
                .unwrap()
                .get(0),
            expected,
            "{sql}"
        );
    }

    // A same-value update still counts its match on the CHECK path, and the
    // RETURNING path exposes the unchanged value.
    assert_eq!(
        c.execute(
            "UPDATE checked SET n = n WHERE k = $1",
            &[ValueRef::Bytea(&key)]
        )?,
        1
    );
    {
        let mut rows = c.query(
            "UPDATE returning SET n = n WHERE k = $1 RETURNING n",
            &[ValueRef::Bytea(&key)],
        )?;
        assert_eq!(rows.next_row()?.unwrap().get(0), Some(ValueRef::Integer(1)));
        assert!(rows.next_row()?.is_none());
    }

    assert_eq!(
        c.execute(
            "UPDATE fixed SET n = n + 1 WHERE k = $1",
            &[ValueRef::Bytea(&key)]
        )?,
        1
    );
    assert_eq!(
        c.query_optional("SELECT n FROM fixed WHERE k = $1", &[ValueRef::Bytea(&key)])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(2))
    );
    // A same-value update still counts its match.
    assert_eq!(
        c.execute(
            "UPDATE same SET s = s WHERE k = $1",
            &[ValueRef::Bytea(&key)]
        )?,
        1
    );
    assert_eq!(
        c.query_optional("SELECT s FROM same WHERE k = $1", &[ValueRef::Bytea(&key)])?
            .unwrap()
            .get(0),
        Some(ValueRef::Text("same"))
    );
    assert_eq!(
        c.execute(
            "UPDATE checked SET n = n + 1 WHERE k = $1",
            &[ValueRef::Bytea(&key)]
        )?,
        1
    );
    {
        let mut rows = c.query(
            "UPDATE returning SET n = n + 1 WHERE k = $1 RETURNING n",
            &[ValueRef::Bytea(&key)],
        )?;
        assert_eq!(rows.next_row()?.unwrap().get(0), Some(ValueRef::Integer(2)));
        assert!(rows.next_row()?.is_none());
    }
    assert_eq!(
        c.execute(
            "UPDATE changed SET s = 'changed' WHERE k = $1",
            &[ValueRef::Bytea(&key)]
        )?,
        1
    );
    assert_eq!(
        c.query_optional(
            "SELECT s FROM changed WHERE k = $1",
            &[ValueRef::Bytea(&key)]
        )?
        .unwrap()
        .get(0),
        Some(ValueRef::Text("changed"))
    );
    assert_eq!(
        c.execute(
            "UPDATE indexed_text SET s = 'y' WHERE k = $1",
            &[ValueRef::Bytea(&key)]
        )?,
        1
    );
    assert_eq!(
        c.query_optional(
            "SELECT s FROM indexed_text WHERE k = $1",
            &[ValueRef::Bytea(&key)]
        )?
        .unwrap()
        .get(0),
        Some(ValueRef::Text("y"))
    );
    // The caller key stays live beside each returned value.
    expect_param_resource_limit(
        &mut c,
        "UPDATE same SET s = s WHERE k = $1 RETURNING k, k, k, k, k, k, k, k",
        &[ValueRef::Bytea(&key)],
        "RETURNING key overlap",
    )?;
    drop(c);
    db.close()?;

    // Rebuilding the secondary index keys adds their native forms beside the
    // retained row and caller key. The raw row and reconstructed key released
    // by `with_value` must not be charged during the rewrite, so this update
    // fits in 30,000 bytes even though its in-callback peak is larger.
    let mut wide = mqlite::DatabaseOptions::default();
    wide.statement_memory_limit = 30_000;
    let db = Database::open(&path, wide)?;
    let mut c = db.connect()?;
    assert_eq!(
        c.execute(
            "UPDATE indexed SET n = n + 1 WHERE k = $1",
            &[ValueRef::Bytea(&key)]
        )?,
        1
    );
    assert_eq!(
        c.query_optional(
            "SELECT n FROM indexed WHERE k = $1",
            &[ValueRef::Bytea(&key)]
        )?
        .unwrap()
        .get(0),
        Some(ValueRef::Integer(2))
    );
    drop(c);
    db.close()?;
    Ok(())
}

#[test]
fn index_builds_charge_generated_secondary_keys() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let key = vec![0u8; 3000];

    for (name, build, duplicate) in [
        (
            "ordinary",
            "CREATE INDEX idx ON t(v)",
            "INSERT INTO t VALUES (2, $1)",
        ),
        (
            "unique",
            "CREATE UNIQUE INDEX idx ON t(v)",
            "INSERT INTO t VALUES (2, $1)",
        ),
    ] {
        let path = dir.path().join(name);
        {
            let db = Database::create_new(&path, Default::default())?;
            let mut c = db.connect()?;
            c.execute(
                "CREATE TABLE t(id INTEGER PRIMARY KEY, v BYTEA NOT NULL)",
                &[],
            )?;
            c.execute("INSERT INTO t VALUES (1, $1)", &[ValueRef::Bytea(&key)])?;
            drop(c);
            db.close()?;
        }

        // MQ-0180: the generated 6,010-byte logical key and its 6,011-byte
        // native form are charged beside the decoded row and primary key.
        for cap in [4_000usize, 10_000] {
            let mut options = mqlite::DatabaseOptions::default();
            options.statement_memory_limit = cap;
            let db = Database::open(&path, options)?;
            let mut c = db.connect()?;
            let error = c.execute(build, &[]).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::ResourceLimit, "{name} at {cap}");
            assert_eq!(error.sqlstate(), Some("54000"), "{name} at {cap}");
            drop(c);
            db.close()?;
        }

        let mut options = mqlite::DatabaseOptions::default();
        options.statement_memory_limit = 30_000;
        let db = Database::open(&path, options)?;
        let mut c = db.connect()?;
        assert_eq!(c.execute(build, &[])?, 0, "{name}");
        assert_eq!(
            c.query_optional("SELECT id FROM t WHERE v = $1", &[ValueRef::Bytea(&key)])?
                .unwrap()
                .get(0),
            Some(ValueRef::Integer(1)),
            "{name}"
        );
        if name == "unique" {
            let error = c.execute(duplicate, &[ValueRef::Bytea(&key)]).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::UniqueViolation);
            assert_eq!(error.sqlstate(), Some("23505"));
        }
        drop(c);
        db.close()?;
    }
    Ok(())
}

#[test]
fn hash_join_fallback_counts_the_retained_probe_key() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("hash_fallback");
    let join = "j".repeat(2000);
    let pad = "p".repeat(2000);
    {
        let db = Database::create_new(&path, Default::default())?;
        let mut c = db.connect()?;
        c.execute(
            "CREATE TABLE l(id INTEGER PRIMARY KEY, k TEXT, pad TEXT)",
            &[],
        )?;
        c.execute("CREATE TABLE r(id INTEGER PRIMARY KEY, k TEXT)", &[])?;
        for id in [1, 2] {
            c.execute(
                "INSERT INTO l VALUES ($1, $2, $3)",
                &[
                    ValueRef::Integer(id),
                    ValueRef::Text(&join),
                    ValueRef::Text(&pad),
                ],
            )?;
        }
        c.execute("INSERT INTO r VALUES (1, $1)", &[ValueRef::Text(&join)])?;
        drop(c);
        db.close()?;
    }

    let hash_sql = "SELECT l.id, l.pad FROM l JOIN r ON l.k = r.k ORDER BY l.id";
    let nested_sql = "SELECT l.id, l.pad FROM l JOIN r ON l.k <= r.k AND l.k >= r.k ORDER BY l.id";

    // MQ-0181: at the first-match boundary the retained probe key pushes the
    // candidate over the cap. The join must release its hash table, replay as a
    // nested loop and still return the same rows and multiplicity.
    let mut options = mqlite::DatabaseOptions::default();
    options.statement_memory_limit = 10_500;
    let db = Database::open(&path, options)?;
    let mut c = db.connect()?;
    let plan = c
        .query_optional(format!("EXPLAIN {hash_sql}").as_str(), &[])?
        .unwrap();
    assert!(
        matches!(plan.get(0), Some(ValueRef::Text(text)) if text.contains("HashJoin")),
        "expected a hash join plan"
    );
    fn collect(c: &mut mqlite::Connection, sql: &str) -> Result<Vec<Vec<Value>>> {
        let mut rows = c.query(sql, &[])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next_row()? {
            out.push(row.to_owned().values().to_vec());
        }
        Ok(out)
    }
    let hashed = collect(&mut c, hash_sql)?;
    assert_eq!(hashed.len(), 2);
    assert_eq!(hashed[0].first(), Some(&Value::Integer(1)));
    assert_eq!(hashed[1].first(), Some(&Value::Integer(2)));
    assert_eq!(hashed, collect(&mut c, nested_sql)?);
    drop(c);
    db.close()?;

    // IC-1: with a single matching outer row the pre-clone probe check itself
    // must release the table at 10,000 bytes and still return the row.
    let mut boundary = mqlite::DatabaseOptions::default();
    boundary.statement_memory_limit = 10_000;
    let db = Database::open(&path, boundary)?;
    let mut c = db.connect()?;
    let plan = c
        .query_optional(format!("EXPLAIN {hash_sql}").as_str(), &[])?
        .unwrap();
    assert!(
        matches!(plan.get(0), Some(ValueRef::Text(text)) if text.contains("HashJoin")),
        "expected a hash join plan"
    );
    let single = "SELECT l.id, l.pad FROM l JOIN r ON l.k = r.k WHERE l.id = 1 ORDER BY l.id";
    let row = collect(&mut c, single)?;
    assert_eq!(row.len(), 1);
    assert_eq!(row[0].first(), Some(&Value::Integer(1)));
    drop(c);
    db.close()?;

    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 64 * 1024;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    assert_eq!(collect(&mut c, hash_sql)?, collect(&mut c, nested_sql)?);
    drop(c);
    db.close()?;
    Ok(())
}

#[test]
fn three_source_join_replays_both_rows_after_releasing_deeper_tables() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("three_source_join");
    let join = "j".repeat(2000);
    let small_pad = "p".repeat(2000);
    let large_pad = "q".repeat(10000);
    {
        let db = Database::create_new(&path, Default::default())?;
        let mut c = db.connect()?;
        c.execute(
            "CREATE TABLE l(id INTEGER PRIMARY KEY, k TEXT, pad TEXT)",
            &[],
        )?;
        c.execute("CREATE TABLE r(id INTEGER PRIMARY KEY, k TEXT)", &[])?;
        c.execute("CREATE TABLE s(id INTEGER PRIMARY KEY, k TEXT)", &[])?;
        c.execute(
            "INSERT INTO l VALUES (1, $1, $2), (2, $1, $3)",
            &[
                ValueRef::Text(&join),
                ValueRef::Text(&small_pad),
                ValueRef::Text(&large_pad),
            ],
        )?;
        c.execute(
            "INSERT INTO r VALUES (1, $1), (2, 'unmatched')",
            &[ValueRef::Text(&join)],
        )?;
        c.execute("INSERT INTO s VALUES (1, $1)", &[ValueRef::Text(&join)])?;
        drop(c);
        db.close()?;
    }
    let sql = "SELECT l.id FROM l JOIN r ON l.k = r.k JOIN s ON l.k = s.k \
               WHERE l.pad IS NOT NULL ORDER BY l.id";
    let nested = "SELECT l.id FROM l JOIN r ON l.k <= r.k AND l.k >= r.k \
                  JOIN s ON l.k <= s.k AND l.k >= s.k \
                  WHERE l.pad IS NOT NULL ORDER BY l.id";
    fn collect(c: &mut mqlite::Connection, sql: &str) -> Result<Vec<Vec<Value>>> {
        let mut rows = c.query(sql, &[])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next_row()? {
            out.push(row.to_owned().values().to_vec());
        }
        Ok(out)
    }
    for (cap, scans, visits) in [(24_000usize, 4, 6), (40_000, 3, 5)] {
        let mut options = mqlite::DatabaseOptions::default();
        options.statement_memory_limit = cap;
        let db = Database::open(&path, options)?;
        let mut c = db.connect()?;
        let plan = c
            .query_optional(format!("EXPLAIN {sql}").as_str(), &[])?
            .unwrap();
        assert!(matches!(plan.get(0), Some(ValueRef::Text(text)) if text.contains("HashJoin")));
        let hashed = collect(&mut c, sql)?;
        assert_eq!(c.last_statement_stats().row_scans, scans, "at {cap}");
        // The unmatched extra row in r distinguishes replaying s from replaying r.
        assert_eq!(c.last_statement_stats().row_visits, visits, "at {cap}");
        assert_eq!(
            hashed,
            vec![vec![Value::Integer(1)], vec![Value::Integer(2)]],
            "at {cap}"
        );
        assert_eq!(hashed, collect(&mut c, nested)?, "at {cap}");
        drop(c);
        db.close()?;
    }
    Ok(())
}

#[test]
fn full_sort_releases_join_input_before_result_collection() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("full_sort_join");
    {
        let db = Database::create_new(&path, Default::default())?;
        let mut c = db.connect()?;
        c.execute("CREATE TABLE l(id INTEGER PRIMARY KEY, k INTEGER)", &[])?;
        c.execute("CREATE TABLE r(id INTEGER PRIMARY KEY, k INTEGER)", &[])?;
        c.execute("INSERT INTO r VALUES (1, 1)", &[])?;
        for id in 1..=30 {
            c.execute("INSERT INTO l VALUES ($1, 1)", &[ValueRef::Integer(id)])?;
        }
        drop(c);
        db.close()?;
    }

    let sql = "SELECT l.id FROM l JOIN r ON l.k = r.k ORDER BY l.id";
    // MQ-0183: 30 buffered rows occupy 3,360 bytes and their destination
    // headers another 720. The released hash input leaves the final check at
    // 4,080, inside the 4,200-byte cap.
    let mut options = mqlite::DatabaseOptions::default();
    options.statement_memory_limit = 4_200;
    let db = Database::open(&path, options)?;
    let mut c = db.connect()?;
    let plan = c
        .query_optional(format!("EXPLAIN {sql}").as_str(), &[])?
        .unwrap();
    assert!(
        matches!(plan.get(0), Some(ValueRef::Text(text)) if text.contains("HashJoin")),
        "expected a hash join plan"
    );
    let collect = |c: &mut mqlite::Connection| -> Result<Vec<Value>> {
        let mut rows = c.query(sql, &[])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next_row()? {
            out.push(row.to_owned().values()[0].clone());
        }
        Ok(out)
    };
    assert_eq!(
        collect(&mut c)?,
        (1..=30).map(Value::Integer).collect::<Vec<_>>()
    );
    drop(c);
    db.close()?;

    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 64 * 1024;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    assert_eq!(
        collect(&mut c)?,
        (1..=30).map(Value::Integer).collect::<Vec<_>>()
    );
    drop(c);
    db.close()?;
    Ok(())
}

#[test]
fn fixed_point_same_value_update_charges_the_expanded_key() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fixed_key");
    let key = vec![0u8; 3000];
    {
        let db = Database::create_new(&path, Default::default())?;
        let mut c = db.connect()?;
        c.execute("CREATE TABLE f(k BYTEA PRIMARY KEY, n INTEGER)", &[])?;
        c.execute("INSERT INTO f VALUES ($1, 1)", &[ValueRef::Bytea(&key)])?;
        drop(c);
        db.close()?;
    }

    // IC-6: the comparison key expands over the decoded primary-key component
    // while the raw row and both lookup keys are still live.
    let mut tight = mqlite::DatabaseOptions::default();
    tight.statement_memory_limit = 22_000;
    let db = Database::open(&path, tight)?;
    let mut c = db.connect()?;
    expect_execute_param_resource_limit(
        &mut c,
        "UPDATE f SET n = n WHERE k = $1",
        &[ValueRef::Bytea(&key)],
        "fixed-point same-value",
    )?;
    assert_eq!(
        c.query_optional("SELECT n FROM f WHERE k = $1", &[ValueRef::Bytea(&key)])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(1))
    );
    drop(c);
    db.close()?;

    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 30_000;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    assert_eq!(
        c.execute("UPDATE f SET n = n WHERE k = $1", &[ValueRef::Bytea(&key)])?,
        1
    );
    Ok(())
}

#[test]
fn destination_uniqueness_probe_charges_the_native_key() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("destination_probe");
    let big = vec![0u8; 3000];
    let short = b"a".to_vec();
    {
        let db = Database::create_new(&path, Default::default())?;
        let mut c = db.connect()?;
        c.execute(
            "CREATE TABLE d(p BYTEA PRIMARY KEY, u INTEGER NOT NULL UNIQUE)",
            &[],
        )?;
        c.execute("INSERT INTO d VALUES ($1, 1)", &[ValueRef::Bytea(&big)])?;
        c.execute("INSERT INTO d VALUES ($1, 2)", &[ValueRef::Bytea(&short)])?;
        drop(c);
        db.close()?;
    }
    let point = "UPDATE d SET p = $1 WHERE p = $2";
    let upsert = "INSERT INTO d VALUES ($1, 2) ON CONFLICT (u) DO UPDATE SET p = EXCLUDED.p";

    // IC-7: the occupied destination's native key is charged before the probe.
    let mut tight = mqlite::DatabaseOptions::default();
    tight.statement_memory_limit = 12_000;
    let db = Database::open(&path, tight)?;
    let mut c = db.connect()?;
    for (sql, params, context) in [
        (
            point,
            vec![ValueRef::Bytea(&big), ValueRef::Bytea(&short)],
            "point destination probe",
        ),
        (
            upsert,
            vec![ValueRef::Bytea(&big)],
            "conflict destination probe",
        ),
    ] {
        expect_execute_param_resource_limit(&mut c, sql, &params, context)?;
    }
    drop(c);
    db.close()?;

    // With room the occupied destination reports the unique violation.
    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 30_000;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    for (sql, params) in [
        (point, vec![ValueRef::Bytea(&big), ValueRef::Bytea(&short)]),
        (upsert, vec![ValueRef::Bytea(&big)]),
    ] {
        let error = c.execute(sql, &params).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::UniqueViolation, "{sql}");
        assert_eq!(error.sqlstate(), Some("23505"), "{sql}");
    }
    Ok(())
}

#[test]
fn primary_key_move_charges_secondary_index_rewrites() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("key_move");
    let text = "x".repeat(3000);
    {
        let db = Database::create_new(&path, Default::default())?;
        let mut c = db.connect()?;
        c.execute(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, s TEXT NOT NULL)",
            &[],
        )?;
        c.execute("CREATE INDEX t_s ON t(s)", &[])?;
        c.execute("INSERT INTO t VALUES (2, $1)", &[ValueRef::Text(&text)])?;
        drop(c);
        db.close()?;
    }

    // IC-8: rewriting the secondary key for a moved primary key is charged
    // beside the retained old and new rows and primary keys.
    let mut tight = mqlite::DatabaseOptions::default();
    tight.statement_memory_limit = 8_000;
    let db = Database::open(&path, tight)?;
    let mut c = db.connect()?;
    expect_execute_param_resource_limit(
        &mut c,
        "UPDATE t SET id = 4 WHERE id = 2",
        &[],
        "indexed key move",
    )?;
    drop(c);
    db.close()?;

    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 40_000;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    // The rejected move left the original index entry resolving to the old id.
    assert_eq!(
        c.query_optional("SELECT id FROM t WHERE s = $1", &[ValueRef::Text(&text)])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(2))
    );
    assert_eq!(c.execute("UPDATE t SET id = 4 WHERE id = 2", &[])?, 1);
    assert_eq!(
        c.query_optional("SELECT id FROM t WHERE s = $1", &[ValueRef::Text(&text)])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(4))
    );
    Ok(())
}

#[test]
fn uncovered_equality_deducts_the_retained_range_bounds() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("uncovered_bounds");
    let text = "k".repeat(3000);
    {
        let db = Database::create_new(&path, Default::default())?;
        let mut c = db.connect()?;
        c.execute(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, g TEXT NOT NULL, v INTEGER)",
            &[],
        )?;
        c.execute("CREATE INDEX t_g ON t(g)", &[])?;
        c.execute("INSERT INTO t VALUES (1, $1, 11)", &[ValueRef::Text(&text)])?;
        drop(c);
        db.close()?;
    }
    let sql = "SELECT v FROM t WHERE g = $1 LIMIT 1";
    let mut tight = mqlite::DatabaseOptions::default();
    tight.statement_memory_limit = 8_000;
    let db = Database::open(&path, tight)?;
    let mut c = db.connect()?;
    expect_param_resource_limit(&mut c, sql, &[ValueRef::Text(&text)], "uncovered bounds")?;
    drop(c);
    db.close()?;

    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 30_000;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    assert_eq!(
        c.query_optional(sql, &[ValueRef::Text(&text)])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(11))
    );
    Ok(())
}

#[test]
fn filtered_index_row_charges_discarded_candidates() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("filtered_residual");
    let text = "m".repeat(3000);
    {
        let db = Database::create_new(&path, Default::default())?;
        let mut c = db.connect()?;
        c.execute(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, g TEXT NOT NULL, v INTEGER)",
            &[],
        )?;
        c.execute("CREATE INDEX t_g ON t(g)", &[])?;
        c.execute("INSERT INTO t VALUES (2, $1, 22)", &[ValueRef::Text(&text)])?;
        drop(c);
        db.close()?;
    }
    // A range bound leaves the encoded index entry live with the decoded index
    // columns while the residual discards the even-keyed candidate; an equality
    // bound would be rejected by the range setup before the residual can run.
    let sql = "SELECT v FROM t WHERE g >= 'a' AND id % 2 = 1";
    let mut tight = mqlite::DatabaseOptions::default();
    tight.statement_memory_limit = 4_500;
    let db = Database::open(&path, tight)?;
    let mut c = db.connect()?;
    assert_index_residual_plan(&mut c, sql, &[])?;
    expect_resource_limit(&mut c, sql, "discarded candidate")?;
    drop(c);
    db.close()?;

    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 30_000;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    assert_index_residual_plan(&mut c, sql, &[])?;
    assert!(
        c.query_optional(sql, &[])?.is_none(),
        "the odd-key predicate discards the only row"
    );
    Ok(())
}

#[test]
fn point_reads_charge_the_encoded_and_decoded_row_together() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("encoded_decoded");
    let key = vec![0u8; 3000];
    {
        let db = Database::create_new(&path, Default::default())?;
        let mut c = db.connect()?;
        c.execute("CREATE TABLE t(k BYTEA PRIMARY KEY, v INTEGER)", &[])?;
        c.execute("INSERT INTO t VALUES ($1, 7)", &[ValueRef::Bytea(&key)])?;
        drop(c);
        db.close()?;
    }

    // IC-5: the encoded entry and its decoded copy stay live beside the logical
    // and native lookup keys. An expression projection and a read-write point
    // SELECT both decode the whole row, so they exceed 16,000 bytes.
    let mut opts = mqlite::DatabaseOptions::default();
    opts.statement_memory_limit = 16_000;
    let db = Database::open(&path, opts)?;
    let mut c = db.connect()?;
    expect_param_resource_limit(
        &mut c,
        "SELECT v + 0 FROM t WHERE k = $1",
        &[ValueRef::Bytea(&key)],
        "expression projection",
    )?;
    {
        let mut tx = c.transaction(Mode::ReadWrite)?;
        let error = tx
            .query("SELECT v FROM t WHERE k = $1", &[ValueRef::Bytea(&key)])
            .err()
            .unwrap();
        assert_eq!(error.kind(), ErrorKind::ResourceLimit);
        assert_eq!(error.sqlstate(), Some("54000"));
        tx.rollback()?;
    }
    drop(c);
    db.close()?;

    // A narrow autocommit projection uses the pinned point path, which releases
    // the native key, and still fits.
    let mut roomy = mqlite::DatabaseOptions::default();
    roomy.statement_memory_limit = 16_000;
    let db = Database::open(&path, roomy)?;
    let mut c = db.connect()?;
    assert_eq!(
        c.query_optional("SELECT v FROM t WHERE k = $1", &[ValueRef::Bytea(&key)])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(7))
    );
    Ok(())
}

#[test]
fn primary_move_preserves_foreign_key_error_precedence() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fk_move");
    let big = vec![0u8; 3000];
    let db = Database::create_new(&path, Default::default())?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE p(id BYTEA PRIMARY KEY)", &[])?;
    c.execute(
        "CREATE TABLE child(id INTEGER PRIMARY KEY, p BYTEA REFERENCES p(id))",
        &[],
    )?;
    c.execute("INSERT INTO p VALUES ('a'::BYTEA), ('b'::BYTEA)", &[])?;
    c.execute("INSERT INTO child VALUES (1, 'a'::BYTEA)", &[])?;
    drop(c);
    db.close()?;
    for cap in [12_000, 30_000] {
        let mut opts = mqlite::DatabaseOptions::default();
        opts.statement_memory_limit = cap;
        let db = Database::open(&path, opts)?;
        let mut c = db.connect()?;
        let err = c
            .execute(
                "UPDATE p SET id = $1 WHERE id = 'a'::BYTEA",
                &[ValueRef::Bytea(&big)],
            )
            .unwrap_err();
        assert_eq!(err.sqlstate(), Some("23503"), "at {cap}");
        assert!(
            c.query_optional("SELECT id FROM p WHERE id = 'a'::BYTEA", &[])?
                .is_some()
        );
        let result = c.execute(
            "UPDATE p SET id = $1 WHERE id = 'b'::BYTEA",
            &[ValueRef::Bytea(&big)],
        );
        if cap == 12_000 {
            assert_eq!(result.unwrap_err().sqlstate(), Some("54000"));
        } else {
            assert_eq!(result?, 1);
        }
        drop(c);
        db.close()?;
    }
    Ok(())
}

#[test]
fn parent_updates_and_deletes_charge_foreign_key_range_bounds() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fk_bounds");
    let old = vec![0u8; 3000];
    let mut new = old.clone();
    new[0] = 1;
    let db = Database::create_new(&path, Default::default())?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE p(id BYTEA PRIMARY KEY)", &[])?;
    c.execute(
        "CREATE TABLE child(id INTEGER PRIMARY KEY, p BYTEA REFERENCES p(id))",
        &[],
    )?;
    c.execute("INSERT INTO p VALUES ($1)", &[ValueRef::Bytea(&old)])?;
    c.execute("INSERT INTO child VALUES (1, $1)", &[ValueRef::Bytea(&old)])?;
    drop(c);
    db.close()?;
    let mut opts = mqlite::DatabaseOptions::default();
    opts.statement_memory_limit = 25_000;
    let db = Database::open(&path, opts)?;
    let mut c = db.connect()?;
    for _ in 0..2 {
        let err = c
            .execute(
                "UPDATE p SET id = $1 WHERE id = $2",
                &[ValueRef::Bytea(&new), ValueRef::Bytea(&old)],
            )
            .unwrap_err();
        assert_eq!(err.sqlstate(), Some("54000"));
        let delete = c.execute("DELETE FROM p", &[]).unwrap_err();
        assert_eq!(delete.sqlstate(), Some("54000"));
        c.execute("DELETE FROM child", &[])?;
    }
    drop(c);
    db.close()?;
    let mut opts = mqlite::DatabaseOptions::default();
    opts.statement_memory_limit = 100_000;
    let db = Database::open(&path, opts)?;
    let mut c = db.connect()?;
    assert_eq!(
        c.execute(
            "UPDATE p SET id = $1 WHERE id = $2",
            &[ValueRef::Bytea(&new), ValueRef::Bytea(&old)]
        )?,
        1
    );
    assert_eq!(c.execute("DELETE FROM p", &[])?, 1);
    Ok(())
}

#[test]
fn nonunique_index_maintenance_charges_live_keys_on_insert_and_delete() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("index_writes");
    let value = vec![0u8; 3_000];
    let db = Database::create_new(&path, Default::default())?;
    let mut c = db.connect()?;
    c.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, k BYTEA NOT NULL)",
        &[],
    )?;
    c.execute("CREATE INDEX by_k ON t(k)", &[])?;
    c.execute("INSERT INTO t VALUES (1, $1)", &[ValueRef::Bytea(&value)])?;
    drop(c);
    db.close()?;

    let mut options = mqlite::DatabaseOptions::default();
    options.statement_memory_limit = 10_000;
    let db = Database::open(&path, options)?;
    let mut c = db.connect()?;
    let insert = c.execute("INSERT INTO t VALUES (2, $1)", &[ValueRef::Bytea(&value)]);
    assert_eq!(insert.unwrap_err().sqlstate(), Some("54000"));
    let delete = c.execute("DELETE FROM t WHERE id = 1", &[]);
    assert_eq!(delete.unwrap_err().sqlstate(), Some("54000"));
    drop(c);
    db.close()?;

    let db = Database::open(&path, Default::default())?;
    let mut c = db.connect()?;
    assert_eq!(
        c.execute("INSERT INTO t VALUES (2, $1)", &[ValueRef::Bytea(&value)])?,
        1
    );
    assert_eq!(c.execute("DELETE FROM t", &[])?, 2);
    Ok(())
}

#[test]
fn cold_pinned_point_read_fits_without_an_extra_row_copy() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pinned_row_copy");
    let db = Database::create_new(&path, Default::default())?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, payload BYTEA)", &[])?;
    c.execute(
        "INSERT INTO t VALUES (1, $1)",
        &[ValueRef::Bytea(&[1; 3_000])],
    )?;
    drop(c);
    db.close()?;

    for (cap, fits) in [(2_500, false), (4_500, true)] {
        let mut options = mqlite::DatabaseOptions::default();
        options.statement_memory_limit = cap;
        let db = Database::open(&path, options)?;
        let mut c = db.connect()?;
        let sql = "SELECT id FROM t WHERE id = 1";
        if fits {
            let mut rows = c.query(sql, &[])?;
            assert_eq!(rows.next_row()?.unwrap().get(0), Some(ValueRef::Integer(1)));
        } else {
            expect_resource_limit(&mut c, sql, "encoded row exceeds budget")?;
        }
    }
    Ok(())
}
