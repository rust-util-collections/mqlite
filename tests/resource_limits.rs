//! Bounded execution must preserve statement and transaction boundaries.

use mqlite::{Database, ErrorKind, Mode, Result, ValueRef};

/// Assert that a statement is rejected by the statement memory budget. A build
/// without the accounting under test returns a row; report it instead of
/// unwrapping the missing error. Streaming plans can surface the rejection on
/// the first pull rather than while opening the cursor.
fn expect_resource_limit(
    connection: &mut mqlite::Connection,
    sql: &str,
    context: &str,
) -> Result<()> {
    let mut rows = match connection.query(sql, &[]) {
        Ok(rows) => rows,
        Err(error) => {
            assert_eq!(error.kind(), ErrorKind::ResourceLimit, "{context}");
            assert_eq!(error.sqlstate(), Some("54000"), "{context}");
            return Ok(());
        }
    };
    match rows.next() {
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
    let row = rows.next()?.unwrap();
    assert_eq!(row.get(0), Some(ValueRef::Text(&payload)));
    assert_eq!(row.get(1), Some(ValueRef::Text(&payload)));
    assert!(rows.next()?.is_none());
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
    while let Some(row) = rows.next()? {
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
    let row = rows.next()?.unwrap().to_owned();
    assert_eq!(row.get(0), Some(ValueRef::Text(&key)));
    assert_eq!(row.get(1), Some(ValueRef::Text(&key)));
    assert!(rows.next()?.is_none());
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
    let first = rows.next()?.unwrap().to_owned();
    assert_eq!(first.get(0), Some(ValueRef::Text(&wide_key)));
    assert_eq!(first.get(1), Some(ValueRef::Text(&wide_key)));
    assert_eq!(first.get(2), Some(ValueRef::BigInt(0)));
    let second = rows.next()?.unwrap().to_owned();
    assert_eq!(second.get(0), Some(ValueRef::Text("b")));
    assert_eq!(second.get(1), Some(ValueRef::Text("b")));
    assert_eq!(second.get(2), Some(ValueRef::BigInt(1)));
    assert!(rows.next()?.is_none());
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
    let first = rows.next()?.unwrap().to_owned();
    assert_eq!(first.get(0), Some(ValueRef::Integer(5)));
    assert_eq!(first.get(1), Some(ValueRef::Text(&wide('b'))));
    let second = rows.next()?.unwrap().to_owned();
    assert_eq!(second.get(0), Some(ValueRef::Integer(6)));
    assert_eq!(second.get(1), Some(ValueRef::Text(&wide('b'))));
    assert!(rows.next()?.is_none());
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
    let first = rows.next()?.unwrap().to_owned();
    assert_eq!(first.get(0), Some(ValueRef::Text("a")));
    assert_eq!(first.get(1), Some(ValueRef::BigInt(1)));
    let second = rows.next()?.unwrap().to_owned();
    assert_eq!(second.get(0), Some(ValueRef::Text("b")));
    assert_eq!(second.get(1), Some(ValueRef::BigInt(1)));
    assert!(rows.next()?.is_none());
    drop(rows);

    // LIMIT stops the streaming cursor before the next group is consumed.
    let mut limited = c.query("SELECT k, COUNT(v) FROM t GROUP BY k LIMIT 1", &[])?;
    let row = limited.next()?.unwrap().to_owned();
    assert_eq!(row.get(0), Some(ValueRef::Text("a")));
    assert!(limited.next()?.is_none());
    drop(limited);

    // The ungrouped projection stream releases its previous row across
    // consecutive calls the same way.
    let mut streamed = c.query("SELECT k, v FROM t", &[])?;
    let first = streamed.next()?.unwrap().to_owned();
    assert_eq!(first.get(0), Some(ValueRef::Text("a")));
    assert_eq!(first.get(1), Some(ValueRef::Text("x")));
    let second = streamed.next()?.unwrap().to_owned();
    assert_eq!(second.get(0), Some(ValueRef::Text("b")));
    assert_eq!(second.get(1), Some(ValueRef::Text(&wide_value)));
    assert!(streamed.next()?.is_none());
    drop(streamed);

    // A late aggregate-argument error surfaces on the second call, after the
    // first group was delivered.
    let mut failing = c.query("SELECT k, COUNT(id / (id - 2)) FROM t GROUP BY k", &[])?;
    let row = failing.next()?.unwrap().to_owned();
    assert_eq!(row.get(0), Some(ValueRef::Text("a")));
    let error = failing.next().unwrap_err();
    assert_eq!(error.kind(), ErrorKind::DivisionByZero);
    assert_eq!(error.sqlstate(), Some("22012"));
    drop(failing);
    drop(c);
    db.close()?;
    Ok(())
}
