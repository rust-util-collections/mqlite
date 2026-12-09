//! End-to-end statement, parameter and row contracts.

use mqlite::{Database, Value, ValueRef};

#[test]
fn unsupported_postgres_modifiers_are_rejected_before_execution() -> mqlite::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut conn = db.connect()?;
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)", &[])?;
    for sql in [
        "SELECT id FROM t ORDER BY id USING >",
        "SELECT id FROM ONLY t",
        "SELECT * FROM t AS a GLOBAL JOIN t AS b ON a.id = b.id",
        "SELECT * FROM t AS a GLOBAL CROSS JOIN t AS b",
        "EXPLAIN VERBOSE SELECT id FROM t",
        "EXPLAIN QUERY PLAN SELECT id FROM t",
        "EXPLAIN ESTIMATE SELECT id FROM t",
        "DESC SELECT id FROM t",
        "DESCRIBE SELECT id FROM t",
        "SELECT {fn COALESCE(NULL, 1)}",
        "SELECT 1L",
        "SELECT -1L",
        "SELECT 1_000",
        "SELECT 0x10",
        "SELECT 0b10",
        "SELECT 0o10",
    ] {
        assert_eq!(
            conn.query(sql, &[]).err().unwrap().kind(),
            mqlite::ErrorKind::NotImplemented,
            "{sql}"
        );
    }
    for sql in [
        "INSERT INTO t VALUES (1, 1) ON CONFLICT (id) WHERE id > 0 DO NOTHING",
        "INSERT INTO t OVERRIDING SYSTEM VALUE VALUES (2, 1)",
        "INSERT t VALUES (1, 1)",
        "INSERT INTO TABLE t VALUES (1, 1)",
        "CREATE TABLE bad_pk (id INTEGER, v INTEGER, PRIMARY KEY (id) INCLUDE (v))",
        "CREATE TABLE bad_uk (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, UNIQUE (a) INCLUDE (b))",
        "CREATE TABLE bad_chk (id INTEGER PRIMARY KEY, a INTEGER CHECK (a > 0) NO INHERIT)",
        "CREATE INDEX ASYNC bad_async ON t (v)",
    ] {
        assert_eq!(
            conn.execute(sql, &[]).unwrap_err().kind(),
            mqlite::ErrorKind::NotImplemented,
            "{sql}"
        );
    }
    for sql in [
        "CREATE TABLE bad_null (id INTEGER NULL PRIMARY KEY)",
        "CREATE TABLE bad_null (id INTEGER PRIMARY KEY, a INTEGER NOT NULL NULL)",
        "CREATE TABLE bad_null (id INTEGER PRIMARY KEY, a INTEGER NULL NOT NULL)",
        "CREATE TABLE bad_uk_kw (id INTEGER PRIMARY KEY, a INTEGER, UNIQUE KEY (a))",
        "CREATE TABLE bad_uk_idx (id INTEGER PRIMARY KEY, a INTEGER, UNIQUE INDEX (a))",
        "INSERT INTO t VALUES ROW(1, 1)",
    ] {
        let err = conn.execute(sql, &[]).unwrap_err();
        assert_eq!(err.kind(), mqlite::ErrorKind::Syntax, "{sql}");
        assert_eq!(err.sqlstate(), Some("42601"), "{sql}");
    }
    conn.execute("CREATE TABLE single (id INTEGER PRIMARY KEY)", &[])?;
    let err = conn
        .execute("INSERT INTO single VALUES ROW(11)", &[])
        .unwrap_err();
    assert_eq!(err.kind(), mqlite::ErrorKind::Syntax);
    assert_eq!(err.sqlstate(), Some("42601"));
    assert!(conn.query_optional("SELECT id FROM single", &[])?.is_none());
    assert_eq!(
        conn.query("SELECT missing.* FROM t", &[])
            .err()
            .unwrap()
            .kind(),
        mqlite::ErrorKind::TableNotFound
    );
    assert_eq!(
        conn.execute(
            "INSERT INTO t VALUES (1, 1) ON CONFLICT (v) DO NOTHING",
            &[],
        )
        .unwrap_err()
        .sqlstate(),
        Some("42P10")
    );
    assert!(conn.query_optional("SELECT id FROM t", &[])?.is_none());
    Ok(())
}

#[test]
fn prepared_lookup_distinguishes_null_from_no_row() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let db = Database::create_new(
        &dir.path().join("tasks.mqlite"),
        mqlite::DatabaseOptions::default(),
    )?;
    let mut conn = db.connect()?;
    conn.execute(
        "CREATE TABLE task (id INTEGER PRIMARY KEY, title TEXT)",
        &[],
    )?;
    conn.execute(
        "INSERT INTO task (id, title) VALUES ($1, $2)",
        &[ValueRef::Integer(1), ValueRef::Null],
    )?;

    let lookup = conn.prepare("SELECT title FROM task WHERE id = $1")?;
    let row = conn
        .query_optional(&lookup, &[ValueRef::Integer(1)])?
        .expect("row exists");
    assert_eq!(row.values(), &[Value::Null]);
    assert!(
        conn.query_optional(&lookup, &[ValueRef::Integer(2)])?
            .is_none()
    );
    Ok(())
}

#[test]
fn entry_mismatches_and_cursor_errors_preserve_transaction_semantics() -> mqlite::Result<()> {
    use mqlite::{ErrorKind, Mode};
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut connection = db.connect()?;
    connection.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER)", &[])?;
    connection.execute("INSERT INTO t VALUES(1,2),(2,0)", &[])?;
    let change = "UPDATE t SET n=9 WHERE id=1";
    let returning = "UPDATE t SET n=9 WHERE id=1 RETURNING n";
    assert_eq!(
        connection.query(change, &[]).err().unwrap().kind(),
        ErrorKind::InvalidArgument
    );
    assert_eq!(
        connection.execute(returning, &[]).unwrap_err().kind(),
        ErrorKind::InvalidArgument
    );
    assert_eq!(
        connection
            .query_optional(returning, &[])
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidArgument
    );
    assert_eq!(
        connection
            .query_optional("SELECT n FROM t WHERE id=1", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(2))
    );
    assert_eq!(
        connection
            .query_optional("SELECT id FROM t", &[])
            .unwrap_err()
            .kind(),
        mqlite::ErrorKind::Cardinality
    );
    assert_eq!(db.stats().active_readers, 0);

    {
        let mut cursor = connection.query("SELECT 10/n FROM t ORDER BY id", &[])?;
        assert_eq!(
            cursor.next_row()?.unwrap().get(0),
            Some(ValueRef::Integer(5))
        );
        assert_eq!(
            cursor.next_row().unwrap_err().kind(),
            ErrorKind::DivisionByZero
        );
        assert!(cursor.next_row()?.is_none());
    }
    assert_eq!(db.stats().active_readers, 0);
    let mut tx = connection.transaction(Mode::ReadWrite)?;
    tx.execute("SAVEPOINT s", &[])?;
    {
        let mut cursor = tx.query("SELECT 10/n FROM t ORDER BY id", &[])?;
        assert_eq!(
            cursor.next_row()?.unwrap().get(0),
            Some(ValueRef::Integer(5))
        );
        assert_eq!(
            cursor.next_row().unwrap_err().kind(),
            ErrorKind::DivisionByZero
        );
    }
    assert_eq!(
        tx.execute(change, &[]).unwrap_err().kind(),
        ErrorKind::FailedTransaction
    );
    assert_eq!(
        tx.execute("SELECT id FROM t", &[]).unwrap_err().kind(),
        ErrorKind::FailedTransaction
    );
    assert_eq!(
        tx.query_optional("SELECT id FROM t WHERE id=$1", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::FailedTransaction
    );
    assert_eq!(
        tx.execute("RELEASE s", &[]).unwrap_err().kind(),
        ErrorKind::FailedTransaction
    );
    tx.execute("ROLLBACK TO s", &[])?;
    tx.execute(change, &[])?;
    tx.commit()?;
    assert_eq!(
        connection
            .query_optional("SELECT n FROM t WHERE id=1", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(9))
    );
    Ok(())
}

#[test]
fn borrowed_point_projection_keeps_types_order_and_snapshot() -> mqlite::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut reader = db.connect()?;
    let mut writer = db.connect()?;
    writer.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, label TEXT, bytes BYTEA, enabled BOOLEAN, n BIGINT, missing TEXT)",
        &[],
    )?;
    let text = "a multibyte value: \u{03bb}";
    writer.execute(
        "INSERT INTO t VALUES (1,$1,$2,true,4294967296,NULL)",
        &[ValueRef::Text(text), ValueRef::Bytea(&[0, 255, 1])],
    )?;
    let select = "SELECT bytes, id, label, missing, n, enabled, label FROM t WHERE id=$1";
    let stmt = reader.prepare(select)?;
    let expected = vec![
        Value::Bytea(vec![0, 255, 1]),
        Value::Integer(1),
        Value::Text(text.into()),
        Value::Null,
        Value::BigInt(4294967296),
        Value::Boolean(true),
        Value::Text(text.into()),
    ];
    let copied = {
        let mut rows = reader.query(&stmt, &[ValueRef::Integer(1)])?;
        let row = rows.next_row()?.unwrap();
        assert_eq!(row.values().len(), expected.len());
        assert_eq!(row.get(2), Some(ValueRef::Text(text)));
        assert_eq!(row.get(7), None);
        writer.execute("UPDATE t SET label='replacement' WHERE id=1", &[])?;
        assert_eq!(row.get(6), Some(ValueRef::Text(text)));
        let owned = row.to_owned();
        assert_eq!(owned.values(), expected);
        assert!(rows.next_row()?.is_none());
        assert_eq!(rows.stats().row_gets, 1);
        owned
    };
    assert_eq!(copied.values(), expected);
    assert_eq!(
        reader
            .query_optional("SELECT label FROM t WHERE id=1", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::Text("replacement"))
    );
    assert!(
        reader
            .query_optional("SELECT label FROM t WHERE id=1 LIMIT 0", &[])?
            .is_none()
    );
    assert!(
        reader
            .query_optional("SELECT label FROM t WHERE id=1 OFFSET 1", &[])?
            .is_none()
    );
    Ok(())
}

#[test]
fn point_keys_keep_variable_lengths_numeric_widths_and_null_semantics() -> mqlite::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut c = db.connect()?;
    c.execute(
        "CREATE TABLE composite(k TEXT,b BYTEA,n INTEGER,PRIMARY KEY(k,b))",
        &[],
    )?;
    let text = "long-key-".repeat(18);
    let mut bytes = vec![0, 255, 0, 1];
    bytes.extend_from_slice(&[42; 64]);
    c.execute(
        "INSERT INTO composite VALUES($1,$2,7)",
        &[ValueRef::Text(&text), ValueRef::Bytea(&bytes)],
    )?;
    let prepared = c.prepare("SELECT k,b,n FROM composite WHERE k=$1 AND b=$2")?;
    assert_eq!(
        c.query_optional(&prepared, &[ValueRef::Text(&text), ValueRef::Bytea(&bytes)])?
            .unwrap()
            .values(),
        &[
            Value::Text(text.clone()),
            Value::Bytea(bytes.clone()),
            Value::Integer(7)
        ]
    );
    assert!(
        c.query_optional(&prepared, &[ValueRef::Text(&text), ValueRef::Null])?
            .is_none()
    );
    c.execute(
        "CREATE TABLE narrow(id INTEGER PRIMARY KEY, label TEXT)",
        &[],
    )?;
    c.execute("INSERT INTO narrow VALUES(-7,'found')", &[])?;
    let lookup = c.prepare("SELECT label FROM narrow WHERE id=$1")?;
    assert_eq!(
        c.query_optional(&lookup, &[ValueRef::BigInt(-7)])?
            .unwrap()
            .get(0),
        Some(ValueRef::Text("found"))
    );
    assert!(
        c.query_optional(&lookup, &[ValueRef::BigInt(i64::MAX)])?
            .is_none()
    );
    assert!(c.query_optional(&lookup, &[ValueRef::Null])?.is_none());
    Ok(())
}

fn all(
    conn: &mut mqlite::Connection,
    sql: &str,
    params: &[ValueRef<'_>],
) -> mqlite::Result<Vec<Vec<Value>>> {
    let mut rows = conn.query(sql, params)?;
    let mut values = Vec::new();
    while let Some(row) = rows.next_row()? {
        values.push(row.to_owned().values().to_vec());
    }
    Ok(values)
}

#[test]
fn covering_scan_and_residual_filter_have_the_expected_visits() -> mqlite::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(
        &dir.path().join("tasks"),
        mqlite::DatabaseOptions::default(),
    )?;
    let mut conn = db.connect()?;
    conn.execute("CREATE TABLE task (id INTEGER PRIMARY KEY, project_id INTEGER NOT NULL, picked BOOLEAN NOT NULL)", &[])?;
    conn.execute("CREATE INDEX task_project ON task(project_id)", &[])?;
    conn.execute(
        "INSERT INTO task VALUES (10,7,false), (20,7,false), (25,8,true), (30,7,true), (40,7,true)",
        &[],
    )?;
    let plan = conn
        .query_optional(
            "EXPLAIN SELECT id FROM task WHERE project_id = $1 ORDER BY id LIMIT 2",
            &[ValueRef::Integer(7)],
        )?
        .unwrap();
    assert!(
        matches!(plan.values(), [Value::Text(text)] if text.contains("IndexOnlyScan") && !text.contains("Sort"))
    );
    let stmt = conn.prepare("SELECT id FROM task WHERE project_id = $1 ORDER BY id LIMIT 2")?;
    {
        let mut rows = conn.query(&stmt, &[ValueRef::Integer(7)])?;
        assert_eq!(
            rows.next_row()?.unwrap().get(0),
            Some(ValueRef::Integer(10))
        );
        assert_eq!(
            rows.next_row()?.unwrap().get(0),
            Some(ValueRef::Integer(20))
        );
        assert!(rows.next_row()?.is_none());
        assert_eq!(rows.stats().index_visits, 2);
        assert_eq!(rows.stats().row_gets, 0);
    }
    assert_eq!(
        conn.query_optional(&stmt, &[ValueRef::Integer(8)])?
            .unwrap()
            .values(),
        &[Value::Integer(25)]
    );
    assert!(
        conn.query_optional(&stmt, &[ValueRef::Integer(9)])?
            .is_none()
    );
    let rows = all(
        &mut conn,
        "SELECT id FROM task WHERE project_id = $1 AND picked = TRUE ORDER BY id LIMIT 2",
        &[ValueRef::Integer(7)],
    )?;
    assert_eq!(
        rows,
        vec![vec![Value::Integer(30)], vec![Value::Integer(40)]]
    );
    let stats = conn.last_statement_stats();
    assert_eq!((stats.index_visits, stats.row_gets), (4, 4));
    Ok(())
}

#[test]
fn explain_reports_effective_bounds_coverage_filters_and_safe_limit_position() -> mqlite::Result<()>
{
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut conn = db.connect()?;
    conn.execute("CREATE TABLE t(a INTEGER,b INTEGER,u INTEGER UNIQUE,bucket INTEGER,flag BOOLEAN,PRIMARY KEY(a,b))", &[])?;
    conn.execute("CREATE INDEX bucket_idx ON t(bucket)", &[])?;
    conn.execute("INSERT INTO t VALUES(1,2,3,4,TRUE),(5,6,7,8,FALSE)", &[])?;
    let explain = |c: &mut mqlite::Connection,
                   sql: &str,
                   args: mqlite::Params<'_>|
     -> mqlite::Result<String> {
        let row = c.query_optional(sql, args)?.unwrap();
        let Some(ValueRef::Text(plan)) = row.get(0) else {
            panic!("expected plan text")
        };
        Ok(plan.to_owned())
    };
    let plan = explain(
        &mut conn,
        "EXPLAIN SELECT a FROM t WHERE u=$1 AND a=$2",
        &[ValueRef::Integer(3), ValueRef::Integer(1)],
    )?;
    assert!(plan.contains("UniqueIndexOnlyLookup"));
    assert!(
        plan.contains("keys=(u), equality_prefix=1, equality=(u = $1)"),
        "{plan}"
    );
    assert!(plan.contains("available=(u,a,b), fetch=index_only"));
    assert!(plan.contains("ResidualFilter"));
    assert!(
        !plan.contains("a = $2"),
        "primary suffix is not part of the unique guard bound: {plan}"
    );
    let plan = explain(
        &mut conn,
        "EXPLAIN SELECT b FROM t WHERE bucket >= $1 AND bucket < $2 ORDER BY bucket DESC,a DESC,b DESC LIMIT 2",
        &[ValueRef::Integer(2), ValueRef::Integer(9)],
    )?;
    assert!(plan.contains("IndexOnlyScan(t.bucket_idx)"));
    assert!(plan.contains("range=(bucket >= $1, bucket < $2)"));
    assert!(plan.contains("fetch=index_only, direction=reverse"));
    assert!(plan.contains("Limit[stop_after_qualifying_output]") && !plan.contains("Sort"));
    let plan = explain(
        &mut conn,
        "EXPLAIN SELECT b FROM t WHERE bucket=$1 AND flag=TRUE ORDER BY a,b LIMIT 2",
        &[ValueRef::Integer(4)],
    )?;
    assert!(plan.contains("IndexScan(t.bucket_idx)"));
    assert!(plan.contains("fetch=base_row") && plan.contains("ResidualFilter"));
    let plan = explain(
        &mut conn,
        "EXPLAIN SELECT COUNT(*) FROM t HAVING COUNT(*)>0 ORDER BY 1 LIMIT 1",
        &[],
    )?;
    assert!(plan.contains("Aggregate -> HavingFilter -> Sort -> Limit[after_materialization]"));
    let plan = explain(
        &mut conn,
        "EXPLAIN UPDATE t SET flag=FALSE WHERE a=1 AND b=2",
        &[],
    )?;
    assert!(plan.contains("PrimaryKeyLookup(t)") && plan.ends_with("Update"));
    assert_eq!(conn.last_statement_stats().row_writes, 0);
    assert_eq!(
        conn.query_optional("SELECT flag FROM t WHERE a=1 AND b=2", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::Boolean(true))
    );
    db.check_integrity()?;
    Ok(())
}

#[test]
fn typed_operators_bounds_and_null_ordering() -> mqlite::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut c = db.connect()?;
    c.execute(
        "CREATE TABLE \"Mixed\" (id INTEGER PRIMARY KEY, v BIGINT, t TEXT, b BYTEA)",
        &[],
    )?;
    c.execute("CREATE INDEX by_value ON \"Mixed\"(v)", &[])?;
    c.execute("INSERT INTO \"Mixed\" VALUES (1,NULL,'a','\\x00ff'::bytea),(2,-10,'b','\\x'::bytea),(3,10,'c','\\x01'::bytea),(4,0,'d',NULL)", &[])?;
    let ids = |c: &mut mqlite::Connection, sql: &str| -> mqlite::Result<Vec<i32>> {
        Ok(all(c, sql, &[])?
            .into_iter()
            .map(|r| match &r[0] {
                Value::Integer(i) => *i,
                _ => panic!("expected integer"),
            })
            .collect())
    };
    assert_eq!(
        ids(&mut c, "SELECT id FROM \"Mixed\" ORDER BY v")?,
        vec![2, 4, 3, 1]
    );
    assert_eq!(
        ids(&mut c, "SELECT id FROM \"Mixed\" ORDER BY v DESC")?,
        vec![1, 3, 4, 2]
    );
    assert_eq!(
        ids(&mut c, "SELECT id FROM \"Mixed\" ORDER BY v NULLS FIRST")?,
        vec![1, 2, 4, 3]
    );
    assert_eq!(
        ids(
            &mut c,
            "SELECT id FROM \"Mixed\" WHERE v >= -10 AND v < 10 ORDER BY v DESC"
        )?,
        vec![4, 2]
    );
    assert_eq!(
        ids(&mut c, "SELECT id FROM \"Mixed\" WHERE v IS NULL")?,
        vec![1]
    );
    let row = c.query_optional("SELECT NULL AND FALSE, NULL OR TRUE, NULL = NULL, -2147483648::BIGINT, '42'::integer, 'a' || 'b'", &[])?.unwrap();
    assert_eq!(
        row.values(),
        &[
            Value::Boolean(false),
            Value::Boolean(true),
            Value::Null,
            Value::BigInt(-2147483648),
            Value::Integer(42),
            Value::Text("ab".into())
        ]
    );
    assert_eq!(
        c.query_optional("SELECT 2147483647 + 1", &[])
            .unwrap_err()
            .kind(),
        mqlite::ErrorKind::NumericOverflow
    );
    assert_eq!(
        c.query_optional("SELECT 1 / 0", &[]).unwrap_err().kind(),
        mqlite::ErrorKind::DivisionByZero
    );
    Ok(())
}

#[test]
fn joins_and_grouping_match_their_relational_results() -> mqlite::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut c = db.connect()?;
    c.execute(
        "CREATE TABLE parent (id INTEGER PRIMARY KEY, label TEXT)",
        &[],
    )?;
    c.execute(
        "CREATE TABLE child (id INTEGER PRIMARY KEY, pid INTEGER, amount INTEGER)",
        &[],
    )?;
    c.execute("CREATE INDEX child_pid ON child(pid)", &[])?;
    c.execute("INSERT INTO parent VALUES (1,'a'),(2,'b'),(3,'c')", &[])?;
    c.execute(
        "INSERT INTO child VALUES (10,1,2),(11,1,3),(12,2,NULL),(13,NULL,7)",
        &[],
    )?;
    let joined = all(
        &mut c,
        "SELECT p.label, c.id FROM parent AS p INNER JOIN child AS c ON p.id = c.pid ORDER BY c.id",
        &[],
    )?;
    assert_eq!(
        joined,
        vec![
            vec![Value::Text("a".into()), Value::Integer(10)],
            vec![Value::Text("a".into()), Value::Integer(11)],
            vec![Value::Text("b".into()), Value::Integer(12)]
        ]
    );
    let aggregates = all(
        &mut c,
        "SELECT p.label, COUNT(*) AS n, COUNT(c.amount), SUM(c.amount) FROM parent p JOIN child c ON p.id = c.pid GROUP BY p.label ORDER BY n DESC",
        &[],
    )?;
    assert_eq!(
        aggregates,
        vec![
            vec![
                Value::Text("a".into()),
                Value::BigInt(2),
                Value::BigInt(2),
                Value::BigInt(5)
            ],
            vec![
                Value::Text("b".into()),
                Value::BigInt(1),
                Value::BigInt(0),
                Value::Null
            ]
        ]
    );
    assert_eq!(
        c.query_optional(
            "SELECT COUNT(*), SUM(amount) FROM child WHERE id = 999",
            &[]
        )?
        .unwrap()
        .values(),
        &[Value::BigInt(0), Value::Null]
    );
    assert_eq!(
        c.query_optional("SELECT COUNT(*) FROM child", &[])?
            .unwrap()
            .values(),
        &[Value::BigInt(4)]
    );
    let mut tx = c.transaction(mqlite::Mode::ReadWrite)?;
    tx.execute("INSERT INTO child VALUES (14,2,8)", &[])?;
    let mut rows = tx.query(
        "SELECT a.id, b.id FROM child a JOIN child b ON a.pid=b.pid ORDER BY a.id,b.id LIMIT 2",
        &[],
    )?;
    assert_eq!(
        rows.next_row()?.unwrap().to_owned().values(),
        &[Value::Integer(10), Value::Integer(10)]
    );
    assert_eq!(
        rows.next_row()?.unwrap().to_owned().values(),
        &[Value::Integer(10), Value::Integer(11)]
    );
    rows.close()?;
    tx.rollback()?;
    Ok(())
}

#[test]
fn comma_items_are_outside_join_on_scope() -> mqlite::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut conn = db.connect()?;
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)", &[])?;
    conn.execute("CREATE TABLE u(n INTEGER PRIMARY KEY)", &[])?;
    conn.execute("INSERT INTO t VALUES(1),(2)", &[])?;
    conn.execute("INSERT INTO u VALUES(2)", &[])?;
    // Unqualified id in ON belongs to b alone. WHERE still sees all three inputs.
    assert_eq!(
        all(
            &mut conn,
            "SELECT a.id,b.id FROM t a, t b JOIN u ON id=n WHERE a.id<b.id",
            &[]
        )?,
        vec![vec![Value::Integer(1), Value::Integer(2)]],
    );
    assert_eq!(
        conn.query_optional("SELECT 1 FROM t a, t b JOIN u ON a.id=n", &[])
            .unwrap_err()
            .sqlstate(),
        Some("42P01"),
    );
    Ok(())
}

#[test]
fn grouping_positions_alias_precedence_and_cast_boundaries_are_typed() -> mqlite::Result<()> {
    use mqlite::ErrorKind;
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut connection = db.connect()?;
    connection.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER)", &[])?;
    connection.execute("INSERT INTO t VALUES(1,7),(2,7),(3,9)", &[])?;
    let expected = vec![
        vec![Value::Integer(7), Value::BigInt(2)],
        vec![Value::Integer(9), Value::BigInt(1)],
    ];
    assert_eq!(
        all(
            &mut connection,
            "SELECT n,COUNT(*) FROM t GROUP BY 1 ORDER BY (1)",
            &[]
        )?,
        expected
    );
    assert_eq!(
        all(
            &mut connection,
            "SELECT n AS group_key,COUNT(*) FROM t GROUP BY group_key ORDER BY group_key",
            &[]
        )?,
        expected
    );
    assert_eq!(
        all(
            &mut connection,
            "SELECT n AS grp,COUNT(*) FROM t GROUP BY ((grp)) ORDER BY (grp)",
            &[]
        )?,
        expected
    );
    assert_eq!(
        all(
            &mut connection,
            "SELECT -id AS id FROM t ORDER BY ((id)) LIMIT 1",
            &[]
        )?,
        vec![vec![Value::Integer(-3)]],
    );
    assert_eq!(
        all(
            &mut connection,
            "SELECT COUNT(*)+1 AS n,COUNT(*)+1 AS n FROM t ORDER BY n",
            &[]
        )?,
        vec![vec![Value::BigInt(4), Value::BigInt(4)]],
    );
    assert_eq!(
        connection
            .query_optional(
                "SELECT COUNT(*) AS totals,COUNT(n) AS totals FROM t ORDER BY totals",
                &[]
            )
            .unwrap_err()
            .kind(),
        ErrorKind::AmbiguousColumn,
    );
    assert_eq!(
        all(
            &mut connection,
            "SELECT n,COUNT(*) FROM t GROUP BY n ORDER BY count DESC,n",
            &[]
        )?,
        expected
    );
    assert_eq!(
        all(
            &mut connection,
            r#"SELECT -id FROM t ORDER BY "?column?" LIMIT 1"#,
            &[]
        )?,
        vec![vec![Value::Integer(-3)]],
    );
    // GROUP BY resolves an input column before a same-named output alias.
    assert_eq!(
        connection
            .query_optional("SELECT n AS id,COUNT(*) FROM t GROUP BY id", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::Grouping
    );
    assert_eq!(
        connection
            .query_optional("SELECT COUNT(*) FROM t GROUP BY 1", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::Grouping
    );
    for sql in [
        "SELECT id FROM t ORDER BY 0",
        "SELECT id FROM t ORDER BY -1",
        "SELECT COUNT(*) FROM t GROUP BY -1",
    ] {
        assert_eq!(
            connection.query_optional(sql, &[]).unwrap_err().kind(),
            ErrorKind::InvalidColumnReference
        );
    }
    let row = connection.query_optional("SELECT '-9223372036854775808'::BIGINT % '-1'::BIGINT, 'tr'::BOOLEAN, 'of'::BOOLEAN, 1::INTEGER::BIGINT", &[])?.unwrap();
    assert_eq!(
        row.values(),
        &[
            Value::BigInt(0),
            Value::Boolean(true),
            Value::Boolean(false),
            Value::BigInt(1)
        ]
    );
    for sql in [
        "SELECT '2147483648'::INTEGER",
        "SELECT '-9223372036854775809'::BIGINT",
        "SELECT 3000000000::BIGINT::INTEGER",
        "SELECT '-9223372036854775808'::BIGINT / '-1'::BIGINT",
    ] {
        assert_eq!(
            connection.query_optional(sql, &[]).unwrap_err().kind(),
            ErrorKind::NumericOverflow
        );
    }
    for sql in [
        "SELECT 'bad'::INTEGER",
        "SELECT 'o'::BOOLEAN",
        "SELECT '\u{00a0}42'::INTEGER",
    ] {
        assert_eq!(
            connection.query_optional(sql, &[]).unwrap_err().kind(),
            ErrorKind::InvalidTextRepresentation,
            "{sql}"
        );
    }
    connection.execute(
        "CREATE TABLE cast_check (id INTEGER PRIMARY KEY, b BYTEA)",
        &[],
    )?;
    for sql in [
        "SELECT NULL::BYTEA::INTEGER",
        "SELECT NULL::BOOLEAN::BIGINT",
        "SELECT NULL::BIGINT::BOOLEAN",
        "SELECT NULL::INTEGER::BYTEA",
        "SELECT NULL::BOOLEAN::BYTEA",
        "SELECT b::INTEGER FROM cast_check",
        "SELECT COALESCE(1::BIGINT, TRUE::BIGINT)",
        "SELECT FALSE AND (1::BYTEA = '\\x01'::BYTEA)",
        "EXPLAIN SELECT TRUE::BIGINT",
        "SELECT NULL BETWEEN 1 AND TRUE",
    ] {
        assert_eq!(
            connection.query_optional(sql, &[]).unwrap_err().kind(),
            ErrorKind::TypeMismatch,
            "{sql}"
        );
    }
    assert_eq!(
        connection
            .execute(
                "CREATE TABLE bad_check (id INTEGER PRIMARY KEY, b BYTEA, CHECK (b::INTEGER > 0))",
                &[],
            )
            .unwrap_err()
            .kind(),
        ErrorKind::TypeMismatch
    );
    // Negative limits are checked against the evaluated integer, including
    // parameters, before scanning any rows.
    assert_eq!(
        connection
            .query("SELECT id FROM t LIMIT $1", &[ValueRef::Integer(-1)])
            .err()
            .unwrap()
            .kind(),
        ErrorKind::InvalidParameter
    );
    Ok(())
}

#[test]
fn prepared_plan_rebinds_after_schema_changes_and_wrong_connection_fails() -> mqlite::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut a = db.connect()?;
    let mut b = db.connect()?;
    a.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, value TEXT)", &[])?;
    a.execute("INSERT INTO t VALUES (1,'before')", &[])?;
    let lookup = a.prepare("SELECT value FROM t WHERE id = $1")?;
    assert_eq!(
        a.query_optional(&lookup, &[ValueRef::Integer(1)])?
            .unwrap()
            .values(),
        &[Value::Text("before".into())]
    );
    assert_eq!(
        b.query_optional(&lookup, &[ValueRef::Integer(1)])
            .unwrap_err()
            .kind(),
        mqlite::ErrorKind::WrongConnection
    );
    let mut old = a.transaction(mqlite::Mode::ReadOnly)?;
    b.execute("DROP TABLE t", &[])?;
    b.execute("CREATE TABLE t (value BIGINT, id INTEGER PRIMARY KEY)", &[])?;
    b.execute("INSERT INTO t VALUES (55,1)", &[])?;
    assert_eq!(
        old.query_optional(&lookup, &[ValueRef::Integer(1)])?
            .unwrap()
            .values(),
        &[Value::Text("before".into())]
    );
    old.commit()?;
    assert_eq!(
        a.query_optional(&lookup, &[ValueRef::Integer(1)])?
            .unwrap()
            .values(),
        &[Value::BigInt(55)]
    );
    Ok(())
}

#[test]
fn prepared_lookup_cannot_reuse_private_catalog_bindings_across_savepoint_rollback()
-> mqlite::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut connection = db.connect()?;
    connection.execute("CREATE TABLE item(id INTEGER PRIMARY KEY, value TEXT)", &[])?;
    connection.execute("INSERT INTO item VALUES(1,'committed')", &[])?;
    let query = connection.prepare("SELECT value FROM item WHERE id=$1")?;
    let args = [ValueRef::Integer(1)];
    assert_eq!(
        connection.query_optional(&query, &args)?.unwrap().get(0),
        Some(ValueRef::Text("committed"))
    );
    let mut tx = connection.transaction(mqlite::Mode::ReadWrite)?;
    tx.execute("SAVEPOINT original", &[])?;
    tx.execute("DROP TABLE item", &[])?;
    tx.execute(
        "CREATE TABLE item(value BIGINT,id INTEGER PRIMARY KEY)",
        &[],
    )?;
    tx.execute("INSERT INTO item VALUES(55,1)", &[])?;
    assert_eq!(
        tx.query_optional(&query, &args)?.unwrap().get(0),
        Some(ValueRef::BigInt(55))
    );
    tx.execute("ROLLBACK TO original", &[])?;
    assert_eq!(
        tx.query_optional(&query, &args)?.unwrap().get(0),
        Some(ValueRef::Text("committed"))
    );
    // Savepoint rollback can reuse the private allocator/generation numbers.
    // A second new layout must never hit the first unpublished plan.
    tx.execute("DROP TABLE item", &[])?;
    tx.execute(
        "CREATE TABLE item(id INTEGER PRIMARY KEY, ignored INTEGER, value BOOLEAN)",
        &[],
    )?;
    tx.execute("INSERT INTO item VALUES(1,7,TRUE)", &[])?;
    assert_eq!(
        tx.query_optional(&query, &args)?.unwrap().get(0),
        Some(ValueRef::Boolean(true))
    );
    tx.execute("ROLLBACK TO original", &[])?;
    tx.commit()?;
    assert_eq!(
        connection.query_optional(&query, &args)?.unwrap().get(0),
        Some(ValueRef::Text("committed"))
    );
    assert_eq!(db.check_integrity()?.rows, 1);
    Ok(())
}

#[test]
fn index_residual_fetches_only_qualifying_rows_in_a_read_snapshot() -> mqlite::Result<()> {
    use mqlite::{ErrorKind, Mode};
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(
        &dir.path().join("filter"),
        mqlite::DatabaseOptions::default(),
    )?;
    let mut c = db.connect()?;
    c.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY,b INTEGER, score INTEGER,note TEXT)",
        &[],
    )?;
    c.execute("CREATE INDEX by_b ON t(b)", &[])?;
    c.execute(
        "INSERT INTO t VALUES (1,7,10,'a'),(2,7,20,'b'),(3,7,30,'c'),(4,7,40,'d')",
        &[],
    )?;
    let predicate = " FROM t WHERE b=$1 AND id%2=1 ORDER BY id DESC LIMIT 1 OFFSET 1";
    let number = c.prepare(&format!("SELECT score{predicate}"))?;
    let text = c.prepare(&format!("SELECT note{predicate}"))?;
    let plan = c
        .query_optional(
            format!("EXPLAIN SELECT note{predicate}").as_str(),
            &[ValueRef::Integer(7)],
        )?
        .unwrap();
    assert!(
        matches!(plan.get(0), Some(ValueRef::Text(s)) if s.contains("ResidualFilter[index_before_fetch_if_read_only]"))
    );
    let args = &[ValueRef::Integer(7)];
    let mut old = c.transaction(Mode::ReadOnly)?;
    let mut writer = db.connect()?;
    writer.execute("UPDATE t SET score=11,note='new' WHERE id=1", &[])?;
    for (stmt, expected) in [
        (&number, Value::Integer(10)),
        (&text, Value::Text("a".into())),
    ] {
        let row = old.query_optional(stmt, args)?.unwrap();
        assert_eq!(row.values(), &[expected]);
        let stats = old.last_statement_stats();
        assert_eq!((stats.index_visits, stats.row_gets), (4, 2));
    }
    assert!(old.query_optional(&text, &[ValueRef::Null])?.is_none());
    old.commit()?;
    let err = all(
        &mut c,
        "SELECT note FROM t WHERE b=7 AND 1/(id-2)>0 ORDER BY id",
        &[],
    )
    .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::DivisionByZero);
    let mut tx = c.transaction(Mode::ReadWrite)?;
    let row = tx.query_optional(&text, args)?.unwrap();
    assert_eq!(row.get(0), Some(ValueRef::Text("new")));
    let stats = tx.last_statement_stats();
    assert_eq!((stats.index_visits, stats.row_gets), (4, 4));
    tx.rollback()
}

#[test]
fn finite_sort_matches_full_order_and_checks_discarded_projections() -> mqlite::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("sort"), Default::default())?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY,n INTEGER)", &[])?;
    c.execute(
        "INSERT INTO t VALUES(1,NULL),(2,4),(3,2),(4,NULL),(5,2),(6,7)",
        &[],
    )?;
    for order in ["n DESC NULLS FIRST,id", "n ASC NULLS LAST,id DESC"] {
        let full = format!("SELECT id,n FROM t ORDER BY {order}");
        let expected = all(&mut c, &full, &[])?;
        for (limit, offset) in [(0, 0), (3, 2), (1, 5), (7, 0), (2, 100)] {
            let rows = all(
                &mut c,
                &format!("{full} LIMIT $1 OFFSET $2"),
                &[ValueRef::Integer(limit), ValueRef::Integer(offset)],
            )?;
            assert_eq!(
                rows,
                expected
                    .iter()
                    .skip(offset as usize)
                    .take(limit as usize)
                    .cloned()
                    .collect::<Vec<_>>()
            );
        }
    }
    assert_eq!(
        all(&mut c, "SELECT 1/(id-6) FROM t ORDER BY n LIMIT 1", &[])
            .unwrap_err()
            .kind(),
        mqlite::ErrorKind::DivisionByZero
    );
    let row = c
        .query_optional("SELECT n,id,n FROM t WHERE id=1", &[])?
        .unwrap();
    assert_eq!(row.values(), &[Value::Null, Value::Integer(1), Value::Null]);
    Ok(())
}

#[test]
fn offset_evaluates_discarded_projection_expressions() -> mqlite::Result<()> {
    use mqlite::ErrorKind;
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER)", &[])?;
    c.execute("INSERT INTO t VALUES(1,0),(2,5)", &[])?;
    // MQ-0152: OFFSET-discarded rows still compute their projection expressions
    // across short-range, streaming, point, sorted, and grouped paths.
    for sql in [
        // Finite fixed-width LIMIT uses the flat short-range path.
        "SELECT 10/(id-1) FROM t ORDER BY id LIMIT 1 OFFSET 1",
        // No LIMIT uses the streaming cursor.
        "SELECT 10/(id-1) FROM t ORDER BY id OFFSET 1",
        // A TEXT result also uses the streaming cursor.
        "SELECT (10/(id-1))::TEXT FROM t ORDER BY id LIMIT 1 OFFSET 1",
        // A primary point lookup discards the row after OFFSET.
        "SELECT 10/(id-1) FROM t WHERE id=1 OFFSET 1",
        "SELECT 10/(id-1) FROM t WHERE id=1 LIMIT 1 OFFSET 1",
        // Sorted paths evaluate every candidate projection.
        "SELECT 10/(id-1) FROM t ORDER BY n LIMIT 1 OFFSET 1",
        "SELECT 10/(id-1) FROM t ORDER BY n OFFSET 1",
    ] {
        assert_eq!(
            all(&mut c, sql, &[]).unwrap_err().kind(),
            ErrorKind::DivisionByZero,
            "{sql}"
        );
    }
    c.execute("CREATE TABLE g(k INTEGER PRIMARY KEY, d INTEGER)", &[])?;
    c.execute("INSERT INTO g VALUES(1,0),(2,5)", &[])?;
    for sql in [
        // Ordered and unordered streaming aggregation skip the first group.
        "SELECT 10/(k-1), COUNT(*) FROM g GROUP BY k ORDER BY k LIMIT 1 OFFSET 1",
        "SELECT 10/(k-1), COUNT(*) FROM g GROUP BY k LIMIT 1 OFFSET 1",
        // Final group discarded by OFFSET still evaluates its projection.
        "SELECT 10/(k-2), COUNT(*) FROM g GROUP BY k ORDER BY k OFFSET 2",
        // Materialized grouping evaluates every group projection.
        "SELECT 10/(k-1), COUNT(*) FROM g GROUP BY k ORDER BY COUNT(*) LIMIT 1 OFFSET 1",
    ] {
        assert_eq!(
            all(&mut c, sql, &[]).unwrap_err().kind(),
            ErrorKind::DivisionByZero,
            "{sql}"
        );
    }
    // LIMIT 0 does not read rows in the reference.
    assert!(all(&mut c, "SELECT 10/(id-1) FROM t LIMIT 0 OFFSET 1", &[])?.is_empty());
    assert!(all(&mut c, "SELECT 10/(k-1) FROM g GROUP BY k LIMIT 0", &[])?.is_empty());
    // Skipped rows still deliver the surviving result.
    assert_eq!(
        all(
            &mut c,
            "SELECT 10/(id+1) FROM t ORDER BY id LIMIT 1 OFFSET 1",
            &[]
        )?,
        vec![vec![Value::Integer(3)]]
    );
    assert_eq!(
        all(&mut c, "SELECT n FROM t ORDER BY id LIMIT 1 OFFSET 1", &[])?,
        vec![vec![Value::Integer(5)]]
    );
    Ok(())
}

#[test]
fn zero_column_select_preserves_row_count_and_cardinality_checks() -> mqlite::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("zero_col"), Default::default())?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)", &[])?;
    c.execute("INSERT INTO t VALUES (1), (2)", &[])?;

    assert_eq!(
        all(&mut c, "SELECT FROM t LIMIT 2", &[])?,
        vec![vec![], vec![]]
    );
    assert_eq!(
        all(&mut c, "SELECT FROM t ORDER BY id LIMIT 2", &[])?,
        vec![vec![], vec![]]
    );
    assert_eq!(
        c.query_optional("SELECT FROM t LIMIT 2", &[])
            .unwrap_err()
            .kind(),
        mqlite::ErrorKind::Cardinality
    );
    let one = c
        .query_optional("SELECT FROM t WHERE id >= 1 LIMIT 1", &[])?
        .expect("one empty row");
    assert!(one.values().is_empty());
    assert!(
        c.query_optional("SELECT FROM t WHERE id > 99 LIMIT 2", &[])?
            .is_none()
    );
    Ok(())
}

#[test]
fn bare_non_integer_constants_are_rejected_in_order_by_and_group_by() -> mqlite::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("const_clauses"), Default::default())?;
    let mut c = db.connect()?;
    for sql in [
        "SELECT 7 ORDER BY TRUE",
        "SELECT 7 ORDER BY (FALSE)",
        "SELECT 7 ORDER BY NULL",
        "SELECT 7 ORDER BY 'txt'",
        "SELECT 7 ORDER BY E'txt'",
        "SELECT 7 ORDER BY $$txt$$",
        "SELECT 7 ORDER BY 2147483648",
        "SELECT 7 ORDER BY -2147483648",
        "SELECT 7 GROUP BY TRUE",
        "SELECT 7 GROUP BY (NULL)",
        "SELECT 7 GROUP BY 'txt'",
        "SELECT 7 GROUP BY E'txt'",
        "SELECT 7 GROUP BY $$txt$$",
        "SELECT 7 GROUP BY 2147483648",
        "SELECT 7 GROUP BY -2147483648",
    ] {
        let err = c.query_optional(sql, &[]).unwrap_err();
        assert_eq!(err.kind(), mqlite::ErrorKind::Syntax, "{sql}");
        assert_eq!(err.sqlstate(), Some("42601"), "{sql}");
    }
    for sql in [
        "SELECT 7 ORDER BY 0",
        "SELECT 7 ORDER BY -1",
        "SELECT 7 ORDER BY -2147483647",
        "SELECT 7 GROUP BY 0",
        "SELECT 7 GROUP BY -1",
    ] {
        let err = c.query_optional(sql, &[]).unwrap_err();
        assert_eq!(
            err.kind(),
            mqlite::ErrorKind::InvalidColumnReference,
            "{sql}"
        );
        assert_eq!(err.sqlstate(), Some("42P10"), "{sql}");
    }
    for sql in [
        "SELECT 7 ORDER BY 1",
        "SELECT 7 ORDER BY (1)",
        "SELECT 7 GROUP BY 1",
        "SELECT 7 ORDER BY TRUE::BOOLEAN",
        "SELECT 7 GROUP BY NULL::INTEGER",
        "SELECT 7 ORDER BY 'txt'::TEXT",
        "SELECT 7 ORDER BY INTEGER '1'",
    ] {
        assert_eq!(
            c.query_optional(sql, &[])?.unwrap().get(0),
            Some(ValueRef::Integer(7)),
            "{sql}"
        );
    }
    assert_eq!(
        c.query_optional("SELECT 7 ORDER BY $1", &[ValueRef::Boolean(true)])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(7))
    );
    Ok(())
}

#[test]
fn postgres_escape_strings_decode_multibyte_utf8_and_surrogate_pairs() -> mqlite::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("escape_strings"), Default::default())?;
    let mut c = db.connect()?;
    for (sql, expected) in [
        (r"SELECT E'\xC3\xA9'", "é"),
        (r"SELECT e'\303\251'", "é"),
        (r"SELECT E'\uD83D\uDE00'", "😀"),
        (r"SELECT E'\U0001F600'", "😀"),
        (r"SELECT E'\xz'", "xz"),
        ("SELECT E'\\xC3'\n'\\xA9'", "é"),
        ("SELECT E'a' -- comment\n'b'", "ab"),
        (r"SELECT $$E'\xFF'$$", r"E'\xFF'"),
        (r"SELECT /* E'\xFF' */ E'\xC3\xA9'", "é"),
    ] {
        assert_eq!(
            c.query_optional(sql, &[])?.unwrap().get(0),
            Some(ValueRef::Text(expected)),
            "{sql}"
        );
    }
    for (sql, state) in [
        (r"SELECT E'\xFF'", "22021"),
        (r"SELECT E'\701'", "22021"),
        (r"SELECT E'\x00'", "22021"),
        (r"SELECT E'\000'", "22021"),
        (r"SELECT E'\uD83D'", "42601"),
        (r"SELECT E'\uDE00'", "42601"),
        (r"SELECT E'\uD83Dx'", "42601"),
        (r"SELECT E'\uD83D\u0041'", "42601"),
        ("SELECT E'\\uD83D'\n'\\uDE00'", "42601"),
        (r"SELECT E'\u0000'", "42601"),
        (r"SELECT E'\U00110000'", "42601"),
        (r"SELECT E'\u12'", "22025"),
        (r"SELECT E'\U1234'", "22025"),
        (r"SELECT E'unterminated", "42601"),
        // A malformed exponent prefix must be reported as a syntax error before
        // the escape decoding can surface a lower-precedence literal error.
        (r"SELECT 1E'\x00'", "42601"),
        (r"SELECT 1e'\x00'", "42601"),
        (r"SELECT 1.0E'\uZZZZ'", "42601"),
    ] {
        let err = c.query_optional(sql, &[]).unwrap_err();
        assert_eq!(err.sqlstate(), Some(state), "{sql}: {err}");
    }
    Ok(())
}

#[test]
fn integer_text_casts_accept_postgres_radix_prefixes_and_underscores() -> mqlite::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("int_casts"), Default::default())?;
    let mut c = db.connect()?;
    for (sql, expected) in [
        ("SELECT '0x2a'::INTEGER", ValueRef::Integer(42)),
        ("SELECT '-0x2a'::INTEGER", ValueRef::Integer(-42)),
        ("SELECT '+0o52'::INTEGER", ValueRef::Integer(42)),
        ("SELECT '-0b101010'::INTEGER", ValueRef::Integer(-42)),
        ("SELECT '0x_2a'::INTEGER", ValueRef::Integer(42)),
        ("SELECT '-0x80000000'::INTEGER", ValueRef::Integer(i32::MIN)),
        ("SELECT '1_000'::BIGINT", ValueRef::BigInt(1000)),
        (
            "SELECT '0xdead_beef'::BIGINT",
            ValueRef::BigInt(0xdead_beef),
        ),
        (
            "SELECT '-0x8000_0000_0000_0000'::BIGINT",
            ValueRef::BigInt(i64::MIN),
        ),
    ] {
        assert_eq!(
            c.query_optional(sql, &[])?.unwrap().get(0),
            Some(expected),
            "{sql}"
        );
    }
    for (sql, kind, state) in [
        (
            "SELECT '_1000'::INTEGER",
            mqlite::ErrorKind::InvalidTextRepresentation,
            "22P02",
        ),
        (
            "SELECT '1000_'::INTEGER",
            mqlite::ErrorKind::InvalidTextRepresentation,
            "22P02",
        ),
        (
            "SELECT '1__000'::BIGINT",
            mqlite::ErrorKind::InvalidTextRepresentation,
            "22P02",
        ),
        (
            "SELECT '0_x2a'::INTEGER",
            mqlite::ErrorKind::InvalidTextRepresentation,
            "22P02",
        ),
        (
            "SELECT '0x'::INTEGER",
            mqlite::ErrorKind::InvalidTextRepresentation,
            "22P02",
        ),
        (
            "SELECT '0x_'::INTEGER",
            mqlite::ErrorKind::InvalidTextRepresentation,
            "22P02",
        ),
        (
            "SELECT '0x__2a'::INTEGER",
            mqlite::ErrorKind::InvalidTextRepresentation,
            "22P02",
        ),
        (
            "SELECT '99999999999999999999999xyz'::INTEGER",
            mqlite::ErrorKind::InvalidTextRepresentation,
            "22P02",
        ),
        (
            "SELECT '0x80000000'::INTEGER",
            mqlite::ErrorKind::NumericOverflow,
            "22003",
        ),
        (
            "SELECT '0x8000_0000_0000_0000'::BIGINT",
            mqlite::ErrorKind::NumericOverflow,
            "22003",
        ),
    ] {
        let err = c.query_optional(sql, &[]).unwrap_err();
        assert_eq!(err.kind(), kind, "{sql}");
        assert_eq!(err.sqlstate(), Some(state), "{sql}");
    }
    Ok(())
}

#[test]
fn integer_and_boolean_casts_trim_vertical_tabs_but_not_non_ascii_spaces() -> mqlite::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("vtab_casts"), Default::default())?;
    let mut c = db.connect()?;
    for (sql, expected) in [
        (r"SELECT E'12\x0b'::INTEGER", ValueRef::Integer(12)),
        (r"SELECT E'\x0b12\x0b'::INTEGER", ValueRef::Integer(12)),
        (r"SELECT E'\x0b1_000\x0b'::BIGINT", ValueRef::BigInt(1000)),
        (r"SELECT E'TRUE\x0b'::BOOLEAN", ValueRef::Boolean(true)),
        (
            r"SELECT E'\x0bfalse\x0b'::BOOLEAN",
            ValueRef::Boolean(false),
        ),
    ] {
        assert_eq!(
            c.query_optional(sql, &[])?.unwrap().get(0),
            Some(expected),
            "{sql}"
        );
    }
    assert_eq!(
        c.query_optional("SELECT $1::INTEGER", &[ValueRef::Text("\x0b42\x0b")])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(42))
    );
    assert_eq!(
        c.query_optional("SELECT $1::BOOLEAN", &[ValueRef::Text("\x0bTRUE\x0b")])?
            .unwrap()
            .get(0),
        Some(ValueRef::Boolean(true))
    );
    for sql in [
        "SELECT '\u{00a0}12'::INTEGER",
        "SELECT '\u{2003}12'::BIGINT",
        "SELECT '\u{00a0}TRUE'::BOOLEAN",
    ] {
        let err = c.query_optional(sql, &[]).unwrap_err();
        assert_eq!(
            err.kind(),
            mqlite::ErrorKind::InvalidTextRepresentation,
            "{sql}"
        );
        assert_eq!(err.sqlstate(), Some("22P02"), "{sql}");
    }
    Ok(())
}

#[test]
fn escape_strings_respect_identifier_and_numeric_token_boundaries() -> mqlite::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("escape_boundaries"), Default::default())?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE t(a$b$c INTEGER PRIMARY KEY, s TEXT)", &[])?;
    c.execute("INSERT INTO t VALUES (1, 'hi')", &[])?;

    // MQ-0177: dollar signs inside unquoted identifiers are not dollar quotes.
    assert_eq!(
        c.query_optional("SELECT a$b$c, E'hi' FROM t", &[])?
            .unwrap()
            .values(),
        &[Value::Integer(1), Value::Text("hi".to_owned())]
    );
    assert_eq!(
        c.query_optional("SELECT E'hi', a$b$c FROM t", &[])?
            .unwrap()
            .values(),
        &[Value::Text("hi".to_owned()), Value::Integer(1)]
    );
    assert_eq!(
        c.query_optional("SELECT 1 AS a$$, E'REAL', '$$ E''x'", &[])?
            .unwrap()
            .values(),
        &[
            Value::Integer(1),
            Value::Text("REAL".to_owned()),
            Value::Text("$$ E'x".to_owned()),
        ]
    );
    c.execute(
        "CREATE TABLE predicate(a$$ INTEGER PRIMARY KEY, s TEXT)",
        &[],
    )?;
    c.execute("INSERT INTO predicate VALUES (7, 'hi')", &[])?;
    assert_eq!(
        c.query_optional("SELECT a$$ FROM predicate WHERE s = E'hi'", &[])?
            .unwrap()
            .values(),
        &[Value::Integer(7)]
    );

    // Controls: ordinary escape strings, digits, dollar quotes and parameters.
    for (sql, expected) in [
        ("SELECT E'hi'", "hi"),
        ("SELECT E'hi' AS a1", "hi"),
        ("SELECT $tag$E'x'$tag$", "E'x'"),
        ("SELECT $$hi$$", "hi"),
        ("SELECT 'a$b'", "a$b"),
    ] {
        assert_eq!(
            c.query_optional(sql, &[])?.unwrap().get(0),
            Some(ValueRef::Text(expected)),
            "{sql}"
        );
    }
    assert_eq!(
        c.query_optional("SELECT E'hi', $1::TEXT", &[ValueRef::Text("x")])?
            .unwrap()
            .values(),
        &[Value::Text("hi".to_owned()), Value::Text("x".to_owned())]
    );

    // MQ-0186: a numeric token immediately before E'... is a syntax error.
    for sql in ["SELECT 1E'a'", "SELECT 1e'a'", "SELECT 1.0E'a'"] {
        let error = c.query_optional(sql, &[]).unwrap_err();
        assert_eq!(error.kind(), mqlite::ErrorKind::Syntax, "{sql}");
        assert_eq!(error.sqlstate(), Some("42601"), "{sql}");
    }

    // An identifier ending in a digit absorbs the following `E`, which is
    // therefore part of a typed-literal name, not an escape-string prefix.
    for sql in [
        "SELECT x1E'a'",
        "SELECT a1E'a'",
        "SELECT a1e'a'",
        "SELECT _1E'x'",
        "SELECT t.a1E'x'",
    ] {
        let error = c.query_optional(sql, &[]).unwrap_err();
        assert_eq!(error.kind(), mqlite::ErrorKind::NotImplemented, "{sql}");
        assert_eq!(error.sqlstate(), Some("0A000"), "{sql}");
    }
    // Hex and `L`-suffixed numeric tokens also absorb a trailing `E`; the
    // remainder is malformed SQL, not an internal state error.
    for sql in [
        "SELECT 0x1E'a'",
        "SELECT 0x1e'x'",
        "SELECT 1LE'a'",
        "SELECT 1$$ E'x'$$",
        "SELECT 1.0$$ E'x'$$",
        "SELECT $$abc$$E'x'",
    ] {
        let error = c.query_optional(sql, &[]).unwrap_err();
        assert_eq!(error.kind(), mqlite::ErrorKind::Syntax, "{sql}");
        assert_eq!(error.sqlstate(), Some("42601"), "{sql}");
    }

    // Non-ASCII characters are identifier parts just like in the tokenizer.
    c.execute(
        "CREATE TABLE nonascii(\"\u{20ac}$b$c\" INTEGER PRIMARY KEY, s TEXT)",
        &[],
    )?;
    c.execute("INSERT INTO nonascii VALUES (1, 'hi')", &[])?;
    assert_eq!(
        c.query_optional("SELECT \u{20ac}$b$c, E'hi' FROM nonascii", &[])?
            .unwrap()
            .values(),
        &[Value::Integer(1), Value::Text("hi".to_owned())]
    );
    assert_eq!(
        c.query_optional("SELECT E'hi', \u{20ac}$b$c FROM nonascii", &[])?
            .unwrap()
            .values(),
        &[Value::Text("hi".to_owned()), Value::Integer(1)]
    );
    assert_eq!(
        c.query_optional("SELECT 1 AS a\u{1f4be}$$, E'REAL', '$$ E''x'", &[])?
            .unwrap()
            .values(),
        &[
            Value::Integer(1),
            Value::Text("REAL".to_owned()),
            Value::Text("$$ E'x".to_owned()),
        ]
    );
    Ok(())
}

#[test]
fn supported_aggregates_in_group_by_are_grouping_errors() -> mqlite::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("grouping_keys"), Default::default())?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER)", &[])?;
    c.execute("INSERT INTO t VALUES (1, 10), (2, 10), (3, 20)", &[])?;

    for sql in [
        "SELECT id FROM t GROUP BY MAX(id)",
        "SELECT id FROM t GROUP BY COUNT(*)",
        "SELECT id FROM t GROUP BY MAX(id) + 1",
        "SELECT MAX(id) FROM t GROUP BY 1",
        "SELECT MAX(id) AS m FROM t GROUP BY m",
        // A nested aggregate in the grouping key reaches the same grouping
        // classification instead of an unsupported-aggregate error.
        "SELECT id FROM t GROUP BY COUNT(MAX(id))",
        "SELECT id FROM t GROUP BY SUM(MAX(id))",
    ] {
        let error = c.query_optional(sql, &[]).unwrap_err();
        assert_eq!(error.kind(), mqlite::ErrorKind::Grouping, "{sql}");
        assert_eq!(error.sqlstate(), Some("42803"), "{sql}");
    }
    // An unsupported function keeps its own classification.
    let error = c
        .query_optional("SELECT id FROM t GROUP BY ABS(id)", &[])
        .unwrap_err();
    assert_eq!(error.kind(), mqlite::ErrorKind::NotImplemented);
    assert_eq!(error.sqlstate(), Some("0A000"));

    // The call is validated before the grouping classification, so malformed
    // aggregates keep their arity, missing-column and input-type errors.
    let error = c
        .query_optional("SELECT id FROM t GROUP BY MAX(no_such_col)", &[])
        .unwrap_err();
    assert_eq!(error.kind(), mqlite::ErrorKind::ColumnNotFound);
    assert_eq!(error.sqlstate(), Some("42703"));
    for sql in [
        "SELECT id FROM t GROUP BY MAX()",
        "SELECT id FROM t GROUP BY MAX(1, 2)",
        "SELECT id FROM t GROUP BY SUM('x')",
    ] {
        let error = c.query_optional(sql, &[]).unwrap_err();
        assert_eq!(error.kind(), mqlite::ErrorKind::NotImplemented, "{sql}");
        assert_eq!(error.sqlstate(), Some("0A000"), "{sql}");
    }

    let mut rows = c.query(
        "SELECT n, COUNT(*), MAX(id) FROM t GROUP BY n ORDER BY n",
        &[],
    )?;
    let mut values = Vec::new();
    while let Some(row) = rows.next_row()? {
        values.push(row.to_owned().values().to_vec());
    }
    assert_eq!(
        values,
        vec![
            vec![Value::Integer(10), Value::BigInt(2), Value::Integer(2)],
            vec![Value::Integer(20), Value::BigInt(1), Value::Integer(3)],
        ]
    );
    Ok(())
}

#[test]
fn nul_bytes_in_delimited_identifiers_are_syntax_errors() -> mqlite::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("nul_identifiers"), Default::default())?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE base(id INTEGER PRIMARY KEY, v INTEGER)", &[])?;

    for sql in [
        "CREATE TABLE \"a\0b\"(id INTEGER PRIMARY KEY)",
        "CREATE TABLE ok(\"x\0y\" INTEGER PRIMARY KEY)",
        "CREATE INDEX \"i\0x\" ON base(v)",
        // The parser also accepts a single-quoted token as an identifier.
        "CREATE TABLE 'a\0b'(id INTEGER PRIMARY KEY)",
        "CREATE TABLE via_literal('x\0y' INTEGER PRIMARY KEY)",
    ] {
        let error = c.execute(sql, &[]).unwrap_err();
        assert_eq!(error.kind(), mqlite::ErrorKind::Syntax, "{sql:?}");
        assert_eq!(error.sqlstate(), Some("42601"), "{sql:?}");
    }
    let error = c
        .prepare("CREATE TABLE 'a\0b'(id INTEGER PRIMARY KEY)")
        .err()
        .unwrap();
    assert_eq!(error.sqlstate(), Some("42601"));
    let error = c.execute("CREATE TABLE IF NOT EXISTS base(id INTEGER PRIMARY KEY, CONSTRAINT 'a\0b' CHECK(id > 0))", &[]).unwrap_err();
    assert_eq!(error.sqlstate(), Some("42601"));
    for sql in [
        "SELECT 1 AS 'a\0b'",
        "SELECT base.'a\0b' FROM base",
        "SELECT id FROM 'a\0b'",
        "INSERT INTO 'a\0b' VALUES (1)",
        "INSERT INTO base('a\0b') VALUES (1)",
        "UPDATE 'a\0b' SET id = 1",
        "UPDATE base SET 'a\0b' = 1",
        "DELETE FROM 'a\0b'",
        "CREATE INDEX ix ON base(base.'a\0b')",
        "CREATE TABLE IF NOT EXISTS base(id INTEGER PRIMARY KEY, CHECK(COALESCE(base.'a\0b', 1) > 0))",
        "CREATE INDEX 'a\0b' ON base(v)",
        "CREATE INDEX ix ON 'a\0b'(v)",
        "DROP TABLE IF EXISTS 'a\0b'",
        "EXPLAIN CREATE TABLE 'a\0b'(id INTEGER PRIMARY KEY)",
        "CREATE TABLE IF NOT EXISTS base(id INTEGER PRIMARY KEY, CHECK(base.'a\0b' > 0))",
        "CREATE TABLE IF NOT EXISTS base(id INTEGER PRIMARY KEY, UNIQUE(id) INCLUDE ('a\0b'))",
        "INSERT INTO base VALUES (1, 1) ON CONFLICT ON CONSTRAINT 'a\0b' DO NOTHING",
    ] {
        assert_eq!(
            c.prepare(sql)
                .err()
                .unwrap_or_else(|| panic!("accepted {sql:?}"))
                .sqlstate(),
            Some("42601"),
            "{sql:?}"
        );
    }
    // Check key lists and expressions even when IF NOT EXISTS skips DDL.
    for sql in [
        "CREATE TABLE IF NOT EXISTS base(id INTEGER PRIMARY KEY, CHECK(CASE WHEN id > 0 THEN base.'a\0b' ELSE 1 END > 0))",
        "CREATE TABLE IF NOT EXISTS base(id INTEGER PRIMARY KEY, CHECK(base.'a\0b' IS UNKNOWN))",
        "CREATE TABLE IF NOT EXISTS base(id INTEGER PRIMARY KEY, CHECK(base.'a\0b' IS NOT UNKNOWN))",
        "CREATE INDEX ix ON base('a\0b')",
        "CREATE TABLE IF NOT EXISTS base(id INTEGER, PRIMARY KEY ('a\0b'))",
        "CREATE TABLE IF NOT EXISTS base(id INTEGER, UNIQUE ('a\0b'))",
        "CREATE TABLE IF NOT EXISTS base(id INTEGER, CHECK(CASE base.'a\0b' WHEN 1 THEN 2 ELSE 3 END > 0))",
        "CREATE TABLE IF NOT EXISTS base(id INTEGER, CHECK(CASE WHEN base.'a\0b' > 0 THEN 1 ELSE 2 END > 0))",
        "CREATE TABLE IF NOT EXISTS base(id INTEGER, CHECK(CASE WHEN id > 0 THEN 1 ELSE base.'a\0b' END > 0))",
    ] {
        assert_eq!(
            c.prepare(sql)
                .err()
                .unwrap_or_else(|| panic!("accepted {sql:?}"))
                .sqlstate(),
            Some("42601"),
            "{sql:?}"
        );
        assert_eq!(
            c.execute(sql, &[])
                .err()
                .unwrap_or_else(|| panic!("accepted {sql:?}"))
                .sqlstate(),
            Some("42601"),
            "{sql:?}"
        );
    }
    for sql in [
        "SELECT 'a\0b'.* FROM base",
        "INSERT INTO base AS 'a\0b' VALUES (1, 1)",
        "INSERT INTO base VALUES (1, 1) ON CONFLICT (id) DO UPDATE SET 'a\0b' = 1",
        "INSERT INTO base VALUES (1, 1) ON CONFLICT (id) DO UPDATE SET v = base.'a\0b'",
        "SELECT id FROM base UNION SELECT base.'a\0b' FROM base",
        "SELECT id FROM base AS b JOIN base AS c ON b.id = c.'a\0b'",
        "SELECT id FROM base AS b('a\0b')",
        "SELECT id FROM base ORDER BY base.'a\0b'",
    ] {
        assert_eq!(
            c.prepare(sql)
                .err()
                .unwrap_or_else(|| panic!("accepted {sql:?}"))
                .sqlstate(),
            Some("42601"),
            "{sql:?}"
        );
    }
    let derived_control = "SELECT id FROM (SELECT id FROM base) AS d('ab')";
    c.prepare(derived_control)?;
    let derived = "SELECT id FROM (SELECT id FROM base) AS d('a\0b')";
    let error = c
        .prepare(derived)
        .err()
        .unwrap_or_else(|| panic!("accepted {derived:?}"));
    assert_eq!(error.sqlstate(), Some("42601"), "{derived:?}");
    assert!(
        error.to_string().contains("NUL byte in quoted identifier"),
        "{derived:?}: {error}"
    );
    let sql = "CREATE TABLE IF NOT EXISTS base(id INTEGER PRIMARY KEY, CHECK(base.'a\0b' > 0))";
    assert_eq!(c.execute(sql, &[]).unwrap_err().sqlstate(), Some("42601"));
    let nested = "CREATE TABLE IF NOT EXISTS base(id INTEGER PRIMARY KEY, CHECK(COALESCE(base.'a\0b', 1) > 0))";
    assert_eq!(
        c.execute(nested, &[]).unwrap_err().sqlstate(),
        Some("42601")
    );
    // Failed DDL leaves no catalog object behind.
    assert_eq!(c.table_names()?, vec!["base".to_owned()]);
    Ok(())
}

#[test]
fn nul_bytes_in_text_literals_are_invalid_parameters() -> mqlite::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("nul_literals"), Default::default())?;
    let mut c = db.connect()?;
    // Identifier positions stay `Syntax`, but an ordinary, escape-string or
    // dollar-quoted TEXT literal reaches binder validation and reports the
    // unsupported value instead.
    for (sql, context) in [
        ("SELECT 'a\u{0}b'", "ordinary literal"),
        ("SELECT E'a\u{0}b'", "escape-string literal"),
        ("SELECT $$a\u{0}b$$", "dollar-quoted literal"),
    ] {
        let error = c.query_optional(sql, &[]).unwrap_err();
        assert_eq!(
            error.kind(),
            mqlite::ErrorKind::InvalidParameter,
            "{context}"
        );
        assert_eq!(error.sqlstate(), Some("22023"), "{context}");
    }
    // A NUL in an identifier position is still a syntax error.
    let sql = "CREATE TABLE \"a\u{0}b\"(id INTEGER PRIMARY KEY)";
    let error = c.execute(sql, &[]).unwrap_err();
    assert_eq!(error.kind(), mqlite::ErrorKind::Syntax, "{sql:?}");
    assert_eq!(error.sqlstate(), Some("42601"), "{sql:?}");
    Ok(())
}

#[test]
fn nul_bytes_in_non_name_identifier_positions_are_syntax_errors() -> mqlite::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(
        &dir.path().join("nul_identifier_positions"),
        Default::default(),
    )?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE p(id INTEGER PRIMARY KEY)", &[])?;
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, x INTEGER)", &[])?;

    // Single-quoted tokens the parser accepts as identifiers in constraint,
    // foreign-key and conflict-target positions must be rejected as syntax.
    for sql in [
        "CREATE TABLE c1(id INTEGER CONSTRAINT 'a\u{0}b' PRIMARY KEY)",
        "CREATE TABLE c2(id INTEGER PRIMARY KEY, u INTEGER, CONSTRAINT 'a\u{0}b' UNIQUE(u))",
        "CREATE TABLE c3(id INTEGER PRIMARY KEY, CONSTRAINT 'a\u{0}b' CHECK(id > 0))",
        "CREATE TABLE c4(id INTEGER PRIMARY KEY, x INTEGER, FOREIGN KEY ('a\u{0}b') REFERENCES p(id))",
        "CREATE TABLE c5(id INTEGER PRIMARY KEY, x INTEGER, FOREIGN KEY (x) REFERENCES p('a\u{0}b'))",
        "CREATE TABLE c6(id INTEGER PRIMARY KEY, x INTEGER, FOREIGN KEY (x) REFERENCES p(id), CONSTRAINT 'a\u{0}b' CHECK(id > 0))",
    ] {
        let prepared_error = c.prepare(sql).err().unwrap();
        assert_eq!(prepared_error.sqlstate(), Some("42601"), "{sql:?}");
        let error = c.execute(sql, &[]).unwrap_err();
        assert_eq!(error.kind(), mqlite::ErrorKind::Syntax, "{sql:?}");
        assert_eq!(error.sqlstate(), Some("42601"), "{sql:?}");
    }
    assert_eq!(
        c.prepare("INSERT INTO t VALUES (1, 1) ON CONFLICT ('a\u{0}b') DO NOTHING")
            .err()
            .unwrap()
            .sqlstate(),
        Some("42601")
    );
    let error = c
        .execute(
            "INSERT INTO t VALUES (1, 1) ON CONFLICT ('a\u{0}b') DO NOTHING",
            &[],
        )
        .unwrap_err();
    assert_eq!(error.kind(), mqlite::ErrorKind::Syntax);
    assert_eq!(error.sqlstate(), Some("42601"));
    let sql = "SELECT t.'a\u{0}b' FROM t";
    let error = c.query_optional(sql, &[]).unwrap_err();
    assert_eq!(error.kind(), mqlite::ErrorKind::Syntax, "{sql:?}");
    assert_eq!(error.sqlstate(), Some("42601"), "{sql:?}");
    c.execute("BEGIN", &[])?;
    let error = c.execute("SAVEPOINT 'a\u{0}b'", &[]).unwrap_err();
    assert_eq!(error.kind(), mqlite::ErrorKind::Syntax);
    assert_eq!(error.sqlstate(), Some("42601"));
    c.execute("ROLLBACK", &[])?;

    let mut names = c.table_names()?;
    names.sort();
    assert_eq!(names, vec!["p".to_owned(), "t".to_owned()]);
    Ok(())
}
