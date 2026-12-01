use mqlite::{Connection, Database, ErrorKind, Params, Result, Value, ValueRef};

fn rows(conn: &mut Connection, sql: &str, params: Params<'_>) -> Result<Vec<Vec<Value>>> {
    let mut cursor = conn.query(sql, params)?;
    let mut result = Vec::new();
    while let Some(row) = cursor.next_row()? {
        result.push(row.values().map(Value::from).collect());
    }
    Ok(result)
}

#[test]
fn integer_extrema_use_typed_arguments_and_respect_grouping() -> Result<()> {
    use Value::{BigInt, Integer, Null};
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut conn = db.connect()?;
    conn.execute(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, grp INTEGER, n BIGINT, payload TEXT)",
        &[],
    )?;
    conn.execute("CREATE INDEX grouped ON t(grp,n)", &[])?;
    conn.execute(
        "INSERT INTO t VALUES (1,1,5,'a'), (2,2,NULL,'b'), (3,1,-4,'c'), (4,1,3,'d')",
        &[],
    )?;
    let projected = "SELECT grp, MIN(id), MAX(id), MIN(n), MAX(n), COALESCE(MAX(n), -1) FROM t";
    let expected = vec![
        vec![
            Integer(1),
            Integer(1),
            Integer(4),
            BigInt(-4),
            BigInt(5),
            BigInt(5),
        ],
        vec![Integer(2), Integer(2), Integer(2), Null, Null, BigInt(-1)],
    ];
    let streaming = format!("{projected} GROUP BY grp HAVING COALESCE(MIN(n),0) <= 0 ORDER BY grp");
    let plan = rows(&mut conn, &format!("EXPLAIN {streaming}"), &[])?;
    assert!(
        matches!(&plan[0][0], Value::Text(text) if text.contains("StreamAggregate") && text.contains("IndexOnlyScan")),
        "{plan:?}"
    );
    assert_eq!(rows(&mut conn, &streaming, &[])?, expected);
    let materialized = streaming.replace("grp", "(grp + 0)");
    let plan = rows(&mut conn, &format!("EXPLAIN {materialized}"), &[])?;
    assert!(
        matches!(&plan[0][0], Value::Text(text) if text.contains("Aggregate") && !text.contains("StreamAggregate")),
        "{plan:?}"
    );
    assert_eq!(rows(&mut conn, &materialized, &[])?, expected);
    assert_eq!(
        rows(
            &mut conn,
            "SELECT COALESCE(MAX(n),-1)+1, MIN(id) FROM t WHERE grp=99",
            &[]
        )?,
        [vec![BigInt(0), Null]]
    );
    assert!(
        rows(
            &mut conn,
            "SELECT MIN(id) FROM t WHERE grp=99 GROUP BY grp",
            &[]
        )?
        .is_empty()
    );
    assert_eq!(
        rows(
            &mut conn,
            "SELECT MAX(NULL::BIGINT), MIN($1::INTEGER)",
            &[ValueRef::Null]
        )?,
        [vec![Null, Null]]
    );
    for sql in [
        "SELECT MIN(NULL)",
        "SELECT MAX(TRUE)",
        "SELECT MIN('abc')",
        "SELECT MAX(MIN(id)) FROM t",
        "SELECT MAX(DISTINCT id) FROM t",
    ] {
        assert_eq!(
            conn.query_optional(sql, &[]).unwrap_err().kind(),
            ErrorKind::NotImplemented,
            "{sql}"
        );
    }
    assert_eq!(
        conn.query_optional("SELECT MAX($1)", &[ValueRef::Null])
            .unwrap_err()
            .kind(),
        ErrorKind::NotImplemented
    );
    assert_eq!(
        conn.query_optional(
            "SELECT COALESCE(MAX(id),0) AS maximum FROM t GROUP BY maximum",
            &[]
        )
        .unwrap_err()
        .kind(),
        ErrorKind::Grouping
    );
    assert_eq!(
        conn.query_optional("SELECT MAX(id) IN (1) AS k FROM t GROUP BY k", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::Grouping
    );
    Ok(())
}

#[test]
fn coalesce_resolves_types_before_lazy_scalar_evaluation() -> Result<()> {
    use Value::{BigInt, Boolean, Integer, Null, Text};
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut conn = db.connect()?;
    assert_eq!(
        rows(
            &mut conn,
            "SELECT COALESCE(1,2::BIGINT), COALESCE(NULL,NULL), COALESCE(NULL,FALSE), COALESCE('s')",
            &[]
        )?,
        [vec![BigInt(1), Null, Boolean(false), Text("s".into())]]
    );
    for sql in [
        "SELECT COALESCE(1, TRUE)",
        "SELECT COALESCE(COALESCE(NULL,NULL), 1)",
    ] {
        assert_eq!(
            conn.query_optional(sql, &[]).unwrap_err().kind(),
            ErrorKind::TypeMismatch
        );
    }
    assert_eq!(
        conn.query_optional("SELECT COALESCE()", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::Syntax
    );
    let prepared = conn.prepare("SELECT COALESCE($1, 2)")?;
    for (parameter, expected) in [
        (ValueRef::Null, Integer(2)),
        (ValueRef::BigInt(-7), BigInt(-7)),
        (ValueRef::Integer(9), Integer(9)),
    ] {
        assert_eq!(
            conn.query_optional(&prepared, &[parameter])?
                .unwrap()
                .values(),
            &[expected]
        );
    }
    assert_eq!(
        conn.query_optional(&prepared, &[ValueRef::Text("1")])
            .unwrap_err()
            .kind(),
        ErrorKind::TypeMismatch
    );
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)", &[])?;
    conn.execute("INSERT INTO t VALUES (0, 3), (1,NULL)", &[])?;
    assert_eq!(
        rows(
            &mut conn,
            "SELECT COALESCE(n, 1/id) FROM t ORDER BY id",
            &[]
        )?,
        [vec![Integer(3)], vec![Integer(1)]]
    );
    conn.execute("UPDATE t SET n=NULL WHERE id=0", &[])?;
    assert_eq!(
        conn.query_optional("SELECT COALESCE(n, 1/id) FROM t WHERE id=0", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::DivisionByZero
    );
    Ok(())
}

#[test]
fn list_membership_binds_atoms_and_preserves_unknown() -> Result<()> {
    use Value::{Boolean, Integer, Null};
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut conn = db.connect()?;
    assert_eq!(
        rows(
            &mut conn,
            "SELECT 2 IN (NULL,2,2), 2 NOT IN (3,NULL), NULL IN (1,TRUE), 1 NOT IN (2,3), 1 IN (2), -2 IN (-2::BIGINT), FALSE IN (TRUE,NULL)",
            &[]
        )?,
        [vec![
            Boolean(true),
            Null,
            Null,
            Boolean(true),
            Boolean(false),
            Boolean(true),
            Null
        ]]
    );
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, k TEXT)", &[])?;
    conn.execute("INSERT INTO t VALUES (1,'a'), (2,'b'), (3,NULL)", &[])?;
    let prepared = conn.prepare("SELECT id FROM t WHERE k IN ($1, $2)")?;
    for (a, b, expected) in [
        (ValueRef::Text("b"), ValueRef::Null, Some(Integer(2))),
        (ValueRef::Text("a"), ValueRef::Text("a"), Some(Integer(1))),
        (ValueRef::Null, ValueRef::Null, None),
    ] {
        assert_eq!(
            conn.query_optional(&prepared, &[a, b])?
                .map(|row| row.values()[0].clone()),
            expected
        );
    }
    assert_eq!(
        conn.execute("UPDATE t SET k=COALESCE(k,'c') WHERE id IN (1, 1, 3)", &[])?,
        2
    );
    assert_eq!(
        rows(
            &mut conn,
            "DELETE FROM t WHERE id=3 RETURNING k IN ('c')",
            &[]
        )?,
        [vec![Boolean(true)]]
    );
    assert_eq!(
        conn.query_optional("SELECT 1 IN (1, TRUE)", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::TypeMismatch
    );
    for (sql, params, expected) in [
        (
            "SELECT NULL IN ('bad'::INTEGER)",
            &[][..],
            ErrorKind::InvalidTextRepresentation,
        ),
        (
            "SELECT NULL::INTEGER IN ('bad'::INTEGER)",
            &[][..],
            ErrorKind::InvalidTextRepresentation,
        ),
        (
            "SELECT 1 IN (1, 'bad'::INTEGER)",
            &[][..],
            ErrorKind::InvalidTextRepresentation,
        ),
        (
            "SELECT NULL IN (3000000000::INTEGER)",
            &[][..],
            ErrorKind::NumericOverflow,
        ),
        (
            "SELECT 1 IN (1, 3000000000::INTEGER)",
            &[][..],
            ErrorKind::NumericOverflow,
        ),
        (
            "SELECT id IN (1, $1::INTEGER) FROM t WHERE id = 1",
            &[ValueRef::Text("bad")][..],
            ErrorKind::InvalidTextRepresentation,
        ),
    ] {
        assert_eq!(
            conn.query_optional(sql, params).unwrap_err().kind(),
            expected,
            "{sql}"
        );
    }
    assert_eq!(
        conn.query_optional("SELECT 1 IN ()", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::Syntax
    );
    for sql in [
        "SELECT id IN (k) FROM t",
        "SELECT 1 IN (1+0)",
        "SELECT 1 IN (SELECT id FROM t)",
    ] {
        assert_eq!(
            conn.query_optional(sql, &[]).unwrap_err().kind(),
            ErrorKind::NotImplemented,
            "{sql}"
        );
    }
    Ok(())
}

#[test]
fn statement_only_forms_cannot_enter_stored_expressions() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut conn = db.connect()?;
    for sql in [
        "CREATE TABLE bad (id INTEGER PRIMARY KEY, n INTEGER DEFAULT (1 + COALESCE(NULL,0)))",
        "CREATE TABLE bad (id INTEGER PRIMARY KEY, ok BOOLEAN DEFAULT (NOT (1 IN (2))))",
        "CREATE TABLE bad (id INTEGER PRIMARY KEY CHECK (id + COALESCE(NULL,2) > 0))",
        "CREATE TABLE bad (id INTEGER PRIMARY KEY, CHECK (TRUE OR id NOT IN (1,2)))",
    ] {
        assert_eq!(
            conn.execute(sql, &[]).unwrap_err().kind(),
            ErrorKind::NotImplemented,
            "{sql}"
        );
    }
    Ok(())
}
