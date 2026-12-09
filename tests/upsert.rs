//! Targeted insert-or-update across conflict resolution, constraints and transactions.

use mqlite::{Database, DatabaseOptions, ErrorKind, Mode, Result, Value, ValueRef};

#[test]
fn upsert_binds_old_candidate_and_final_row_separately() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut c = db.connect()?;
    c.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER DEFAULT 9, old_n INTEGER)",
        &[],
    )?;
    c.execute("CREATE UNIQUE INDEX duplicate_arbiter ON t(id)", &[])?;
    let sql = "INSERT INTO t AS target(id) VALUES($1)
               ON CONFLICT(id) DO UPDATE SET n=excluded.n+1, old_n=target.n
               RETURNING id,n,old_n";
    let prepared = c.prepare(sql)?;
    for (n, old_n) in [
        (9, Value::Null),
        (10, Value::Integer(9)),
        (10, Value::Integer(10)),
    ] {
        let mut rows = c.query(&prepared, &[ValueRef::Integer(1)])?;
        assert_eq!(
            rows.next_row()?.unwrap().to_owned().values(),
            &[Value::Integer(1), Value::Integer(n), old_n]
        );
        assert!(rows.next_row()?.is_none());
    }
    assert_eq!(
        c.execute(
            "INSERT INTO t(id) VALUES(1) ON CONFLICT(id) DO UPDATE SET n=t.n",
            &[]
        )?,
        1
    );
    for (action, kind) in [
        ("SET n=n", ErrorKind::AmbiguousColumn),
        ("SET n=t.n", ErrorKind::TableNotFound),
        ("SET n=1,n=2", ErrorKind::InvalidParameter),
        ("SET n=2 WHERE target.id=1", ErrorKind::NotImplemented),
    ] {
        let sql =
            format!("INSERT INTO t AS target(id) VALUES(1) ON CONFLICT(id) DO UPDATE {action}");
        assert_eq!(c.execute(sql.as_str(), &[]).unwrap_err().kind(), kind);
    }
    assert_eq!(
        c.query(
            "INSERT INTO t(id) VALUES(1) ON CONFLICT(id) DO UPDATE SET n=3 RETURNING excluded.n",
            &[]
        )
        .err()
        .unwrap()
        .kind(),
        ErrorKind::TableNotFound
    );
    let ambiguous =
        "INSERT INTO t AS excluded(id) VALUES(1) ON CONFLICT(id) DO UPDATE SET n=excluded.n";
    assert_eq!(
        c.execute(ambiguous, &[]).unwrap_err().sqlstate(),
        Some("42P09")
    );
    Ok(())
}

#[test]
fn upsert_updates_the_secondary_unique_owner_and_checks_the_final_row() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE p(id INTEGER PRIMARY KEY)", &[])?;
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, parent INTEGER REFERENCES p(id), n INTEGER NOT NULL CHECK(n>0), UNIQUE(a,b))", &[])?;
    c.execute("INSERT INTO p VALUES(1)", &[])?;
    c.execute("INSERT INTO t VALUES(1,10,11,1,1),(2,20,21,1,1)", &[])?;
    // Both keys collide with existing rows. Only the row chosen by (b,a) changes.
    let input = "INSERT INTO t VALUES(2,10,11,99,2) ON CONFLICT(b,a) DO UPDATE";
    let sql = format!("{input} SET n=excluded.n RETURNING id,parent,n");
    let mut rows = c.query(sql.as_str(), &[])?;
    assert_eq!(
        rows.next_row()?.unwrap().to_owned().values(),
        &[Value::Integer(1), Value::Integer(1), Value::Integer(2)]
    );
    drop(rows);
    for (assignment, kind) in [
        ("id=excluded.id", ErrorKind::UniqueViolation),
        ("parent=excluded.parent", ErrorKind::ForeignKeyViolation),
    ] {
        let sql = format!("{input} SET {assignment}");
        assert_eq!(c.execute(sql.as_str(), &[]).unwrap_err().kind(), kind);
    }
    for (n, kind) in [
        ("NULL", ErrorKind::NotNullViolation),
        ("0", ErrorKind::CheckViolation),
    ] {
        let sql = format!("INSERT INTO t VALUES(2,10,11,1,{n}) ON CONFLICT(b,a) DO UPDATE SET n=3");
        assert_eq!(c.execute(sql.as_str(), &[]).unwrap_err().kind(), kind);
    }
    assert_eq!(c.execute("INSERT INTO t VALUES(3,NULL,1,1,1),(4,NULL,1,1,2) ON CONFLICT(b,a) DO UPDATE SET n=excluded.n", &[])?, 2);
    c.execute(
        "CREATE TABLE child(id INTEGER PRIMARY KEY REFERENCES t(id))",
        &[],
    )?;
    c.execute("INSERT INTO child VALUES(1)", &[])?;
    assert_eq!(
        c.execute(
            "INSERT INTO t VALUES(80,10,11,1,1) ON CONFLICT(a,b) DO UPDATE SET id=excluded.id",
            &[]
        )
        .unwrap_err()
        .kind(),
        ErrorKind::ForeignKeyViolation
    );
    assert_eq!(db.check_integrity()?.rows, 6);
    Ok(())
}

#[test]
fn upsert_cardinality_follows_the_resulting_primary_key() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)", &[])?;
    c.execute("INSERT INTO t VALUES(1)", &[])?;
    let mut tx = c.transaction(Mode::ReadWrite)?;
    tx.execute("SAVEPOINT s", &[])?;
    for (values, assignment) in [
        ("(1),(2)", "t.id+1"),
        ("(1),(1)", "t.id"),
        ("(3),(3)", "t.id"),
    ] {
        let sql = format!(
            "INSERT INTO t VALUES{values} ON CONFLICT(id) DO UPDATE SET id={assignment} RETURNING id"
        );
        assert_eq!(
            tx.query(sql.as_str(), &[]).err().unwrap().kind(),
            ErrorKind::Cardinality
        );
        tx.execute("ROLLBACK TO s", &[])?;
        assert_eq!(
            tx.query_optional("SELECT id FROM t", &[])?
                .unwrap()
                .values(),
            &[Value::Integer(1)]
        );
    }
    let mut rows = tx.query(
        "INSERT INTO t VALUES(1),(1) ON CONFLICT(id) DO UPDATE SET id=t.id+1 RETURNING id",
        &[],
    )?;
    for id in [2, 1] {
        assert_eq!(
            rows.next_row()?.unwrap().get(0),
            Some(ValueRef::Integer(id))
        );
    }
    assert!(rows.next_row()?.is_none());
    drop(rows);
    tx.commit()?;
    Ok(())
}

#[test]
fn later_upsert_exhausts_live_memory_and_savepoint_restores_earlier_edits() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let mut options = DatabaseOptions::default();
    options.statement_memory_limit = 4_200;
    let db = Database::create_new(&dir.path().join("db"), options)?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)", &[])?;
    let large = "z".repeat(1300);
    c.execute("INSERT INTO t VALUES (2,$1)", &[ValueRef::Text(&large)])?;
    let mut tx = c.transaction(Mode::ReadWrite)?;
    tx.execute("SAVEPOINT s", &[])?;
    // The first row and its RETURNING value fit. The second needs old,
    // candidate and final rows while the first result is still buffered.
    let err = tx.query("INSERT INTO t VALUES (1,$1),(2,$1) ON CONFLICT(id) DO UPDATE SET v=excluded.v RETURNING v", &[ValueRef::Text(&large)]).err().unwrap();
    assert_eq!(err.kind(), ErrorKind::ResourceLimit);
    tx.execute("ROLLBACK TO s", &[])?;
    assert_eq!(
        tx.query_optional("SELECT id FROM t", &[])?
            .unwrap()
            .values(),
        &[Value::Integer(2)]
    );
    let mut rows = tx.query(
        "INSERT INTO t VALUES(2,$1) ON CONFLICT(id) DO UPDATE SET v=excluded.v RETURNING v",
        &[ValueRef::Text(&large)],
    )?;
    assert_eq!(
        rows.next_row()?.unwrap().get(0),
        Some(ValueRef::Text(&large))
    );
    drop(rows);
    tx.commit()?;
    Ok(())
}

#[test]
fn multirow_upsert_budgets_affected_primary_keys_without_returning() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let mut options = DatabaseOptions::default();
    options.statement_memory_limit = 2048;
    let db = Database::create_new(&dir.path().join("db"), options)?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)", &[])?;
    let values = (1..100)
        .map(|id| format!("({id})"))
        .collect::<Vec<_>>()
        .join(",");
    let insert = format!("INSERT INTO t VALUES {values}");
    let upsert = format!("{insert} ON CONFLICT(id) DO UPDATE SET id=excluded.id");
    assert_eq!(
        c.execute(upsert.as_str(), &[]).unwrap_err().kind(),
        ErrorKind::ResourceLimit
    );
    assert!(c.query_optional("SELECT id FROM t", &[])?.is_none());
    assert_eq!(c.execute(insert.as_str(), &[])?, 99);
    Ok(())
}

#[test]
fn overlapping_upserts_preserve_serializable_commit() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut first = db.connect()?;
    let mut second = db.connect()?;
    first.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER)", &[])?;
    let sql = "INSERT INTO t VALUES(1,1) ON CONFLICT(id) DO UPDATE SET n=t.n+excluded.n";
    for n in [1, 2] {
        let mut a = first.transaction(Mode::ReadWrite)?;
        let mut b = second.transaction(Mode::ReadWrite)?;
        assert_eq!(a.execute(sql, &[])?, 1);
        assert_eq!(b.execute(sql, &[])?, 1);
        a.commit()?;
        assert_eq!(
            b.commit().unwrap_err().kind(),
            ErrorKind::SerializationFailure
        );
        assert_eq!(
            first
                .query_optional("SELECT n FROM t", &[])?
                .unwrap()
                .get(0),
            Some(ValueRef::Integer(n))
        );
    }
    Ok(())
}
