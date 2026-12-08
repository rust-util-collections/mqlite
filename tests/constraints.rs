//! SQL constraints and atomic maintenance of persistent index entries.

use mqlite::{Database, ErrorKind, Result, Value};

#[test]
fn conditional_ddl_shares_the_table_and_index_namespace() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE ledger (id INTEGER PRIMARY KEY)", &[])?;
    c.execute("INSERT INTO ledger VALUES (1)", &[])?;
    for (kind, definition) in [
        ("TABLE", "ledger_pkey (id INTEGER PRIMARY KEY)"),
        ("INDEX", "ledger ON ledger(id)"),
    ] {
        let ddl = format!("CREATE {kind} IF NOT EXISTS {definition}");
        c.execute(ddl.as_str(), &[])?;
        let ddl = format!("CREATE {kind} {definition}");
        assert_eq!(
            c.execute(ddl.as_str(), &[]).unwrap_err().kind(),
            ErrorKind::DuplicateObject
        );
    }
    let report = db.check_integrity()?;
    assert_eq!(
        (report.tables, report.rows, report.index_entries),
        (1, 1, 0)
    );
    Ok(())
}

#[test]
fn key_preserving_point_update_observes_old_assignments_and_rebinds_after_ddl() -> Result<()> {
    use mqlite::ValueRef;
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut c = db.connect()?;
    c.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY,a INTEGER,b INTEGER,note TEXT, CHECK (a >= 0))",
        &[],
    )?;
    c.execute("CREATE INDEX by_note ON t(note)", &[])?;
    c.execute("INSERT INTO t VALUES(1,7,11,'note'),(2,3,2,'other')", &[])?;
    let update = c.prepare("UPDATE t SET a=b,b=a WHERE id=$1 AND a>0 RETURNING a,b,note")?;
    {
        let mut rows = c.query(&update, &[ValueRef::Integer(1)])?;
        assert_eq!(
            rows.next_row()?.unwrap().to_owned().values(),
            &[
                Value::Integer(11),
                Value::Integer(7),
                Value::Text("note".into())
            ]
        );
        assert!(rows.next_row()?.is_none());
        assert_eq!(rows.stats().row_gets, 1);
        assert_eq!(rows.stats().row_writes, 1);
        assert_eq!(rows.stats().index_writes, 0);
    }
    assert_eq!(c.execute("UPDATE t SET a=a WHERE id=1", &[])?, 1);
    assert_eq!(c.last_statement_stats().row_writes, 0);
    assert_eq!(
        c.execute("UPDATE t SET a=-1 WHERE id=1 AND b=7", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::CheckViolation
    );
    assert_eq!(
        c.query_optional("SELECT a,b FROM t WHERE id=1", &[])?
            .unwrap()
            .values(),
        &[Value::Integer(11), Value::Integer(7)]
    );
    assert_eq!(c.execute("UPDATE t SET a=9 WHERE id=1 AND b=8", &[])?, 0);
    assert_eq!(c.execute("UPDATE t SET a=9 WHERE id=99", &[])?, 0);
    {
        let mut tx = c.transaction(mqlite::Mode::ReadWrite)?;
        tx.execute("SAVEPOINT s", &[])?;
        tx.execute("UPDATE t SET a=42 WHERE id=1", &[])?;
        tx.execute("ROLLBACK TO s", &[])?;
        tx.commit()?;
    }
    c.execute("CREATE INDEX by_a ON t(a)", &[])?;
    {
        let mut rows = c.query(&update, &[ValueRef::Integer(1)])?;
        assert_eq!(
            rows.next_row()?.unwrap().to_owned().values(),
            &[
                Value::Integer(7),
                Value::Integer(11),
                Value::Text("note".into())
            ]
        );
        assert!(rows.next_row()?.is_none());
        assert_eq!(rows.stats().index_writes, 2);
    }
    assert_eq!(
        c.query_optional("SELECT id FROM t WHERE a=7", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(1))
    );
    db.check_integrity()?;
    Ok(())
}

#[test]
fn composite_keys_nullable_unique_foreign_keys_and_conflict_target() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut c = db.connect()?;
    c.execute(
        "CREATE TABLE parent (a INTEGER NOT NULL, b INTEGER, PRIMARY KEY(a,b))",
        &[],
    )?;
    c.execute("INSERT INTO parent VALUES (1,2)", &[])?;
    c.execute("CREATE TABLE child (id INTEGER PRIMARY KEY, x INTEGER, y INTEGER, tag TEXT, UNIQUE (tag), FOREIGN KEY(x,y) REFERENCES parent(a,b) ON DELETE RESTRICT)", &[])?;
    c.execute(
        "INSERT INTO child VALUES (1,1,2,'a'),(2,NULL,2,NULL),(3,NULL,NULL,NULL)",
        &[],
    )?;
    assert_eq!(
        c.execute("INSERT INTO child VALUES(4,2,1,'b')", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::ForeignKeyViolation
    );
    assert_eq!(
        c.execute("DELETE FROM parent WHERE a=1 AND b=2", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::ForeignKeyViolation
    );
    assert_eq!(
        c.execute("UPDATE parent SET b=3 WHERE a=1 AND b=2", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::ForeignKeyViolation
    );
    assert_eq!(
        c.execute("DROP TABLE parent", &[]).unwrap_err().kind(),
        ErrorKind::Dependency
    );
    assert_eq!(
        c.execute(
            "INSERT INTO child VALUES(1,1,2,'unshared') ON CONFLICT(id) DO NOTHING",
            &[]
        )?,
        0
    );
    assert_eq!(
        c.execute(
            "INSERT INTO child VALUES(4,1,2,'a') ON CONFLICT(id) DO NOTHING",
            &[]
        )
        .unwrap_err()
        .kind(),
        ErrorKind::UniqueViolation
    );
    assert_eq!(
        c.execute(
            "INSERT INTO child VALUES(4,1,2,'a') ON CONFLICT(tag) DO NOTHING",
            &[]
        )?,
        0
    );
    c.execute("DELETE FROM child WHERE id=1", &[])?;
    assert_eq!(c.execute("DELETE FROM parent WHERE a=1 AND b=2", &[])?, 1);
    c.execute("DROP TABLE child, parent", &[])?;
    Ok(())
}

#[test]
fn index_key_moves_update_once_and_unchanged_indexes_are_not_rewritten() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut c = db.connect()?;
    c.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, bucket INTEGER, code TEXT UNIQUE, note TEXT)",
        &[],
    )?;
    c.execute("CREATE INDEX bucket_index ON t(bucket)", &[])?;
    c.execute(
        "INSERT INTO t VALUES (1,1,'a','x'),(2,2,'b','x'),(3,3,'c','x')",
        &[],
    )?;
    assert_eq!(c.execute("UPDATE t SET note = 'y' WHERE id=2", &[])?, 1);
    let stats = c.last_statement_stats();
    assert_eq!(stats.row_writes, 1);
    assert_eq!((stats.index_writes, stats.unique_writes), (0, 0));
    assert_eq!(c.execute("UPDATE t SET note = 'y' WHERE id=2", &[])?, 1);
    assert_eq!(c.last_statement_stats().row_writes, 0);
    assert_eq!(
        c.execute(
            "UPDATE t SET bucket=bucket+1 WHERE bucket>=1 AND bucket<=3",
            &[]
        )?,
        3
    );
    let mut rows = c.query("SELECT bucket FROM t ORDER BY bucket", &[])?;
    for expected in 2..=4 {
        assert_eq!(
            rows.next_row()?.unwrap().to_owned().values(),
            &[Value::Integer(expected)]
        );
    }
    rows.close()?;
    c.execute("UPDATE t SET id=20 WHERE id=2", &[])?;
    assert_eq!(
        c.query_optional("SELECT id FROM t WHERE code='b'", &[])?
            .unwrap()
            .values(),
        &[Value::Integer(20)]
    );
    assert!(
        c.query_optional("SELECT id FROM t WHERE id=2", &[])?
            .is_none()
    );
    assert_eq!(c.execute("DELETE FROM t WHERE bucket=3", &[])?, 1);
    assert!(
        c.query_optional("SELECT id FROM t WHERE code='b'", &[])?
            .is_none()
    );
    Ok(())
}

#[test]
fn failed_unique_index_build_leaves_no_catalog_entry() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)", &[])?;
    c.execute("INSERT INTO t VALUES(1,7),(2,7),(3,NULL),(4,NULL)", &[])?;
    assert_eq!(
        c.execute("CREATE UNIQUE INDEX by_v ON t(v)", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::UniqueViolation
    );
    c.execute("DELETE FROM t WHERE id=2", &[])?;
    c.execute("CREATE UNIQUE INDEX by_v ON t(v)", &[])?;
    assert_eq!(
        c.execute("INSERT INTO t VALUES(5,7)", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::UniqueViolation
    );
    c.execute("INSERT INTO t VALUES(5,NULL)", &[])?;
    assert_eq!(
        c.query_optional("SELECT COUNT(*) FROM t WHERE v IS NULL", &[])?
            .unwrap()
            .values(),
        &[Value::BigInt(3)]
    );
    Ok(())
}

#[test]
fn optimistic_validation_prevents_a_child_parent_race() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE p(id INTEGER PRIMARY KEY)", &[])?;
    c.execute(
        "CREATE TABLE q(id INTEGER PRIMARY KEY, p INTEGER REFERENCES p(id))",
        &[],
    )?;
    c.execute("INSERT INTO p VALUES(1)", &[])?;
    let mut tx = c.transaction(mqlite::Mode::ReadWrite)?;
    tx.execute("INSERT INTO q VALUES(1,1)", &[])?;
    let mut other = db.connect()?;
    let mut deletion = other.transaction(mqlite::Mode::ReadWrite)?;
    deletion.execute("DELETE FROM p WHERE id=1", &[])?;
    tx.commit()?;
    assert_eq!(
        deletion.commit().unwrap_err().kind(),
        ErrorKind::SerializationFailure
    );
    assert_eq!(
        other
            .execute("DELETE FROM p WHERE id=1", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::ForeignKeyViolation
    );
    assert_eq!(db.check_integrity()?.rows, 2);
    Ok(())
}

#[test]
fn partially_bound_composite_unique_index_remains_a_range_scan() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut c = db.connect()?;
    c.execute(
        "CREATE TABLE t (a INTEGER PRIMARY KEY, b INTEGER, c INTEGER)",
        &[],
    )?;
    c.execute("CREATE UNIQUE INDEX u ON t(b,c)", &[])?;
    c.execute("INSERT INTO t VALUES (1,10,20), (2,10,30)", &[])?;
    let mut rows = c.query("SELECT a FROM t WHERE b=10 ORDER BY a", &[])?;
    assert_eq!(
        rows.next_row()?.unwrap().to_owned().values(),
        &[Value::Integer(1)]
    );
    assert_eq!(
        rows.next_row()?.unwrap().to_owned().values(),
        &[Value::Integer(2)]
    );
    assert!(rows.next_row()?.is_none());
    rows.close()?;
    assert_eq!(
        c.query_optional("SELECT a FROM t WHERE b=10 AND c=30", &[])?
            .unwrap()
            .values(),
        &[Value::Integer(2)]
    );
    assert_eq!(c.execute("UPDATE t SET c=c+1 WHERE b=10", &[])?, 2);
    assert_eq!(c.execute("DELETE FROM t WHERE b=10", &[])?, 2);
    Ok(())
}

#[test]
fn immediate_unique_constraints_and_targeted_conflicts_follow_the_documented_subset() -> Result<()>
{
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut c = db.connect()?;
    c.execute(
        "CREATE TABLE t(a INTEGER PRIMARY KEY,b INTEGER UNIQUE,c INTEGER UNIQUE)",
        &[],
    )?;
    c.execute("INSERT INTO t VALUES (1,10,20),(2,30,40)", &[])?;
    assert_eq!(
        c.execute(
            "INSERT INTO t VALUES (3,10,40) ON CONFLICT(c) DO NOTHING",
            &[]
        )?,
        0
    );
    assert_eq!(
        c.execute(
            "INSERT INTO t VALUES (3,10,50) ON CONFLICT(c) DO NOTHING",
            &[]
        )
        .unwrap_err()
        .kind(),
        ErrorKind::UniqueViolation
    );
    assert_eq!(
        c.execute("UPDATE t SET b=40-b", &[]).unwrap_err().kind(),
        ErrorKind::UniqueViolation
    );
    assert_eq!(
        c.query_optional("SELECT b FROM t WHERE a=1", &[])?
            .unwrap()
            .values(),
        &[Value::Integer(10)]
    );
    assert_eq!(
        c.query_optional("SELECT b FROM t WHERE a=2", &[])?
            .unwrap()
            .values(),
        &[Value::Integer(30)]
    );
    Ok(())
}

#[test]
fn generated_constraint_and_index_names_disambiguate_in_shared_namespace() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut c = db.connect()?;
    // Existing table colliding with generated `_pkey` name.
    c.execute("CREATE TABLE t_pkey (id INTEGER PRIMARY KEY)", &[])?;
    c.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)", &[])?;
    // Duplicate and underscore-colliding unnamed UNIQUE constraints on one table.
    c.execute(
        "CREATE TABLE u (id INTEGER PRIMARY KEY, x INTEGER UNIQUE, UNIQUE (x), a_b INTEGER, c INTEGER, a INTEGER, b_c INTEGER, UNIQUE (a_b, c), UNIQUE (a, b_c))",
        &[],
    )?;
    // Existing table colliding with internal foreign-key helper index name.
    c.execute("CREATE TABLE p (id INTEGER PRIMARY KEY)", &[])?;
    c.execute("CREATE TABLE c_pid_fkey_idx (id INTEGER PRIMARY KEY)", &[])?;
    c.execute(
        "CREATE TABLE c (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id))",
        &[],
    )?;
    // Repeated unnamed CREATE INDEX statements get distinct names.
    c.execute("CREATE INDEX ON t (id)", &[])?;
    c.execute("CREATE INDEX ON t (id)", &[])?;
    // Explicit duplicate constraint names still fail with DuplicateObject.
    assert_eq!(
        c.execute(
            "CREATE TABLE bad (id INTEGER PRIMARY KEY, a INTEGER, CONSTRAINT dup UNIQUE (a), CONSTRAINT dup UNIQUE (id))",
            &[],
        )
        .unwrap_err()
        .kind(),
        ErrorKind::DuplicateObject
    );
    assert_eq!(db.check_integrity()?.tables, 6);
    Ok(())
}

#[test]
fn drop_table_rejects_index_names_before_dropping_any_target() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE a (id INTEGER PRIMARY KEY)", &[])?;
    c.execute("CREATE TABLE b (id INTEGER PRIMARY KEY)", &[])?;
    c.execute("CREATE INDEX ix ON b (id)", &[])?;
    c.execute("INSERT INTO a VALUES (42)", &[])?;

    for sql in [
        "DROP TABLE IF EXISTS a, ix",
        "DROP TABLE ix",
        "DROP TABLE IF EXISTS a, b_pkey",
    ] {
        let err = c.execute(sql, &[]).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::WrongObjectType, "{sql}");
        assert_eq!(err.sqlstate(), Some("42809"), "{sql}");
    }
    assert_eq!(
        c.query_optional("SELECT id FROM a", &[])?.unwrap().values(),
        &[Value::Integer(42)]
    );

    // Control: genuinely absent names are still skipped with IF EXISTS.
    c.execute("DROP TABLE IF EXISTS a, absent_table", &[])?;
    assert_eq!(
        c.query_optional("SELECT id FROM a", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::TableNotFound
    );
    Ok(())
}

#[test]
fn duplicate_explicit_constraint_names_are_rejected() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut c = db.connect()?;
    for sql in [
        "CREATE TABLE bad1(id INTEGER PRIMARY KEY, CONSTRAINT ck CHECK(id > 0), CONSTRAINT ck CHECK(id < 2))",
        "CREATE TABLE bad2(id INTEGER PRIMARY KEY CONSTRAINT ck CHECK(id > 0), CONSTRAINT ck CHECK(id < 2))",
        "CREATE TABLE bad3(id INTEGER CONSTRAINT ck PRIMARY KEY, CONSTRAINT ck CHECK(id > 0))",
    ] {
        let err = c.execute(sql, &[]).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DuplicateObject, "{sql}");
        assert_eq!(err.sqlstate(), Some("42710"), "{sql}");
    }
    assert!(c.table_names()?.is_empty());

    // Multiple unnamed CHECKs and same-named CHECKs on distinct tables remain allowed.
    c.execute(
        "CREATE TABLE ok1(id INTEGER PRIMARY KEY, CHECK(id > 0), CHECK(id < 10), CONSTRAINT ck CHECK(id <> 5))",
        &[],
    )?;
    c.execute(
        "CREATE TABLE ok2(id INTEGER PRIMARY KEY, CONSTRAINT ck CHECK(id > 0), CONSTRAINT ok2_pkey CHECK(id < 10))",
        &[],
    )?;
    assert_eq!(db.check_integrity()?.tables, 2);
    Ok(())
}
