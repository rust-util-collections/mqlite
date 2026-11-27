//! Serializable SQL acceptance tests for the optional MMDB comparison backend.

#![cfg(feature = "mmdb-prototype")]

use mqldb::{Backend, Database, DatabaseOptions, ErrorKind, Mode, Result, Value};

fn options() -> DatabaseOptions {
    let mut options = DatabaseOptions::default();
    options.backend = Backend::MmdbPrototype;
    options.mmdb_sst_mmap_capacity = std::env::var("MQLDB_TEST_SST_MAPPING_BYTES")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or_default();
    options.mmdb_sst_index_capacity = std::env::var("MQLDB_TEST_SST_INDEX_BYTES")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or_default();
    options.mmdb_sst_block_size = std::env::var("MQLDB_TEST_SST_BLOCK_BYTES")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(8192);
    options
}

fn database() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), options()).unwrap();
    (dir, db)
}

#[test]
fn overlay_ranges_indexes_savepoints_and_reopen() -> Result<()> {
    let (dir, db) = database();
    let mut conn = db.connect()?;
    conn.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, bucket INTEGER, label TEXT UNIQUE)",
        &[],
    )?;
    conn.execute("CREATE INDEX by_bucket ON t(bucket)", &[])?;
    conn.execute("INSERT INTO t VALUES (1,7,'a'),(2,7,'b'),(3,8,'c')", &[])?;
    let mut tx = conn.transaction(Mode::ReadWrite)?;
    tx.execute("SAVEPOINT outer", &[])?;
    tx.execute("DELETE FROM t WHERE id=1", &[])?;
    tx.execute("UPDATE t SET bucket=7 WHERE id=3", &[])?;
    tx.execute("INSERT INTO t VALUES(4,7,'d')", &[])?;
    {
        let mut rows = tx.query("SELECT id FROM t WHERE bucket=7 ORDER BY id DESC", &[])?;
        for expected in [4, 3, 2] {
            assert_eq!(
                rows.next()?.unwrap().to_owned().values(),
                &[Value::Integer(expected)]
            );
        }
        assert!(rows.next()?.is_none());
    }
    tx.execute("ROLLBACK TO outer", &[])?;
    {
        let mut rows = tx.query("SELECT id FROM t WHERE bucket=7 ORDER BY id", &[])?;
        for expected in [1, 2] {
            assert_eq!(
                rows.next()?.unwrap().to_owned().values(),
                &[Value::Integer(expected)]
            );
        }
        assert!(rows.next()?.is_none());
    }
    tx.commit()?;
    assert_eq!(db.check_integrity()?.rows, 3);
    drop(conn);
    db.close()?;
    let reopened = Database::open(&dir.path().join("db"), options())?;
    assert_eq!(reopened.check_integrity()?.rows, 3);
    reopened.close()
}

#[test]
fn stale_read_modify_write_is_aborted_instead_of_losing_an_increment() -> Result<()> {
    let (_dir, db) = database();
    let mut a = db.connect()?;
    let mut b = db.connect()?;
    a.execute("CREATE TABLE t(id INTEGER PRIMARY KEY,n INTEGER)", &[])?;
    a.execute("INSERT INTO t VALUES(1,0)", &[])?;
    let mut first = a.transaction(Mode::ReadWrite)?;
    let mut second = b.transaction(Mode::ReadWrite)?;
    first.execute("UPDATE t SET n=n+1 WHERE id=1", &[])?;
    second.execute("UPDATE t SET n=n+1 WHERE id=1", &[])?;
    assert_eq!(db.stats().active_writers, 2);
    assert_eq!(db.close().unwrap_err().kind(), ErrorKind::InUse);
    first.commit()?;
    assert_eq!(
        second.commit().unwrap_err().kind(),
        ErrorKind::SerializationFailure
    );
    b.execute("UPDATE t SET n=n+1 WHERE id=1", &[])?;
    assert_eq!(
        a.query_optional("SELECT n FROM t WHERE id=1", &[])?
            .unwrap()
            .values(),
        &[Value::Integer(2)]
    );
    Ok(())
}

#[test]
fn memoized_points_and_bounded_ranges_respect_commits_and_old_snapshots() -> Result<()> {
    use mqldb::ValueRef;
    let (_dir, db) = database();
    let mut writer = db.connect()?;
    let mut reader = db.connect()?;
    writer.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY,bucket INTEGER,label TEXT)",
        &[],
    )?;
    writer.execute("CREATE INDEX by_bucket ON t(bucket)", &[])?;
    writer.execute(
        "INSERT INTO t VALUES (1,7,'one'),(2,7,'two'),(3,7,'three'),(4,8,'four')",
        &[],
    )?;
    let point = reader.prepare("SELECT label FROM t WHERE id=$1")?;
    let forward =
        reader.prepare("SELECT id FROM t WHERE bucket=$1 ORDER BY id LIMIT 2 OFFSET 1")?;
    let reverse = reader.prepare("SELECT id FROM t WHERE bucket=$1 ORDER BY id DESC LIMIT 2")?;
    let range = |rows: &mut mqldb::Rows<'_>| -> Result<Vec<i32>> {
        let mut ids = Vec::new();
        while let Some(row) = rows.next()? {
            let Some(ValueRef::Integer(id)) = row.get(0) else {
                panic!("expected integer")
            };
            ids.push(id);
        }
        Ok(ids)
    };
    let id = [ValueRef::Integer(2)];
    let bucket = [ValueRef::Integer(7)];
    for _ in 0..4 {
        assert_eq!(
            reader.query_optional(&point, &id)?.unwrap().get(0),
            Some(ValueRef::Text("two"))
        );
        assert_eq!(range(&mut reader.query(&forward, &bucket)?)?, vec![2, 3]);
        assert_eq!(range(&mut reader.query(&reverse, &bucket)?)?, vec![3, 2]);
    }
    let mut old = reader.transaction(Mode::ReadOnly)?;
    writer.execute("UPDATE t SET label='changed',bucket=8 WHERE id=2", &[])?;
    writer.execute("DELETE FROM t WHERE id=3", &[])?;
    writer.execute("INSERT INTO t VALUES(5,7,'five'),(6,7,'six')", &[])?;
    assert_eq!(
        old.query_optional(&point, &id)?.unwrap().get(0),
        Some(ValueRef::Text("two"))
    );
    assert_eq!(range(&mut old.query(&forward, &bucket)?)?, vec![2, 3]);
    assert_eq!(range(&mut old.query(&reverse, &bucket)?)?, vec![3, 2]);
    let mut fresh = db.connect()?;
    for _ in 0..4 {
        assert_eq!(
            fresh
                .query_optional("SELECT label FROM t WHERE id=2", &[])?
                .unwrap()
                .get(0),
            Some(ValueRef::Text("changed"))
        );
        assert!(
            fresh
                .query_optional("SELECT label FROM t WHERE id=3", &[])?
                .is_none()
        );
        assert_eq!(
            range(&mut fresh.query(
                "SELECT id FROM t WHERE bucket=7 ORDER BY id LIMIT 2 OFFSET 1",
                &[]
            )?)?,
            vec![5, 6]
        );
        assert_eq!(
            range(&mut fresh.query(
                "SELECT id FROM t WHERE bucket=7 ORDER BY id DESC LIMIT 2",
                &[]
            )?)?,
            vec![6, 5]
        );
        assert!(
            range(&mut fresh.query("SELECT id FROM t WHERE bucket=99 ORDER BY id LIMIT 2", &[])?)?
                .is_empty()
        );
    }
    let mut aborted = writer.transaction(Mode::ReadWrite)?;
    aborted.execute("UPDATE t SET label='uncommitted' WHERE id=2", &[])?;
    aborted.execute("INSERT INTO t VALUES(7,99,'temporary')", &[])?;
    assert_eq!(
        aborted
            .query_optional("SELECT label FROM t WHERE id=2", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::Text("uncommitted"))
    );
    assert_eq!(
        range(&mut aborted.query("SELECT id FROM t WHERE bucket=99 ORDER BY id LIMIT 2", &[])?)?,
        vec![7]
    );
    aborted.rollback()?;
    assert_eq!(
        fresh
            .query_optional("SELECT label FROM t WHERE id=2", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::Text("changed"))
    );
    assert!(
        range(&mut fresh.query("SELECT id FROM t WHERE bucket=99 ORDER BY id LIMIT 2", &[])?)?
            .is_empty()
    );
    writer.execute("INSERT INTO t VALUES(8,99,'new')", &[])?;
    assert_eq!(
        range(&mut fresh.query("SELECT id FROM t WHERE bucket=99 ORDER BY id LIMIT 2", &[])?)?,
        vec![8]
    );
    old.commit()?;
    Ok(())
}

#[test]
fn predicate_validation_prevents_write_skew_and_empty_range_inserts() -> Result<()> {
    let (_dir, db) = database();
    let mut a = db.connect()?;
    let mut b = db.connect()?;
    a.execute(
        "CREATE TABLE doctors(id INTEGER PRIMARY KEY,on_duty BOOLEAN NOT NULL)",
        &[],
    )?;
    a.execute("INSERT INTO doctors VALUES(1,true),(2,true)", &[])?;
    let mut first = a.transaction(Mode::ReadWrite)?;
    let mut second = b.transaction(Mode::ReadWrite)?;
    for tx in [&mut first, &mut second] {
        assert_eq!(
            tx.query_optional("SELECT COUNT(*) FROM doctors WHERE on_duty", &[])?
                .unwrap()
                .values(),
            &[Value::BigInt(2)]
        );
    }
    first.execute("UPDATE doctors SET on_duty=false WHERE id=1", &[])?;
    second.execute("UPDATE doctors SET on_duty=false WHERE id=2", &[])?;
    first.commit()?;
    assert_eq!(
        second.commit().unwrap_err().kind(),
        ErrorKind::SerializationFailure
    );
    assert_eq!(
        a.query_optional("SELECT COUNT(*) FROM doctors WHERE on_duty", &[])?
            .unwrap()
            .values(),
        &[Value::BigInt(1)]
    );

    a.execute(
        "CREATE TABLE reservations(id INTEGER PRIMARY KEY,slot INTEGER)",
        &[],
    )?;
    a.execute("CREATE INDEX by_slot ON reservations(slot)", &[])?;
    let mut first = a.transaction(Mode::ReadWrite)?;
    let mut second = b.transaction(Mode::ReadWrite)?;
    for tx in [&mut first, &mut second] {
        assert!(
            tx.query_optional("SELECT id FROM reservations WHERE slot=4 LIMIT 1", &[])?
                .is_none()
        );
    }
    first.execute("INSERT INTO reservations VALUES(1,4)", &[])?;
    second.execute("INSERT INTO reservations VALUES(2,4)", &[])?;
    first.commit()?;
    assert_eq!(
        second.commit().unwrap_err().kind(),
        ErrorKind::SerializationFailure
    );
    assert_eq!(
        a.query_optional("SELECT COUNT(*) FROM reservations WHERE slot=4", &[])?
            .unwrap()
            .values(),
        &[Value::BigInt(1)]
    );
    Ok(())
}

#[test]
fn disjoint_writers_can_commit_together_and_preserve_old_snapshots() -> Result<()> {
    let (_dir, db) = database();
    let mut setup = db.connect()?;
    setup.execute("CREATE TABLE t(id INTEGER PRIMARY KEY,n INTEGER)", &[])?;
    setup.execute("INSERT INTO t VALUES(1,0),(2,0),(3,0),(4,0)", &[])?;
    let mut old_conn = db.connect()?;
    let mut old = old_conn.transaction(Mode::ReadOnly)?;
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(4));
    let handles = (1..=4)
        .map(|id| {
            let db = db.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || -> Result<()> {
                let mut c = db.connect()?;
                let mut tx = c.transaction(Mode::ReadWrite)?;
                tx.execute(
                    "UPDATE t SET n=n+1 WHERE id=$1",
                    &[mqldb::ValueRef::Integer(id)],
                )?;
                barrier.wait();
                tx.commit()
            })
        })
        .collect::<Vec<_>>();
    for handle in handles {
        handle.join().unwrap()?;
    }
    assert_eq!(db.close().unwrap_err().kind(), ErrorKind::InUse);
    assert_eq!(
        old.query_optional("SELECT SUM(n) FROM t", &[])?
            .unwrap()
            .values(),
        &[Value::BigInt(0)]
    );
    old.commit()?;
    assert_eq!(
        setup
            .query_optional("SELECT SUM(n) FROM t", &[])?
            .unwrap()
            .values(),
        &[Value::BigInt(4)]
    );
    Ok(())
}

#[test]
fn foreign_key_and_schema_dependencies_are_validated_at_commit() -> Result<()> {
    let (_dir, db) = database();
    let mut a = db.connect()?;
    let mut b = db.connect()?;
    a.execute("CREATE TABLE p(id INTEGER PRIMARY KEY)", &[])?;
    a.execute(
        "CREATE TABLE c(id INTEGER PRIMARY KEY,pid INTEGER REFERENCES p(id))",
        &[],
    )?;
    a.execute("INSERT INTO p VALUES(1)", &[])?;
    let mut child = a.transaction(Mode::ReadWrite)?;
    let mut parent = b.transaction(Mode::ReadWrite)?;
    child.execute("INSERT INTO c VALUES(1,1)", &[])?;
    parent.execute("DELETE FROM p WHERE id=1", &[])?;
    child.commit()?;
    assert_eq!(
        parent.commit().unwrap_err().kind(),
        ErrorKind::SerializationFailure
    );
    assert_eq!(db.check_integrity()?.rows, 2);

    a.execute(
        "CREATE TABLE changing(id INTEGER PRIMARY KEY,v INTEGER)",
        &[],
    )?;
    a.execute("INSERT INTO changing VALUES(1,10)", &[])?;
    let update = a.prepare("UPDATE changing SET v=v+1 WHERE id=1")?;
    a.execute(&update, &[])?;
    let mut stale = a.transaction(Mode::ReadWrite)?;
    stale.execute(&update, &[])?;
    b.with_transaction(Mode::ReadWrite, |tx| {
        tx.execute("DROP TABLE changing", &[])?;
        tx.execute(
            "CREATE TABLE changing(v INTEGER,id INTEGER PRIMARY KEY)",
            &[],
        )?;
        tx.execute("INSERT INTO changing VALUES(100,1)", &[])?;
        Ok(())
    })?;
    assert_eq!(
        stale.commit().unwrap_err().kind(),
        ErrorKind::SerializationFailure
    );
    assert_eq!(
        a.query_optional("SELECT v FROM changing WHERE id=1", &[])?
            .unwrap()
            .values(),
        &[Value::Integer(100)]
    );
    Ok(())
}

#[test]
fn competing_writes_in_the_same_group_never_both_win() -> Result<()> {
    let (_dir, db) = database();
    let mut setup = db.connect()?;
    setup.execute("CREATE TABLE t(id INTEGER PRIMARY KEY,n INTEGER)", &[])?;
    setup.execute("INSERT INTO t VALUES(1,0)", &[])?;
    let gate = std::sync::Arc::new(std::sync::Barrier::new(8));
    let handles = (0..8)
        .map(|_| {
            let db = db.clone();
            let gate = gate.clone();
            std::thread::spawn(move || -> Result<std::result::Result<(), ErrorKind>> {
                let mut conn = db.connect()?;
                let mut tx = conn.transaction(Mode::ReadWrite)?;
                tx.execute("UPDATE t SET n=n+1 WHERE id=1", &[])?;
                gate.wait();
                Ok(tx.commit().map_err(|error| error.kind()))
            })
        })
        .collect::<Vec<_>>();
    let mut winners = 0;
    for handle in handles {
        match handle.join().unwrap()? {
            Ok(()) => winners += 1,
            Err(error) => assert_eq!(error, ErrorKind::SerializationFailure),
        }
    }
    assert_eq!(winners, 1);
    assert_eq!(
        setup
            .query_optional("SELECT n FROM t WHERE id=1", &[])?
            .unwrap()
            .values(),
        &[Value::Integer(1)]
    );
    Ok(())
}

#[test]
fn reverse_and_forward_overlay_scans_cross_multiple_pages_without_duplicates() -> Result<()> {
    let (_dir, db) = database();
    let mut conn = db.connect()?;
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY,bucket INTEGER)", &[])?;
    conn.execute("CREATE INDEX by_bucket ON t(bucket)", &[])?;
    let insert = conn.prepare("INSERT INTO t VALUES($1,$2)")?;
    conn.with_transaction(Mode::ReadWrite, |tx| {
        for id in 0..200 {
            tx.execute(
                &insert,
                &[
                    mqldb::ValueRef::Integer(id),
                    mqldb::ValueRef::Integer(id % 2),
                ],
            )?;
        }
        Ok(())
    })?;
    let mut tx = conn.transaction(Mode::ReadWrite)?;
    tx.execute("DELETE FROM t WHERE id>=60 AND id<80", &[])?;
    tx.execute("UPDATE t SET bucket=1 WHERE id>=100 AND id<120", &[])?;
    tx.execute("INSERT INTO t VALUES(200,0),(201,1),(202,0)", &[])?;
    let expected = (0..203)
        .filter(|id| !((60..80).contains(id)) && !((100..120).contains(id)) && id % 2 == 0)
        .collect::<Vec<_>>();
    for direction in ["ASC", "DESC"] {
        let mut expectation = expected.clone();
        if direction == "DESC" {
            expectation.reverse();
        }
        let sql = format!("SELECT id FROM t WHERE bucket=0 ORDER BY id {direction}");
        let mut rows = tx.query(sql.as_str(), &[])?;
        for id in expectation {
            assert_eq!(
                rows.next()?.unwrap().to_owned().values(),
                &[Value::Integer(id)]
            );
        }
        assert!(rows.next()?.is_none());
    }
    tx.rollback()?;
    assert_eq!(db.check_integrity()?.rows, 200);
    Ok(())
}

#[test]
fn closed_directory_backup_restores_verified_data_and_reopens_source()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    let (dir, db) = database();
    let backup = dir.path().join("backup");
    {
        let mut c = db.connect()?;
        c.execute(
            "CREATE TABLE p(id INTEGER PRIMARY KEY, name TEXT UNIQUE)",
            &[],
        )?;
        c.execute(
            "CREATE TABLE q(id INTEGER PRIMARY KEY,pid INTEGER REFERENCES p(id))",
            &[],
        )?;
        c.execute("INSERT INTO p VALUES(1,'first')", &[])?;
        c.execute("INSERT INTO q VALUES(5,1)", &[])?;
        let err = db.backup(&backup).unwrap_err();
        assert!(err.source_available);
        assert_eq!(err.operation_error().unwrap().kind(), ErrorKind::InUse);
    }
    db.backup(&backup)?;
    {
        let mut c = db.connect()?;
        c.execute("UPDATE p SET name='second' WHERE id=1", &[])?;
    }
    let restored_path = dir.path().join("restored");
    let restored = Database::restore(&backup, &restored_path, options())?;
    let report = restored.check_integrity()?;
    assert_eq!(
        (
            report.tables,
            report.rows,
            report.index_entries,
            report.unique_entries
        ),
        (2, 2, 2, 1)
    );
    {
        let mut c = restored.connect()?;
        assert_eq!(
            c.query_optional("SELECT name FROM p WHERE id=1", &[])?
                .unwrap()
                .values(),
            &[Value::Text("first".into())]
        );
        c.execute("INSERT INTO p VALUES(2,'restored')", &[])?;
    }
    restored.close()?;
    let duplicate = db.backup(&backup).unwrap_err();
    assert_eq!(
        duplicate.publication,
        mqldb::BackupPublication::NotPublished
    );
    assert!(duplicate.source_available);
    {
        let mut c = db.connect()?;
        assert_eq!(
            c.query_optional("SELECT name FROM p WHERE id=1", &[])?
                .unwrap()
                .values(),
            &[Value::Text("second".into())]
        );
    }
    std::fs::write(backup.join("database/CURRENT"), b"corrupt")?;
    let failed_path = dir.path().join("invalid");
    assert_eq!(
        Database::restore(&backup, &failed_path, options())
            .unwrap_err()
            .kind(),
        ErrorKind::Corrupt
    );
    assert!(!failed_path.exists());
    db.close()?;
    Ok(())
}
