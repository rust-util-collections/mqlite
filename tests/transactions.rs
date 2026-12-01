//! SQL transaction visibility, rollback and commit behavior.

use mqlite::{Database, Mode, ValueRef};

#[test]
fn rolled_back_insert_is_invisible_to_another_connection() -> Result<(), Box<dyn std::error::Error>>
{
    let dir = tempfile::tempdir()?;
    let db = Database::create_new(
        &dir.path().join("tasks.mqlite"),
        mqlite::DatabaseOptions::default(),
    )?;
    let mut writer = db.connect()?;
    let mut reader = db.connect()?;
    writer.execute("CREATE TABLE task (id INTEGER PRIMARY KEY)", &[])?;

    let mut tx = writer.transaction(Mode::ReadWrite)?;
    tx.execute("INSERT INTO task (id) VALUES ($1)", &[ValueRef::Integer(7)])?;
    let sql = "SELECT id FROM task WHERE id = $1";
    let params = &[ValueRef::Integer(7)];
    assert!(tx.query_optional(sql, params)?.is_some());
    assert!(reader.query_optional(sql, params)?.is_none());
    tx.rollback()?;
    assert!(reader.query_optional(sql, params)?.is_none());
    Ok(())
}

fn one(conn: &mut mqlite::Connection, sql: &str) -> mqlite::Result<mqlite::OwnedRow> {
    Ok(conn.query_optional(sql, &[])?.expect("expected one row"))
}

#[test]
fn nested_same_name_sql_savepoints_restore_data_indexes_and_schema() -> mqlite::Result<()> {
    use mqlite::{Completion, ErrorKind, Value};
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut a = db.connect()?;
    let mut b = db.connect()?;
    a.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, amount INTEGER, label TEXT UNIQUE, CHECK (amount >= 0))", &[])?;
    a.execute("INSERT INTO t VALUES (1,10,'x')", &[])?;
    a.execute("BEGIN", &[])?;
    a.execute("SAVEPOINT s", &[])?;
    a.execute("UPDATE t SET amount=11 WHERE id=1", &[])?;
    a.execute("SAVEPOINT s", &[])?;
    a.execute("UPDATE t SET amount=12, label='y' WHERE id=1", &[])?;
    a.execute("INSERT INTO t VALUES (2,12,'z')", &[])?;
    a.execute("CREATE TABLE ephemeral (id INTEGER PRIMARY KEY)", &[])?;
    a.execute("RELEASE s", &[])?;
    assert_eq!(
        a.execute("INSERT INTO t VALUES (3,0,'y')", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::UniqueViolation
    );
    assert_eq!(
        a.query_optional("SELECT amount FROM t WHERE id=1", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::FailedTransaction
    );
    a.execute("ROLLBACK TO s", &[])?;
    assert_eq!(
        one(&mut a, "SELECT amount FROM t WHERE label='x'")?.values(),
        &[Value::Integer(10)]
    );
    assert!(
        a.query_optional("SELECT amount FROM t WHERE label='y'", &[])?
            .is_none()
    );
    assert!(
        a.query_optional("SELECT amount FROM t WHERE id=2", &[])?
            .is_none()
    );
    a.execute("UPDATE t SET amount=13 WHERE id=1", &[])?;
    a.execute("ROLLBACK TO s", &[])?;
    assert_eq!(
        one(&mut a, "SELECT amount FROM t WHERE id=1")?.values(),
        &[Value::Integer(10)]
    );
    assert_eq!(
        a.query_optional("SELECT id FROM ephemeral", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::TableNotFound
    );
    // The target was retained after both successful restorations.
    a.execute("ROLLBACK TO s", &[])?;
    a.execute("COMMIT", &[])?;
    assert_eq!(a.last_completion(), Some(Completion::Commit));
    assert_eq!(
        one(&mut b, "SELECT amount FROM t WHERE id=1")?.values(),
        &[Value::Integer(10)]
    );
    Ok(())
}

#[test]
fn sql_and_guard_use_the_same_failure_and_rollback_semantics() -> mqlite::Result<()> {
    use mqlite::{Completion, ErrorKind, Value};
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut c = db.connect()?;
    c.execute(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER CHECK(n>=0))",
        &[],
    )?;
    c.execute("BEGIN", &[])?;
    c.execute("INSERT INTO t VALUES(1, 4)", &[])?;
    assert_eq!(
        c.execute("INSERT INTO t VALUES(2, -1)", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::CheckViolation
    );
    c.execute("COMMIT", &[])?;
    assert_eq!(c.last_completion(), Some(Completion::Rollback));
    assert_eq!(
        one(&mut c, "SELECT COUNT(*) FROM t")?.values(),
        &[Value::BigInt(0)]
    );
    let mut tx = c.transaction(Mode::ReadWrite)?;
    tx.execute("INSERT INTO t VALUES(2, 4)", &[])?;
    assert_eq!(
        tx.execute("INSERT INTO t VALUES(2, 4)", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::UniqueViolation
    );
    assert_eq!(tx.commit().unwrap_err().kind(), ErrorKind::RolledBack);
    assert!(
        c.query_optional("SELECT id FROM t WHERE id=2", &[])?
            .is_none()
    );
    let mut reader = c.transaction(Mode::ReadOnly)?;
    reader.execute("SAVEPOINT start", &[])?;
    assert_eq!(
        reader
            .execute("INSERT INTO t VALUES(3, 0)", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::ReadOnly
    );
    reader.execute("ROLLBACK TO start", &[])?;
    assert_eq!(
        reader
            .query_optional("SELECT COUNT(*) FROM t", &[])?
            .unwrap()
            .values(),
        &[Value::BigInt(0)]
    );
    reader.commit()?;
    Ok(())
}

#[test]
fn failed_multirow_autocommit_and_returning_are_atomic() -> mqlite::Result<()> {
    use mqlite::{ErrorKind, Value};
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut c = db.connect()?;
    c.execute(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER CHECK(n>=0))",
        &[],
    )?;
    assert_eq!(
        c.query("INSERT INTO t VALUES(1, 5),(2,-1) RETURNING id", &[])
            .err()
            .unwrap()
            .kind(),
        ErrorKind::CheckViolation
    );
    assert_eq!(
        one(&mut c, "SELECT COUNT(*) FROM t")?.values(),
        &[Value::BigInt(0)]
    );
    assert_eq!(
        c.execute("INSERT INTO t VALUES(1,3) RETURNING id", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidArgument
    );
    let mut result = c.query("INSERT INTO t VALUES(1, 5) RETURNING id, n", &[])?;
    assert_eq!(
        result.next_row()?.unwrap().to_owned().values(),
        &[Value::Integer(1), Value::Integer(5)]
    );
    let mut reader = db.connect()?;
    assert_eq!(
        one(&mut reader, "SELECT n FROM t WHERE id=1")?.values(),
        &[Value::Integer(5)]
    );
    result.close()?;
    Ok(())
}

#[test]
fn overlapping_writer_survives_guard_drop_and_closure_abort() -> mqlite::Result<()> {
    use mqlite::{ErrorKind, WriteWait};
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut a = db.connect()?;
    let mut b = db.connect()?;
    a.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)", &[])?;
    b.set_write_wait(WriteWait::NoWait);
    {
        let mut tx = a.transaction(Mode::ReadWrite)?;
        tx.execute("INSERT INTO t VALUES (1)", &[])?;
        b.execute("INSERT INTO t VALUES (2)", &[])?;
    }
    assert!(
        b.query_optional("SELECT id FROM t WHERE id=1", &[])?
            .is_none()
    );
    let mut calls = 0;
    let error = a
        .with_transaction(Mode::ReadWrite, |tx| {
            calls += 1;
            tx.execute("INSERT INTO t VALUES (3)", &[])?;
            tx.execute("INSERT INTO t VALUES (2)", &[])?;
            Ok(())
        })
        .unwrap_err();
    assert_eq!(calls, 1);
    assert_eq!(error.kind(), ErrorKind::UniqueViolation);
    assert!(
        b.query_optional("SELECT id FROM t WHERE id=3", &[])?
            .is_none()
    );
    assert!(db.stats().rolled_back_writes >= 2);
    Ok(())
}

#[test]
fn concurrent_read_modify_write_keeps_every_increment() -> mqlite::Result<()> {
    use mqlite::Value;
    use std::sync::{Arc, Barrier};
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut c = db.connect()?;
    c.execute(
        "CREATE TABLE counter (id INTEGER PRIMARY KEY, n INTEGER)",
        &[],
    )?;
    c.execute("INSERT INTO counter VALUES (1,0)", &[])?;
    let barrier = Arc::new(Barrier::new(4));
    let workers: Vec<_> = (0..4)
        .map(|_| {
            let db = db.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || -> mqlite::Result<()> {
                let mut c = db.connect()?;
                let read = c.prepare("SELECT n FROM counter WHERE id=1")?;
                let write = c.prepare("UPDATE counter SET n=$1 WHERE id=1")?;
                barrier.wait();
                for _ in 0..3 {
                    let mut attempts = 0;
                    loop {
                        let result = c.with_transaction(Mode::ReadWrite, |tx| {
                            let value = tx.query_optional(&read, &[])?.unwrap();
                            let Some(ValueRef::Integer(n)) = value.get(0) else {
                                panic!("expected integer");
                            };
                            tx.execute(&write, &[ValueRef::Integer(n + 1)])?;
                            Ok(())
                        });
                        match result {
                            Ok(()) => break,
                            Err(error)
                                if error.kind() == mqlite::ErrorKind::SerializationFailure
                                    && attempts < 100 =>
                            {
                                attempts += 1;
                            }
                            Err(error) => return Err(error),
                        }
                    }
                }
                Ok(())
            })
        })
        .collect();
    for worker in workers {
        worker.join().unwrap()?;
    }
    assert_eq!(
        one(&mut c, "SELECT n FROM counter WHERE id=1")?.values(),
        &[Value::Integer(12)]
    );
    Ok(())
}

#[test]
fn releasing_an_outer_marker_preserves_the_earliest_image_in_its_parent() -> mqlite::Result<()> {
    use mqlite::Value;
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut c = db.connect()?;
    c.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER UNIQUE)",
        &[],
    )?;
    c.execute("INSERT INTO t VALUES (1,10)", &[])?;
    c.execute("BEGIN", &[])?;
    c.execute("SAVEPOINT a", &[])?;
    c.execute("SAVEPOINT b", &[])?;
    c.execute("UPDATE t SET n=20 WHERE id=1", &[])?;
    c.execute("SAVEPOINT c", &[])?;
    c.execute("UPDATE t SET n=30 WHERE id=1", &[])?;
    c.execute("RELEASE b", &[])?;
    c.execute("ROLLBACK TO a", &[])?;
    assert_eq!(
        one(&mut c, "SELECT n FROM t WHERE id=1")?.values(),
        &[Value::Integer(10)]
    );
    assert!(
        c.query_optional("SELECT id FROM t WHERE n=20", &[])?
            .is_none()
    );
    assert!(
        c.query_optional("SELECT id FROM t WHERE n=30", &[])?
            .is_none()
    );
    c.execute("COMMIT", &[])?;
    Ok(())
}

#[test]
fn undo_budget_failure_can_recover_to_an_existing_marker() -> mqlite::Result<()> {
    use mqlite::{ErrorKind, Value};
    let dir = tempfile::tempdir().unwrap();
    let mut options = mqlite::DatabaseOptions::default();
    options.undo_memory_limit = 1024;
    let db = Database::create_new(&dir.path().join("db"), options)?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, value TEXT)", &[])?;
    let payload = "x".repeat(2_048);
    let mut tx = c.transaction(Mode::ReadWrite)?;
    tx.execute("INSERT INTO t VALUES(1,$1)", &[ValueRef::Text(&payload)])?;
    tx.execute("SAVEPOINT s", &[])?;
    assert_eq!(
        tx.execute("UPDATE t SET value='x' WHERE id=1", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::ResourceLimit
    );
    tx.execute("ROLLBACK TO s", &[])?;
    assert_eq!(
        tx.query_optional("SELECT value FROM t WHERE id=1", &[])?
            .unwrap()
            .values(),
        &[Value::Text(payload)]
    );
    tx.commit()?;
    Ok(())
}

#[test]
fn point_update_returning_budget_failure_rolls_back_the_write() -> mqlite::Result<()> {
    use mqlite::{ErrorKind, Value};
    let dir = tempfile::tempdir().unwrap();
    let mut options = mqlite::DatabaseOptions::default();
    options.statement_memory_limit = 1024;
    let db = Database::create_new(&dir.path().join("db"), options)?;
    let mut c = db.connect()?;
    c.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY,n INTEGER,note TEXT)",
        &[],
    )?;
    let text = "data".repeat(40);
    c.execute("INSERT INTO t VALUES(1,0,$1)", &[ValueRef::Text(&text)])?;
    let returning =
        "UPDATE t SET n=n+1 WHERE id=1 RETURNING note||note||note||note||note||note||note||note";
    let error = c
        .query(returning, &[])
        .err()
        .expect("returning must exceed budget");
    assert_eq!(error.kind(), ErrorKind::ResourceLimit);
    assert_eq!(
        c.query_optional("SELECT n FROM t WHERE id=1", &[])?
            .unwrap()
            .values(),
        &[Value::Integer(0)]
    );
    {
        let mut tx = c.transaction(mqlite::Mode::ReadWrite)?;
        tx.execute("SAVEPOINT s", &[])?;
        let error = tx
            .query(returning, &[])
            .err()
            .expect("returning must exceed budget");
        assert_eq!(error.kind(), ErrorKind::ResourceLimit);
        tx.execute("ROLLBACK TO s", &[])?;
        assert_eq!(
            tx.query_optional("SELECT n FROM t WHERE id=1", &[])?
                .unwrap()
                .values(),
            &[Value::Integer(0)]
        );
        tx.commit()?;
    }
    Ok(())
}

#[test]
fn snapshot_leases_respect_acknowledged_commits_and_cursor_lifetimes() -> mqlite::Result<()> {
    use mqlite::Value;
    use std::sync::mpsc;
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut setup = db.connect()?;
    setup.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER)", &[])?;
    setup.execute("INSERT INTO t VALUES(1,0)", &[])?;
    drop(setup);

    let mut reader = db.connect()?;
    let reader_id = reader.id();
    let stmt = reader.prepare("SELECT n FROM t WHERE id=1")?;
    let mut old = reader.transaction(Mode::ReadOnly)?;
    assert_eq!(db.stats().oldest_read_connection, Some(reader_id));
    assert_eq!(db.stats().active_readers, 1);
    let (send, received) = mpsc::channel();
    let writer = db.clone();
    let handle = std::thread::spawn(move || -> mqlite::Result<()> {
        let mut c = writer.connect()?;
        let update = c.prepare("UPDATE t SET n=n+1 WHERE id=1")?;
        for n in 1..=32 {
            c.execute(&update, &[])?;
            send.send(n).unwrap();
        }
        Ok(())
    });
    let mut fresh = db.connect()?;
    let fresh_stmt = fresh.prepare("SELECT n FROM t WHERE id=1")?;
    let mut previous = 0;
    for n in received {
        let row = fresh.query_optional(&fresh_stmt, &[])?.unwrap();
        let Some(Value::Integer(actual)) = row.values().first() else {
            panic!("expected integer");
        };
        assert!(*actual >= n && *actual >= previous);
        previous = *actual;
    }
    handle.join().unwrap()?;
    assert_eq!(
        old.query_optional(&stmt, &[])?.unwrap().values(),
        &[Value::Integer(0)]
    );
    old.commit()?;
    assert_eq!(db.stats().active_readers, 0);
    assert_eq!(
        reader.query_optional(&stmt, &[])?.unwrap().values(),
        &[Value::Integer(32)]
    );
    let mut cursor = reader.query(&stmt, &[])?;
    assert_eq!(db.stats().active_readers, 1);
    assert!(cursor.next_row()?.is_some());
    assert!(cursor.next_row()?.is_none());
    assert_eq!(db.stats().active_readers, 0);
    cursor.close()?;
    let mut cursor = reader.query("SELECT id FROM t", &[])?;
    assert_eq!(db.stats().active_readers, 1);
    assert!(cursor.next_row()?.is_some());
    drop(cursor);
    assert_eq!(db.stats().active_readers, 0);
    Ok(())
}

#[test]
fn cancelled_optimistic_admission_does_not_run_the_closure() -> mqlite::Result<()> {
    use mqlite::{CancellationToken, ErrorKind};
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut c = db.connect()?;
    c.execute("BEGIN READ ONLY", &[])?;
    c.execute("ROLLBACK", &[])?;
    let token = CancellationToken::default();
    token.cancel();
    c.set_write_cancellation(Some(token));
    let err = c
        .with_transaction(Mode::ReadWrite, |_| -> mqlite::Result<()> {
            panic!("cancelled writer was admitted")
        })
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Cancelled);
    assert_eq!(c.last_completion(), None);
    assert_eq!(db.stats().active_writers, 0);
    Ok(())
}

#[test]
fn savepoint_rollback_leaves_overlay_clean_and_avoids_spurious_conflicts() -> mqlite::Result<()> {
    use mqlite::Value;
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut c1 = db.connect()?;
    let mut c2 = db.connect()?;
    c1.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, val TEXT)", &[])?;
    c1.execute("INSERT INTO t VALUES (1, 'base'), (2, 'keep')", &[])?;

    // Net-empty rolled-back savepoint must not perform a durable write batch.
    let bytes_before = db.storage_stats()?.bytes_written;
    let mut empty_tx = c1.transaction(Mode::ReadWrite)?;
    empty_tx.execute("SAVEPOINT sp", &[])?;
    empty_tx.execute("INSERT INTO t VALUES (99, 'ghost')", &[])?;
    empty_tx.execute("UPDATE t SET val = 'transient' WHERE id = 1", &[])?;
    empty_tx.execute("ROLLBACK TO sp", &[])?;
    empty_tx.commit()?;
    assert_eq!(db.storage_stats()?.bytes_written, bytes_before);

    // Concurrent reader+writer observing keys touched only inside tx1's rolled-back
    // savepoint must not fail with a spurious SerializationFailure (40001).
    let mut tx1 = c1.transaction(Mode::ReadWrite)?;
    let mut tx2 = c2.transaction(Mode::ReadWrite)?;
    tx1.execute("SAVEPOINT s", &[])?;
    tx1.execute("UPDATE t SET val = 'temp' WHERE id = 1", &[])?;
    tx1.execute("INSERT INTO t VALUES (3, 'ephemeral')", &[])?;
    tx1.execute("ROLLBACK TO s", &[])?;
    tx1.execute("UPDATE t SET val = 'updated' WHERE id = 2", &[])?;

    assert_eq!(
        tx2.query_optional("SELECT val FROM t WHERE id = 1", &[])?
            .unwrap()
            .values(),
        &[Value::Text("base".into())]
    );
    assert!(
        tx2.query_optional("SELECT val FROM t WHERE id = 3", &[])?
            .is_none()
    );
    tx2.execute("INSERT INTO t VALUES (4, 'tx2')", &[])?;

    tx1.commit()?;
    tx2.commit()?;

    assert_eq!(
        c1.query_optional("SELECT val FROM t WHERE id = 2", &[])?
            .unwrap()
            .values(),
        &[Value::Text("updated".into())]
    );
    assert_eq!(
        c1.query_optional("SELECT val FROM t WHERE id = 4", &[])?
            .unwrap()
            .values(),
        &[Value::Text("tx2".into())]
    );
    Ok(())
}

#[test]
fn savepoint_rollback_after_bulk_delete_or_swap_respects_overlay_limit() -> mqlite::Result<()> {
    use mqlite::Value;
    let dir = tempfile::tempdir().unwrap();
    let mut options = mqlite::DatabaseOptions::default();
    options.mmdb_transaction_memory_limit = 8 * 1024;
    let db = Database::create_new(&dir.path().join("db"), options)?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, body TEXT)", &[])?;
    let blob = "b".repeat(1_024);
    for id in 1..=20 {
        c.execute(
            "INSERT INTO t VALUES ($1, $2)",
            &[ValueRef::Integer(id), ValueRef::Text(&blob)],
        )?;
    }

    // Deleting 20 committed 1 KiB rows stages ~1.8 KiB of tombstones (< 8 KiB),
    // and ROLLBACK TO must drop those tombstones rather than replaying 20 KiB of
    // snapshot row values into the 8 KiB write overlay.
    let mut tx = c.transaction(Mode::ReadWrite)?;
    tx.execute("SAVEPOINT s", &[])?;
    tx.execute("DELETE FROM t", &[])?;
    tx.execute("ROLLBACK TO s", &[])?;
    assert_eq!(
        tx.query_optional("SELECT COUNT(*) FROM t", &[])?
            .unwrap()
            .values(),
        &[Value::BigInt(20)]
    );
    tx.commit()?;

    // Intra-overlay swap where reverse undo order would transiently exceed limit
    // if restore checked the forward admission cap before removing later keys.
    let big = "z".repeat(4_500);
    let mut swap_tx = c.transaction(Mode::ReadWrite)?;
    swap_tx.execute("INSERT INTO t VALUES (100, $1)", &[ValueRef::Text(&big)])?;
    swap_tx.execute("SAVEPOINT s", &[])?;
    swap_tx.execute("INSERT INTO t VALUES (101, 'tiny')", &[])?;
    swap_tx.execute("DELETE FROM t WHERE id = 100", &[])?;
    swap_tx.execute(
        "UPDATE t SET body = $1 WHERE id = 101",
        &[ValueRef::Text(&big)],
    )?;
    swap_tx.execute("ROLLBACK TO s", &[])?;
    assert!(
        swap_tx
            .query_optional("SELECT id FROM t WHERE id = 101", &[])?
            .is_none()
    );
    assert_eq!(
        swap_tx
            .query_optional("SELECT body FROM t WHERE id = 100", &[])?
            .unwrap()
            .values(),
        &[Value::Text(big)]
    );
    swap_tx.commit()?;
    Ok(())
}
