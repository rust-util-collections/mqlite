//! SQL transaction acceptance cases, enabled when the M1 SQL path exists.

mod support;

use mqlite::{Database, Mode, ValueRef};

#[test]
fn rolled_back_insert_is_invisible_to_another_connection() -> Result<(), Box<dyn std::error::Error>>
{
    let dir = tempfile::tempdir()?;
    let db = Database::create_new(&dir.path().join("tasks.mqlite"), support::options())?;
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
    let db = Database::create_new(&dir.path().join("db"), support::options())?;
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
    let db = Database::create_new(&dir.path().join("db"), support::options())?;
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
    let db = Database::create_new(&dir.path().join("db"), support::options())?;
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
        result.next()?.unwrap().to_owned().values(),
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
fn explicit_writer_drop_and_closure_abort_release_the_slot() -> mqlite::Result<()> {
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
        assert_eq!(
            b.execute("INSERT INTO t VALUES (2)", &[])
                .unwrap_err()
                .kind(),
            ErrorKind::Busy
        );
    }
    assert!(
        b.query_optional("SELECT id FROM t WHERE id=1", &[])?
            .is_none()
    );
    b.execute("INSERT INTO t VALUES (2)", &[])?;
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
fn public_writer_queue_preserves_fifo_across_cancellation_and_expiry() -> mqlite::Result<()> {
    use mqlite::{CancellationToken, Completion, ErrorKind, WriteWait};
    use std::{
        thread,
        time::{Duration, Instant},
    };

    let dir = tempfile::tempdir().unwrap();
    // FIFO writer admission is the redb contract; MMDB's optimistic mode has
    // a separate serializable conflict/group-commit acceptance suite.
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut owner = db.connect()?;
    owner.execute(
        "CREATE TABLE granted(id INTEGER PRIMARY KEY, position BIGINT NOT NULL)",
        &[],
    )?;
    let mut held = owner.transaction(Mode::ReadWrite)?;
    held.execute("INSERT INTO granted VALUES(0,0)", &[])?;

    let cancel = CancellationToken::default();
    let mut workers = Vec::new();
    let wait_for = |count: usize| {
        let until = Instant::now() + Duration::from_secs(10);
        while db.stats().pending_writers != count {
            assert!(Instant::now() < until, "writer queue did not reach {count}");
            thread::yield_now();
        }
    };
    for id in 1..=8 {
        let db = db.clone();
        let token = cancel.clone();
        workers.push((
            id,
            thread::spawn(move || -> mqlite::Result<()> {
                let mut connection = db.connect()?;
                if id == 2 {
                    connection.set_write_cancellation(Some(token));
                }
                // Bound all test waits, so a queue failure is a bounded test
                // failure rather than an indefinitely blocked test process.
                connection.set_write_wait(WriteWait::Timeout(Duration::from_secs(if id == 5 {
                    2
                } else {
                    15
                })));
                connection.with_transaction(Mode::ReadWrite, |tx| {
                    let count = tx
                        .query_optional("SELECT COUNT(*) FROM granted", &[])?
                        .unwrap();
                    let Some(ValueRef::BigInt(position)) = count.get(0) else {
                        panic!("expected count")
                    };
                    tx.execute(
                        "INSERT INTO granted VALUES($1,$2)",
                        &[ValueRef::Integer(id), ValueRef::BigInt(position)],
                    )?;
                    Ok(())
                })
            }),
        ));
        wait_for(id as usize);
    }

    let mut reader = db.connect()?;
    reader.execute("BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY", &[])?;
    assert_eq!(reader.last_completion(), Some(Completion::Begin));
    assert_eq!(
        reader
            .query_optional("SELECT COUNT(*) FROM granted", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::BigInt(0))
    );
    reader.execute("COMMIT", &[])?;
    assert_eq!(reader.last_completion(), Some(Completion::Commit));
    reader.set_write_wait(WriteWait::NoWait);
    let mut calls = 0;
    let error = reader
        .with_transaction(Mode::ReadWrite, |_| {
            calls += 1;
            Ok(())
        })
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Busy);
    assert_eq!(calls, 0);
    assert_eq!(reader.last_completion(), None);
    cancel.cancel();
    wait_for(6);
    held.commit()?;

    for (id, worker) in workers {
        let result = worker.join().unwrap();
        match id {
            2 => assert_eq!(result.unwrap_err().kind(), ErrorKind::Cancelled),
            5 => assert_eq!(result.unwrap_err().kind(), ErrorKind::Busy),
            _ => result?,
        }
    }
    let mut rows = reader.query("SELECT id,position FROM granted ORDER BY position", &[])?;
    for (position, id) in [0, 1, 3, 4, 6, 7, 8].into_iter().enumerate() {
        let row = rows.next()?.unwrap();
        assert_eq!(row.get(0), Some(ValueRef::Integer(id)));
        assert_eq!(row.get(1), Some(ValueRef::BigInt(position as i64)));
    }
    assert!(rows.next()?.is_none());
    rows.close()?;
    let stats = db.stats();
    assert_eq!(stats.pending_writers, 0);
    assert_eq!(stats.active_writers, 0);
    assert_eq!(stats.cancelled_writers, 1);
    assert_eq!(stats.rejected_writers, 2);
    assert_eq!(db.check_integrity()?.rows, 7);
    Ok(())
}

#[test]
fn concurrent_read_modify_write_keeps_every_increment() -> mqlite::Result<()> {
    use mqlite::Value;
    use std::sync::{Arc, Barrier};
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), support::options())?;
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
    let db = Database::create_new(&dir.path().join("db"), support::options())?;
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
    let mut options = support::options();
    options.undo_memory_limit = 1024;
    let db = Database::create_new(&dir.path().join("db"), options)?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, value TEXT)", &[])?;
    let payload = "x".repeat(2_048);
    c.execute("INSERT INTO t VALUES(1,$1)", &[ValueRef::Text(&payload)])?;
    let mut tx = c.transaction(Mode::ReadWrite)?;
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
    let mut options = support::options();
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
    let db = Database::create_new(&dir.path().join("db"), support::options())?;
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
    assert!(cursor.next()?.is_some());
    assert!(cursor.next()?.is_none());
    assert_eq!(db.stats().active_readers, 0);
    cursor.close()?;
    let mut cursor = reader.query("SELECT id FROM t", &[])?;
    assert_eq!(db.stats().active_readers, 1);
    assert!(cursor.next()?.is_some());
    drop(cursor);
    assert_eq!(db.stats().active_readers, 0);
    Ok(())
}
