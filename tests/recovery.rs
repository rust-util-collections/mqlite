//! Process termination after a durable receipt, with an unfinished multi-table write.

use mqlite::{Database, Value};
use std::{
    fs::{self, OpenOptions},
    io::Write,
    path::PathBuf,
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

const CHILD_PATH: &str = "MQLITE_RECOVERY_TEST_PATH";
const CHILD_MODE: &str = "MQLITE_RECOVERY_TEST_MODE";

#[test]
fn recovery_worker() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let Some(path) = std::env::var_os(CHILD_PATH) else {
        return Ok(());
    };
    let path = PathBuf::from(path);
    let db = Database::create_new(&path.join("database"), Default::default())?;
    let mut conn = db.connect()?;
    conn.execute(
        "CREATE TABLE task(id INTEGER PRIMARY KEY, state TEXT UNIQUE)",
        &[],
    )?;
    conn.execute(
        "CREATE TABLE claim(id INTEGER PRIMARY KEY, task_id INTEGER REFERENCES task(id))",
        &[],
    )?;
    conn.with_transaction(mqlite::Mode::ReadWrite, |tx| {
        tx.execute("INSERT INTO task VALUES (1,'committed')", &[])?;
        tx.execute("INSERT INTO claim VALUES (100,1)", &[])?;
        Ok(())
    })?;
    let mut receipt = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(path.join("receipt"))?;
    receipt.write_all(b"confirmed 100\n")?;
    receipt.sync_all()?;
    drop(receipt);

    if std::env::var_os(CHILD_MODE).as_deref() == Some(std::ffi::OsStr::new("before-commit")) {
        let mut tx = conn.transaction(mqlite::Mode::ReadWrite)?;
        tx.execute("UPDATE task SET state='unfinished' WHERE id=1", &[])?;
        tx.execute("INSERT INTO claim VALUES (101,1)", &[])?;
        tx.execute("CREATE TABLE unfinished(id INTEGER PRIMARY KEY)", &[])?;
        fs::write(path.join("ready"), b"kill before commit")?;
        // The parent terminates this process while the write remains live.
        std::hint::black_box(&tx);
        loop {
            thread::park();
        }
    }
    conn.with_transaction(mqlite::Mode::ReadWrite, |tx| {
        tx.execute("UPDATE task SET state='second' WHERE id=1", &[])?;
        tx.execute("INSERT INTO claim VALUES (101,1)", &[])?;
        Ok(())
    })?;
    // Native success has been observed here, but no second receipt is sent.
    fs::write(path.join("ready"), b"kill after native success")?;
    loop {
        thread::park();
    }
}

#[cfg(unix)]
#[test]
fn crash_recovery_reconciles_confirmed_and_unacknowledged_results()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    for mode in ["before-commit", "after-commit"] {
        let dir = tempfile::tempdir()?;
        let mut child = Command::new(std::env::current_exe()?)
            .arg("--exact")
            .arg("recovery_worker")
            .env(CHILD_PATH, dir.path())
            .env(CHILD_MODE, mode)
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()?;
        let deadline = Instant::now() + Duration::from_secs(10);
        while !dir.path().join("ready").exists() {
            if let Some(status) = child.try_wait()? {
                panic!("worker exited before receipt: {status}");
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("worker did not reach the interruption point");
            }
            thread::sleep(Duration::from_millis(2));
        }
        assert_eq!(
            fs::read_to_string(dir.path().join("receipt"))?,
            "confirmed 100\n"
        );
        child.kill()?;
        assert!(!child.wait()?.success());
        // Repeated reopen verifies that recovery did not consume the evidence.
        for _ in 0..2 {
            let db = Database::open(
                &dir.path().join("database"),
                mqlite::DatabaseOptions::default(),
            )?;
            let expected = if mode == "before-commit" {
                "committed"
            } else {
                "second"
            };
            let expected_id = if mode == "before-commit" {
                None
            } else {
                Some(Value::Integer(101))
            };
            let mut conn = db.connect()?;
            assert_eq!(
                conn.query_optional("SELECT state FROM task WHERE id=1", &[])?
                    .unwrap()
                    .values(),
                &[Value::Text(expected.into())]
            );
            assert!(
                conn.query_optional("SELECT id FROM claim WHERE id=100", &[])?
                    .is_some()
            );
            assert_eq!(
                conn.query_optional("SELECT id FROM claim WHERE id=101", &[])?
                    .map(|r| r.values()[0].clone()),
                expected_id
            );
            assert_eq!(
                conn.query_optional("SELECT id FROM unfinished", &[])
                    .unwrap_err()
                    .kind(),
                mqlite::ErrorKind::TableNotFound
            );
            assert_eq!(db.check_integrity()?.tables, 2);
            drop(conn);
            db.close()?;
        }
    }
    Ok(())
}
