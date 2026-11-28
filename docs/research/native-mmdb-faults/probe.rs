//! Exercise real native WAL errors through the public SQL API in a disposable database.
use mqlite::{Database, DatabaseOptions, ErrorKind, Mode, ValueRef};
use std::sync::{Arc, Barrier};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
fn exercise(fault: u8, writers: usize) -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("db");
    let options = DatabaseOptions::default();
    let db = Database::create_new(&path, options.clone())?;
    let mut c = db.connect()?;
    c.execute(
        "CREATE TABLE account(id INTEGER PRIMARY KEY,n INTEGER,token TEXT UNIQUE)",
        &[],
    )?;
    c.execute("CREATE INDEX by_value ON account(n)", &[])?;
    c.execute("CREATE TABLE receipt(id INTEGER PRIMARY KEY)", &[])?;
    c.execute("INSERT INTO account VALUES(100,100,'confirmed')", &[])?;
    c.execute("INSERT INTO receipt VALUES(100)", &[])?;
    drop(c);
    let ready = Arc::new(Barrier::new(writers + 1));
    let release = Arc::new(Barrier::new(writers + 1));
    let mut handles = Vec::new();
    for id in 1..=writers as i32 {
        let db = db.clone();
        let ready = ready.clone();
        let release = release.clone();
        handles.push(std::thread::spawn(move || -> mqlite::Result<ErrorKind> {
            let mut c = db.connect()?;
            let mut calls = 0;
            let result = c.with_transaction(Mode::ReadWrite, |tx| {
                calls += 1;
                assert_eq!(calls, 1);
                let token = format!("request-{id}");
                tx.execute(
                    "INSERT INTO account VALUES($1,$1,$2)",
                    &[ValueRef::Integer(id), ValueRef::Text(&token)],
                )?;
                tx.execute("INSERT INTO receipt VALUES($1)", &[ValueRef::Integer(id)])?;
                ready.wait();
                release.wait();
                Ok(())
            });
            assert_eq!(calls, 1);
            Ok(result
                .expect_err("native fault must prevent acknowledgement")
                .kind())
        }));
    }
    ready.wait();
    mmdb::sql_probe_inject_wal_fault(fault);
    release.wait();
    let mut unknown = 0;
    let mut known = 0;
    for handle in handles {
        match handle.join().unwrap()? {
            ErrorKind::CommitUnknown => unknown += 1,
            ErrorKind::Storage => known += 1,
            error => panic!("unexpected terminal result: {error:?}"),
        }
    }
    assert!(unknown > 0);
    assert!(matches!(db.connect(), Err(error) if error.kind()==ErrorKind::Storage));
    let _ = db.close();
    drop(db);
    let db = Database::open(&path, options)?;
    let report = db.check_integrity()?;
    let mut c = db.connect()?;
    assert!(
        c.query_optional("SELECT n FROM account WHERE id=100", &[])?
            .is_some()
    );
    assert!(
        c.query_optional("SELECT id FROM receipt WHERE id=100", &[])?
            .is_some()
    );
    let mut recovered = 0;
    for id in 1..=writers as i32 {
        let args = [ValueRef::Integer(id)];
        let row = c
            .query_optional("SELECT id FROM account WHERE id=$1", &args)?
            .is_some();
        let receipt = c
            .query_optional("SELECT id FROM receipt WHERE id=$1", &args)?
            .is_some();
        assert_eq!(row, receipt);
        recovered += usize::from(row);
    }
    assert_eq!(report.rows, 2 + 2 * recovered as u64);
    if fault == 2 {
        assert_eq!(recovered, 0);
    }
    assert!(recovered <= unknown);
    println!(
        "native_fault={fault} writers={writers} commit_unknown={unknown} known_rejected={known} recovered={recovered} verified=true"
    );
    drop(c);
    db.close()?;
    Ok(())
}
fn main() -> Result<()> {
    for fault in [1, 2] {
        for writers in [1, 8] {
            exercise(fault, writers)?;
        }
    }
    Ok(())
}
