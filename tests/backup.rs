//! Cold backups, source availability, and validated restores.

mod support;

use mqldb::{BackupPublication, Database, ErrorKind, Result, Value, WriteWait};
use std::time::Duration;

#[test]
fn verified_backup_restores_without_overwriting_later_source_changes()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let source_path = dir.path().join("source.mqldb");
    let backup_path = dir.path().join("backup");
    let target_path = dir.path().join("restored.mqldb");
    let db = Database::create_new(&source_path, Default::default())?;
    {
        let mut c = db.connect()?;
        c.execute(
            "CREATE TABLE parent (id INTEGER PRIMARY KEY, name TEXT UNIQUE)",
            &[],
        )?;
        c.execute(
            "CREATE TABLE child (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parent(id))",
            &[],
        )?;
        c.execute("INSERT INTO parent VALUES (1,'before')", &[])?;
        c.execute("INSERT INTO child VALUES (10,1)", &[])?;
        let error = db.backup(&backup_path).unwrap_err();
        assert_eq!(error.publication, BackupPublication::NotPublished);
        assert_eq!(error.operation_error().unwrap().kind(), ErrorKind::InUse);
        assert!(error.source_available);
    }
    db.backup(&backup_path)?;
    let manifest = std::fs::read(backup_path.join("manifest.txt"))?;
    let original = std::fs::read(backup_path.join("database.mqldb"))?;
    {
        let mut c = db.connect()?;
        c.execute("UPDATE parent SET name='after' WHERE id=1", &[])?;
    }
    let report = db.check_integrity()?;
    assert_eq!(
        (
            report.tables,
            report.rows,
            report.index_entries,
            report.unique_entries
        ),
        (2, 2, 2, 1)
    );
    let duplicate = db.backup(&backup_path).unwrap_err();
    assert_eq!(duplicate.publication, BackupPublication::NotPublished);
    assert!(duplicate.source_available);
    assert_eq!(std::fs::read(backup_path.join("manifest.txt"))?, manifest);
    assert_eq!(std::fs::read(backup_path.join("database.mqldb"))?, original);

    let restored = Database::restore(&backup_path, &target_path, Default::default())?;
    assert_eq!(restored.check_integrity()?, report);
    {
        let mut c = restored.connect()?;
        assert_eq!(
            c.query_optional("SELECT name FROM parent WHERE id=1", &[])?
                .unwrap()
                .values(),
            &[Value::Text("before".into())]
        );
        c.execute("INSERT INTO parent VALUES (2,'restored')", &[])?;
    }
    restored.close()?;
    assert_eq!(
        Database::restore(&backup_path, &target_path, Default::default())
            .unwrap_err()
            .kind(),
        ErrorKind::AlreadyExists
    );
    assert_eq!(std::fs::read(backup_path.join("database.mqldb"))?, original);
    {
        let mut c = db.connect()?;
        assert_eq!(
            c.query_optional("SELECT name FROM parent WHERE id=1", &[])?
                .unwrap()
                .values(),
            &[Value::Text("after".into())]
        );
    }
    db.close()?;
    Ok(())
}

#[test]
fn corrupt_backup_is_never_published_as_a_restored_database()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    use std::io::{Seek, SeekFrom, Write};
    let dir = tempfile::tempdir()?;
    let db = Database::create_new(&dir.path().join("source"), Default::default())?;
    let backup_path = dir.path().join("backup");
    db.backup(&backup_path)?;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .open(backup_path.join("database.mqldb"))?;
    file.seek(SeekFrom::Start(0))?;
    file.write_all(b"corrupt")?;
    file.sync_all()?;
    let target = dir.path().join("restored");
    assert_eq!(
        Database::restore(&backup_path, &target, Default::default())
            .unwrap_err()
            .kind(),
        ErrorKind::Corrupt
    );
    assert!(!target.exists());
    db.close()?;
    Ok(())
}

#[test]
fn maintenance_timeout_leaves_source_online_and_admitted_work_can_finish() -> Result<()> {
    use std::{sync::mpsc, thread};
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("source"), support::options())?;
    let mut c = db.connect()?;
    let backup_path = dir.path().join("backup");
    let error = db
        .backup_with_wait(&backup_path, WriteWait::Timeout(Duration::from_millis(1)))
        .unwrap_err();
    assert!(error.source_available);
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)", &[])?;

    let mut tx = c.transaction(mqldb::Mode::ReadWrite)?;
    tx.execute("INSERT INTO t VALUES (1)", &[])?;
    let source = db.clone();
    let (done, waiting) = mpsc::channel();
    let handle = thread::spawn(move || {
        let result =
            source.backup_with_wait(&backup_path, WriteWait::Timeout(Duration::from_secs(5)));
        done.send(result).unwrap();
    });
    // Wait for maintenance to reject a new connection, then finish admitted work.
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    loop {
        if matches!(db.connect(), Err(error) if error.kind() == ErrorKind::InUse) {
            break;
        }
        assert!(std::time::Instant::now() < deadline);
        thread::yield_now();
    }
    tx.commit()?;
    drop(c);
    waiting
        .recv_timeout(Duration::from_secs(5))
        .unwrap()
        .unwrap();
    handle.join().unwrap();
    assert_eq!(db.check_integrity()?.rows, 1);
    Ok(())
}
