//! Cold backups, source availability, and validated restores.

use mqlite::{BackupPublication, Database, ErrorKind, Result, Value, WriteWait};
use std::time::Duration;

#[test]
fn verified_backup_restores_without_overwriting_later_source_changes()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let source_path = dir.path().join("source.mqlite");
    let backup_path = dir.path().join("backup");
    let target_path = dir.path().join("restored.mqlite");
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
    let backup_contents = || -> std::io::Result<std::collections::BTreeMap<_, _>> {
        std::fs::read_dir(backup_path.join("database"))?
            .map(|entry| {
                let entry = entry?;
                Ok((entry.file_name(), std::fs::read(entry.path())?))
            })
            .collect()
    };
    let original = backup_contents()?;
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
    assert_eq!(backup_contents()?, original);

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
    let reopened = Database::open(&target_path, Default::default())?;
    assert_eq!(reopened.check_integrity()?.rows, 3);
    {
        let mut c = reopened.connect()?;
        assert_eq!(
            c.query_optional("SELECT name FROM parent WHERE id=2", &[])?
                .unwrap()
                .values(),
            &[Value::Text("restored".into())]
        );
    }
    reopened.close()?;
    assert_eq!(
        Database::restore(&backup_path, &target_path, Default::default())
            .unwrap_err()
            .kind(),
        ErrorKind::AlreadyExists
    );
    assert_eq!(backup_contents()?, original);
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
        .open(backup_path.join("database/CURRENT"))?;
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
    let db = Database::create_new(
        &dir.path().join("source"),
        mqlite::DatabaseOptions::default(),
    )?;
    let mut c = db.connect()?;
    let backup_path = dir.path().join("backup");
    let error = db
        .backup_with_wait(&backup_path, WriteWait::Timeout(Duration::from_millis(1)))
        .unwrap_err();
    assert!(error.source_available);
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)", &[])?;

    let mut tx = c.transaction(mqlite::Mode::ReadWrite)?;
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

#[test]
fn copy_failure_after_native_close_restores_source_availability()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let source_path = dir.path().join("source");
    let options = mqlite::DatabaseOptions::default();
    let db = Database::create_new(&source_path, options.clone())?;
    let mut connection = db.connect()?;
    connection.execute("CREATE TABLE task(id INTEGER PRIMARY KEY, title TEXT)", &[])?;
    connection.execute("CREATE INDEX task_title ON task(title)", &[])?;
    connection.execute("INSERT INTO task VALUES(1, 'confirmed')", &[])?;
    drop(connection);

    let old_backup = dir.path().join("old-backup");
    db.backup(&old_backup)?;
    let original_manifest = std::fs::read(old_backup.join("manifest.txt"))?;

    // The destination is known to be unusable even after closing the native
    // source. This exercises the post-close error path, not an admission error.
    let blocker = dir.path().join("not-a-directory");
    std::fs::write(&blocker, b"keep this file")?;
    let destination = blocker.join("backup");
    let error = db.backup(&destination).unwrap_err();
    assert_eq!(error.publication, BackupPublication::NotPublished);
    assert!(error.source_available);
    assert!(error.operation_error().is_some());
    assert_eq!(std::fs::read(blocker)?, b"keep this file");
    assert_eq!(
        std::fs::read(old_backup.join("manifest.txt"))?,
        original_manifest
    );
    assert!(!destination.exists());

    // The original handle, including native registration and fresh read
    // snapshots, must work without an application-side reopen.
    let mut connection = db.connect()?;
    assert_eq!(
        connection
            .query_optional("SELECT title FROM task WHERE id=1", &[])?
            .unwrap()
            .values(),
        &[Value::Text("confirmed".into())]
    );
    connection.execute("INSERT INTO task VALUES(2, 'after failure')", &[])?;
    drop(connection);
    let backup = dir.path().join("new-backup");
    db.backup(&backup)?;
    let restored = Database::restore(&backup, &dir.path().join("restored"), options.clone())?;
    let report = restored.check_integrity()?;
    assert_eq!((report.rows, report.index_entries), (2, 2));
    restored.close()?;
    let previous = Database::restore(&old_backup, &dir.path().join("previous"), options)?;
    assert_eq!(previous.check_integrity()?.rows, 1);
    previous.close()?;
    db.close()?;
    Ok(())
}
