use super::{Store, layout};

#[test]
fn store_can_be_shared_across_connections() {
    fn require_shared<T: Send + Sync>() {}
    require_shared::<Store>();
}

#[test]
fn physical_format_rejection_preserves_metadata_and_existing_rows() -> crate::Result<()> {
    use crate::{Database, DatabaseOptions, ErrorKind, ValueRef};

    fn replace_meta(path: &std::path::Path, key: &[u8], expected: &[u8], replacement: &[u8]) {
        let options = mmdb::DbOptions::default()
            .with_create_if_missing(false)
            .with_adopt_manifest_geometry(true);
        let native = mmdb::DB::open(options, path).unwrap();
        let mut physical = vec![layout::PhysicalTable::Meta as u8];
        physical.extend_from_slice(key);
        assert_eq!(native.get(&physical).unwrap().unwrap(), expected);
        let mut batch = mmdb::WriteBatch::new();
        batch.put(&physical, replacement);
        native
            .write_with_options(
                &mmdb::WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
                batch,
            )
            .unwrap();
        native.close().unwrap();
    }

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let options = DatabaseOptions::default();
    let db = Database::create_new(&path, options.clone())?;
    let mut connection = db.connect()?;
    connection.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)", &[])?;
    connection.execute("INSERT INTO t VALUES(1)", &[])?;
    drop(connection);
    db.close()?;
    let format = layout::FORMAT_VERSION.to_be_bytes();
    let future_format = u32::MAX.to_be_bytes();
    let features = 0u64.to_be_bytes();
    let future_features = (1u64 << 63).to_be_bytes();
    for (key, original, future) in [
        (
            layout::FORMAT_KEY,
            format.as_slice(),
            future_format.as_slice(),
        ),
        (
            layout::FEATURES_KEY,
            features.as_slice(),
            future_features.as_slice(),
        ),
    ] {
        replace_meta(&path, key, original, future);
        for _ in 0..2 {
            assert_eq!(
                Database::open(&path, options.clone()).unwrap_err().kind(),
                ErrorKind::UnsupportedFormat
            );
        }
        // Check that the rejected opens did not initialize or rewrite the
        // future metadata. Repair only the test-owned file using native KV.
        replace_meta(&path, key, future, original);
        let db = Database::open(&path, options.clone())?;
        let mut connection = db.connect()?;
        assert_eq!(
            connection
                .query_optional("SELECT id FROM t WHERE id=1", &[])?
                .unwrap()
                .get(0),
            Some(ValueRef::Integer(1))
        );
        drop(connection);
        db.close()?;
    }
    Ok(())
}

const BACKUP_TEST_ROOT: &str = "MQLITE_TEST_INTERRUPTED_BACKUP_ROOT";
const BACKUP_TEST_PHASE: &str = "MQLITE_TEST_INTERRUPTED_BACKUP_PHASE";

#[test]
fn interrupted_backup_worker() -> Result<(), Box<dyn std::error::Error>> {
    use super::backup::{BackupTestPhase, on_backup_phase};
    use crate::{Database, DatabaseOptions};
    use std::{fs, path::PathBuf, thread};

    let Some(root) = std::env::var_os(BACKUP_TEST_ROOT).map(PathBuf::from) else {
        return Ok(());
    };
    let phase = match std::env::var(BACKUP_TEST_PHASE)?.as_str() {
        "copy" => BackupTestPhase::AfterFirstCopyChunk,
        "before" => BackupTestPhase::BeforeRename,
        "after" => BackupTestPhase::AfterRenameBeforeParentSync,
        value => panic!("unexpected backup phase: {value}"),
    };
    let db = Database::open(&root.join("source"), DatabaseOptions::default())?;
    let ready = root.join("ready");
    on_backup_phase(phase, move || {
        fs::write(ready, b"backup reached requested phase").unwrap();
        loop {
            thread::park();
        }
    });
    db.backup(&root.join("new-backup"))?;
    panic!("backup returned instead of reaching its interruption point");
}

#[cfg(unix)]
#[test]
fn terminated_backup_preserves_last_copy_source_and_atomic_publication()
-> Result<(), Box<dyn std::error::Error>> {
    use crate::{Database, DatabaseOptions, ValueRef};
    use std::{
        fs,
        process::{Child, Command, Stdio},
        thread,
        time::{Duration, Instant},
    };

    struct Worker(Child);
    impl Drop for Worker {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    for phase in ["copy", "before", "after"] {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let options = DatabaseOptions::default();
        let source = root.join("source");
        let old_backup = root.join("old-backup");
        let new_backup = root.join("new-backup");
        let db = Database::create_new(&source, options.clone())?;
        let mut connection = db.connect()?;
        connection.execute(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER UNIQUE)",
            &[],
        )?;
        connection.execute("INSERT INTO t VALUES(1,10)", &[])?;
        drop(connection);
        db.backup(&old_backup)?;
        let manifest = fs::read(old_backup.join("manifest.txt"))?;
        let mut connection = db.connect()?;
        connection.execute("INSERT INTO t VALUES(2,20)", &[])?;
        drop(connection);
        db.close()?;

        let mut worker = Worker(
            Command::new(std::env::current_exe()?)
                .args([
                    "--exact",
                    "storage::tests::interrupted_backup_worker",
                    "--test-threads=1",
                ])
                .env(BACKUP_TEST_ROOT, root)
                .env(BACKUP_TEST_PHASE, phase)
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .spawn()?,
        );
        let deadline = Instant::now() + Duration::from_secs(10);
        while !root.join("ready").exists() {
            assert!(worker.0.try_wait()?.is_none(), "worker exited early");
            assert!(
                Instant::now() < deadline,
                "backup worker did not reach {phase}"
            );
            thread::sleep(Duration::from_millis(2));
        }
        worker.0.kill()?;
        assert!(!worker.0.wait()?.success());
        assert_eq!(fs::read(old_backup.join("manifest.txt"))?, manifest);
        // SIGKILL does not discard the kernel's unsynced directory state.
        // Before rename there is no public target; after rename the target
        // must be a complete, independently restorable copy.
        assert_eq!(new_backup.exists(), phase == "after");
        let db = Database::open(&source, options.clone())?;
        assert_eq!(db.check_integrity()?.rows, 2);
        let mut connection = db.connect()?;
        assert_eq!(
            connection
                .query_optional("SELECT v FROM t WHERE id=2", &[])?
                .unwrap()
                .get(0),
            Some(ValueRef::Integer(20))
        );
        drop(connection);
        if phase != "after" {
            // A leftover unpublished directory cannot block the intended
            // new name or turn a partial attempt into a published copy.
            db.backup(&new_backup)?;
        }
        let restored = Database::restore(&new_backup, &root.join("new-restore"), options.clone())?;
        assert_eq!(restored.check_integrity()?, db.check_integrity()?);
        let mut connection = restored.connect()?;
        assert_eq!(
            connection
                .query_optional("SELECT v FROM t WHERE id=2", &[])?
                .unwrap()
                .get(0),
            Some(ValueRef::Integer(20))
        );
        drop(connection);
        restored.close()?;
        let old = Database::restore(&old_backup, &root.join("old-restore"), options)?;
        assert_eq!(old.check_integrity()?.rows, 1);
        let mut connection = old.connect()?;
        assert_eq!(
            connection
                .query_optional("SELECT v FROM t WHERE id=1", &[])?
                .unwrap()
                .get(0),
            Some(ValueRef::Integer(10))
        );
        assert!(
            connection
                .query_optional("SELECT v FROM t WHERE id=2", &[])?
                .is_none()
        );
        drop(connection);
        old.close()?;
        let mut connection = db.connect()?;
        connection.execute("INSERT INTO t VALUES(3,30)", &[])?;
        drop(connection);
        db.close()?;
    }
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn backup_publication_race_and_parent_sync_failure_preserve_complete_copies()
-> Result<(), Box<dyn std::error::Error>> {
    use super::backup::{BackupTestPhase, on_backup_phase};
    use crate::{BackupPublication, Database, DatabaseOptions, Error, ErrorKind, ValueRef};
    use std::fs;

    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let options = DatabaseOptions::default();
    let db = Database::create_new(&root.join("source"), options.clone())?;
    let mut connection = db.connect()?;
    connection.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER UNIQUE)",
        &[],
    )?;
    connection.execute("INSERT INTO t VALUES(1,10)", &[])?;
    drop(connection);
    let competitor = root.join("competing-backup");
    let target = root.join("target");
    db.backup(&competitor)?;
    let manifest = fs::read(competitor.join("manifest.txt"))?;
    let mut connection = db.connect()?;
    connection.execute("UPDATE t SET v=20 WHERE id=1", &[])?;
    drop(connection);

    // The competing completed backup takes the destination only after
    // this attempt has staged and synchronized its replacement data.
    let occupied = target.clone();
    on_backup_phase(BackupTestPhase::BeforeRename, move || {
        fs::rename(competitor, occupied).map_err(Error::io)
    });
    let error = db.backup(&target).unwrap_err();
    assert_eq!(error.publication, BackupPublication::NotPublished);
    assert!(error.source_available);
    assert_eq!(
        error.operation_error().unwrap().kind(),
        ErrorKind::AlreadyExists
    );
    assert_eq!(fs::read(target.join("manifest.txt"))?, manifest);
    let old = Database::restore(&target, &root.join("old-restore"), options.clone())?;
    let mut connection = old.connect()?;
    assert_eq!(
        connection
            .query_optional("SELECT v FROM t WHERE id=1", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(10))
    );
    drop(connection);
    old.close()?;

    // Simulate a failed directory synchronization immediately before the
    // actual parent sync. Rename is already visible, but no durable
    // publication receipt may be issued. The source still resumes.
    on_backup_phase(BackupTestPhase::AfterRenameBeforeParentSync, || {
        Err(Error::io(std::io::Error::other(
            "injected backup parent sync failure",
        )))
    });
    let uncertain = root.join("uncertain-backup");
    let error = db.backup(&uncertain).unwrap_err();
    assert_eq!(error.publication, BackupPublication::Unknown);
    assert!(error.source_available);
    assert_eq!(error.operation_error().unwrap().kind(), ErrorKind::Storage);
    let restored = Database::restore(&uncertain, &root.join("new-restore"), options)?;
    let mut connection = restored.connect()?;
    assert_eq!(
        connection
            .query_optional("SELECT v FROM t WHERE id=1", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(20))
    );
    drop(connection);
    restored.close()?;
    assert_eq!(fs::read(target.join("manifest.txt"))?, manifest);
    let mut connection = db.connect()?;
    connection.execute("INSERT INTO t VALUES(2,30)", &[])?;
    drop(connection);
    assert_eq!(db.check_integrity()?.rows, 2);
    db.close()?;
    Ok(())
}
