use redb::{ReadableTable, TableHandle};

use super::{Store, layout};

#[test]
fn file_layout_fixes_names_and_byte_types() {
    let names = layout::TABLES.map(|table| table.name().to_owned());
    assert_eq!(
        names,
        [
            "mq_meta",
            "mq_catalog",
            "mq_rows",
            "mq_indexes",
            "mq_unique"
        ]
    );
}

#[test]
fn store_can_be_shared_across_connections() {
    fn require_shared<T: Send + Sync>() {}
    require_shared::<Store>();
}

#[test]
fn physical_format_rejection_preserves_metadata_and_existing_rows() -> crate::Result<()> {
    use crate::{Backend, Database, DatabaseOptions, ErrorKind, ValueRef};

    fn replace_meta(
        path: &std::path::Path,
        backend: Backend,
        key: &[u8],
        expected: &[u8],
        replacement: &[u8],
    ) {
        match backend {
            Backend::Redb => {
                let native = redb::Database::open(path).unwrap();
                let tx = native.begin_write().unwrap();
                {
                    let mut meta = tx
                        .open_table(layout::PhysicalTable::Meta.definition())
                        .unwrap();
                    assert_eq!(meta.get(key).unwrap().unwrap().value(), expected);
                    meta.insert(key, replacement).unwrap();
                }
                tx.commit().unwrap();
                native.close().unwrap();
            }
            #[cfg(feature = "mmdb-prototype")]
            Backend::MmdbPrototype => {
                let options = mmdb::DbOptions::default()
                    .with_create_if_missing(false)
                    .with_prefix_len(1);
                let native = mmdb::DB::open(options, path).unwrap();
                let mut physical = vec![layout::PhysicalTable::Meta as u8];
                physical.extend_from_slice(key);
                assert_eq!(native.get(&physical).unwrap().unwrap(), expected);
                let mut batch = mmdb::WriteBatch::new();
                batch.put(&physical, replacement);
                native
                    .write_with_options(
                        &mmdb::WriteOptions::default()
                            .with_durability(mmdb::DurabilityMode::WalSync),
                        batch,
                    )
                    .unwrap();
                native.close().unwrap();
            }
        }
    }

    let backends = [
        Backend::Redb,
        #[cfg(feature = "mmdb-prototype")]
        Backend::MmdbPrototype,
    ];
    for backend in backends {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let options = DatabaseOptions {
            backend,
            ..Default::default()
        };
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
            replace_meta(&path, backend, key, original, future);
            for _ in 0..2 {
                assert_eq!(
                    Database::open(&path, options.clone()).unwrap_err().kind(),
                    ErrorKind::UnsupportedFormat
                );
            }
            // Check that the rejected opens did not initialize or rewrite the
            // future metadata. Repair only the test-owned file using native KV.
            replace_meta(&path, backend, key, future, original);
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
    }
    Ok(())
}

const BACKUP_TEST_ROOT: &str = "MQLITE_TEST_INTERRUPTED_BACKUP_ROOT";
const BACKUP_TEST_BACKEND: &str = "MQLITE_TEST_INTERRUPTED_BACKUP_BACKEND";
const BACKUP_TEST_PHASE: &str = "MQLITE_TEST_INTERRUPTED_BACKUP_PHASE";

#[test]
fn interrupted_backup_worker() -> Result<(), Box<dyn std::error::Error>> {
    use super::backup::{BackupTestPhase, on_backup_phase};
    use crate::{Backend, Database, DatabaseOptions};
    use std::{fs, path::PathBuf, thread};

    let Some(root) = std::env::var_os(BACKUP_TEST_ROOT).map(PathBuf::from) else {
        return Ok(());
    };
    let backend = match std::env::var(BACKUP_TEST_BACKEND)?.as_str() {
        "redb" => Backend::Redb,
        #[cfg(feature = "mmdb-prototype")]
        "mmdb" => Backend::MmdbPrototype,
        value => panic!("unexpected backup backend: {value}"),
    };
    let phase = match std::env::var(BACKUP_TEST_PHASE)?.as_str() {
        "copy" => BackupTestPhase::AfterFirstCopyChunk,
        "before" => BackupTestPhase::BeforeRename,
        "after" => BackupTestPhase::AfterRenameBeforeParentSync,
        value => panic!("unexpected backup phase: {value}"),
    };
    let db = Database::open(
        &root.join("source"),
        DatabaseOptions {
            backend,
            ..Default::default()
        },
    )?;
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
    use crate::{Backend, Database, DatabaseOptions, ValueRef};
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

    let backends = [
        ("redb", Backend::Redb),
        #[cfg(feature = "mmdb-prototype")]
        ("mmdb", Backend::MmdbPrototype),
    ];
    for (name, backend) in backends {
        for phase in ["copy", "before", "after"] {
            let dir = tempfile::tempdir()?;
            let root = dir.path();
            let options = DatabaseOptions {
                backend,
                ..Default::default()
            };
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
                    .env(BACKUP_TEST_BACKEND, name)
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
            let restored =
                Database::restore(&new_backup, &root.join("new-restore"), options.clone())?;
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
    }
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn backup_publication_race_and_parent_sync_failure_preserve_complete_copies()
-> Result<(), Box<dyn std::error::Error>> {
    use super::backup::{BackupTestPhase, on_backup_phase};
    use crate::{
        Backend, BackupPublication, Database, DatabaseOptions, Error, ErrorKind, ValueRef,
    };
    use std::fs;

    let backends = [
        Backend::Redb,
        #[cfg(feature = "mmdb-prototype")]
        Backend::MmdbPrototype,
    ];
    for backend in backends {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let options = DatabaseOptions {
            backend,
            ..Default::default()
        };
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
    }
    Ok(())
}

#[derive(Debug)]
struct FaultBackend {
    file: redb::backends::FileBackend,
    fault: std::sync::Arc<std::sync::atomic::AtomicU8>,
}

impl FaultBackend {
    fn fail(&self, operation: u8) -> std::result::Result<(), redb::BackendError> {
        use std::sync::atomic::Ordering;
        if self.fault.load(Ordering::Acquire) == operation {
            let error = if operation == 2 {
                std::io::Error::new(std::io::ErrorKind::StorageFull, "injected disk full")
            } else {
                std::io::Error::other("injected sync failure")
            };
            return Err(error.into());
        }
        Ok(())
    }
}

impl redb::StorageBackend for FaultBackend {
    fn len(&self) -> std::result::Result<u64, redb::BackendError> {
        self.file.len()
    }
    fn read(&self, offset: u64, out: &mut [u8]) -> std::result::Result<(), redb::BackendError> {
        self.file.read(offset, out)
    }
    fn set_len(&self, len: u64) -> std::result::Result<(), redb::BackendError> {
        self.fail(2)?;
        self.file.set_len(len)
    }
    fn sync_data(&self) -> std::result::Result<(), redb::BackendError> {
        self.fail(1)?;
        self.file.sync_data()
    }
    fn write(&self, offset: u64, data: &[u8]) -> std::result::Result<(), redb::BackendError> {
        self.fail(2)?;
        self.file.write(offset, data)
    }
    fn close(&self) -> std::result::Result<(), redb::BackendError> {
        self.file.close()
    }
}

#[test]
fn public_transaction_closure_is_not_replayed_after_native_commit_failure() -> crate::Result<()> {
    use crate::{Database, ErrorKind, Mode, ValueRef};
    use std::{
        fs::OpenOptions,
        sync::{
            Arc,
            atomic::{AtomicU8, Ordering},
        },
    };

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    let fault = Arc::new(AtomicU8::new(0));
    let store = Store::create_test_backend(
        &path,
        FaultBackend {
            file: redb::backends::FileBackend::new(file),
            fault: fault.clone(),
        },
        &Default::default(),
    )?;
    let db = Database::from_store(store, Default::default());
    let mut connection = db.connect()?;
    connection.execute(
        "CREATE TABLE task(id INTEGER PRIMARY KEY, token TEXT UNIQUE)",
        &[],
    )?;
    connection.execute(
        "CREATE TABLE receipt(id INTEGER PRIMARY KEY, task_id INTEGER REFERENCES task(id))",
        &[],
    )?;
    connection.execute("INSERT INTO task VALUES(1,'confirmed')", &[])?;
    let mut calls = 0;
    let error = connection
        .with_transaction(Mode::ReadWrite, |tx| {
            calls += 1;
            tx.execute("UPDATE task SET token='uncertain' WHERE id=1", &[])?;
            tx.execute("INSERT INTO receipt VALUES(1,1)", &[])?;
            // The closure has completed its SQL work. Fail the actual native sync
            // rather than synthesizing an error at the public API boundary.
            fault.store(1, Ordering::Release);
            Ok(())
        })
        .unwrap_err();
    fault.store(0, Ordering::Release);
    assert_eq!(calls, 1);
    assert_eq!(error.kind(), ErrorKind::CommitUnknown);
    assert_eq!(db.stats().unknown_commits, 1);
    assert_eq!(connection.last_completion(), None);
    assert_eq!(
        connection
            .execute("INSERT INTO task VALUES(2,'blocked')", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::Storage
    );
    drop(connection);
    let _ = db.close();
    let db = Database::open(&path, Default::default())?;
    let mut connection = db.connect()?;
    let receipt = connection
        .query_optional("SELECT id FROM receipt WHERE id=1", &[])?
        .is_some();
    let row = connection
        .query_optional("SELECT token FROM task WHERE id=1", &[])?
        .unwrap();
    assert_eq!(
        row.get(0),
        Some(ValueRef::Text(if receipt {
            "uncertain"
        } else {
            "confirmed"
        }))
    );
    assert_eq!(db.check_integrity()?.rows, 1 + u64::from(receipt));
    drop(connection);
    db.close()
}

#[test]
fn failure_during_native_commit_is_unknown_and_requires_reopening() -> crate::Result<()> {
    use crate::{
        ErrorKind, WriteWait,
        storage::PhysicalTable,
        txn::{Admission, Mode, TxnView},
    };
    use std::{
        fs::OpenOptions,
        sync::{
            Arc,
            atomic::{AtomicU8, Ordering},
        },
    };
    // Separate files for sync and write failures. The backend only participates in
    // this single-process test, so its default unsupported lock methods suffice.
    for failure in [1, 2] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fault");
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let fault = Arc::new(AtomicU8::new(0));
        let backend = FaultBackend {
            file: redb::backends::FileBackend::new(file),
            fault: fault.clone(),
        };
        let store = Store::create_test_backend(&path, backend, &Default::default())?;
        let admission = Admission::default();
        let begin = |mode| {
            TxnView::begin(
                &store,
                &admission,
                mode,
                WriteWait::NoWait,
                None,
                (4096, 4096),
                None,
            )
        };
        let mut tx = begin(Mode::ReadWrite)?;
        tx.put(PhysicalTable::Rows, b"confirmed", b"old")?;
        tx.put(PhysicalTable::Indexes, b"confirmed-index", b"old")?;
        tx.commit()?;
        let mut tx = begin(Mode::ReadWrite)?;
        tx.put(PhysicalTable::Rows, b"new", b"new")?;
        tx.put(PhysicalTable::Indexes, b"new-index", b"new")?;
        fault.store(failure, Ordering::Release);
        let error = tx
            .commit()
            .expect_err("commit should fail with injection enabled");
        assert_eq!(error.kind(), ErrorKind::CommitUnknown);
        fault.store(0, Ordering::Release);
        assert!(matches!(begin(Mode::ReadWrite), Err(e) if e.kind() == ErrorKind::Storage));
        let _ = store.close();
        let reopened = Store::open(&path, &Default::default())?;
        let snapshot = reopened.begin_read()?;
        let present =
            |table, key: &[u8]| snapshot.with_value(table, key, |value| Ok(value.is_some()));
        assert!(present(PhysicalTable::Rows, b"confirmed")?);
        assert!(present(PhysicalTable::Indexes, b"confirmed-index")?);
        assert_eq!(
            present(PhysicalTable::Rows, b"new")?,
            present(PhysicalTable::Indexes, b"new-index")?
        );
        snapshot.commit()?;
        reopened.close()?;
    }
    Ok(())
}
