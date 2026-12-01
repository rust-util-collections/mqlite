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

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn backup_publication_preserves_a_directory_created_just_before_rename()
-> Result<(), Box<dyn std::error::Error>> {
    use super::backup::{BackupTestPhase, on_backup_phase};
    use crate::{BackupPublication, Database, DatabaseOptions, Error, ErrorKind};
    use std::fs;

    let dir = tempfile::tempdir()?;
    let db = Database::create_new(&dir.path().join("source"), DatabaseOptions::default())?;
    let mut connection = db.connect()?;
    connection.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)", &[])?;
    connection.execute("INSERT INTO t VALUES (1)", &[])?;
    drop(connection);

    let target = dir.path().join("target");
    let competing = target.clone();
    // MQ-0144: create the competitor after the initial destination check but
    // before the final publication syscall. A check-then-rename fallback would
    // replace this empty directory and report a successful publication.
    on_backup_phase(BackupTestPhase::BeforeDirectoryPublish, move || {
        fs::create_dir(&competing).map_err(Error::io)
    });
    let error = db.backup(&target).unwrap_err();
    assert_eq!(error.publication, BackupPublication::NotPublished);
    assert!(error.source_available);
    assert_eq!(
        error.operation_error().unwrap().kind(),
        ErrorKind::AlreadyExists
    );
    assert!(target.is_dir(), "competing directory must survive");
    assert_eq!(fs::read_dir(&target)?.count(), 0);

    // The source reopened and still accepts writes after the rejected publication.
    let mut connection = db.connect()?;
    connection.execute("INSERT INTO t VALUES (2)", &[])?;
    drop(connection);
    assert_eq!(db.check_integrity()?.rows, 2);
    db.backup(&dir.path().join("fresh"))?;
    db.close()?;
    Ok(())
}

#[test]
fn foreign_mmdb_directory_with_wal_is_rejected_without_mutating_files() -> crate::Result<()> {
    use crate::{Database, DatabaseOptions, ErrorKind};
    use std::collections::BTreeMap;

    fn snapshot_dir(path: &std::path::Path) -> BTreeMap<String, Vec<u8>> {
        let mut files = BTreeMap::new();
        for entry in std::fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            if entry.metadata().unwrap().is_file() {
                files.insert(
                    entry.file_name().to_string_lossy().into_owned(),
                    std::fs::read(entry.path()).unwrap(),
                );
            }
        }
        files
    }

    let dir = tempfile::tempdir().unwrap();
    let foreign = dir.path().join("foreign_mmdb");
    let mut native_opts = mmdb::DbOptions::default();
    native_opts.create_if_missing = true;
    native_opts.prefix_len = 2;
    let native = mmdb::DB::open(native_opts, &foreign).unwrap();
    let mut batch1 = mmdb::WriteBatch::new();
    batch1.put(b"ab_sst", b"v1");
    native
        .write_with_options(
            &mmdb::WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
            batch1,
        )
        .unwrap();
    native.flush().unwrap();
    let mut batch2 = mmdb::WriteBatch::new();
    batch2.put(b"ab_wal", b"v2");
    native
        .write_with_options(
            &mmdb::WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
            batch2,
        )
        .unwrap();
    native.close().unwrap();

    let before = snapshot_dir(&foreign);
    assert!(before.keys().any(|name| name.ends_with(".wal")));
    assert_eq!(
        Database::open(&foreign, DatabaseOptions::default())
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidDatabase
    );
    let after = snapshot_dir(&foreign);
    assert_eq!(
        before, after,
        "rejected open on foreign MMDB directory must not spill WAL, edit MANIFEST, or touch files"
    );
    Ok(())
}

#[test]
fn corrupt_null_unique_payload_and_nul_text_bytes_fail_closed() -> crate::Result<()> {
    use crate::{Database, DatabaseOptions, ErrorKind};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("corrupt-unique");
    let db = Database::create_new(&path, DatabaseOptions::default())?;
    let mut conn = db.connect()?;
    conn.execute(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, u INTEGER UNIQUE, s TEXT NOT NULL)",
        &[],
    )?;
    conn.execute("INSERT INTO items VALUES (1, NULL, 'abc')", &[])?;
    drop(conn);
    db.close()?;

    // Corrupt 1 (MQ-0114): find the NULL unique index entry in `Indexes` (whose
    // value is empty `[]`) and attach a spurious 1-byte payload. Index-only
    // scan `SELECT id FROM items WHERE u IS NULL` must reject it as `Corrupt`.
    let mut corrupt_idx_key = None;
    {
        let native = mmdb::DB::open(
            mmdb::DbOptions::default()
                .with_create_if_missing(false)
                .with_adopt_manifest_geometry(true),
            &path,
        )
        .unwrap();
        let mut iter = native
            .iter_with_prefix(
                &[layout::PhysicalTable::Indexes as u8],
                &mmdb::ReadOptions::default(),
            )
            .unwrap();
        iter.seek_to_first();
        while iter.valid() {
            let k = iter.key().unwrap().to_vec();
            let v = iter.value().unwrap().to_vec();
            if v.is_empty() {
                corrupt_idx_key = Some(k);
                break;
            }
            iter.next();
        }
        drop(iter);
        let idx_key = corrupt_idx_key.clone().expect("NULL unique index entry");
        let mut batch = mmdb::WriteBatch::new();
        batch.put(&idx_key, &[0xFF]);
        native
            .write_with_options(
                &mmdb::WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
                batch,
            )
            .unwrap();
        native.close().unwrap();
    }
    {
        let db = Database::open(&path, DatabaseOptions::default())?;
        let mut conn = db.connect()?;
        assert_eq!(
            conn.query("SELECT id FROM items WHERE u IS NULL", &[])
                .and_then(|mut rows| {
                    while rows.next_row()?.is_some() {}
                    Ok(())
                })
                .unwrap_err()
                .kind(),
            ErrorKind::Corrupt
        );
        drop(conn);
        db.close()?;
    }

    // Repair index entry, then Corrupt 2 (MQ-0115): replace `'abc'` in the base
    // row with `b"a\0c"`. Even projecting only `id` must reject the row as
    // `Corrupt` on every lookup and never stamp `validated_table`.
    {
        let native = mmdb::DB::open(
            mmdb::DbOptions::default()
                .with_create_if_missing(false)
                .with_adopt_manifest_geometry(true),
            &path,
        )
        .unwrap();
        let mut batch = mmdb::WriteBatch::new();
        batch.put(corrupt_idx_key.as_ref().unwrap(), &[]);
        let mut iter = native
            .iter_with_prefix(
                &[layout::PhysicalTable::Rows as u8],
                &mmdb::ReadOptions::default(),
            )
            .unwrap();
        iter.seek_to_first();
        let row_key = iter.key().unwrap().to_vec();
        let mut row_val = iter.value().unwrap().to_vec();
        drop(iter);
        let pos = row_val
            .windows(3)
            .position(|w| w == b"abc")
            .expect("text payload in row");
        row_val[pos + 1] = 0;
        batch.put(&row_key, &row_val);
        native
            .write_with_options(
                &mmdb::WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
                batch,
            )
            .unwrap();
        native.close().unwrap();
    }
    for query in [
        "SELECT id FROM items WHERE id = 1",
        "SELECT s FROM items WHERE id = 1",
    ] {
        let db = Database::open(&path, DatabaseOptions::default())?;
        let mut conn = db.connect()?;
        let err = conn.query_optional(query, &[]).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Corrupt, "query: {query}");
        assert!(err.requires_reopen());
        assert_eq!(
            conn.query_optional(query, &[]).unwrap_err().kind(),
            ErrorKind::Storage
        );
        drop(conn);
        db.close()?;
    }
    Ok(())
}

#[test]
fn invalid_physical_keys_fail_integrity_checks() -> crate::Result<()> {
    use crate::{Database, DatabaseOptions, ErrorKind};

    let dir = tempfile::tempdir().unwrap();
    for (name, key) in [
        ("empty-key", Vec::new()),
        (
            "first-unknown-space",
            vec![layout::PhysicalTable::Indexes as u8 + 1],
        ),
        ("last-space", vec![0xff]),
    ] {
        let path = dir.path().join(name);
        let db = Database::create_new(&path, DatabaseOptions::default())?;
        let mut conn = db.connect()?;
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY)", &[])?;
        drop(conn);
        db.close()?;
        {
            let native = mmdb::DB::open(
                mmdb::DbOptions::default()
                    .with_create_if_missing(false)
                    .with_adopt_manifest_geometry(true),
                &path,
            )
            .unwrap();
            let mut batch = mmdb::WriteBatch::new();
            batch.put(&key, b"invalid");
            native
                .write_with_options(
                    &mmdb::WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
                    batch,
                )
                .unwrap();
            native.close().unwrap();
        }
        let db = Database::open(&path, DatabaseOptions::default())?;
        assert_eq!(
            db.check_integrity().unwrap_err().kind(),
            ErrorKind::Corrupt,
            "{name}"
        );
        db.close()?;
    }
    Ok(())
}

#[test]
fn unsupported_format_and_mismatched_geometry_fail_cleanly_without_mutating_files()
-> crate::Result<()> {
    use crate::{Database, DatabaseOptions, ErrorKind};

    fn snapshot_dir(path: &std::path::Path) -> std::collections::BTreeMap<String, Vec<u8>> {
        let mut files = std::collections::BTreeMap::new();
        for entry in std::fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_file() {
                files.insert(
                    entry.file_name().to_string_lossy().into_owned(),
                    std::fs::read(entry.path()).unwrap(),
                );
            }
        }
        files
    }

    fn write_custom_mmdb(path: &std::path::Path, prefix_len: usize, format_version: u32) {
        let opts = mmdb::DbOptions::default()
            .with_create_if_missing(true)
            .with_error_if_exists(true)
            .with_prefix_len(prefix_len);
        let native = mmdb::DB::open(opts, path).unwrap();
        let mut batch = mmdb::WriteBatch::new();
        for (name, val) in [
            (layout::MARKER_KEY, layout::MARKER),
            (layout::FORMAT_KEY, &format_version.to_be_bytes()),
            (layout::FEATURES_KEY, &0_u64.to_be_bytes()),
            (layout::NEXT_OBJECT_ID, &1_u64.to_be_bytes()),
            (layout::CATALOG_VERSION, &0_u64.to_be_bytes()),
        ] {
            let mut k = vec![layout::PhysicalTable::Meta as u8];
            k.extend_from_slice(name);
            batch.put(&k, val);
        }
        batch.put(
            &[layout::PhysicalTable::Rows as u8, 0, 0, 0, 1],
            b"unflushed",
        );
        native
            .write_with_options(
                &mmdb::WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
                batch,
            )
            .unwrap();
        native.close().unwrap();
    }

    let dir = tempfile::tempdir().unwrap();

    // 1. An unsupported format marker must fail during read-only preflight and
    // keep every file unchanged, even when the MANIFEST geometry also differs.
    let unsupported_path = dir.path().join("unsupported-format");
    write_custom_mmdb(&unsupported_path, 1, layout::FORMAT_VERSION + 1);
    let before_unsupported = snapshot_dir(&unsupported_path);
    assert_eq!(
        Database::open(&unsupported_path, DatabaseOptions::default())
            .unwrap_err()
            .kind(),
        ErrorKind::UnsupportedFormat
    );
    assert_eq!(snapshot_dir(&unsupported_path), before_unsupported);

    // 2. A supported format marker with mismatched MANIFEST geometry must
    // report `Corrupt` (not `InvalidArgument`) when writable open rejects it.
    let bad_geom_path = dir.path().join("bad-geometry");
    write_custom_mmdb(&bad_geom_path, 1, layout::FORMAT_VERSION);
    let before_geom = snapshot_dir(&bad_geom_path);
    assert_eq!(
        Database::open(&bad_geom_path, DatabaseOptions::default())
            .unwrap_err()
            .kind(),
        ErrorKind::Corrupt
    );
    assert_eq!(snapshot_dir(&bad_geom_path), before_geom);
    Ok(())
}
