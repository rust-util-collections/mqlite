//! Public file lifecycle and exclusive file identity.

use mqlite::{Database, DatabaseOptions, ErrorKind, Mode};

#[test]
fn repeated_creation_never_overwrites_the_existing_directory() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let db = Database::create_new(&path, DatabaseOptions::default()).unwrap();
    db.close().unwrap();
    let bytes = std::fs::read(path.join("CURRENT")).unwrap();
    let error = Database::create_new(&path, Default::default()).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::AlreadyExists);
    assert_eq!(std::fs::read(path.join("CURRENT")).unwrap(), bytes);
}

#[test]
fn opening_unknown_file_preserves_bytes_and_missing_path() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("existing");
    let original = b"existing data";
    std::fs::write(&path, original).unwrap();
    assert_eq!(
        Database::open(&path, Default::default())
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidDatabase
    );
    assert_eq!(std::fs::read(&path).unwrap(), original);

    let missing = dir.path().join("missing");
    assert_eq!(
        Database::open(&missing, Default::default())
            .unwrap_err()
            .kind(),
        ErrorKind::NotFound
    );
    assert!(!missing.exists());
}

#[test]
fn newly_created_database_closes_and_reopens() -> mqlite::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("new.mqlite");
    Database::create_new(&path, Default::default())?.close()?;
    Database::open(&path, Default::default())?.close()
}

#[test]
fn close_requires_drained_connections_and_invalidates_shared_handles() -> mqlite::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("new.mqlite");
    let db = Database::create_new(&path, Default::default())?;
    let clone = db.clone();
    let mut conn = db.connect()?;
    assert_eq!(db.close().unwrap_err().kind(), ErrorKind::InUse);
    conn.transaction(Mode::ReadOnly)?.commit()?;
    drop(conn);
    db.close()?;
    assert_eq!(clone.connect().err().unwrap().kind(), ErrorKind::Closed);
    Database::open(&path, Default::default())?.close()
}

#[test]
fn concurrent_exclusive_create_has_one_winner() {
    use std::sync::{Arc, Barrier};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let barrier = Arc::new(Barrier::new(4));
    let handles: Vec<_> = (0..4)
        .map(|_| {
            let path = path.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                Database::create_new(&path, Default::default())
            })
        })
        .collect();
    let mut winner = None;
    for handle in handles {
        match handle.join().unwrap() {
            Ok(db) => assert!(winner.replace(db).is_none()),
            Err(error) => assert_eq!(error.kind(), ErrorKind::AlreadyExists),
        }
    }
    winner.unwrap().close().unwrap();
}

#[cfg(unix)]
#[test]
fn aliases_cannot_open_the_same_database_twice() -> mqlite::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let alias = dir.path().join("alias");
    let db = Database::create_new(&path, Default::default())?;
    std::os::unix::fs::symlink(&path, &alias).unwrap();
    assert_eq!(
        Database::open(&alias, Default::default())
            .unwrap_err()
            .kind(),
        ErrorKind::InUse
    );
    db.close()?;
    Database::open(&alias, Default::default())?.close()
}
