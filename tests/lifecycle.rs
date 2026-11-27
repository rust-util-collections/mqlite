//! Public file lifecycle contracts, first exercised by M0.

use mqldb::{Database, DatabaseOptions, ErrorKind};

#[test]
fn unfinished_create_leaves_the_requested_name_available() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("new.mqldb");
    let err = Database::create_new(&path, DatabaseOptions::default())
        .expect_err("create_new is a scaffold");
    assert_eq!(err.kind(), ErrorKind::NotImplemented);
    assert!(!path.exists());
}

#[test]
fn unfinished_open_preserves_existing_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("existing");
    let original = b"existing data";
    std::fs::write(&path, original).unwrap();
    let err = Database::open(&path, DatabaseOptions::default()).expect_err("open is a scaffold");
    assert_eq!(err.kind(), ErrorKind::NotImplemented);
    assert_eq!(std::fs::read(&path).unwrap(), original);
}

#[test]
#[ignore = "M0: implement the mqldb file header and native database lifecycle"]
fn newly_created_database_closes_and_reopens() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("new.mqldb");
    Database::create_new(&path, DatabaseOptions::default())?.close()?;
    Database::open(&path, DatabaseOptions::default())?.close()?;
    Ok(())
}
