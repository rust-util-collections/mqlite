//! Logical exports preserve typed data and catalog identity across native stores.

use mqlite::{Database, DatabaseOptions, ErrorKind, ValueRef};
use sha2::{Digest, Sha256};

fn seed(db: &Database) -> mqlite::Result<()> {
    let mut c = db.connect()?;
    c.execute("CREATE TABLE parent(a INTEGER,b BIGINT,title TEXT NOT NULL,flag BOOLEAN,payload BYTEA,tag TEXT UNIQUE,PRIMARY KEY(a,b))",&[])?;
    c.execute("CREATE INDEX by_title ON parent(title)", &[])?;
    c.execute("CREATE TABLE child(id INTEGER PRIMARY KEY,a INTEGER,b BIGINT,n INTEGER CHECK(n>0),FOREIGN KEY(a,b) REFERENCES parent(a,b) ON DELETE RESTRICT)",&[])?;
    c.execute("INSERT INTO parent VALUES(1,4294967297,'first',TRUE,'\\x00ff'::BYTEA,'one'),(2,-3,'second',NULL,NULL,NULL)",&[])?;
    c.execute(
        "INSERT INTO child VALUES (1,1,4294967297,3),(2,NULL,NULL,5)",
        &[],
    )?;
    // Preserve an allocator high water higher than the surviving object IDs.
    c.execute("CREATE TABLE obsolete(id INTEGER PRIMARY KEY)", &[])?;
    c.execute("DROP TABLE obsolete", &[])?;
    Ok(())
}

fn migration(
    source_options: DatabaseOptions,
    target_options: DatabaseOptions,
) -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let source_path = dir.path().join("source");
    let source = Database::create_new(&source_path, source_options.clone())?;
    seed(&source)?;
    if source_path.is_dir() {
        assert_eq!(
            source
                .export_logical(&source_path.join("inside"))
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidArgument
        );
    }
    let export = dir.path().join("logical.export");
    let first = source.export_logical(&export)?;
    assert_eq!((first.rows, first.tables), (4, 2));
    assert_eq!(
        source.export_logical(&export).unwrap_err().kind(),
        ErrorKind::AlreadyExists
    );
    let target_path = dir.path().join("target");
    let target = Database::import_logical(&export, &target_path, target_options.clone())?;
    let again = dir.path().join("logical-again.export");
    assert_eq!(target.export_logical(&again)?, first);
    assert_eq!(std::fs::read(&export)?, std::fs::read(&again)?);
    assert_eq!(target.check_integrity()?, source.check_integrity()?);
    let mut c = target.connect()?;
    assert_eq!(
        c.query_optional("SELECT payload FROM parent WHERE a=1 AND b=4294967297", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::Bytea(&[0, 255]))
    );
    assert_eq!(
        c.query_optional(
            "SELECT p.title FROM parent p JOIN child c ON p.a=c.a AND p.b=c.b WHERE c.id=1",
            &[]
        )?
        .unwrap()
        .get(0),
        Some(ValueRef::Text("first"))
    );
    assert_eq!(
        c.execute(
            "INSERT INTO parent VALUES(9,9,'duplicate',NULL,NULL,'one')",
            &[]
        )
        .unwrap_err()
        .kind(),
        ErrorKind::UniqueViolation
    );
    assert_eq!(
        c.execute("DELETE FROM parent WHERE a=1 AND b=4294967297", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::ForeignKeyViolation
    );
    c.execute("CREATE TABLE new_table(id INTEGER PRIMARY KEY)", &[])?;
    c.execute("INSERT INTO new_table VALUES(7)", &[])?;
    drop(c);
    target.close()?;
    let target = Database::open(&target_path, target_options.clone())?;
    assert_eq!(target.check_integrity()?.rows, 5);
    target.close()?;
    assert_eq!(source.check_integrity()?.rows, 4);
    source.close()?;
    assert_eq!(
        Database::import_logical(&export, &target_path, target_options.clone())
            .unwrap_err()
            .kind(),
        ErrorKind::AlreadyExists
    );

    let bytes = std::fs::read(&export)?;
    let magic = b"mqlite-logical-v1";
    assert!(bytes.starts_with(magic));
    let version = magic.len()..magic.len() + size_of::<u32>();
    let allocator = version.end..version.end + size_of::<u64>();
    let mut stale_allocator = bytes.clone();
    stale_allocator[allocator].copy_from_slice(&1u64.to_be_bytes());
    let body_end = stale_allocator.len() - 32;
    let checksum = Sha256::digest(&stale_allocator[..body_end]);
    stale_allocator[body_end..].copy_from_slice(&checksum);
    let mut future_version = bytes.clone();
    future_version[version].copy_from_slice(&u32::MAX.to_be_bytes());
    let checksum = Sha256::digest(&future_version[..body_end]);
    future_version[body_end..].copy_from_slice(&checksum);
    for (suffix, broken, expected) in [
        (
            "bad-digest",
            {
                let mut data = bytes.clone();
                *data.last_mut().unwrap() ^= 1;
                data
            },
            ErrorKind::Corrupt,
        ),
        (
            "truncated",
            bytes[..bytes.len() - 5].to_vec(),
            ErrorKind::Corrupt,
        ),
        (
            "trailing",
            {
                let mut data = bytes.clone();
                data.push(0);
                data
            },
            ErrorKind::Corrupt,
        ),
        ("allocator", stale_allocator, ErrorKind::Corrupt),
        (
            "future-format",
            future_version,
            ErrorKind::UnsupportedFormat,
        ),
    ] {
        let bad = dir.path().join(suffix);
        std::fs::write(&bad, broken)?;
        let unpublished = dir.path().join(format!("unpublished-{suffix}"));
        assert_eq!(
            Database::import_logical(&bad, &unpublished, target_options.clone())
                .unwrap_err()
                .kind(),
            expected
        );
        assert!(!unpublished.exists());
    }
    let reopened = Database::open(&source_path, source_options)?;
    assert_eq!(reopened.check_integrity()?.rows, 4);
    reopened.close()?;
    Ok(())
}

#[test]
fn logical_roundtrip_and_corruption_rejection() -> Result<(), Box<dyn std::error::Error>> {
    migration(DatabaseOptions::default(), DatabaseOptions::default())
}

#[test]
fn logical_import_spans_bounded_private_batches_and_preserves_indexes()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let source = Database::create_new(&dir.path().join("source"), DatabaseOptions::default())?;
    let mut c = source.connect()?;
    c.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY,bucket INTEGER,title TEXT UNIQUE)",
        &[],
    )?;
    c.execute("CREATE INDEX bucket_idx ON t(bucket)", &[])?;
    let insert = c.prepare("INSERT INTO t VALUES($1,$2,$3)")?;
    let mut tx = c.transaction(mqlite::Mode::ReadWrite)?;
    for id in 1..=1024 {
        let title = format!("row-{id}-{}", "payload".repeat(15));
        tx.execute(
            &insert,
            &[
                ValueRef::Integer(id),
                ValueRef::Integer(id % 13),
                ValueRef::Text(&title),
            ],
        )?;
    }
    tx.commit()?;
    drop(c);
    let artifact = dir.path().join("export");
    let report = source.export_logical(&artifact)?;
    assert_eq!(report.rows, 1024);
    let mut options = DatabaseOptions::default();
    options.mmdb_transaction_memory_limit = 64 * 1024;
    let dest = Database::import_logical(&artifact, &dir.path().join("target"), options.clone())?;
    assert_eq!(dest.export_logical(&dir.path().join("roundtrip"))?, report);
    let mut c = dest.connect()?;
    assert_eq!(
        c.query_optional("SELECT COUNT(*) FROM t WHERE bucket=0", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::BigInt(78))
    );
    drop(c);
    dest.close()?;
    options.mmdb_transaction_memory_limit = 128;
    let rejected = dir.path().join("limited");
    assert_eq!(
        Database::import_logical(&artifact, &rejected, options)
            .unwrap_err()
            .kind(),
        ErrorKind::ResourceLimit
    );
    assert!(!rejected.exists());
    Ok(())
}

#[test]
fn export_is_a_committed_snapshot_even_while_writer_has_private_changes()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let db = Database::create_new(&dir.path().join("db"), DatabaseOptions::default())?;
    seed(&db)?;
    let mut c = db.connect()?;
    let mut tx = c.transaction(mqlite::Mode::ReadWrite)?;
    tx.execute(
        "UPDATE parent SET title='uncommitted' WHERE a=1 AND b=4294967297",
        &[],
    )?;
    let artifact = dir.path().join("export");
    db.export_logical(&artifact)?;
    tx.commit()?;
    let imported = Database::import_logical(
        &artifact,
        &dir.path().join("imported"),
        DatabaseOptions::default(),
    )?;
    let mut other = imported.connect()?;
    assert_eq!(
        other
            .query_optional("SELECT title FROM parent WHERE a=1 AND b=4294967297", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::Text("first"))
    );
    Ok(())
}

#[test]
fn logical_roundtrip_preserves_quoted_identifiers() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let source_path = dir.path().join("source");
    let source = Database::create_new(&source_path, DatabaseOptions::default())?;
    {
        let mut c = source.connect()?;
        c.execute(
            "CREATE TABLE \"Quoted Name\"(\"Key Col\" INTEGER PRIMARY KEY, \"Value Col\" TEXT)",
            &[],
        )?;
        c.execute("INSERT INTO \"Quoted Name\" VALUES (1, 'kept')", &[])?;
    }
    let export = dir.path().join("quoted.export");
    source.export_logical(&export)?;
    source.close()?;

    let target = Database::import_logical(
        &export,
        &dir.path().join("target"),
        DatabaseOptions::default(),
    )?;
    let mut c = target.connect()?;
    assert_eq!(c.table_names()?, vec!["Quoted Name".to_owned()]);
    assert_eq!(
        c.query_optional(
            "SELECT \"Value Col\" FROM \"Quoted Name\" WHERE \"Key Col\" = 1",
            &[]
        )?
        .unwrap()
        .get(0),
        Some(ValueRef::Text("kept"))
    );
    // MQ-0184: the actual EXPLAIN TEXT result is valid to rebind as a parameter.
    let explain = c
        .query_optional("EXPLAIN SELECT \"Key Col\" FROM \"Quoted Name\"", &[])?
        .unwrap();
    let Some(ValueRef::Text(plan)) = explain.get(0) else {
        panic!("EXPLAIN must return text");
    };
    assert!(!plan.contains('\0'));
    let bound = c
        .query_optional("SELECT $1::TEXT", &[ValueRef::Text(plan)])?
        .unwrap();
    assert_eq!(bound.get(0), Some(ValueRef::Text(plan)));
    drop(c);
    target.close()?;
    Ok(())
}

#[test]
fn logical_import_rejects_nul_descriptor_names_without_publishing()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let source = Database::create_new(&dir.path().join("source"), DatabaseOptions::default())?;
    {
        let mut c = source.connect()?;
        c.execute("CREATE TABLE nulprobe_target(id INTEGER PRIMARY KEY)", &[])?;
    }
    let export = dir.path().join("nul.export");
    source.export_logical(&export)?;
    source.close()?;

    let mut bytes = std::fs::read(&export)?;
    // One table descriptor follows the fixed header and its u32 length prefix.
    let header =
        b"mqlite-logical-v1".len() + size_of::<u32>() + size_of::<u64>() * 2 + size_of::<u64>();
    let length = u32::from_be_bytes(bytes[header..header + 4].try_into()?) as usize;
    let descriptor_start = header + 4;
    let descriptor = &bytes[descriptor_start..descriptor_start + length];
    let name = b"nulprobe_target";
    let offset = descriptor
        .windows(name.len())
        .position(|window| window == name)
        .expect("table name in descriptor");
    bytes[descriptor_start + offset] = 0;

    let body_end = bytes.len() - 32;
    let checksum = Sha256::digest(&bytes[..body_end]);
    bytes[body_end..].copy_from_slice(&checksum);
    let broken = dir.path().join("broken.export");
    std::fs::write(&broken, &bytes)?;

    let destination = dir.path().join("rejected");
    let error =
        Database::import_logical(&broken, &destination, DatabaseOptions::default()).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Corrupt);
    assert_eq!(error.sqlstate(), Some("XX001"));
    assert!(!destination.exists());
    Ok(())
}
