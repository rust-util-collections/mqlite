//! Exercise SQL on real mapped SST files and the normal owned row boundary.

#![cfg(all(feature = "mmdb-prototype", target_os = "linux"))]

use mqldb::{Backend, Database, DatabaseOptions, Mode, ValueRef};

#[test]
fn mapped_database_preserves_queries_isolation_backup_and_logical_rows()
-> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("db");
    let mut options = DatabaseOptions::default();
    options.backend = Backend::MmdbPrototype;
    options.mmdb_sst_mmap_capacity = 32 * 1024 * 1024;
    options.mmdb_sst_index_capacity = 4 * 1024 * 1024;
    options.mmdb_sst_block_size = 2048;
    let db = Database::create_new(&path, options.clone())?;
    let mut c = db.connect()?;
    c.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY,bucket INTEGER,title TEXT UNIQUE)",
        &[],
    )?;
    c.execute("CREATE INDEX bucket_idx ON t(bucket)", &[])?;
    let stmt = c.prepare("INSERT INTO t VALUES($1,$2,$3)")?;
    for start in (1..=2048).step_by(128) {
        let mut tx = c.transaction(Mode::ReadWrite)?;
        for id in start..(start + 128).min(2049) {
            let title = format!("row-{id}-{}", "payload".repeat(16));
            tx.execute(
                &stmt,
                &[
                    ValueRef::Integer(id),
                    ValueRef::Integer(id % 64),
                    ValueRef::Text(&title),
                ],
            )?;
        }
        tx.commit()?;
    }
    drop(c);
    db.checkpoint()?;
    db.close()?;
    let db = Database::open(&path, options.clone())?;
    assert!(db.storage_stats()?.mapped_sst_bytes > 0);
    assert!(db.storage_stats()?.retained_sst_index_bytes > 0);
    let mut reader = db.connect()?;
    let mut writer = db.connect()?;
    let lookup = reader.prepare("SELECT id,title FROM t WHERE id=$1")?;
    let mut old = reader.transaction(Mode::ReadOnly)?;
    let args = [ValueRef::Integer(37)];
    let before = old.query_optional(&lookup, &args)?.unwrap();
    writer.execute("UPDATE t SET title='after' WHERE id=37", &[])?;
    assert_eq!(old.query_optional(&lookup, &args)?.unwrap(), before);
    assert_eq!(
        writer
            .query_optional("SELECT title FROM t WHERE id=37", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::Text("after"))
    );
    let mut rows = old.query("SELECT id FROM t WHERE bucket=37 ORDER BY id LIMIT 20", &[])?;
    for n in 0..20 {
        assert_eq!(
            rows.next()?.unwrap().get(0),
            Some(ValueRef::Integer(37 + n * 64))
        );
    }
    rows.close()?;
    old.commit()?;
    drop(reader);
    drop(writer);
    db.checkpoint()?;
    db.compact()?;
    let export = root.path().join("export");
    let report = db.export_logical(&export)?;
    let backup = root.path().join("backup");
    db.backup(&backup)?;
    db.close()?;
    let restored = Database::restore(&backup, &root.path().join("restored"), options)?;
    assert_eq!(
        restored.export_logical(&root.path().join("reexport"))?,
        report
    );
    assert_eq!(restored.check_integrity()?.rows, 2048);
    restored.close()?;
    Ok(())
}
