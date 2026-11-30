//! Resource gauges are accessible without exposing native storage handles.

use mqlite::{Database, ErrorKind};

#[test]
fn storage_gauges_are_available_throughout_open_lifetime() -> mqlite::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let options = mqlite::DatabaseOptions::default();
    let db = Database::create_new(&dir.path().join("db"), options.clone())?;
    let before = db.storage_stats()?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY,v TEXT)", &[])?;
    c.execute("INSERT INTO t VALUES(1,'value'),(2,'another')", &[])?;
    for _ in 0..8 {
        assert!(
            c.query_optional("SELECT v FROM t WHERE id=1", &[])?
                .is_some()
        );
    }
    let after = db.storage_stats()?;
    assert!(after.cache_read_hits >= before.cache_read_hits);
    assert!(after.cache_read_misses >= before.cache_read_misses);

    assert!(after.bytes_written.unwrap() > before.bytes_written.unwrap());
    assert!(after.logical_cache_bytes > 0);
    assert!(after.memtable_bytes > 0);
    drop(c);
    db.checkpoint()?;
    db.storage_stats()?;
    db.close()?;
    assert_eq!(db.storage_stats().unwrap_err().kind(), ErrorKind::Closed);
    Ok(())
}

#[test]
fn cache_size_accepts_one_byte_and_reports_the_documented_logical_floor() -> mqlite::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut options = mqlite::DatabaseOptions::default();
    options.cache_size = 1;
    let db = Database::create_new(&path, options.clone())?;
    // ReadCache::new always accounts for (512 + 256 + 256) * 8 bytes of
    // fixed point/range/epoch metadata even when the budget is one byte.
    assert_eq!(db.storage_stats()?.logical_cache_bytes, 8 * 1024);
    let mut c = db.connect()?;
    c.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)", &[])?;
    c.execute("INSERT INTO t VALUES (1,'x')", &[])?;
    drop(c);
    db.close()?;

    let db = Database::open(&path, options)?;
    let reopened = db.storage_stats()?.logical_cache_bytes;
    assert!(reopened >= 8 * 1024, "reopened={reopened}");
    let mut c = db.connect()?;
    assert_eq!(
        c.query_optional("SELECT v FROM t WHERE id=1", &[])?
            .unwrap()
            .get(0),
        Some(mqlite::ValueRef::Text("x"))
    );
    drop(c);
    db.close()?;
    Ok(())
}

#[test]
fn ddl_writer_hold_and_commit_metrics_are_separate_from_data_writes() -> mqlite::Result<()> {
    use mqlite::Mode;
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut connection = db.connect()?;
    connection.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)", &[])?;
    let created = db.stats();
    assert_eq!(created.ddl_writers, 1);
    assert_eq!(created.ddl_writer_hold_times.observations(), 1);
    assert_eq!(created.ddl_writer_commit_times.observations(), 1);
    assert!(created.ddl_writer_hold >= created.ddl_writer_commit);
    connection.execute("INSERT INTO t VALUES(1,10)", &[])?;
    let data = db.stats();
    assert_eq!(data.ddl_writers, created.ddl_writers);
    assert_eq!(data.ddl_writer_hold, created.ddl_writer_hold);
    assert_eq!(data.ddl_writer_commit, created.ddl_writer_commit);
    let mut tx = connection.transaction(Mode::ReadWrite)?;
    tx.execute("CREATE INDEX by_v ON t(v)", &[])?;
    tx.execute("CREATE TABLE ephemeral(id INTEGER PRIMARY KEY)", &[])?;
    tx.rollback()?;
    let rolled_back = db.stats();
    assert_eq!(rolled_back.ddl_writers, 2);
    assert_eq!(rolled_back.ddl_writer_hold_times.observations(), 2);
    assert_eq!(rolled_back.ddl_writer_commit_times.observations(), 1);
    assert_eq!(rolled_back.ddl_writer_commit, data.ddl_writer_commit);
    connection.execute("CREATE INDEX by_v ON t(v)", &[])?;
    let committed = db.stats();
    assert_eq!(committed.ddl_writers, 3);
    assert_eq!(committed.ddl_writer_commit_times.observations(), 2);
    assert!(committed.ddl_writer_hold <= committed.writer_hold);
    assert!(committed.ddl_writer_commit <= committed.writer_commit);
    assert!(committed.ddl_writer_hold >= committed.ddl_writer_commit);
    assert_eq!(db.check_integrity()?.index_entries, 1);
    Ok(())
}

#[test]
fn offline_checkpoint_and_compaction_preserve_data_and_require_drained_connections()
-> mqlite::Result<()> {
    use mqlite::ValueRef;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let options = mqlite::DatabaseOptions::default();
    let db = Database::create_new(&path, options.clone())?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT UNIQUE)", &[])?;
    c.execute(
        "INSERT INTO t VALUES(1,'first'),(2,'discard'),(3,'third')",
        &[],
    )?;
    c.execute("DELETE FROM t WHERE id=2", &[])?;
    assert_eq!(db.checkpoint().unwrap_err().kind(), ErrorKind::InUse);
    assert_eq!(db.compact().unwrap_err().kind(), ErrorKind::InUse);
    drop(c);
    let before = db.check_integrity()?;
    assert_eq!(before.rows, 2);
    db.checkpoint()?;
    db.compact()?;
    assert_eq!(db.check_integrity()?, before);
    assert!(db.file_size()? > 0);
    db.close()?;
    let db = Database::open(&path, options)?;
    let mut c = db.connect()?;
    assert_eq!(
        c.query_optional("SELECT id FROM t WHERE v='third'", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::Integer(3))
    );
    assert!(
        c.query_optional("SELECT id FROM t WHERE v='discard'", &[])?
            .is_none()
    );
    c.execute("INSERT INTO t VALUES(4,'after maintenance')", &[])?;
    assert_eq!(db.check_integrity()?.rows, 3);
    drop(c);
    db.close()
}
