//! Resource gauges are accessible without exposing native storage handles.

mod support;

use mqldb::{Database, ErrorKind};

#[test]
fn storage_gauges_are_available_throughout_open_lifetime() -> mqldb::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let options = support::options();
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
    #[cfg(feature = "mmdb-prototype")]
    if options.backend == mqldb::Backend::MmdbPrototype {
        assert!(after.bytes_written.unwrap() > before.bytes_written.unwrap());
        assert!(after.logical_cache_bytes > 0);
        assert!(after.memtable_bytes > 0);
    }
    drop(c);
    db.checkpoint()?;
    db.storage_stats()?;
    db.close()?;
    assert_eq!(db.storage_stats().unwrap_err().kind(), ErrorKind::Closed);
    Ok(())
}
