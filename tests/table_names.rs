use mqlite::{Database, DatabaseOptions, ErrorKind, Mode, Result};

#[test]
fn enumerates_only_tables_in_the_callers_snapshot() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut a = db.connect()?;
    let mut b = db.connect()?;
    assert!(a.table_names()?.is_empty());
    a.execute("CREATE TABLE foreign_only(id INTEGER PRIMARY KEY)", &[])?;
    assert_eq!(a.table_names()?, ["foreign_only"]);
    let mut old = b.transaction(Mode::ReadOnly)?;
    let mut writer = a.transaction(Mode::ReadWrite)?;
    writer.execute("CREATE TABLE \"Case\"(id INTEGER PRIMARY KEY)", &[])?;
    writer.execute("CREATE TABLE _meta(id INTEGER PRIMARY KEY)", &[])?;
    writer.execute("CREATE INDEX idx ON _meta(id)", &[])?;
    assert_eq!(writer.table_names()?, ["Case", "_meta", "foreign_only"]);
    writer.execute("SAVEPOINT editing", &[])?;
    writer.execute("DROP TABLE _meta", &[])?;
    writer.execute("CREATE TABLE temp(id INTEGER PRIMARY KEY)", &[])?;
    assert_eq!(writer.table_names()?, ["Case", "foreign_only", "temp"]);
    writer.execute("ROLLBACK TO editing", &[])?;
    assert_eq!(writer.table_names()?, ["Case", "_meta", "foreign_only"]);
    writer.commit()?;
    assert_eq!(old.table_names()?, ["foreign_only"]);
    old.commit()?;
    assert_eq!(b.table_names()?, ["Case", "_meta", "foreign_only"]);
    assert_eq!(db.stats().active_readers, 0);
    Ok(())
}

#[test]
fn enumeration_charges_names_and_releases_failed_reads() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let db = Database::create_new(&path, Default::default())?;
    db.connect()?.execute(
        format!(
            "CREATE TABLE t(id INTEGER PRIMARY KEY,v TEXT DEFAULT '{}')",
            "x".repeat(2048)
        )
        .as_str(),
        &[],
    )?;
    db.close()?;
    let mut options = DatabaseOptions::default();
    options.statement_memory_limit = size_of::<String>() + 1;
    let db = Database::open(&path, options)?;
    let mut c = db.connect()?;
    assert_eq!(c.table_names()?, ["t"]);
    c.execute("BEGIN", &[])?;
    c.execute("SAVEPOINT s", &[])?;
    c.execute("CREATE TABLE a(id INTEGER PRIMARY KEY)", &[])?;
    assert_eq!(
        c.table_names().unwrap_err().kind(),
        ErrorKind::ResourceLimit
    );
    assert_eq!(c.table_names().unwrap_err().sqlstate(), Some("25P02"));
    c.execute("ROLLBACK TO s", &[])?;
    assert_eq!(c.table_names()?, ["t"]);
    c.execute("COMMIT", &[])?;
    c.execute("CREATE TABLE a(id INTEGER PRIMARY KEY)", &[])?;
    assert_eq!(c.table_names().unwrap_err().sqlstate(), Some("54000"));
    assert_eq!(db.stats().active_readers, 0);
    Ok(())
}

#[test]
fn a_writer_depends_on_enumerated_table_names() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), Default::default())?;
    let mut a = db.connect()?;
    let mut b = db.connect()?;
    a.execute("CREATE TABLE marker(id INTEGER PRIMARY KEY,n INTEGER)", &[])?;
    a.execute("INSERT INTO marker VALUES (1,0)", &[])?;
    let mut first = a.transaction(Mode::ReadWrite)?;
    assert_eq!(first.table_names()?, ["marker"]);
    let mut second = b.transaction(Mode::ReadWrite)?;
    assert!(
        second
            .query_optional("SELECT id FROM marker WHERE n=0", &[])?
            .is_some()
    );
    second.execute("CREATE TABLE added(id INTEGER PRIMARY KEY)", &[])?;
    second.commit()?;
    first.execute("UPDATE marker SET n=1 WHERE id=1", &[])?;
    assert_eq!(first.commit().unwrap_err().sqlstate(), Some("40001"));
    Ok(())
}
