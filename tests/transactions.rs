//! SQL transaction acceptance cases, enabled when the M1 SQL path exists.

use mqldb::{Database, Mode, ValueRef};

#[test]
#[ignore = "M1: implement explicit SQL transactions and the primary-key read path"]
fn rolled_back_insert_is_invisible_to_another_connection() -> Result<(), Box<dyn std::error::Error>>
{
    let dir = tempfile::tempdir()?;
    let db = Database::create_new(&dir.path().join("tasks.mqldb"), Default::default())?;
    let mut writer = db.connect()?;
    let mut reader = db.connect()?;
    writer.execute("CREATE TABLE task (id INTEGER PRIMARY KEY)", &[])?;

    let mut tx = writer.transaction(Mode::ReadWrite)?;
    tx.execute("INSERT INTO task (id) VALUES ($1)", &[ValueRef::Integer(7)])?;
    let sql = "SELECT id FROM task WHERE id = $1";
    let params = &[ValueRef::Integer(7)];
    assert!(tx.query_optional(sql, params)?.is_some());
    assert!(reader.query_optional(sql, params)?.is_none());
    tx.rollback()?;
    assert!(reader.query_optional(sql, params)?.is_none());
    Ok(())
}
