//! End-to-end statement, parameter and row contracts.

use mqldb::{Database, Value, ValueRef};

#[test]
#[ignore = "M1: implement prepared SQL, storage and row decoding"]
fn prepared_lookup_distinguishes_null_from_no_row() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let db = Database::create_new(&dir.path().join("tasks.mqldb"), Default::default())?;
    let mut conn = db.connect()?;
    conn.execute(
        "CREATE TABLE task (id INTEGER PRIMARY KEY, title TEXT)",
        &[],
    )?;
    conn.execute(
        "INSERT INTO task (id, title) VALUES ($1, $2)",
        &[ValueRef::Integer(1), ValueRef::Null],
    )?;

    let lookup = conn.prepare("SELECT title FROM task WHERE id = $1")?;
    let row = conn
        .query_optional(&lookup, &[ValueRef::Integer(1)])?
        .expect("row exists");
    assert_eq!(row.values(), &[Value::Null]);
    assert!(
        conn.query_optional(&lookup, &[ValueRef::Integer(2)])?
            .is_none()
    );
    Ok(())
}
