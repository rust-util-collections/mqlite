//! Create the logical inputs used by the MMDB format fixture.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args_os()
        .nth(1)
        .ok_or("expected a new database path")?;
    let db = mqlite::Database::create_new(std::path::Path::new(&path), Default::default())?;
    let mut connection = db.connect()?;
    for sql in include_str!("../tests/fixtures/v1.sql").split(';') {
        if !sql.trim().is_empty() {
            connection.execute(sql, &[])?;
        }
    }
    drop(connection);
    assert_eq!(db.check_integrity()?.rows, 4);
    db.checkpoint()?;
    db.close()?;
    Ok(())
}
