//! Measure MMDB reopen and relational integrity inside the recovered guest.
use mqlite::{Database, ValueRef};
use serde_json::json;
use std::{env, error::Error, path::Path, time::Instant};
fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = env::args().collect();
    let [_, path, run, revision] = &args[..] else {
        return Err("expected directory, run and revision".into());
    };
    let began = Instant::now();
    let db = Database::open(Path::new(path), Default::default())?;
    let opened = Instant::now();
    let integrity = db.check_integrity()?;
    let verified = Instant::now();
    let mut c = db.connect()?;
    let marker = c
        .query_optional("SELECT run_id,build_sha FROM run_info WHERE id=1", &[])?
        .ok_or("missing run marker")?;
    if marker.get(0) != Some(ValueRef::Text(run)) || marker.get(1) != Some(ValueRef::Text(revision))
    {
        return Err("recovered image identity mismatch".into());
    }
    drop(c);
    db.close()?;
    println!(
        "{}",
        json!({"kind":"timing","run":run,"revision":revision,"tables":integrity.tables,
        "rows":integrity.rows,"indexes":integrity.index_entries,"unique":integrity.unique_entries,
        "open_ns":opened.duration_since(began).as_nanos() as u64,
        "integrity_ns":verified.duration_since(opened).as_nanos() as u64})
    );
    Ok(())
}
