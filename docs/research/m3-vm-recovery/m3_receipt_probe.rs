//! Deterministic target-side application for the independent recovery receipt verifier.
use std::error::Error;
use std::io::{self, BufRead, Write};
use std::path::Path;

use mqlite::{Database, Mode, ValueRef};
use serde_json::json;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

fn hex(s: &str, width: usize) -> bool {
    s.len() == width
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn serve(path: &Path, run: &str, revision: &str) -> Result<()> {
    if !hex(run, 32) || !hex(revision, 40) {
        return Err("expected 32 lowercase hex digits for run and 40 for revision".into());
    }
    let db = Database::create_new(path, Default::default())?;
    let mut c = db.connect()?;
    c.with_transaction(Mode::ReadWrite, |tx| {
        tx.execute("CREATE TABLE run_info(id INTEGER PRIMARY KEY, run_id TEXT NOT NULL, build_sha TEXT NOT NULL)", &[])?;
        tx.execute("CREATE TABLE task(id INTEGER PRIMARY KEY, state TEXT NOT NULL UNIQUE)", &[])?;
        tx.execute("CREATE TABLE claim(id INTEGER PRIMARY KEY, task_id INTEGER NOT NULL REFERENCES task(id))", &[])?;
        tx.execute("INSERT INTO run_info VALUES (1,$1,$2)", &[ValueRef::Text(run),ValueRef::Text(revision)])?;
        Ok(())
    })?;
    let task = c.prepare("INSERT INTO task VALUES ($1,$2)")?;
    let claim = c.prepare("INSERT INTO claim VALUES ($1,$2)")?;
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "ready {run}")?;
    stdout.flush()?;
    let mut lines = io::stdin().lock().lines();
    while let Some(input) = lines.next() {
        let input = input?;
        let parts: Vec<_> = input.split_ascii_whitespace().collect();
        if parts.len() != 3
            || !matches!(parts[0], "write" | "prepare" | "withhold")
            || parts[1] != run
        {
            return Err("expected write, prepare or withhold followed by RUN ID".into());
        }
        let id: i32 = parts[2].parse()?;
        if !(1..=i32::MAX / 2).contains(&id) || id.to_string() != parts[2] {
            return Err("invalid request ID".into());
        }
        let state = format!("task-{run}-{id}");
        let task_id = 2 * id;
        // On a storage error the transport closes. The controller treats a missing reply as unknown.
        let mut tx = c.transaction(Mode::ReadWrite)?;
        tx.execute(&task, &[ValueRef::Integer(task_id), ValueRef::Text(&state)])?;
        tx.execute(
            &claim,
            &[ValueRef::Integer(task_id + 1), ValueRef::Integer(task_id)],
        )?;
        if parts[0] == "prepare" {
            // This marker is test control, never a client commit receipt.
            writeln!(stdout, "prepared {run} {id}")?;
            stdout.flush()?;
            let Some(next) = lines.next() else {
                tx.rollback()?;
                break;
            };
            let next = next?;
            if next == format!("rollback {run} {id}") {
                tx.rollback()?;
                writeln!(stdout, "rejected {run} {id}")?;
                stdout.flush()?;
                continue;
            }
            if next != format!("commit {run} {id}") {
                return Err("expected commit or rollback for the prepared RUN ID".into());
            }
        }
        tx.commit()?;
        let reply = if parts[0] == "withhold" {
            "reply-withheld"
        } else {
            "confirmed"
        };
        writeln!(stdout, "{reply} {run} {id}")?;
        stdout.flush()?;
    }
    drop(c);
    db.close()?;
    Ok(())
}

fn export(path: &Path) -> Result<()> {
    // Open an isolated recovered directory, with no other writer.
    let db = Database::open(path, Default::default())?;
    let integrity = db.check_integrity()?;
    let mut c = db.connect()?;
    let mut tx = c.transaction(Mode::ReadOnly)?;
    let marker = tx
        .query_optional("SELECT run_id,build_sha FROM run_info WHERE id=1", &[])?
        .ok_or("missing marker")?;
    let (Some(ValueRef::Text(run)), Some(ValueRef::Text(revision))) =
        (marker.get(0), marker.get(1))
    else {
        return Err("malformed run marker".into());
    };
    let mut out = io::BufWriter::new(io::stdout().lock());
    writeln!(
        out,
        "{}",
        json!({"kind":"snapshot","version":1,"run":run,"revision":revision,
        "tables":integrity.tables,"rows":integrity.rows,"indexes":integrity.index_entries,"unique":integrity.unique_entries})
    )?;
    {
        let mut rows = tx.query("SELECT id,state FROM task ORDER BY id", &[])?;
        while let Some(row) = rows.next_row()? {
            let (Some(ValueRef::Integer(key)), Some(ValueRef::Text(state))) =
                (row.get(0), row.get(1))
            else {
                return Err("malformed task row".into());
            };
            writeln!(out, "{}", json!({"kind":"task","key":key,"state":state}))?;
        }
    }
    {
        let mut rows = tx.query("SELECT id,task_id FROM claim ORDER BY id", &[])?;
        while let Some(row) = rows.next_row()? {
            let (Some(ValueRef::Integer(key)), Some(ValueRef::Integer(task))) =
                (row.get(0), row.get(1))
            else {
                return Err("malformed claim row".into());
            };
            writeln!(out, "{}", json!({"kind":"claim","key":key,"task":task}))?;
        }
    }
    tx.commit()?;
    drop(c);
    db.close()?;
    writeln!(out, "{}", json!({"kind":"end"}))?;
    out.flush()?;
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [mode, path, run, revision] if mode == "serve" => serve(Path::new(path), run, revision),
        [mode, path] if mode == "export" => export(Path::new(path)),
        _ => Err(
            "usage: m3_receipt_probe serve FRESH_DIR RUN_ID REVISION | export RECOVERED_DIR".into(),
        ),
    }
}
