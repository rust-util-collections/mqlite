//! Local redb 5.0.0 test for explicit transaction batching with four writers.
//! Run on a local filesystem. The single argument must be a fresh directory.
//!
//!     probe=$(mktemp -d)
//!     cargo init --quiet --bin --edition 2024 --name redb-batch-probe "$probe"
//!     cp docs/research/redb_batch_probe.rs "$probe/src/main.rs"
//!     (cd "$probe" && cargo add redb@=5.0.0 && cargo run --release --locked -- "$probe/runs")
//!
//! Each round writes 1,024 unique rows plus corresponding index entries.
//! Timings exclude setup and verification. A transaction holds all its changes
//! until its Immediate commit. The program measures native storage, not SQL.

use redb::{
    Database, Durability, ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition,
};
use std::error::Error;
use std::fs;
use std::path::Path;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Instant;

const ROWS: TableDefinition<u64, u64> = TableDefinition::new("rows");
const INDEX: TableDefinition<u64, u64> = TableDefinition::new("index");
const WRITERS: u64 = 4;
const PER_WRITER: u64 = 256;
type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

fn trial(path: &Path, batch: u64) -> Result<(f64, usize)> {
    let db = Arc::new(Database::create(path)?);
    let init = db.begin_write()?;
    init.open_table(ROWS)?;
    init.open_table(INDEX)?;
    init.commit()?;
    let ready = Arc::new(Barrier::new(WRITERS as usize + 1));
    let go = Arc::new(Barrier::new(WRITERS as usize + 1));
    let mut workers = Vec::new();
    for writer in 0..WRITERS {
        let db = Arc::clone(&db);
        let ready = Arc::clone(&ready);
        let go = Arc::clone(&go);
        workers.push(thread::spawn(move || -> Result<usize> {
            ready.wait();
            go.wait();
            let mut commits = 0;
            for first in (0..PER_WRITER).step_by(batch as usize) {
                let mut tx = db.begin_write()?;
                tx.set_durability(Durability::Immediate)?;
                {
                    let mut rows = tx.open_table(ROWS)?;
                    let mut index = tx.open_table(INDEX)?;
                    for n in first..(first + batch).min(PER_WRITER) {
                        let id = writer * PER_WRITER + n;
                        let value = WRITERS * PER_WRITER - id;
                        rows.insert(id, value)?;
                        index.insert(value, id)?;
                    }
                }
                tx.commit()?;
                commits += 1;
            }
            Ok(commits)
        }));
    }
    ready.wait();
    let start = Instant::now();
    go.wait();
    let mut commits = 0;
    for worker in workers {
        commits += worker.join().expect("writer panicked")?;
    }
    let seconds = start.elapsed().as_secs_f64();
    let n = WRITERS * PER_WRITER;
    let read = db.begin_read()?;
    let rows = read.open_table(ROWS)?;
    let index = read.open_table(INDEX)?;
    assert_eq!(rows.len()?, n);
    assert_eq!(index.len()?, n);
    for id in 0..n {
        let value = rows.get(id)?.expect("missing row").value();
        assert_eq!(value, n - id);
        assert_eq!(index.get(value)?.expect("missing index entry").value(), id);
    }
    assert_eq!(commits as u64, WRITERS * PER_WRITER.div_ceil(batch));
    Ok((n as f64 / seconds, commits))
}

fn main() -> Result<()> {
    let root = std::env::args_os()
        .nth(1)
        .ok_or("expected FRESH_DIRECTORY")?;
    let root = Path::new(&root);
    fs::create_dir(root)?;
    println!("round,batch,confirmed_rows_per_second,commits");
    for round in 1..=5 {
        let order = if round % 2 == 1 { [1, 16] } else { [16, 1] };
        for batch in order {
            let path = root.join(format!("round-{round}-batch-{batch}.redb"));
            let (rate, commits) = trial(&path, batch)?;
            println!("{round},{batch},{rate:.1},{commits}");
        }
    }
    Ok(())
}
