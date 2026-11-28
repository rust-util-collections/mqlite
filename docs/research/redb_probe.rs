//! redb 5.0.0 probe for the mqlite design. Run on Linux in a fresh directory.
//!
//!     probe=$(mktemp -d)
//!     cargo init --quiet --bin --name mqlite-redb-probe "$probe"
//!     cp docs/research/redb_probe.rs "$probe/src/main.rs"
//!     (cd "$probe" && cargo add redb@=5.0.0 && cargo run --locked -- "$probe/rounds")
//!
//! Each round creates a database, runs competing transactions, kills its own
//! writer process after an acknowledged commit, then reopens the file.

use redb::{
    Database, Durability, ReadableDatabase, ReadableTable, SavepointError, TableDefinition,
    TransactionError,
};
use std::{
    env, fs,
    io::{BufRead, BufReader, Write},
    os::unix::process::ExitStatusExt,
    path::Path,
    process::{Command, Stdio},
    sync::{Barrier, mpsc},
    thread,
    time::Duration,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const ROWS: TableDefinition<u64, u64> = TableDefinition::new("rows");
const INDEX: TableDefinition<u64, u64> = TableDefinition::new("index");
const COUNTER: u64 = 10;
const DOCTORS: [u64; 2] = [20, 21];
const SLOT: u64 = 100;

fn disjoint_writers(db: &Database) -> Result<()> {
    let first = db.begin_write()?;
    first.open_table(ROWS)?.insert(1, 1)?;
    let old = db.begin_read()?;
    assert!(old.open_table(ROWS)?.get(1)?.is_none());

    thread::scope(|scope| -> Result<()> {
        let (reported, observed) = mpsc::sync_channel(0);
        let second = scope.spawn(move || -> Result<()> {
            assert!(matches!(
                db.try_begin_write(),
                Err(TransactionError::WouldBlock)
            ));
            reported.send(())?;
            let second = db.begin_write()?;
            second.open_table(ROWS)?.insert(2, 1)?;
            second.commit()?;
            Ok(())
        });
        observed.recv()?;
        first.commit()?;
        second.join().expect("second writer panicked")
    })?;
    let latest = db.begin_read()?;
    for key in [1, 2] {
        assert!(old.open_table(ROWS)?.get(key)?.is_none());
        assert_eq!(latest.open_table(ROWS)?.get(key)?.unwrap().value(), 1);
    }
    Ok(())
}

fn concurrent_decisions(db: &Database) -> Result<()> {
    let start = Barrier::new(2);
    thread::scope(|scope| -> Result<()> {
        let mut workers = Vec::new();
        for (i, doctor) in DOCTORS.into_iter().enumerate() {
            let start = &start;
            workers.push(scope.spawn(move || -> Result<()> {
                start.wait();
                let tx = db.begin_write()?;
                {
                    let mut rows = tx.open_table(ROWS)?;
                    let count = rows.get(COUNTER)?.unwrap().value();
                    rows.insert(COUNTER, count + 1)?;
                    if rows.get(DOCTORS[0])?.unwrap().value() == 1
                        && rows.get(DOCTORS[1])?.unwrap().value() == 1
                    {
                        rows.insert(doctor, 0)?;
                    }
                    if rows.range(SLOT..SLOT + 2)?.next().transpose()?.is_none() {
                        rows.insert(SLOT + i as u64, 1)?;
                    }
                }
                tx.commit()?;
                Ok(())
            }));
        }
        for worker in workers {
            worker.join().expect("transaction worker panicked")?;
        }
        Ok(())
    })
}

fn write(path: &Path) -> Result<()> {
    fs::File::create_new(path)?;
    let db = Database::create(path)?;
    let init = db.begin_write()?;
    for key in DOCTORS {
        init.open_table(ROWS)?.insert(key, 1)?;
    }
    init.open_table(ROWS)?.insert(COUNTER, 0)?;
    init.commit()?;

    disjoint_writers(&db)?;
    concurrent_decisions(&db)?;

    let mut tx = db.begin_write()?;
    let clean = tx.ephemeral_savepoint()?;
    drop(tx.open_table(ROWS)?);
    assert!(matches!(
        tx.ephemeral_savepoint(),
        Err(SavepointError::InvalidSavepoint)
    ));
    assert!(matches!(
        tx.persistent_savepoint(),
        Err(SavepointError::InvalidSavepoint)
    ));
    tx.open_table(ROWS)?.insert(90, 1)?;
    assert_eq!(tx.open_table(ROWS)?.get(90)?.unwrap().value(), 1);
    tx.restore_savepoint(&clean)?;
    assert!(tx.open_table(ROWS)?.get(90)?.is_none());
    tx.abort()?;

    let mut durable = db.begin_write()?;
    durable.set_durability(Durability::Immediate)?;
    durable.open_table(ROWS)?.insert(42, 7)?;
    durable.open_table(INDEX)?.insert(7, 42)?;
    durable.commit()?;

    let unfinished = db.begin_write()?;
    unfinished.open_table(ROWS)?.insert(43, 8)?;
    unfinished.open_table(INDEX)?.insert(8, 43)?;
    println!("READY");
    std::io::stdout().flush()?;
    loop {
        thread::park();
    }
}

fn check_recovered(path: &Path) -> Result<()> {
    let db = Database::open(path)?;
    let view = db.begin_read()?;
    let rows = view.open_table(ROWS)?;
    let index = view.open_table(INDEX)?;
    assert_eq!(rows.get(COUNTER)?.unwrap().value(), 2);
    let doctors = rows.get(DOCTORS[0])?.unwrap().value() + rows.get(DOCTORS[1])?.unwrap().value();
    assert_eq!(doctors, 1);
    let mut slots = rows.range(SLOT..SLOT + 2)?;
    assert!(slots.next().transpose()?.is_some());
    assert!(slots.next().transpose()?.is_none());
    assert_eq!(rows.get(42)?.unwrap().value(), 7);
    assert_eq!(index.get(7)?.unwrap().value(), 42);
    assert!(rows.get(43)?.is_none() && index.get(8)?.is_none());
    Ok(())
}

fn round(path: &Path) -> Result<()> {
    let mut child = Command::new(env::current_exe()?)
        .arg("write")
        .arg(path)
        .stdout(Stdio::piped())
        .spawn()?;
    let pipe = child.stdout.take().unwrap();
    let (send, recv) = mpsc::channel();
    thread::spawn(move || {
        let _ = send.send(BufReader::new(pipe).lines().next().transpose());
    });
    let ready = recv.recv_timeout(Duration::from_secs(30));
    let _ = child.kill();
    let status = child.wait()?;
    assert_eq!(ready??.as_deref(), Some("READY"));
    assert_eq!(status.signal(), Some(9));
    check_recovered(path)
}

fn main() -> Result<()> {
    let args: Vec<_> = env::args_os().skip(1).collect();
    match args.as_slice() {
        [mode, file] if mode == "write" => write(Path::new(file)),
        [dir] => {
            let dir = Path::new(dir);
            fs::create_dir(dir)?;
            for n in 1..=10 {
                round(&dir.join(format!("{n}.redb")))?;
            }
            println!(
                "10/10 rounds passed: second writer blocked; counter=2, doctors=1, slots=1; clean savepoint restored; after SIGKILL committed row and index present, unfinished pair absent."
            );
            Ok(())
        }
        _ => Err("usage: mqlite-redb-probe FRESH_DIRECTORY".into()),
    }
}
