//! MMDB 6.0.5 probe for the mqlite design. Run on Linux with a fresh directory.
//!
//! From the repository root, using stable Rust and Cargo:
//!
//!     probe=$(mktemp -d)
//!     cargo init --quiet --bin --name mqlite-mmdb-probe "$probe"
//!     cp docs/research/mmdb_probe.rs "$probe/src/main.rs"
//!     (cd "$probe" && cargo add mmdb@=6.0.5 && cargo run --locked -- run "$probe/rounds")
//!
//! `write DB` prepares a fresh database, prints READY after acknowledged WalSync
//! writes, then waits to be killed. `read DB` checks the recovered values.
//! `run DIR` performs both in separate processes for ten fresh databases.
//! This exercises application-process termination. The OS page cache survives.

use mmdb::{DB, DbOptions, DurabilityMode, WriteBatch, WriteOptions};
use std::{
    env, fs,
    io::{self, BufRead, BufReader, Write},
    path::Path,
    process::{self, Child, Command, Stdio},
    sync::{Barrier, mpsc},
    thread,
    time::{Duration, Instant},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const DOCTORS: [&[u8]; 2] = [b"doctor:A", b"doctor:B"];
const IDLE_TIMEOUT: Duration = Duration::from_secs(30);

fn write_batch(db: &DB, pairs: &[(&[u8], &[u8])]) -> mmdb::Result<()> {
    let mut batch = WriteBatch::new();
    for &(key, value) in pairs {
        batch.put(key, value);
    }
    let options = WriteOptions::default().with_durability(DurabilityMode::WalSync);
    db.write_with_options(&options, batch)
}

#[derive(Clone, Copy)]
enum Scenario {
    DisjointKeys,
    LostIncrement,
    WriteSkew,
    EmptyRange,
}

fn interleave(db: &DB, scenario: Scenario) {
    let barrier = Barrier::new(2);
    thread::scope(|scope| {
        for writer in 0..2 {
            let barrier = &barrier;
            scope.spawn(move || {
                let snapshot = db.snapshot();
                let (key, value): (&[u8], &[u8]) = match scenario {
                    Scenario::DisjointKeys => {
                        let key: &[u8] = [b"distinct:A", b"distinct:B"][writer];
                        assert!(snapshot.get(key).unwrap().is_none());
                        (key, b"1")
                    }
                    Scenario::LostIncrement => {
                        assert_eq!(
                            snapshot.get(b"counter").unwrap().as_deref(),
                            Some(&b"0"[..])
                        );
                        (b"counter", b"1")
                    }
                    Scenario::WriteSkew => {
                        for doctor in DOCTORS {
                            assert_eq!(snapshot.get(doctor).unwrap().as_deref(), Some(&b"1"[..]));
                        }
                        (DOCTORS[writer], b"0")
                    }
                    Scenario::EmptyRange => {
                        let mut slots = snapshot.iter_with_prefix(b"slot:").unwrap();
                        assert!(slots.step_next().unwrap().is_none());
                        ([b"slot:A", b"slot:B"][writer], b"1")
                    }
                };
                // Both decisions are made before either raw WriteBatch is submitted.
                barrier.wait();
                write_batch(db, &[(key, value)]).unwrap();
            });
        }
    });
}

fn writer(path: &Path) -> Result<()> {
    let db = DB::open(DbOptions::default().with_error_if_exists(true), path)?;
    write_batch(
        &db,
        &[(DOCTORS[0], b"1"), (DOCTORS[1], b"1"), (b"counter", b"0")],
    )?;
    for scenario in [
        Scenario::DisjointKeys,
        Scenario::LostIncrement,
        Scenario::WriteSkew,
        Scenario::EmptyRange,
    ] {
        interleave(&db, scenario);
    }
    let before = db.snapshot();
    write_batch(&db, &[(b"primary:42", b"1"), (b"index:abc:42", b"1")])?;
    let after = db.snapshot();
    for key in [b"primary:42".as_slice(), b"index:abc:42"] {
        assert!(before.get(key)?.is_none());
        assert_eq!(after.get(key)?.as_deref(), Some(&b"1"[..]));
    }
    println!("READY");
    io::stdout().flush()?;
    loop {
        thread::park();
    }
}

fn reader(path: &Path) -> Result<()> {
    let db = DB::open(DbOptions::default().with_create_if_missing(false), path)?;
    let recovered = db.snapshot();
    for key in DOCTORS {
        assert_eq!(recovered.get(key)?.as_deref(), Some(&b"0"[..]));
    }
    for key in [
        b"counter".as_slice(),
        b"distinct:A",
        b"distinct:B",
        b"slot:A",
        b"slot:B",
        b"primary:42",
        b"index:abc:42",
    ] {
        assert_eq!(recovered.get(key)?.as_deref(), Some(&b"1"[..]));
    }
    drop(recovered);
    db.close()?;
    Ok(())
}

fn stop_writer_after_ack(child: &mut Child) -> Result<()> {
    let stdout = child.stdout.take().ok_or("missing writer stdout")?;
    let (sender, receiver) = mpsc::channel();
    thread::spawn(move || {
        let mut line = String::new();
        let read = BufReader::new(stdout).read_line(&mut line);
        let _ = sender.send(read.map(|_| line));
    });
    let ack = receiver.recv_timeout(IDLE_TIMEOUT);
    // Reap the writer even if a panic, hang, or incomplete line prevented READY.
    let _ = child.kill();
    let status = child.wait()?;
    if ack??.trim() != "READY" {
        return Err(format!("writer exited before READY ({status})").into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if status.signal() != Some(9) {
            return Err(format!("expected SIGKILL after READY, got {status}").into());
        }
    }
    Ok(())
}

fn wait_reader(child: &mut Child) -> Result<()> {
    let start = Instant::now();
    loop {
        if let Some(status) = child.try_wait()? {
            return if status.success() {
                Ok(())
            } else {
                Err(format!("reopen failed ({status})").into())
            };
        }
        if start.elapsed() >= IDLE_TIMEOUT {
            let _ = child.kill();
            child.wait()?;
            return Err("timed out reopening database".into());
        }
        thread::sleep(Duration::from_millis(10));
    }
}

fn run(root: &Path) -> Result<()> {
    fs::create_dir(root)?;
    let exe = env::current_exe()?;
    for round in 1..=10 {
        let path = root.join(round.to_string());
        let mut write_proc = Command::new(&exe)
            .arg("write")
            .arg(&path)
            .stdout(Stdio::piped())
            .spawn()?;
        stop_writer_after_ack(&mut write_proc)?;
        let mut read_proc = Command::new(&exe).arg("read").arg(&path).spawn()?;
        wait_reader(&mut read_proc)?;
    }
    println!(
        "10/10 rounds passed: disjoint writes survived, counter=1, doctors on duty=0, slots=2, row and index both present."
    );
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<_> = env::args_os().collect();
    match args.as_slice() {
        [_, mode, path] if mode == "run" => run(Path::new(path)),
        [_, mode, path] if mode == "write" => writer(Path::new(path)),
        [_, mode, path] if mode == "read" => reader(Path::new(path)),
        _ => {
            eprintln!("usage: mqlite-mmdb-probe (run FRESH_DIR | write FRESH_DB | read DB)");
            process::exit(2)
        }
    }
}
