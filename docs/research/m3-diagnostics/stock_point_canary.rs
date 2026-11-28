//! Private operator diagnostic, separate from the release scorer.
use sha2::{Digest, Sha256};
use std::fs;
use std::io::Error as IoError;
use std::io::Read;
use std::path::Path;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use mqlite::{Database, DatabaseOptions, Mode, ValueRef};
type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const ROWS: u64 = 1_000_000;
const HOT: u64 = 4096;
const PAYLOAD: usize = 256;
const CACHE: usize = 16 << 20;
const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

fn next(n: &mut u64) -> u64 {
    *n = n.wrapping_add(0x9e3779b97f4a7c15);
    let mut z = *n;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
    z ^ (z >> 31)
}

fn payload(seed: u64, id: i32) -> [u8; PAYLOAD] {
    let mut a = [0u8; PAYLOAD];
    let mut n = seed ^ (id as u64).wrapping_mul(0x9e3779b97f4a7c15);
    for chunk in a.chunks_mut(10) {
        let mut b = next(&mut n);
        for byte in chunk {
            *byte = ALPHABET[(b & 63) as usize];
            b >>= 6;
        }
    }
    a
}

fn options() -> DatabaseOptions {
    let mut o = DatabaseOptions::default();
    o.cache_size = CACHE;
    o
}

// Read the executable inode, including when the original build output was replaced.
fn attest(db: &Database, expected_hash: &str, expected_layout: &str) -> Result<()> {
    let actual = db
        .diagnostic_stock_layout()?
        .map(|n| n.to_string())
        .join(",");
    let mut executable = fs::File::open("/proc/self/exe")?;
    let mut digest = Sha256::new();
    let mut buf = [0; 65536];
    loop {
        let len = executable.read(&mut buf)?;
        if len == 0 {
            break;
        }
        digest.update(&buf[..len]);
    }
    let sha = format!("{:x}", digest.finalize());
    if sha != expected_hash || actual != expected_layout {
        return Err(IoError::other(format!(
            "layout identity mismatch: executable={sha} layout={actual}"
        ))
        .into());
    }
    println!("PROOF {sha} {actual}");
    Ok(())
}

fn seed(dir: &Path, seed: u64, hash: &str, layout: &str) -> Result<()> {
    let db = Database::create_new(dir, options())?;
    attest(&db, hash, layout)?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE task(id INTEGER PRIMARY KEY,bucket INTEGER NOT NULL,value INTEGER NOT NULL,payload TEXT NOT NULL)",&[])?;
    c.execute("CREATE INDEX task_bucket ON task(bucket)", &[])?;
    c.execute("CREATE TABLE ledger(id BIGINT PRIMARY KEY,source_id INTEGER NOT NULL,destination_id INTEGER NOT NULL)",&[])?;
    let insert = c.prepare("INSERT INTO task VALUES ($1,$2,$3,$4)")?;
    for first in (0..ROWS).step_by(1024) {
        c.with_transaction(Mode::ReadWrite, |tx| {
            for ordinal in first..(first + 1024).min(ROWS) {
                let id = ((ordinal + 1) * 2) as i32;
                let p = payload(seed, id);
                assert_eq!(
                    tx.execute(
                        &insert,
                        &[
                            ValueRef::Integer(id),
                            ValueRef::Integer((ordinal / 64) as i32),
                            ValueRef::Integer(100000),
                            ValueRef::Text(std::str::from_utf8(&p).unwrap())
                        ]
                    )?,
                    1
                );
            }
            Ok(())
        })?;
    }
    drop(c);
    db.checkpoint()?;
    db.close()?;
    Ok(())
}

fn prewarm(p: &Path, buffer: &mut [u8]) -> Result<()> {
    if p.is_dir() {
        for e in fs::read_dir(p)? {
            prewarm(&e?.path(), buffer)?;
        }
    } else if p.is_file() {
        let mut f = fs::File::open(p)?;
        while f.read(buffer)? != 0 {}
    }
    Ok(())
}

struct Observation {
    warm_count: u64,
    count: u64,
    // One-in-16 sampled timings. This measures service cost, not the open-loop release tail.
    samples: Vec<u64>,
    elapsed: Duration,
}

fn measure(
    p: &Path,
    seed: u64,
    case: &str,
    connections: usize,
    warm_secs: u64,
    measured_secs: u64,
    round: u64,
    proof: (&str, &str),
) -> Result<()> {
    if !matches!(
        case,
        "large-hit" | "resident-hit" | "large-miss" | "resident-range" | "large-range"
    ) {
        return Err(IoError::other("invalid canary case").into());
    }
    prewarm(p, &mut vec![0; 1 << 20])?;
    let db = Database::open(p, options())?;
    attest(&db, proof.0, proof.1)?;
    let start_stats = db.storage_stats()?;
    let quiescent = |s: &mqlite::StorageStats| {
        !s.compaction_pending && s.immutable_memtables == 0 && s.memtable_bytes == 0
    };
    if !quiescent(&start_stats) {
        return Err(IoError::other("closed seed reopened with pending maintenance").into());
    }
    let gate = Arc::new(Barrier::new(connections));
    let numbers = thread::scope(|scope| -> Result<Vec<Observation>> {
        let mut ts = Vec::new();
        for worker in 0..connections {
            // Allocate and prepare before the barrier to avoid preparation skew.
            let mut conn = db.connect()?;
            let sql = if case.ends_with("range") {
                "SELECT id FROM task WHERE bucket=$1 ORDER BY id LIMIT 20"
            } else {
                "SELECT id,payload FROM task WHERE id=$1"
            };
            let stmt = conn.prepare(sql)?;
            let gate = gate.clone();
            ts.push(scope.spawn(move || -> Result<Observation> {
                let active = if case.starts_with("resident") {
                    HOT
                } else {
                    ROWS
                };
                let worker_seed = (seed
                    ^ round.wrapping_mul(0xd1342543de82ef95)
                    ^ (worker as u64 + 1).wrapping_mul(0x6eed0e9da4d94a4f))
                    | 1;
                let empty = case == "large-miss";
                let range = case.ends_with("range");
                let mut out = Observation {
                    warm_count: 0,
                    count: 0,
                    samples: Vec::new(),
                    elapsed: Duration::ZERO,
                };
                for phase in 0..2 {
                    let mut rng = worker_seed ^ if phase == 0 { 0x98bd2917228fd9ad } else { 0 };
                    gate.wait();
                    let began = Instant::now();
                    let duration =
                        Duration::from_secs(if phase == 0 { warm_secs } else { measured_secs });
                    let mut count = 0u64;
                    while began.elapsed() < duration {
                        let key = next(&mut rng);
                        let id = (((key % active) + 1) * 2) as i32 - i32::from(empty);
                        let bucket = (key % active.div_ceil(64)) as i32;
                        let bound = if range { bucket } else { id };
                        let timed = phase == 1 && (count % 16) == 0;
                        let at = timed.then(Instant::now);
                        let mut it = conn.query(&stmt, &[ValueRef::Integer(bound)])?;
                        if range {
                            let base = bucket as u64 * 64;
                            for i in 0..(ROWS - base).min(20) {
                                let row =
                                    it.next()?.ok_or_else(|| IoError::other("short range"))?;
                                if row.get(0)
                                    != Some(ValueRef::Integer(((base + i + 1) * 2) as i32))
                                {
                                    return Err(IoError::other("incorrect range row").into());
                                }
                            }
                        } else if !empty {
                            let row = it.next()?.ok_or_else(|| IoError::other("missing point"))?;
                            let Some(ValueRef::Text(value)) = row.get(1) else {
                                return Err(IoError::other("bad point type").into());
                            };
                            if row.get(0) != Some(ValueRef::Integer(id))
                                || value.as_bytes() != payload(seed, id)
                            {
                                return Err(IoError::other("incorrect point payload").into());
                            }
                        }
                        if it.next()?.is_some() {
                            return Err(IoError::other("extra row").into());
                        }
                        let stats = it.stats();
                        if range {
                            if stats.row_gets != 0
                                || stats.index_visits != (ROWS - bucket as u64 * 64).min(20)
                            {
                                return Err(IoError::other("unexpected range access path").into());
                            }
                        } else if stats.row_gets != 1 || stats.index_visits != 0 {
                            return Err(IoError::other("unexpected point access path").into());
                        }
                        it.close()?;
                        if let Some(at) = at {
                            out.samples.push(at.elapsed().as_nanos() as u64);
                        }
                        count += 1;
                    }
                    if phase == 1 {
                        out.count = count;
                        out.elapsed = began.elapsed();
                    } else {
                        out.warm_count = count;
                    }
                }
                Ok(out)
            }));
        }
        ts.into_iter()
            .map(|t| t.join().expect("canary thread panicked"))
            .collect()
    })?;
    let end = db.storage_stats()?;
    if !quiescent(&end)
        || start_stats.compaction_bytes_written.is_none()
        || start_stats.compaction_bytes_written != end.compaction_bytes_written
        || start_stats.compactions_completed.is_none()
        || start_stats.compactions_completed != end.compactions_completed
        || start_stats.flushes_completed.is_none()
        || start_stats.flushes_completed != end.flushes_completed
    {
        return Err(IoError::other("native maintenance overlapped the read-only study").into());
    }
    let warm_count: u64 = numbers.iter().map(|o| o.warm_count).sum();
    let count: u64 = numbers.iter().map(|o| o.count).sum();
    let elapsed = numbers.iter().map(|o| o.elapsed).max().unwrap();
    let mut samples: Vec<_> = numbers.into_iter().flat_map(|o| o.samples).collect();
    samples.sort_unstable();
    let percentile = |n: usize| samples[(n * samples.len()).div_ceil(100) - 1];
    let status = std::fs::read_to_string("/proc/self/status")?;
    let hwm = status
        .lines()
        .find(|l| l.starts_with("VmHWM:"))
        .and_then(|l| l.split_whitespace().nth(1))
        .ok_or_else(|| IoError::other("missing process VmHWM"))?;
    let info = std::fs::read_to_string("/proc/self/smaps_rollup")?;
    let pss = info
        .lines()
        .find(|l| l.starts_with("Pss:"))
        .and_then(|l| l.split_whitespace().nth(1))
        .ok_or_else(|| IoError::other("missing process PSS"))?;
    println!(
        "{} {case} {connections} {round} {count} {:.3} {} {} {} {} {} {} {} {warm_count} {hwm} {pss} {}",
        seed,
        count as f64 / elapsed.as_secs_f64(),
        percentile(50),
        percentile(99),
        end.cache_read_hits - start_stats.cache_read_hits,
        end.cache_read_misses - start_stats.cache_read_misses,
        end.native_cache_bytes,
        end.logical_cache_bytes,
        db.file_size()?,
        end.compaction_pending
    );
    db.close()?;
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("probe") if args.len()==4 => {
            let dir = tempfile::tempdir()?;
            let db = Database::create_new(&dir.path().join("probe"), options())?;
            attest(&db,&args[2],&args[3])?;
            db.close()?; Ok(())
        }
        Some("seed") if args.len()==6 => seed(Path::new(&args[2]),args[3].parse()?,&args[4],&args[5]),
        Some("measure") if args.len()==11 => {
            let n=args[5].parse()?;let wu=args[6].parse()?;let timed=args[7].parse()?;
            if !matches!(n,1|2|4) || wu==0 || timed==0 {return Err(IoError::other("invalid workers or timing").into());}
            measure(Path::new(&args[2]),args[3].parse()?,&args[4],n,wu,timed,args[8].parse()?,(&args[9],&args[10]))
        },
        _=>Err(IoError::other("expected probe HASH LAYOUT | seed DIR SEED HASH LAYOUT | measure DIR SEED CASE WORKERS WARM_SECONDS MEASURE_SECONDS ROUND HASH LAYOUT").into())
    }
}
