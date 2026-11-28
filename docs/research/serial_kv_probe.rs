//! Single-writer storage timing for mqlite on a local filesystem.
//!
//! Each fresh database starts with 32 eight-byte keys and eight-byte counters.
//! One thread reads a counter, adds one and commits immediately. It cycles
//! through the keys for 64 warm-up and 512 timed transactions. Validation checks
//! all 32 counters outside the timed interval. Output columns are successful
//! transactions/second, per-transaction p50 in microseconds, and p99 in microseconds.
//! The p50 uses the upper middle sample; p99 uses the nearest-rank sample.
//!
//! From the repository root (Rust edition 2024):
//!
//!     probe=$(mktemp -d)
//!     cargo init --quiet --bin --edition 2024 --name serial-kv-probe "$probe"
//!     cp docs/research/serial_kv_probe.rs "$probe/src/main.rs"
//!     (cd "$probe" && cargo add redb@=5.0.0 mmdb@=6.0.5 && cargo build --release --locked --target-dir "$probe/target")
//!     for round in 1 2 3 4 5 6; do
//!       if [ $((round % 2)) -eq 1 ]; then first=redb; second=mmdb; else first=mmdb; second=redb; fi
//!       for engine in "$first" "$second"; do
//!         printf 'round %s %s ' "$round" "$engine"
//!         "$probe/target/release/serial-kv-probe" "$engine" "$probe/db-$round-$engine"
//!       done
//!     done
//!
//! Use fresh paths on the same filesystem. This experiment excludes SQL execution,
//! concurrent writers, conflict validation and long-running compaction.

use mmdb::{DB, DbOptions, DurabilityMode, WriteBatch, WriteOptions};
use redb::{Database, Durability, ReadableDatabase, ReadableTable, TableDefinition};
use std::{env, error::Error, path::Path, time::Instant};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("rows");
const KEY_COUNT: usize = 32;
const WARMUP: usize = 64;
const MEASURED: usize = 512;
const EXPECTED: u64 = ((WARMUP + MEASURED) / KEY_COUNT) as u64;

fn measure(
    update: &mut dyn FnMut(usize) -> Result<()>,
    verify: &dyn Fn() -> Result<()>,
) -> Result<()> {
    for i in 0..WARMUP {
        update(i)?;
    }
    let start = Instant::now();
    let mut samples = Vec::with_capacity(MEASURED);
    for i in WARMUP..WARMUP + MEASURED {
        let before = Instant::now();
        update(i)?;
        samples.push(before.elapsed().as_micros());
    }
    let total = start.elapsed();
    verify()?;
    samples.sort_unstable();
    let p50 = samples[MEASURED / 2];
    let p99 = samples[(MEASURED * 99).div_ceil(100) - 1];
    println!("{:.0} {p50} {p99}", MEASURED as f64 / total.as_secs_f64());
    Ok(())
}

fn run_redb(path: &Path) -> Result<()> {
    let db = Database::create(path)?;
    let mut init = db.begin_write()?;
    init.set_durability(Durability::Immediate)?;
    {
        let mut table = init.open_table(TABLE)?;
        for i in 0..KEY_COUNT as u64 {
            table.insert(i.to_be_bytes().as_slice(), 0u64.to_be_bytes().as_slice())?;
        }
    }
    init.commit()?;
    measure(
        &mut |i| {
            let key = ((i % KEY_COUNT) as u64).to_be_bytes();
            let mut tx = db.begin_write()?;
            tx.set_durability(Durability::Immediate)?;
            {
                let mut table = tx.open_table(TABLE)?;
                let old =
                    u64::from_be_bytes(table.get(key.as_slice())?.unwrap().value().try_into()?);
                table.insert(key.as_slice(), (old + 1).to_be_bytes().as_slice())?;
            }
            tx.commit()?;
            Ok(())
        },
        &|| {
            let tx = db.begin_read()?;
            let table = tx.open_table(TABLE)?;
            for i in 0..KEY_COUNT as u64 {
                let value = table.get(i.to_be_bytes().as_slice())?.unwrap();
                assert_eq!(value.value(), &EXPECTED.to_be_bytes());
            }
            Ok(())
        },
    )?;
    db.close()?;
    Ok(())
}

fn run_mmdb(path: &Path) -> Result<()> {
    let db = DB::open(DbOptions::default(), path)?;
    let sync = WriteOptions::default().with_durability(DurabilityMode::WalSync);
    let mut init = WriteBatch::new();
    for i in 0..KEY_COUNT as u64 {
        init.put(&i.to_be_bytes(), &0u64.to_be_bytes());
    }
    db.write_with_options(&sync, init)?;
    measure(
        &mut |i| {
            let key = ((i % KEY_COUNT) as u64).to_be_bytes();
            let snapshot = db.snapshot();
            let old = u64::from_be_bytes(snapshot.get(&key)?.unwrap().as_slice().try_into()?);
            let mut batch = WriteBatch::new();
            batch.put(&key, &(old + 1).to_be_bytes());
            db.write_with_options(&sync, batch)?;
            Ok(())
        },
        &|| {
            for i in 0..KEY_COUNT as u64 {
                assert_eq!(db.get(&i.to_be_bytes())?.unwrap(), EXPECTED.to_be_bytes());
            }
            Ok(())
        },
    )?;
    db.close()?;
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<_> = env::args_os().collect();
    let [_, engine, path] = args.as_slice() else {
        return Err("usage: serial-kv-probe {redb|mmdb} FRESH_PATH".into());
    };
    let path = Path::new(path);
    if path.exists() {
        return Err("the database path must be new".into());
    }
    if engine == "redb" {
        run_redb(path)
    } else if engine == "mmdb" {
        run_mmdb(path)
    } else {
        Err("expected engine redb or mmdb".into())
    }
}
