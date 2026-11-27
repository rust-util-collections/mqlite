//! Storage-only diagnostic for independent blind row writes with durable commits.
//! The workload does not read before writing, so it does not benchmark an MMDB SQL transaction layer.

use std::{
    sync::{Arc, Barrier, OnceLock},
    thread,
    time::{Duration, Instant},
};

use mmdb::{DB, DbOptions, DurabilityMode, WriteBatch, WriteOptions};
use redb::{ReadableDatabase, ReadableTable, TableDefinition};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("rows");

fn exercise(
    threads: usize,
    seconds: f64,
    write: impl Fn(usize, &[u8]) -> Result<()> + Sync,
) -> Result<(f64, f64, Vec<u64>)> {
    thread::scope(|scope| -> Result<_> {
        let gate = Arc::new(Barrier::new(threads + 1));
        let start = Arc::new(OnceLock::new());
        let mut handles = Vec::new();
        let write = &write;
        for id in 0..threads {
            let gate = gate.clone();
            let start = start.clone();
            handles.push(scope.spawn(move || -> Result<(u64, Vec<u64>)> {
                let mut payload = vec![b'x'; 256];
                gate.wait();
                let start: Instant = *start.wait();
                let stop = start + Duration::from_secs_f64(seconds);
                let mut count = 0_u64;
                let mut latency = Vec::new();
                while Instant::now() < stop {
                    count += 1;
                    payload[..8].copy_from_slice(&count.to_be_bytes());
                    let began = Instant::now();
                    write(id, &payload)?;
                    latency.push(began.elapsed().as_nanos() as u64);
                }
                Ok((count, latency))
            }));
        }
        let begun = Instant::now();
        start.set(begun).unwrap();
        gate.wait();
        let mut counts = Vec::new();
        let mut latency = Vec::new();
        for handle in handles {
            let (count, samples) = handle.join().expect("writer panicked")?;
            counts.push(count);
            latency.extend(samples);
        }
        let elapsed = begun.elapsed().as_secs_f64();
        latency.sort_unstable();
        let p99 = latency[((latency.len() as f64 * 0.99).ceil() as usize) - 1] as f64 / 1000.0;
        Ok((counts.iter().sum::<u64>() as f64 / elapsed, p99, counts))
    })
}

fn redb(dir: &std::path::Path, count: usize, seconds: f64) -> Result<(f64, f64)> {
    let mut builder = redb::Database::builder();
    builder.set_cache_size(16 * 1024 * 1024);
    let db = builder.create(dir.join("redb"))?;
    let mut init = db.begin_write()?;
    init.set_durability(redb::Durability::Immediate)?;
    {
        init.open_table(TABLE)?;
    }
    init.commit()?;
    let (rate, p99, counts) = exercise(count, seconds, |id, value| {
        let mut tx = db.begin_write()?;
        tx.set_durability(redb::Durability::Immediate)?;
        {
            tx.open_table(TABLE)?
                .insert(id.to_be_bytes().as_slice(), value)?;
        }
        tx.commit()?;
        Ok(())
    })?;
    let read = db.begin_read()?;
    let table = read.open_table(TABLE)?;
    for (id, expected) in counts.iter().enumerate() {
        let value = table.get(id.to_be_bytes().as_slice())?.unwrap();
        assert_eq!(
            u64::from_be_bytes(value.value()[..8].try_into().unwrap()),
            *expected
        );
    }
    drop(table);
    read.close()?;
    db.close()?;
    Ok((rate, p99))
}

fn mmdb(dir: &std::path::Path, count: usize, seconds: f64) -> Result<(f64, f64)> {
    let db = DB::open(DbOptions::default(), dir.join("mmdb"))?;
    let options = WriteOptions::default().with_durability(DurabilityMode::WalSync);
    let (rate, p99, counts) = exercise(count, seconds, |id, value| {
        let mut batch = WriteBatch::new();
        batch.put(&id.to_be_bytes(), value);
        db.write_with_options(&options, batch)?;
        Ok(())
    })?;
    for (id, expected) in counts.iter().enumerate() {
        let value = db.get(&id.to_be_bytes())?.unwrap();
        assert_eq!(
            u64::from_be_bytes(value[..8].try_into().unwrap()),
            *expected
        );
    }
    db.close()?;
    Ok((rate, p99))
}

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let path = std::path::PathBuf::from(args.next().ok_or("expected an existing local directory")?);
    let seconds: f64 = args.next().unwrap_or_else(|| "2".into()).parse()?;
    if !seconds.is_finite() || seconds <= 0.0 {
        return Err("invalid duration".into());
    }
    for count in [1, 4, 16] {
        for round in 0..3 {
            let dir = tempfile::Builder::new()
                .prefix("native-")
                .tempdir_in(&path)?;
            let (redb, mmdb) = if round % 2 == 0 {
                (
                    redb(dir.path(), count, seconds)?,
                    mmdb(dir.path(), count, seconds)?,
                )
            } else {
                let m = mmdb(dir.path(), count, seconds)?;
                (redb(dir.path(), count, seconds)?, m)
            };
            println!("{count},{round},redb,{:.2},{:.2}", redb.0, redb.1);
            println!("{count},{round},mmdb,{:.2},{:.2}", mmdb.0, mmdb.1);
        }
    }
    Ok(())
}
