//! Native MMDB SST point-read diagnosis with equal memory and durable inputs.

use mmdb::{DB, DbOptions, DurabilityMode, WriteBatch, WriteOptions};
use std::{
    fs,
    io::Read,
    path::Path,
    sync::{
        Barrier, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Clone, Copy, Debug)]
enum Fill {
    Always,
    Repeated,
    Never,
}

fn next(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e3779b97f4a7c15);
    let mut n = *state;
    n = (n ^ (n >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    n = (n ^ (n >> 27)).wrapping_mul(0x94d049bb133111eb);
    n ^ (n >> 31)
}

fn row_key(id: u32) -> [u8; 14] {
    let mut key = [0; 14];
    key[0] = 2;
    key[8] = 1;
    key[10..].copy_from_slice(&(id ^ 0x8000_0000).to_be_bytes());
    key
}

fn index_key(id: u32) -> [u8; 19] {
    let mut key = [0; 19];
    key[0] = 3;
    key[8] = 2;
    key[10..14].copy_from_slice(&((id / 64) ^ 0x8000_0000).to_be_bytes());
    key[15..].copy_from_slice(&(id ^ 0x8000_0000).to_be_bytes());
    key
}

fn options(block: usize, restart: usize, create: bool) -> DbOptions {
    let mut options = DbOptions::default();
    options.create_if_missing = create;
    options.error_if_exists = create;
    options.write_buffer_size = 4 * 1024 * 1024;
    options.max_immutable_memtables = 2;
    options.block_cache_capacity = 4 * 1024 * 1024;
    options.prefix_len = 1;
    options.block_size = block;
    options.block_restart_interval = restart;
    options
}

fn seed(path: &Path, rows: u32, block: usize, restart: usize) -> Result<u64> {
    let db = DB::open(options(block, restart, true), path)?;
    let write = WriteOptions::default().with_durability(DurabilityMode::WalSync);
    let mut rng = 20261127;
    for begin in (1..=rows).step_by(1024) {
        let mut batch = WriteBatch::new();
        for id in begin..=rows.min(begin + 1023) {
            let mut payload = [0u8; 280];
            payload[..4].copy_from_slice(&id.to_be_bytes());
            for chunk in payload[4..].chunks_mut(8) {
                chunk.copy_from_slice(&next(&mut rng).to_le_bytes()[..chunk.len()]);
            }
            batch.put(&row_key(id), &payload);
            batch.put(&index_key(id), &[]);
        }
        db.write_with_options(&write, batch)?;
    }
    db.flush()?;
    db.close()?;
    let mut bytes = 0u64;
    let mut buffer = vec![0; 1024 * 1024];
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        if entry.file_type()?.is_file() {
            let mut file = fs::File::open(entry.path())?;
            bytes += file.metadata()?.len();
            while file.read(&mut buffer)? != 0 {}
        }
    }
    Ok(bytes)
}

fn measure(
    path: &Path,
    block: usize,
    restart: usize,
    active: u32,
    workers: usize,
    seconds: f64,
    fill: Fill,
) -> Result<(f64, u64)> {
    let db = DB::open(options(block, restart, false), path)?;
    let snapshot = db.arc_snapshot();
    let warm = Barrier::new(workers + 1);
    let ready = Barrier::new(workers + 1);
    let began = OnceLock::new();
    let seen: Vec<_> = (0..8192).map(|_| AtomicU64::new(0)).collect();
    let (count, elapsed, mut latencies) = thread::scope(|scope| -> Result<_> {
        let mut handles = Vec::new();
        for id in 0..workers {
            let snapshot = &snapshot;
            let db = &db;
            let seen = &seen;
            let warm = &warm;
            let ready = &ready;
            let began = &began;
            handles.push(scope.spawn(move || -> Result<_> {
                let mut rng = 20261127u64.wrapping_add(id as u64);
                let fill_options = snapshot.read_options();
                let no_fill_options = snapshot.read_options().with_fill_cache(false);
                let mut lookup = || -> Result<()> {
                    let id = (next(&mut rng) % u64::from(active)) as u32 + 1;
                    let fill_cache = match fill {
                        Fill::Always => true,
                        Fill::Never => false,
                        Fill::Repeated => {
                            let mut hash_seed = u64::from(id);
                            let hash = next(&mut hash_seed) | 1;
                            seen[(hash >> 1) as usize % seen.len()].swap(hash, Ordering::Relaxed)
                                == hash
                        }
                    };
                    let read_options = if fill_cache {
                        &fill_options
                    } else {
                        &no_fill_options
                    };
                    let pin = db
                        .get_pinned_with_options(read_options, &row_key(id))?
                        .ok_or("seed row missing")?;
                    if pin.len() != 280 || pin[..4] != id.to_be_bytes() {
                        return Err("wrong seed value".into());
                    }
                    std::hint::black_box(pin.as_ref());
                    Ok(())
                };
                warm.wait();
                let warm_end = Instant::now() + Duration::from_millis(500);
                let warmed = (|| -> Result<()> {
                    while Instant::now() < warm_end {
                        lookup()?;
                    }
                    Ok(())
                })();
                ready.wait();
                warmed?;
                let start = *began.wait();
                let end = start + Duration::from_secs_f64(seconds);
                let mut count = 0_u64;
                let mut samples = Vec::new();
                while Instant::now() < end {
                    if count.is_multiple_of(16) {
                        let before = Instant::now();
                        lookup()?;
                        samples.push(before.elapsed().as_nanos() as u64);
                    } else {
                        lookup()?;
                    }
                    count += 1;
                }
                Ok((count, Instant::now(), samples))
            }));
        }
        warm.wait();
        ready.wait();
        let start = Instant::now();
        began.set(start).unwrap();
        let mut finished = start;
        let mut count = 0u64;
        let mut samples = Vec::new();
        for handle in handles {
            let (n, end, latency) = handle.join().map_err(|_| "reader panicked")??;
            count += n;
            finished = finished.max(end);
            samples.extend(latency);
        }
        Ok((
            count,
            finished.saturating_duration_since(start).as_secs_f64(),
            samples,
        ))
    })?;
    drop(snapshot);
    db.close()?;
    latencies.sort_unstable();
    if latencies.is_empty() {
        return Err("no point-read observations".into());
    }
    let rank = (latencies.len() as f64 * 0.99).ceil() as usize;
    Ok((count as f64 / elapsed, latencies[rank - 1]))
}

fn main() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    let scratch = std::path::PathBuf::from(args.next().ok_or("expected local scratch directory")?);
    let rows: u32 = args
        .next()
        .map(|value| value.to_string_lossy().parse())
        .transpose()?
        .unwrap_or(1_000_000);
    let seconds: f64 = args
        .next()
        .map(|value| value.to_string_lossy().parse())
        .transpose()?
        .unwrap_or(1.5);
    if rows < 4096 || rows > i32::MAX as u32 || !seconds.is_finite() || seconds <= 0.0 {
        return Err("invalid study parameters".into());
    }
    println!(
        "block_bytes,restart_interval,fill_policy,connections,active_rows,requests_per_s,sampled_p99_ns,file_bytes"
    );
    for (block, restart) in [
        (4096, 16),
        (4096, 4),
        (2048, 4),
        (1024, 4),
        (1024, 1),
        (2048, 1),
        (8192, 4),
    ] {
        let root = tempfile::Builder::new()
            .prefix("mmdb-read-")
            .tempdir_in(&scratch)?;
        let path = root.path().join("db");
        let size = seed(&path, rows, block, restart)?;
        let policies: &[Fill] = if block == 4096 && restart == 16 {
            &[Fill::Always, Fill::Repeated, Fill::Never]
        } else {
            &[Fill::Always, Fill::Repeated]
        };
        for &policy in policies {
            for workers in [1, 4] {
                for active in [4096, rows] {
                    let (rate, p99) =
                        measure(&path, block, restart, active, workers, seconds, policy)?;
                    println!(
                        "{block},{restart},{policy:?},{workers},{active},{rate:.2},{p99},{size}"
                    );
                }
            }
        }
    }
    Ok(())
}
