//! Run one local SQL comparison across mqlite, SQLite and Turso.

mod adapter;
mod workload;

use std::{
    fs::{self, File, OpenOptions},
    io::{BufWriter, Read, Write},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use adapter::{Database, Engine, Failure};
use workload::{Family, Manifest, Measurement, Sample, Scenario, Workset};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Serialize)]
struct Environment {
    platform: String,
    kernel: String,
    cpu: String,
    cpu_affinity: String,
    memory_affinity: String,
    memory_total: String,
    filesystem: String,
    rust: String,
    revision: String,
    worktree_state: String,
    build_revision: &'static str,
    build_tree_state: &'static str,
    build_profile: &'static str,
    build_configuration: &'static str,
    binary_sha256: String,
    sqlite: String,
    turso: &'static str,
}

fn runner_executable() -> Result<PathBuf> {
    #[cfg(target_os = "linux")]
    {
        Ok(PathBuf::from("/proc/self/exe"))
    }
    #[cfg(not(target_os = "linux"))]
    {
        Ok(std::env::current_exe()?)
    }
}

fn digest_file(path: &Path) -> Result<String> {
    let mut file = File::open(path)?;
    let mut digest = Sha256::new();
    let mut buffer = [0; 64 * 1024];
    loop {
        let count = file.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        digest.update(&buffer[..count]);
    }
    Ok(hex::encode(digest.finalize()))
}

fn output(program: &str, args: &[&str]) -> String {
    std::process::Command::new(program)
        .args(args)
        .output()
        .ok()
        .filter(|result| result.status.success())
        .map(|result| String::from_utf8_lossy(&result.stdout).trim().to_owned())
        .unwrap_or_else(|| "unavailable".into())
}

fn environment(path: &Path) -> Environment {
    let work = path.to_str().unwrap_or(".");
    let cpu = fs::read_to_string("/proc/cpuinfo")
        .ok()
        .and_then(|text| {
            text.lines()
                .find(|line| line.starts_with("model name"))
                .map(str::to_owned)
        })
        .unwrap_or_else(|| "unavailable".into());
    let status = fs::read_to_string("/proc/self/status").unwrap_or_default();
    let field = |name: &str| {
        status
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .map(str::trim)
            .unwrap_or("unavailable")
            .to_owned()
    };
    let memory_total = fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|text| {
            text.lines()
                .find_map(|line| line.strip_prefix("MemTotal:"))
                .map(str::trim)
                .map(str::to_owned)
        })
        .unwrap_or_else(|| "unavailable".into());
    Environment {
        platform: format!("{}-{}", std::env::consts::OS, std::env::consts::ARCH),
        kernel: output("uname", &["-r"]),
        cpu,
        cpu_affinity: field("Cpus_allowed_list:"),
        memory_affinity: field("Mems_allowed_list:"),
        memory_total,
        filesystem: output(
            "findmnt",
            &["-T", work, "-n", "-o", "SOURCE,FSTYPE,OPTIONS"],
        ),
        rust: output("rustc", &["--version"]),
        revision: output("git", &["rev-parse", "HEAD"]),
        worktree_state: output("git", &["status", "--short"]),
        build_revision: env!("MQLITE_BENCH_BUILD_REVISION"),
        build_tree_state: env!("MQLITE_BENCH_BUILD_TREE_STATE"),
        build_profile: env!("MQLITE_BENCH_BUILD_PROFILE"),
        build_configuration: env!("MQLITE_BENCH_BUILD_CONFIG"),
        // On Linux read the executing inode, not a path that another build
        // might replace while a long paired trial is running.
        binary_sha256: runner_executable()
            .and_then(|path| digest_file(&path))
            .unwrap_or_else(|_| "unavailable".to_owned()),
        sqlite: rusqlite::version().to_owned(),
        turso: "turso 0.8.4, local WAL, FULL, mimalloc; FTS disabled",
    }
}

#[derive(Serialize)]
struct Record<'a> {
    manifest_sha256: &'a str,
    dataset_sha256: &'a str,
    round: usize,
    seed: u64,
    scenario: &'a Scenario,
    engine: Engine,
    measurement: Measurement,
    baseline_configuration: &'static str,
    initialization_ns: u64,
    seed_copy_ns: u64,
    prewarm_ns: u64,
    close_ns: u64,
    file_peak_bytes: u64,
    final_file_bytes: u64,
    sample: Option<Sample>,
    error: Option<String>,
}

fn dataset_digest(rows: usize, seed: u64) -> String {
    // Canonical input sequence for the deterministic dataset generator.
    let mut digest = Sha256::new();
    digest.update(b"mqlite-oltp-dataset-v1");
    digest.update(seed.to_be_bytes());
    for ordinal in 0..rows {
        digest.update(((ordinal + 1) as u64).to_be_bytes());
        digest.update(((ordinal / workload::ROWS_PER_BUCKET) as u64).to_be_bytes());
        digest.update(100_000_u64.to_be_bytes());
        digest.update(workload::payload(seed, (ordinal + 1) as i32).as_bytes());
    }
    hex::encode(digest.finalize())
}

fn database_bytes(path: &Path) -> u64 {
    if !path.is_dir() {
        let mut bytes = path.metadata().map_or(0, |m| m.len());
        for suffix in ["-wal", "-shm", "-journal"] {
            let mut sidecar = path.as_os_str().to_os_string();
            sidecar.push(suffix);
            bytes = bytes.saturating_add(PathBuf::from(sidecar).metadata().map_or(0, |m| m.len()));
        }
        return bytes;
    }
    fs::read_dir(path)
        .ok()
        .into_iter()
        .flatten()
        .filter_map(|entry| entry.ok())
        .fold(0, |total: u64, entry| {
            let size = entry.file_type().ok().map_or(0, |kind| {
                if kind.is_dir() {
                    database_bytes(&entry.path())
                } else if kind.is_file() {
                    entry.metadata().map_or(0, |metadata| metadata.len())
                } else {
                    0
                }
            });
            total.saturating_add(size)
        })
}

struct FileMonitor {
    stop: Arc<AtomicBool>,
    peak: Arc<AtomicU64>,
    handle: Option<thread::JoinHandle<()>>,
}

impl FileMonitor {
    fn start(path: &Path) -> Self {
        let path = path.to_path_buf();
        let stop = Arc::new(AtomicBool::new(false));
        let peak = Arc::new(AtomicU64::new(database_bytes(&path)));
        let worker_stop = stop.clone();
        let worker_peak = peak.clone();
        let handle = thread::spawn(move || {
            loop {
                worker_peak.fetch_max(database_bytes(&path), Ordering::Relaxed);
                if worker_stop.load(Ordering::Acquire) {
                    break;
                }
                thread::park_timeout(Duration::from_millis(50));
            }
        });
        Self {
            stop,
            peak,
            handle: Some(handle),
        }
    }

    fn finish(mut self) -> u64 {
        self.stop();
        self.peak.load(Ordering::Relaxed)
    }

    fn stop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = self.handle.take() {
            handle.thread().unpark();
            let _ = handle.join();
        }
    }
}

impl Drop for FileMonitor {
    fn drop(&mut self) {
        self.stop();
    }
}

#[derive(Default, Serialize, Deserialize)]
struct TrialOutcome {
    initialization_ns: u64,
    close_ns: u64,
    file_peak_bytes: u64,
    final_file_bytes: u64,
    sample: Option<Sample>,
    error: Option<String>,
}

fn seed_database(
    manifest: &Manifest,
    engine: Engine,
    path: &Path,
) -> std::result::Result<(), Failure> {
    let db = Database::create(
        engine,
        path,
        manifest.cache_bytes,
        1,
        Duration::from_millis(manifest.native_wait_ms),
        manifest.baseline_fair_writes,
    )?;
    workload::seed(&db, manifest.rows, manifest.seed)?;
    db.close()
}

fn trial_child(
    path: &Path,
    manifest: &Manifest,
    scenario: &Scenario,
    engine: Engine,
    mode: Measurement,
    seed: u64,
) -> TrialOutcome {
    let began = Instant::now();
    let monitor = FileMonitor::start(path);
    let mut outcome = TrialOutcome::default();
    let result = Database::open_existing(
        engine,
        path,
        manifest.cache_bytes,
        scenario.connections,
        Duration::from_millis(manifest.native_wait_ms),
        manifest.baseline_fair_writes,
    );
    outcome.initialization_ns = began.elapsed().as_nanos() as u64;
    match result {
        Ok(database) => {
            let sample = workload::measure(&database, manifest, scenario, mode, seed);
            let close_started = Instant::now();
            let close = database.close();
            outcome.close_ns = close_started.elapsed().as_nanos() as u64;
            match (sample, close) {
                (Ok(sample), Ok(())) => {
                    outcome.error.clone_from(&sample.oracle_error);
                    outcome.sample = Some(sample);
                }
                (Ok(sample), Err(error)) => {
                    outcome.sample = Some(sample);
                    outcome.error = Some(format!("engine close failed: {error}"));
                }
                (Err(error), Ok(())) => outcome.error = Some(error.to_string()),
                (Err(error), Err(close)) => {
                    outcome.error = Some(format!("{error}; engine close failed: {close}"))
                }
            }
        }
        Err(error) => outcome.error = Some(error.to_string()),
    }
    outcome.final_file_bytes = database_bytes(path);
    outcome.file_peak_bytes = monitor.finish().max(outcome.final_file_bytes);
    outcome
}

fn bounded_child(command: &mut Command, logs: &Path, timeout: u64) -> Result<()> {
    let stdout = File::create(logs.join("child.stdout"))?;
    let stderr = File::create(logs.join("child.stderr"))?;
    let mut child = command
        .env("MQLITE_BENCH_OWNER_PID", std::process::id().to_string())
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::from(stderr))
        .spawn()?;
    let deadline = Instant::now() + Duration::from_secs(timeout);
    let status = loop {
        if let Some(status) = child.try_wait()? {
            break status;
        }
        if Instant::now() >= deadline {
            child.kill()?;
            let _ = child.wait()?;
            return Err("benchmark child exceeded the trial timeout".into());
        }
        thread::sleep(Duration::from_millis(25));
    };
    if !status.success() {
        let stderr = fs::read(logs.join("child.stderr"))?;
        let tail = &stderr[stderr.len().saturating_sub(4096)..];
        return Err(format!(
            "benchmark child exited {status}: {}",
            String::from_utf8_lossy(tail)
        )
        .into());
    }
    Ok(())
}

/// Stop a trial child if its controlling benchmark process disappears.
fn child_lifetime() -> Result<()> {
    #[cfg(target_os = "linux")]
    if let Ok(owner) = std::env::var("MQLITE_BENCH_OWNER_PID") {
        let owner = owner.parse::<u32>()?;
        let parent = || -> Option<u32> {
            let stat = fs::read_to_string("/proc/self/stat").ok()?;
            stat.rsplit_once(')')?
                .1
                .split_ascii_whitespace()
                .nth(1)?
                .parse()
                .ok()
        };
        if parent() != Some(owner) {
            return Err("benchmark parent ended before the child began".into());
        }
        thread::spawn(move || {
            loop {
                thread::sleep(Duration::from_secs(1));
                if parent() != Some(owner) {
                    std::process::exit(75);
                }
            }
        });
    }
    Ok(())
}

struct Seeds {
    directory: PathBuf,
    _temporary: Option<tempfile::TempDir>,
}

fn warm_file_cache(path: &Path) -> Result<()> {
    // Read all closed seed files on equal terms. The measured database cache
    // is still empty on open; this separates OS-cache warmth from DB capacity.
    fn read(path: &Path, buffer: &mut [u8]) -> std::io::Result<()> {
        use std::io::Read;
        if path.is_dir() {
            for entry in fs::read_dir(path)? {
                read(&entry?.path(), buffer)?;
            }
        } else if path.is_file() {
            let mut file = File::open(path)?;
            while file.read(buffer)? != 0 {}
        }
        Ok(())
    }
    let mut buffer = vec![0u8; 1024 * 1024];
    read(path, &mut buffer)?;
    if !path.is_dir() {
        for suffix in ["-wal", "-journal"] {
            let mut sidecar = path.as_os_str().to_os_string();
            sidecar.push(suffix);
            read(&PathBuf::from(sidecar), &mut buffer)?;
        }
    }
    Ok(())
}

impl Seeds {
    fn prepare(manifest: &Manifest, manifest_path: &Path, directory: &Path) -> Result<Self> {
        let root = tempfile::Builder::new()
            .prefix("seed-")
            .tempdir_in(directory)?;
        Self::prepare_at(manifest, manifest_path, root.path())?;
        Ok(Self {
            directory: root.path().to_owned(),
            _temporary: Some(root),
        })
    }

    fn prepare_at(manifest: &Manifest, manifest_path: &Path, root: &Path) -> Result<()> {
        for engine in Engine::ALL {
            let engine_dir = root.join(engine.name());
            fs::create_dir(&engine_dir)?;
            let path = engine_dir.join("db");
            let mut command = Command::new(runner_executable()?);
            command
                .arg("__seed")
                .arg(manifest_path)
                .arg(engine.name())
                .arg(&path);
            eprintln!(
                "Preparing {} seed database ({} rows)",
                engine.name(),
                manifest.rows
            );
            bounded_child(&mut command, &engine_dir, manifest.trial_timeout_seconds)?;
        }
        Ok(())
    }

    /// Copy one closed seed into the fresh trial directory, then persist the
    /// new names bottom-up. The caller owns both the trial and run directories.
    fn copy(
        &self,
        engine: Engine,
        trial: &tempfile::TempDir,
        mut sync: impl FnMut(&Path, &File) -> std::io::Result<()>,
    ) -> Result<()> {
        let source = self.directory.join(engine.name()).join("db");
        let destination = trial.path().join("db");
        let mut copy_file = |from: &Path, to: &Path| -> Result<()> {
            let metadata = fs::symlink_metadata(from)?;
            if !metadata.is_file() {
                return Err("seed image is not a regular file".into());
            }
            let mut input = File::open(from)?;
            let mut output = File::create_new(to)?;
            // File-to-file io::copy can use kernel copy offload on Linux. Keep
            // the newly created descriptor through the durability boundary.
            std::io::copy(&mut input, &mut output)?;
            output.set_permissions(metadata.permissions())?;
            sync(to, &output)?;
            Ok(())
        };
        if fs::symlink_metadata(&source)?.is_dir() {
            fs::create_dir(&destination)?;
            for entry in fs::read_dir(source)? {
                let entry = entry?;
                copy_file(&entry.path(), &destination.join(entry.file_name()))?;
            }
            sync(&destination, &File::open(&destination)?)?;
        } else {
            copy_file(&source, &destination)?;
            // Preserve durable sidecars. A transient SHM WAL index is rebuilt on open.
            for suffix in ["-wal", "-journal"] {
                let mut path = source.as_os_str().to_os_string();
                path.push(suffix);
                let path = PathBuf::from(path);
                if path.try_exists()? {
                    let mut target = destination.as_os_str().to_os_string();
                    target.push(suffix);
                    copy_file(&path, &PathBuf::from(target))?;
                }
            }
        }
        let directory = trial.path();
        sync(directory, &File::open(directory)?)?;
        let run = directory
            .parent()
            .ok_or("trial directory has no output parent")?;
        sync(run, &File::open(run)?)?;
        Ok(())
    }
}

#[cfg(test)]
mod reset_tests {
    use super::*;

    #[test]
    fn closed_trial_images_sync_only_copied_files_then_owned_directories() -> Result<()> {
        let inputs = tempfile::tempdir()?;
        let runs = tempfile::tempdir()?;
        let seeds = Seeds {
            directory: inputs.path().to_owned(),
            _temporary: None,
        };
        for engine in Engine::ALL {
            let source = inputs.path().join(engine.name());
            fs::create_dir(&source)?;
            let files: &[&str] = match engine {
                Engine::Mqlite => {
                    fs::create_dir(source.join("db"))?;
                    &["db/CURRENT", "db/000001.sst", "db/000002.wal"]
                }
                Engine::Sqlite | Engine::Turso => {
                    fs::write(source.join("db-shm"), b"transient")?;
                    &["db", "db-wal", "db-journal"]
                }
            };
            for name in files {
                fs::write(source.join(name), name.as_bytes())?;
            }
            let trial = tempfile::tempdir_in(runs.path())?;
            let mut synced = Vec::new();
            seeds.copy(engine, &trial, |path, fd| {
                fd.sync_all()?;
                synced.push(path.to_owned());
                Ok(())
            })?;
            assert_eq!(synced.pop().as_deref(), Some(runs.path()));
            assert_eq!(synced.pop().as_deref(), Some(trial.path()));
            if engine == Engine::Mqlite {
                assert_eq!(synced.pop(), Some(trial.path().join("db")));
            }
            let mut expected = Vec::new();
            for name in files {
                let copy = trial.path().join(name);
                assert_eq!(fs::read(&copy)?, name.as_bytes());
                expected.push(copy);
            }
            synced.sort();
            expected.sort();
            assert_eq!(synced, expected);
            assert!(!trial.path().join("db-shm").exists());
        }
        Ok(())
    }

    #[test]
    fn a_file_or_directory_sync_failure_rejects_the_reset() -> Result<()> {
        let inputs = tempfile::tempdir()?;
        let runs = tempfile::tempdir()?;
        let seeds = Seeds {
            directory: inputs.path().to_owned(),
            _temporary: None,
        };
        fs::create_dir(inputs.path().join("sqlite"))?;
        fs::write(inputs.path().join("sqlite/db"), b"seed")?;
        for fail_at in 1..=3 {
            let trial = tempfile::tempdir_in(runs.path())?;
            let mut calls = 0;
            let err = seeds
                .copy(Engine::Sqlite, &trial, |_, fd| {
                    calls += 1;
                    if calls == fail_at {
                        return Err(std::io::Error::other("injected reset sync failure"));
                    }
                    fd.sync_all()
                })
                .unwrap_err();
            assert_eq!(err.to_string(), "injected reset sync failure");
            assert_eq!(calls, fail_at);
        }
        Ok(())
    }
}

struct TrialSpec {
    scenario_index: usize,
    engine: Engine,
    mode: Measurement,
    seed: u64,
}

fn trial(
    directory: &tempfile::TempDir,
    manifest: &Manifest,
    manifest_path: &Path,
    seeds: &Seeds,
    spec: TrialSpec,
) -> (u64, u64, TrialOutcome) {
    let TrialSpec {
        scenario_index,
        engine,
        mode,
        seed,
    } = spec;
    let began = Instant::now();
    let prepare = seeds.copy(engine, directory, |_, file| file.sync_all());
    let directory = directory.path();
    let path = directory.join("db");
    let seed_copy_ns = began.elapsed().as_nanos() as u64;
    if let Err(error) = prepare {
        return (
            seed_copy_ns,
            0,
            TrialOutcome {
                error: Some(error.to_string()),
                ..Default::default()
            },
        );
    }
    let prewarm_ns = if manifest.prewarm_files {
        let began = Instant::now();
        if let Err(error) = warm_file_cache(&path) {
            return (
                seed_copy_ns,
                began.elapsed().as_nanos() as u64,
                TrialOutcome {
                    error: Some(format!("seed prewarm failed: {error}")),
                    ..Default::default()
                },
            );
        }
        began.elapsed().as_nanos() as u64
    } else {
        0
    };
    let result_file = directory.join("outcome.json");
    let outcome = (|| -> Result<TrialOutcome> {
        let mut command = Command::new(runner_executable()?);
        command
            .arg("__trial")
            .arg(manifest_path)
            .arg(scenario_index.to_string())
            .arg(engine.name())
            .arg(mode.name())
            .arg(seed.to_string())
            .arg(&path)
            .arg(&result_file);
        bounded_child(&mut command, directory, manifest.trial_timeout_seconds)?;
        Ok(serde_json::from_slice(&fs::read(result_file)?)?)
    })();
    (
        seed_copy_ns,
        prewarm_ns,
        outcome.unwrap_or_else(|error| TrialOutcome {
            error: Some(error.to_string()),
            ..Default::default()
        }),
    )
}

struct Recorder<'a, W> {
    writer: &'a mut W,
    manifest: &'a Manifest,
    manifest_path: &'a Path,
    seeds: &'a Seeds,
    directory: &'a Path,
    manifest_hash: &'a str,
    dataset_hash: &'a str,
}

impl<W: Write> Recorder<'_, W> {
    fn record(&mut self, mode: Measurement, engine: Engine) -> Result<bool> {
        let Self {
            writer,
            manifest,
            manifest_path,
            seeds,
            directory,
            manifest_hash,
            dataset_hash,
        } = self;
        let scenario = &manifest.scenarios[0];
        let seed = manifest.seed.wrapping_mul(0x9e3779b97f4a7c15);
        let run_dir = tempfile::Builder::new()
            .prefix("trial-")
            .tempdir_in(directory)?;
        let (seed_copy_ns, prewarm_ns, outcome) = trial(
            &run_dir,
            manifest,
            manifest_path,
            seeds,
            TrialSpec {
                scenario_index: 0,
                engine,
                mode,
                seed,
            },
        );
        let TrialOutcome {
            initialization_ns,
            close_ns,
            file_peak_bytes,
            final_file_bytes,
            sample,
            error,
        } = outcome;
        let valid = if let Some(sample) = &sample {
            let rate = sample.measured.successes as f64 * 1e9 / sample.wall_ns.max(1) as f64;
            let scheduled = sample.warmup.requests
                == (scenario.offered_rate * manifest.warmup_seconds).ceil() as u64
                && (mode == Measurement::Throughput
                    || sample.measured.requests
                        == (scenario.offered_rate * manifest.measure_seconds).ceil() as u64);
            let valid = error.is_none()
                && scheduled
                && sample.verified
                && sample.measured.valid()
                && sample.warmup.valid()
                && sample.measured.successes >= scenario.minimum_requests as u64
                && sample.oracle_sha256.is_some();
            eprintln!(
                "{} {:?} {} {:?} {mode:?}: {rate:.2} requests/s, valid={valid}",
                engine.name(),
                scenario.family,
                scenario.connections,
                scenario.workset
            );
            valid
        } else {
            false
        };
        if let Some(error) = &error {
            eprintln!("{} failed: {error}", engine.name());
        }
        let baseline_configuration = match engine {
            Engine::Mqlite => "MMDB WalSync; serializable validation and grouped commits",
            Engine::Sqlite if manifest.baseline_fair_writes => {
                "WAL, synchronous FULL, BEGIN IMMEDIATE, FIFO client writer admission"
            }
            Engine::Turso if manifest.baseline_fair_writes => {
                "local WAL, synchronous FULL, BEGIN IMMEDIATE, FIFO client writer admission"
            }
            Engine::Sqlite => "WAL, synchronous FULL, BEGIN IMMEDIATE",
            Engine::Turso => "local WAL, synchronous FULL, BEGIN IMMEDIATE",
        };
        serde_json::to_writer(
            &mut **writer,
            &Record {
                manifest_sha256: manifest_hash,
                dataset_sha256: dataset_hash,
                round: 0,
                seed,
                scenario,
                engine,
                measurement: mode,
                baseline_configuration,
                initialization_ns,
                seed_copy_ns,
                prewarm_ns,
                close_ns,
                file_peak_bytes,
                final_file_bytes,
                sample,
                error,
            },
        )?;
        writer.write_all(b"\n")?;
        writer.flush()?;
        Ok(valid)
    }
}

fn cache_budget(meminfo: &str) -> Result<usize> {
    let mut fields = meminfo
        .lines()
        .find_map(|line| line.strip_prefix("MemTotal:"))
        .ok_or("missing physical MemTotal in /proc/meminfo")?
        .split_whitespace();
    let kib: u64 = fields
        .next()
        .ok_or("missing physical memory size")?
        .parse()?;
    if fields.next() != Some("kB") || fields.next().is_some() {
        return Err("expected MemTotal in KiB".into());
    }
    let budget = kib
        .checked_mul(1024)
        .ok_or("physical memory size overflow")?
        / 3;
    if budget < 1 << 30 {
        return Err(
            "a one-third memory budget of at least 1 GiB requires at least 3 GiB of physical RAM"
                .into(),
        );
    }
    Ok(budget.try_into()?)
}

fn resource_manifest(cache_bytes: usize, connections: usize) -> Manifest {
    Manifest {
        seed: 2026112901,
        rows: 1_000_000,
        hot_rows: 1_000_000,
        cache_bytes,
        prewarm_files: true,
        baseline_fair_writes: true,
        warmup_seconds: 30.0,
        measure_seconds: 30.0,
        rounds: 1,
        request_timeout_ms: 2_000,
        native_wait_ms: 20,
        retry_limit: 256,
        pace_spin_us: 70,
        trial_timeout_seconds: 1800,
        scenarios: vec![Scenario {
            family: Family::Point,
            connections,
            workset: Workset::Large,
            offered_rate: 100_000.0,
            minimum_requests: 1,
        }],
        storage_engine: "mmdb".into(),
        purpose: "resource_round".into(),
    }
}

fn default_manifest() -> Result<Manifest> {
    let cache_bytes = cache_budget(&fs::read_to_string("/proc/meminfo")?)?;
    let workers = thread::available_parallelism()?.get();
    Ok(resource_manifest(cache_bytes, workers))
}

fn write_json_new(path: &Path, value: &impl Serialize) -> Result<()> {
    let file = OpenOptions::new().write(true).create_new(true).open(path)?;
    let mut writer = BufWriter::new(file);
    serde_json::to_writer_pretty(&mut writer, value)?;
    writer.write_all(b"\n")?;
    writer.flush()?;
    Ok(())
}

fn read_manifest(path: &Path) -> Result<(Manifest, Vec<u8>)> {
    let bytes = fs::read(path)?;
    let manifest: Manifest = serde_json::from_slice(&bytes)?;
    manifest.validate().map_err(std::io::Error::other)?;
    Ok((manifest, bytes))
}

fn run(manifest_path: &Path, directory: &Path) -> Result<()> {
    let (manifest, bytes) = read_manifest(manifest_path)?;
    #[cfg(target_os = "linux")]
    {
        let expected = cache_budget(&fs::read_to_string("/proc/meminfo")?)?;
        if manifest.cache_bytes != expected {
            return Err(
                format!("this host requires a database memory budget of {expected} bytes").into(),
            );
        }
    }
    if manifest.cache_bytes < 1 << 30 {
        return Err("a resource round needs at least 1 GiB per engine".into());
    }
    fs::create_dir(directory)?;
    let manifest_copy = directory.join("manifest.json");
    fs::write(&manifest_copy, &bytes)?;
    let hash = hex::encode(Sha256::digest(&bytes));
    write_json_new(&directory.join("environment.json"), &environment(directory))?;
    let dataset = dataset_digest(manifest.rows, manifest.seed);
    let seeds = Seeds::prepare(&manifest, &manifest_copy, directory)?;
    let mut writer = BufWriter::new(File::create_new(directory.join("samples.jsonl"))?);
    let mut recorder = Recorder {
        writer: &mut writer,
        manifest: &manifest,
        manifest_path: &manifest_copy,
        seeds: &seeds,
        directory,
        manifest_hash: &hash,
        dataset_hash: &dataset,
    };
    let mut valid = true;
    for mode in [Measurement::Throughput, Measurement::Latency] {
        for engine in Engine::ALL {
            valid &= recorder.record(mode, engine)?;
        }
    }
    if !valid {
        return Err("one or more measured trials were invalid; retained all results".into());
    }
    Ok(())
}

#[cfg(test)]
mod resource_tests {
    use super::*;

    #[test]
    fn budget_uses_total_memory_and_rounds_down_to_bytes() -> Result<()> {
        assert_eq!(cache_budget("MemTotal: 3145728 kB")?, 1 << 30);
        assert_eq!(
            cache_budget("MemTotal: 3145729 kB\nMemAvailable: 32 kB")?,
            (1 << 30) + 341
        );
        assert!(cache_budget("MemTotal: 3145727 kB").is_err());
        assert!(cache_budget("MemAvailable: 10000000 kB").is_err());
        assert!(cache_budget("MemTotal: 3145728 MB").is_err());
        Ok(())
    }

    #[test]
    fn a_resource_round_has_one_scenario_and_one_round() {
        let mut manifest = resource_manifest(1 << 30, 512);
        assert!(manifest.validate().is_ok());
        assert_eq!(manifest.hot_rows, manifest.rows);
        assert_eq!(manifest.scenarios[0].connections, 512);
        manifest.rounds = 2;
        assert!(manifest.validate().is_err());
        manifest.rounds = 1;
        manifest.scenarios.push(manifest.scenarios[0].clone());
        assert!(manifest.validate().is_err());
        manifest.scenarios.clear();
        assert!(manifest.validate().is_err());
    }
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let path = |s: &std::ffi::OsStr| PathBuf::from(s);
    match args.as_slice() {
        [command, file, engine, destination] if command == "__seed" => {
            child_lifetime()?;
            let (manifest, _) = read_manifest(&path(file))?;
            seed_database(
                &manifest,
                Engine::parse(engine.to_string_lossy().as_ref()).map_err(std::io::Error::other)?,
                &path(destination),
            )?;
            Ok(())
        }
        [
            command,
            file,
            scenario,
            engine,
            mode,
            seed,
            database,
            outcome,
        ] if command == "__trial" => {
            child_lifetime()?;
            let (manifest, _) = read_manifest(&path(file))?;
            let scenario_index = scenario.to_string_lossy().parse::<usize>()?;
            let scenario = manifest
                .scenarios
                .get(scenario_index)
                .ok_or("invalid scenario index")?;
            let engine =
                Engine::parse(engine.to_string_lossy().as_ref()).map_err(std::io::Error::other)?;
            let mode = Measurement::parse(mode.to_string_lossy().as_ref())
                .map_err(std::io::Error::other)?;
            let seed = seed.to_string_lossy().parse::<u64>()?;
            let record = trial_child(&path(database), &manifest, scenario, engine, mode, seed);
            write_json_new(&path(outcome), &record)
        }
        [command, file] if command == "manifest" => {
            write_json_new(&path(file), &default_manifest()?)
        }
        [command, manifest, directory] if command == "run" => {
            run(&path(manifest), &path(directory))
        }
        _ => Err("usage: mqlite-benchmarks manifest FILE | run MANIFEST DIRECTORY".into()),
    }
}
