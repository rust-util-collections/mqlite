//! Reproducible local SQL comparisons. Calibration and release data stay separate.

mod adapter;
mod release;
mod workload;

use std::{
    fs::{self, File, OpenOptions},
    io::{BufWriter, Write},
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
use workload::{CalibrationEvidence, Family, Manifest, Measurement, Sample, Scenario, Workset};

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
    registered_manifest: bool,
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
    let mut digest = Sha256::new();
    std::io::copy(&mut File::open(path)?, &mut digest)?;
    Ok(format!("{:x}", digest.finalize()))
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

fn environment(path: &Path, registered_manifest: bool) -> Environment {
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
        registered_manifest,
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
    format!("{:x}", digest.finalize())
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
            return Err("benchmark child exceeded the registered trial timeout".into());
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

/// An externally interrupted runner must not leave a prior trial competing
/// with a resumed measurement. Each child watches its own parent and, for
/// formal runs, holds an exclusive output-local child lock during its work.
fn child_lifetime() -> Result<Option<File>> {
    let lock = if let Some(path) = std::env::var_os("MQLITE_BENCH_CHILD_LOCK") {
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)?;
        lock.try_lock()
            .map_err(|error| format!("another benchmark child is live: {error}"))?;
        Some(lock)
    } else {
        None
    };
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
    Ok(lock)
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
            if matches!(manifest.purpose.as_str(), "release" | "journal_smoke") {
                command.env(
                    "MQLITE_BENCH_CHILD_LOCK",
                    root.parent()
                        .ok_or("missing seed output parent")?
                        .join("child.lock"),
                );
            }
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
        if matches!(manifest.purpose.as_str(), "release" | "journal_smoke") {
            command.env(
                "MQLITE_BENCH_CHILD_LOCK",
                directory
                    .parent()
                    .ok_or("missing trial output parent")?
                    .join("child.lock"),
            );
        }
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

fn engine_order(round: usize) -> [Engine; 3] {
    let mut engines = Engine::ALL;
    engines.rotate_left((round / 2) % 3);
    if round % 2 == 1 {
        engines.reverse();
    }
    engines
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

enum TrialStatus {
    Valid { rate: f64, oracle: String },
    CapacityLimited { complete_oracle: Option<String> },
    Invalid,
}

impl<W: Write> Recorder<'_, W> {
    fn record(
        &mut self,
        round: usize,
        scenario_index: usize,
        mode: Measurement,
        engine: Engine,
    ) -> Result<TrialStatus> {
        let Self {
            writer,
            manifest,
            manifest_path,
            seeds,
            directory,
            manifest_hash,
            dataset_hash,
        } = self;
        let scenario = &manifest.scenarios[scenario_index];
        let seed = manifest
            .seed
            .wrapping_add(round as u64)
            .wrapping_mul(0x9e3779b97f4a7c15)
            ^ scenario_index as u64;
        let run_dir = tempfile::Builder::new()
            .prefix("trial-")
            .tempdir_in(directory)?;
        let (seed_copy_ns, prewarm_ns, outcome) = trial(
            &run_dir,
            manifest,
            manifest_path,
            seeds,
            TrialSpec {
                scenario_index,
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
        let status = if let Some(sample) = &sample {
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
            if valid {
                TrialStatus::Valid {
                    rate,
                    oracle: sample.oracle_sha256.clone().unwrap(),
                }
            } else if error.is_none()
                && scheduled
                && sample.verified
                && sample.oracle_sha256.is_some()
                && sample.warmup.capacity_only()
                && sample.measured.capacity_only()
                && (!sample.warmup.valid() || !sample.measured.valid())
            {
                let complete = sample.warmup.requests == sample.warmup.successes
                    && sample.measured.requests == sample.measured.successes;
                TrialStatus::CapacityLimited {
                    complete_oracle: complete.then(|| sample.oracle_sha256.clone().unwrap()),
                }
            } else {
                TrialStatus::Invalid
            }
        } else {
            TrialStatus::Invalid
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
                round,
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
        Ok(status)
    }
}

fn default_manifest(smoke: bool) -> Manifest {
    let mut scenarios = Vec::new();
    for family in Family::ALL {
        for connections in if smoke {
            &[1usize, 4][..]
        } else {
            &[1usize, 2, 4, 8, 16][..]
        } {
            for workset in if smoke {
                &[Workset::Resident][..]
            } else {
                &[Workset::Resident, Workset::Large][..]
            } {
                scenarios.push(Scenario {
                    family,
                    connections: *connections,
                    workset: *workset,
                    offered_rate: 100.0,
                    minimum_requests: 1,
                });
            }
        }
    }
    Manifest {
        seed: 20261127,
        rows: if smoke { 10_000 } else { 1_000_000 },
        hot_rows: 4096,
        cache_bytes: 16 * 1024 * 1024,
        prewarm_files: true,
        baseline_fair_writes: true,
        warmup_seconds: if smoke { 0.1 } else { 30.0 },
        measure_seconds: if smoke { 0.5 } else { 180.0 },
        rounds: if smoke { 1 } else { 12 },
        request_timeout_ms: 2_000,
        native_wait_ms: 20,
        retry_limit: 256,
        pace_spin_us: 70,
        trial_timeout_seconds: if smoke { 60 } else { 1800 },
        scenarios,
        storage_engine: "mmdb".into(),
        calibration: None,
        purpose: if smoke {
            "diagnostic".into()
        } else {
            "uncalibrated".into()
        },
    }
}

fn write_json_new(path: &Path, value: &impl Serialize) -> Result<()> {
    let file = OpenOptions::new().write(true).create_new(true).open(path)?;
    let mut writer = BufWriter::new(file);
    serde_json::to_writer_pretty(&mut writer, value)?;
    writer.write_all(b"\n")?;
    writer.flush()?;
    Ok(())
}

fn read_manifest(path: &Path) -> Result<(Manifest, String)> {
    let bytes = fs::read(path)?;
    let manifest: Manifest = serde_json::from_slice(&bytes)?;
    manifest.validate().map_err(std::io::Error::other)?;
    Ok((manifest, format!("{:x}", Sha256::digest(bytes))))
}

fn manifest_committed(path: &Path) -> Result<bool> {
    let root = output("git", &["rev-parse", "--show-toplevel"]);
    if root == "unavailable" {
        return Ok(false);
    }
    let root = PathBuf::from(root).canonicalize()?;
    let path = path.canonicalize()?;
    let Ok(relative) = path.strip_prefix(&root) else {
        return Ok(false);
    };
    let Some(relative) = relative.to_str() else {
        return Ok(false);
    };
    let blob = Command::new("git")
        .arg("-C")
        .arg(root)
        .arg("show")
        .arg(format!("HEAD:{relative}"))
        .output()?;
    Ok(blob.status.success() && blob.stdout == fs::read(path)?)
}

fn release_configuration_digest(manifest: &Manifest) -> Result<String> {
    let mut configuration = manifest.clone();
    configuration.calibration = None;
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&configuration)?)
    ))
}

fn platform_fingerprint(env: &Environment) -> Result<String> {
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&[
            env.platform.as_str(),
            env.kernel.as_str(),
            env.cpu.as_str(),
            env.filesystem.as_str(),
            env.build_configuration,
            env.sqlite.as_str(),
            env.turso,
            env.cpu_affinity.as_str(),
            env.memory_affinity.as_str(),
            env.memory_total.as_str(),
        ])?)
    ))
}

fn calibration_source_matches(revision: &str, manifest_path: &Path) -> Result<bool> {
    // The final registration may add the manifest and documentation, but no
    // implementation or benchmark inputs may change after calibration.
    if !matches!(revision.len(), 40 | 64) || !revision.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Ok(false);
    }
    let root = PathBuf::from(output("git", &["rev-parse", "--show-toplevel"])).canonicalize()?;
    let path = manifest_path.canonicalize()?;
    let manifest_name = path
        .strip_prefix(&root)?
        .to_str()
        .ok_or("non-UTF-8 manifest path")?;
    let diff = Command::new("git")
        .arg("-C")
        .arg(root)
        .args([
            "diff",
            "--no-renames",
            "--name-only",
            "-z",
            revision,
            "HEAD",
        ])
        .output()?;
    if !diff.status.success() {
        return Ok(false);
    }
    // A complete-tree comparison also covers Cargo/toolchain configuration,
    // data fixtures, external build scripts and any future workload inputs.
    let names = std::str::from_utf8(&diff.stdout)?;
    Ok(names
        .split('\0')
        .filter(|name| !name.is_empty())
        .all(|name| name == manifest_name || name.starts_with("docs/") && name.ends_with(".md")))
}

fn scratch_parent(directory: &Path, resume: bool) -> Result<PathBuf> {
    let parent = directory
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
        .canonicalize()?;
    let target = parent.join(
        directory
            .file_name()
            .ok_or("expected output directory name")?,
    );
    let root = PathBuf::from(output("git", &["rev-parse", "--show-toplevel"])).canonicalize()?;
    if let Ok(relative) = target.strip_prefix(&root) {
        let relative = format!("{}/", relative.to_str().ok_or("non-UTF-8 output path")?);
        let ignored = Command::new("git")
            .arg("-C")
            .arg(&root)
            .args(["check-ignore", "-q", "--", &relative])
            .status()?;
        if !ignored.success() {
            return Err(
                "release or calibration output must be outside the source tree or ignored".into(),
            );
        }
    }
    if target.try_exists()? != resume {
        return Err(if resume {
            "release output directory is missing"
        } else {
            "output directory already exists"
        }
        .into());
    }
    Ok(parent)
}

fn setup_output(directory: &Path, manifest_path: &Path, registered: bool) -> Result<()> {
    fs::create_dir(directory)?;
    fs::copy(manifest_path, directory.join("manifest.json"))?;
    write_json_new(
        &directory.join("environment.json"),
        &environment(directory, registered),
    )?;
    Ok(())
}

fn run(manifest_path: &Path, directory: &Path) -> Result<()> {
    let (manifest, hash) = read_manifest(manifest_path)?;
    if manifest.purpose == "uncalibrated" {
        return Err("calibrate the release manifest before formal measurement".into());
    }
    let registered = manifest_committed(manifest_path)?;
    if matches!(manifest.purpose.as_str(), "release" | "journal_smoke") {
        return release::run(manifest_path, directory, None);
    }
    setup_output(directory, manifest_path, registered)?;
    let dataset = dataset_digest(manifest.rows, manifest.seed);
    let manifest_copy = directory.join("manifest.json");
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
    for round in 0..manifest.rounds {
        for scenario in 0..manifest.scenarios.len() {
            for mode in [Measurement::Throughput, Measurement::Latency] {
                for engine in engine_order(round) {
                    let status = recorder.record(round, scenario, mode, engine)?;
                    valid &= matches!(status, TrialStatus::Valid { .. });
                }
            }
        }
    }
    if !valid {
        return Err("one or more measured trials were invalid; retained all results".into());
    }
    Ok(())
}

fn calibrate(template: &Path, directory: &Path, final_manifest: &Path) -> Result<()> {
    let (mut release, template_hash) = read_manifest(template)?;
    if release.purpose != "uncalibrated" {
        return Err("calibration requires an uncalibrated template".into());
    }
    let parent = scratch_parent(directory, false)?;
    let calibration_environment = environment(&parent, false);
    if !calibration_environment.worktree_state.is_empty()
        || calibration_environment.build_tree_state != "clean"
        || calibration_environment.build_profile != "release"
        || calibration_environment.binary_sha256 == "unavailable"
        || calibration_environment.revision != calibration_environment.build_revision
    {
        return Err(
            "calibration requires a clean matching build revision and scratch output".into(),
        );
    }
    fs::create_dir(directory)?;
    fs::copy(template, directory.join("template.json"))?;
    let mut calibration = release.clone();
    calibration.purpose = "calibration".into();
    calibration.seed ^= 0xe9b1a531d74fc8a3;
    calibration.warmup_seconds = 5.0;
    calibration.measure_seconds = 10.0;
    calibration.rounds = 1;
    calibration.calibration = None;
    for scenario in &mut calibration.scenarios {
        scenario.offered_rate = 100.0;
        scenario.minimum_requests = 1;
    }
    let calibration_path = directory.join("manifest.json");
    write_json_new(&calibration_path, &calibration)?;
    write_json_new(
        &directory.join("environment.json"),
        &calibration_environment,
    )?;
    let (_, hash) = read_manifest(&calibration_path)?;
    let dataset = dataset_digest(calibration.rows, calibration.seed);
    let seeds = Seeds::prepare(&calibration, &calibration_path, directory)?;
    let throughput_path = directory.join("samples.jsonl");
    {
        let mut writer = BufWriter::new(File::create_new(&throughput_path)?);
        let mut recorder = Recorder {
            writer: &mut writer,
            manifest: &calibration,
            manifest_path: &calibration_path,
            seeds: &seeds,
            directory,
            manifest_hash: &hash,
            dataset_hash: &dataset,
        };
        for (i, release_scenario) in release.scenarios.iter_mut().enumerate() {
            let mut minimum = f64::INFINITY;
            let mut valid = true;
            for engine in engine_order(i) {
                match recorder.record(0, i, Measurement::Throughput, engine)? {
                    TrialStatus::Valid { rate, .. } => minimum = minimum.min(rate),
                    _ => valid = false,
                }
            }
            if !valid || !minimum.is_finite() || minimum < 1.0 {
                return Err(format!(
                    "invalid saturated calibration for scenario {i}; retained all three records"
                )
                .into());
            }
            release_scenario.offered_rate = (minimum * 0.7).floor().max(1.0);
        }
        writer.flush()?;
    }
    // Confirm that every engine sustains the identical open-loop schedule.
    // Only proven capacity failures may trigger the predetermined rate cut.
    // All attempts and their distinct manifests remain in the output.
    let latency_path = directory.join("latency-samples.jsonl");
    let mut attempts = 0usize;
    let mut accepted_stage_hashes = Vec::with_capacity(calibration.scenarios.len());
    {
        let mut writer = BufWriter::new(File::create_new(&latency_path)?);
        for (i, release_scenario) in release.scenarios.iter_mut().enumerate() {
            let mut offered = release_scenario.offered_rate;
            let mut accepted = false;
            for attempt in 0..6 {
                attempts += 1;
                let mut stage = calibration.clone();
                stage.purpose = "calibration_latency".into();
                stage.scenarios[i].offered_rate = offered;
                let stage_path = directory.join(format!("latency-{i:02}-{attempt}.json"));
                write_json_new(&stage_path, &stage)?;
                let (_, stage_hash) = read_manifest(&stage_path)?;
                let mut recorder = Recorder {
                    writer: &mut writer,
                    manifest: &stage,
                    manifest_path: &stage_path,
                    seeds: &seeds,
                    directory,
                    manifest_hash: &stage_hash,
                    dataset_hash: &dataset,
                };
                let mut pressure = false;
                let mut invalid = false;
                let mut oracle = None;
                for engine in engine_order(i + attempt) {
                    let complete_oracle =
                        match recorder.record(0, i, Measurement::Latency, engine)? {
                            TrialStatus::Valid { rate, oracle } => {
                                // Excess drain means the common offered rate was unsustainable.
                                pressure |= rate < offered * 0.98;
                                Some(oracle)
                            }
                            TrialStatus::CapacityLimited { complete_oracle } => {
                                pressure = true;
                                complete_oracle
                            }
                            TrialStatus::Invalid => {
                                invalid = true;
                                None
                            }
                        };
                    // A late success still committed; engines completing the entire
                    // schedule must agree even if a timing outcome called for a rate cut.
                    if let Some(digest) = complete_oracle {
                        invalid |= oracle.as_ref().is_some_and(|previous| previous != &digest);
                        oracle = Some(digest);
                    }
                }
                if invalid {
                    return Err(format!(
                        "invalid open-loop calibration for scenario {i}; not a capacity adjustment"
                    )
                    .into());
                }
                if !pressure {
                    accepted = true;
                    accepted_stage_hashes.push(stage_hash);
                    break;
                }
                offered = (offered * 0.5).floor().max(1.0);
            }
            if !accepted {
                return Err(
                    format!("no proven sustainable common arrival rate for scenario {i}").into(),
                );
            }
            release_scenario.offered_rate = offered;
            let scheduled = (offered * release.measure_seconds).ceil();
            if scheduled < 100.0 {
                return Err(format!("scenario {i} needs a longer registered measurement for at least 100 tail observations").into());
            }
            release_scenario.minimum_requests = (scheduled * 0.9).floor().max(100.0) as usize;
        }
        writer.flush()?;
    }
    release.purpose = "release".into();
    let configuration = release_configuration_digest(&release)?;
    release.calibration = Some(CalibrationEvidence {
        template_sha256: template_hash,
        throughput_manifest_sha256: hash,
        throughput_samples_sha256: digest_file(&throughput_path)?,
        latency_samples_sha256: digest_file(&latency_path)?,
        registered_config_sha256: configuration,
        environment_sha256: digest_file(&directory.join("environment.json"))?,
        platform_fingerprint: platform_fingerprint(&calibration_environment)?,
        accepted_latency_manifests: accepted_stage_hashes,
        source_revision: calibration_environment.revision,
        latency_attempts: attempts,
    });
    release.validate().map_err(std::io::Error::other)?;
    write_json_new(final_manifest, &release)
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let path = |s: &std::ffi::OsStr| PathBuf::from(s);
    match args.as_slice() {
        [command, file, engine, destination] if command == "__seed" => {
            let _child=child_lifetime()?;
            let (manifest, _) = read_manifest(&path(file))?;
            seed_database(&manifest, Engine::parse(engine.to_string_lossy().as_ref()).map_err(std::io::Error::other)?, &path(destination))?;
            Ok(())
        }
        [command, file, scenario, engine, mode, seed, database, outcome] if command == "__trial" => {
            let _child=child_lifetime()?;
            let (manifest, _) = read_manifest(&path(file))?;
            let scenario_index = scenario.to_string_lossy().parse::<usize>()?;
            let scenario = manifest.scenarios.get(scenario_index).ok_or("invalid scenario index")?;
            let engine = Engine::parse(engine.to_string_lossy().as_ref()).map_err(std::io::Error::other)?;
            let mode = Measurement::parse(mode.to_string_lossy().as_ref()).map_err(std::io::Error::other)?;
            let seed = seed.to_string_lossy().parse::<u64>()?;
            let record = trial_child(&path(database), &manifest, scenario, engine, mode, seed);
            write_json_new(&path(outcome), &record)
        }
        [command, file] if command == "manifest" => write_json_new(&path(file), &default_manifest(false)),
        [command, file] if command == "smoke-manifest" => write_json_new(&path(file), &default_manifest(true)),
        [command, manifest, directory] if command == "run" => run(&path(manifest), &path(directory)),
        [command, manifest, directory, reason] if command == "resume-release" => release::run(&path(manifest),&path(directory),Some(reason.to_str().ok_or("resume reason must be UTF-8")?)),
        [command, template, directory, result] if command == "calibrate" => calibrate(&path(template), &path(directory), &path(result)),
        _ => Err("usage: mqlite-benchmarks manifest FILE | smoke-manifest FILE | calibrate TEMPLATE OUT_DIR MANIFEST | run MANIFEST OUT_DIR | resume-release MANIFEST OUT_DIR EXTERNAL_INTERRUPTION_REASON".into()),
    }
}
