//! Reproducible local SQL comparisons. Calibration and release data stay separate.

mod adapter;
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
use workload::{Family, Manifest, Measurement, Sample, Scenario, Workset};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Serialize)]
struct Environment {
    platform: String,
    kernel: String,
    cpu: String,
    filesystem: String,
    rust: String,
    revision: String,
    worktree_state: String,
    build_revision: &'static str,
    build_tree_state: &'static str,
    sqlite: String,
    turso: &'static str,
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
    Environment {
        platform: format!("{}-{}", std::env::consts::OS, std::env::consts::ARCH),
        kernel: output("uname", &["-r"]),
        cpu,
        filesystem: output(
            "findmnt",
            &["-T", work, "-n", "-o", "SOURCE,FSTYPE,OPTIONS"],
        ),
        rust: output("rustc", &["--version"]),
        revision: output("git", &["rev-parse", "HEAD"]),
        worktree_state: output("git", &["status", "--short"]),
        build_revision: env!("MQLDB_BENCH_BUILD_REVISION"),
        build_tree_state: env!("MQLDB_BENCH_BUILD_TREE_STATE"),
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
    close_ns: u64,
    file_peak_bytes: u64,
    final_file_bytes: u64,
    sample: Option<Sample>,
    error: Option<String>,
}

fn dataset_digest(rows: usize, seed: u64) -> String {
    // Canonical input sequence for the deterministic dataset generator.
    let mut digest = Sha256::new();
    digest.update(b"mqldb-oltp-dataset-v1");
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
        Duration::from_millis(manifest.request_timeout_ms),
        manifest.mmdb_candidate,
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
        Duration::from_millis(manifest.request_timeout_ms),
        manifest.mmdb_candidate,
    );
    outcome.initialization_ns = began.elapsed().as_nanos() as u64;
    match result {
        Ok(database) => {
            let sample = workload::measure(&database, manifest, scenario, mode, seed);
            let close_started = Instant::now();
            let close = database.close();
            outcome.close_ns = close_started.elapsed().as_nanos() as u64;
            match (sample, close) {
                (Ok(sample), Ok(())) => outcome.sample = Some(sample),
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

struct Seeds {
    directory: tempfile::TempDir,
}

impl Seeds {
    fn prepare(manifest: &Manifest, manifest_path: &Path, directory: &Path) -> Result<Self> {
        let root = tempfile::Builder::new()
            .prefix("seed-")
            .tempdir_in(directory)?;
        for engine in Engine::ALL {
            let engine_dir = root.path().join(engine.name());
            fs::create_dir(&engine_dir)?;
            let path = engine_dir.join("db");
            let mut command = Command::new(std::env::current_exe()?);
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
        Ok(Self { directory: root })
    }

    fn copy(&self, engine: Engine, destination: &Path) -> Result<()> {
        let source = self.directory.path().join(engine.name()).join("db");
        if source.is_dir() {
            fs::create_dir(destination)?;
            for entry in fs::read_dir(source)? {
                let entry = entry?;
                if !entry.file_type()?.is_file() {
                    return Err("seed database directory contains unexpected entries".into());
                }
                fs::copy(entry.path(), destination.join(entry.file_name()))?;
            }
        } else {
            fs::copy(&source, destination)?;
            // A closed WAL, if still present, belongs to the same database image.
            // Shared-memory WAL indexes are transient and are rebuilt on open.
            for suffix in ["-wal", "-journal"] {
                let mut path = source.as_os_str().to_os_string();
                path.push(suffix);
                let path = PathBuf::from(path);
                if path.try_exists()? {
                    let mut target = destination.as_os_str().to_os_string();
                    target.push(suffix);
                    fs::copy(path, target)?;
                }
            }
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
    directory: &Path,
    manifest: &Manifest,
    manifest_path: &Path,
    seeds: &Seeds,
    spec: TrialSpec,
) -> (u64, TrialOutcome) {
    let TrialSpec {
        scenario_index,
        engine,
        mode,
        seed,
    } = spec;
    let began = Instant::now();
    let path = directory.join("db");
    let prepare = seeds.copy(engine, &path);
    let seed_copy_ns = began.elapsed().as_nanos() as u64;
    if let Err(error) = prepare {
        return (
            seed_copy_ns,
            TrialOutcome {
                error: Some(error.to_string()),
                ..Default::default()
            },
        );
    }
    let result_file = directory.join("outcome.json");
    let outcome = (|| -> Result<TrialOutcome> {
        let mut command = Command::new(std::env::current_exe()?);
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

impl<W: Write> Recorder<'_, W> {
    fn record(
        &mut self,
        round: usize,
        scenario_index: usize,
        mode: Measurement,
        engine: Engine,
    ) -> Result<Option<f64>> {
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
        let (seed_copy_ns, outcome) = trial(
            run_dir.path(),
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
        let rate = sample.as_ref().and_then(|sample| {
            let rate = sample.measured.successes as f64 * 1e9 / sample.wall_ns.max(1) as f64;
            let valid = error.is_none()
                && sample.verified
                && sample.measured.valid()
                && sample.warmup.valid();
            eprintln!(
                "{engine:?} {:?} {} {:?} {mode:?}: {rate:.2} requests/s, valid={valid}",
                scenario.family, scenario.connections, scenario.workset
            );
            valid.then_some(rate)
        });
        if let Some(error) = &error {
            eprintln!("{engine:?} failed: {error}");
        }
        let baseline_configuration = match engine {
            Engine::Mqldb if manifest.mmdb_candidate => {
                "experimental MMDB WalSync; serializable validation and grouped commits"
            }
            Engine::Mqldb => "redb Immediate; FIFO bounded admission",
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
                close_ns,
                file_peak_bytes,
                final_file_bytes,
                sample,
                error,
            },
        )?;
        writer.write_all(b"\n")?;
        writer.flush()?;
        Ok(rate)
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
        warmup_seconds: if smoke { 0.1 } else { 30.0 },
        measure_seconds: if smoke { 0.5 } else { 180.0 },
        rounds: if smoke { 1 } else { 12 },
        request_timeout_ms: 2_000,
        retry_limit: 32,
        trial_timeout_seconds: if smoke { 60 } else { 1800 },
        scenarios,
        mmdb_candidate: false,
        purpose: if smoke {
            "diagnostic".into()
        } else {
            "uncalibrated".into()
        },
    }
}

fn write_json_new(path: &Path, value: &impl Serialize) -> Result<()> {
    let mut file = OpenOptions::new().write(true).create_new(true).open(path)?;
    serde_json::to_writer_pretty(&mut file, value)?;
    file.write_all(b"\n")?;
    Ok(())
}

fn read_manifest(path: &Path) -> Result<(Manifest, String)> {
    let bytes = fs::read(path)?;
    let manifest: Manifest = serde_json::from_slice(&bytes)?;
    manifest.validate().map_err(std::io::Error::other)?;
    Ok((manifest, format!("{:x}", Sha256::digest(bytes))))
}

fn setup_output(directory: &Path, manifest_path: &Path) -> Result<()> {
    fs::create_dir(directory)?;
    fs::copy(manifest_path, directory.join("manifest.json"))?;
    write_json_new(&directory.join("environment.json"), &environment(directory))?;
    Ok(())
}

fn run(manifest_path: &Path, directory: &Path) -> Result<()> {
    let (manifest, hash) = read_manifest(manifest_path)?;
    if manifest.purpose == "uncalibrated" {
        return Err("calibrate the release manifest before formal measurement".into());
    }
    setup_output(directory, manifest_path)?;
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
                    let rate = recorder.record(round, scenario, mode, engine)?;
                    valid &= rate.is_some();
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
    let (mut release, _) = read_manifest(template)?;
    if release.purpose != "uncalibrated" {
        return Err("calibration requires an uncalibrated template".into());
    }
    fs::create_dir(directory)?;
    let mut calibration = release.clone();
    calibration.purpose = "calibration".into();
    calibration.seed ^= 0xe9b1a531d74fc8a3;
    calibration.warmup_seconds = 5.0;
    calibration.measure_seconds = 10.0;
    calibration.rounds = 1;
    let calibration_path = directory.join("manifest.json");
    write_json_new(&calibration_path, &calibration)?;
    write_json_new(&directory.join("environment.json"), &environment(directory))?;
    let (_, hash) = read_manifest(&calibration_path)?;
    let dataset = dataset_digest(calibration.rows, calibration.seed);
    let seeds = Seeds::prepare(&calibration, &calibration_path, directory)?;
    let mut writer = BufWriter::new(File::create_new(directory.join("samples.jsonl"))?);
    let mut recorder = Recorder {
        writer: &mut writer,
        manifest: &calibration,
        manifest_path: &calibration_path,
        seeds: &seeds,
        directory,
        manifest_hash: &hash,
        dataset_hash: &dataset,
    };
    for i in 0..calibration.scenarios.len() {
        let mut minimum = f64::INFINITY;
        for engine in Engine::ALL {
            let rate = recorder
                .record(0, i, Measurement::Throughput, engine)?
                .ok_or("invalid calibration trial")?;
            minimum = minimum.min(rate);
        }
        if minimum < 1.0 {
            return Err("calibration throughput too low".into());
        }
        let offered = (minimum * 0.7).floor().max(1.0);
        release.scenarios[i].offered_rate = offered;
        release.scenarios[i].minimum_requests =
            (offered * release.measure_seconds * 0.9).floor().max(100.0) as usize;
    }
    release.purpose = "release".into();
    write_json_new(final_manifest, &release)
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let path = |s: &std::ffi::OsStr| PathBuf::from(s);
    match args.as_slice() {
        [command, file, engine, destination] if command == "__seed" => {
            let (manifest, _) = read_manifest(&path(file))?;
            seed_database(&manifest, Engine::parse(engine.to_string_lossy().as_ref()).map_err(std::io::Error::other)?, &path(destination))?;
            Ok(())
        }
        [command, file, scenario, engine, mode, seed, database, outcome] if command == "__trial" => {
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
        [command, template, directory, result] if command == "calibrate" => calibrate(&path(template), &path(directory), &path(result)),
        _ => Err("usage: mqldb-benchmarks manifest FILE | smoke-manifest FILE | calibrate TEMPLATE OUT_DIR MANIFEST | run MANIFEST OUT_DIR".into()),
    }
}
