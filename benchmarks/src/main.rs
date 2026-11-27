//! Reproducible local SQL comparisons. Calibration and release data stay separate.

mod adapter;
mod workload;

use std::{
    fs::{self, File, OpenOptions},
    io::{BufWriter, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use serde::Serialize;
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
    sample: Option<Sample>,
    error: Option<String>,
}

fn dataset_digest(rows: usize) -> String {
    // Canonical input sequence for the deterministic dataset generator.
    let mut digest = Sha256::new();
    digest.update(b"mqldb-oltp-dataset-v1");
    let payload = [b'x'; workload::PAYLOAD_SIZE];
    for ordinal in 0..rows {
        digest.update(((ordinal + 1) as u64).to_be_bytes());
        digest.update(((ordinal / workload::ROWS_PER_BUCKET) as u64).to_be_bytes());
        digest.update(100_000_u64.to_be_bytes());
        digest.update(payload);
    }
    format!("{:x}", digest.finalize())
}

fn trial(
    path: &Path,
    manifest: &Manifest,
    scenario: &Scenario,
    engine: Engine,
    mode: Measurement,
    seed: u64,
) -> (u64, std::result::Result<Sample, Failure>) {
    let begin = Instant::now();
    let measured = (|| {
        let database = Database::create(
            engine,
            path,
            manifest.cache_bytes,
            scenario.connections,
            Duration::from_millis(manifest.request_timeout_ms),
        )?;
        workload::seed(&database, manifest.rows)?;
        let init_ns = begin.elapsed().as_nanos() as u64;
        Ok::<_, Failure>((
            init_ns,
            workload::measure(&database, manifest, scenario, mode, seed),
        ))
    })();
    match measured {
        Ok((time, sample)) => (time, sample),
        Err(error) => (begin.elapsed().as_nanos() as u64, Err(error)),
    }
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
        let (initialization_ns, result) = trial(
            &run_dir.path().join("db"),
            manifest,
            scenario,
            engine,
            mode,
            seed,
        );
        let (sample, error, rate) = match result {
            Ok(sample) => {
                let rate = sample.measured.successes as f64 * 1e9 / sample.wall_ns.max(1) as f64;
                let valid = sample.verified && sample.measured.valid() && sample.warmup.valid();
                eprintln!(
                    "{:?} {:?} {} {:?} {:?}: {:.2} requests/s, valid={}",
                    engine,
                    scenario.family,
                    scenario.connections,
                    scenario.workset,
                    mode,
                    rate,
                    valid
                );
                (Some(sample), None, valid.then_some(rate))
            }
            Err(error) => {
                eprintln!("{engine:?} failed: {error}");
                (None, Some(error.to_string()), None)
            }
        };
        let baseline_configuration = match engine {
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
        scenarios,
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
    let dataset = dataset_digest(manifest.rows);
    let mut writer = BufWriter::new(File::create_new(directory.join("samples.jsonl"))?);
    let mut recorder = Recorder {
        writer: &mut writer,
        manifest: &manifest,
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
    calibration.warmup_seconds = 5.0;
    calibration.measure_seconds = 10.0;
    calibration.rounds = 1;
    let calibration_path = directory.join("manifest.json");
    write_json_new(&calibration_path, &calibration)?;
    write_json_new(&directory.join("environment.json"), &environment(directory))?;
    let (_, hash) = read_manifest(&calibration_path)?;
    let dataset = dataset_digest(calibration.rows);
    let mut writer = BufWriter::new(File::create_new(directory.join("samples.jsonl"))?);
    let mut recorder = Recorder {
        writer: &mut writer,
        manifest: &calibration,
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
        [command, file] if command == "manifest" => write_json_new(&path(file), &default_manifest(false)),
        [command, file] if command == "smoke-manifest" => write_json_new(&path(file), &default_manifest(true)),
        [command, manifest, directory] if command == "run" => run(&path(manifest), &path(directory)),
        [command, template, directory, result] if command == "calibrate" => calibrate(&path(template), &path(directory), &path(result)),
        _ => Err("usage: mqldb-benchmarks manifest FILE | smoke-manifest FILE | calibrate TEMPLATE OUT_DIR MANIFEST | run MANIFEST OUT_DIR".into()),
    }
}
