//! Append-only release rounds and interruption-safe seed images.
//!
//! An externally interrupted round is repeated in full with the same inputs.
//! Its original observations are retained. Engine failures never qualify for
//! that retry rule, and no final score input exists until all rounds seal.

use super::*;
use std::collections::BTreeSet;
use std::io::{BufRead, BufReader};

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
struct SeedFile {
    name: String,
    bytes: u64,
    sha256: String,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
struct SeedIndex {
    manifest_sha256: String,
    dataset_sha256: String,
    files: Vec<SeedFile>,
}

fn sync_directory(path: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(path)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

fn publish_json(path: &Path, value: &impl Serialize) -> Result<()> {
    let parent = path.parent().ok_or("journal file has no parent")?;
    let mut file = tempfile::NamedTempFile::new_in(parent)?;
    serde_json::to_writer_pretty(file.as_file_mut(), value)?;
    file.as_file_mut().write_all(b"\n")?;
    file.as_file().sync_all()?;
    file.persist_noclobber(path).map_err(|error| error.error)?;
    sync_directory(parent)
}

fn read_json<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T> {
    Ok(serde_json::from_reader(BufReader::new(File::open(path)?))?)
}

fn index_seeds(root: &Path, manifest: &str, dataset: &str) -> Result<SeedIndex> {
    let mut paths = Vec::new();
    for engine in Engine::ALL {
        let database = root.join(engine.name()).join("db");
        if database.is_dir() {
            for entry in fs::read_dir(&database)? {
                let entry = entry?;
                if !entry.file_type()?.is_file() {
                    return Err("seed database directory must contain ordinary files".into());
                }
                paths.push(entry.path());
            }
        } else {
            paths.push(database.clone());
            for suffix in ["-wal", "-journal"] {
                let mut name = database.as_os_str().to_os_string();
                name.push(suffix);
                let sidecar = PathBuf::from(name);
                if sidecar.try_exists()? {
                    paths.push(sidecar);
                }
            }
        }
    }
    paths.sort();
    let mut files = Vec::new();
    for path in paths {
        let metadata = fs::symlink_metadata(&path)?;
        if !metadata.is_file() {
            return Err("seed image is not a regular file".into());
        }
        files.push(SeedFile {
            name: path
                .strip_prefix(root)?
                .to_str()
                .ok_or("invalid seed name")?
                .to_owned(),
            bytes: metadata.len(),
            sha256: digest_file(&path)?,
        });
    }
    Ok(SeedIndex {
        manifest_sha256: manifest.to_owned(),
        dataset_sha256: dataset.to_owned(),
        files,
    })
}

fn release_seeds(
    manifest: &Manifest,
    manifest_path: &Path,
    directory: &Path,
    manifest_hash: &str,
    dataset_hash: &str,
) -> Result<Seeds> {
    let path = directory.join("seed-images");
    if !path.try_exists()? {
        if directory.join("rounds").try_exists()?
            && fs::read_dir(directory.join("rounds"))?.next().is_some()
        {
            return Err("release seed images are missing after measurements began".into());
        }
        let staged = tempfile::Builder::new()
            .prefix("seed-build-")
            .tempdir_in(directory)?;
        Seeds::prepare_at(manifest, manifest_path, staged.path())?;
        let index = index_seeds(staged.path(), manifest_hash, dataset_hash)?;
        for file in &index.files {
            File::open(staged.path().join(&file.name))?.sync_all()?;
        }
        for engine in Engine::ALL {
            let engine_dir = staged.path().join(engine.name());
            if engine_dir.join("db").is_dir() {
                sync_directory(&engine_dir.join("db"))?;
            }
            sync_directory(&engine_dir)?;
        }
        publish_json(&staged.path().join("index.json"), &index)?;
        sync_directory(staged.path())?;
        fs::rename(staged.path(), &path)?;
        sync_directory(directory)?;
    }
    let expected: SeedIndex = read_json(&path.join("index.json"))?;
    if expected != index_seeds(&path, manifest_hash, dataset_hash)? {
        return Err("closed release seed images changed; do not mix physical reset states".into());
    }
    Ok(Seeds {
        directory: path,
        _temporary: None,
    })
}

#[derive(Deserialize)]
struct TrialSummary {
    manifest_sha256: String,
    dataset_sha256: String,
    round: usize,
    seed: u64,
    scenario: Scenario,
    engine: Engine,
    measurement: Measurement,
    sample: Option<SampleSummary>,
    error: Option<String>,
}

#[derive(Deserialize)]
struct SampleSummary {
    wall_ns: u64,
    verified: bool,
    oracle_sha256: Option<String>,
    warmup: CountsSummary,
    measured: CountsSummary,
}

#[derive(Deserialize)]
struct CountsSummary {
    requests: u64,
    successes: u64,
    attempts: u64,
    retries: u64,
    failed: u64,
    late: u64,
    omitted: u64,
    unknown: u64,
    #[serde(default)]
    capacity_failures: u64,
}

impl CountsSummary {
    fn valid(&self) -> bool {
        self.requests == self.successes
            && self.requests.checked_add(self.retries) == Some(self.attempts)
            && self.failed == 0
            && self.late == 0
            && self.omitted == 0
            && self.unknown == 0
            && self.capacity_failures == 0
    }
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
struct Progress {
    complete_records: usize,
    torn_tail: bool,
}

fn inspect_attempt(
    path: &Path,
    manifest: &Manifest,
    round: usize,
    manifest_hash: &str,
    dataset_hash: &str,
) -> Result<Progress> {
    let mut input = BufReader::new(File::open(path)?);
    let mut line = Vec::new();
    let mut count = 0;
    let mut pair_oracle = None;
    let mut torn_tail = false;
    while input.read_until(b'\n', &mut line)? != 0 {
        let terminated = line.last() == Some(&b'\n');
        if !terminated {
            // Only an unterminated last record can be a torn external write.
            // A complete invalid record is still an engine/protocol failure.
            if serde_json::from_slice::<TrialSummary>(&line).is_err() {
                torn_tail = true;
                break;
            }
        }
        let trial: TrialSummary = serde_json::from_slice(&line)?;
        let scenario_index = count / 6;
        let within = count % 6;
        let expected_mode = if within < 3 {
            Measurement::Throughput
        } else {
            Measurement::Latency
        };
        let scenario = manifest
            .scenarios
            .get(scenario_index)
            .ok_or("extra round observation")?;
        let seed = manifest
            .seed
            .wrapping_add(round as u64)
            .wrapping_mul(0x9e3779b97f4a7c15)
            ^ scenario_index as u64;
        if trial.manifest_sha256 != manifest_hash
            || trial.dataset_sha256 != dataset_hash
            || trial.round != round
            || trial.seed != seed
            || &trial.scenario != scenario
            || trial.engine != engine_order(round)[within % 3]
            || trial.measurement != expected_mode
        {
            return Err(format!("unexpected round {round} observation {count}").into());
        }
        let sample = trial
            .sample
            .filter(|_| trial.error.is_none())
            .ok_or("recorded engine failure; round is not eligible for interruption retry")?;
        let expected_warmup = (scenario.offered_rate * manifest.warmup_seconds).ceil() as u64;
        if !sample.verified
            || sample.wall_ns == 0
            || !sample.warmup.valid()
            || !sample.measured.valid()
            || sample.warmup.requests != expected_warmup
            || sample.measured.successes < scenario.minimum_requests as u64
            || sample.oracle_sha256.as_ref().is_none_or(|digest| {
                digest.len() != 64 || !digest.bytes().all(|byte| byte.is_ascii_hexdigit())
            })
        {
            return Err(format!(
                "invalid measured observation in round {round}; retain it without retry"
            )
            .into());
        }
        if expected_mode == Measurement::Latency {
            let expected = (scenario.offered_rate * manifest.measure_seconds).ceil() as u64;
            if sample.measured.requests != expected {
                return Err("round latency schedule incomplete".into());
            }
            if within == 3 {
                pair_oracle = sample.oracle_sha256;
            } else if pair_oracle != sample.oracle_sha256 {
                return Err("paired round oracle mismatch".into());
            }
        }
        if !terminated {
            torn_tail = true;
            break;
        }
        count += 1;
        line.clear();
    }
    Ok(Progress {
        complete_records: count,
        torn_tail,
    })
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
struct AcceptedRound {
    round: usize,
    attempt: usize,
    records: usize,
    sha256: String,
}

#[derive(Serialize, Deserialize)]
struct InterruptedRound {
    reason: String,
    sha256: String,
    progress: Progress,
}

struct RunContext<'a> {
    manifest: &'a Manifest,
    manifest_path: &'a Path,
    directory: &'a Path,
    manifest_hash: &'a str,
    dataset_hash: &'a str,
    seeds: &'a Seeds,
}

fn check_round_layout(root: &Path) -> Result<()> {
    let mut attempts = BTreeSet::new();
    let mut interruptions = BTreeSet::new();
    for entry in fs::read_dir(root)? {
        let name = entry?.file_name();
        let name = name.to_str().ok_or("invalid round journal filename")?;
        if let Some(number) = name
            .strip_prefix("attempt-")
            .and_then(|value| value.strip_suffix(".jsonl"))
        {
            let index = number.parse::<usize>()?;
            if name != format!("attempt-{index:04}.jsonl") || !attempts.insert(index) {
                return Err("invalid round attempt identity".into());
            }
        } else if let Some(number) = name
            .strip_prefix("interrupted-")
            .and_then(|value| value.strip_suffix(".json"))
        {
            let index = number.parse::<usize>()?;
            if name != format!("interrupted-{index:04}.json") || !interruptions.insert(index) {
                return Err("invalid interruption identity".into());
            }
        }
    }
    if !attempts.iter().copied().eq(0..attempts.len()) || !interruptions.is_subset(&attempts) {
        return Err("round attempt evidence is missing".into());
    }
    for index in 0..attempts.len().saturating_sub(1) {
        if !interruptions.contains(&index) {
            return Err("earlier round attempt lacks interruption evidence".into());
        }
    }
    let accepted = root.join("accepted.json");
    if accepted.try_exists()? {
        let accepted: AcceptedRound = read_json(&accepted)?;
        if attempts.last() != Some(&accepted.attempt) || interruptions.contains(&accepted.attempt) {
            return Err("sealed round attempt layout changed".into());
        }
    }
    Ok(())
}

impl RunContext<'_> {
    fn inspect(&self, path: &Path, round: usize) -> Result<Progress> {
        inspect_attempt(
            path,
            self.manifest,
            round,
            self.manifest_hash,
            self.dataset_hash,
        )
    }

    fn measure_round(&self, round: usize, path: &Path) -> Result<()> {
        let mut writer = BufWriter::new(File::create_new(path)?);
        sync_directory(path.parent().ok_or("missing round path parent")?)?;
        for scenario in 0..self.manifest.scenarios.len() {
            for mode in [Measurement::Throughput, Measurement::Latency] {
                let mut valid = true;
                for engine in engine_order(round) {
                    let status = Recorder {
                        writer: &mut writer,
                        manifest: self.manifest,
                        manifest_path: self.manifest_path,
                        seeds: self.seeds,
                        directory: self.directory,
                        manifest_hash: self.manifest_hash,
                        dataset_hash: self.dataset_hash,
                    }
                    .record(round, scenario, mode, engine)?;
                    writer.flush()?;
                    writer.get_ref().sync_data()?;
                    valid &= matches!(status, TrialStatus::Valid { .. });
                }
                if !valid {
                    return Err(
                        "invalid release trial; its complete engine pairing has been retained"
                            .into(),
                    );
                }
            }
        }
        writer.flush()?;
        writer.get_ref().sync_all()?;
        Ok(())
    }

    fn round(&self, round: usize, reason: Option<&str>) -> Result<(AcceptedRound, PathBuf)> {
        let root = self.directory.join("rounds").join(format!("{round:04}"));
        fs::create_dir_all(&root)?;
        sync_directory(root.parent().ok_or("missing rounds directory")?)?;
        sync_directory(self.directory)?;
        check_round_layout(&root)?;
        let accepted_path = root.join("accepted.json");
        let expected_records = self.manifest.scenarios.len() * 6;
        let mut attempt = 0;
        loop {
            let path = root.join(format!("attempt-{attempt:04}.jsonl"));
            let interrupted = root.join(format!("interrupted-{attempt:04}.json"));
            let mut measured_now = false;
            if !path.try_exists()? {
                if accepted_path.try_exists()? || interrupted.try_exists()? {
                    return Err("round journal is missing its observation file".into());
                }
                self.measure_round(round, &path)?;
                measured_now = true;
            }
            let progress = self.inspect(&path, round)?;
            let hash = digest_file(&path)?;
            if progress.complete_records == expected_records && !progress.torn_tail {
                let accepted = AcceptedRound {
                    round,
                    attempt,
                    records: expected_records,
                    sha256: hash,
                };
                if interrupted.try_exists()? {
                    return Err("complete round was marked interrupted".into());
                }
                if accepted_path.try_exists()? {
                    if read_json::<AcceptedRound>(&accepted_path)? != accepted {
                        return Err("accepted round evidence changed".into());
                    }
                } else {
                    publish_json(&accepted_path, &accepted)?;
                }
                check_round_layout(&root)?;
                return Ok((accepted, path));
            }
            if measured_now {
                return Err("new round completed without a complete observation matrix".into());
            }
            if interrupted.try_exists()? {
                let previous: InterruptedRound = read_json(&interrupted)?;
                if previous.sha256 != hash
                    || previous.progress != progress
                    || previous.reason.trim().is_empty()
                {
                    return Err("interrupted round evidence changed".into());
                }
            } else {
                if accepted_path.try_exists()? {
                    return Err("accepted round became incomplete".into());
                }
                let reason = reason.filter(|value| !value.trim().is_empty()).ok_or(
                    "incomplete round; resume requires a documented external interruption",
                )?;
                publish_json(
                    &interrupted,
                    &InterruptedRound {
                        reason: reason.to_owned(),
                        sha256: hash,
                        progress,
                    },
                )?;
            }
            attempt += 1;
        }
    }
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct Completion {
    manifest_sha256: String,
    dataset_sha256: String,
    samples_sha256: String,
    rounds: Vec<AcceptedRound>,
}

pub(super) fn run(manifest_path: &Path, directory: &Path, reason: Option<&str>) -> Result<()> {
    let (manifest, hash) = read_manifest(manifest_path)?;
    let formal = manifest.purpose == "release";
    if !formal && manifest.purpose != "journal_smoke" {
        return Err(
            "only release or explicitly labeled journal smoke trials can use the round journal"
                .into(),
        );
    }
    if formal {
        manifest.validate_release().map_err(std::io::Error::other)?;
    }
    let registered = manifest_committed(manifest_path)?;
    let parent = scratch_parent(directory, reason.is_some())?;
    let env = environment(&parent, registered);
    if formal {
        let calibration = manifest
            .calibration
            .as_ref()
            .ok_or("missing calibration evidence")?;
        if !registered
            || !env.worktree_state.is_empty()
            || env.build_tree_state != "clean"
            || env.build_profile != "release"
            || env.binary_sha256 == "unavailable"
            || env.build_revision != env.revision
            || !native_checkout_matches(&env)
            || calibration.registered_config_sha256 != release_configuration_digest(&manifest)?
            || calibration.platform_fingerprint != platform_fingerprint(&env)?
            || calibration.accepted_latency_manifests.len() != manifest.scenarios.len()
            || !calibration_source_matches(&calibration.source_revision, manifest_path)?
        {
            return Err(
                "release trials require the registered calibrated manifest and matching build"
                    .into(),
            );
        }
    }
    if reason.is_none() {
        setup_output(directory, manifest_path, registered)?;
        File::open(directory.join("manifest.json"))?.sync_all()?;
        File::open(directory.join("environment.json"))?.sync_all()?;
        sync_directory(directory)?;
    }
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(directory.join("runner.lock"))?;
    lock.try_lock()
        .map_err(|error| format!("another release runner owns the output: {error}"))?;
    let child = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(directory.join("child.lock"))?;
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match child.try_lock() {
            Ok(()) => break,
            Err(error) if Instant::now() >= deadline => {
                return Err(format!("a previous benchmark child remains active: {error}").into());
            }
            Err(_) => thread::sleep(Duration::from_millis(50)),
        }
    }
    drop(child);
    let manifest_copy = directory.join("manifest.json");
    if digest_file(&manifest_copy)? != hash
        || read_json::<serde_json::Value>(&directory.join("environment.json"))?
            != serde_json::to_value(environment(directory, registered))?
    {
        return Err("release manifest, executable, or measurement environment changed".into());
    }

    let dataset = dataset_digest(manifest.rows, manifest.seed);
    let seeds = release_seeds(&manifest, &manifest_copy, directory, &hash, &dataset)?;
    let ctx = RunContext {
        manifest: &manifest,
        manifest_path: &manifest_copy,
        directory,
        manifest_hash: &hash,
        dataset_hash: &dataset,
        seeds: &seeds,
    };
    let mut accepted = Vec::new();
    let mut paths = Vec::new();
    for round in 0..manifest.rounds {
        let (marker, path) = ctx.round(round, reason)?;
        accepted.push(marker);
        paths.push(path);
        eprintln!(
            "Sealed {} round {}/{}",
            manifest.purpose,
            round + 1,
            manifest.rounds
        );
    }
    let seed_index: SeedIndex = read_json(&seeds.directory.join("index.json"))?;
    if seed_index != index_seeds(&seeds.directory, &hash, &dataset)? {
        return Err("release seed images changed during measurements".into());
    }
    let mut combined = tempfile::NamedTempFile::new_in(directory)?;
    for path in paths {
        std::io::copy(&mut File::open(path)?, combined.as_file_mut())?;
    }
    combined.as_file().sync_all()?;
    let completion = Completion {
        manifest_sha256: hash,
        dataset_sha256: dataset,
        samples_sha256: digest_file(combined.path())?,
        rounds: accepted,
    };
    let samples = directory.join("samples.jsonl");
    if samples.try_exists()? {
        if digest_file(&samples)? != completion.samples_sha256 {
            return Err("published release samples changed".into());
        }
    } else {
        combined
            .persist_noclobber(&samples)
            .map_err(|error| error.error)?;
        sync_directory(directory)?;
    }
    let marker = directory.join("release-complete.json");
    if marker.try_exists()? {
        if read_json::<Completion>(&marker)? != completion {
            return Err("release completion evidence changed".into());
        }
    } else {
        publish_json(&marker, &completion)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn example() -> (Manifest, Vec<serde_json::Value>) {
        let mut manifest = default_manifest(true);
        manifest.scenarios.truncate(1);
        manifest.warmup_seconds = 0.1;
        manifest.measure_seconds = 0.2;
        let scenario = &manifest.scenarios[0];
        let seed = manifest.seed.wrapping_mul(0x9e3779b97f4a7c15);
        let counts = |requests| json!({"requests":requests,"successes":requests,"attempts":requests,"retries":0,"failed":0,"late":0,"omitted":0,"unknown":0,"capacity_failures":0});
        let records=[Measurement::Throughput,Measurement::Latency].into_iter().flat_map(|mode| {
            engine_order(0).into_iter().map(move |engine|json!({
                "manifest_sha256":"manifest","dataset_sha256":"dataset","round":0,"seed":seed,"scenario":scenario,"engine":engine,"measurement":mode,"error":null,
                "sample":{"wall_ns":200_000_000,"verified":true,"oracle_sha256":"a".repeat(64),"warmup":counts(10),"measured":counts(20)}
            }))
        }).collect();
        (manifest, records)
    }

    fn write_records(path: &Path, records: &[serde_json::Value]) -> Result<()> {
        let mut file = File::create_new(path)?;
        for record in records {
            serde_json::to_writer(&mut file, record)?;
            file.write_all(b"\n")?;
        }
        Ok(())
    }

    #[test]
    fn interrupted_attempt_is_retained_and_complete_attempt_is_sealed() -> Result<()> {
        let (manifest, records) = example();
        let root = tempfile::tempdir()?;
        let round_dir = root.path().join("rounds/0000");
        fs::create_dir_all(&round_dir)?;
        let initial = round_dir.join("attempt-0000.jsonl");
        write_records(&initial, &records[..2])?;
        OpenOptions::new()
            .append(true)
            .open(&initial)?
            .write_all(b"{\"sample\":")?;
        let progress = inspect_attempt(&initial, &manifest, 0, "manifest", "dataset")?;
        assert_eq!(
            progress,
            Progress {
                complete_records: 2,
                torn_tail: true
            }
        );
        publish_json(
            &round_dir.join("interrupted-0000.json"),
            &InterruptedRound {
                reason: "runner interrupted externally".into(),
                sha256: digest_file(&initial)?,
                progress,
            },
        )?;
        let second = round_dir.join("attempt-0001.jsonl");
        write_records(&second, &records)?;
        let seeds = Seeds {
            directory: root.path().join("seed-images"),
            _temporary: None,
        };
        let ctx = RunContext {
            manifest: &manifest,
            manifest_path: root.path(),
            directory: root.path(),
            manifest_hash: "manifest",
            dataset_hash: "dataset",
            seeds: &seeds,
        };
        let (accepted, path) = ctx.round(0, Some("runner interrupted externally"))?;
        assert_eq!((accepted.attempt, accepted.records), (1, 6));
        assert_eq!(path, second);
        assert!(initial.is_file());
        let (again, _) = ctx.round(0, None)?;
        assert_eq!(again, accepted);
        Ok(())
    }

    #[test]
    fn engine_errors_and_unterminated_complete_records_do_not_seal() -> Result<()> {
        let (manifest, mut records) = example();
        let root = tempfile::tempdir()?;
        let path = root.path().join("engine-error.jsonl");
        records[0]["error"] = json!("native failure");
        write_records(&path, &records[..1])?;
        assert!(inspect_attempt(&path, &manifest, 0, "manifest", "dataset").is_err());
        let (_, records) = example();
        let path = root.path().join("missing-newline.jsonl");
        write_records(&path, &records[..5])?;
        serde_json::to_writer(OpenOptions::new().append(true).open(&path)?, &records[5])?;
        assert_eq!(
            inspect_attempt(&path, &manifest, 0, "manifest", "dataset")?,
            Progress {
                complete_records: 5,
                torn_tail: true
            }
        );
        Ok(())
    }

    #[test]
    fn missing_earlier_attempt_is_rejected_before_any_new_measurement() -> Result<()> {
        let root = tempfile::tempdir()?;
        File::create_new(root.path().join("attempt-0001.jsonl"))?;
        assert!(check_round_layout(root.path()).is_err());
        File::create_new(root.path().join("attempt-0000.jsonl"))?;
        assert!(check_round_layout(root.path()).is_err());
        Ok(())
    }

    #[test]
    fn physical_seed_digest_detects_changed_sidecar_and_file_contents() -> Result<()> {
        let root = tempfile::tempdir()?;
        for engine in Engine::ALL {
            let base = root.path().join(engine.name());
            fs::create_dir(&base)?;
            if engine == Engine::Mqldb {
                fs::create_dir(base.join("db"))?;
                fs::write(base.join("db/data.sst"), b"rows")?;
            } else {
                fs::write(base.join("db"), b"rows")?;
            }
        }
        let original = index_seeds(root.path(), "manifest", "dataset")?;
        fs::write(root.path().join("sqlite/db-wal"), b"wal")?;
        assert_ne!(index_seeds(root.path(), "manifest", "dataset")?, original);
        fs::remove_file(root.path().join("sqlite/db-wal"))?;
        fs::write(root.path().join("mqldb/db/data.sst"), b"edit")?;
        assert_ne!(index_seeds(root.path(), "manifest", "dataset")?, original);
        Ok(())
    }
}
