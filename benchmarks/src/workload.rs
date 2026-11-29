//! Deterministic request generation and public SQL work with known outcomes.

use std::{
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use crate::adapter::{Arg, Database, Failure, Result, Stmt, Worker};
use serde::{Deserialize, Serialize};

pub const ROWS_PER_BUCKET: usize = 64;
pub const PAYLOAD_SIZE: usize = 256;
const INITIAL_VALUE: i32 = 100_000;
pub(crate) fn payload(seed: u64, id: i32) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(PAYLOAD_SIZE);
    write!(out, "{:08x}", id as u32).unwrap();
    let mut rng = Rng(seed ^ (id as u64).wrapping_mul(0x9e3779b97f4a7c15));
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    while out.len() < PAYLOAD_SIZE {
        let mut bits = rng.next();
        for _ in 0..10 {
            if out.len() == PAYLOAD_SIZE {
                break;
            }
            out.push(ALPHABET[(bits & 63) as usize] as char);
            bits >>= 6;
        }
    }
    out
}

fn payload_matches(value: &str, seed: u64, id: i32) -> bool {
    if value.len() != PAYLOAD_SIZE {
        return false;
    }
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for (i, &byte) in value.as_bytes()[..8].iter().enumerate() {
        if byte != HEX[((id as u32 >> (28 - 4 * i)) & 15) as usize] {
            return false;
        }
    }
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut rng = Rng(seed ^ (id as u64).wrapping_mul(0x9e3779b97f4a7c15));
    for bytes in value.as_bytes()[8..].chunks(10) {
        let mut bits = rng.next();
        for &byte in bytes {
            if byte != ALPHABET[(bits & 63) as usize] {
                return false;
            }
            bits >>= 6;
        }
    }
    true
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Family {
    Point,
    Range,
    SingleWrite,
    BatchWrite,
    ReadHeavy,
    TransferMix,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Workset {
    Resident,
    Large,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Scenario {
    pub family: Family,
    pub connections: usize,
    pub workset: Workset,
    pub offered_rate: f64,
    pub minimum_requests: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Manifest {
    pub seed: u64,
    pub rows: usize,
    pub hot_rows: usize,
    pub cache_bytes: usize,
    /// Warm the closed seed copy in the OS page cache, not engine buffers.
    #[serde(default)]
    pub prewarm_files: bool,
    /// Optional common FIFO writer admission for the native single-writer baselines.
    #[serde(default)]
    pub baseline_fair_writes: bool,
    pub warmup_seconds: f64,
    pub measure_seconds: f64,
    pub rounds: usize,
    pub request_timeout_ms: u64,
    #[serde(default = "default_native_wait")]
    pub native_wait_ms: u64,
    pub retry_limit: u32,
    #[serde(default = "default_spin_window")]
    pub pace_spin_us: u64,
    #[serde(default = "default_trial_timeout")]
    pub trial_timeout_seconds: u64,
    pub scenarios: Vec<Scenario>,
    pub purpose: String,
    pub storage_engine: String,
}

fn default_trial_timeout() -> u64 {
    1_800
}

fn default_native_wait() -> u64 {
    20
}

fn default_spin_window() -> u64 {
    70
}

impl Manifest {
    pub fn validate(&self) -> std::result::Result<(), String> {
        if self.rounds != 1 || self.scenarios.len() != 1 || self.purpose != "resource_round" {
            return Err(
                "expected a resource_round manifest with exactly one round and one scenario".into(),
            );
        }
        if self.storage_engine != "mmdb" {
            return Err("manifest requires storage_engine=mmdb".into());
        }
        if !(2..=i32::MAX as usize).contains(&self.rows)
            || !(2..=self.rows).contains(&self.hot_rows)
            || self.cache_bytes == 0
            || self.request_timeout_ms == 0
            || self.native_wait_ms == 0
            || self.native_wait_ms > self.request_timeout_ms
            || self.pace_spin_us > 1000
            || self.trial_timeout_seconds == 0
            || self.trial_timeout_seconds > 86_400
            || !self.measure_seconds.is_finite()
            || self.measure_seconds <= 0.0
            || self.measure_seconds > 86400.0
            || !self.warmup_seconds.is_finite()
            || self.warmup_seconds < 0.0
            || self.warmup_seconds > 86400.0
        {
            return Err("invalid manifest parameters".into());
        }
        let scenario = &self.scenarios[0];
        // Request ledger IDs reserve 15 bits for the worker and 47 for its ordinal.
        if scenario.connections == 0
            || scenario.connections > 1 << 15
            || scenario.minimum_requests == 0
            || !scenario.offered_rate.is_finite()
            || scenario.offered_rate <= 0.0
            || scenario.minimum_requests as f64
                > (scenario.offered_rate * self.measure_seconds).ceil()
            || (scenario.offered_rate * self.measure_seconds.max(self.warmup_seconds)
                / scenario.connections as f64)
                >= (1_u64 << 47) as f64
        {
            return Err("invalid benchmark scenario".into());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Measurement {
    Throughput,
    Latency,
}

impl Measurement {
    pub fn name(self) -> &'static str {
        match self {
            Self::Throughput => "throughput",
            Self::Latency => "latency",
        }
    }
    pub fn parse(name: &str) -> std::result::Result<Self, String> {
        match name {
            "throughput" => Ok(Self::Throughput),
            "latency" => Ok(Self::Latency),
            _ => Err(format!("unknown measurement {name:?}")),
        }
    }
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut value = self.0;
        value = (value ^ (value >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94d049bb133111eb);
        value ^ (value >> 31)
    }
}

#[derive(Clone)]
enum Operation {
    Read(i32),
    Range(i32),
    Increment(i32),
    Batch([i32; 16]),
    Transfer {
        source: i32,
        destination: i32,
        ledger: i64,
    },
}

struct Effect {
    rows: u64,
    delta: i64,
    ledger: u64,
}

impl Operation {
    fn is_write(&self) -> bool {
        matches!(
            self,
            Self::Increment(_) | Self::Batch(_) | Self::Transfer { .. }
        )
    }
    fn generate(family: Family, rng: &mut Rng, active_rows: usize, ledger: i64) -> Self {
        let key = |rng: &mut Rng| (rng.next() % active_rows as u64 + 1) as i32;
        // Stagger exact request-count mixes across connections.
        let slot = ((ledger as u64 & ((1_u64 << 47) - 1)) + ((ledger as u64) >> 48)) as usize;
        match family {
            Family::Point => Self::Read(key(rng)),
            Family::Range => {
                Self::Range((rng.next() % active_rows.div_ceil(ROWS_PER_BUCKET) as u64) as i32)
            }
            Family::SingleWrite => Self::Increment(key(rng)),
            Family::BatchWrite => Self::Batch(std::array::from_fn(|_| key(rng))),
            Family::ReadHeavy if slot % 20 != 19 => Self::Read(key(rng)),
            Family::ReadHeavy => Self::Increment(key(rng)),
            Family::TransferMix if slot.is_multiple_of(2) => Self::Read(key(rng)),
            Family::TransferMix => {
                let source = key(rng);
                let mut destination = key(rng);
                if source == destination {
                    destination = (source as usize % active_rows + 1) as i32;
                }
                Self::Transfer {
                    source,
                    destination,
                    ledger,
                }
            }
        }
    }

    fn run(
        &self,
        worker: &mut dyn Worker,
        total_rows: usize,
        seed: u64,
        deadline: Instant,
    ) -> Result<Effect> {
        let _permit = if self.is_write() {
            worker.admit_writer(deadline)?
        } else {
            None
        };
        let mut effect = Effect {
            rows: 0,
            delta: 0,
            ledger: 0,
        };
        match self {
            Self::Read(id) => {
                let mut visited = 0;
                worker.query(
                    Stmt::Point,
                    &[Arg::Integer(*id)],
                    true,
                    &mut |actual, payload| {
                        visited += 1;
                        if actual != *id as i64
                            || !payload.is_some_and(|value| payload_matches(value, seed, *id))
                        {
                            Err(Failure::invalid(
                                "primary-key query returned the wrong result",
                            ))
                        } else {
                            Ok(())
                        }
                    },
                )?;
                require_count(visited, 1)?;
                effect.rows = 1;
            }
            Self::Range(bucket) => {
                let first = *bucket as usize * ROWS_PER_BUCKET + 1;
                let count = 20.min(total_rows - first + 1);
                let mut visited = 0;
                worker.query(
                    Stmt::Range,
                    &[Arg::Integer(*bucket)],
                    false,
                    &mut |actual, _| {
                        let expected = first + visited;
                        visited += 1;
                        if actual != expected as i64 {
                            Err(Failure::invalid(
                                "index range returned an out-of-order or incorrect row",
                            ))
                        } else {
                            Ok(())
                        }
                    },
                )?;
                require_count(visited as u64, count as u64)?;
                effect.rows = visited as u64;
            }
            Self::Increment(id) => {
                require_count(worker.execute(Stmt::Increment, &[Arg::Integer(*id)])?, 1)?;
                effect.rows = 1;
                effect.delta = 1;
            }
            Self::Batch(ids) => {
                transaction(worker, |worker| {
                    for id in ids {
                        require_count(
                            worker.execute(Stmt::BatchIncrement, &[Arg::Integer(*id)])?,
                            1,
                        )?;
                    }
                    Ok(())
                })?;
                effect.rows = 16;
                effect.delta = 16;
            }
            Self::Transfer {
                source,
                destination,
                ledger,
            } => {
                transaction(worker, |worker| {
                    require_count(
                        worker.execute(Stmt::Decrement, &[Arg::Integer(*source)])?,
                        1,
                    )?;
                    require_count(
                        worker.execute(Stmt::Increment, &[Arg::Integer(*destination)])?,
                        1,
                    )?;
                    require_count(
                        worker.execute(
                            Stmt::Ledger,
                            &[
                                Arg::BigInt(*ledger),
                                Arg::Integer(*source),
                                Arg::Integer(*destination),
                            ],
                        )?,
                        1,
                    )?;
                    Ok(())
                })?;
                effect.rows = 3;
                effect.ledger = 1;
            }
        }
        Ok(effect)
    }
}

fn require_count(actual: u64, expected: u64) -> Result<()> {
    if actual != expected {
        Err(Failure::invalid(format!(
            "expected {expected} rows, got {actual}"
        )))
    } else {
        Ok(())
    }
}

fn transaction(
    worker: &mut dyn Worker,
    run: impl FnOnce(&mut dyn Worker) -> Result<()>,
) -> Result<()> {
    worker.execute(Stmt::Begin, &[])?;
    if let Err(mut error) = run(worker) {
        if let Err(rollback) = worker.execute(Stmt::Rollback, &[]) {
            error.retryable = false;
            error.uncertain = true;
            error.message = format!("{}; rollback: {}", error.message, rollback.message);
        }
        return Err(error);
    }
    match worker.execute(Stmt::Commit, &[]) {
        Ok(_) => Ok(()),
        Err(mut error) => {
            if error.retryable && !error.uncertain && !error.rolled_back {
                if let Err(rollback) = worker.execute(Stmt::Rollback, &[]) {
                    error.uncertain = true;
                    error.retryable = false;
                    error.message = format!("{}; rollback: {}", error.message, rollback.message);
                }
            } else if !error.rolled_back {
                // Do not retry a commit with an indeterminate outcome.
                error.uncertain = true;
                error.retryable = false;
            }
            Err(error)
        }
    }
}

pub fn seed(database: &Database, rows: usize, seed: u64) -> Result<()> {
    database.worker(|worker| {
        for first in (0..rows).step_by(1024) {
            transaction(worker, |worker| {
                for ordinal in first..(first + 1024).min(rows) {
                    require_count(
                        worker.execute(
                            Stmt::Seed,
                            &[
                                Arg::Integer(ordinal as i32 + 1),
                                Arg::Integer((ordinal / ROWS_PER_BUCKET) as i32),
                                Arg::Integer(INITIAL_VALUE),
                                Arg::Text(&payload(seed, ordinal as i32 + 1)),
                            ],
                        )?,
                        1,
                    )?;
                }
                Ok(())
            })?;
        }
        Ok(())
    })?;
    database.checkpoint()
}

const DENSE_LATENCY_LIMIT: usize = 65_536;

/// Exact nanosecond histogram. Short requests are counted without allocation,
/// and longer observations retain their original duration.
#[derive(Default, Debug)]
struct Latencies {
    dense: Vec<u64>,
    sparse: std::collections::BTreeMap<u64, u64>,
}

impl Latencies {
    fn new() -> Self {
        Self {
            dense: vec![0; DENSE_LATENCY_LIMIT],
            sparse: Default::default(),
        }
    }

    fn record(&mut self, ns: u64) {
        if ns < DENSE_LATENCY_LIMIT as u64 {
            self.dense[ns as usize] += 1;
        } else {
            *self.sparse.entry(ns).or_default() += 1;
        }
    }

    fn merge(&mut self, other: Self) {
        if !other.dense.is_empty() {
            if self.dense.is_empty() {
                self.dense = other.dense;
            } else {
                for (a, b) in self.dense.iter_mut().zip(other.dense) {
                    *a += b;
                }
            }
        }
        for (ns, count) in other.sparse {
            *self.sparse.entry(ns).or_default() += count;
        }
    }

    fn buckets(&self) -> Vec<[u64; 2]> {
        self.dense
            .iter()
            .enumerate()
            .filter(|(_, count)| **count != 0)
            .map(|(ns, count)| [ns as u64, *count])
            .chain(self.sparse.iter().map(|(ns, count)| [*ns, *count]))
            .collect()
    }
}

// Only rejected or omitted ordinals need an audit trail. Per-worker RNG order
// includes these requests, so replay must generate their keys before skipping.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum NoCommit {
    Failed,
    Omitted,
}

#[derive(Debug, Serialize, Deserialize)]
struct NoCommitSpan {
    start: u64,
    end: u64,
    reason: NoCommit,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct WorkerExceptions {
    worker: usize,
    warmup: Vec<NoCommitSpan>,
    measured: Vec<NoCommitSpan>,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct LateCompletion {
    worker: usize,
    ordinal: u64,
    attempts: u64,
    elapsed_ns: u64,
    phase_offset_ns: u64,
}

#[derive(Default, Debug, Serialize, Deserialize)]
pub struct Counts {
    pub requests: u64,
    pub successes: u64,
    pub confirmed_rows: u64,
    pub attempts: u64,
    pub retries: u64,
    pub failed: u64,
    pub capacity_failures: u64,
    pub late: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    slowest_late: Option<LateCompletion>,
    pub unknown: u64,
    pub omitted: u64,
    pub delta: i64,
    pub ledger: u64,
    pub errors: Vec<String>,
    pub latency_histogram: Vec<[u64; 2]>,
    #[serde(skip)]
    live_latency: Latencies,
    #[serde(skip)]
    no_commit: Vec<NoCommitSpan>,
}

impl Counts {
    fn merge(&mut self, other: Self) {
        self.requests += other.requests;
        self.successes += other.successes;
        self.confirmed_rows += other.confirmed_rows;
        self.attempts += other.attempts;
        self.retries += other.retries;
        self.failed += other.failed;
        self.capacity_failures += other.capacity_failures;
        self.late += other.late;
        if let Some(sample) = other.slowest_late {
            self.retain_slowest_late(sample);
        }
        self.unknown += other.unknown;
        self.omitted += other.omitted;
        self.delta += other.delta;
        self.ledger += other.ledger;
        self.errors.extend(other.errors);
        self.errors.truncate(16);
        self.live_latency.merge(other.live_latency);
    }

    fn retain_slowest_late(&mut self, sample: LateCompletion) {
        if self.slowest_late.as_ref().is_none_or(|old| {
            sample.elapsed_ns > old.elapsed_ns
                || (sample.elapsed_ns == old.elapsed_ns
                    && (sample.worker, sample.ordinal) < (old.worker, old.ordinal))
        }) {
            self.slowest_late = Some(sample);
        }
    }

    fn record_noncommit(&mut self, ordinal: u64, reason: NoCommit) {
        if let Some(last) = self.no_commit.last_mut()
            && last.end == ordinal
            && last.reason == reason
        {
            last.end += 1;
        } else {
            self.no_commit.push(NoCommitSpan {
                start: ordinal,
                end: ordinal + 1,
                reason,
            });
        }
    }

    fn error(&mut self, error: Failure, ordinal: u64) {
        if error.uncertain {
            self.unknown += 1;
        } else {
            self.failed += 1;
            self.record_noncommit(ordinal, NoCommit::Failed);
            if error.retryable {
                self.capacity_failures += 1;
            }
        }
        if self.errors.len() < 16 {
            self.errors.push(error.message);
        }
    }

    pub fn valid(&self) -> bool {
        self.requests == self.successes
            && self.requests.checked_add(self.retries) == Some(self.attempts)
            && self.late == 0
            && self.failed == 0
            && self.omitted == 0
            && self.unknown == 0
    }
}

struct Phase {
    start: Instant,
    end: Instant,
    mode: Measurement,
    warmup: bool,
}

impl Phase {
    fn late_completion(
        &self,
        arrival: Instant,
        deadline: Instant,
        checked_at: Instant,
        worker: usize,
        ordinal: u64,
        retries: u32,
    ) -> Option<LateCompletion> {
        (checked_at > deadline).then(|| LateCompletion {
            worker,
            ordinal,
            attempts: u64::from(retries) + 1,
            elapsed_ns: (checked_at - arrival).as_nanos() as u64,
            phase_offset_ns: (checked_at - self.start).as_nanos() as u64,
        })
    }
}

struct WorkerResult {
    warmup: Counts,
    measured: Counts,
    finished: Instant,
    disconnected: Instant,
}

fn run_phase(
    worker: &mut dyn Worker,
    manifest: &Manifest,
    scenario: &Scenario,
    phase: Phase,
    round_seed: u64,
    id: usize,
) -> Counts {
    let mut counts = Counts::default();
    if phase.mode == Measurement::Latency && !phase.warmup {
        counts.live_latency = Latencies::new();
    }
    let active_rows = if scenario.workset == Workset::Resident {
        manifest.hot_rows
    } else {
        manifest.rows
    };
    let mut rng = Rng(round_seed ^ (id as u64).wrapping_mul(0xd6e8feb86659fd93));
    let mut ordinal = 0_u64;
    let timeout = Duration::from_millis(manifest.request_timeout_ms);
    let seconds = if phase.warmup {
        manifest.warmup_seconds
    } else {
        manifest.measure_seconds
    };
    let arrival_count = (seconds * scenario.offered_rate).ceil() as u64;
    let spin = Duration::from_micros(manifest.pace_spin_us);
    sleep_until(phase.start, spin);
    loop {
        let arrival = match phase.mode {
            Measurement::Throughput => {
                if Instant::now() >= phase.end {
                    break;
                }
                Instant::now()
            }
            Measurement::Latency => {
                let index = id as u64 + ordinal * scenario.connections as u64;
                if index >= arrival_count {
                    break;
                }
                let arrival =
                    phase.start + Duration::from_secs_f64(index as f64 / scenario.offered_rate);
                sleep_until(arrival, spin);
                arrival
            }
        };
        let deadline = arrival + timeout;
        let ledger = ((id as i64) << 48) | ((phase.warmup as i64) << 47) | ordinal as i64;
        let request_ordinal = ordinal;
        ordinal += 1;
        counts.requests += 1;
        let operation = Operation::generate(scenario.family, &mut rng, active_rows, ledger);
        if Instant::now() >= deadline {
            counts.omitted += 1;
            counts.record_noncommit(request_ordinal, NoCommit::Omitted);
            continue;
        }
        let mut retries = 0;
        loop {
            counts.attempts += 1;
            match operation.run(worker, manifest.rows, manifest.seed, deadline) {
                Ok(effect) => {
                    counts.successes += 1;
                    counts.confirmed_rows += effect.rows;
                    counts.delta += effect.delta;
                    counts.ledger += effect.ledger;
                    let checked_at = Instant::now();
                    if phase.mode == Measurement::Latency && !phase.warmup {
                        counts
                            .live_latency
                            .record(arrival.elapsed().as_nanos().max(1) as u64);
                    }
                    if let Some(sample) = phase.late_completion(
                        arrival,
                        deadline,
                        checked_at,
                        id,
                        request_ordinal,
                        retries,
                    ) {
                        counts.late += 1;
                        counts.retain_slowest_late(sample);
                    }
                    break;
                }
                Err(error)
                    if error.retryable
                        && !error.uncertain
                        && retries < manifest.retry_limit
                        && Instant::now() < deadline =>
                {
                    // The same deterministic jitter and deadline policy is
                    // used for every engine; do not synchronize retry waves.
                    let next = retries + 1;
                    let mut retry_rng =
                        Rng((ledger as u64) ^ u64::from(next).wrapping_mul(0x9e3779b97f4a7c15));
                    let cap = 50u64 << next.min(5);
                    let delay = Duration::from_micros(25 + retry_rng.next() % cap);
                    thread::sleep(delay.min(deadline.saturating_duration_since(Instant::now())));
                    if Instant::now() >= deadline {
                        counts.error(error, request_ordinal);
                        break;
                    }
                    counts.retries += 1;
                    retries = next;
                }
                Err(error) => {
                    let uncertain = error.uncertain;
                    counts.error(error, request_ordinal);
                    if uncertain {
                        if phase.mode == Measurement::Latency {
                            let remaining = arrival_count
                                .saturating_sub(id as u64 + ordinal * scenario.connections as u64)
                                .div_ceil(scenario.connections as u64);
                            counts.requests += remaining;
                            counts.omitted += remaining;
                        }
                        return counts;
                    }
                    break;
                }
            }
        }
    }
    counts
}

fn sleep_until(time: Instant, spin: Duration) {
    let remaining = time.saturating_duration_since(Instant::now());
    if remaining > spin {
        thread::sleep(remaining - spin);
    }
    while Instant::now() < time {
        std::hint::spin_loop();
    }
}

enum Event {
    Ready,
    Warmed,
    Measured,
    Failed(String),
}

#[derive(Clone, Copy)]
enum Stage {
    Ready,
    Warmed,
    Measured,
}

fn await_events(events: &mpsc::Receiver<Event>, workers: usize, stage: Stage) -> Result<()> {
    for _ in 0..workers {
        match events
            .recv()
            .map_err(|_| Failure::invalid("worker disconnected"))?
        {
            Event::Ready if matches!(stage, Stage::Ready) => {}
            Event::Warmed if matches!(stage, Stage::Warmed) => {}
            Event::Measured if matches!(stage, Stage::Measured) => {}
            Event::Failed(reason) => return Err(Failure::invalid(reason)),
            _ => return Err(Failure::invalid("invalid benchmark phase transition")),
        }
    }
    Ok(())
}

#[derive(Debug, Serialize, Deserialize)]
pub struct WriterMetrics {
    pub admitted: u64,
    pub rejected: u64,
    pub cancelled: u64,
    pub committed: u64,
    pub rolled_back: u64,
    pub unknown: u64,
    pub wait_ns: u64,
    pub hold_ns: u64,
    pub commit_ns: u64,
    pub admitted_wait_histogram: Vec<[u64; 2]>,
    pub rejected_wait_histogram: Vec<[u64; 2]>,
    pub cancelled_wait_histogram: Vec<[u64; 2]>,
    pub hold_histogram: Vec<[u64; 2]>,
    pub commit_histogram: Vec<[u64; 2]>,
}

impl WriterMetrics {
    fn between(before: &mqlite::DatabaseStats, after: &mqlite::DatabaseStats) -> Self {
        let ns = |duration: Duration| duration.as_nanos().min(u64::MAX as u128) as u64;
        let histogram = |before: &mqlite::DurationHistogram, after: &mqlite::DurationHistogram| {
            before
                .buckets()
                .zip(after.buckets())
                .filter_map(|((_, a), (upper, b))| {
                    let count = b.saturating_sub(a);
                    (count != 0).then_some([upper, count])
                })
                .collect()
        };
        Self {
            admitted: after
                .admitted_writers
                .saturating_sub(before.admitted_writers),
            rejected: after
                .rejected_writers
                .saturating_sub(before.rejected_writers),
            cancelled: after
                .cancelled_writers
                .saturating_sub(before.cancelled_writers),
            committed: after
                .committed_writes
                .saturating_sub(before.committed_writes),
            rolled_back: after
                .rolled_back_writes
                .saturating_sub(before.rolled_back_writes),
            unknown: after.unknown_commits.saturating_sub(before.unknown_commits),
            wait_ns: ns(after.writer_wait.saturating_sub(before.writer_wait)),
            hold_ns: ns(after.writer_hold.saturating_sub(before.writer_hold)),
            commit_ns: ns(after.writer_commit.saturating_sub(before.writer_commit)),
            admitted_wait_histogram: histogram(
                &before.writer_admitted_waits,
                &after.writer_admitted_waits,
            ),
            rejected_wait_histogram: histogram(
                &before.writer_rejected_waits,
                &after.writer_rejected_waits,
            ),
            cancelled_wait_histogram: histogram(
                &before.writer_cancelled_waits,
                &after.writer_cancelled_waits,
            ),
            hold_histogram: histogram(&before.writer_hold_times, &after.writer_hold_times),
            commit_histogram: histogram(&before.writer_commit_times, &after.writer_commit_times),
        }
    }
}

fn peak_rss_kib() -> Option<u64> {
    std::fs::read_to_string("/proc/self/status")
        .ok()?
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))?
        .split_ascii_whitespace()
        .next()?
        .parse()
        .ok()
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Sample {
    pub wall_ns: u64,
    /// CPU time across all trial process threads, from worker release through the last Measured event.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub process_cpu_ns: Option<u64>,
    /// Monotonic wall time over the CPU sampling interval, including the scheduled start delay.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub process_cpu_wall_ns: Option<u64>,
    pub peak_rss_kib: Option<u64>,
    pub resident_memory: Option<ResidentMemory>,
    pub writer_metrics: Option<WriterMetrics>,
    pub warmup: Counts,
    pub measured: Counts,
    pub actual_row_count: i64,
    pub actual_sum: i64,
    pub actual_ledger_count: i64,
    pub checkpoint_ns: u64,
    pub worker_disconnect_ns: u64,
    pub maintenance_at_end: crate::adapter::MaintenanceStats,
    pub maintenance_after_checkpoint: crate::adapter::MaintenanceStats,
    pub forced_compaction_ns: Option<u64>,
    pub maintenance_after_drain: crate::adapter::MaintenanceStats,
    pub workers: Vec<[u64; 2]>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub noncommits: Vec<WorkerExceptions>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oracle_error: Option<String>,
    pub oracle_sha256: Option<String>,
    pub verified: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ResidentMemory {
    pub pss_kib: u64,
    pub shared_clean_kib: u64,
    pub private_clean_kib: u64,
    pub private_dirty_kib: u64,
}

#[cfg(target_os = "linux")]
fn process_cpu_sample() -> Option<(Duration, Instant)> {
    use rustix::time::{ClockId, clock_gettime};
    let cpu = Duration::try_from(clock_gettime(ClockId::ProcessCPUTime)).ok()?;
    Some((cpu, Instant::now()))
}

#[cfg(not(target_os = "linux"))]
fn process_cpu_sample() -> Option<(Duration, Instant)> {
    None
}

fn resident_memory() -> Option<ResidentMemory> {
    let text = std::fs::read_to_string("/proc/self/smaps_rollup").ok()?;
    let read = |name: &str| {
        text.lines()
            .find_map(|line| line.strip_prefix(name))?
            .split_ascii_whitespace()
            .next()?
            .parse()
            .ok()
    };
    Some(ResidentMemory {
        pss_kib: read("Pss:")?,
        shared_clean_kib: read("Shared_Clean:")?,
        private_clean_kib: read("Private_Clean:")?,
        private_dirty_kib: read("Private_Dirty:")?,
    })
}

pub fn measure(
    database: &Database,
    manifest: &Manifest,
    scenario: &Scenario,
    mode: Measurement,
    round_seed: u64,
) -> Result<Sample> {
    let (
        warmup,
        counts,
        wall_ns,
        process_cpu_window,
        workers,
        noncommits,
        writer_metrics,
        worker_disconnect_ns,
        live_peak,
        live_memory,
    ) = thread::scope(|scope| -> Result<_> {
        let (events_send, events) = mpsc::channel();
        let mut controls = Vec::new();
        let mut finish_controls = Vec::new();
        let mut handles = Vec::new();
        for id in 0..scenario.connections {
            let events = events_send.clone();
            let (send, receive) = mpsc::channel::<Phase>();
            let (finish_send, finish_receive) = mpsc::channel::<()>();
            controls.push(send);
            finish_controls.push(finish_send);
            handles.push(scope.spawn(move || -> Result<WorkerResult> {
                let mut outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    database.worker(|worker| {
                        events
                            .send(Event::Ready)
                            .map_err(|_| Failure::invalid("coordinator disconnected"))?;
                        let phase = receive
                            .recv()
                            .map_err(|_| Failure::invalid("warmup cancelled"))?;
                        let warmup = run_phase(
                            worker,
                            manifest,
                            scenario,
                            phase,
                            round_seed ^ 0x12345678,
                            id,
                        );
                        if warmup.unknown != 0 {
                            return Err(Failure::invalid("unknown commit during warmup"));
                        }
                        events
                            .send(Event::Warmed)
                            .map_err(|_| Failure::invalid("coordinator disconnected"))?;
                        let phase = receive
                            .recv()
                            .map_err(|_| Failure::invalid("measurement cancelled"))?;
                        let measured = run_phase(worker, manifest, scenario, phase, round_seed, id);
                        let finished = Instant::now();
                        events
                            .send(Event::Measured)
                            .map_err(|_| Failure::invalid("coordinator disconnected"))?;
                        finish_receive
                            .recv()
                            .map_err(|_| Failure::invalid("measurement completion cancelled"))?;
                        Ok(WorkerResult {
                            warmup,
                            measured,
                            finished,
                            disconnected: Instant::now(),
                        })
                    })
                }))
                .unwrap_or_else(|_| Err(Failure::invalid("worker panicked")));
                if let Err(error) = &outcome {
                    let _ = events.send(Event::Failed(error.message.clone()));
                }
                if let Ok(result) = &mut outcome {
                    result.disconnected = Instant::now();
                }
                outcome
            }));
        }
        drop(events_send);
        let prepared = await_events(&events, scenario.connections, Stage::Ready);
        if let Err(error) = prepared {
            drop(controls);
            return Err(error);
        }
        let start = Instant::now() + Duration::from_millis(20);
        let end = start + Duration::from_secs_f64(manifest.warmup_seconds);
        for control in &controls {
            control
                .send(Phase {
                    start,
                    end,
                    mode: Measurement::Latency,
                    warmup: true,
                })
                .map_err(|_| Failure::invalid("warmup worker stopped"))?;
        }
        if let Err(error) = await_events(&events, scenario.connections, Stage::Warmed) {
            drop(controls);
            return Err(error);
        }
        let before = database.writer_stats();
        let start = Instant::now() + Duration::from_millis(20);
        let end = start + Duration::from_secs_f64(manifest.measure_seconds);
        let cpu_start = process_cpu_sample();
        for control in &controls {
            control
                .send(Phase {
                    start,
                    end,
                    mode,
                    warmup: false,
                })
                .map_err(|_| Failure::invalid("measurement worker stopped"))?;
        }
        drop(controls);
        // All business clocks have stopped, but every engine's worker
        // connections and mappings are still live for the same PSS sample.
        if let Err(error) = await_events(&events, scenario.connections, Stage::Measured) {
            drop(finish_controls);
            return Err(error);
        }
        let process_cpu_window = cpu_start.zip(process_cpu_sample()).and_then(
            |((start_cpu, start_wall), (end_cpu, end_wall))| {
                Some((
                    u64::try_from(end_cpu.checked_sub(start_cpu)?.as_nanos()).ok()?,
                    u64::try_from(end_wall.checked_duration_since(start_wall)?.as_nanos()).ok()?,
                ))
            },
        );
        let live_peak = peak_rss_kib();
        let live_memory = resident_memory();
        let disconnect_started = Instant::now();
        for finish in finish_controls {
            finish
                .send(())
                .map_err(|_| Failure::invalid("worker stopped before resource sampling"))?;
        }
        let mut warm = Counts::default();
        let mut measured = Counts::default();
        let mut workers = Vec::new();
        let mut noncommits = Vec::new();
        let mut finished = start;
        let mut disconnected = start;
        for (worker, handle) in handles.into_iter().enumerate() {
            let mut result = handle
                .join()
                .map_err(|_| Failure::invalid("worker panicked"))??;
            finished = finished.max(result.finished);
            disconnected = disconnected.max(result.disconnected);
            workers.push([result.warmup.requests, result.measured.requests]);
            if !result.warmup.no_commit.is_empty() || !result.measured.no_commit.is_empty() {
                noncommits.push(WorkerExceptions {
                    worker,
                    warmup: std::mem::take(&mut result.warmup.no_commit),
                    measured: std::mem::take(&mut result.measured.no_commit),
                });
            }
            warm.merge(result.warmup);
            measured.merge(result.measured);
        }
        measured.latency_histogram = measured.live_latency.buckets();
        measured.live_latency = Latencies::default();
        let writer_metrics = before
            .zip(database.writer_stats())
            .map(|(before, after)| WriterMetrics::between(&before, &after));
        Ok((
            warm,
            measured,
            finished.saturating_duration_since(start).as_nanos() as u64,
            process_cpu_window,
            workers,
            noncommits,
            writer_metrics,
            disconnected
                .saturating_duration_since(disconnect_started)
                .as_nanos() as u64,
            live_peak,
            live_memory,
        ))
    })?;
    let peak_rss_kib = live_peak.max(peak_rss_kib());
    let resident_memory = live_memory;

    // Observe and drain maintenance before the untimed full-data oracle can
    // warm native caches or give background compaction more time to complete.
    let maintenance_at_end = database.maintenance_stats()?;
    let checkpoint = Instant::now();
    database.checkpoint()?;
    let checkpoint_ns = checkpoint.elapsed().as_nanos() as u64;
    let maintenance_after_checkpoint = database.maintenance_stats()?;
    let forced = Instant::now();
    let forced_compaction_ns = database
        .drain_pending_compaction()?
        .then(|| forced.elapsed().as_nanos() as u64);
    let maintenance_after_drain = database.maintenance_stats()?;

    // Timeliness and final-state correctness are independent: a late, successful
    // write still committed, while a known rejection/omission must leave no effect.
    let expected_sum =
        (manifest.rows as i64) * i64::from(INITIAL_VALUE) + warmup.delta + counts.delta;
    let expected_ledger = warmup.ledger + counts.ledger;
    let (summary, oracle_sha256, oracle_error) = if warmup.unknown == 0 && counts.unknown == 0 {
        match verify(
            database,
            manifest,
            scenario,
            round_seed,
            &workers,
            &noncommits,
        ) {
            Ok((summary, digest)) => {
                let error = (summary
                    != (manifest.rows as i64, expected_sum, expected_ledger as i64))
                    .then(|| "oracle result disagrees with acknowledged effect totals".to_string());
                (summary, digest, error)
            }
            Err(error) => ((0, 0, 0), None, Some(error.message)),
        }
    } else {
        ((0, 0, 0), None, None)
    };
    let verified = oracle_sha256.is_some() && oracle_error.is_none();
    let (process_cpu_ns, process_cpu_wall_ns) = process_cpu_window.unzip();
    Ok(Sample {
        wall_ns,
        process_cpu_ns,
        process_cpu_wall_ns,
        peak_rss_kib,
        resident_memory,
        writer_metrics,
        warmup,
        measured: counts,
        actual_row_count: summary.0,
        actual_sum: summary.1,
        actual_ledger_count: summary.2,
        checkpoint_ns,
        worker_disconnect_ns,
        maintenance_at_end,
        maintenance_after_checkpoint,
        forced_compaction_ns,
        maintenance_after_drain,
        workers,
        noncommits,
        oracle_error,
        oracle_sha256,
        verified,
    })
}

fn replay(
    manifest: &Manifest,
    scenario: &Scenario,
    round_seed: u64,
    worker: usize,
    warmup: bool,
    requests: u64,
) -> impl Iterator<Item = Operation> {
    let seed = if warmup {
        round_seed ^ 0x12345678
    } else {
        round_seed
    };
    let mut rng = Rng(seed ^ (worker as u64).wrapping_mul(0xd6e8feb86659fd93));
    let active_rows = if scenario.workset == Workset::Resident {
        manifest.hot_rows
    } else {
        manifest.rows
    };
    let family = scenario.family;
    (0..requests).map(move |ordinal| {
        let ledger = ((worker as i64) << 48) | ((warmup as i64) << 47) | ordinal as i64;
        Operation::generate(family, &mut rng, active_rows, ledger)
    })
}

fn acknowledged<'a, T: 'a>(
    requests: impl Iterator<Item = T> + 'a,
    mut spans: &'a [NoCommitSpan],
) -> impl Iterator<Item = T> + 'a {
    (0u64..)
        .zip(requests)
        .filter_map(move |(ordinal, request)| {
            while let Some((span, rest)) = spans.split_first() {
                if ordinal < span.start {
                    break;
                }
                if ordinal < span.end {
                    return None;
                }
                spans = rest;
            }
            Some(request)
        })
}

/// Reconstruct all acknowledged changes without charging an oracle table to
/// the timed request path. Verify exact rows, moved index values and ledger IDs.
fn verify(
    database: &Database,
    manifest: &Manifest,
    scenario: &Scenario,
    round_seed: u64,
    workers: &[[u64; 2]],
    noncommits: &[WorkerExceptions],
) -> Result<((i64, i64, i64), Option<String>)> {
    use sha2::{Digest, Sha256};
    let mut expected = vec![(0_i64, 0_i64); manifest.rows];
    let operations = || {
        workers.iter().enumerate().flat_map(|(worker, counts)| {
            // Ledger keys order the measured phase before warmup within each worker.
            let exceptions = noncommits.iter().find(|e| e.worker == worker);
            [(false, counts[1]), (true, counts[0])]
                .into_iter()
                .flat_map(move |(warmup, count)| {
                    let spans = exceptions
                        .map_or(&[][..], |e| if warmup { &e.warmup } else { &e.measured });
                    acknowledged(
                        replay(manifest, scenario, round_seed, worker, warmup, count),
                        spans,
                    )
                })
        })
    };
    let write_operations = !matches!(scenario.family, Family::Point | Family::Range);
    for operation in operations().take_while(|_| write_operations) {
        match operation {
            Operation::Read(_) | Operation::Range(_) => {}
            Operation::Increment(id) => expected[id as usize - 1].1 += 1,
            Operation::Batch(ids) => {
                for id in ids {
                    expected[id as usize - 1].0 += 1;
                    expected[id as usize - 1].1 += 1;
                }
            }
            Operation::Transfer {
                source,
                destination,
                ..
            } => {
                expected[source as usize - 1].1 -= 1;
                expected[destination as usize - 1].1 += 1;
            }
        }
    }
    database.worker(|worker| {
        let mut digest = Sha256::new();
        let mut row_count = 0_usize;
        let mut sum = 0_i64;
        worker.verify_rows(Stmt::RowState, &mut |row, text| {
            let Some((bucket_delta, value_delta)) = expected.get(row_count).copied() else {
                return Err(Failure::invalid("oracle observed an extra task row"));
            };
            let id = row_count + 1;
            let wanted = [
                id as i64,
                (row_count / ROWS_PER_BUCKET) as i64 + bucket_delta,
                i64::from(INITIAL_VALUE) + value_delta,
            ];
            if row != wanted
                || !text.is_some_and(|payload| payload_matches(payload, manifest.seed, id as i32))
            {
                return Err(Failure::invalid(format!(
                    "oracle task {id}: expected {wanted:?}, observed {row:?}"
                )));
            }
            for value in row {
                digest.update(value.to_be_bytes());
            }
            digest.update(text.unwrap().as_bytes());
            row_count += 1;
            sum += row[2];
            Ok(())
        })?;
        if row_count != expected.len() {
            return Err(Failure::invalid("oracle is missing task rows"));
        }

        let mut expected_index = expected
            .iter()
            .enumerate()
            .map(|(ordinal, &(delta, _))| {
                [
                    (ordinal / ROWS_PER_BUCKET) as i64 + delta,
                    ordinal as i64 + 1,
                    0_i64,
                ]
            })
            .collect::<Vec<_>>();
        expected_index.sort_unstable();
        let mut index = expected_index.into_iter();
        worker.verify_rows(Stmt::IndexState, &mut |row, _| {
            if index.next() != Some(row) {
                return Err(Failure::invalid(
                    "index order or membership disagrees with committed rows",
                ));
            }
            Ok(())
        })?;
        if index.next().is_some() {
            return Err(Failure::invalid("index scan omitted rows"));
        }

        let mut ledger = operations()
            .take_while(|_| scenario.family == Family::TransferMix)
            .filter_map(|operation| match operation {
                Operation::Transfer {
                    source,
                    destination,
                    ledger,
                } => Some([ledger, i64::from(source), i64::from(destination)]),
                _ => None,
            });
        let mut ledger_count = 0_i64;
        worker.verify_rows(Stmt::LedgerState, &mut |row, _| {
            if ledger.next() != Some(row) {
                return Err(Failure::invalid(
                    "ledger data disagrees with the committed-request oracle",
                ));
            }
            for value in row {
                digest.update(value.to_be_bytes());
            }
            ledger_count += 1;
            Ok(())
        })?;
        if ledger.next().is_some() {
            return Err(Failure::invalid("oracle is missing ledger rows"));
        }
        Ok((
            (row_count as i64, sum, ledger_count),
            Some(format!("{:x}", digest.finalize())),
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn late_completion_uses_the_acknowledgment_clock_and_includes_retries() {
        let start = Instant::now();
        let phase = Phase {
            start,
            end: start + Duration::from_secs(2),
            mode: Measurement::Latency,
            warmup: false,
        };
        let arrival = start + Duration::from_millis(50);
        let deadline = arrival + Duration::from_secs(2);
        assert!(
            phase
                .late_completion(arrival, deadline, deadline, 3, 7, 2)
                .is_none()
        );
        let checked_at = deadline + Duration::from_nanos(1);
        assert_eq!(
            phase.late_completion(arrival, deadline, checked_at, 3, 7, 2),
            Some(LateCompletion {
                worker: 3,
                ordinal: 7,
                attempts: 3,
                elapsed_ns: 2_000_000_001,
                phase_offset_ns: 2_050_000_001,
            })
        );
    }

    #[test]
    fn slowest_late_survives_worker_merge_and_json_round_trip() {
        fn worker_counts(worker: usize, ordinal: u64, elapsed_ns: u64) -> Counts {
            Counts {
                late: 1,
                slowest_late: Some(LateCompletion {
                    worker,
                    ordinal,
                    attempts: 1,
                    elapsed_ns,
                    phase_offset_ns: elapsed_ns + 100,
                }),
                ..Default::default()
            }
        }
        let samples = [(0, 0, 8), (3, 0, 12), (1, 1, 12), (1, 0, 12)];
        for reverse in [false, true] {
            let mut order = samples;
            if reverse {
                order.reverse();
            }
            let mut phase = Counts::default();
            for (worker, ordinal, elapsed) in order {
                phase.merge(worker_counts(worker, ordinal, elapsed));
            }
            assert_eq!(phase.late, 4);
            assert_eq!(phase.slowest_late, worker_counts(1, 0, 12).slowest_late);
            let mut json = serde_json::to_value(&phase).unwrap();
            let decoded: Counts = serde_json::from_value(json.clone()).unwrap();
            assert_eq!(decoded.slowest_late, phase.slowest_late);
            json.as_object_mut().unwrap().remove("slowest_late");
            let legacy: Counts = serde_json::from_value(json).unwrap();
            assert_eq!(legacy.late, 4);
            assert!(
                serde_json::to_value(legacy)
                    .unwrap()
                    .get("slowest_late")
                    .is_none()
            );
        }
    }

    #[test]
    fn exception_spans_coalesce_and_preserve_rng_ordinals() {
        let mut counts = Counts::default();
        for (ordinal, kind) in [
            (1, NoCommit::Omitted),
            (2, NoCommit::Omitted),
            (3, NoCommit::Failed),
            (5, NoCommit::Failed),
        ] {
            counts.record_noncommit(ordinal, kind);
        }
        let runs: Vec<_> = counts
            .no_commit
            .iter()
            .map(|s| (s.start, s.end, s.reason))
            .collect();
        assert_eq!(
            runs,
            [
                (1, 3, NoCommit::Omitted),
                (3, 4, NoCommit::Failed),
                (5, 6, NoCommit::Failed)
            ]
        );
        let mut rng = Rng(1234);
        let all = (0..8).map(|_| rng.next()).collect::<Vec<_>>();
        let mut rng = Rng(1234);
        let remaining =
            acknowledged((0..8).map(|_| rng.next()), &counts.no_commit).collect::<Vec<_>>();
        assert_eq!(remaining, [all[0], all[4], all[6], all[7]]);
    }

    #[test]
    fn post_state_exposes_mutation_of_a_reported_capacity_rejection() -> Result<()> {
        let mut manifest = crate::resource_manifest(1024 * 1024, 2);
        manifest.rows = 16;
        manifest.hot_rows = 16;
        let scenario = Scenario {
            family: Family::SingleWrite,
            connections: 2,
            workset: Workset::Resident,
            offered_rate: 8.0,
            minimum_requests: 1,
        };
        let root = tempfile::tempdir().unwrap();
        let db = Database::create(
            crate::adapter::Engine::Mqlite,
            &root.path().join("db"),
            manifest.cache_bytes,
            2,
            Duration::from_millis(20),
            true,
        )?;
        seed(&db, manifest.rows, manifest.seed)?;
        let workers = [[0, 4], [0, 4]];
        let except = vec![WorkerExceptions {
            worker: 1,
            warmup: vec![],
            measured: vec![
                NoCommitSpan {
                    start: 0,
                    end: 1,
                    reason: NoCommit::Omitted,
                },
                NoCommitSpan {
                    start: 2,
                    end: 3,
                    reason: NoCommit::Failed,
                },
            ],
        }];
        db.worker(|worker| {
            for id in 0..2 {
                for (ordinal, op) in replay(&manifest, &scenario, 237, id, false, 4).enumerate() {
                    if id == 0 || ordinal == 1 || ordinal == 3 {
                        op.run(
                            worker,
                            manifest.rows,
                            manifest.seed,
                            Instant::now() + Duration::from_secs(2),
                        )?;
                    }
                }
            }
            Ok(())
        })?;
        let (summary, hash) = verify(&db, &manifest, &scenario, 237, &workers, &except)?;
        assert_eq!(summary, (16, 16 * i64::from(INITIAL_VALUE) + 6, 0));
        assert!(hash.is_some());
        db.worker(|worker| {
            let op = replay(&manifest, &scenario, 237, 1, false, 4)
                .nth(2)
                .unwrap();
            op.run(
                worker,
                manifest.rows,
                manifest.seed,
                Instant::now() + Duration::from_secs(2),
            )?;
            Ok(())
        })?;
        assert!(verify(&db, &manifest, &scenario, 237, &workers, &except).is_err());
        db.close()
    }

    #[test]
    fn phase_failure_is_reported_instead_of_waiting_for_other_workers() {
        let (send, receive) = mpsc::channel();
        send.send(Event::Failed("worker panicked".into())).unwrap();
        let failure = await_events(&receive, 8, Stage::Measured).unwrap_err();
        assert_eq!(failure.message, "worker panicked");
    }

    #[test]
    fn deterministic_payload_checks_every_byte() {
        for id in [1, 42, 1_000_000] {
            let text = payload(20261127, id);
            assert!(payload_matches(&text, 20261127, id));
            assert!(!payload_matches(&text, 20261128, id));
            for index in [0, 7, 8, 127, 255] {
                let mut changed = text.clone().into_bytes();
                changed[index] = if changed[index] == b'A' { b'B' } else { b'A' };
                assert!(!payload_matches(
                    std::str::from_utf8(&changed).unwrap(),
                    20261127,
                    id
                ));
            }
        }
    }

    #[test]
    fn exact_histogram_merge_preserves_every_duration() {
        let mut first = Latencies::new();
        let mut second = Latencies::new();
        for ns in [1, 125, 125, 65_535, 65_536, 1_000_000] {
            first.record(ns);
        }
        for ns in [1, 125, 65_536, 2_000_000] {
            second.record(ns);
        }
        first.merge(second);
        assert_eq!(
            first.buckets(),
            vec![
                [1, 2],
                [125, 3],
                [65_535, 1],
                [65_536, 2],
                [1_000_000, 1],
                [2_000_000, 1]
            ]
        );
    }
}
