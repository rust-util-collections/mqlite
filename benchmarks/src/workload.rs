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
const PAYLOAD: &str = "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx";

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

impl Family {
    pub const ALL: [Self; 6] = [
        Self::Point,
        Self::Range,
        Self::SingleWrite,
        Self::BatchWrite,
        Self::ReadHeavy,
        Self::TransferMix,
    ];
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Workset {
    Resident,
    Large,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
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
    pub warmup_seconds: f64,
    pub measure_seconds: f64,
    pub rounds: usize,
    pub request_timeout_ms: u64,
    pub retry_limit: u32,
    pub scenarios: Vec<Scenario>,
    pub purpose: String,
}

impl Manifest {
    pub fn validate(&self) -> std::result::Result<(), String> {
        if !(2..=i32::MAX as usize).contains(&self.rows)
            || !(2..=self.rows).contains(&self.hot_rows)
            || self.cache_bytes == 0
            || self.rounds == 0
            || self.request_timeout_ms == 0
            || !self.measure_seconds.is_finite()
            || self.measure_seconds <= 0.0
            || self.measure_seconds > 86400.0
            || !self.warmup_seconds.is_finite()
            || self.warmup_seconds < 0.0
            || self.warmup_seconds > 86400.0
        {
            return Err("invalid manifest parameters".into());
        }
        let mut keys = std::collections::HashSet::new();
        if self.scenarios.is_empty()
            || self.scenarios.iter().any(|s| {
                s.connections == 0
                    || s.connections > 256
                    || !s.offered_rate.is_finite()
                    || s.offered_rate <= 0.0
                    || (s.offered_rate * self.measure_seconds) > 100_000_000.0
                    || !keys.insert((s.family, s.connections, s.workset))
            })
        {
            return Err("invalid or duplicate scenarios".into());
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
    fn generate(family: Family, rng: &mut Rng, active_rows: usize, ledger: i64) -> Self {
        let key = |rng: &mut Rng| (rng.next() % active_rows as u64 + 1) as i32;
        match family {
            Family::Point => Self::Read(key(rng)),
            Family::Range => {
                Self::Range((rng.next() % active_rows.div_ceil(ROWS_PER_BUCKET) as u64) as i32)
            }
            Family::SingleWrite => Self::Increment(key(rng)),
            Family::BatchWrite => Self::Batch(std::array::from_fn(|_| key(rng))),
            Family::ReadHeavy if rng.next() % 100 < 95 => Self::Read(key(rng)),
            Family::ReadHeavy => Self::Increment(key(rng)),
            Family::TransferMix if rng.next() % 100 < 50 => Self::Read(key(rng)),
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

    fn run(&self, worker: &mut dyn Worker, total_rows: usize) -> Result<Effect> {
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
                        if actual != *id as i64 || payload != Some(PAYLOAD) {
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
                        require_count(worker.execute(Stmt::Increment, &[Arg::Integer(*id)])?, 1)?;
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
            if error.retryable && !error.uncertain {
                if let Err(rollback) = worker.execute(Stmt::Rollback, &[]) {
                    error.uncertain = true;
                    error.retryable = false;
                    error.message = format!("{}; rollback: {}", error.message, rollback.message);
                }
            } else {
                // Do not retry a commit with an indeterminate outcome.
                error.uncertain = true;
                error.retryable = false;
            }
            Err(error)
        }
    }
}

pub fn seed(database: &Database, rows: usize) -> Result<()> {
    assert_eq!(PAYLOAD.len(), PAYLOAD_SIZE);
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
                                Arg::Text(PAYLOAD),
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

#[derive(Default, Debug, Serialize, Deserialize)]
pub struct Counts {
    pub requests: u64,
    pub successes: u64,
    pub confirmed_rows: u64,
    pub attempts: u64,
    pub retries: u64,
    pub failed: u64,
    pub late: u64,
    pub unknown: u64,
    pub omitted: u64,
    pub delta: i64,
    pub ledger: u64,
    pub errors: Vec<String>,
    pub latency_ns: Vec<u64>,
}

impl Counts {
    fn merge(&mut self, other: Self) {
        self.requests += other.requests;
        self.successes += other.successes;
        self.confirmed_rows += other.confirmed_rows;
        self.attempts += other.attempts;
        self.retries += other.retries;
        self.failed += other.failed;
        self.late += other.late;
        self.unknown += other.unknown;
        self.omitted += other.omitted;
        self.delta += other.delta;
        self.ledger += other.ledger;
        self.errors.extend(other.errors);
        self.errors.truncate(16);
        self.latency_ns.extend(other.latency_ns);
    }

    fn error(&mut self, error: Failure) {
        if error.uncertain {
            self.unknown += 1;
        } else {
            self.failed += 1;
        }
        if self.errors.len() < 16 {
            self.errors.push(error.message);
        }
    }

    pub fn valid(&self) -> bool {
        self.requests == self.successes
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

struct WorkerResult {
    warmup: Counts,
    measured: Counts,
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
    let active_rows = if scenario.workset == Workset::Resident {
        manifest.hot_rows
    } else {
        manifest.rows
    };
    let mut rng = Rng(round_seed ^ (id as u64).wrapping_mul(0xd6e8feb86659fd93));
    let mut ordinal = 0_u64;
    let timeout = Duration::from_millis(manifest.request_timeout_ms);
    let arrival_count =
        ((phase.end - phase.start).as_secs_f64() * scenario.offered_rate).ceil() as u64;
    sleep_until(phase.start);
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
                sleep_until(arrival);
                arrival
            }
        };
        let deadline = arrival + timeout;
        let ledger = ((id as i64) << 48) | ((phase.warmup as i64) << 47) | ordinal as i64;
        ordinal += 1;
        counts.requests += 1;
        let operation = Operation::generate(scenario.family, &mut rng, active_rows, ledger);
        if Instant::now() >= deadline {
            counts.omitted += 1;
            continue;
        }
        let mut retries = 0;
        loop {
            counts.attempts += 1;
            match operation.run(worker, manifest.rows) {
                Ok(effect) => {
                    counts.successes += 1;
                    counts.confirmed_rows += effect.rows;
                    counts.delta += effect.delta;
                    counts.ledger += effect.ledger;
                    if Instant::now() > deadline {
                        counts.late += 1;
                    }
                    if phase.mode == Measurement::Latency {
                        counts.latency_ns.push(arrival.elapsed().as_nanos() as u64);
                    }
                    break;
                }
                Err(error)
                    if error.retryable
                        && !error.uncertain
                        && retries < manifest.retry_limit
                        && Instant::now() < deadline =>
                {
                    counts.retries += 1;
                    retries += 1;
                    thread::sleep(Duration::from_micros(50));
                }
                Err(error) => {
                    let uncertain = error.uncertain;
                    counts.error(error);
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

fn sleep_until(time: Instant) {
    let remaining = time.saturating_duration_since(Instant::now());
    if !remaining.is_zero() {
        thread::sleep(remaining);
    }
}

enum Event {
    Ready,
    Warmed,
    Failed(String),
}

fn await_events(events: &mpsc::Receiver<Event>, workers: usize, warm: bool) -> Result<()> {
    for _ in 0..workers {
        match events
            .recv()
            .map_err(|_| Failure::invalid("worker disconnected"))?
        {
            Event::Ready if !warm => {}
            Event::Warmed if warm => {}
            Event::Failed(reason) => return Err(Failure::invalid(reason)),
            _ => return Err(Failure::invalid("invalid benchmark phase transition")),
        }
    }
    Ok(())
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Sample {
    pub wall_ns: u64,
    pub warmup: Counts,
    pub measured: Counts,
    pub actual_row_count: i64,
    pub actual_sum: i64,
    pub actual_ledger_count: i64,
    pub checkpoint_ns: u64,
    pub verified: bool,
}

pub fn measure(
    database: &Database,
    manifest: &Manifest,
    scenario: &Scenario,
    mode: Measurement,
    round_seed: u64,
) -> Result<Sample> {
    let (warmup, counts, wall_ns) = thread::scope(|scope| -> Result<_> {
        let (events_send, events) = mpsc::channel();
        let mut controls = Vec::new();
        let mut handles = Vec::new();
        for id in 0..scenario.connections {
            let events = events_send.clone();
            let (send, receive) = mpsc::channel::<Phase>();
            controls.push(send);
            handles.push(scope.spawn(move || -> Result<WorkerResult> {
                let outcome = database.worker(|worker| {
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
                    Ok(WorkerResult { warmup, measured })
                });
                if let Err(error) = &outcome {
                    let _ = events.send(Event::Failed(error.message.clone()));
                }
                outcome
            }));
        }
        drop(events_send);
        let prepared = await_events(&events, scenario.connections, false);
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
                    mode: Measurement::Throughput,
                    warmup: true,
                })
                .map_err(|_| Failure::invalid("warmup worker stopped"))?;
        }
        if let Err(error) = await_events(&events, scenario.connections, true) {
            drop(controls);
            return Err(error);
        }
        let start = Instant::now() + Duration::from_millis(20);
        let end = start + Duration::from_secs_f64(manifest.measure_seconds);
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
        let mut warm = Counts::default();
        let mut measured = Counts::default();
        for handle in handles {
            let result = handle
                .join()
                .map_err(|_| Failure::invalid("worker panicked"))??;
            warm.merge(result.warmup);
            measured.merge(result.measured);
        }
        Ok((
            warm,
            measured,
            Instant::now().saturating_duration_since(start).as_nanos() as u64,
        ))
    })?;

    let summary = database.worker(|worker| {
        let read = |worker: &mut dyn Worker, stmt| -> Result<i64> {
            let mut value = None;
            worker.query(stmt, &[], false, &mut |actual, _| {
                if value.replace(actual).is_some() {
                    return Err(Failure::invalid("summary returned multiple rows"));
                }
                Ok(())
            })?;
            value.ok_or_else(|| Failure::invalid("summary returned no rows"))
        };
        Ok((
            read(worker, Stmt::RowCount)?,
            read(worker, Stmt::Sum)?,
            read(worker, Stmt::LedgerCount)?,
        ))
    })?;
    let expected_sum =
        (manifest.rows as i64) * i64::from(INITIAL_VALUE) + warmup.delta + counts.delta;
    let expected_ledger = warmup.ledger + counts.ledger;
    let verified = summary.0 == manifest.rows as i64
        && summary.1 == expected_sum
        && summary.2 == expected_ledger as i64;
    let checkpoint = Instant::now();
    database.checkpoint()?;
    Ok(Sample {
        wall_ns,
        warmup,
        measured: counts,
        actual_row_count: summary.0,
        actual_sum: summary.1,
        actual_ledger_count: summary.2,
        checkpoint_ns: checkpoint.elapsed().as_nanos() as u64,
        verified,
    })
}
