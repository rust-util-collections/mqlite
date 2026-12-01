//! Connection leases, optimistic writer admission, and exclusive maintenance.

use std::{
    collections::BTreeMap,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use crate::{Error, ErrorKind, Result};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum WriteWait {
    #[default]
    Wait,
    NoWait,
    Timeout(Duration),
}

/// A one-way cancellation signal for pending writer admission.
#[derive(Debug, Clone, Default)]
pub struct CancellationToken {
    cancelled: Arc<AtomicBool>,
}

impl CancellationToken {
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }
    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
    }
}

/// A bounded base-two nanosecond histogram. Each bucket's upper bound is
/// inclusive. Quantiles derived from these counts are upper bounds, not exact
/// individual observations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurationHistogram {
    counts: [u64; 65],
}

impl Default for DurationHistogram {
    fn default() -> Self {
        Self { counts: [0; 65] }
    }
}

impl DurationHistogram {
    fn observe(&mut self, duration: Duration) {
        let ns = duration.as_nanos().min(u64::MAX as u128) as u64;
        let index = (64 - ns.leading_zeros()) as usize;
        self.counts[index] = self.counts[index].saturating_add(1);
    }

    fn merge(&mut self, other: &Self) {
        for (dst, &src) in self.counts.iter_mut().zip(&other.counts) {
            *dst = dst.saturating_add(src);
        }
    }

    /// Iterate over inclusive nanosecond upper bounds and the count observed
    /// in each bucket for the lifetime of this histogram, including
    /// zero-count buckets.
    pub fn buckets(&self) -> impl ExactSizeIterator<Item = (u64, u64)> + '_ {
        self.counts.iter().enumerate().map(|(index, &count)| {
            let upper = if index == 64 {
                u64::MAX
            } else {
                (1u64 << index) - 1
            };
            (upper, count)
        })
    }

    pub fn observations(&self) -> u64 {
        self.counts
            .iter()
            .fold(0u64, |total, &count| total.saturating_add(count))
    }
}

/// Lifetime counters and cumulative durations, measured with a monotonic clock.
#[derive(Debug, Clone, Default)]
pub struct DatabaseStats {
    pub connections: usize,
    /// Writers queued for SQL admission. Optimistic writers register immediately;
    /// transactions waiting for commit validation are already active.
    pub pending_writers: usize,
    pub active_writer: bool,
    pub active_writers: usize,
    pub active_readers: usize,
    pub oldest_read_age: Option<Duration>,
    pub oldest_read_connection: Option<u64>,
    pub oldest_write_age: Option<Duration>,
    pub admitted_writers: u64,
    pub rejected_writers: u64,
    pub cancelled_writers: u64,
    pub committed_writes: u64,
    pub rolled_back_writes: u64,
    pub unknown_commits: u64,
    pub writer_wait: Duration,
    pub writer_hold: Duration,
    pub writer_commit: Duration,
    pub writer_admitted_waits: DurationHistogram,
    pub writer_rejected_waits: DurationHistogram,
    pub writer_cancelled_waits: DurationHistogram,
    pub writer_hold_times: DurationHistogram,
    pub writer_commit_times: DurationHistogram,
    /// Released writers that executed at least one bound DDL statement.
    pub ddl_writers: u64,
    pub ddl_writer_hold: Duration,
    pub ddl_writer_commit: Duration,
    pub ddl_writer_hold_times: DurationHistogram,
    pub ddl_writer_commit_times: DurationHistogram,
}

impl DatabaseStats {
    fn record_wait(&mut self, duration: Duration, outcome: Option<ErrorKind>) {
        self.writer_wait += duration;
        match outcome {
            None => self.writer_admitted_waits.observe(duration),
            Some(ErrorKind::Busy) => {
                self.rejected_writers += 1;
                self.writer_rejected_waits.observe(duration);
            }
            Some(ErrorKind::Cancelled) => {
                self.cancelled_writers += 1;
                self.writer_cancelled_waits.observe(duration);
            }
            _ => {}
        }
    }

    fn record_hold(&mut self, duration: Duration, ddl: bool) {
        self.writer_hold += duration;
        self.writer_hold_times.observe(duration);
        if ddl {
            self.ddl_writers += 1;
            self.ddl_writer_hold += duration;
            self.ddl_writer_hold_times.observe(duration);
        }
    }
}

/// Per-connection writer metrics updated without taking the global admission mutex.
#[derive(Debug, Default)]
struct LocalWriterStats {
    admitted_writers: u64,
    rejected_writers: u64,
    cancelled_writers: u64,
    committed_writes: u64,
    rolled_back_writes: u64,
    unknown_commits: u64,
    writer_wait: Duration,
    writer_hold: Duration,
    writer_commit: Duration,
    writer_admitted_waits: DurationHistogram,
    writer_rejected_waits: DurationHistogram,
    writer_cancelled_waits: DurationHistogram,
    writer_hold_times: DurationHistogram,
    writer_commit_times: DurationHistogram,
    ddl_writers: u64,
    ddl_writer_hold: Duration,
    ddl_writer_commit: Duration,
    ddl_writer_hold_times: DurationHistogram,
    ddl_writer_commit_times: DurationHistogram,
}

impl LocalWriterStats {
    fn record_wait(&mut self, duration: Duration, outcome: Option<ErrorKind>) {
        self.writer_wait += duration;
        match outcome {
            None => self.writer_admitted_waits.observe(duration),
            Some(ErrorKind::Busy) => {
                self.rejected_writers += 1;
                self.writer_rejected_waits.observe(duration);
            }
            Some(ErrorKind::Cancelled) => {
                self.cancelled_writers += 1;
                self.writer_cancelled_waits.observe(duration);
            }
            _ => {}
        }
    }

    fn record_hold(&mut self, duration: Duration, ddl: bool) {
        self.writer_hold += duration;
        self.writer_hold_times.observe(duration);
        if ddl {
            self.ddl_writers += 1;
            self.ddl_writer_hold += duration;
            self.ddl_writer_hold_times.observe(duration);
        }
    }

    fn record_finish(&mut self, result: &Result<()>, commit: bool, duration: Duration, ddl: bool) {
        if commit {
            self.writer_commit += duration;
            self.writer_commit_times.observe(duration);
            if ddl {
                self.ddl_writer_commit += duration;
                self.ddl_writer_commit_times.observe(duration);
            }
        }
        match result {
            Ok(()) if commit => self.committed_writes += 1,
            Err(error) if error.kind() == ErrorKind::CommitUnknown => {
                self.unknown_commits += 1;
            }
            Ok(()) | Err(_) => {
                self.rolled_back_writes += 1;
            }
        }
    }

    fn merge_into(&self, dst: &mut DatabaseStats) {
        dst.admitted_writers = dst.admitted_writers.saturating_add(self.admitted_writers);
        dst.rejected_writers = dst.rejected_writers.saturating_add(self.rejected_writers);
        dst.cancelled_writers = dst.cancelled_writers.saturating_add(self.cancelled_writers);
        dst.committed_writes = dst.committed_writes.saturating_add(self.committed_writes);
        dst.rolled_back_writes = dst
            .rolled_back_writes
            .saturating_add(self.rolled_back_writes);
        dst.unknown_commits = dst.unknown_commits.saturating_add(self.unknown_commits);
        dst.writer_wait += self.writer_wait;
        dst.writer_hold += self.writer_hold;
        dst.writer_commit += self.writer_commit;
        dst.writer_admitted_waits.merge(&self.writer_admitted_waits);
        dst.writer_rejected_waits.merge(&self.writer_rejected_waits);
        dst.writer_cancelled_waits
            .merge(&self.writer_cancelled_waits);
        dst.writer_hold_times.merge(&self.writer_hold_times);
        dst.writer_commit_times.merge(&self.writer_commit_times);
        dst.ddl_writers = dst.ddl_writers.saturating_add(self.ddl_writers);
        dst.ddl_writer_hold += self.ddl_writer_hold;
        dst.ddl_writer_commit += self.ddl_writer_commit;
        dst.ddl_writer_hold_times.merge(&self.ddl_writer_hold_times);
        dst.ddl_writer_commit_times
            .merge(&self.ddl_writer_commit_times);
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum Lifecycle {
    #[default]
    Open,
    Maintenance,
    Closing,
    Closed,
    Faulted,
}

#[derive(Debug, Default)]
struct State {
    lifecycle: Lifecycle,
    next_ticket: u64,
    writers: BTreeMap<u64, Instant>,
    readers: BTreeMap<u64, Instant>,
    connections: BTreeMap<u64, Arc<ConnectionActivity>>,
    drained_at: Option<Instant>,
    stats: DatabaseStats,
}

impl State {
    fn drained(&self) -> bool {
        self.stats.connections == 0 && self.readers.is_empty() && self.writers.is_empty()
    }

    /// Record when a release completed the drain under maintenance, so a
    /// timeout cannot admit a drain that finished after its deadline even if
    /// the waiter only reacquires the mutex afterwards.
    fn note_drain(&mut self) {
        if self.lifecycle == Lifecycle::Maintenance && self.drained() && self.drained_at.is_none() {
            self.drained_at = Some(Instant::now());
        }
    }
}

/// Cache-line-isolated per-connection activity and writer statistics.
#[repr(align(128))]
#[derive(Debug, Default)]
pub(super) struct ConnectionActivity {
    // Zero denotes an idle connection. Other values are nanoseconds since origin plus one.
    read_started: AtomicU64,
    write_started: AtomicU64,
    writer_stats: Mutex<LocalWriterStats>,
}

#[derive(Debug)]
struct Shared {
    state: Mutex<State>,
    lifecycle: AtomicU8,
    origin: Instant,
    changed: Condvar,
}

impl Default for Shared {
    fn default() -> Self {
        Self {
            state: Mutex::new(State::default()),
            lifecycle: AtomicU8::new(Lifecycle::Open as u8),
            origin: Instant::now(),
            changed: Condvar::new(),
        }
    }
}

impl Shared {
    fn set_lifecycle(&self, state: &mut State, lifecycle: Lifecycle) {
        state.lifecycle = lifecycle;
        state.drained_at = None;
        self.lifecycle.store(lifecycle as u8, Ordering::Release);
    }

    #[inline]
    fn check_admission(&self) -> Result<()> {
        let lifecycle = self.lifecycle.load(Ordering::Acquire);
        match lifecycle {
            value if value == Lifecycle::Open as u8 => Ok(()),
            value if value == Lifecycle::Faulted as u8 => ready_phase(Lifecycle::Faulted),
            value if value == Lifecycle::Maintenance as u8 => ready_phase(Lifecycle::Maintenance),
            _ => ready_phase(Lifecycle::Closed),
        }
    }

    #[inline]
    fn nanos(&self) -> u64 {
        self.nanos_at(Instant::now())
    }

    #[inline]
    fn nanos_at(&self, now: Instant) -> u64 {
        now.saturating_duration_since(self.origin)
            .as_nanos()
            .min(u64::MAX as u128 - 1) as u64
            + 1
    }
}

#[derive(Debug, Default, Clone)]
pub(crate) struct Admission(Arc<Shared>);

#[derive(Debug)]
pub(crate) struct ConnectionPermit(Arc<ConnectionRegistration>);

#[derive(Debug)]
pub(super) struct ConnectionRegistration {
    admission: Admission,
    ticket: u64,
    activity: Arc<ConnectionActivity>,
}

impl ConnectionPermit {
    pub(crate) fn id(&self) -> u64 {
        self.0.ticket
    }
}

impl Drop for ConnectionRegistration {
    fn drop(&mut self) {
        let mut state = self.admission.0.state.lock().unwrap();
        #[cfg(test)]
        tests::connection_drop_gate();
        let local = self.activity.writer_stats.lock().unwrap();
        local.merge_into(&mut state.stats);
        drop(local);
        state.connections.remove(&self.ticket);
        state.stats.connections -= 1;
        state.note_drain();
        self.admission.0.changed.notify_all();
    }
}

#[derive(Debug)]
pub(super) enum Permit {
    ConnectionRead(Arc<ConnectionRegistration>),
    ConnectionWrite {
        registration: Arc<ConnectionRegistration>,
        granted: Instant,
        finished: bool,
        released: bool,
        started: bool,
        ddl: bool,
    },
    Read {
        admission: Admission,
        ticket: u64,
    },
    Write {
        admission: Admission,
        ticket: u64,
        granted: Instant,
        finished: bool,
        released: bool,
        started: bool,
        ddl: bool,
    },
}

impl Permit {
    #[inline]
    pub(super) fn admission(&self) -> &Admission {
        match self {
            Self::ConnectionRead(reg)
            | Self::ConnectionWrite {
                registration: reg, ..
            } => &reg.admission,
            Self::Read { admission, .. } | Self::Write { admission, .. } => admission,
        }
    }

    pub(super) fn mark_ddl(&mut self) {
        if let Self::Write { ddl, .. } | Self::ConnectionWrite { ddl, .. } = self {
            *ddl = true;
        }
    }

    pub(super) fn started(&mut self) {
        if let Self::Write { started, .. } | Self::ConnectionWrite { started, .. } = self {
            *started = true;
        }
    }

    /// Record write commit/rollback metrics and release the writer ticket.
    /// Connection-backed writes update their private cache-line-isolated slot
    /// without acquiring the global admission mutex.
    pub(super) fn finish_and_release_write(
        &mut self,
        result: &Result<()>,
        commit_started: Option<Instant>,
    ) {
        let commit = commit_started.is_some();
        match self {
            Self::ConnectionWrite {
                registration,
                granted,
                finished,
                released,
                ddl,
                ..
            } => {
                if *released {
                    return;
                }
                let now = Instant::now();
                let hold = now.saturating_duration_since(*granted);
                let duration = commit_started
                    .map_or(Duration::ZERO, |start| now.saturating_duration_since(start));
                let mut local = registration.activity.writer_stats.lock().unwrap();
                registration
                    .activity
                    .write_started
                    .store(0, Ordering::Release);
                local.record_finish(result, commit, duration, *ddl);
                local.record_hold(hold, *ddl);
                *finished = true;
                *released = true;
            }
            Self::Write {
                admission,
                ticket,
                granted,
                finished,
                released,
                ddl,
                ..
            } => {
                if *released {
                    return;
                }
                let now = Instant::now();
                let hold = now.saturating_duration_since(*granted);
                let duration = commit_started
                    .map_or(Duration::ZERO, |start| now.saturating_duration_since(start));
                let mut state = admission.0.state.lock().unwrap();
                if commit {
                    state.stats.writer_commit += duration;
                    state.stats.writer_commit_times.observe(duration);
                    if *ddl {
                        state.stats.ddl_writer_commit += duration;
                        state.stats.ddl_writer_commit_times.observe(duration);
                    }
                }
                match result {
                    Ok(()) if commit => state.stats.committed_writes += 1,
                    Err(error) if error.kind() == ErrorKind::CommitUnknown => {
                        state.stats.unknown_commits += 1
                    }
                    Ok(()) | Err(_) => {
                        state.stats.rolled_back_writes += 1;
                    }
                }
                state.writers.remove(ticket);
                state.stats.record_hold(hold, *ddl);
                state.note_drain();
                *finished = true;
                *released = true;
                admission.0.changed.notify_all();
            }
            _ => {}
        }
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        match self {
            Self::ConnectionRead(registration) => {
                registration
                    .activity
                    .read_started
                    .store(0, Ordering::Release);
            }
            Self::ConnectionWrite {
                registration,
                granted,
                finished,
                released,
                started,
                ddl,
            } => {
                if *released {
                    return;
                }
                let hold = granted.elapsed();
                let mut local = registration.activity.writer_stats.lock().unwrap();
                registration
                    .activity
                    .write_started
                    .store(0, Ordering::Release);
                local.record_hold(hold, *ddl);
                if *started && !*finished {
                    local.rolled_back_writes += 1;
                }
            }
            Self::Read { admission, ticket } => {
                let mut state = admission.0.state.lock().unwrap();
                state.readers.remove(ticket);
                state.note_drain();
                admission.0.changed.notify_all();
            }
            Self::Write {
                admission,
                ticket,
                granted,
                finished,
                released,
                started,
                ddl,
            } => {
                if *released {
                    return;
                }
                let mut state = admission.0.state.lock().unwrap();
                state.writers.remove(ticket);
                state.stats.record_hold(granted.elapsed(), *ddl);
                if *started && !*finished {
                    state.stats.rolled_back_writes += 1;
                }
                state.note_drain();
                admission.0.changed.notify_all();
            }
        }
    }
}

fn ready(state: &State) -> Result<()> {
    ready_phase(state.lifecycle)
}

fn ready_phase(lifecycle: Lifecycle) -> Result<()> {
    match lifecycle {
        Lifecycle::Open => Ok(()),
        Lifecycle::Maintenance => Err(Error::new(
            ErrorKind::InUse,
            "database is under maintenance",
        )),
        Lifecycle::Closing | Lifecycle::Closed => Err(Error::new(
            ErrorKind::Closed,
            "database is closing or closed",
        )),
        Lifecycle::Faulted => Err(Error::new(
            ErrorKind::Storage,
            "database requires reopening after a storage error",
        )),
    }
}

fn next_ticket(state: &mut State) -> Result<u64> {
    let ticket = state.next_ticket;
    state.next_ticket = ticket
        .checked_add(1)
        .ok_or_else(|| Error::new(ErrorKind::ResourceLimit, "admission ticket space exhausted"))?;
    Ok(ticket)
}

impl Admission {
    pub(crate) fn register_connection(&self) -> Result<ConnectionPermit> {
        let mut state = self.0.state.lock().unwrap();
        ready(&state)?;
        let ticket = next_ticket(&mut state)?;
        let activity = Arc::new(ConnectionActivity::default());
        state.connections.insert(ticket, activity.clone());
        state.stats.connections += 1;
        Ok(ConnectionPermit(Arc::new(ConnectionRegistration {
            admission: self.clone(),
            ticket,
            activity,
        })))
    }

    /// The connection already holds a lifecycle registration. This read
    /// checkout is independent of the writer queue and takes no queue lock.
    pub(super) fn read_connection(&self, connection: &ConnectionPermit) -> Result<Permit> {
        debug_assert!(Arc::ptr_eq(&self.0, &connection.0.admission.0));
        self.0.check_admission()?;
        if connection
            .0
            .activity
            .read_started
            .compare_exchange(0, self.0.nanos(), Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(Error::new(
                ErrorKind::InvalidState,
                "connection already holds a read transaction",
            ));
        }
        Ok(Permit::ConnectionRead(connection.0.clone()))
    }

    /// Fast connection-scoped optimistic writer checkout with zero global lock contention.
    pub(super) fn write_connection(
        &self,
        connection: &ConnectionPermit,
        wait: WriteWait,
        cancellation: Option<&CancellationToken>,
    ) -> Result<Permit> {
        debug_assert!(Arc::ptr_eq(&self.0, &connection.0.admission.0));
        let start = Instant::now();
        let activity = &connection.0.activity;
        #[cfg(test)]
        tests::notify_writer_start(start);
        let mut local = activity.writer_stats.lock().unwrap();
        self.0.check_admission()?;
        let granted = Instant::now();
        let elapsed = granted.duration_since(start);
        if let Err(error) = check_writer_wait(wait, cancellation, elapsed) {
            local.record_wait(elapsed, Some(error.kind()));
            return Err(error);
        }
        if activity
            .write_started
            .compare_exchange(
                0,
                self.0.nanos_at(granted),
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
        {
            return Err(Error::new(
                ErrorKind::InvalidState,
                "connection already holds a write transaction",
            ));
        }
        local.admitted_writers += 1;
        local.record_wait(elapsed, None);
        Ok(Permit::ConnectionWrite {
            registration: connection.0.clone(),
            granted,
            finished: false,
            released: false,
            started: false,
            ddl: false,
        })
    }

    pub(super) fn read(&self) -> Result<Permit> {
        let mut state = self.0.state.lock().unwrap();
        ready(&state)?;
        let ticket = next_ticket(&mut state)?;
        state.readers.insert(ticket, Instant::now());
        Ok(Permit::Read {
            admission: self.clone(),
            ticket,
        })
    }

    pub(super) fn write(
        &self,
        wait: WriteWait,
        cancellation: Option<&CancellationToken>,
    ) -> Result<Permit> {
        let start = Instant::now();
        let mut state = self.0.state.lock().unwrap();
        ready(&state)?;
        let granted = Instant::now();
        let elapsed = granted.duration_since(start);
        if let Err(error) = check_writer_wait(wait, cancellation, elapsed) {
            state.stats.record_wait(elapsed, Some(error.kind()));
            return Err(error);
        }
        let ticket = next_ticket(&mut state)?;
        state.writers.insert(ticket, granted);
        state.stats.admitted_writers += 1;
        state.stats.record_wait(elapsed, None);
        Ok(Permit::Write {
            admission: self.clone(),
            ticket,
            granted,
            finished: false,
            released: false,
            started: false,
            ddl: false,
        })
    }

    #[inline]
    pub(super) fn check_commit_allowed(&self) -> Result<()> {
        let lifecycle = self.0.lifecycle.load(Ordering::Acquire);
        if lifecycle == Lifecycle::Open as u8 || lifecycle == Lifecycle::Maintenance as u8 {
            Ok(())
        } else if lifecycle == Lifecycle::Faulted as u8 {
            ready_phase(Lifecycle::Faulted)
        } else {
            ready_phase(Lifecycle::Closed)
        }
    }

    pub(super) fn report_error(&self, error: &Error) {
        if error.requires_reopen() {
            let mut state = self.0.state.lock().unwrap();
            if matches!(state.lifecycle, Lifecycle::Open | Lifecycle::Maintenance) {
                self.0.set_lifecycle(&mut state, Lifecycle::Faulted);
                self.0.changed.notify_all();
            }
        }
    }

    pub(crate) fn start_close(&self) -> Result<()> {
        let mut state = self.0.state.lock().unwrap();
        if matches!(
            state.lifecycle,
            Lifecycle::Maintenance | Lifecycle::Closing | Lifecycle::Closed
        ) {
            return Err(ready(&state).unwrap_err());
        }
        if !state.drained() {
            return Err(Error::new(
                ErrorKind::InUse,
                "database has live connections or transactions",
            ));
        }
        self.0.set_lifecycle(&mut state, Lifecycle::Closing);
        self.0.changed.notify_all();
        Ok(())
    }

    pub(crate) fn finish_close(&self) {
        let mut state = self.0.state.lock().unwrap();
        self.0.set_lifecycle(&mut state, Lifecycle::Closed);
        self.0.changed.notify_all();
    }

    pub(crate) fn is_faulted_or_closed(&self) -> bool {
        let lifecycle = self.0.lifecycle.load(Ordering::Acquire);
        lifecycle != Lifecycle::Open as u8 && lifecycle != Lifecycle::Maintenance as u8
    }

    pub(crate) fn maintenance(&self, wait: WriteWait) -> Result<MaintenancePermit> {
        let mut state = self.0.state.lock().unwrap();
        ready(&state)?;
        let deadline = match wait {
            WriteWait::Timeout(duration) => {
                Some(Instant::now().checked_add(duration).ok_or_else(|| {
                    Error::new(
                        ErrorKind::InvalidArgument,
                        "maintenance timeout is too large",
                    )
                })?)
            }
            _ => None,
        };
        if !state.drained() {
            if wait == WriteWait::NoWait {
                return Err(Error::new(
                    ErrorKind::InUse,
                    "database has live connections or transactions",
                ));
            }
            if deadline.is_some_and(|end| Instant::now() >= end) {
                return Err(Error::new(
                    ErrorKind::InUse,
                    "database did not drain before maintenance deadline",
                ));
            }
        }
        self.0.set_lifecycle(&mut state, Lifecycle::Maintenance);
        self.0.changed.notify_all();
        loop {
            if state.lifecycle != Lifecycle::Maintenance {
                return Err(ready(&state).unwrap_err());
            }
            if state.drained() {
                // The final release records when it completed the drain while
                // the waiter is asleep. A drain that completed at or after the
                // deadline must not be admitted just because the waiter only
                // reacquires the mutex afterwards.
                if let Some(end) = deadline
                    && state.drained_at.is_some_and(|at| at >= end)
                {
                    self.0.set_lifecycle(&mut state, Lifecycle::Open);
                    self.0.changed.notify_all();
                    return Err(Error::new(
                        ErrorKind::InUse,
                        "database did not drain before maintenance deadline",
                    ));
                }
                break;
            }
            if deadline.is_some_and(|end| Instant::now() >= end) {
                self.0.set_lifecycle(&mut state, Lifecycle::Open);
                self.0.changed.notify_all();
                return Err(Error::new(
                    ErrorKind::InUse,
                    "database did not drain before maintenance deadline",
                ));
            }
            state = if let Some(end) = deadline {
                self.0
                    .changed
                    .wait_timeout(state, end.saturating_duration_since(Instant::now()))
                    .unwrap()
                    .0
            } else {
                self.0.changed.wait(state).unwrap()
            };
        }
        Ok(MaintenancePermit {
            admission: self.clone(),
            completed: false,
        })
    }

    pub(crate) fn stats(&self) -> DatabaseStats {
        let state = self.0.state.lock().unwrap();
        let mut stats = state.stats.clone();
        stats.active_writers = state.writers.len();
        stats.active_readers = state.readers.len();
        stats.oldest_read_age = state.readers.values().next().map(Instant::elapsed);
        stats.oldest_write_age = state.writers.values().next().map(Instant::elapsed);
        let now = self.0.nanos();
        for (ticket, activity) in &state.connections {
            let read_start = activity.read_started.load(Ordering::Acquire);
            if read_start != 0 {
                stats.active_readers += 1;
                let age = Duration::from_nanos(now.saturating_sub(read_start));
                if stats.oldest_read_age.is_none_or(|existing| age > existing) {
                    stats.oldest_read_age = Some(age);
                    stats.oldest_read_connection = Some(*ticket);
                }
            }
            let local = activity.writer_stats.lock().unwrap();
            let write_start = activity.write_started.load(Ordering::Acquire);
            if write_start != 0 {
                stats.active_writers += 1;
                let age = Duration::from_nanos(now.saturating_sub(write_start));
                if stats.oldest_write_age.is_none_or(|existing| age > existing) {
                    stats.oldest_write_age = Some(age);
                }
            }
            local.merge_into(&mut stats);
        }
        stats.active_writer = stats.active_writers != 0;
        stats
    }
}

pub(crate) struct MaintenancePermit {
    admission: Admission,
    completed: bool,
}

impl MaintenancePermit {
    pub(crate) fn resume(mut self, available: bool) {
        let mut state = self.admission.0.state.lock().unwrap();
        let lifecycle = if available {
            Lifecycle::Open
        } else {
            Lifecycle::Faulted
        };
        self.admission.0.set_lifecycle(&mut state, lifecycle);
        self.completed = true;
        self.admission.0.changed.notify_all();
    }
}

impl Drop for MaintenancePermit {
    fn drop(&mut self) {
        if !self.completed {
            let mut state = self.admission.0.state.lock().unwrap();
            self.admission
                .0
                .set_lifecycle(&mut state, Lifecycle::Faulted);
            self.admission.0.changed.notify_all();
        }
    }
}

fn check_writer_wait(
    wait: WriteWait,
    cancellation: Option<&CancellationToken>,
    elapsed: Duration,
) -> Result<()> {
    if cancellation.is_some_and(CancellationToken::is_cancelled) {
        return Err(Error::new(
            ErrorKind::Cancelled,
            "writer admission cancelled",
        ));
    }
    if matches!(wait, WriteWait::Timeout(timeout) if !timeout.is_zero() && elapsed >= timeout) {
        return Err(Error::new(
            ErrorKind::Busy,
            format!("writer admission timed out after {elapsed:?}"),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{cell::Cell, sync::mpsc, thread};

    thread_local! {
        static WRITER_START: Cell<Option<mpsc::Sender<Instant>>> = const { Cell::new(None) };
        /// Holds the admission lock inside a connection release until the test
        /// allows the release to complete.
        static CONNECTION_DROP_GATE: std::cell::RefCell<
            Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>,
        > = const { std::cell::RefCell::new(None) };
    }

    pub(super) fn notify_writer_start(start: Instant) {
        if let Some(sender) = WRITER_START.take() {
            sender.send(start).unwrap();
        }
    }

    pub(super) fn connection_drop_gate() {
        let gate = CONNECTION_DROP_GATE.with(|slot| slot.borrow_mut().take());
        if let Some((locked, release)) = gate {
            let _ = locked.send(());
            let _ = release.recv();
        }
    }

    #[test]
    fn connection_writer_rechecks_wait_policy_after_slot_contention() -> Result<()> {
        let admission = Admission::default();
        let connection = admission.register_connection()?;
        let cancel = CancellationToken::default();
        let timeout = Duration::from_millis(1);

        for expected in [ErrorKind::Busy, ErrorKind::Cancelled] {
            let lock = connection.0.activity.writer_stats.lock().unwrap();
            let (sender, receiver) = mpsc::channel();
            thread::scope(|scope| {
                let worker = scope.spawn(|| {
                    WRITER_START.set(Some(sender));
                    admission.write_connection(
                        &connection,
                        WriteWait::Timeout(timeout),
                        Some(&cancel),
                    )
                });
                let start = receiver.recv().unwrap();
                thread::sleep(timeout.saturating_sub(start.elapsed()));
                if expected == ErrorKind::Cancelled {
                    cancel.cancel();
                }
                drop(lock);
                assert_eq!(worker.join().unwrap().unwrap_err().kind(), expected);
            });
        }

        {
            let _permit = admission.write_connection(&connection, WriteWait::NoWait, None)?;
            assert_eq!(admission.stats().active_writers, 1);
        }
        drop(connection);
        let stats = admission.stats();
        assert_eq!((stats.admitted_writers, stats.active_writers), (1, 0));
        assert_eq!((stats.rejected_writers, stats.cancelled_writers), (1, 1));
        assert_eq!(stats.writer_rejected_waits.observations(), 1);
        assert_eq!(stats.writer_cancelled_waits.observations(), 1);
        assert!(stats.writer_wait >= timeout * 2);
        Ok(())
    }

    #[test]
    fn maintenance_deadline_rejects_a_drain_released_after_expiry()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        use crate::{BackupPublication, Database, DatabaseOptions};
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir().unwrap();
        let db = Database::create_new(&dir.path().join("source"), DatabaseOptions::default())?;
        let connection = db.connect()?;
        let target = dir.path().join("backup");
        let timeout = Duration::from_millis(1_000);

        let source = db.clone();
        let backup_target = target.clone();
        let waiter = thread::spawn(move || {
            source.backup_with_wait(&backup_target, WriteWait::Timeout(timeout))
        });

        // Wait until maintenance owns admission before blocking the last release.
        let wait_until = Instant::now() + Duration::from_secs(5);
        loop {
            if matches!(db.connect(), Err(error) if error.kind() == ErrorKind::InUse) {
                break;
            }
            assert!(Instant::now() < wait_until, "maintenance never started");
            thread::yield_now();
        }

        // Hold the admission lock in the final release across the deadline so
        // the waiter can only reacquire it after an over-deadline drain.
        let (locked, lock_observed) = mpsc::channel();
        let (release, released) = mpsc::channel();
        let releaser = thread::spawn(move || {
            CONNECTION_DROP_GATE.with(|slot| {
                assert!(slot.borrow_mut().replace((locked, released)).is_none());
            });
            drop(connection);
        });
        lock_observed.recv_timeout(Duration::from_secs(5)).unwrap();
        thread::sleep(timeout + Duration::from_millis(200));
        release.send(()).unwrap();
        releaser.join().unwrap();

        // MQ-0146: the drain completed after the deadline, so maintenance must
        // fail without closing the source or publishing the target.
        let error = waiter.join().unwrap().unwrap_err();
        assert_eq!(error.publication, BackupPublication::NotPublished);
        assert!(error.source_available);
        assert_eq!(error.operation_error().unwrap().kind(), ErrorKind::InUse);
        assert!(!target.exists(), "rejected maintenance must not publish");

        let mut connection = db.connect()?;
        connection.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)", &[])?;
        connection.execute("INSERT INTO t VALUES (1)", &[])?;
        drop(connection);
        db.backup(&dir.path().join("fresh"))?;
        db.close()?;
        Ok(())
    }
}
