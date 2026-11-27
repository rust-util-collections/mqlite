//! Lifecycle registration and FIFO admission to the single native writer.

use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        Arc, Condvar, Mutex, Weak,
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
    inner: Arc<Cancellation>,
}

#[derive(Debug, Default)]
struct Cancellation {
    cancelled: AtomicBool,
    listeners: Mutex<Vec<Weak<Shared>>>,
}

impl CancellationToken {
    pub fn is_cancelled(&self) -> bool {
        self.inner.cancelled.load(Ordering::Acquire)
    }

    pub fn cancel(&self) {
        self.inner.cancelled.store(true, Ordering::Release);
        let listeners = std::mem::take(&mut *self.inner.listeners.lock().unwrap());
        for listener in listeners {
            if let Some(shared) = listener.upgrade() {
                // Coordinate the notification with the waiter entering the condition variable.
                let _state = shared.state.lock().unwrap();
                shared.changed.notify_all();
            }
        }
    }

    fn register(&self, shared: &Arc<Shared>) {
        let mut listeners = self.inner.listeners.lock().unwrap();
        if self.is_cancelled() {
            return;
        }
        listeners.retain(|listener| listener.strong_count() > 0);
        let weak = Arc::downgrade(shared);
        if !listeners.iter().any(|listener| listener.ptr_eq(&weak)) {
            listeners.push(weak);
        }
    }
}

/// A bounded, cumulative base-two nanosecond distribution. Each bucket's
/// upper bound is inclusive. Quantiles derived from these counts are upper
/// bounds, not exact individual observations.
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

    /// Iterate over inclusive nanosecond upper bounds and cumulative counts
    /// for the lifetime of this histogram, including zero-count buckets.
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
            Some(ErrorKind::Busy) => self.writer_rejected_waits.observe(duration),
            Some(ErrorKind::Cancelled) => self.writer_cancelled_waits.observe(duration),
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
    queue: VecDeque<QueuedWriter>,
    next_ticket: u64,
    writer: Option<Instant>,
    #[cfg(feature = "mmdb-prototype")]
    optimistic_writers: BTreeMap<u64, Instant>,
    readers: BTreeMap<u64, Instant>,
    connections: BTreeMap<u64, Arc<ReadActivity>>,
    stats: DatabaseStats,
}

#[derive(Debug)]
struct QueuedWriter {
    ticket: u64,
    deadline: Option<Instant>,
    cancellation: Option<CancellationToken>,
}

impl QueuedWriter {
    fn eligible(&self, now: Instant) -> bool {
        self.deadline.is_none_or(|end| now < end)
            && !self
                .cancellation
                .as_ref()
                .is_some_and(CancellationToken::is_cancelled)
    }
}

impl State {
    fn prune_waiters(&mut self) {
        let now = Instant::now();
        self.queue.retain(|request| request.eligible(now));
    }

    fn optimistic_count(&self) -> usize {
        #[cfg(feature = "mmdb-prototype")]
        {
            self.optimistic_writers.len()
        }
        #[cfg(not(feature = "mmdb-prototype"))]
        {
            0
        }
    }

    fn drained(&self) -> bool {
        self.stats.connections == 0
            && self.queue.is_empty()
            && self.writer.is_none()
            && self.readers.is_empty()
            && self.optimistic_count() == 0
    }
}

#[derive(Debug, Default)]
pub(super) struct ReadActivity {
    // Zero denotes an idle connection. Other values are nanoseconds since origin plus one.
    started: AtomicU64,
}

#[derive(Debug)]
struct Shared {
    state: Mutex<State>,
    schema_generation: AtomicU64,
    lifecycle: AtomicU8,
    origin: Instant,
    changed: Condvar,
}

impl Default for Shared {
    fn default() -> Self {
        Self {
            state: Mutex::new(State::default()),
            schema_generation: AtomicU64::new(0),
            lifecycle: AtomicU8::new(Lifecycle::Open as u8),
            origin: Instant::now(),
            changed: Condvar::new(),
        }
    }
}

impl Shared {
    fn set_lifecycle(&self, state: &mut State, lifecycle: Lifecycle) {
        state.lifecycle = lifecycle;
        self.lifecycle.store(lifecycle as u8, Ordering::Release);
    }

    fn check_admission(&self) -> Result<()> {
        let lifecycle = self.lifecycle.load(Ordering::Acquire);
        match lifecycle {
            value if value == Lifecycle::Open as u8 => Ok(()),
            value if value == Lifecycle::Faulted as u8 => ready_phase(Lifecycle::Faulted),
            value if value == Lifecycle::Maintenance as u8 => ready_phase(Lifecycle::Maintenance),
            _ => ready_phase(Lifecycle::Closed),
        }
    }

    fn nanos(&self) -> u64 {
        self.origin.elapsed().as_nanos().min(u64::MAX as u128 - 1) as u64 + 1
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
    activity: Arc<ReadActivity>,
}

impl ConnectionPermit {
    pub(crate) fn id(&self) -> u64 {
        self.0.ticket
    }
}

impl Drop for ConnectionRegistration {
    fn drop(&mut self) {
        let mut state = self.admission.0.state.lock().unwrap();
        state.connections.remove(&self.ticket);
        state.stats.connections -= 1;
        self.admission.0.changed.notify_all();
    }
}

#[derive(Debug)]
pub(super) enum Permit {
    ConnectionRead(Arc<ConnectionRegistration>),
    Read {
        admission: Admission,
        ticket: u64,
    },
    #[cfg(feature = "mmdb-prototype")]
    Optimistic {
        admission: Admission,
        ticket: u64,
        granted: Instant,
        finished: bool,
        started: bool,
        ddl: bool,
    },
    Write {
        admission: Admission,
        granted: Instant,
        finished: bool,
        started: bool,
        ddl: bool,
    },
}

impl Permit {
    pub(super) fn mark_ddl(&mut self) {
        match self {
            Self::Write { ddl, .. } => *ddl = true,
            #[cfg(feature = "mmdb-prototype")]
            Self::Optimistic { ddl, .. } => *ddl = true,
            _ => {}
        }
    }

    pub(super) fn started(&mut self) {
        match self {
            Self::Write { started, .. } => *started = true,
            #[cfg(feature = "mmdb-prototype")]
            Self::Optimistic { started, .. } => *started = true,
            _ => {}
        }
    }

    pub(super) fn finish_write(&mut self, result: &Result<()>, commit: bool, duration: Duration) {
        let (admission, finished, ddl) = match self {
            Self::Write {
                admission,
                finished,
                ddl,
                ..
            } => (admission, finished, *ddl),
            #[cfg(feature = "mmdb-prototype")]
            Self::Optimistic {
                admission,
                finished,
                ddl,
                ..
            } => (admission, finished, *ddl),
            _ => return,
        };
        let mut state = admission.0.state.lock().unwrap();
        if commit {
            state.stats.writer_commit += duration;
            state.stats.writer_commit_times.observe(duration);
            if ddl {
                state.stats.ddl_writer_commit += duration;
                state.stats.ddl_writer_commit_times.observe(duration);
            }
        }
        match result {
            Ok(()) if commit => state.stats.committed_writes += 1,
            Ok(()) => state.stats.rolled_back_writes += 1,
            Err(error)
                if matches!(
                    error.kind(),
                    ErrorKind::RolledBack | ErrorKind::SerializationFailure
                ) =>
            {
                state.stats.rolled_back_writes += 1;
            }
            Err(error) if error.kind() == ErrorKind::CommitUnknown => {
                state.stats.unknown_commits += 1
            }
            Err(_) => {}
        }
        *finished = true;
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        match self {
            Self::ConnectionRead(registration) => {
                registration.activity.started.store(0, Ordering::Release);
            }
            Self::Read { admission, ticket } => {
                let mut state = admission.0.state.lock().unwrap();
                state.readers.remove(ticket);
                admission.0.changed.notify_all();
            }
            #[cfg(feature = "mmdb-prototype")]
            Self::Optimistic {
                admission,
                ticket,
                granted,
                finished,
                started,
                ddl,
            } => {
                let mut state = admission.0.state.lock().unwrap();
                state.optimistic_writers.remove(ticket);
                state.stats.record_hold(granted.elapsed(), *ddl);
                if *started && !*finished {
                    state.stats.rolled_back_writes += 1;
                }
                admission.0.changed.notify_all();
            }
            Self::Write {
                admission,
                granted,
                finished,
                started,
                ddl,
            } => {
                let mut state = admission.0.state.lock().unwrap();
                state.writer = None;
                state.prune_waiters();
                state.stats.record_hold(granted.elapsed(), *ddl);
                if *started && !*finished {
                    // Covers ordinary guard drop, including rollback by native Drop.
                    state.stats.rolled_back_writes += 1;
                }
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
    pub(super) fn schema_generation(&self) -> u64 {
        self.0.schema_generation.load(Ordering::Acquire)
    }

    pub(super) fn publish_schema(&self) -> SchemaPublication<'_> {
        // The native writer is unique, including the code that publishes DDL.
        let previous = self.0.schema_generation.fetch_add(1, Ordering::AcqRel);
        debug_assert_eq!(previous & 1, 0);
        SchemaPublication(&self.0.schema_generation)
    }

    pub(crate) fn register_connection(&self) -> Result<ConnectionPermit> {
        let mut state = self.0.state.lock().unwrap();
        ready(&state)?;
        let ticket = next_ticket(&mut state)?;
        let activity = Arc::new(ReadActivity::default());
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
            .started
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

    #[cfg(feature = "mmdb-prototype")]
    pub(super) fn optimistic_write(
        &self,
        wait: WriteWait,
        cancellation: Option<&CancellationToken>,
    ) -> Result<Permit> {
        let start = Instant::now();
        let mut state = self.0.state.lock().unwrap();
        ready(&state)?;
        if cancellation.is_some_and(CancellationToken::is_cancelled) {
            state.stats.cancelled_writers += 1;
            state
                .stats
                .record_wait(start.elapsed(), Some(ErrorKind::Cancelled));
            return Err(cancelled_error());
        }
        if matches!(wait, WriteWait::Timeout(timeout) if !timeout.is_zero() && start.elapsed() >= timeout)
        {
            state.stats.rejected_writers += 1;
            state
                .stats
                .record_wait(start.elapsed(), Some(ErrorKind::Busy));
            return Err(busy(start));
        }
        let ticket = next_ticket(&mut state)?;
        let granted = Instant::now();
        state.optimistic_writers.insert(ticket, granted);
        state.stats.admitted_writers += 1;
        state.stats.record_wait(granted.duration_since(start), None);
        Ok(Permit::Optimistic {
            admission: self.clone(),
            ticket,
            granted,
            finished: false,
            started: false,
            ddl: false,
        })
    }

    pub(super) fn write(
        &self,
        wait: WriteWait,
        cancellation: Option<&CancellationToken>,
    ) -> Result<Permit> {
        let start = Instant::now();
        let deadline = match wait {
            WriteWait::Timeout(timeout) => Some(start.checked_add(timeout).ok_or_else(|| {
                Error::new(ErrorKind::InvalidArgument, "writer timeout is too large")
            })?),
            _ => None,
        };
        if let Some(token) = cancellation {
            token.register(&self.0);
        }
        let cancelled = || cancellation.is_some_and(CancellationToken::is_cancelled);
        let mut state = self.0.state.lock().unwrap();
        ready(&state)?;
        if cancelled() {
            state.stats.cancelled_writers += 1;
            state
                .stats
                .record_wait(start.elapsed(), Some(ErrorKind::Cancelled));
            return Err(cancelled_error());
        }
        state.prune_waiters();
        if deadline.is_some_and(|end| Instant::now() >= end)
            && wait != WriteWait::Timeout(Duration::ZERO)
        {
            state.stats.rejected_writers += 1;
            state
                .stats
                .record_wait(start.elapsed(), Some(ErrorKind::Busy));
            return Err(busy(start));
        }
        if state.writer.is_none() && state.queue.is_empty() {
            return Ok(self.grant(&mut state, start));
        }
        if matches!(wait, WriteWait::NoWait | WriteWait::Timeout(Duration::ZERO)) {
            state.stats.rejected_writers += 1;
            state
                .stats
                .record_wait(start.elapsed(), Some(ErrorKind::Busy));
            return Err(busy(start));
        }
        let ticket = next_ticket(&mut state)?;
        state.queue.push_back(QueuedWriter {
            ticket,
            deadline,
            cancellation: cancellation.cloned(),
        });
        loop {
            let failure = if let Err(error) = ready(&state) {
                Some(error)
            } else if cancelled() {
                state.stats.cancelled_writers += 1;
                Some(cancelled_error())
            } else if deadline.is_some_and(|end| Instant::now() >= end) {
                state.stats.rejected_writers += 1;
                Some(busy(start))
            } else {
                None
            };
            if let Some(error) = failure {
                state.queue.retain(|queued| queued.ticket != ticket);
                state.stats.record_wait(start.elapsed(), Some(error.kind()));
                self.0.changed.notify_all();
                return Err(error);
            }
            if state.writer.is_none()
                && state
                    .queue
                    .front()
                    .is_some_and(|queued| queued.ticket == ticket)
            {
                state.queue.pop_front();
                return Ok(self.grant(&mut state, start));
            }
            state = if let Some(deadline) = deadline {
                let remaining = deadline.saturating_duration_since(Instant::now());
                self.0.changed.wait_timeout(state, remaining).unwrap().0
            } else {
                self.0.changed.wait(state).unwrap()
            };
        }
    }

    fn grant(&self, state: &mut State, start: Instant) -> Permit {
        let granted = Instant::now();
        state.writer = Some(granted);
        state.stats.admitted_writers += 1;
        state.stats.record_wait(granted.duration_since(start), None);
        Permit::Write {
            admission: self.clone(),
            granted,
            finished: false,
            started: false,
            ddl: false,
        }
    }

    pub(super) fn check_commit_allowed(&self) -> Result<()> {
        let state = self.0.state.lock().unwrap();
        if state.lifecycle == Lifecycle::Maintenance {
            Ok(())
        } else {
            ready(&state)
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
        state.prune_waiters();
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

    pub(crate) fn maintenance(&self, wait: WriteWait) -> Result<MaintenancePermit> {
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
        let mut state = self.0.state.lock().unwrap();
        ready(&state)?;
        state.prune_waiters();
        if wait == WriteWait::NoWait && !state.drained() {
            return Err(Error::new(
                ErrorKind::InUse,
                "database has live connections or transactions",
            ));
        }
        self.0.set_lifecycle(&mut state, Lifecycle::Maintenance);
        self.0.changed.notify_all();
        loop {
            if state.lifecycle != Lifecycle::Maintenance {
                return Err(ready(&state).unwrap_err());
            }
            if state.drained() {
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
        stats.pending_writers = state.queue.len();
        stats.active_writers = usize::from(state.writer.is_some()) + state.optimistic_count();
        stats.active_writer = stats.active_writers != 0;
        stats.active_readers = state.readers.len();
        stats.oldest_read_age = state.readers.values().next().map(Instant::elapsed);
        let now = self.0.nanos();
        for (ticket, activity) in &state.connections {
            let start = activity.started.load(Ordering::Acquire);
            if start == 0 {
                continue;
            }
            stats.active_readers += 1;
            let age = Duration::from_nanos(now.saturating_sub(start));
            if stats.oldest_read_age.is_none_or(|existing| age > existing) {
                stats.oldest_read_age = Some(age);
                stats.oldest_read_connection = Some(*ticket);
            }
        }
        stats.oldest_write_age = state.writer.as_ref().map(Instant::elapsed);
        #[cfg(feature = "mmdb-prototype")]
        if let Some(oldest) = state.optimistic_writers.values().next() {
            let age = oldest.elapsed();
            if stats.oldest_write_age.is_none_or(|previous| age > previous) {
                stats.oldest_write_age = Some(age);
            }
        }
        stats
    }
}

pub(super) struct SchemaPublication<'a>(&'a AtomicU64);

impl Drop for SchemaPublication<'_> {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Release);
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

fn cancelled_error() -> Error {
    Error::new(ErrorKind::Cancelled, "writer admission cancelled")
}

fn busy(start: Instant) -> Error {
    Error::new(
        ErrorKind::Busy,
        format!("writer slot unavailable after {:?}", start.elapsed()),
    )
}
