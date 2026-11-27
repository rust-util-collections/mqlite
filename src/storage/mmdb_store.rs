//! Experimental MMDB adapter with snapshot reads and serializable grouped commits.
//! The production redb adapter remains the default while this candidate is measured.

use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet, HashSet, VecDeque},
    fs,
    ops::Bound,
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex, OnceLock, RwLock,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread::{self, JoinHandle},
};

use arc_swap::ArcSwapOption;
use mmdb::{ArcSnapshot, DB, DBIterator, DbOptions, DurabilityMode, WriteBatch, WriteOptions};

use super::mmdb_cache::{PackedRange, ReadCache};
use super::{DatabaseOptions, PhysicalTable, backup, layout};
use crate::{Error, ErrorKind, Result};

type Key = Vec<u8>;
type Edits = BTreeMap<Key, Option<Vec<u8>>>;

fn storage_error(error: mmdb::Error) -> Error {
    let kind = match error.kind() {
        mmdb::ErrorKind::Corruption => ErrorKind::Corrupt,
        mmdb::ErrorKind::Busy => ErrorKind::Busy,
        mmdb::ErrorKind::ReadOnly => ErrorKind::ReadOnly,
        mmdb::ErrorKind::DbClosed => ErrorKind::Closed,
        mmdb::ErrorKind::InvalidArgument => ErrorKind::InvalidArgument,
        _ => ErrorKind::Storage,
    };
    Error::caused_by(kind, error)
}

fn key(table: PhysicalTable, suffix: &[u8]) -> Key {
    let mut result = Vec::with_capacity(1 + suffix.len());
    result.push(table as u8);
    result.extend_from_slice(suffix);
    result
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Interval {
    lower: Key,
    upper: Key,
}

impl Interval {
    fn new(table: PhysicalTable, bounds: (Bound<&[u8]>, Bound<&[u8]>)) -> Self {
        let lower = match bounds.0 {
            Bound::Unbounded => vec![table as u8],
            Bound::Included(value) => key(table, value),
            Bound::Excluded(value) => {
                let mut result = key(table, value);
                result.push(0);
                result
            }
        };
        let upper = match bounds.1 {
            Bound::Unbounded => vec![table as u8 + 1],
            Bound::Excluded(value) => key(table, value),
            Bound::Included(value) => {
                let mut result = key(table, value);
                result.push(0);
                result
            }
        };
        Self { lower, upper }
    }

    fn contains(&self, key: &[u8]) -> bool {
        self.lower.as_slice() <= key && key < self.upper.as_slice()
    }
}

pub(crate) struct Published {
    epoch: u64,
    schema: u64,
    snapshot: ArcSnapshot,
    db: Arc<DB>,
    faulted: Arc<AtomicBool>,
    cache: Arc<ReadCache>,
}

pub(crate) enum PinnedBytes {
    Native(mmdb::PinnedSlice),
    Cached(Arc<[u8]>),
}

impl PinnedBytes {
    pub(crate) fn as_slice(&self) -> &[u8] {
        match self {
            Self::Native(value) => value.as_ref(),
            Self::Cached(value) => value.as_ref(),
        }
    }
}

impl Published {
    pub(crate) fn get_pinned(
        &self,
        table: PhysicalTable,
        suffix: &[u8],
    ) -> Result<Option<PinnedBytes>> {
        let (cached, admit) = if table == PhysicalTable::Rows {
            self.cache.probe_point(self.epoch, suffix)
        } else {
            (None, true)
        };
        if let Some(bytes) = cached {
            return Ok(Some(PinnedBytes::Cached(bytes)));
        }
        let options = self.snapshot.read_options().with_fill_cache(admit);
        let mut native_key = super::codec::KeyBytes::from_slice(&[table as u8]);
        native_key.extend_from_slice(suffix);
        let value = self
            .db
            .get_pinned_with_options(&options, &native_key)
            .map_err(storage_error)?;
        if table == PhysicalTable::Rows
            && admit
            && let Some(bytes) = &value
        {
            self.cache.insert_point(self.epoch, suffix, bytes.as_ref());
        }
        Ok(value.map(PinnedBytes::Native))
    }

    fn iter_range(&self, interval: &Interval, fill_cache: bool) -> Result<DBIterator> {
        let options = self.snapshot.read_options().with_fill_cache(fill_cache);
        if super::codec::prefix_successor(&interval.lower).as_deref()
            == Some(interval.upper.as_slice())
        {
            self.db.iter_with_prefix(&interval.lower, &options)
        } else {
            self.db
                .iter_with_range(&options, Some(&interval.lower), Some(&interval.upper))
        }
        .map_err(storage_error)
    }
}

struct History {
    epoch: u64,
    keys: Vec<Key>,
    bytes: usize,
}

#[derive(Default)]
struct Dependencies {
    points: HashSet<Key>,
    intervals: Vec<Interval>,
    bytes: usize,
}

impl Dependencies {
    fn point(&mut self, key: &[u8], limit: usize) -> Result<()> {
        if self.points.contains(key) {
            return Ok(());
        }
        let charge = key.len().saturating_add(64);
        reserve(self.bytes, charge, limit)?;
        self.points.insert(key.to_vec());
        self.bytes += charge;
        Ok(())
    }

    fn range(&mut self, interval: &Interval, limit: usize) -> Result<()> {
        if self.intervals.contains(interval) {
            return Ok(());
        }
        let charge = interval
            .lower
            .len()
            .saturating_add(interval.upper.len())
            .saturating_add(64);
        reserve(self.bytes, charge, limit)?;
        self.intervals.push(interval.clone());
        self.bytes += charge;
        Ok(())
    }

    fn observes(&self, key: &[u8]) -> bool {
        self.points.contains(key) || self.intervals.iter().any(|interval| interval.contains(key))
    }
}

#[derive(Default)]
struct Overlay {
    changes: Edits,
    bytes: usize,
}

impl Overlay {
    fn put(&mut self, key: Key, value: Option<&[u8]>, limit: usize) -> Result<()> {
        let charge = key
            .len()
            .saturating_add(value.map_or(0, |v| v.len()))
            .saturating_add(80);
        let old_charge = self.changes.get(&key).map_or(0, |old| {
            key.len()
                .saturating_add(old.as_ref().map_or(0, Vec::len))
                .saturating_add(80)
        });
        reserve(self.bytes.saturating_sub(old_charge), charge, limit)?;
        self.changes.insert(key, value.map(Vec::from));
        self.bytes = self.bytes - old_charge + charge;
        Ok(())
    }
}

fn reserve(used: usize, additional: usize, limit: usize) -> Result<()> {
    if used.checked_add(additional).is_none_or(|size| size > limit) {
        Err(Error::new(
            ErrorKind::ResourceLimit,
            "MMDB transaction memory budget exceeded",
        ))
    } else {
        Ok(())
    }
}

struct Request {
    epoch: u64,
    dependencies: Dependencies,
    overlay: Overlay,
    reply: mpsc::SyncSender<Result<()>>,
}

impl Request {
    fn conflicts<'a>(&self, keys: impl Iterator<Item = &'a Key>) -> bool {
        keys.into_iter()
            .any(|key| self.overlay.changes.contains_key(key) || self.dependencies.observes(key))
    }
}

#[derive(Default)]
struct CommitState {
    epoch: u64,
    floor: u64,
    history: VecDeque<History>,
    history_bytes: usize,
    writers: BTreeMap<u64, usize>,
    pending: VecDeque<Request>,
    committing: bool,
    closing: bool,
}

impl CommitState {
    fn trim(&mut self, limit: usize) {
        let oldest = self.writers.keys().next().copied().unwrap_or(self.epoch);
        while self
            .history
            .front()
            .is_some_and(|record| record.epoch <= oldest || self.history_bytes > limit)
        {
            let record = self.history.pop_front().unwrap();
            self.floor = record.epoch;
            self.history_bytes -= record.bytes;
        }
    }
}

struct Core {
    db: Arc<DB>,
    published: Arc<ArcSwapOption<Published>>,
    state: Mutex<CommitState>,
    changed: Condvar,
    faulted: Arc<AtomicBool>,
    cache: Arc<ReadCache>,
    limit: usize,
    history_limit: usize,
    #[cfg(test)]
    panic_gate: Mutex<Option<CommitGate>>,
    #[cfg(test)]
    hold_gate: Mutex<Option<CommitGate>>,
    #[cfg(test)]
    commit_fault: Mutex<Option<CommitFault>>,
}

#[cfg(test)]
struct CommitGate {
    entered: mpsc::SyncSender<()>,
    proceed: mpsc::Receiver<()>,
}

#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
enum CommitFault {
    BeforeNativeWrite,
    AfterWalSync,
}

impl Core {
    fn lock_state(&self) -> Result<std::sync::MutexGuard<'_, CommitState>> {
        self.state.lock().map_err(|_| {
            self.faulted.store(true, Ordering::Release);
            Error::new(ErrorKind::Storage, "MMDB commit state was poisoned")
        })
    }

    fn snapshot(&self) -> Result<Arc<Published>> {
        if self.faulted.load(Ordering::Acquire) {
            return Err(Error::new(
                ErrorKind::Storage,
                "MMDB commit coordinator requires reopening",
            ));
        }
        self.published
            .load_full()
            .ok_or_else(|| Error::new(ErrorKind::Closed, "MMDB store is closed"))
    }

    fn begin_write(self: &Arc<Self>) -> Result<WriteTxn> {
        let mut state = self.lock_state()?;
        let published = self.snapshot()?;
        if state.closing {
            return Err(Error::new(ErrorKind::Closed, "MMDB store is closing"));
        }
        *state.writers.entry(published.epoch).or_insert(0) += 1;
        drop(state);
        let lease = WriterLease {
            core: self.clone(),
            epoch: published.epoch,
        };
        let mut dependencies = Dependencies::default();
        // Every writer depends on the schema generation, including writes with
        // a cached prepared plan that perform no catalog B-tree accesses.
        dependencies.point(
            &key(PhysicalTable::Meta, layout::CATALOG_VERSION),
            self.limit,
        )?;
        Ok(WriteTxn {
            lease,
            published,
            dependencies: RefCell::new(dependencies),
            overlay: RefCell::new(Overlay::default()),
        })
    }

    fn enqueue(&self, request: Request, receive: mpsc::Receiver<Result<()>>) -> Result<()> {
        let direct = {
            let mut state = self.lock_state()?;
            if state.closing || self.faulted.load(Ordering::Acquire) {
                return Err(Error::new(
                    ErrorKind::Storage,
                    "MMDB commit coordinator cannot accept writes",
                ));
            }
            if !state.committing
                && state.pending.is_empty()
                && state.writers.len() == 1
                && state.writers.values().next() == Some(&1)
            {
                // No other active writer can benefit from grouping. Use the
                // same validation, WAL sync and publication path on the caller
                // without a round trip through the worker thread.
                state.committing = true;
                Some(request)
            } else {
                state.pending.push_back(request);
                self.changed.notify_one();
                None
            }
        };
        if let Some(request) = direct {
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                self.commit_group(vec![request])
            })) {
                Ok(()) => self.release_commit(),
                Err(_) => self.fail_pending(),
            }
        }
        receive
            .recv()
            .map_err(|_| Error::new(ErrorKind::CommitUnknown, "MMDB commit worker disappeared"))?
    }

    fn release_commit(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        debug_assert!(state.committing);
        state.committing = false;
        self.changed.notify_all();
    }

    fn fail_pending(&self) {
        self.faulted.store(true, Ordering::Release);
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.committing = false;
        for request in state.pending.drain(..) {
            let _ = request.reply.send(Err(Error::new(
                ErrorKind::Storage,
                "MMDB commit coordinator stopped",
            )));
        }
        self.changed.notify_all();
    }

    fn run(&self) {
        loop {
            let group = {
                let mut state = self.state.lock().unwrap();
                while state.pending.is_empty() || state.committing {
                    if state.pending.is_empty() && state.closing && !state.committing {
                        return;
                    }
                    state = self.changed.wait(state).unwrap();
                }
                state.committing = true;
                let mut queued = Vec::new();
                let mut bytes = 0usize;
                while let Some(next) = state.pending.front() {
                    if queued.len() >= 64
                        || (!queued.is_empty()
                            && bytes.saturating_add(next.overlay.bytes) > 8 * 1024 * 1024)
                    {
                        break;
                    }
                    bytes = bytes.saturating_add(next.overlay.bytes);
                    queued.push(state.pending.pop_front().unwrap());
                }
                queued
            };
            self.commit_group(group);
            self.release_commit();
        }
    }

    fn commit_group(&self, group: Vec<Request>) {
        #[cfg(test)]
        let injected_fault = self.commit_fault.lock().unwrap().take();
        #[cfg(test)]
        let panic_this_group = if let Some(gate) = self.panic_gate.lock().unwrap().take() {
            gate.entered.send(()).unwrap();
            gate.proceed.recv().unwrap();
            true
        } else {
            false
        };
        let mut accepted = Vec::new();
        let mut written = BTreeSet::new();
        let mut batch = WriteBatch::new();
        let schema_key = key(PhysicalTable::Meta, layout::CATALOG_VERSION);
        let mut schema = match self.snapshot() {
            Ok(snapshot) => snapshot.schema,
            Err(_) => {
                for request in group {
                    let _ = request.reply.send(Err(Error::new(
                        ErrorKind::Storage,
                        "MMDB commit coordinator stopped",
                    )));
                }
                return;
            }
        };
        {
            let state = self.state.lock().unwrap();
            #[cfg(test)]
            if panic_this_group {
                panic!("injected commit-worker panic with state lock");
            }
            if state.epoch == u64::MAX {
                drop(state);
                for request in group {
                    let _ = request.reply.send(Err(Error::new(
                        ErrorKind::ResourceLimit,
                        "MMDB commit epoch exhausted",
                    )));
                }
                return;
            }
            for request in group {
                let conflicting = request.epoch < state.floor
                    || state
                        .history
                        .iter()
                        .filter(|r| r.epoch > request.epoch)
                        .any(|r| request.conflicts(r.keys.iter()))
                    || request.conflicts(written.iter());
                if conflicting {
                    let _ = request.reply.send(Err(Error::new(
                        ErrorKind::SerializationFailure,
                        "MMDB transaction conflicts with an intervening commit",
                    )));
                    continue;
                }
                for (key, value) in &request.overlay.changes {
                    written.insert(key.clone());
                    if let Some(value) = value {
                        batch.put(key, value);
                    } else {
                        batch.delete(key);
                    }
                    if key == &schema_key {
                        // The SQL catalog writes this fixed eight-byte metadata key.
                        if let Some(number) = value
                            .as_ref()
                            .and_then(|bytes| bytes.as_slice().try_into().ok())
                            .map(u64::from_be_bytes)
                        {
                            schema = number;
                        }
                    }
                }
                accepted.push(request.reply);
            }
        }
        if accepted.is_empty() {
            return;
        }
        #[cfg(test)]
        if let Some(gate) = self.hold_gate.lock().unwrap().take() {
            gate.entered.send(()).unwrap();
            gate.proceed.recv().unwrap();
        }
        if self.faulted.load(Ordering::Acquire) {
            for reply in accepted {
                let _ = reply.send(Err(Error::new(
                    ErrorKind::Storage,
                    "MMDB commit coordinator stopped before native write",
                )));
            }
            return;
        }
        #[cfg(test)]
        if injected_fault == Some(CommitFault::BeforeNativeWrite) {
            self.faulted.store(true, Ordering::Release);
            for reply in accepted {
                let _ = reply.send(Err(Error::new(
                    ErrorKind::Storage,
                    "injected failure before native write",
                )));
            }
            return;
        }
        let options = WriteOptions::default().with_durability(DurabilityMode::WalSync);
        match self.db.write_with_options(&options, batch) {
            Ok(()) => {
                #[cfg(test)]
                if injected_fault == Some(CommitFault::AfterWalSync) {
                    self.faulted.store(true, Ordering::Release);
                    for reply in accepted {
                        let _ = reply.send(Err(Error::new(
                            ErrorKind::CommitUnknown,
                            "injected failure after durable group write",
                        )));
                    }
                    return;
                }
                let snapshot = self.db.arc_snapshot();
                let mut state = self.state.lock().unwrap();
                state.epoch += 1;
                let epoch = state.epoch;
                let keys = written.into_iter().collect::<Vec<_>>();
                let bytes = keys
                    .iter()
                    .map(|key| key.len() + size_of::<Key>())
                    .sum::<usize>();
                self.cache.publish(
                    epoch,
                    keys.iter()
                        .filter_map(|key| key.strip_prefix(&[PhysicalTable::Rows as u8])),
                );
                state.history_bytes += bytes;
                state.history.push_back(History { epoch, keys, bytes });
                self.published.store(Some(Arc::new(Published {
                    epoch,
                    schema,
                    snapshot,
                    db: self.db.clone(),
                    faulted: self.faulted.clone(),
                    cache: self.cache.clone(),
                })));
                state.trim(self.history_limit);
                drop(state);
                // Acknowledge only after durable data and the new read root are published.
                for reply in accepted {
                    let _ = reply.send(Ok(()));
                }
            }
            Err(error) => {
                self.faulted.store(true, Ordering::Release);
                for reply in accepted {
                    let _ = reply.send(Err(Error::caused_by(
                        ErrorKind::CommitUnknown,
                        error.clone(),
                    )));
                }
            }
        }
    }
}

struct WriterLease {
    core: Arc<Core>,
    epoch: u64,
}

impl Drop for WriterLease {
    fn drop(&mut self) {
        let mut state = self.core.state.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(count) = state.writers.get_mut(&self.epoch) {
            *count -= 1;
            if *count == 0 {
                state.writers.remove(&self.epoch);
            }
        }
        state.trim(self.core.history_limit);
    }
}

#[cfg(unix)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct DirectoryIdentity(u64, u64);

#[cfg(not(unix))]
type DirectoryIdentity = PathBuf;

fn identity(path: &Path) -> Result<DirectoryIdentity> {
    let metadata = fs::metadata(path).map_err(Error::io)?;
    if !metadata.is_dir() {
        return Err(Error::new(
            ErrorKind::InvalidDatabase,
            "expected an MMDB database directory",
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(DirectoryIdentity(metadata.dev(), metadata.ino()))
    }
    #[cfg(not(unix))]
    path.canonicalize().map_err(Error::io)
}

fn registry() -> &'static Mutex<HashSet<DirectoryIdentity>> {
    static OPEN: OnceLock<Mutex<HashSet<DirectoryIdentity>>> = OnceLock::new();
    OPEN.get_or_init(|| Mutex::new(HashSet::new()))
}

type Registration = Arc<DirectoryRegistration>;

#[derive(Debug)]
struct DirectoryRegistration(DirectoryIdentity);

impl DirectoryRegistration {
    fn reserve(path: &Path) -> Result<Registration> {
        let id = identity(path)?;
        if !registry().lock().unwrap().insert(id.clone()) {
            return Err(Error::new(
                ErrorKind::InUse,
                "MMDB directory is already in use",
            ));
        }
        Ok(Arc::new(Self(id)))
    }

    fn verify(&self, path: &Path) -> Result<()> {
        if identity(path)? != self.0 {
            return Err(Error::new(
                ErrorKind::InUse,
                "MMDB directory identity changed",
            ));
        }
        Ok(())
    }
}

impl Drop for DirectoryRegistration {
    fn drop(&mut self) {
        registry().lock().unwrap().remove(&self.0);
    }
}

struct Opened {
    core: Arc<Core>,
    worker: Option<JoinHandle<()>>,
    stopped: bool,
    registration: Registration,
}

impl Opened {
    fn stop(&mut self) -> Result<()> {
        if self.stopped {
            return Ok(());
        }
        let joined = if let Some(handle) = self.worker.take() {
            {
                let mut state = self.core.state.lock().unwrap_or_else(|p| p.into_inner());
                state.closing = true;
                self.core.changed.notify_all();
            }
            handle
                .join()
                .map_err(|_| Error::new(ErrorKind::Storage, "MMDB commit worker panicked"))
        } else {
            Ok(())
        };
        self.core.published.store(None);
        let closed = self.core.db.close().map_err(storage_error);
        self.stopped = true;
        // Always close the native store, even when the worker already failed.
        joined.and(closed)
    }
}

impl Drop for Opened {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

pub(crate) struct Store {
    path: PathBuf,
    opened: RwLock<Option<Opened>>,
    published: Arc<ArcSwapOption<Published>>,
}

impl std::fmt::Debug for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MmdbPrototype")
            .field("path", &self.path)
            .finish()
    }
}

impl Store {
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    fn options(options: &DatabaseOptions, create: bool) -> Result<DbOptions> {
        if options.cache_size == 0
            || options.undo_memory_limit == 0
            || options.statement_memory_limit == 0
            || options.mmdb_transaction_memory_limit == 0
        {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "memory budgets must be positive",
            ));
        }
        let mut native = DbOptions::default();
        native.create_if_missing = create;
        native.error_if_exists = create;
        native.write_buffer_size = (options.cache_size / 4).max(1024 * 1024);
        native.max_immutable_memtables = 2;
        native.block_cache_capacity = (options.cache_size / 4).max(1024 * 1024) as u64;
        native.sst_mmap_capacity = options.mmdb_sst_mmap_capacity;
        native.sst_index_capacity = options.mmdb_sst_index_capacity;
        native.prefix_len = 1;
        // The native layout study favors larger data/index blocks and more
        // frequent restart keys for this mixed row/index storage layout.
        native.block_size = options.mmdb_sst_block_size;
        native.block_restart_interval = 4;
        Ok(native)
    }

    pub(crate) fn create_new(path: &Path, options: &DatabaseOptions) -> Result<Self> {
        let native = Self::options(options, true)?;
        let path = std::path::absolute(path).map_err(Error::io)?;
        fs::create_dir(&path).map_err(Error::io)?;
        let registration = DirectoryRegistration::reserve(&path)?;
        let db = DB::open(native, &path).map_err(storage_error)?;
        registration.verify(&path)?;
        let mut batch = WriteBatch::new();
        for (name, value) in [
            (layout::MARKER_KEY, layout::MARKER),
            (layout::FORMAT_KEY, &layout::FORMAT_VERSION.to_be_bytes()),
            (layout::FEATURES_KEY, &0_u64.to_be_bytes()),
            (layout::NEXT_OBJECT_ID, &1_u64.to_be_bytes()),
            (layout::CATALOG_VERSION, &0_u64.to_be_bytes()),
        ] {
            batch.put(&key(PhysicalTable::Meta, name), value);
        }
        db.write_with_options(
            &WriteOptions::default().with_durability(DurabilityMode::WalSync),
            batch,
        )
        .map_err(|error| Error::caused_by(ErrorKind::CommitUnknown, error))?;
        backup::sync_dir(&path)
            .and_then(|_| backup::sync_dir(backup::parent(&path)))
            .map_err(|error| Error::caused_by(ErrorKind::CommitUnknown, error))?;
        let published = Arc::new(ArcSwapOption::empty());
        let opened = Self::start(db, options, registration, published.clone())?;
        Ok(Self {
            path,
            opened: RwLock::new(Some(opened)),
            published,
        })
    }

    pub(crate) fn open(path: &Path, options: &DatabaseOptions) -> Result<Self> {
        let path = std::path::absolute(path).map_err(Error::io)?;
        let registration = DirectoryRegistration::reserve(&path)?;
        let published = Arc::new(ArcSwapOption::empty());
        let opened = Self::reopen(&path, options, registration, published.clone())?;
        Ok(Self {
            path,
            opened: RwLock::new(Some(opened)),
            published,
        })
    }

    fn reopen(
        path: &Path,
        options: &DatabaseOptions,
        registration: Registration,
        published: Arc<ArcSwapOption<Published>>,
    ) -> Result<Opened> {
        registration.verify(path)?;
        if !path.join("CURRENT").is_file() {
            return Err(Error::new(
                ErrorKind::InvalidDatabase,
                "missing MMDB database marker",
            ));
        }
        let db = DB::open(Self::options(options, false)?, path).map_err(storage_error)?;
        registration.verify(path)?;
        Self::start(db, options, registration, published)
    }

    fn start(
        db: DB,
        options: &DatabaseOptions,
        registration: Registration,
        published: Arc<ArcSwapOption<Published>>,
    ) -> Result<Opened> {
        let db = Arc::new(db);
        let snapshot = db.arc_snapshot();
        let meta = |name| {
            snapshot
                .get(&key(PhysicalTable::Meta, name))
                .map_err(storage_error)
        };
        if meta(layout::MARKER_KEY)?.as_deref() != Some(layout::MARKER) {
            return Err(Error::new(
                ErrorKind::InvalidDatabase,
                "missing mqldb marker",
            ));
        }
        if meta(layout::FORMAT_KEY)?.as_deref() != Some(&layout::FORMAT_VERSION.to_be_bytes())
            || meta(layout::FEATURES_KEY)?.as_deref() != Some(&0_u64.to_be_bytes())
        {
            return Err(Error::new(
                ErrorKind::UnsupportedFormat,
                "unsupported logical format",
            ));
        }
        let schema = meta(layout::CATALOG_VERSION)?
            .and_then(|v| v.as_slice().try_into().ok())
            .map(u64::from_be_bytes)
            .ok_or_else(|| Error::new(ErrorKind::Corrupt, "missing catalog version"))?;
        if meta(layout::NEXT_OBJECT_ID)?
            .and_then(|v| v.as_slice().try_into().ok())
            .map(u64::from_be_bytes)
            .is_none_or(|id| id == 0)
        {
            return Err(Error::new(ErrorKind::Corrupt, "invalid object allocator"));
        }
        let faulted = Arc::new(AtomicBool::new(false));
        let cache = Arc::new(ReadCache::new(options.cache_size));
        let initial = Arc::new(Published {
            epoch: 0,
            schema,
            snapshot,
            db: db.clone(),
            faulted: faulted.clone(),
            cache: cache.clone(),
        });
        let core = Arc::new(Core {
            db,
            published: published.clone(),
            state: Mutex::new(CommitState::default()),
            changed: Condvar::new(),
            faulted,
            cache,
            limit: options.mmdb_transaction_memory_limit,
            history_limit: options.cache_size.saturating_mul(2).max(1024 * 1024),
            #[cfg(test)]
            panic_gate: Mutex::new(None),
            #[cfg(test)]
            hold_gate: Mutex::new(None),
            #[cfg(test)]
            commit_fault: Mutex::new(None),
        });
        let worker_core = core.clone();
        let worker = thread::Builder::new()
            .name("mqldb-mmdb-commit".to_owned())
            .spawn(move || {
                if let Err(payload) =
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| worker_core.run()))
                {
                    worker_core.fail_pending();
                    std::panic::resume_unwind(payload);
                }
            })
            .map_err(Error::io)?;
        // Publish only after the native worker is ready. Public admission is
        // closed throughout maintenance and until a new handle is returned.
        published.store(Some(initial));
        Ok(Opened {
            core,
            worker: Some(worker),
            stopped: false,
            registration,
        })
    }

    pub(crate) fn is_open(&self) -> bool {
        self.opened.read().unwrap().is_some()
    }

    pub(crate) fn storage_stats(&self) -> Result<crate::StorageStats> {
        let guard = self.opened.read().unwrap();
        let core = &guard.as_ref().ok_or_else(closed)?.core;
        let db = &core.db;
        let mem = db.memory_usage();
        let cache = db.block_cache_pool().usage();
        let mapping = db.sst_mapping_usage();
        let index = db.sst_index_usage();
        let property = |name| {
            db.get_property(name)
                .and_then(|value| value.parse::<u64>().ok())
        };
        Ok(crate::StorageStats {
            native_cache_bytes: cache
                .segmented_weighted_bytes
                .saturating_add(cache.overflow_weighted_bytes)
                .saturating_add(mem.l0_pin_bytes),
            logical_cache_bytes: core.cache.charged_bytes(),
            mapped_sst_bytes: mapping.mapped_bytes,
            mapping_capacity_fallbacks: mapping.capacity_fallbacks,
            mapping_failures: mapping.mapping_failures,
            retained_sst_index_bytes: index.retained_bytes,
            index_capacity_fallbacks: index.capacity_fallbacks,
            index_allocation_failures: index.allocation_failures,
            memtable_bytes: (mem.active_memtable_bytes as u64)
                .saturating_add(mem.immutable_memtable_bytes as u64),
            immutable_memtables: mem.immutable_memtable_count,
            compaction_pending: property("compaction-pending") == Some(1),
            cache_read_hits: property("stats.block_cache_hits").unwrap_or_default(),
            cache_read_misses: property("stats.block_cache_misses").unwrap_or_default(),
            bytes_written: property("stats.bytes_written"),
            compaction_bytes_written: property("stats.compaction_bytes_written"),
            compactions_completed: property("stats.compactions_completed"),
            flushes_completed: property("stats.flushes_completed"),
        })
    }

    pub(crate) fn close(&self) -> Result<()> {
        let mut guard = self.opened.write().unwrap();
        let mut opened = guard.take().ok_or_else(closed)?;
        opened.stop()
    }

    pub(crate) fn file_size(&self) -> Result<u64> {
        let guard = self.opened.read().unwrap();
        let opened = guard.as_ref().ok_or_else(closed)?;
        opened.registration.verify(&self.path)?;
        directory_size(&self.path)
    }

    pub(crate) fn checkpoint(&self) -> Result<()> {
        let guard = self.opened.read().unwrap();
        let opened = guard.as_ref().ok_or_else(closed)?;
        opened.core.db.flush().map_err(storage_error)
    }

    pub(crate) fn compact(&self) -> Result<bool> {
        // Database maintenance has already excluded all active transactions.
        let guard = self.opened.read().unwrap();
        let opened = guard.as_ref().ok_or_else(closed)?;
        opened.registration.verify(&self.path)?;
        let before = directory_size(&self.path)?;
        opened
            .core
            .db
            .compact_range(None, None)
            .map_err(storage_error)?;
        Ok(directory_size(&self.path)? < before)
    }

    pub(crate) fn cold_copy(
        &self,
        options: &DatabaseOptions,
        copy: impl FnOnce(&Path) -> (backup::Publication, Result<()>),
    ) -> backup::ColdResult {
        let mut guard = self.opened.write().unwrap();
        let Some(mut opened) = guard.take() else {
            return backup::ColdResult {
                publication: backup::Publication::NotPublished,
                operation: Err(closed()),
                reopen: Err(closed()),
            };
        };
        let close = opened.stop();
        // Keep the reservation even though the native engine has closed.
        // The replacement handle shares the original reservation.
        let (publication, operation) =
            match close.and_then(|_| opened.registration.verify(&self.path)) {
                Ok(()) => copy(&self.path),
                Err(error) => (backup::Publication::NotPublished, Err(error)),
            };
        let reopen = opened
            .registration
            .verify(&self.path)
            .and_then(|_| {
                DB::open(Self::options(options, false)?, &self.path).map_err(storage_error)
            })
            .and_then(|db| {
                opened.registration.verify(&self.path)?;
                Self::start(
                    db,
                    options,
                    opened.registration.clone(),
                    self.published.clone(),
                )
            });
        let reopen = match reopen {
            Ok(next) => {
                *guard = Some(next);
                Ok(())
            }
            Err(error) => Err(error),
        };
        backup::ColdResult {
            publication,
            operation,
            reopen,
        }
    }

    pub(crate) fn begin_read(&self) -> Result<StorageTxn> {
        // The public connection/activity lease already excludes native close.
        // A protected ArcSwap root avoids copying the hot Arc reference count
        // or taking the handle's lifecycle read lock for each SQL read.
        let guard = self.published.load();
        let root = guard.as_ref().ok_or_else(closed)?;
        if root.faulted.load(Ordering::Acquire) {
            return Err(Error::new(
                ErrorKind::Storage,
                "MMDB commit coordinator requires reopening",
            ));
        }
        Ok(StorageTxn::Read(ReadRoot(guard)))
    }

    pub(crate) fn begin_write(&self) -> Result<StorageTxn> {
        let guard = self.opened.read().unwrap();
        Ok(StorageTxn::Write(Box::new(
            guard.as_ref().ok_or_else(closed)?.core.begin_write()?,
        )))
    }
}

fn closed() -> Error {
    Error::new(ErrorKind::Closed, "MMDB store is closed")
}

fn directory_size(path: &Path) -> Result<u64> {
    let mut total = 0_u64;
    for entry in fs::read_dir(path).map_err(Error::io)? {
        let metadata = entry.map_err(Error::io)?.metadata().map_err(Error::io)?;
        if metadata.is_file() {
            total = total.saturating_add(metadata.len());
        }
    }
    Ok(total)
}

pub(crate) struct WriteTxn {
    lease: WriterLease,
    published: Arc<Published>,
    dependencies: RefCell<Dependencies>,
    overlay: RefCell<Overlay>,
}

pub(crate) enum StorageTxn {
    Read(ReadRoot),
    Write(Box<WriteTxn>),
}

pub(crate) struct ReadRoot(arc_swap::Guard<Option<Arc<Published>>>);

impl std::ops::Deref for ReadRoot {
    type Target = Published;
    fn deref(&self) -> &Published {
        self.0.as_deref().expect("acquired read root")
    }
}

impl std::fmt::Debug for StorageTxn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Read(_) => "MmdbRead",
            Self::Write(_) => "MmdbWrite",
        })
    }
}

impl StorageTxn {
    fn published(&self) -> &Published {
        match self {
            Self::Read(published) => published,
            Self::Write(txn) => &txn.published,
        }
    }

    pub(crate) fn schema_version(&self) -> Result<u64> {
        Ok(self.published().schema)
    }

    pub(crate) fn commit(self) -> Result<()> {
        let Self::Write(txn) = self else {
            return Ok(());
        };
        let WriteTxn {
            lease,
            published: _,
            dependencies,
            overlay,
        } = *txn;
        let overlay = overlay.into_inner();
        if overlay.changes.is_empty() {
            return Ok(());
        }
        let (reply, receive) = mpsc::sync_channel(1);
        lease.core.enqueue(
            Request {
                epoch: lease.epoch,
                dependencies: dependencies.into_inner(),
                overlay,
                reply,
            },
            receive,
        )
    }

    pub(crate) fn mark_faulted(&self) {
        self.published().faulted.store(true, Ordering::Release);
    }

    pub(crate) fn rollback(self) -> Result<()> {
        Ok(())
    }

    pub(crate) fn with_value<T>(
        &self,
        table: PhysicalTable,
        suffix: &[u8],
        read: impl FnOnce(Option<&[u8]>) -> Result<T>,
    ) -> Result<T> {
        let key = key(table, suffix);
        if let Self::Write(txn) = self {
            txn.dependencies
                .borrow_mut()
                .point(&key, txn.lease.core.limit)?;
            let overlay = txn.overlay.borrow();
            if let Some(value) = overlay.changes.get(&key) {
                return read(value.as_deref());
            }
        }
        let published = self.published();
        let value = published
            .db
            .get_pinned_with_options(&published.snapshot.read_options(), &key)
            .map_err(storage_error)?;
        read(value.as_deref())
    }

    pub(crate) fn put(&self, table: PhysicalTable, suffix: &[u8], value: &[u8]) -> Result<()> {
        self.edit(table, suffix, Some(value))
    }

    pub(crate) fn delete(&self, table: PhysicalTable, suffix: &[u8]) -> Result<()> {
        self.edit(table, suffix, None)
    }

    fn edit(&self, table: PhysicalTable, suffix: &[u8], value: Option<&[u8]>) -> Result<()> {
        let Self::Write(txn) = self else {
            return Err(Error::new(
                ErrorKind::ReadOnly,
                "MMDB read-only transaction",
            ));
        };
        txn.overlay
            .borrow_mut()
            .put(key(table, suffix), value, txn.lease.core.limit)
    }

    pub(crate) fn visit(
        &self,
        table: PhysicalTable,
        bounds: (Bound<&[u8]>, Bound<&[u8]>),
        reverse: bool,
        visit: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        self.visit_with_policy(table, bounds, reverse, true, visit)
    }

    fn visit_with_policy(
        &self,
        table: PhysicalTable,
        bounds: (Bound<&[u8]>, Bound<&[u8]>),
        reverse: bool,
        fill_cache: bool,
        mut visit: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        let interval = Interval::new(table, bounds);
        if interval.lower >= interval.upper {
            return Ok(());
        }
        let mut native = self.published().iter_range(&interval, fill_cache)?;
        if let Self::Write(txn) = self {
            txn.dependencies
                .borrow_mut()
                .range(&interval, txn.lease.core.limit)?;
            let overlay = txn.overlay.borrow();
            let mut local = overlay
                .changes
                .range(interval.lower.clone()..interval.upper.clone());
            let mut staged = if reverse {
                local.next_back()
            } else {
                local.next()
            };
            let mut stored = step(&mut native, reverse)?;
            loop {
                let (take_stored, take_staged) = match (&stored, &staged) {
                    (None, None) => break,
                    (Some(_), None) => (true, false),
                    (None, Some(_)) => (false, true),
                    (Some((a, _)), Some((b, _))) => {
                        let ordering = if reverse {
                            a.cmp(&b.as_slice()).reverse()
                        } else {
                            a.cmp(&b.as_slice())
                        };
                        (!ordering.is_gt(), !ordering.is_lt())
                    }
                };
                if take_staged {
                    let (key, value) = staged.unwrap();
                    if let Some(value) = value
                        && !visit(&key[1..], value)?
                    {
                        break;
                    }
                    staged = if reverse {
                        local.next_back()
                    } else {
                        local.next()
                    };
                } else if take_stored {
                    let (key, value) = stored.unwrap();
                    if !visit(&key[1..], value)? {
                        break;
                    }
                }
                if take_stored {
                    stored = step(&mut native, reverse)?;
                }
            }
        } else {
            while let Some((key, value)) = step(&mut native, reverse)? {
                if !visit(&key[1..], value)? {
                    break;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn visit_bounded(
        &self,
        table: PhysicalTable,
        bounds: (Bound<&[u8]>, Bound<&[u8]>),
        reverse: bool,
        count: usize,
        mut visit: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        if count == 0 {
            return Ok(());
        }
        let published = self.published();
        let cache_key = if matches!(self, Self::Read(_)) && table == PhysicalTable::Indexes {
            let interval = Interval::new(table, bounds);
            if interval.lower >= interval.upper {
                return Ok(());
            }
            published.cache.range_key(
                published.epoch,
                interval.lower,
                interval.upper,
                reverse,
                count,
            )
        } else {
            None
        };
        if let Some(cache_key) = &cache_key
            && let Some(items) = published.cache.range(cache_key)
        {
            return items.visit(visit);
        }
        let admitted = cache_key
            .as_ref()
            .is_some_and(|key| published.cache.observe_range(key));
        let fill_cache = cache_key.is_none() || admitted;
        let mut captured =
            admitted.then(|| PackedRange::new(cache_key.as_ref().unwrap().raw_prefix()));
        let mut visited = 0usize;
        let mut stopped_early = false;
        self.visit_with_policy(table, bounds, reverse, fill_cache, |key, value| {
            visited += 1;
            if let Some(items) = &mut captured
                && !items.push(key, value)
            {
                captured = None;
            }
            let more = visit(key, value)?;
            stopped_early = !more && visited < count;
            Ok(more && visited < count)
        })?;
        if !stopped_early && let (Some(key), Some(items)) = (cache_key, captured) {
            published.cache.insert_range(key, items);
        }
        Ok(())
    }
}

fn step(iterator: &mut DBIterator, reverse: bool) -> Result<Option<(&[u8], &[u8])>> {
    if reverse {
        iterator.step_prev()
    } else {
        iterator.step_next()
    }
    .map_err(storage_error)
}

pub(crate) struct RangeCursor {
    table: PhysicalTable,
    lower: Vec<u8>,
    upper: Option<Vec<u8>>,
    reverse: bool,
    state: ScanState,
}

// Keep the native iterator inline to avoid an allocation on each range scan.
#[allow(clippy::large_enum_variant)]
enum ScanState {
    Read(DBIterator),
    Write {
        batch: std::vec::IntoIter<(Vec<u8>, Vec<u8>)>,
        continuation: Option<Vec<u8>>,
        exhausted: bool,
    },
}

impl RangeCursor {
    pub(crate) fn new(
        txn: &StorageTxn,
        table: PhysicalTable,
        lower: Vec<u8>,
        upper: Option<Vec<u8>>,
        reverse: bool,
    ) -> Result<Self> {
        let state = match txn {
            StorageTxn::Read(published) => {
                let interval = Interval::new(
                    table,
                    (
                        Bound::Included(lower.as_slice()),
                        upper.as_deref().map_or(Bound::Unbounded, Bound::Excluded),
                    ),
                );
                ScanState::Read(published.iter_range(&interval, true)?)
            }
            StorageTxn::Write(_) => ScanState::Write {
                batch: Vec::new().into_iter(),
                continuation: None,
                exhausted: false,
            },
        };
        Ok(Self {
            table,
            lower,
            upper,
            reverse,
            state,
        })
    }

    pub(crate) fn next<T>(
        &mut self,
        txn: &StorageTxn,
        budget: usize,
        read: impl FnOnce(&[u8], &[u8]) -> Result<T>,
    ) -> Result<Option<T>> {
        match &mut self.state {
            ScanState::Read(iterator) => step(iterator, self.reverse)?
                .map(|(key, value)| read(&key[1..], value))
                .transpose(),
            ScanState::Write {
                batch,
                continuation,
                exhausted,
            } => {
                if batch.len() == 0 && !*exhausted {
                    let lower = if self.reverse {
                        Bound::Included(self.lower.as_slice())
                    } else {
                        continuation
                            .as_deref()
                            .map_or(Bound::Included(self.lower.as_slice()), Bound::Excluded)
                    };
                    let upper = if self.reverse {
                        continuation
                            .as_deref()
                            .or(self.upper.as_deref())
                            .map_or(Bound::Unbounded, Bound::Excluded)
                    } else {
                        self.upper
                            .as_deref()
                            .map_or(Bound::Unbounded, Bound::Excluded)
                    };
                    let mut output = Vec::new();
                    let mut bytes = 0usize;
                    let mut stopped = false;
                    txn.visit(self.table, (lower, upper), self.reverse, |key, value| {
                        let size = key
                            .len()
                            .saturating_add(value.len())
                            .saturating_add(2 * size_of::<Vec<u8>>());
                        if bytes.saturating_add(size) > budget {
                            if output.is_empty() {
                                return Err(Error::new(
                                    ErrorKind::ResourceLimit,
                                    "scan item exceeds statement budget",
                                ));
                            }
                            stopped = true;
                            return Ok(false);
                        }
                        bytes += size;
                        output.push((key.to_vec(), value.to_vec()));
                        if output.len() == 64 {
                            stopped = true;
                            Ok(false)
                        } else {
                            Ok(true)
                        }
                    })?;
                    if let Some((last, _)) = output.last() {
                        *continuation = Some(last.clone());
                    }
                    *exhausted = !stopped;
                    *batch = output.into_iter();
                }
                batch
                    .next()
                    .map(|(key, value)| read(&key, &value))
                    .transpose()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    #[test]
    fn published_read_guard_can_move_and_keeps_its_old_snapshot() -> Result<()> {
        fn require_send<T: Send>() {}
        require_send::<StorageTxn>();
        let dir = tempfile::tempdir().unwrap();
        let store = Store::create_new(&dir.path().join("db"), &DatabaseOptions::default())?;
        let first = store.begin_write()?;
        first.put(PhysicalTable::Rows, b"key", b"old")?;
        first.commit()?;
        let old = store.begin_read()?;
        let next = store.begin_write()?;
        next.put(PhysicalTable::Rows, b"key", b"new")?;
        next.commit()?;
        thread::spawn(move || -> Result<()> {
            old.with_value(PhysicalTable::Rows, b"key", |value| {
                assert_eq!(value, Some(b"old".as_slice()));
                Ok(())
            })?;
            old.commit()
        })
        .join()
        .unwrap()?;
        let fresh = store.begin_read()?;
        fresh.with_value(PhysicalTable::Rows, b"key", |value| {
            assert_eq!(value, Some(b"new".as_slice()));
            Ok(())
        })?;
        fresh.commit()?;
        store.close()?;
        assert_eq!(store.begin_read().unwrap_err().kind(), ErrorKind::Closed);
        Ok(())
    }

    fn request(txn: StorageTxn) -> (WriterLease, Request, mpsc::Receiver<Result<()>>) {
        let StorageTxn::Write(txn) = txn else {
            panic!("expected writer")
        };
        let WriteTxn {
            lease,
            published: _,
            dependencies,
            overlay,
        } = *txn;
        let (reply, receive) = mpsc::sync_channel(1);
        let request = Request {
            epoch: lease.epoch,
            dependencies: dependencies.into_inner(),
            overlay: overlay.into_inner(),
            reply,
        };
        (lease, request, receive)
    }

    #[test]
    fn group_faults_before_write_and_after_wal_sync_reconcile_on_reopen() -> Result<()> {
        for fault in [CommitFault::BeforeNativeWrite, CommitFault::AfterWalSync] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("db");
            let options = DatabaseOptions::default();
            let store = Store::create_new(&path, &options)?;
            let core = store.opened.read().unwrap().as_ref().unwrap().core.clone();
            let old = store.begin_read()?;
            let first = store.begin_write()?;
            let second = store.begin_write()?;
            first.put(PhysicalTable::Rows, b"a", b"first")?;
            first.put(PhysicalTable::Indexes, b"idx-a", b"first-index")?;
            second.put(PhysicalTable::Rows, b"b", b"second")?;
            second.put(PhysicalTable::Indexes, b"idx-b", b"second-index")?;
            let (lease_a, req_a, reply_a) = request(first);
            let (lease_b, req_b, reply_b) = request(second);
            *core.commit_fault.lock().unwrap() = Some(fault);
            // The worker is idle. Invoke the exact group validation and native
            // write path with an explicitly paired, disjoint commit group.
            core.commit_group(vec![req_a, req_b]);
            let expected_error = if fault == CommitFault::BeforeNativeWrite {
                ErrorKind::Storage
            } else {
                ErrorKind::CommitUnknown
            };
            for reply in [reply_a, reply_b] {
                assert_eq!(
                    reply
                        .recv_timeout(Duration::from_secs(2))
                        .unwrap()
                        .unwrap_err()
                        .kind(),
                    expected_error
                );
            }
            assert!(old.with_value(PhysicalTable::Rows, b"a", |value| Ok(value.is_none()))?);
            assert_eq!(store.begin_read().unwrap_err().kind(), ErrorKind::Storage);
            assert_eq!(store.begin_write().unwrap_err().kind(), ErrorKind::Storage);
            drop(old);
            drop(lease_a);
            drop(lease_b);
            store.close()?;
            let store = Store::open(&path, &options)?;
            let read = store.begin_read()?;
            let committed = fault == CommitFault::AfterWalSync;
            for (table, key, value) in [
                (PhysicalTable::Rows, b"a".as_slice(), b"first".as_slice()),
                (PhysicalTable::Rows, b"b".as_slice(), b"second".as_slice()),
                (
                    PhysicalTable::Indexes,
                    b"idx-a".as_slice(),
                    b"first-index".as_slice(),
                ),
                (
                    PhysicalTable::Indexes,
                    b"idx-b".as_slice(),
                    b"second-index".as_slice(),
                ),
            ] {
                read.with_value(table, key, |actual| {
                    assert_eq!(actual, committed.then_some(value));
                    Ok(())
                })?;
            }
            drop(read);
            store.close()?;
        }
        Ok(())
    }

    #[test]
    fn caller_commit_and_queued_group_share_one_serialization_owner() -> Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::create_new(&dir.path().join("db"), &DatabaseOptions::default())?;
        let core = store.opened.read().unwrap().as_ref().unwrap().core.clone();
        let old = store.begin_read()?;
        let first = store.begin_write()?;
        first.put(PhysicalTable::Rows, b"a", b"first")?;
        let (entered, waiting) = mpsc::sync_channel(0);
        let (proceed, release) = mpsc::sync_channel(0);
        *core.hold_gate.lock().unwrap() = Some(CommitGate {
            entered,
            proceed: release,
        });
        let a = thread::spawn(move || first.commit());
        waiting.recv_timeout(Duration::from_secs(5)).unwrap();
        let second = store.begin_write()?;
        second.put(PhysicalTable::Rows, b"b", b"second")?;
        let concurrent = store.begin_write()?;
        concurrent.put(PhysicalTable::Rows, b"a", b"conflict")?;
        let b = thread::spawn(move || second.commit());
        let c = thread::spawn(move || concurrent.commit());
        let deadline = Instant::now() + Duration::from_secs(5);
        let reached = loop {
            let state = core.state.lock().unwrap();
            if state.pending.len() == 2 {
                break state.committing && state.epoch == 0;
            }
            drop(state);
            if Instant::now() >= deadline {
                break false;
            }
            thread::yield_now();
        };
        assert!(old.with_value(PhysicalTable::Rows, b"a", |value| Ok(value.is_none()))?);
        proceed.send(()).unwrap();
        a.join().unwrap()?;
        b.join().unwrap()?;
        assert_eq!(
            c.join().unwrap().unwrap_err().kind(),
            ErrorKind::SerializationFailure
        );
        assert!(reached);
        assert!(old.with_value(PhysicalTable::Rows, b"a", |value| Ok(value.is_none()))?);
        let fresh = store.begin_read()?;
        fresh.with_value(PhysicalTable::Rows, b"a", |value| {
            assert_eq!(value, Some(b"first".as_slice()));
            Ok(())
        })?;
        fresh.with_value(PhysicalTable::Rows, b"b", |value| {
            assert_eq!(value, Some(b"second".as_slice()));
            Ok(())
        })?;
        drop(old);
        drop(fresh);
        store.close()?;
        Ok(())
    }

    #[test]
    fn worker_panic_reports_every_pending_commit_and_allows_close() -> Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let store = Store::create_new(&path, &DatabaseOptions::default())?;
        let core = store.opened.read().unwrap().as_ref().unwrap().core.clone();
        let first = store.begin_write()?;
        first.put(PhysicalTable::Rows, b"a", b"first")?;
        let second = store.begin_write()?;
        second.put(PhysicalTable::Rows, b"b", b"second")?;

        let (entered, waiting) = mpsc::sync_channel(0);
        let (proceed, release) = mpsc::sync_channel(0);
        *core.panic_gate.lock().unwrap() = Some(CommitGate {
            entered,
            proceed: release,
        });
        let (first_result, first_wait) = mpsc::channel();
        let first_thread = thread::spawn(move || {
            first_result
                .send(first.commit().unwrap_err().kind())
                .unwrap()
        });
        waiting.recv_timeout(Duration::from_secs(5)).unwrap();

        let (second_result, second_wait) = mpsc::channel();
        let second_thread = thread::spawn(move || {
            second_result
                .send(second.commit().unwrap_err().kind())
                .unwrap()
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if !core.state.lock().unwrap().pending.is_empty() {
                break;
            }
            assert!(Instant::now() < deadline, "second commit did not enqueue");
            thread::yield_now();
        }
        proceed.send(()).unwrap();
        assert_eq!(
            first_wait.recv_timeout(Duration::from_secs(5)).unwrap(),
            ErrorKind::CommitUnknown
        );
        assert_eq!(
            second_wait.recv_timeout(Duration::from_secs(5)).unwrap(),
            ErrorKind::Storage
        );
        first_thread.join().unwrap();
        second_thread.join().unwrap();
        assert_eq!(store.begin_write().unwrap_err().kind(), ErrorKind::Storage);
        assert_eq!(store.close().unwrap_err().kind(), ErrorKind::Storage);
        drop(store);
        let reopened = Store::open(&path, &DatabaseOptions::default())?;
        let tx = reopened.begin_read()?;
        assert!(!tx.with_value(PhysicalTable::Rows, b"a", |v| Ok(v.is_some()))?);
        assert!(!tx.with_value(PhysicalTable::Rows, b"b", |v| Ok(v.is_some()))?);
        tx.commit()?;
        reopened.close()
    }

    #[test]
    fn inline_commit_panic_disconnects_its_reply_and_drains_new_waiters() -> Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let store = Store::create_new(&path, &DatabaseOptions::default())?;
        let core = store.opened.read().unwrap().as_ref().unwrap().core.clone();
        let first = store.begin_write()?;
        first.put(PhysicalTable::Rows, b"a", b"first")?;
        let (entered, waiting) = mpsc::sync_channel(0);
        let (proceed, release) = mpsc::sync_channel(0);
        *core.panic_gate.lock().unwrap() = Some(CommitGate {
            entered,
            proceed: release,
        });
        let (first_result, first_wait) = mpsc::channel();
        let a = thread::spawn(move || {
            first_result
                .send(first.commit().unwrap_err().kind())
                .unwrap()
        });
        waiting.recv_timeout(Duration::from_secs(5)).unwrap();
        let second = store.begin_write()?;
        second.put(PhysicalTable::Rows, b"b", b"second")?;
        let (second_result, second_wait) = mpsc::channel();
        let b = thread::spawn(move || {
            second_result
                .send(second.commit().unwrap_err().kind())
                .unwrap()
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        let queued = loop {
            if !core.state.lock().unwrap().pending.is_empty() {
                break true;
            }
            if Instant::now() >= deadline {
                break false;
            }
            thread::yield_now();
        };
        proceed.send(()).unwrap();
        assert!(queued);
        assert_eq!(
            first_wait.recv_timeout(Duration::from_secs(5)).unwrap(),
            ErrorKind::CommitUnknown
        );
        assert_eq!(
            second_wait.recv_timeout(Duration::from_secs(5)).unwrap(),
            ErrorKind::Storage
        );
        a.join().unwrap();
        b.join().unwrap();
        assert_eq!(store.begin_write().unwrap_err().kind(), ErrorKind::Storage);
        let _ = store.close();
        let reopened = Store::open(&path, &DatabaseOptions::default())?;
        let read = reopened.begin_read()?;
        for key in [b"a", b"b"] {
            assert!(read.with_value(PhysicalTable::Rows, key, |value| Ok(value.is_none()))?);
        }
        drop(read);
        reopened.close()?;
        Ok(())
    }
}
