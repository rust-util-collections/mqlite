//! MMDB storage with snapshot reads and serializable grouped commits.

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
        let mut native_key = super::codec::KeyBytes::from_slice(&[table as u8]);
        native_key.extend_from_slice(suffix);
        let cacheable = matches!(table, PhysicalTable::Rows | PhysicalTable::Unique);
        let (cached, admit) = if cacheable {
            self.cache.probe_point(self.epoch, &native_key)
        } else {
            (None, true)
        };
        if let Some(bytes) = cached {
            return Ok(Some(PinnedBytes::Cached(bytes)));
        }
        let options = self.snapshot.read_options().with_fill_cache(true);
        let value = self
            .db
            .get_pinned_with_options(&options, &native_key)
            .map_err(storage_error)?;
        if cacheable
            && admit
            && let Some(bytes) = &value
        {
            self.cache
                .insert_point(self.epoch, &native_key, bytes.as_ref());
        }
        Ok(value.map(PinnedBytes::Native))
    }

    pub(crate) fn get_many_pinned(
        &self,
        table: PhysicalTable,
        suffixes: &[super::codec::KeyBytes],
    ) -> Result<Vec<Option<PinnedBytes>>> {
        debug_assert!(suffixes.len() <= 32);
        if suffixes.is_empty() {
            return Ok(Vec::new());
        }
        let cacheable = matches!(table, PhysicalTable::Rows | PhysicalTable::Unique);
        let mut native_keys = smallvec::SmallVec::<[super::codec::KeyBytes; 32]>::new();
        let mut results: Vec<Option<PinnedBytes>> = (0..suffixes.len()).map(|_| None).collect();
        let mut miss_slots = smallvec::SmallVec::<[(usize, bool); 32]>::new();
        for (slot, suffix) in suffixes.iter().enumerate() {
            let mut nk = super::codec::KeyBytes::from_slice(&[table as u8]);
            nk.extend_from_slice(suffix);
            if cacheable {
                let (cached, admit) = self.cache.probe_point(self.epoch, &nk);
                if let Some(bytes) = cached {
                    results[slot] = Some(PinnedBytes::Cached(bytes));
                    continue;
                }
                miss_slots.push((slot, admit));
            } else {
                miss_slots.push((slot, false));
            }
            native_keys.push(nk);
        }
        if !native_keys.is_empty() {
            let miss_refs: smallvec::SmallVec<[&[u8]; 32]> = native_keys
                .iter()
                .map(super::codec::KeyBytes::as_slice)
                .collect();
            let options = self.snapshot.read_options().with_fill_cache(true);
            let fetched = self
                .db
                .get_many_pinned_with_options(&options, &miss_refs)
                .map_err(storage_error)?;
            for ((slot, admit), (nk, value)) in
                miss_slots.into_iter().zip(native_keys.iter().zip(fetched))
            {
                if cacheable
                    && admit
                    && let Some(bytes) = &value
                {
                    self.cache.insert_point(self.epoch, nk, bytes.as_ref());
                }
                results[slot] = value.map(PinnedBytes::Native);
            }
        }
        Ok(results)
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
    /// Sorted, unique physical keys packed contiguously to eliminate per-key heap allocations.
    data: Vec<u8>,
    /// Exclusive end offset of each key in `data`.
    offsets: Vec<usize>,
    bytes: usize,
}

impl History {
    fn from_sorted_keys(epoch: u64, keys: BTreeSet<Key>) -> Self {
        let total_bytes: usize = keys.iter().map(Vec::len).sum();
        let mut data = Vec::with_capacity(total_bytes);
        let mut offsets = Vec::with_capacity(keys.len());
        for key in keys {
            data.extend_from_slice(&key);
            offsets.push(data.len());
        }
        let bytes = data
            .capacity()
            .saturating_add(offsets.capacity().saturating_mul(size_of::<usize>()));
        Self {
            epoch,
            data,
            offsets,
            bytes,
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.offsets.len()
    }

    #[inline]
    fn key_at(&self, index: usize) -> &[u8] {
        let start = index.checked_sub(1).map_or(0, |prev| self.offsets[prev]);
        &self.data[start..self.offsets[index]]
    }

    fn iter(&self) -> impl Iterator<Item = &[u8]> {
        (0..self.len()).map(|index| self.key_at(index))
    }

    fn contains(&self, key: &[u8]) -> bool {
        let mut lo = 0usize;
        let mut hi = self.len();
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match self.key_at(mid).cmp(key) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return true,
            }
        }
        false
    }

    fn has_key_in_interval(&self, interval: &Interval) -> bool {
        let mut lo = 0usize;
        let mut hi = self.len();
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.key_at(mid) < interval.lower.as_slice() {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo < self.len() && self.key_at(lo) < interval.upper.as_slice()
    }
}

const MAX_DEPENDENCY_INTERVALS: usize = 64;

#[derive(Default)]
struct Dependencies {
    points: HashSet<Key>,
    /// Sorted, disjoint, non-adjacent half-open intervals `[lower, upper)`.
    intervals: Vec<Interval>,
    bytes: usize,
}

impl Dependencies {
    fn interval_charge(interval: &Interval) -> usize {
        interval
            .lower
            .len()
            .saturating_add(interval.upper.len())
            .saturating_add(64)
    }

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
        if interval.lower >= interval.upper {
            return Ok(());
        }
        // First interval whose `upper >= interval.lower` (overlapping or adjacent).
        let pos = self
            .intervals
            .partition_point(|existing| existing.upper < interval.lower);
        let mut end = pos;
        while end < self.intervals.len() && self.intervals[end].lower <= interval.upper {
            end += 1;
        }
        if end == pos + 1
            && self.intervals[pos].lower <= interval.lower
            && self.intervals[pos].upper >= interval.upper
        {
            return Ok(());
        }
        let merged = if pos < end {
            let lower = if self.intervals[pos].lower < interval.lower {
                self.intervals[pos].lower.clone()
            } else {
                interval.lower.clone()
            };
            let upper = if self.intervals[end - 1].upper > interval.upper {
                self.intervals[end - 1].upper.clone()
            } else {
                interval.upper.clone()
            };
            Interval { lower, upper }
        } else {
            interval.clone()
        };
        let removed_charge: usize = self.intervals[pos..end]
            .iter()
            .map(Self::interval_charge)
            .sum();
        let added_charge = Self::interval_charge(&merged);
        if added_charge > removed_charge {
            reserve(self.bytes, added_charge - removed_charge, limit)?;
        }
        self.intervals.splice(pos..end, std::iter::once(merged));
        self.bytes = self.bytes - removed_charge + added_charge;
        if self.intervals.len() > MAX_DEPENDENCY_INTERVALS {
            self.coalesce_by_table();
        }
        Ok(())
    }

    /// Coalesce intervals sharing the same leading `PhysicalTable` prefix into
    /// one conservative bounding span per table so lookup and memory stay bounded.
    fn coalesce_by_table(&mut self) {
        let mut coalesced: Vec<Interval> = Vec::with_capacity(5);
        let mut old_charge = 0usize;
        let mut new_charge = 0usize;
        for interval in self.intervals.drain(..) {
            old_charge += Self::interval_charge(&interval);
            let table_byte = interval.lower.first().copied();
            if let Some(last) = coalesced.last_mut()
                && ((table_byte.is_some() && last.lower.first().copied() == table_byte)
                    || last.upper >= interval.lower)
            {
                if interval.upper > last.upper {
                    last.upper = interval.upper;
                }
                continue;
            }
            coalesced.push(interval);
        }
        for interval in &coalesced {
            new_charge += Self::interval_charge(interval);
        }
        self.intervals = coalesced;
        self.bytes = self
            .bytes
            .saturating_sub(old_charge)
            .saturating_add(new_charge);
    }

    fn observes(&self, key: &[u8]) -> bool {
        if self.points.contains(key) {
            return true;
        }
        let idx = self
            .intervals
            .partition_point(|interval| interval.upper.as_slice() <= key);
        self.intervals
            .get(idx)
            .is_some_and(|interval| interval.lower.as_slice() <= key)
    }
}

#[derive(Default)]
struct Overlay {
    changes: Edits,
    edits_per_table: [usize; 5],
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
        let table_idx = key.first().copied().map(usize::from);
        if self.changes.insert(key, value.map(Vec::from)).is_none()
            && let Some(idx) = table_idx
            && idx < self.edits_per_table.len()
        {
            self.edits_per_table[idx] += 1;
        }
        self.bytes = self.bytes - old_charge + charge;
        Ok(())
    }
}

// Apply the native per-entry format limits before the writer enters a commit
// group. The physical table prefix is part of the MMDB user key.
fn check_edit_size(suffix_len: usize, value_len: usize) -> Result<()> {
    let key_len = suffix_len.saturating_add(1);
    if key_len > mmdb::MAX_USER_KEY_SIZE {
        return Err(Error::new(
            ErrorKind::ResourceLimit,
            "physical key exceeds the MMDB key limit",
        ));
    }
    if key_len.saturating_add(value_len) > mmdb::MAX_WRITE_ENTRY_SIZE {
        return Err(Error::new(
            ErrorKind::ResourceLimit,
            "physical row or index entry exceeds the MMDB write limit",
        ));
    }
    Ok(())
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
    reply: Option<mpsc::SyncSender<Result<()>>>,
}

impl Request {
    // Both the retained history and earlier writes in this group are sorted.
    // Probe the smaller input and keep range dependencies half-open.
    fn conflicts<'a>(
        &self,
        key_count: usize,
        mut keys: impl Iterator<Item = &'a [u8]>,
        contains: impl Fn(&[u8]) -> bool,
        overlaps: impl Fn(&Interval) -> bool,
    ) -> bool {
        let request_keys = self
            .overlay
            .changes
            .len()
            .saturating_add(self.dependencies.points.len())
            .saturating_add(self.dependencies.intervals.len());
        if request_keys < key_count {
            self.overlay.changes.keys().any(|key| contains(key))
                || self.dependencies.points.iter().any(|key| contains(key))
                || self.dependencies.intervals.iter().any(overlaps)
        } else {
            keys.any(|key| {
                self.overlay.changes.contains_key(key) || self.dependencies.observes(key)
            })
        }
    }

    fn conflicts_history(&self, history: &History) -> bool {
        self.conflicts(
            history.len(),
            history.iter(),
            |key| history.contains(key),
            |interval| history.has_key_in_interval(interval),
        )
    }

    fn conflicts_written(&self, written: &BTreeSet<Key>) -> bool {
        self.conflicts(
            written.len(),
            written.iter().map(Vec::as_slice),
            |key| written.contains(key),
            |interval| {
                written
                    .range::<[u8], _>((
                        Bound::Included(interval.lower.as_slice()),
                        Bound::Excluded(interval.upper.as_slice()),
                    ))
                    .next()
                    .is_some()
            },
        )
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

    fn commit_txn(&self, epoch: u64, dependencies: Dependencies, overlay: Overlay) -> Result<()> {
        {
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
                // without a channel allocation or worker round trip.
                state.committing = true;
            } else {
                let (reply, receive) = mpsc::sync_channel(1);
                state.pending.push_back(Request {
                    epoch,
                    dependencies,
                    overlay,
                    reply: Some(reply),
                });
                self.changed.notify_one();
                drop(state);
                return receive.recv().map_err(|_| {
                    Error::new(ErrorKind::CommitUnknown, "MMDB commit worker disappeared")
                })?;
            }
        }
        let mut direct = [Request {
            epoch,
            dependencies,
            overlay,
            reply: None,
        }];
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.commit_slice(&mut direct)
        })) {
            Ok(result) => {
                self.release_commit();
                result.unwrap_or_else(|| {
                    Err(Error::new(
                        ErrorKind::CommitUnknown,
                        "MMDB commit worker disappeared",
                    ))
                })
            }
            Err(_) => {
                self.fail_pending();
                Err(Error::new(
                    ErrorKind::CommitUnknown,
                    "MMDB commit worker disappeared",
                ))
            }
        }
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
            if let Some(reply) = request.reply {
                let _ = reply.send(Err(Error::new(
                    ErrorKind::Storage,
                    "MMDB commit coordinator stopped",
                )));
            }
        }
        self.changed.notify_all();
    }

    fn run(&self) {
        loop {
            let mut group = {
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
            self.commit_slice(&mut group);
            self.release_commit();
        }
    }

    #[cfg(test)]
    fn commit_group(&self, mut group: Vec<Request>) {
        self.commit_slice(&mut group);
    }

    fn finish_reply(
        reply: Option<mpsc::SyncSender<Result<()>>>,
        direct_result: &mut Option<Result<()>>,
        outcome: Result<()>,
    ) {
        if let Some(reply) = reply {
            let _ = reply.send(outcome);
        } else {
            *direct_result = Some(outcome);
        }
    }

    fn commit_slice(&self, group: &mut [Request]) -> Option<Result<()>> {
        let mut direct_result = None;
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
        let mut schema = match self.snapshot() {
            Ok(snapshot) => snapshot.schema,
            Err(_) => {
                for request in group.iter_mut() {
                    Self::finish_reply(
                        request.reply.take(),
                        &mut direct_result,
                        Err(Error::new(
                            ErrorKind::Storage,
                            "MMDB commit coordinator stopped",
                        )),
                    );
                }
                return direct_result;
            }
        };
        let mut written = BTreeSet::new();
        let mut accepted_indices = Vec::with_capacity(group.len());
        let mut rejected_replies = Vec::new();
        let mut epoch_exhausted = false;
        {
            let state = self.state.lock().unwrap();
            #[cfg(test)]
            if panic_this_group {
                panic!("injected commit-worker panic with state lock");
            }
            if state.epoch == u64::MAX {
                epoch_exhausted = true;
            } else {
                for (index, request) in group.iter_mut().enumerate() {
                    let conflicting = request.epoch < state.floor
                        || state
                            .history
                            .iter()
                            .rev()
                            .take_while(|r| r.epoch > request.epoch)
                            .any(|r| request.conflicts_history(r))
                        || request.conflicts_written(&written);
                    if conflicting {
                        rejected_replies.push(request.reply.take());
                        continue;
                    }
                    for key in request.overlay.changes.keys() {
                        written.insert(key.clone());
                    }
                    accepted_indices.push(index);
                }
            }
        }
        if epoch_exhausted {
            for request in group.iter_mut() {
                Self::finish_reply(
                    request.reply.take(),
                    &mut direct_result,
                    Err(Error::new(
                        ErrorKind::ResourceLimit,
                        "MMDB commit epoch exhausted",
                    )),
                );
            }
            return direct_result;
        }
        for reply in rejected_replies {
            Self::finish_reply(
                reply,
                &mut direct_result,
                Err(Error::new(
                    ErrorKind::SerializationFailure,
                    "MMDB transaction conflicts with an intervening commit",
                )),
            );
        }
        if accepted_indices.is_empty() {
            return direct_result;
        }
        // Assemble the native WriteBatch outside `Core.state` — `state.committing`
        // already serializes commit validation, native write, and publication.
        let mut batch = WriteBatch::new();
        let schema_key = key(PhysicalTable::Meta, layout::CATALOG_VERSION);
        let mut accepted = Vec::with_capacity(accepted_indices.len());
        for index in accepted_indices {
            let request = &mut group[index];
            for (key, value) in &request.overlay.changes {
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
            accepted.push(request.reply.take());
        }
        #[cfg(test)]
        if let Some(gate) = self.hold_gate.lock().unwrap().take() {
            gate.entered.send(()).unwrap();
            gate.proceed.recv().unwrap();
        }
        if self.faulted.load(Ordering::Acquire) {
            for reply in accepted {
                Self::finish_reply(
                    reply,
                    &mut direct_result,
                    Err(Error::new(
                        ErrorKind::Storage,
                        "MMDB commit coordinator stopped before native write",
                    )),
                );
            }
            return direct_result;
        }
        #[cfg(test)]
        if injected_fault == Some(CommitFault::BeforeNativeWrite) {
            self.faulted.store(true, Ordering::Release);
            for reply in accepted {
                Self::finish_reply(
                    reply,
                    &mut direct_result,
                    Err(Error::new(
                        ErrorKind::Storage,
                        "injected failure before native write",
                    )),
                );
            }
            return direct_result;
        }
        let options = WriteOptions::default().with_durability(DurabilityMode::WalSync);
        match self.db.write_with_options(&options, batch) {
            Ok(()) => {
                #[cfg(test)]
                if injected_fault == Some(CommitFault::AfterWalSync) {
                    self.faulted.store(true, Ordering::Release);
                    for reply in accepted {
                        Self::finish_reply(
                            reply,
                            &mut direct_result,
                            Err(Error::new(
                                ErrorKind::CommitUnknown,
                                "injected failure after durable group write",
                            )),
                        );
                    }
                    return direct_result;
                }
                let snapshot = self.db.arc_snapshot();
                let mut history = History::from_sorted_keys(0, written);
                let mut state = self.state.lock().unwrap();
                state.epoch += 1;
                let epoch = state.epoch;
                history.epoch = epoch;
                self.cache.publish(
                    epoch,
                    history.iter().filter(|key| {
                        matches!(
                            key.first().copied(),
                            Some(b)
                                if b == PhysicalTable::Rows as u8
                                    || b == PhysicalTable::Unique as u8
                        )
                    }),
                );
                state.history_bytes += history.bytes;
                state.history.push_back(history);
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
                    Self::finish_reply(reply, &mut direct_result, Ok(()));
                }
            }
            Err(error) => {
                self.faulted.store(true, Ordering::Release);
                for reply in accepted {
                    Self::finish_reply(
                        reply,
                        &mut direct_result,
                        Err(Error::caused_by(ErrorKind::CommitUnknown, error.clone())),
                    );
                }
            }
        }
        direct_result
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
        f.debug_struct("MmdbStore")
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
        native.block_cache_capacity = (options.cache_size / 2).max(1024 * 1024) as u64;
        native.target_file_size_base = (native.write_buffer_size as u64)
            .saturating_mul(2)
            .max(4 * 1024 * 1024);
        native.max_bytes_for_level_base = (native.write_buffer_size as u64)
            .saturating_mul(4)
            .max(16 * 1024 * 1024);
        native.max_background_compactions =
            thread::available_parallelism().map_or(2, |n| n.get().clamp(2, 4));
        native.prefix_len = 1;
        // The native layout study favors larger data/index blocks and more
        // frequent restart keys for this mixed row/index storage layout.
        native.block_size = 8192;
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
                "missing mqlite marker",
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
            .name("mqlite-mmdb-commit".to_owned())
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

    pub(crate) fn read_pinned(
        &self,
        table: PhysicalTable,
        key: &[u8],
    ) -> Result<Option<PinnedBytes>> {
        match self {
            Self::Read(root) => root.get_pinned(table, key),
            Self::Write(_) => Err(Error::new(
                ErrorKind::InvalidState,
                "borrowed row requires a read snapshot",
            )),
        }
    }

    pub(crate) fn read_many_pinned(
        &self,
        table: PhysicalTable,
        keys: &[super::codec::KeyBytes],
    ) -> Result<Vec<Option<PinnedBytes>>> {
        match self {
            Self::Read(root) => root.get_many_pinned(table, keys),
            Self::Write(_) => Err(Error::new(
                ErrorKind::InvalidState,
                "batched pinned reads require a read snapshot",
            )),
        }
    }

    pub(crate) fn schema_version(&self) -> u64 {
        self.published().schema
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
        lease
            .core
            .commit_txn(lease.epoch, dependencies.into_inner(), overlay)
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
        let mut native_key = super::codec::KeyBytes::from_slice(&[table as u8]);
        native_key.extend_from_slice(suffix);
        if let Self::Write(txn) = self {
            txn.dependencies
                .borrow_mut()
                .point(&native_key, txn.lease.core.limit)?;
            let overlay = txn.overlay.borrow();
            if let Some(value) = overlay.changes.get(native_key.as_slice()) {
                return read(value.as_deref());
            }
        }
        let published = self.published();
        let cacheable = matches!(table, PhysicalTable::Rows | PhysicalTable::Unique);
        let (cached, admit) = if cacheable {
            published.cache.probe_point(published.epoch, &native_key)
        } else {
            (None, false)
        };
        if let Some(bytes) = cached {
            return read(Some(bytes.as_ref()));
        }
        let value = published
            .db
            .get_pinned_with_options(&published.snapshot.read_options(), &native_key)
            .map_err(storage_error)?;
        if cacheable
            && admit
            && let Some(bytes) = &value
        {
            published
                .cache
                .insert_point(published.epoch, &native_key, bytes.as_ref());
        }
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
        check_edit_size(suffix.len(), value.map_or(0, <[u8]>::len))?;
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
            if overlay.edits_per_table[table as usize] == 0 {
                drop(overlay);
                while let Some((key, value)) = step(&mut native, reverse)? {
                    if !visit(&key[1..], value)? {
                        break;
                    }
                }
                return Ok(());
            }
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

fn position_native(native: &mut DBIterator, reverse: bool, started: &mut bool) -> Result<bool> {
    if reverse {
        if *started {
            native.prev();
        } else {
            native.seek_to_last();
            *started = true;
        }
    } else {
        if *started {
            native.advance();
        } else {
            *started = true;
        }
        let _ = native.valid();
    }
    if let Some(err) = native.error() {
        return Err(storage_error(err.clone()));
    }
    Ok(native.key().is_some())
}

pub(crate) struct RangeCursor {
    table: PhysicalTable,
    reverse: bool,
    state: ScanState,
}

// Keep the native iterator inline to avoid an allocation on each range scan.
#[allow(clippy::large_enum_variant)]
enum ScanState {
    Empty,
    Read(DBIterator),
    Write {
        interval: Interval,
        native: DBIterator,
        native_started: bool,
        native_ready: bool,
        native_done: bool,
        last_overlay: Option<Vec<u8>>,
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
        let interval = Interval::new(
            table,
            (
                Bound::Included(lower.as_slice()),
                upper.as_deref().map_or(Bound::Unbounded, Bound::Excluded),
            ),
        );
        let state = if interval.lower >= interval.upper {
            ScanState::Empty
        } else {
            match txn {
                StorageTxn::Read(published) => {
                    ScanState::Read(published.iter_range(&interval, true)?)
                }
                StorageTxn::Write(write_txn) => {
                    write_txn
                        .dependencies
                        .borrow_mut()
                        .range(&interval, write_txn.lease.core.limit)?;
                    let native = write_txn.published.iter_range(&interval, true)?;
                    ScanState::Write {
                        interval,
                        native,
                        native_started: false,
                        native_ready: false,
                        native_done: false,
                        last_overlay: None,
                    }
                }
            }
        };
        Ok(Self {
            table,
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
            ScanState::Empty => Ok(None),
            ScanState::Read(iterator) => step(iterator, self.reverse)?
                .map(|(key, value)| read(&key[1..], value))
                .transpose(),
            ScanState::Write {
                interval,
                native,
                native_started,
                native_ready,
                native_done,
                last_overlay,
            } => {
                let StorageTxn::Write(write_txn) = txn else {
                    return Err(Error::new(
                        ErrorKind::InvalidState,
                        "write cursor requires a write transaction",
                    ));
                };
                if write_txn.overlay.borrow().edits_per_table[self.table as usize] == 0
                    && !*native_ready
                {
                    if *native_done {
                        return Ok(None);
                    }
                    if !position_native(native, self.reverse, native_started)? {
                        *native_done = true;
                        return Ok(None);
                    }
                    let key_buf = super::codec::KeyBytes::from_slice(&native.key().unwrap()[1..]);
                    if key_buf.spilled() && key_buf.len() > budget {
                        return Err(Error::new(
                            ErrorKind::ResourceLimit,
                            "scan item exceeds statement budget",
                        ));
                    }
                    let value = native.value().unwrap();
                    return read(key_buf.as_slice(), value).map(Some);
                }
                if *native_started && !*native_ready && last_overlay.is_none() {
                    if *native_done {
                        return Ok(None);
                    }
                    // Anchor the overlay scan at the last yielded native key so
                    // transitioning out of the zero-edit fast path mid-cursor
                    // never re-emits or belatedly emits earlier overlay keys.
                    *last_overlay = native.key().map(Vec::from);
                }
                loop {
                    if !*native_done && !*native_ready {
                        if position_native(native, self.reverse, native_started)? {
                            *native_ready = true;
                        } else {
                            *native_done = true;
                        }
                    }
                    let native_key = if *native_ready { native.key() } else { None };
                    let overlay = write_txn.overlay.borrow();
                    let staged = if self.reverse {
                        if last_overlay.as_deref() == Some(interval.lower.as_slice()) {
                            None
                        } else {
                            let upper =
                                last_overlay.as_deref().unwrap_or(interval.upper.as_slice());
                            overlay
                                .changes
                                .range::<[u8], _>((
                                    Bound::Included(interval.lower.as_slice()),
                                    Bound::Excluded(upper),
                                ))
                                .next_back()
                        }
                    } else {
                        let lower = last_overlay
                            .as_deref()
                            .map_or(Bound::Included(interval.lower.as_slice()), Bound::Excluded);
                        overlay
                            .changes
                            .range::<[u8], _>((lower, Bound::Excluded(interval.upper.as_slice())))
                            .next()
                    };
                    let (take_stored, take_staged) = match (native_key, staged) {
                        (None, None) => return Ok(None),
                        (Some(_), None) => (true, false),
                        (None, Some(_)) => (false, true),
                        (Some(a), Some((b, _))) => {
                            let ord = if self.reverse {
                                a.cmp(b.as_slice()).reverse()
                            } else {
                                a.cmp(b.as_slice())
                            };
                            (!ord.is_gt(), !ord.is_lt())
                        }
                    };
                    if take_staged {
                        let (staged_key, staged_val) = staged.unwrap();
                        if take_stored {
                            *native_ready = false;
                        }
                        *last_overlay = Some(staged_key.clone());
                        if let Some(value) = staged_val {
                            return read(&staged_key[1..], value).map(Some);
                        }
                        continue;
                    }
                    drop(overlay);
                    *native_ready = false;
                    let key_buf = super::codec::KeyBytes::from_slice(&native.key().unwrap()[1..]);
                    if key_buf.spilled() && key_buf.len() > budget {
                        return Err(Error::new(
                            ErrorKind::ResourceLimit,
                            "scan item exceeds statement budget",
                        ));
                    }
                    let value = native.value().unwrap();
                    return read(key_buf.as_slice(), value).map(Some);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    #[test]
    fn native_edit_limits_include_the_table_prefix_and_allow_exact_fits() -> Result<()> {
        let suffix = mmdb::MAX_USER_KEY_SIZE - 1;
        let value = mmdb::MAX_WRITE_ENTRY_SIZE - mmdb::MAX_USER_KEY_SIZE;
        check_edit_size(suffix, 0)?;
        check_edit_size(suffix, value)?;
        for (suffix_len, value_len) in [
            (suffix + 1, 0),
            (suffix, value + 1),
            (usize::MAX, 0),
            (0, usize::MAX),
        ] {
            let error = check_edit_size(suffix_len, value_len).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::ResourceLimit);
            assert!(!error.requires_reopen());
        }
        Ok(())
    }

    #[test]
    fn a_small_writer_probes_only_its_dependencies_and_edits() -> Result<()> {
        use std::cell::Cell;
        let written: BTreeSet<_> = (0..8192u32).map(|n| n.to_be_bytes().to_vec()).collect();
        let mut dependencies = Dependencies::default();
        dependencies.point(
            &key(PhysicalTable::Meta, layout::CATALOG_VERSION),
            usize::MAX,
        )?;
        let mut overlay = Overlay::default();
        overlay.put(
            key(PhysicalTable::Rows, b"next"),
            Some(b"value"),
            usize::MAX,
        )?;
        let request = Request {
            epoch: 0,
            overlay,
            dependencies,
            reply: None,
        };
        let probes = Cell::new(0);
        assert!(!request.conflicts(
            written.len(),
            written.iter().map(|_| panic!("walked the group write set")),
            |key| {
                probes.set(probes.get() + 1);
                written.contains(key)
            },
            |_| panic!("unexpected range probe"),
        ));
        assert_eq!(probes.get(), 2);
        Ok(())
    }

    #[test]
    fn group_and_history_probes_match_point_write_and_range_dependencies() -> Result<()> {
        let mut dependencies = Dependencies::default();
        dependencies.point(b"point", usize::MAX)?;
        dependencies.range(
            &Interval {
                lower: b"range-a".to_vec(),
                upper: b"range-c".to_vec(),
            },
            usize::MAX,
        )?;
        let mut overlay = Overlay::default();
        overlay.put(b"write".to_vec(), None, usize::MAX)?;
        let request = Request {
            epoch: 0,
            overlay,
            dependencies,
            reply: None,
        };
        for (key, conflict) in [
            (b"point".as_slice(), true),
            (b"write", true),
            (b"range-a", true),
            (b"range-b", true),
            (b"range-c", false),
            (b"absent", false),
        ] {
            for padding in [0, 32] {
                let mut written: BTreeSet<_> = (0..padding)
                    .map(|i: u32| i.to_be_bytes().to_vec())
                    .collect();
                written.insert(key.to_vec());
                assert_eq!(request.conflicts_written(&written), conflict);
                let history = History::from_sorted_keys(1, written);
                assert_eq!(request.conflicts_history(&history), conflict);
            }
        }
        Ok(())
    }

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
            reply: Some(reply),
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

    #[test]
    fn writer_range_cursor_stays_monotonic_across_mid_scan_edits() -> Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::create_new(&dir.path().join("db"), &DatabaseOptions::default())?;
        let seed = store.begin_write()?;
        for k in [b"k3", b"k5", b"k9"] {
            seed.put(PhysicalTable::Rows, k, b"base")?;
        }
        seed.commit()?;

        // Forward: step once on the 0-edit fast path (yields k3), then insert an
        // earlier key (k1), overwrite the already-yielded key (k3), and insert a
        // later key (k7). Remaining yields must be strictly monotonic (> k3).
        let w_fwd = store.begin_write()?;
        let mut fwd = RangeCursor::new(&w_fwd, PhysicalTable::Rows, b"k0".to_vec(), None, false)?;
        let first = fwd
            .next(&w_fwd, 64 * 1024, |k, v| Ok((k.to_vec(), v.to_vec())))?
            .unwrap();
        assert_eq!(first, (b"k3".to_vec(), b"base".to_vec()));
        w_fwd.put(PhysicalTable::Rows, b"k1", b"early")?;
        w_fwd.put(PhysicalTable::Rows, b"k3", b"updated")?;
        w_fwd.put(PhysicalTable::Rows, b"k7", b"mid")?;
        let mut rest = Vec::new();
        while let Some(item) = fwd.next(&w_fwd, 64 * 1024, |k, v| Ok((k.to_vec(), v.to_vec())))? {
            rest.push(item);
        }
        assert_eq!(
            rest,
            vec![
                (b"k5".to_vec(), b"base".to_vec()),
                (b"k7".to_vec(), b"mid".to_vec()),
                (b"k9".to_vec(), b"base".to_vec()),
            ]
        );
        drop(fwd);
        w_fwd.rollback()?;

        // Reverse: step once on the 0-edit fast path (yields k9), then mutate k9,
        // k99 (after k9), and k7 (before k9). Remaining yields must stay strictly < k9.
        let w_rev = store.begin_write()?;
        let mut rev = RangeCursor::new(&w_rev, PhysicalTable::Rows, b"k0".to_vec(), None, true)?;
        let first_rev = rev
            .next(&w_rev, 64 * 1024, |k, v| Ok((k.to_vec(), v.to_vec())))?
            .unwrap();
        assert_eq!(first_rev, (b"k9".to_vec(), b"base".to_vec()));
        w_rev.put(PhysicalTable::Rows, b"k99", b"late")?;
        w_rev.put(PhysicalTable::Rows, b"k9", b"updated")?;
        w_rev.put(PhysicalTable::Rows, b"k7", b"mid")?;
        let mut rest_rev = Vec::new();
        while let Some(item) = rev.next(&w_rev, 64 * 1024, |k, v| Ok((k.to_vec(), v.to_vec())))? {
            rest_rev.push(item);
        }
        assert_eq!(
            rest_rev,
            vec![
                (b"k7".to_vec(), b"mid".to_vec()),
                (b"k5".to_vec(), b"base".to_vec()),
                (b"k3".to_vec(), b"base".to_vec()),
            ]
        );
        drop(rev);
        w_rev.rollback()?;
        store.close()?;
        Ok(())
    }
}
