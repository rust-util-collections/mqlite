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
    thread,
};

use arc_swap::ArcSwapOption;
use mmdb::{ArcSnapshot, DB, DBIterator, DbOptions, DurabilityMode, WriteBatch, WriteOptions};

use super::mmdb_cache::{CachedValue, PackedRange, ReadCache};
use super::{DatabaseOptions, PhysicalTable, backup, layout};
use crate::{Error, ErrorKind, Result};

type Key = Vec<u8>;
type Edits = BTreeMap<Key, Option<Vec<u8>>>;

const FIRST_UNKNOWN_SPACE: u8 = PhysicalTable::Indexes as u8 + 1;

/// Bound the encoded row together with the caller's logical key and the native
/// key built for the pinned lookup while all three coexist.
fn budget_pinned(key_live: usize, value_len: usize, limit: usize) -> Result<()> {
    if key_live.saturating_add(value_len) > limit {
        Err(Error::new(
            ErrorKind::ResourceLimit,
            "statement memory budget exceeded",
        ))
    } else {
        Ok(())
    }
}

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

fn key_bytes(table: PhysicalTable, suffix: &[u8]) -> super::codec::KeyBytes {
    let mut result = super::codec::KeyBytes::with_capacity(1 + suffix.len());
    result.push(table as u8);
    result.extend_from_slice(suffix);
    result
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Interval {
    lower: super::codec::KeyBytes,
    upper: super::codec::KeyBytes,
}

impl Interval {
    fn new(table: PhysicalTable, bounds: (Bound<&[u8]>, Bound<&[u8]>)) -> Self {
        let lower = match bounds.0 {
            Bound::Unbounded => super::codec::KeyBytes::from_slice(&[table as u8]),
            Bound::Included(value) => key_bytes(table, value),
            Bound::Excluded(value) => {
                let mut result = key_bytes(table, value);
                result.push(0);
                result
            }
        };
        let upper = match bounds.1 {
            Bound::Unbounded => super::codec::KeyBytes::from_slice(&[table as u8 + 1]),
            Bound::Excluded(value) => key_bytes(table, value),
            Bound::Included(value) => {
                let mut result = key_bytes(table, value);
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
    catalog: Arc<crate::catalog::CatalogCache>,
}

pub(crate) enum PinnedBytes {
    Native(mmdb::PinnedSlice),
    Cached(CachedValue),
}

impl PinnedBytes {
    pub(crate) fn as_slice(&self) -> &[u8] {
        match self {
            Self::Native(value) => value.as_ref(),
            Self::Cached(value) => value.as_slice(),
        }
    }

    #[inline]
    pub(crate) fn is_validated_for(&self, table_id: u64) -> bool {
        table_id != 0 && matches!(self, Self::Cached(value) if value.validated_table() == table_id)
    }

    #[inline]
    pub(crate) fn mark_validated_for(&self, table_id: u64) {
        if let Self::Cached(value) = self {
            value.mark_validated_table(table_id);
        }
    }
}

impl Published {
    pub(crate) fn get_pinned(
        &self,
        table: PhysicalTable,
        suffix: &[u8],
        limit: usize,
    ) -> Result<Option<PinnedBytes>> {
        let mut native_key = super::codec::KeyBytes::from_slice(&[table as u8]);
        native_key.extend_from_slice(suffix);
        // The caller's logical key and this native key stay live beside the
        // encoded row while the storage callback projects it, so bound all three
        // here where the native key still exists.
        let key_live = suffix.len().saturating_add(native_key.len());
        let cacheable = matches!(table, PhysicalTable::Rows | PhysicalTable::Indexes);
        let fill_block_cache = table == PhysicalTable::Indexes || !cacheable;
        let (cached, admit) = if cacheable {
            self.cache.probe_point(self.epoch, &native_key)
        } else {
            (None, false)
        };
        if let Some(bytes) = cached {
            budget_pinned(key_live, bytes.len(), limit)?;
            return Ok(Some(PinnedBytes::Cached(bytes)));
        }
        let options = self
            .snapshot
            .read_options()
            .with_fill_cache(fill_block_cache)
            .with_fill_index_cache(true);
        if cacheable {
            // Borrow cold SST blocks via MMDB's thread-local scratch buffer
            // instead of allocating a transient 8 KiB `Arc<Vec<u8>>` block.
            let mut needs_native_pin = false;
            let copied = self
                .db
                .with_value(&options, &native_key, |value| -> Result<_> {
                    let Some(bytes) = value else {
                        return Ok(None);
                    };
                    budget_pinned(key_live, bytes.len(), limit)?;
                    // If only one copy fits, release the borrowed slice and pin the
                    // same row from this immutable snapshot below.
                    if bytes.len() > limit.saturating_sub(key_live).saturating_sub(bytes.len()) {
                        needs_native_pin = true;
                        return Ok(None);
                    }
                    let cached = if admit {
                        self.cache
                            .insert_point(self.epoch, &native_key, bytes)
                            .unwrap_or_else(|| CachedValue::new(bytes))
                    } else {
                        CachedValue::new(bytes)
                    };
                    Ok(Some(PinnedBytes::Cached(cached)))
                })
                .map_err(storage_error)??;
            if !needs_native_pin {
                return Ok(copied);
            }
        }
        let value = self
            .db
            .get_pinned_with_options(&options, &native_key)
            .map_err(storage_error)?;
        if let Some(bytes) = &value {
            let bytes: &[u8] = bytes.as_ref();
            budget_pinned(key_live, bytes.len(), limit)?;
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
        let cacheable = matches!(table, PhysicalTable::Rows);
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
            let options = self
                .snapshot
                .read_options()
                .with_fill_cache(!cacheable)
                .with_fill_index_cache(true);
            let mut fetched: [Option<mmdb::PinnedSlice>; 32] = std::array::from_fn(|_| None);
            self.db
                .get_many_pinned_into(&options, &miss_refs, &mut fetched[..miss_refs.len()])
                .map_err(storage_error)?;
            for ((slot, admit), (nk, slot_val)) in miss_slots.into_iter().zip(
                native_keys
                    .iter()
                    .zip(fetched[..miss_refs.len()].iter_mut()),
            ) {
                let value = slot_val.take();
                results[slot] = match value {
                    Some(pin) if cacheable && admit => {
                        if let Some(cached) = self.cache.insert_point(self.epoch, nk, pin.as_ref())
                        {
                            Some(PinnedBytes::Cached(cached))
                        } else {
                            Some(PinnedBytes::Native(pin))
                        }
                    }
                    Some(pin) => Some(PinnedBytes::Native(pin)),
                    None => None,
                };
            }
        }
        Ok(results)
    }

    fn iter_range(&self, interval: &Interval, fill_cache: bool) -> Result<DBIterator> {
        let options = self
            .snapshot
            .read_options()
            .with_fill_cache(fill_cache)
            .with_fill_index_cache(true);
        self.db
            .iter_with_range(&options, Some(&interval.lower), Some(&interval.upper))
            .map_err(storage_error)
    }
}

#[inline]
fn is_schema_version_key(key: &[u8]) -> bool {
    key.first().copied() == Some(PhysicalTable::Meta as u8) && &key[1..] == layout::CATALOG_VERSION
}

struct History {
    epoch: u64,
    /// Sorted, unique physical keys packed contiguously to eliminate per-key heap allocations.
    data: Vec<u8>,
    /// Exclusive end offset of each key in `data`.
    offsets: Vec<usize>,
    schema_changed: bool,
    bytes: usize,
}

impl History {
    fn from_sorted_keys_iter<'a>(
        epoch: u64,
        total_bytes: usize,
        count: usize,
        keys: impl IntoIterator<Item = &'a [u8]>,
    ) -> Self {
        let mut data = Vec::with_capacity(total_bytes);
        let mut offsets = Vec::with_capacity(count);
        let mut schema_changed = false;
        for key in keys {
            schema_changed |= is_schema_version_key(key);
            data.extend_from_slice(key);
            offsets.push(data.len());
        }
        let bytes = data
            .capacity()
            .saturating_add(offsets.capacity().saturating_mul(size_of::<usize>()));
        Self {
            epoch,
            data,
            offsets,
            schema_changed,
            bytes,
        }
    }

    #[cfg(test)]
    fn from_sorted_keys(epoch: u64, keys: BTreeSet<Key>) -> Self {
        let total_bytes: usize = keys.iter().map(Vec::len).sum();
        let count = keys.len();
        Self::from_sorted_keys_iter(epoch, total_bytes, count, keys.iter().map(Vec::as_slice))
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
    points: HashSet<super::codec::KeyBytes, super::FastBuildHasher>,
    /// Sorted, disjoint, non-adjacent half-open intervals `[lower, upper)`.
    intervals: Vec<Interval>,
    depends_on_schema: bool,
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
        self.points.insert(super::codec::KeyBytes::from_slice(key));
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OverlayValueRef<'a> {
    Unmodified,
    Tombstone,
    Value(&'a [u8]),
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum PriorOverlay {
    Unmodified,
    Tombstone,
    Value(Vec<u8>),
}

impl OverlayValueRef<'_> {
    pub(crate) fn value_len(self) -> usize {
        match self {
            Self::Unmodified | Self::Tombstone => 0,
            Self::Value(bytes) => bytes.len(),
        }
    }

    pub(crate) fn into_owned(self) -> PriorOverlay {
        match self {
            Self::Unmodified => PriorOverlay::Unmodified,
            Self::Tombstone => PriorOverlay::Tombstone,
            Self::Value(bytes) => PriorOverlay::Value(bytes.to_vec()),
        }
    }
}

#[derive(Default)]
struct Overlay {
    changes: Edits,
    edits_per_table: [usize; PhysicalTable::Indexes as usize + 1],
    key_bytes: usize,
    value_bytes: usize,
    bytes: usize,
}

impl Overlay {
    fn put(&mut self, key: Key, value: Option<&[u8]>, limit: usize) -> Result<()> {
        let key_len = key.len();
        let new_val_len = value.map_or(0, <[u8]>::len);
        let charge = key_len.saturating_add(new_val_len).saturating_add(80);
        let (existed, old_val_len, old_charge) =
            self.changes.get(&key).map_or((false, 0, 0), |old| {
                let old_len = old.as_ref().map_or(0, Vec::len);
                (
                    true,
                    old_len,
                    key_len.saturating_add(old_len).saturating_add(80),
                )
            });
        reserve(self.bytes.saturating_sub(old_charge), charge, limit)?;
        let table_idx = key.first().copied().map(usize::from);
        if self.changes.insert(key, value.map(Vec::from)).is_none() {
            self.key_bytes = self.key_bytes.saturating_add(key_len);
            if let Some(idx) = table_idx
                && idx < self.edits_per_table.len()
            {
                self.edits_per_table[idx] += 1;
            }
        }
        debug_assert_eq!(existed, old_charge != 0);
        self.value_bytes = self
            .value_bytes
            .saturating_sub(old_val_len)
            .saturating_add(new_val_len);
        self.bytes = self.bytes - old_charge + charge;
        Ok(())
    }

    fn restore(&mut self, key: Key, prior: PriorOverlay) {
        let key_len = key.len();
        let table_idx = key.first().copied().map(usize::from);
        match prior {
            PriorOverlay::Unmodified => {
                if let Some(old) = self.changes.remove(&key) {
                    let old_len = old.as_ref().map_or(0, Vec::len);
                    let old_charge = key_len.saturating_add(old_len).saturating_add(80);
                    self.key_bytes = self.key_bytes.saturating_sub(key_len);
                    self.value_bytes = self.value_bytes.saturating_sub(old_len);
                    self.bytes = self.bytes.saturating_sub(old_charge);
                    if let Some(idx) = table_idx
                        && idx < self.edits_per_table.len()
                    {
                        self.edits_per_table[idx] = self.edits_per_table[idx].saturating_sub(1);
                    }
                }
            }
            PriorOverlay::Tombstone | PriorOverlay::Value(_) => {
                let new_opt = match prior {
                    PriorOverlay::Value(v) => Some(v),
                    PriorOverlay::Tombstone => None,
                    PriorOverlay::Unmodified => unreachable!(),
                };
                let new_val_len = new_opt.as_ref().map_or(0, Vec::len);
                let charge = key_len.saturating_add(new_val_len).saturating_add(80);
                let (old_val_len, old_charge) = match self.changes.insert(key, new_opt) {
                    Some(old) => {
                        let old_len = old.as_ref().map_or(0, Vec::len);
                        (old_len, key_len.saturating_add(old_len).saturating_add(80))
                    }
                    None => {
                        self.key_bytes = self.key_bytes.saturating_add(key_len);
                        if let Some(idx) = table_idx
                            && idx < self.edits_per_table.len()
                        {
                            self.edits_per_table[idx] += 1;
                        }
                        (0, 0)
                    }
                };
                self.value_bytes = self
                    .value_bytes
                    .saturating_sub(old_val_len)
                    .saturating_add(new_val_len);
                self.bytes = self.bytes.saturating_sub(old_charge).saturating_add(charge);
            }
        }
    }

    fn batch_byte_estimate(&self) -> usize {
        // Each WriteBatch op encodes a 1B tag + 4B key len + key + optional (4B val len + val).
        self.changes
            .len()
            .saturating_mul(9)
            .saturating_add(self.key_bytes)
            .saturating_add(self.value_bytes)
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

enum FollowerOutcome {
    Done(Result<()>),
    BecomeLeader(Box<Request>),
}

#[cfg(test)]
impl FollowerOutcome {
    fn into_done(self) -> Result<()> {
        match self {
            Self::Done(result) => result,
            Self::BecomeLeader(_) => panic!("expected terminal follower outcome"),
        }
    }
}

struct Request {
    epoch: u64,
    lease_epoch: Option<u64>,
    dependencies: Dependencies,
    overlay: Overlay,
    reply: Option<mpsc::SyncSender<FollowerOutcome>>,
}

/// A verified multi-writer group whose combined batch MMDB rejected. Each
/// accepted writer is retried as its own native batch in acceptance order.
struct IndividualCommit<'a> {
    group: &'a [Request],
    accepted_indices: &'a [usize],
    accepted: smallvec::SmallVec<[Option<mpsc::SyncSender<FollowerOutcome>>; 8]>,
    initial_schema: u64,
    initial_catalog: Arc<crate::catalog::CatalogCache>,
    options: &'a WriteOptions,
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
        (self.dependencies.depends_on_schema && history.schema_changed)
            || self.conflicts(
                history.len(),
                history.iter(),
                |key| history.contains(key),
                |interval| history.has_key_in_interval(interval),
            )
    }

    fn conflicts_written_in_group(&self, written: &BTreeSet<&[u8]>, schema_changed: bool) -> bool {
        (self.dependencies.depends_on_schema && schema_changed)
            || self.conflicts(
                written.len(),
                written.iter().copied(),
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

    #[cfg(test)]
    fn conflicts_written(&self, written: &BTreeSet<Key>) -> bool {
        let schema_changed = self.dependencies.depends_on_schema
            && written.contains(&key(PhysicalTable::Meta, layout::CATALOG_VERSION));
        let refs: BTreeSet<&[u8]> = written.iter().map(Vec::as_slice).collect();
        self.conflicts_written_in_group(&refs, schema_changed)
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
    fn release_writer(&mut self, epoch: Option<u64>) {
        if let Some(epoch) = epoch
            && let Some(count) = self.writers.get_mut(&epoch)
        {
            *count -= 1;
            if *count == 0 {
                self.writers.remove(&epoch);
            }
        }
    }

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
    panicked: AtomicBool,
    cache: Arc<ReadCache>,
    catalog_limit: usize,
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
            released: false,
        };
        // Every writer depends on the schema generation, including writes with
        // a cached prepared plan that perform no catalog B-tree accesses.
        let dependencies = Dependencies {
            depends_on_schema: true,
            ..Dependencies::default()
        };
        Ok(WriteTxn {
            lease,
            published,
            dependencies: RefCell::new(dependencies),
            overlay: RefCell::new(Overlay::default()),
        })
    }

    fn commit_txn(&self, epoch: u64, dependencies: Dependencies, overlay: Overlay) -> Result<()> {
        let (leader_request, drain_pending) = {
            let mut state = match self.state.lock() {
                Ok(guard) => guard,
                Err(poisoned) => {
                    self.faulted.store(true, Ordering::Release);
                    let mut guard = poisoned.into_inner();
                    guard.release_writer(Some(epoch));
                    guard.trim(self.history_limit);
                    return Err(Error::new(
                        ErrorKind::Storage,
                        "MMDB commit state was poisoned",
                    ));
                }
            };
            if state.closing || self.faulted.load(Ordering::Acquire) {
                state.release_writer(Some(epoch));
                state.trim(self.history_limit);
                return Err(Error::new(
                    ErrorKind::Storage,
                    "MMDB commit coordinator cannot accept writes",
                ));
            }
            if !state.committing {
                state.committing = true;
                (
                    Request {
                        epoch,
                        lease_epoch: Some(epoch),
                        dependencies,
                        overlay,
                        reply: None,
                    },
                    false,
                )
            } else {
                let (reply, receive) = mpsc::sync_channel(1);
                state.pending.push_back(Request {
                    epoch,
                    lease_epoch: Some(epoch),
                    dependencies,
                    overlay,
                    reply: Some(reply),
                });
                drop(state);
                match receive.recv() {
                    Ok(FollowerOutcome::Done(result)) => return result,
                    Ok(FollowerOutcome::BecomeLeader(mut promoted)) => {
                        promoted.reply = None;
                        (*promoted, true)
                    }
                    Err(_) => {
                        return Err(Error::new(
                            ErrorKind::CommitUnknown,
                            "MMDB commit worker disappeared",
                        ));
                    }
                }
            }
        };
        self.lead_commit(leader_request, drain_pending)
    }

    fn lead_commit(&self, leader_request: Request, drain_pending: bool) -> Result<()> {
        let mut group = smallvec::SmallVec::<[Request; 8]>::new();
        group.push(leader_request);
        if drain_pending {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let mut bytes = group[0].overlay.bytes;
            while let Some(next) = state.pending.front() {
                if group.len() >= 64 || bytes.saturating_add(next.overlay.bytes) > 8 * 1024 * 1024 {
                    break;
                }
                bytes = bytes.saturating_add(next.overlay.bytes);
                group.push(state.pending.pop_front().unwrap());
            }
        }
        let mut released_commit = false;
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.commit_slice(&mut group, &mut released_commit)
        })) {
            Ok(result) => {
                if !released_commit {
                    self.handoff_or_release_commit(&mut group);
                }
                result.unwrap_or_else(|| {
                    Err(Error::new(
                        ErrorKind::CommitUnknown,
                        "MMDB commit worker disappeared",
                    ))
                })
            }
            Err(_) => {
                self.fail_group_and_pending(&mut group);
                Err(Error::new(
                    ErrorKind::CommitUnknown,
                    "MMDB commit worker disappeared",
                ))
            }
        }
    }

    fn handoff_or_release_commit(&self, group: &mut [Request]) {
        loop {
            let faulted = self.faulted.load(Ordering::Acquire);
            let mut drained_faulted = Vec::new();
            let promoted = {
                let mut state = self
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                for req in group.iter_mut() {
                    state.release_writer(req.lease_epoch.take());
                }
                if faulted {
                    while let Some(mut req) = state.pending.pop_front() {
                        state.release_writer(req.lease_epoch.take());
                        if let Some(reply) = req.reply.take() {
                            drained_faulted.push(reply);
                        }
                    }
                    state.trim(self.history_limit);
                    state.committing = false;
                    self.changed.notify_all();
                    None
                } else {
                    state.trim(self.history_limit);
                    let mut next_leader = None;
                    while let Some(mut req) = state.pending.pop_front() {
                        if let Some(reply) = req.reply.take() {
                            next_leader = Some((reply, req));
                            break;
                        }
                        state.release_writer(req.lease_epoch.take());
                    }
                    if next_leader.is_none() {
                        state.committing = false;
                        self.changed.notify_all();
                    }
                    next_leader
                }
            };
            for reply in drained_faulted {
                let _ = reply.send(FollowerOutcome::Done(Err(Error::new(
                    ErrorKind::Storage,
                    "MMDB commit coordinator stopped",
                ))));
            }
            let Some((reply, req)) = promoted else {
                return;
            };
            let lease_fallback = req.lease_epoch;
            if reply
                .send(FollowerOutcome::BecomeLeader(Box::new(req)))
                .is_ok()
            {
                return;
            }
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.release_writer(lease_fallback);
            state.trim(self.history_limit);
        }
    }

    fn fail_group_and_pending(&self, group: &mut [Request]) {
        self.panicked.store(true, Ordering::Release);
        self.faulted.store(true, Ordering::Release);
        let mut group_replies = Vec::new();
        let mut pending_replies = Vec::new();
        {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for request in group.iter_mut() {
                state.release_writer(request.lease_epoch.take());
                if let Some(reply) = request.reply.take() {
                    group_replies.push(reply);
                }
            }
            while let Some(mut request) = state.pending.pop_front() {
                state.release_writer(request.lease_epoch.take());
                if let Some(reply) = request.reply.take() {
                    pending_replies.push(reply);
                }
            }
            state.trim(self.history_limit);
            state.committing = false;
            self.changed.notify_all();
        }
        for reply in group_replies {
            let _ = reply.send(FollowerOutcome::Done(Err(Error::new(
                ErrorKind::CommitUnknown,
                "MMDB commit worker disappeared",
            ))));
        }
        for reply in pending_replies {
            let _ = reply.send(FollowerOutcome::Done(Err(Error::new(
                ErrorKind::Storage,
                "MMDB commit coordinator stopped",
            ))));
        }
    }

    #[cfg(test)]
    fn commit_group(&self, mut group: Vec<Request>) {
        let mut released_commit = false;
        self.commit_slice(&mut group, &mut released_commit);
    }

    fn finish_reply(
        reply: Option<mpsc::SyncSender<FollowerOutcome>>,
        direct_result: &mut Option<Result<()>>,
        outcome: Result<()>,
    ) {
        if let Some(reply) = reply {
            let _ = reply.send(FollowerOutcome::Done(outcome));
        } else {
            *direct_result = Some(outcome);
        }
    }

    fn commit_slice(
        &self,
        group: &mut [Request],
        released_commit: &mut bool,
    ) -> Option<Result<()>> {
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
        let (mut schema, prev_catalog) = match self.snapshot() {
            Ok(snapshot) => (snapshot.schema, snapshot.catalog.clone()),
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
        #[cfg(test)]
        if panic_this_group {
            let _state = self.state.lock().unwrap();
            panic!("injected commit-worker panic with state lock");
        }
        let multi = group.len() > 1;
        let mut replies =
            smallvec::SmallVec::<[Option<mpsc::SyncSender<FollowerOutcome>>; 8]>::with_capacity(
                group.len(),
            );
        let mut lease_epochs = smallvec::SmallVec::<[Option<u64>; 8]>::with_capacity(group.len());
        for request in group.iter_mut() {
            replies.push(request.reply.take());
            lease_epochs.push(request.lease_epoch.take());
        }
        let group: &[Request] = group;
        let mut accepted_indices = smallvec::SmallVec::<[usize; 8]>::with_capacity(group.len());
        let mut rejected_replies =
            smallvec::SmallVec::<[Option<mpsc::SyncSender<FollowerOutcome>>; 4]>::new();
        let mut epoch_exhausted = false;
        let mut next_epoch = 0u64;
        let mut written = BTreeSet::<&[u8]>::new();
        let mut written_bytes = 0usize;
        let mut group_schema_changed = false;
        {
            let mut state = self.state.lock().unwrap();
            if state.epoch == u64::MAX {
                epoch_exhausted = true;
                for lease in lease_epochs {
                    state.release_writer(lease);
                }
                state.trim(self.history_limit);
            } else {
                next_epoch = state.epoch + 1;
                // Keep every committing writer's snapshot epoch pinned until conflict
                // validation finishes so concurrent lease drops cannot trim needed history.
                for (index, request) in group.iter().enumerate() {
                    let conflicting = request.epoch < state.floor
                        || state
                            .history
                            .iter()
                            .rev()
                            .take_while(|r| r.epoch > request.epoch)
                            .any(|r| request.conflicts_history(r))
                        || (multi
                            && request.conflicts_written_in_group(&written, group_schema_changed));
                    if conflicting {
                        rejected_replies.push(replies[index].take());
                        continue;
                    }
                    if multi {
                        for key in request.overlay.changes.keys() {
                            group_schema_changed |= is_schema_version_key(key);
                            if written.insert(key.as_slice()) {
                                written_bytes = written_bytes.saturating_add(key.len());
                            }
                        }
                    }
                    accepted_indices.push(index);
                }
                for lease in lease_epochs {
                    state.release_writer(lease);
                }
                if accepted_indices.is_empty() {
                    state.trim(self.history_limit);
                }
            }
        }
        if epoch_exhausted {
            for reply in replies {
                Self::finish_reply(
                    reply,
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
        let batch_bytes: usize = accepted_indices
            .iter()
            .map(|&index| group[index].overlay.batch_byte_estimate())
            .sum();
        let mut batch = WriteBatch::with_capacity(batch_bytes);
        let mut accepted =
            smallvec::SmallVec::<[Option<mpsc::SyncSender<FollowerOutcome>>; 8]>::with_capacity(
                accepted_indices.len(),
            );
        let initial_schema = schema;
        let mut schema_mutated = false;
        for &index in &accepted_indices {
            let request = &group[index];
            for (key, value) in &request.overlay.changes {
                if let Some(value) = value {
                    batch.put(key, value);
                } else {
                    batch.delete(key);
                }
                if key.first().copied() == Some(PhysicalTable::Catalog as u8) {
                    schema_mutated = true;
                }
                if is_schema_version_key(key) {
                    schema_mutated = true;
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
            accepted.push(replies[index].take());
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
        match self.db.write_and_snapshot(&options, batch) {
            Ok(snapshot) => {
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
                if accepted_indices.len() == 1 {
                    let only = &group[accepted_indices[0]].overlay;
                    self.cache
                        .publish(next_epoch, only.changes.keys().map(Vec::as_slice));
                } else {
                    self.cache.publish(next_epoch, written.iter().copied());
                }
                let next_catalog = if schema_mutated {
                    Arc::new(crate::catalog::CatalogCache::new(self.catalog_limit))
                } else {
                    prev_catalog
                };
                let next_published = Arc::new(Published {
                    epoch: next_epoch,
                    schema,
                    snapshot,
                    db: self.db.clone(),
                    faulted: self.faulted.clone(),
                    cache: self.cache.clone(),
                    catalog: next_catalog,
                });
                let handoff = {
                    let mut state = self.state.lock().unwrap();
                    debug_assert_eq!(state.epoch + 1, next_epoch);
                    state.epoch = next_epoch;
                    self.published.store(Some(next_published));
                    if state.writers.is_empty() || self.history_limit == 0 {
                        state.history.clear();
                        state.history_bytes = 0;
                        state.floor = next_epoch;
                    } else {
                        let history = if accepted_indices.len() == 1 {
                            let only = &group[accepted_indices[0]].overlay;
                            History::from_sorted_keys_iter(
                                next_epoch,
                                only.key_bytes,
                                only.changes.len(),
                                only.changes.keys().map(Vec::as_slice),
                            )
                        } else {
                            History::from_sorted_keys_iter(
                                next_epoch,
                                written_bytes,
                                written.len(),
                                written.iter().copied(),
                            )
                        };
                        state.history_bytes += history.bytes;
                        state.history.push_back(history);
                        state.trim(self.history_limit);
                    }
                    if state.committing {
                        let mut next_leader = None;
                        while let Some(mut req) = state.pending.pop_front() {
                            if let Some(reply) = req.reply.take() {
                                next_leader = Some((reply, req));
                                break;
                            }
                            state.release_writer(req.lease_epoch.take());
                        }
                        if next_leader.is_none() {
                            state.committing = false;
                            self.changed.notify_all();
                        }
                        *released_commit = true;
                        next_leader
                    } else {
                        None
                    }
                };
                // Acknowledge only after durable data and the new read root are published.
                for reply in accepted {
                    Self::finish_reply(reply, &mut direct_result, Ok(()));
                }
                if let Some((reply, req)) = handoff {
                    let lease_fallback = req.lease_epoch;
                    if reply
                        .send(FollowerOutcome::BecomeLeader(Box::new(req)))
                        .is_err()
                    {
                        {
                            let mut state = self.state.lock().unwrap();
                            state.release_writer(lease_fallback);
                        }
                        self.handoff_or_release_commit(&mut []);
                    }
                }
            }
            Err(error) if error.kind() == mmdb::ErrorKind::InvalidArgument => {
                // MMDB returns `InvalidArgument` exclusively before sequence
                // assignment and WAL append (per-key run metadata limit,
                // range-stripe limit, or sequence exhaustion). Keep the
                // database handle healthy and isolate multi-writer groups.
                if accepted_indices.len() == 1 {
                    self.state.lock().unwrap().trim(self.history_limit);
                    for reply in accepted {
                        Self::finish_reply(
                            reply,
                            &mut direct_result,
                            Err(Error::caused_by(ErrorKind::ResourceLimit, error.clone())),
                        );
                    }
                } else {
                    self.commit_accepted_individually(
                        IndividualCommit {
                            group,
                            accepted_indices: accepted_indices.as_slice(),
                            accepted,
                            initial_schema,
                            initial_catalog: prev_catalog,
                            options: &options,
                        },
                        &mut direct_result,
                    );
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

    fn commit_accepted_individually(
        &self,
        commit: IndividualCommit<'_>,
        direct_result: &mut Option<Result<()>>,
    ) {
        let IndividualCommit {
            group,
            accepted_indices,
            accepted,
            initial_schema,
            initial_catalog,
            options,
        } = commit;
        let mut cur_schema = initial_schema;
        let mut cur_catalog = initial_catalog;
        let mut iter = accepted_indices.iter().copied().zip(accepted);
        while let Some((index, reply)) = iter.next() {
            let only = &group[index].overlay;
            let mut single_batch = WriteBatch::with_capacity(only.batch_byte_estimate());
            let mut req_schema_mutated = false;
            let mut req_next_schema = cur_schema;
            for (key, value) in &only.changes {
                if let Some(value) = value {
                    single_batch.put(key, value);
                } else {
                    single_batch.delete(key);
                }
                if key.first().copied() == Some(PhysicalTable::Catalog as u8) {
                    req_schema_mutated = true;
                }
                if is_schema_version_key(key) {
                    req_schema_mutated = true;
                    if let Some(number) = value
                        .as_ref()
                        .and_then(|bytes| bytes.as_slice().try_into().ok())
                        .map(u64::from_be_bytes)
                    {
                        req_next_schema = number;
                    }
                }
            }
            let next_ep = {
                let mut state = self.state.lock().unwrap();
                if state.epoch == u64::MAX {
                    state.trim(self.history_limit);
                    None
                } else {
                    Some(state.epoch + 1)
                }
            };
            let Some(next_ep) = next_ep else {
                Self::finish_reply(
                    reply,
                    direct_result,
                    Err(Error::new(
                        ErrorKind::ResourceLimit,
                        "MMDB commit epoch exhausted",
                    )),
                );
                continue;
            };
            if self.faulted.load(Ordering::Acquire) {
                let stopped = || {
                    Error::new(
                        ErrorKind::Storage,
                        "MMDB commit coordinator stopped before native write",
                    )
                };
                Self::finish_reply(reply, direct_result, Err(stopped()));
                for (_, remaining) in iter {
                    Self::finish_reply(remaining, direct_result, Err(stopped()));
                }
                return;
            }
            match self.db.write_and_snapshot(options, single_batch) {
                Ok(snapshot) => {
                    self.cache
                        .publish(next_ep, only.changes.keys().map(Vec::as_slice));
                    cur_schema = req_next_schema;
                    if req_schema_mutated {
                        cur_catalog =
                            Arc::new(crate::catalog::CatalogCache::new(self.catalog_limit));
                    }
                    let next_published = Arc::new(Published {
                        epoch: next_ep,
                        schema: cur_schema,
                        snapshot,
                        db: self.db.clone(),
                        faulted: self.faulted.clone(),
                        cache: self.cache.clone(),
                        catalog: cur_catalog.clone(),
                    });
                    {
                        let mut state = self.state.lock().unwrap();
                        debug_assert_eq!(state.epoch + 1, next_ep);
                        state.epoch = next_ep;
                        self.published.store(Some(next_published));
                        if state.writers.is_empty() || self.history_limit == 0 {
                            state.history.clear();
                            state.history_bytes = 0;
                            state.floor = next_ep;
                        } else {
                            let history = History::from_sorted_keys_iter(
                                next_ep,
                                only.key_bytes,
                                only.changes.len(),
                                only.changes.keys().map(Vec::as_slice),
                            );
                            state.history_bytes += history.bytes;
                            state.history.push_back(history);
                            state.trim(self.history_limit);
                        }
                    }
                    Self::finish_reply(reply, direct_result, Ok(()));
                }
                Err(single_err) if single_err.kind() == mmdb::ErrorKind::InvalidArgument => {
                    self.state.lock().unwrap().trim(self.history_limit);
                    Self::finish_reply(
                        reply,
                        direct_result,
                        Err(Error::caused_by(ErrorKind::ResourceLimit, single_err)),
                    );
                }
                Err(single_err) => {
                    self.faulted.store(true, Ordering::Release);
                    Self::finish_reply(
                        reply,
                        direct_result,
                        Err(Error::caused_by(ErrorKind::CommitUnknown, single_err)),
                    );
                    for (_, rem_reply) in iter {
                        Self::finish_reply(
                            rem_reply,
                            direct_result,
                            Err(Error::new(
                                ErrorKind::Storage,
                                "MMDB commit coordinator stopped before native write",
                            )),
                        );
                    }
                    break;
                }
            }
        }
    }
}

struct WriterLease {
    core: Arc<Core>,
    epoch: u64,
    released: bool,
}

impl WriterLease {
    fn take_for_commit(mut self) -> (Arc<Core>, u64) {
        self.released = true;
        (self.core.clone(), self.epoch)
    }
}

impl Drop for WriterLease {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        let mut state = self.core.state.lock().unwrap_or_else(|p| p.into_inner());
        state.release_writer(Some(self.epoch));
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
    core_slot: Arc<ArcSwapOption<Core>>,
    stopped: bool,
    registration: Registration,
}

impl Opened {
    fn stop(&mut self) -> Result<()> {
        if self.stopped {
            return Ok(());
        }
        {
            let mut state = self.core.state.lock().unwrap_or_else(|p| p.into_inner());
            state.closing = true;
            while state.committing {
                state = self
                    .core
                    .changed
                    .wait(state)
                    .unwrap_or_else(|p| p.into_inner());
            }
        }
        self.core_slot.store(None);
        self.core.published.store(None);
        let panicked = if self.core.panicked.load(Ordering::Acquire) {
            Err(Error::new(
                ErrorKind::Storage,
                "MMDB commit coordinator panicked",
            ))
        } else {
            Ok(())
        };
        let closed = self.core.db.close().map_err(storage_error);
        self.stopped = true;
        // Always close the native store, even when an earlier commit panicked.
        panicked.and(closed)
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
    core: Arc<ArcSwapOption<Core>>,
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
        native.adopt_manifest_geometry = false;
        native.write_buffer_size = (options.cache_size / 16).clamp(1024 * 1024, 64 * 1024 * 1024);
        native.max_immutable_memtables = 2;
        // `BlockCachePool` gives `block_cache_capacity` to segmented shards and
        // an equal capacity to the oversized-block overflow store; sizing each
        // tier at `cache_size / 8` caps their combined native budget at `cache_size / 4`.
        native.block_cache_capacity = (options.cache_size / 8).max(512 * 1024) as u64;
        native.target_file_size_base = (native.write_buffer_size as u64)
            .saturating_mul(2)
            .max(4 * 1024 * 1024);
        native.max_bytes_for_level_base = (native.write_buffer_size as u64)
            .saturating_mul(4)
            .max(16 * 1024 * 1024);
        native.max_background_compactions =
            thread::available_parallelism().map_or(2, |n| n.get().clamp(2, 4));
        // 1-byte `PhysicalTable` + 8-byte big-endian `table_id` / `index_id` lets
        // SST prefix Bloom filters prune unrelated tables and indexes on scans.
        native.prefix_len = 9;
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
        let core = Arc::new(ArcSwapOption::empty());
        let published = Arc::new(ArcSwapOption::empty());
        let opened = Self::start(db, options, registration, core.clone(), published.clone())?;
        Ok(Self {
            path,
            opened: RwLock::new(Some(opened)),
            core,
            published,
        })
    }

    pub(crate) fn open(path: &Path, options: &DatabaseOptions) -> Result<Self> {
        let path = std::path::absolute(path).map_err(Error::io)?;
        let registration = DirectoryRegistration::reserve(&path)?;
        let core = Arc::new(ArcSwapOption::empty());
        let published = Arc::new(ArcSwapOption::empty());
        let opened = Self::reopen(
            &path,
            options,
            registration,
            core.clone(),
            published.clone(),
        )?;
        Ok(Self {
            path,
            opened: RwLock::new(Some(opened)),
            core,
            published,
        })
    }

    fn reopen(
        path: &Path,
        options: &DatabaseOptions,
        registration: Registration,
        core: Arc<ArcSwapOption<Core>>,
        published: Arc<ArcSwapOption<Published>>,
    ) -> Result<Opened> {
        let native = Self::options(options, false)?;
        registration.verify(path)?;
        if !path.join("CURRENT").is_file() {
            return Err(Error::new(
                ErrorKind::InvalidDatabase,
                "missing MMDB database marker",
            ));
        }
        {
            // Validate SQL ownership and format in read-only mode before
            // writable recovery can spill WALs, edit MANIFEST, or delete files.
            let mut preflight = DbOptions::default();
            preflight.create_if_missing = false;
            preflight.block_cache_capacity = 0;
            let ro = DB::open_read_only_with_options(preflight, path).map_err(storage_error)?;
            Self::verify_meta(&ro.arc_snapshot())?;
        }
        registration.verify(path)?;
        let db = DB::open(native, path).map_err(|error| {
            if error.kind() == mmdb::ErrorKind::InvalidArgument {
                Error::caused_by(ErrorKind::Corrupt, error)
            } else {
                storage_error(error)
            }
        })?;
        registration.verify(path)?;
        Self::start(db, options, registration, core, published)
    }

    fn verify_meta(snapshot: &ArcSnapshot) -> Result<u64> {
        let eq_meta = |name: &[u8], expected: &[u8]| -> Result<bool> {
            let k = key_bytes(PhysicalTable::Meta, name);
            snapshot
                .with_value(&k, |val| val == Some(expected))
                .map_err(storage_error)
        };
        let u64_meta = |name: &[u8]| -> Result<Option<u64>> {
            let k = key_bytes(PhysicalTable::Meta, name);
            snapshot
                .with_value(&k, |val| {
                    val.and_then(|v| v.try_into().ok()).map(u64::from_be_bytes)
                })
                .map_err(storage_error)
        };
        if !eq_meta(layout::MARKER_KEY, layout::MARKER)? {
            return Err(Error::new(
                ErrorKind::InvalidDatabase,
                "missing mqlite marker",
            ));
        }
        if !eq_meta(layout::FORMAT_KEY, &layout::FORMAT_VERSION.to_be_bytes())?
            || !eq_meta(layout::FEATURES_KEY, &0_u64.to_be_bytes())?
        {
            return Err(Error::new(
                ErrorKind::UnsupportedFormat,
                "unsupported logical format",
            ));
        }
        let schema = u64_meta(layout::CATALOG_VERSION)?
            .ok_or_else(|| Error::new(ErrorKind::Corrupt, "missing catalog version"))?;
        if u64_meta(layout::NEXT_OBJECT_ID)?.is_none_or(|id| id == 0) {
            return Err(Error::new(ErrorKind::Corrupt, "invalid object allocator"));
        }
        Ok(schema)
    }

    fn start(
        db: DB,
        options: &DatabaseOptions,
        registration: Registration,
        core_slot: Arc<ArcSwapOption<Core>>,
        published: Arc<ArcSwapOption<Published>>,
    ) -> Result<Opened> {
        let db = Arc::new(db);
        let snapshot = db.arc_snapshot();
        let schema = Self::verify_meta(&snapshot)?;
        let faulted = Arc::new(AtomicBool::new(false));
        let cache = Arc::new(ReadCache::new(options.cache_size));
        let catalog_limit = (options.cache_size / 32).clamp(64 * 1024, 32 * 1024 * 1024);
        let initial = Arc::new(Published {
            epoch: 0,
            schema,
            snapshot,
            db: db.clone(),
            faulted: faulted.clone(),
            cache: cache.clone(),
            catalog: Arc::new(crate::catalog::CatalogCache::new(catalog_limit)),
        });
        let core = Arc::new(Core {
            db,
            published: published.clone(),
            state: Mutex::new(CommitState::default()),
            changed: Condvar::new(),
            faulted,
            panicked: AtomicBool::new(false),
            cache,
            catalog_limit,
            limit: options.mmdb_transaction_memory_limit,
            history_limit: (options.cache_size / 16).clamp(1024 * 1024, 64 * 1024 * 1024),
            #[cfg(test)]
            panic_gate: Mutex::new(None),
            #[cfg(test)]
            hold_gate: Mutex::new(None),
            #[cfg(test)]
            commit_fault: Mutex::new(None),
        });
        core_slot.store(Some(core.clone()));
        published.store(Some(initial));
        Ok(Opened {
            core,
            core_slot,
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
        let catalog_bytes = self
            .published
            .load()
            .as_ref()
            .map_or(0, |root| root.catalog.charged_bytes());
        let property = |name| {
            db.get_property(name)
                .and_then(|value| value.parse::<u64>().ok())
        };
        Ok(crate::StorageStats {
            native_cache_bytes: cache
                .segmented_weighted_bytes
                .saturating_add(cache.overflow_weighted_bytes)
                .saturating_add(mem.l0_pin_bytes),
            logical_cache_bytes: core.cache.charged_bytes().saturating_add(catalog_bytes),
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
                    self.core.clone(),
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
        let guard = self.core.load();
        let core = guard.as_ref().ok_or_else(closed)?;
        Ok(StorageTxn::Write(Box::new(core.begin_write()?)))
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

    /// Zero-refcount-bounce row point lookup for non-reentrant row decoders.
    /// Passes `Some((bytes, trusted))` when the row exists. `read` must not
    /// perform nested `StorageTxn` / `ReadCache` accesses.
    pub(crate) fn with_point_row<T>(
        &self,
        table_id: u64,
        suffix: &[u8],
        read: impl FnOnce(Option<(&[u8], bool)>) -> Result<T>,
    ) -> Result<T> {
        match self {
            Self::Read(published) => {
                let mut native_key =
                    super::codec::KeyBytes::from_slice(&[PhysicalTable::Rows as u8]);
                native_key.extend_from_slice(suffix);
                let mut read = Some(read);
                match published.cache.with_point_non_reentrant(
                    published.epoch,
                    &native_key,
                    |cached| {
                        let trusted = table_id != 0 && cached.validated_table() == table_id;
                        let out = (read.take().unwrap())(Some((cached.as_slice(), trusted)));
                        if out.is_ok() && !trusted {
                            cached.mark_validated_table(table_id);
                        }
                        out
                    },
                ) {
                    Ok(result) => result,
                    Err(admit) => {
                        let read = read.take().unwrap();
                        let options = published
                            .snapshot
                            .read_options()
                            .with_fill_cache(false)
                            .with_fill_index_cache(true);
                        published
                            .db
                            .with_value(&options, &native_key, |value| {
                                let out = read(value.map(|bytes| (bytes, false)))?;
                                if admit && let Some(bytes) = value {
                                    published.cache.insert_point_validated(
                                        published.epoch,
                                        &native_key,
                                        bytes,
                                        table_id,
                                    );
                                }
                                Ok(out)
                            })
                            .map_err(storage_error)?
                    }
                }
            }
            Self::Write(_) => self.with_value(PhysicalTable::Rows, suffix, |value| {
                read(value.map(|bytes| (bytes, false)))
            }),
        }
    }

    pub(crate) fn read_pinned(
        &self,
        table: PhysicalTable,
        key: &[u8],
        limit: usize,
    ) -> Result<Option<PinnedBytes>> {
        match self {
            Self::Read(root) => root.get_pinned(table, key, limit),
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

    pub(crate) fn catalog_cache(&self) -> &crate::catalog::CatalogCache {
        &self.published().catalog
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
        let (core, epoch) = lease.take_for_commit();
        core.commit_txn(epoch, dependencies.into_inner(), overlay)
    }

    pub(crate) fn mark_faulted(&self) {
        self.published().faulted.store(true, Ordering::Release);
    }

    pub(crate) fn rollback(self) -> Result<()> {
        Ok(())
    }

    pub(crate) fn exists(&self, table: PhysicalTable, suffix: &[u8]) -> Result<bool> {
        let mut native_key = super::codec::KeyBytes::from_slice(&[table as u8]);
        native_key.extend_from_slice(suffix);
        if let Self::Write(txn) = self {
            {
                let overlay = txn.overlay.borrow();
                if let Some(value) = overlay.changes.get(native_key.as_slice()) {
                    return Ok(value.is_some());
                }
            }
            txn.dependencies
                .borrow_mut()
                .point(&native_key, txn.lease.core.limit)?;
        }
        let published = self.published();
        let cacheable = matches!(table, PhysicalTable::Rows | PhysicalTable::Indexes);
        let fill_block_cache = table == PhysicalTable::Indexes || !cacheable;
        if cacheable && published.cache.contains_point(published.epoch, &native_key) {
            return Ok(true);
        }
        let options = published
            .snapshot
            .read_options()
            .with_fill_cache(fill_block_cache)
            .with_fill_index_cache(true);
        published
            .db
            .contains_key_with_options(&options, &native_key)
            .map_err(storage_error)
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
            {
                let overlay = txn.overlay.borrow();
                if let Some(value) = overlay.changes.get(native_key.as_slice()) {
                    return read(value.as_deref());
                }
            }
            txn.dependencies
                .borrow_mut()
                .point(&native_key, txn.lease.core.limit)?;
        }
        let published = self.published();
        let cacheable = matches!(table, PhysicalTable::Rows | PhysicalTable::Indexes);
        let fill_block_cache = table == PhysicalTable::Indexes || !cacheable;
        let (cached, admit) = if cacheable {
            published.cache.probe_point(published.epoch, &native_key)
        } else {
            (None, false)
        };
        if let Some(bytes) = cached {
            return read(Some(bytes.as_slice()));
        }
        let options = published
            .snapshot
            .read_options()
            .with_fill_cache(fill_block_cache)
            .with_fill_index_cache(true);
        published
            .db
            .with_value(&options, &native_key, |value| {
                if cacheable
                    && admit
                    && let Some(bytes) = value
                {
                    published
                        .cache
                        .insert_point(published.epoch, &native_key, bytes);
                }
                read(value)
            })
            .map_err(storage_error)?
    }

    pub(crate) fn validate_edit(&self, suffix: &[u8], value: Option<&[u8]>) -> Result<()> {
        if !matches!(self, Self::Write(_)) {
            return Err(Error::new(
                ErrorKind::ReadOnly,
                "MMDB read-only transaction",
            ));
        }
        check_edit_size(suffix.len(), value.map_or(0, <[u8]>::len))
    }

    pub(crate) fn with_overlay_value<T>(
        &self,
        table: PhysicalTable,
        suffix: &[u8],
        read: impl FnOnce(OverlayValueRef<'_>) -> Result<T>,
    ) -> Result<T> {
        let Self::Write(txn) = self else {
            return read(OverlayValueRef::Unmodified);
        };
        let mut native_key = super::codec::KeyBytes::from_slice(&[table as u8]);
        native_key.extend_from_slice(suffix);
        let overlay = txn.overlay.borrow();
        let state = match overlay.changes.get(native_key.as_slice()) {
            None => OverlayValueRef::Unmodified,
            Some(None) => OverlayValueRef::Tombstone,
            Some(Some(bytes)) => OverlayValueRef::Value(bytes.as_slice()),
        };
        read(state)
    }

    pub(crate) fn restore_overlay(
        &self,
        table: PhysicalTable,
        suffix: &[u8],
        prior: PriorOverlay,
    ) -> Result<()> {
        let Self::Write(txn) = self else {
            return Err(Error::new(
                ErrorKind::ReadOnly,
                "MMDB read-only transaction",
            ));
        };
        txn.overlay.borrow_mut().restore(key(table, suffix), prior);
        Ok(())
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
        let fill_cache = true;
        self.visit_with_policy(table, bounds, reverse, fill_cache, visit)
    }

    pub(crate) fn has_unclaimed_space(&self) -> Result<bool> {
        let Self::Read(published) = self else {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "unclaimed-space verification requires a read snapshot",
            ));
        };
        let options = published
            .snapshot
            .read_options()
            .with_fill_cache(false)
            .with_fill_index_cache(false);
        if published
            .db
            .contains_key_with_options(&options, &[])
            .map_err(storage_error)?
        {
            return Ok(true);
        }
        let mut native = published
            .db
            .iter_with_range(&options, Some(&[FIRST_UNKNOWN_SPACE]), None)
            .map_err(storage_error)?;
        Ok(step(&mut native, false)?.is_some())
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
            let mut local = overlay.changes.range::<[u8], _>((
                Bound::Included(interval.lower.as_slice()),
                Bound::Excluded(interval.upper.as_slice()),
            ));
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
        lower: super::codec::KeyBytes,
        upper: Option<super::codec::KeyBytes>,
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
            let fill_cache = true;
            match txn {
                StorageTxn::Read(published) => {
                    ScanState::Read(published.iter_range(&interval, fill_cache)?)
                }
                StorageTxn::Write(write_txn) => {
                    write_txn
                        .dependencies
                        .borrow_mut()
                        .range(&interval, write_txn.lease.core.limit)?;
                    let native = write_txn.published.iter_range(&interval, fill_cache)?;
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
        mut budget: usize,
        read: impl FnOnce(&[u8], &[u8]) -> Result<T>,
    ) -> Result<Option<T>> {
        self.next_with(
            txn,
            &mut budget,
            |limit, len| {
                if len > *limit {
                    Err(Error::new(
                        ErrorKind::ResourceLimit,
                        "scan item exceeds statement budget",
                    ))
                } else {
                    Ok(())
                }
            },
            |_, key, value| read(key, value),
        )
    }

    pub(crate) fn next_with<B, T>(
        &mut self,
        txn: &StorageTxn,
        budget: &mut B,
        check_key: impl FnOnce(&mut B, usize) -> Result<()>,
        read: impl FnOnce(&mut B, &[u8], &[u8]) -> Result<T>,
    ) -> Result<Option<T>> {
        match &mut self.state {
            ScanState::Empty => Ok(None),
            ScanState::Read(iterator) => step(iterator, self.reverse)?
                .map(|(key, value)| read(budget, &key[1..], value))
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
                    let raw_key = native.key().unwrap();
                    if raw_key.len() > 33 {
                        check_key(budget, raw_key.len() - 1)?;
                    }
                    let key_buf = super::codec::KeyBytes::from_slice(&raw_key[1..]);
                    let value = native.value().unwrap();
                    return read(budget, key_buf.as_slice(), value).map(Some);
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
                        if let Some(buf) = last_overlay.as_mut() {
                            buf.clear();
                            buf.extend_from_slice(staged_key);
                        } else {
                            *last_overlay = Some(staged_key.clone());
                        }
                        if let Some(value) = staged_val {
                            return read(budget, &staged_key[1..], value).map(Some);
                        }
                        continue;
                    }
                    drop(overlay);
                    *native_ready = false;
                    let raw_key = native.key().unwrap();
                    if raw_key.len() > 33 {
                        check_key(budget, raw_key.len() - 1)?;
                    }
                    if let Some(buf) = last_overlay.as_mut() {
                        buf.clear();
                        buf.extend_from_slice(raw_key);
                    } else {
                        *last_overlay = Some(raw_key.to_vec());
                    }
                    let key_suffix = &last_overlay.as_deref().unwrap()[1..];
                    let value = native.value().unwrap();
                    return read(budget, key_suffix, value).map(Some);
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
    fn cold_point_read_pins_natively_when_only_one_row_copy_fits() -> Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let options = DatabaseOptions::default();
        let store = Store::create_new(&path, &options)?;
        let write = store.begin_write()?;
        let payload = [7; 96];
        write.put(PhysicalTable::Rows, b"row", &payload)?;
        write.commit()?;
        store.close()?;

        let store = Store::open(&path, &options)?;
        let read = store.begin_read()?;
        let cap = payload.len() + 3 + 4; // logical and tagged native keys
        let pin = read.read_pinned(PhysicalTable::Rows, b"row", cap)?.unwrap();
        assert!(matches!(pin, PinnedBytes::Native(_)));
        assert_eq!(pin.as_slice(), &payload);
        drop(pin);
        drop(read);
        store.close()
    }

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
            lease_epoch: None,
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
                lower: crate::storage::codec::KeyBytes::from_slice(b"range-a"),
                upper: crate::storage::codec::KeyBytes::from_slice(b"range-c"),
            },
            usize::MAX,
        )?;
        let mut overlay = Overlay::default();
        overlay.put(b"write".to_vec(), None, usize::MAX)?;
        let request = Request {
            epoch: 0,
            lease_epoch: None,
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

    fn request(txn: StorageTxn) -> (WriterLease, Request, mpsc::Receiver<FollowerOutcome>) {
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
            lease_epoch: None,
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
            // Invoke the exact group validation and native write path with an
            // explicitly paired, disjoint commit group.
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
                        .into_done()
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
        let mut fwd = RangeCursor::new(
            &w_fwd,
            PhysicalTable::Rows,
            crate::storage::codec::KeyBytes::from_slice(b"k0"),
            None,
            false,
        )?;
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
        let mut rev = RangeCursor::new(
            &w_rev,
            PhysicalTable::Rows,
            crate::storage::codec::KeyBytes::from_slice(b"k0"),
            None,
            true,
        )?;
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

        // Non-empty overlay from the start: emit staged `k1`, then native `k3`,
        // then overwrite `k3` mid-scan. `last_overlay` must advance past `k3`
        // on the native branch so `k3` is never yielded a second time.
        let w_mix_fwd = store.begin_write()?;
        w_mix_fwd.put(PhysicalTable::Rows, b"k1", b"staged_early")?;
        let mut mix_fwd = RangeCursor::new(
            &w_mix_fwd,
            PhysicalTable::Rows,
            crate::storage::codec::KeyBytes::from_slice(b"k0"),
            None,
            false,
        )?;
        assert_eq!(
            mix_fwd
                .next(&w_mix_fwd, 64 * 1024, |k, v| Ok((k.to_vec(), v.to_vec())))?
                .unwrap(),
            (b"k1".to_vec(), b"staged_early".to_vec())
        );
        assert_eq!(
            mix_fwd
                .next(&w_mix_fwd, 64 * 1024, |k, v| Ok((k.to_vec(), v.to_vec())))?
                .unwrap(),
            (b"k3".to_vec(), b"base".to_vec())
        );
        w_mix_fwd.put(PhysicalTable::Rows, b"k3", b"updated_after_emit")?;
        let mut mix_fwd_rest = Vec::new();
        while let Some(item) =
            mix_fwd.next(&w_mix_fwd, 64 * 1024, |k, v| Ok((k.to_vec(), v.to_vec())))?
        {
            mix_fwd_rest.push(item);
        }
        assert_eq!(
            mix_fwd_rest,
            vec![
                (b"k5".to_vec(), b"base".to_vec()),
                (b"k9".to_vec(), b"base".to_vec()),
            ]
        );
        drop(mix_fwd);
        w_mix_fwd.rollback()?;

        // Symmetric reverse case with pre-populated overlay (`k99` staged).
        let w_mix_rev = store.begin_write()?;
        w_mix_rev.put(PhysicalTable::Rows, b"k99", b"staged_late")?;
        let mut mix_rev = RangeCursor::new(
            &w_mix_rev,
            PhysicalTable::Rows,
            crate::storage::codec::KeyBytes::from_slice(b"k0"),
            None,
            true,
        )?;
        assert_eq!(
            mix_rev
                .next(&w_mix_rev, 64 * 1024, |k, v| Ok((k.to_vec(), v.to_vec())))?
                .unwrap(),
            (b"k99".to_vec(), b"staged_late".to_vec())
        );
        assert_eq!(
            mix_rev
                .next(&w_mix_rev, 64 * 1024, |k, v| Ok((k.to_vec(), v.to_vec())))?
                .unwrap(),
            (b"k9".to_vec(), b"base".to_vec())
        );
        w_mix_rev.put(PhysicalTable::Rows, b"k9", b"updated_after_emit")?;
        let mut mix_rev_rest = Vec::new();
        while let Some(item) =
            mix_rev.next(&w_mix_rev, 64 * 1024, |k, v| Ok((k.to_vec(), v.to_vec())))?
        {
            mix_rev_rest.push(item);
        }
        assert_eq!(
            mix_rev_rest,
            vec![
                (b"k5".to_vec(), b"base".to_vec()),
                (b"k3".to_vec(), b"base".to_vec()),
            ]
        );
        drop(mix_rev);
        w_mix_rev.rollback()?;
        store.close()?;
        Ok(())
    }

    #[test]
    fn pre_wal_same_key_limit_returns_resource_limit_preserves_handle_and_commits_peer()
    -> Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::create_new(&dir.path().join("db"), &DatabaseOptions::default())?;
        let big_key = vec![b'k'; 5 * 1024 * 1024];

        // Three insert/delete pairs on a 5 MiB key place ~30 MiB of same-key
        // versions inside the 64 MiB active memtable without flushing.
        for _ in 0..3 {
            let ins = store.begin_write()?;
            ins.put(PhysicalTable::Rows, &big_key, b"v")?;
            ins.commit()?;
            let del = store.begin_write()?;
            del.delete(PhysicalTable::Rows, &big_key)?;
            del.commit()?;
        }

        // The 7th version crosses MMDB's 32 MiB pre-WAL same-key metadata limit.
        // MQLite must return `ResourceLimit` (never `CommitUnknown`) and keep the store healthy.
        let rejected = store.begin_write()?;
        rejected.put(PhysicalTable::Rows, &big_key, b"overflow")?;
        assert_eq!(
            rejected.commit().unwrap_err().kind(),
            ErrorKind::ResourceLimit
        );

        let healthy = store.begin_write()?;
        healthy.put(PhysicalTable::Rows, b"unrelated", b"ok")?;
        healthy.commit()?;
        let snap = store.begin_read()?;
        assert!(snap.with_value(PhysicalTable::Rows, b"unrelated", |v| Ok(v == Some(b"ok")))?);
        drop(snap);

        // Multi-writer group: an offending request must fail with `ResourceLimit`
        // while an independent peer in the same commit slice still commits cleanly.
        let core = store.opened.read().unwrap().as_ref().unwrap().core.clone();
        let bad_txn = store.begin_write()?;
        bad_txn.put(PhysicalTable::Rows, &big_key, b"overflow_group")?;
        let good_txn = store.begin_write()?;
        good_txn.put(PhysicalTable::Rows, b"peer_key", b"peer_ok")?;

        let StorageTxn::Write(bad_box) = bad_txn else {
            unreachable!()
        };
        let StorageTxn::Write(good_box) = good_txn else {
            unreachable!()
        };
        let (_, bad_ep) = bad_box.lease.take_for_commit();
        let (_, good_ep) = good_box.lease.take_for_commit();
        let (bad_tx, bad_rx) = mpsc::sync_channel(1);
        let (good_tx, good_rx) = mpsc::sync_channel(1);
        {
            let mut state = core.state.lock().unwrap();
            *state.writers.entry(bad_ep).or_insert(0) += 1;
            *state.writers.entry(good_ep).or_insert(0) += 1;
        }
        core.commit_group(vec![
            Request {
                epoch: bad_ep,
                lease_epoch: Some(bad_ep),
                dependencies: bad_box.dependencies.into_inner(),
                overlay: bad_box.overlay.into_inner(),
                reply: Some(bad_tx),
            },
            Request {
                epoch: good_ep,
                lease_epoch: Some(good_ep),
                dependencies: good_box.dependencies.into_inner(),
                overlay: good_box.overlay.into_inner(),
                reply: Some(good_tx),
            },
        ]);
        assert_eq!(
            bad_rx.recv().unwrap().into_done().unwrap_err().kind(),
            ErrorKind::ResourceLimit
        );
        good_rx.recv().unwrap().into_done()?;
        assert!(!core.faulted.load(Ordering::Acquire));
        let snap2 = store.begin_read()?;
        assert!(snap2.with_value(PhysicalTable::Rows, b"peer_key", |v| Ok(
            v == Some(b"peer_ok")
        ))?);
        assert!(snap2.with_value(PhysicalTable::Rows, &big_key, |v| Ok(v.is_none()))?);
        drop(snap2);
        store.close()?;
        Ok(())
    }

    #[test]
    fn uncontested_commits_skip_history_allocation_while_contested_writers_retain_it() -> Result<()>
    {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::create_new(&dir.path().join("db"), &DatabaseOptions::default())?;
        let core = store.opened.read().unwrap().as_ref().unwrap().core.clone();

        // Uncontested commit: no concurrent active writer, so History is skipped.
        let w1 = store.begin_write()?;
        w1.put(PhysicalTable::Rows, b"k1", b"v1")?;
        w1.commit()?;
        {
            let state = core.state.lock().unwrap();
            assert!(state.history.is_empty());
            assert_eq!(state.history_bytes, 0);
            assert_eq!(state.floor, state.epoch);
        }

        // Contested commit: `older` is active while `w2` commits, so `w2` retains
        // History and detects SSI write-read conflict when `older` tries to commit.
        let older = store.begin_write()?;
        assert!(older.with_value(PhysicalTable::Rows, b"k2", |v| Ok(v.is_none()))?);
        older.put(PhysicalTable::Rows, b"k3", b"v3")?;

        let w2 = store.begin_write()?;
        w2.put(PhysicalTable::Rows, b"k2", b"v2")?;
        w2.commit()?;
        {
            let state = core.state.lock().unwrap();
            assert_eq!(state.history.len(), 1);
            assert!(state.history_bytes > 0);
        }
        assert_eq!(
            older.commit().unwrap_err().kind(),
            ErrorKind::SerializationFailure
        );
        {
            let state = core.state.lock().unwrap();
            assert!(state.history.is_empty());
            assert_eq!(state.history_bytes, 0);
        }
        store.close()
    }

    #[test]
    fn disjoint_writer_keeps_history_pinned_across_concurrent_lease_drops() -> Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::create_new(
            &dir.path().join("db"),
            &DatabaseOptions::default(),
        )?);
        for round in 0..64u32 {
            let writer_a = store.begin_write()?;
            let key_a = format!("a_{round}").into_bytes();
            let key_b = format!("b_{round}").into_bytes();
            assert!(writer_a.with_value(PhysicalTable::Rows, &key_a, |v| Ok(v.is_none()))?);
            writer_a.put(PhysicalTable::Rows, &key_a, b"va")?;

            let writer_b = store.begin_write()?;
            writer_b.put(PhysicalTable::Rows, &key_b, b"vb")?;
            writer_b.commit()?;

            let writer_c = store.begin_write()?;
            let barrier = Arc::new(std::sync::Barrier::new(2));
            let b_drop = barrier.clone();
            let drop_thread = std::thread::spawn(move || {
                b_drop.wait();
                writer_c.rollback()
            });
            barrier.wait();
            writer_a.commit()?;
            drop_thread.join().unwrap()?;
        }
        Arc::try_unwrap(store).unwrap().close()
    }
}
