//! Bounded, cache-line-padded read-through caches shared by MMDB snapshots.

use std::{
    borrow::Borrow,
    collections::{HashMap, hash_map::RandomState},
    hash::{BuildHasher, Hash, Hasher},
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use super::PhysicalTable;

const MIN_SHARDS: usize = 16;
const MAX_SHARDS: usize = 256;
const INDEX_EPOCH_STRIPES: usize = 256;
const MAX_RANGE_ITEMS: usize = 64;
pub(super) const MAX_RANGE_BYTES: usize = 16 * 1024;

/// Seeded non-cryptographic 64-bit hasher for internal engine hash tables.
#[derive(Debug, Clone, Copy)]
pub(crate) struct FastBuildHasher(u64);

impl Default for FastBuildHasher {
    fn default() -> Self {
        Self::seeded()
    }
}

impl FastBuildHasher {
    pub(crate) fn seeded() -> Self {
        Self(RandomState::new().hash_one(0x517c_c1b7_2722_0a95u64))
    }
}

impl BuildHasher for FastBuildHasher {
    type Hasher = FastHasher;

    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        FastHasher(self.0)
    }
}

pub(crate) struct FastHasher(u64);

impl Hasher for FastHasher {
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        let mut h = self.0;
        let (chunks, tail) = bytes.as_chunks::<8>();
        for chunk in chunks {
            let word = u64::from_le_bytes(*chunk);
            h = (h.rotate_left(5) ^ word).wrapping_mul(0x517c_c1b7_2722_0a95);
        }
        for &byte in tail {
            h = (h ^ u64::from(byte)).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        }
        self.0 = h;
    }

    #[inline]
    fn write_u64(&mut self, value: u64) {
        self.0 = (self.0.rotate_left(5) ^ value).wrapping_mul(0x517c_c1b7_2722_0a95);
    }

    #[inline]
    fn write_usize(&mut self, value: usize) {
        self.write_u64(value as u64);
    }

    #[inline]
    fn finish(&self) -> u64 {
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

/// Shared point-cache payload carrying an optional table-validation stamp so
/// repeated projected point reads on warm rows skip redundant full-row checks.
#[derive(Clone, Debug)]
pub(crate) struct CachedValue(Arc<CachedInner>);

#[derive(Debug)]
struct CachedInner {
    bytes: Box<[u8]>,
    validated_table: AtomicU64,
}

impl CachedValue {
    pub(crate) fn new(bytes: &[u8]) -> Self {
        Self::new_validated(bytes, 0)
    }

    pub(crate) fn new_validated(bytes: &[u8], validated_table: u64) -> Self {
        Self(Arc::new(CachedInner {
            bytes: Box::from(bytes),
            validated_table: AtomicU64::new(validated_table),
        }))
    }

    #[inline]
    pub(crate) fn as_slice(&self) -> &[u8] {
        &self.0.bytes
    }

    #[inline]
    pub(crate) fn validated_table(&self) -> u64 {
        self.0.validated_table.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn mark_validated_table(&self, table_id: u64) {
        if table_id != 0 && self.0.validated_table.load(Ordering::Relaxed) != table_id {
            self.0.validated_table.store(table_id, Ordering::Release);
        }
    }
}

impl std::ops::Deref for CachedValue {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &[u8] {
        self.as_slice()
    }
}

struct Slot<K, V> {
    key: K,
    value: V,
    charge: usize,
    referenced: AtomicBool,
}

struct Shard<K, V> {
    index: HashMap<K, usize, FastBuildHasher>,
    slots: Vec<Slot<K, V>>,
    hand: usize,
    bytes: usize,
}

#[repr(align(128))]
struct PaddedShard<K, V>(RwLock<Shard<K, V>>);

impl<K: Hash + Eq, V> Shard<K, V> {
    fn new(hash: FastBuildHasher) -> Self {
        Self {
            index: HashMap::with_hasher(hash),
            slots: Vec::new(),
            hand: 0,
            bytes: 0,
        }
    }

    fn evict_one(&mut self) -> bool {
        if self.slots.is_empty() {
            return false;
        }
        loop {
            if self.hand >= self.slots.len() {
                self.hand = 0;
            }
            if self.slots[self.hand]
                .referenced
                .swap(false, Ordering::Relaxed)
            {
                self.hand += 1;
                continue;
            }
            let victim = self.hand;
            let removed = self.slots.swap_remove(victim);
            self.index.remove(&removed.key);
            self.bytes -= removed.charge;
            if victim < self.slots.len() {
                let moved = &self.slots[victim].key;
                *self.index.get_mut(moved).expect("moved cache slot indexed") = victim;
            }
            if self.hand >= self.slots.len() {
                self.hand = 0;
            }
            return true;
        }
    }

    fn remove_key<Q: Hash + Eq + ?Sized>(&mut self, key: &Q)
    where
        K: Borrow<Q>,
    {
        if let Some(idx) = self.index.remove(key) {
            let removed = self.slots.swap_remove(idx);
            self.bytes -= removed.charge;
            if idx < self.slots.len() {
                let moved = &self.slots[idx].key;
                *self
                    .index
                    .get_mut(moved.borrow())
                    .expect("moved cache slot indexed") = idx;
            }
            if self.hand >= self.slots.len() {
                self.hand = 0;
            }
        }
    }
}

fn shard_count_for_budget(budget: usize) -> usize {
    (budget / (16 * 1024))
        .max(1)
        .next_power_of_two()
        .clamp(MIN_SHARDS, MAX_SHARDS)
}

struct Cache<K, V> {
    hash: FastBuildHasher,
    shards: Box<[PaddedShard<K, V>]>,
    shard_mask: usize,
    shard_limit: usize,
}

impl<K: Hash + Eq + Clone, V: Clone> Cache<K, V> {
    fn new(budget: usize) -> Self {
        let count = shard_count_for_budget(budget);
        Self::with_shards(budget, count)
    }

    fn with_shards(budget: usize, count: usize) -> Self {
        debug_assert!(count.is_power_of_two());
        let hash = FastBuildHasher::seeded();
        let shards = (0..count)
            .map(|_| PaddedShard(RwLock::new(Shard::new(hash))))
            .collect();
        Self {
            hash,
            shards,
            shard_mask: count - 1,
            shard_limit: budget / count,
        }
    }

    #[inline]
    fn hash_key<Q: Hash + ?Sized>(&self, key: &Q) -> u64 {
        self.hash.hash_one(key)
    }

    #[inline]
    fn shard_by_hash(&self, hash: u64) -> &RwLock<Shard<K, V>> {
        &self.shards[((hash >> 32) as usize) & self.shard_mask].0
    }

    fn get<Q: Hash + Eq + ?Sized>(&self, key: &Q, valid: impl FnOnce() -> bool) -> Option<V>
    where
        K: Borrow<Q>,
    {
        self.get_hashed(key, self.hash_key(key), valid)
    }

    fn get_hashed<Q: Hash + Eq + ?Sized>(
        &self,
        key: &Q,
        hash: u64,
        valid: impl FnOnce() -> bool,
    ) -> Option<V>
    where
        K: Borrow<Q>,
    {
        let shard = self.shard_by_hash(hash).read().ok()?;
        if !valid() {
            return None;
        }
        let &idx = shard.index.get(key)?;
        let slot = &shard.slots[idx];
        if !slot.referenced.load(Ordering::Relaxed) {
            slot.referenced.store(true, Ordering::Relaxed);
        }
        Some(slot.value.clone())
    }

    fn contains_hashed<Q: Hash + Eq + ?Sized>(
        &self,
        key: &Q,
        hash: u64,
        valid: impl FnOnce() -> bool,
    ) -> bool
    where
        K: Borrow<Q>,
    {
        let Ok(shard) = self.shard_by_hash(hash).read() else {
            return false;
        };
        if !valid() {
            return false;
        }
        let Some(&idx) = shard.index.get(key) else {
            return false;
        };
        let slot = &shard.slots[idx];
        if !slot.referenced.load(Ordering::Relaxed) {
            slot.referenced.store(true, Ordering::Relaxed);
        }
        true
    }

    /// Borrow `slot.value` in place under the shard read lock without cloning `V`.
    /// `hit` MUST NOT re-enter any `Cache` method on the same `ReadCache`.
    fn with_hashed<Q: Hash + Eq + ?Sized, R>(
        &self,
        key: &Q,
        hash: u64,
        min_charge: usize,
        valid: impl FnOnce() -> bool,
        hit: impl FnOnce(&V) -> R,
    ) -> Result<R, bool>
    where
        K: Borrow<Q>,
    {
        let Ok(shard) = self.shard_by_hash(hash).read() else {
            return Err(false);
        };
        if !valid() {
            return Err(false);
        }
        if let Some(&idx) = shard.index.get(key) {
            let slot = &shard.slots[idx];
            if !slot.referenced.load(Ordering::Relaxed) {
                slot.referenced.store(true, Ordering::Relaxed);
            }
            return Ok(hit(&slot.value));
        }
        let free = self.shard_limit > 0
            && min_charge <= self.shard_limit / 2
            && shard.bytes.saturating_add(min_charge) <= self.shard_limit;
        Err(free)
    }

    /// Probe `key` under a single read lock, returning `Ok(value)` on hit or
    /// `Err(has_free_room)` on miss so callers can admit immediately while the
    /// shard has spare budget and engage 2-hit filtering only under eviction.
    fn probe_hashed<Q: Hash + Eq + ?Sized>(
        &self,
        key: &Q,
        hash: u64,
        min_charge: usize,
        valid: impl FnOnce() -> bool,
    ) -> Result<V, bool>
    where
        K: Borrow<Q>,
    {
        let Ok(shard) = self.shard_by_hash(hash).read() else {
            return Err(false);
        };
        if !valid() {
            return Err(false);
        }
        if let Some(&idx) = shard.index.get(key) {
            let slot = &shard.slots[idx];
            if !slot.referenced.load(Ordering::Relaxed) {
                slot.referenced.store(true, Ordering::Relaxed);
            }
            return Ok(slot.value.clone());
        }
        let free = self.shard_limit > 0
            && min_charge <= self.shard_limit / 2
            && shard.bytes.saturating_add(min_charge) <= self.shard_limit;
        Err(free)
    }

    fn insert(&self, key: K, value: V, charge: usize, valid: impl FnOnce() -> bool) -> bool {
        let hash = self.hash_key(&key);
        self.insert_hashed(key, hash, value, charge, valid)
    }

    fn insert_hashed(
        &self,
        key: K,
        hash: u64,
        value: V,
        charge: usize,
        valid: impl FnOnce() -> bool,
    ) -> bool {
        if charge > self.shard_limit {
            return false;
        }
        let Ok(mut shard) = self.shard_by_hash(hash).write() else {
            return false;
        };
        if !valid() {
            return false;
        }
        if let Some(&idx) = shard.index.get(&key) {
            shard.slots[idx].referenced.store(true, Ordering::Relaxed);
            return true;
        }
        while shard.bytes.saturating_add(charge) > self.shard_limit {
            if !shard.evict_one() {
                return false;
            }
        }
        let idx = shard.slots.len();
        shard.index.insert(key.clone(), idx);
        shard.slots.push(Slot {
            key,
            value,
            charge,
            referenced: AtomicBool::new(true),
        });
        shard.bytes += charge;
        true
    }

    fn remove<Q: Hash + Eq + ?Sized>(&self, key: &Q)
    where
        K: Borrow<Q>,
    {
        let hash = self.hash_key(key);
        if let Ok(mut shard) = self.shard_by_hash(hash).write() {
            shard.remove_key(key);
        }
    }

    fn charged_bytes(&self) -> u64 {
        self.shards
            .iter()
            .map(|shard| {
                shard
                    .0
                    .read()
                    .unwrap_or_else(|error| error.into_inner())
                    .bytes as u64
            })
            .sum()
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct RangeStorageKey {
    index_epoch: u64,
    lower: super::codec::KeyBytes,
    upper: super::codec::KeyBytes,
    reverse: bool,
    count: usize,
}

#[derive(Clone)]
pub(super) struct RangeKey {
    reader_epoch: u64,
    storage: RangeStorageKey,
}

impl RangeKey {
    pub(super) fn raw_prefix(&self) -> &[u8] {
        let lower = &self.storage.lower;
        let upper = &self.storage.upper;
        let common = lower.iter().zip(upper).take_while(|(a, b)| a == b).count();
        let length = if upper.len() == common + 1
            && lower.get(common).and_then(|b| b.checked_add(1)) == upper.get(common).copied()
            && lower[common + 1..].iter().all(|&b| b == 0xff)
        {
            lower.len()
        } else {
            common
        };
        // The native interval includes the physical table byte; the visitor
        // and encoded index key do not. Every in-range key shares this prefix.
        lower.get(1..length).unwrap_or_default()
    }
}

/// Compact immutable secondary-index entries. Non-empty payloads (unique-index
/// primary keys) set bit 15 on the suffix length header so empty payloads pay
/// zero extra framing bytes.
#[derive(Default)]
pub(super) struct PackedRange {
    prefix: Vec<u8>,
    bytes: Vec<u8>,
    max_suffix: usize,
}

const PACKED_HAS_VALUE_BIT: u16 = 0x8000;

impl PackedRange {
    pub(super) fn new(prefix: &[u8]) -> Self {
        Self {
            prefix: prefix.to_vec(),
            ..Self::default()
        }
    }

    pub(super) fn push(&mut self, key: &[u8], value: &[u8]) -> bool {
        let Some(suffix) = key.strip_prefix(self.prefix.as_slice()) else {
            return false;
        };
        if suffix.len() >= usize::from(PACKED_HAS_VALUE_BIT) {
            return false;
        }
        let Ok(val_len) = u16::try_from(value.len()) else {
            return false;
        };
        let extra = if value.is_empty() {
            2usize.saturating_add(suffix.len())
        } else {
            4usize
                .saturating_add(suffix.len())
                .saturating_add(value.len())
        };
        if self
            .prefix
            .len()
            .saturating_add(self.bytes.len())
            .saturating_add(extra)
            > MAX_RANGE_BYTES
        {
            return false;
        }
        let mut header = suffix.len() as u16;
        if !value.is_empty() {
            header |= PACKED_HAS_VALUE_BIT;
        }
        self.bytes.extend_from_slice(&header.to_le_bytes());
        if !value.is_empty() {
            self.bytes.extend_from_slice(&val_len.to_le_bytes());
        }
        self.bytes.extend_from_slice(suffix);
        self.bytes.extend_from_slice(value);
        self.max_suffix = self.max_suffix.max(suffix.len());
        true
    }

    fn entries(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        let mut input = self.bytes.as_slice();
        std::iter::from_fn(move || {
            if input.is_empty() {
                return None;
            }
            let raw_header = u16::from_le_bytes(input[..2].try_into().unwrap());
            let key_len = usize::from(raw_header & !PACKED_HAS_VALUE_BIT);
            let has_val = (raw_header & PACKED_HAS_VALUE_BIT) != 0;
            let (val_len, body_start) = if has_val {
                (
                    usize::from(u16::from_le_bytes(input[2..4].try_into().unwrap())),
                    4,
                )
            } else {
                (0, 2)
            };
            let suffix = &input[body_start..body_start + key_len];
            let val = &input[body_start + key_len..body_start + key_len + val_len];
            input = &input[body_start + key_len + val_len..];
            Some((suffix, val))
        })
    }

    pub(super) fn visit(
        &self,
        mut visit: impl FnMut(&[u8], &[u8]) -> crate::Result<bool>,
    ) -> crate::Result<()> {
        if self.prefix.is_empty() {
            for (suffix, val) in self.entries() {
                if !visit(suffix, val)? {
                    break;
                }
            }
            return Ok(());
        }
        let size = self.prefix.len() + self.max_suffix;
        let mut inline = [0u8; 128];
        let mut heap = Vec::new();
        let key = if size <= inline.len() {
            &mut inline[..size]
        } else {
            heap.resize(size, 0);
            heap.as_mut_slice()
        };
        key[..self.prefix.len()].copy_from_slice(&self.prefix);
        for (suffix, val) in self.entries() {
            let len = self.prefix.len() + suffix.len();
            key[self.prefix.len()..len].copy_from_slice(suffix);
            if !visit(&key[..len], val)? {
                break;
            }
        }
        Ok(())
    }
}

#[inline]
fn hint_tag(hash: u64) -> u16 {
    ((hash >> 16) as u16) | 1
}

#[inline]
fn hint_contains(bucket: u64, tag: u16) -> bool {
    let t = u64::from(tag);
    (bucket & 0xffff) == t
        || ((bucket >> 16) & 0xffff) == t
        || ((bucket >> 32) & 0xffff) == t
        || ((bucket >> 48) & 0xffff) == t
}

/// Record `tag` in a 4-way 16-bit atomic bucket and return `true` if `tag` was
/// already present.
#[inline]
fn seen_observe(bucket: &AtomicU64, tag: u16) -> bool {
    let mut current = bucket.load(Ordering::Relaxed);
    loop {
        if hint_contains(current, tag) {
            return true;
        }
        let next = (current << 16) | u64::from(tag);
        match bucket.compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return false,
            Err(actual) => current = actual,
        }
    }
}

#[inline]
fn index_stripe_from_native_key(native_key: &[u8]) -> Option<usize> {
    if native_key.len() < 9 || native_key[0] != PhysicalTable::Indexes as u8 {
        return None;
    }
    let id = u64::from_be_bytes(native_key[1..9].try_into().unwrap());
    let mixed = id.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    Some((((mixed >> 32) ^ mixed) as usize) & (INDEX_EPOCH_STRIPES - 1))
}

pub(super) struct ReadCache {
    epoch: AtomicU64,
    index_epochs: Box<[AtomicU64; INDEX_EPOCH_STRIPES]>,
    points: Cache<Arc<[u8]>, CachedValue>,
    seen: Box<[AtomicU64]>,
    seen_mask: usize,
    ranges: Cache<Arc<RangeStorageKey>, Arc<PackedRange>>,
    seen_ranges: Box<[AtomicU64]>,
    seen_ranges_mask: usize,
}

impl ReadCache {
    pub(super) fn new(budget: usize) -> Self {
        let point_budget = budget / 2;
        let range_budget = (budget / 16).min(128 * 1024 * 1024);
        let seen_len = (point_budget / 256)
            .max(1)
            .next_power_of_two()
            .clamp(512, 65536);
        let seen_ranges_len = (range_budget / 256)
            .max(1)
            .next_power_of_two()
            .clamp(256, 8192);
        let meta_bytes =
            (seen_len + seen_ranges_len + INDEX_EPOCH_STRIPES) * size_of::<AtomicU64>();
        let index_epochs: Vec<AtomicU64> = (0..INDEX_EPOCH_STRIPES)
            .map(|_| AtomicU64::new(0))
            .collect();
        Self {
            epoch: AtomicU64::new(0),
            index_epochs: index_epochs
                .into_boxed_slice()
                .try_into()
                .expect("fixed stripe count"),
            points: Cache::new(point_budget.saturating_sub(meta_bytes)),
            seen: (0..seen_len).map(|_| AtomicU64::new(0)).collect(),
            seen_mask: seen_len - 1,
            ranges: Cache::new(range_budget),
            seen_ranges: (0..seen_ranges_len).map(|_| AtomicU64::new(0)).collect(),
            seen_ranges_mask: seen_ranges_len - 1,
        }
    }

    #[inline]
    pub(super) fn current(&self, epoch: u64) -> bool {
        self.epoch.load(Ordering::Acquire) == epoch
    }

    pub(super) fn charged_bytes(&self) -> u64 {
        self.points
            .charged_bytes()
            .saturating_add(self.ranges.charged_bytes())
            .saturating_add(
                ((self.seen.len() + self.seen_ranges.len() + INDEX_EPOCH_STRIPES)
                    * size_of::<AtomicU64>()) as u64,
            )
    }

    pub(super) fn contains_point(&self, epoch: u64, key: &[u8]) -> bool {
        if !self.current(epoch) {
            return false;
        }
        let hash = self.points.hash_key(key);
        self.points
            .contains_hashed(key, hash, || self.current(epoch))
    }

    /// Borrow a cached point entry under the shard read lock without `Arc`
    /// refcount atomic operations. `hit` must be a pure slice consumer and must
    /// not call back into `ReadCache`.
    pub(super) fn with_point_non_reentrant<R>(
        &self,
        epoch: u64,
        key: &[u8],
        hit: impl FnOnce(&CachedValue) -> R,
    ) -> Result<R, bool> {
        if !self.current(epoch) {
            return Err(false);
        }
        let hash = self.points.hash_key(key);
        let min_charge = key.len().saturating_add(96);
        match self
            .points
            .with_hashed(key, hash, min_charge, || self.current(epoch), hit)
        {
            Ok(out) => Ok(out),
            Err(true) => Err(self.current(epoch)),
            Err(false) => {
                if !self.current(epoch) {
                    return Err(false);
                }
                let bucket = &self.seen[(hash as usize) & self.seen_mask];
                let repeated = seen_observe(bucket, hint_tag(hash));
                Err(repeated && self.current(epoch))
            }
        }
    }

    pub(super) fn probe_point(&self, epoch: u64, key: &[u8]) -> (Option<CachedValue>, bool) {
        if !self.current(epoch) {
            return (None, false);
        }
        let hash = self.points.hash_key(key);
        let min_charge = key.len().saturating_add(96);
        match self
            .points
            .probe_hashed(key, hash, min_charge, || self.current(epoch))
        {
            Ok(value) => (Some(value), false),
            Err(true) => (None, self.current(epoch)),
            Err(false) => {
                if !self.current(epoch) {
                    return (None, false);
                }
                let bucket = &self.seen[(hash as usize) & self.seen_mask];
                let repeated = seen_observe(bucket, hint_tag(hash));
                (None, repeated && self.current(epoch))
            }
        }
    }

    #[cfg(test)]
    fn point(&self, epoch: u64, key: &[u8]) -> Option<CachedValue> {
        if !self.current(epoch) {
            return None;
        }
        self.points.get(key, || self.current(epoch))
    }

    pub(super) fn insert_point(&self, epoch: u64, key: &[u8], data: &[u8]) -> Option<CachedValue> {
        self.insert_point_validated(epoch, key, data, 0)
    }

    pub(super) fn insert_point_validated(
        &self,
        epoch: u64,
        key: &[u8],
        data: &[u8],
        validated_table: u64,
    ) -> Option<CachedValue> {
        let charge = key.len().saturating_add(data.len()).saturating_add(96);
        if !self.current(epoch) || charge > self.points.shard_limit / 2 {
            return None;
        }
        let hash = self.points.hash_key(key);
        let cached = CachedValue::new_validated(data, validated_table);
        self.points
            .insert_hashed(Arc::from(key), hash, cached.clone(), charge, || {
                self.current(epoch)
            })
            .then_some(cached)
    }

    #[cfg(test)]
    fn observe_point(&self, epoch: u64, key: &[u8], data: &[u8]) {
        let (hit, admit) = self.probe_point(epoch, key);
        if hit.is_none() && admit {
            self.insert_point(epoch, key, data);
        }
    }

    pub(super) fn range_key(
        &self,
        epoch: u64,
        lower: super::codec::KeyBytes,
        upper: super::codec::KeyBytes,
        reverse: bool,
        count: usize,
    ) -> Option<RangeKey> {
        if !self.current(epoch)
            || !(1..=MAX_RANGE_ITEMS).contains(&count)
            || lower.len().saturating_add(upper.len()) > MAX_RANGE_BYTES / 2
        {
            return None;
        }
        // When `[lower, upper)` stays inside a single 8-byte `index_id`, key
        // the cached range by that index stripe's generation so writes to other
        // tables or non-indexed columns preserve warm index ranges.
        let index_epoch = if lower.len() >= 9
            && let Some(stripe) = index_stripe_from_native_key(&lower)
            && super::codec::prefix_successor(&lower[..9])
                .is_none_or(|succ| upper.as_slice() <= succ.as_slice())
        {
            self.index_epochs[stripe].load(Ordering::Acquire)
        } else {
            epoch
        };
        Some(RangeKey {
            reader_epoch: epoch,
            storage: RangeStorageKey {
                index_epoch,
                lower,
                upper,
                reverse,
                count,
            },
        })
    }

    pub(super) fn range(&self, key: &RangeKey) -> Option<Arc<PackedRange>> {
        if !self.current(key.reader_epoch) {
            return None;
        }
        self.ranges
            .get(&key.storage, || self.current(key.reader_epoch))
    }

    pub(super) fn observe_range(&self, key: &RangeKey) -> bool {
        if !self.current(key.reader_epoch) || self.ranges.shard_limit == 0 {
            return false;
        }
        let hash = self.ranges.hash_key(&key.storage);
        match self
            .ranges
            .probe_hashed(&key.storage, hash, 256, || self.current(key.reader_epoch))
        {
            Ok(_) => false,
            Err(true) => self.current(key.reader_epoch),
            Err(false) => {
                let bucket = &self.seen_ranges[(hash as usize) & self.seen_ranges_mask];
                seen_observe(bucket, hint_tag(hash)) && self.current(key.reader_epoch)
            }
        }
    }

    pub(super) fn insert_range(&self, key: RangeKey, mut items: PackedRange) {
        items.prefix.shrink_to_fit();
        items.bytes.shrink_to_fit();
        let charge = 128usize
            .saturating_add(items.prefix.capacity())
            .saturating_add(items.bytes.capacity())
            .saturating_add(key.storage.lower.len())
            .saturating_add(key.storage.upper.len());
        if charge > MAX_RANGE_BYTES {
            return;
        }
        let reader_epoch = key.reader_epoch;
        self.ranges
            .insert(Arc::new(key.storage), Arc::new(items), charge, || {
                self.current(reader_epoch)
            });
    }

    /// Called by the commit coordinator before publishing the new root.
    /// Old-root reads may finish with their pinned snapshots, but can no longer
    /// insert or acquire current entries. Point keys in `Rows`/`Unique` are
    /// evicted directly, while mutated `Indexes` stripes advance their
    /// `index_epochs` counter without invalidating unrelated index ranges.
    pub(super) fn publish<'a>(&self, epoch: u64, changed_keys: impl Iterator<Item = &'a [u8]>) {
        self.epoch.store(epoch, Ordering::Release);
        let mut bumped = [0u64; INDEX_EPOCH_STRIPES / 64];
        for key in changed_keys {
            match key.first().copied() {
                Some(b) if b == PhysicalTable::Rows as u8 || b == PhysicalTable::Unique as u8 => {
                    self.points.remove(key);
                }
                Some(b) if b == PhysicalTable::Indexes as u8 => {
                    self.points.remove(key);
                    if let Some(stripe) = index_stripe_from_native_key(key) {
                        let word = stripe / 64;
                        let bit = 1u64 << (stripe % 64);
                        if (bumped[word] & bit) == 0 {
                            bumped[word] |= bit;
                            self.index_epochs[stripe].fetch_add(1, Ordering::AcqRel);
                        }
                    }
                }
                _ => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn point_cache_admits_into_spare_space_and_rejects_stale_epochs() {
        let cache = ReadCache::new(1024 * 1024);
        assert!(cache.probe_point(0, b"\x02alpha").1);
        cache.insert_point(0, b"\x02alpha", b"old");
        assert_eq!(
            cache.probe_point(0, b"\x02alpha").0.unwrap().as_slice(),
            b"old"
        );
        assert!(cache.probe_point(0, b"\x02absent").0.is_none());

        cache.publish(1, std::iter::once(b"\x02alpha".as_slice()));
        assert!(cache.probe_point(0, b"\x02alpha").0.is_none());
        assert!(cache.probe_point(1, b"\x02alpha").0.is_none());
        assert!(cache.insert_point(0, b"\x02alpha", b"stale").is_none());
        assert!(cache.probe_point(1, b"\x02alpha").0.is_none());
        cache.insert_point(1, b"\x02alpha", b"new");
        assert_eq!(
            cache.probe_point(1, b"\x02alpha").0.unwrap().as_slice(),
            b"new"
        );
    }

    #[test]
    fn four_way_seen_bucket_retains_four_tags() {
        let bucket = AtomicU64::new(0);
        for tag in [0x0003u16, 0x1115, 0x2227, 0x3339] {
            assert!(!seen_observe(&bucket, tag));
        }
        for tag in [0x0003u16, 0x1115, 0x2227, 0x3339] {
            assert!(seen_observe(&bucket, tag));
        }
    }

    #[test]
    fn clock_eviction_keeps_recently_referenced_entries_over_cold_ones() {
        let shards = 16usize;
        let cache = Cache::<Arc<[u8]>, CachedValue>::with_shards(shards * 300, shards);
        let mut keys = Vec::new();
        for n in 0u32..100_000 {
            let k: Arc<[u8]> = Arc::from(n.to_be_bytes().as_slice());
            if ((cache.hash_key(k.as_ref()) >> 32) as usize) & (shards - 1) == 0 {
                keys.push(k);
                if keys.len() == 4 {
                    break;
                }
            }
        }
        assert_eq!(keys.len(), 4);
        for k in &keys[..3] {
            assert!(cache.insert(k.clone(), CachedValue::new(b"v"), 100, || true));
        }
        {
            let shard = cache.shards[0].0.read().unwrap();
            for slot in &shard.slots {
                slot.referenced.store(false, Ordering::Relaxed);
            }
        }
        assert!(cache.get(keys[0].as_ref(), || true).is_some());
        assert!(cache.insert(keys[3].clone(), CachedValue::new(b"v"), 100, || true));
        assert!(cache.get(keys[0].as_ref(), || true).is_some());
        assert!(cache.get(keys[3].as_ref(), || true).is_some());
        assert!(cache.get(keys[1].as_ref(), || true).is_none());
    }

    #[test]
    fn packed_ranges_keep_exact_owned_bytes_and_reject_oversize_atomically() {
        let mut range = PackedRange::new(b"pre");
        assert!(range.push(b"prea", b""));
        assert!(range.push(b"pre\0\xff", b"pk1"));
        assert!(!range.push(b"other", b""));
        let mut big = b"pre".to_vec();
        big.resize(MAX_RANGE_BYTES + 4, 0);
        assert!(!range.push(&big, b""));
        let mut items = Vec::new();
        range
            .visit(|key, value| {
                items.push((key.to_vec(), value.to_vec()));
                Ok(true)
            })
            .unwrap();
        assert_eq!(
            items,
            vec![
                (b"prea".to_vec(), Vec::new()),
                (b"pre\0\xff".to_vec(), b"pk1".to_vec()),
            ]
        );
        let mut count = 0;
        range
            .visit(|_, _| {
                count += 1;
                Ok(false)
            })
            .unwrap();
        assert_eq!(count, 1);

        let mut wide = PackedRange::new(&[7; 256]);
        let mut key = vec![7; 256];
        key.extend_from_slice(b"end");
        assert!(wide.push(&key, b""));
        wide.visit(|actual, _| {
            assert_eq!(actual, key);
            Ok(true)
        })
        .unwrap();
    }

    #[test]
    fn prefix_capture_keeps_the_table_byte_out_of_raw_keys() {
        let cache = ReadCache::new(1024 * 1024);
        let exact = cache
            .range_key(
                0,
                super::super::codec::KeyBytes::from_slice(&[3, 1, 255]),
                super::super::codec::KeyBytes::from_slice(&[3, 2]),
                false,
                2,
            )
            .unwrap();
        assert_eq!(exact.raw_prefix(), &[1, 255]);
        let partial = cache
            .range_key(
                0,
                super::super::codec::KeyBytes::from_slice(&[3, 7, 1]),
                super::super::codec::KeyBytes::from_slice(&[3, 7, 9]),
                true,
                2,
            )
            .unwrap();
        assert_eq!(partial.raw_prefix(), &[7]);
    }

    #[test]
    fn commit_preserves_unchanged_points_and_untouched_indexes_while_invalidating_mutations() {
        let cache = ReadCache::new(1024 * 1024);
        cache.observe_point(0, b"\x02a", b"old");
        cache.observe_point(0, b"\x02b", b"same");
        assert_eq!(cache.point(0, b"\x02a").unwrap().as_slice(), b"old");

        let mut idx_lo = super::super::codec::KeyBytes::from_slice(&[PhysicalTable::Indexes as u8]);
        idx_lo.extend_from_slice(&7u64.to_be_bytes());
        idx_lo.push(1);
        let mut idx_hi = super::super::codec::KeyBytes::from_slice(&[PhysicalTable::Indexes as u8]);
        idx_hi.extend_from_slice(&7u64.to_be_bytes());
        idx_hi.push(9);
        let range0 = cache
            .range_key(0, idx_lo.clone(), idx_hi.clone(), false, 1)
            .unwrap();
        let mut items = PackedRange::new(range0.raw_prefix());
        assert!(items.push(&idx_lo[1..], b""));
        cache.insert_range(range0.clone(), items);
        assert!(cache.range(&range0).is_some());

        // Commit 1 mutates only Rows("\x02a"): old reader epoch 0 cannot read
        // newer cache entries, while epoch 1 keeps untouched Rows("\x02b") AND
        // untouched index 7's cached range!
        cache.publish(1, std::iter::once(b"\x02a".as_slice()));
        assert!(cache.point(0, b"\x02b").is_none());
        assert!(cache.range(&range0).is_none());
        assert!(cache.point(1, b"\x02a").is_none());
        assert_eq!(cache.point(1, b"\x02b").unwrap().as_slice(), b"same");
        let range1 = cache
            .range_key(1, idx_lo.clone(), idx_hi.clone(), false, 1)
            .unwrap();
        assert!(cache.range(&range1).is_some());

        // Commit 2 mutates index 7: epoch 2 must miss the invalidated index range.
        cache.publish(2, std::iter::once(idx_lo.as_slice()));
        let range2 = cache.range_key(2, idx_lo, idx_hi, false, 1).unwrap();
        assert!(cache.range(&range2).is_none());
    }

    #[test]
    fn publishing_waits_for_and_invalidates_an_in_flight_old_insert() {
        use std::sync::mpsc;
        use std::time::{Duration, Instant};
        let cache = ReadCache::new(1024 * 1024);
        std::thread::scope(|scope| {
            let (entered, waiting) = mpsc::sync_channel(0);
            let (proceed, release) = mpsc::sync_channel(0);
            let old = &cache;
            let inserting = scope.spawn(move || {
                old.points.insert(
                    Arc::from(b"\x02changed".as_slice()),
                    CachedValue::new(b"stale"),
                    128,
                    || {
                        let valid = old.current(0);
                        entered.send(()).unwrap();
                        release.recv().unwrap();
                        valid
                    },
                );
            });
            waiting.recv_timeout(Duration::from_secs(2)).unwrap();
            let publisher =
                scope.spawn(|| cache.publish(1, std::iter::once(b"\x02changed".as_slice())));
            let deadline = Instant::now() + Duration::from_secs(2);
            while cache.current(0) && Instant::now() < deadline {
                std::thread::yield_now();
            }
            let advanced = cache.current(1);
            proceed.send(()).unwrap();
            inserting.join().unwrap();
            publisher.join().unwrap();
            assert!(advanced);
        });
        assert!(cache.point(1, b"\x02changed").is_none());
    }

    #[test]
    fn cache_charges_remain_bounded_under_churn() {
        let cache = ReadCache::new(1024 * 1024);
        for n in 0..20_000u32 {
            let mut key = [0u8; 5];
            key[0] = PhysicalTable::Rows as u8;
            key[1..].copy_from_slice(&n.to_be_bytes());
            cache.observe_point(0, &key, &[1; 256]);
            cache.observe_point(0, &key, &[1; 256]);
        }
        for shard in &cache.points.shards {
            let shard = shard.0.read().unwrap();
            assert!(shard.bytes <= cache.points.shard_limit);
            assert_eq!(shard.index.len(), shard.slots.len());
            assert_eq!(
                shard.bytes,
                shard.slots.iter().map(|slot| slot.charge).sum()
            );
        }
    }

    #[test]
    fn contains_point_and_single_sided_index_ranges_preserve_cache_invariants() {
        let cache = ReadCache::new(1024 * 1024);
        assert!(!cache.contains_point(0, b"\x02missing"));
        cache.insert_point(0, b"\x02present", b"row");
        assert!(cache.contains_point(0, b"\x02present"));

        // Single-sided `>` / `>=` index scan (`lower.len() > 9`, `upper` = index successor)
        // must bind to `index_epochs` so commits to unrelated tables keep it warm.
        let mut lo = super::super::codec::KeyBytes::from_slice(&[PhysicalTable::Indexes as u8]);
        lo.extend_from_slice(&9u64.to_be_bytes());
        lo.extend_from_slice(&[0x80, 0, 0, 10]);
        let hi = super::super::codec::prefix_successor(&lo[..9]).unwrap();
        let rk0 = cache
            .range_key(0, lo.clone(), hi.clone(), false, 8)
            .unwrap();
        let mut packed = PackedRange::new(rk0.raw_prefix());
        let mut entry = Vec::from(&9u64.to_be_bytes()[..]);
        entry.extend_from_slice(&[0x80, 0, 0, 11, 0x80, 0, 0, 1]);
        assert!(packed.push(&entry, b""));
        cache.insert_range(rk0, packed);

        // Unrelated table commit advances epoch to 1 without invalidating index 9's range.
        cache.publish(1, std::iter::once(b"\x02other".as_slice()));
        let rk1 = cache
            .range_key(1, lo.clone(), hi.clone(), false, 8)
            .unwrap();
        assert!(cache.range(&rk1).is_some());

        // Mutating index 9 invalidates the single-sided range.
        cache.publish(2, std::iter::once(lo.as_slice()));
        let rk2 = cache.range_key(2, lo, hi, false, 8).unwrap();
        assert!(cache.range(&rk2).is_none());
    }
}
