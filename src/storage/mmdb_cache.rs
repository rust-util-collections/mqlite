//! Small, bounded read-through caches shared by MMDB snapshots.

use std::{
    borrow::Borrow,
    collections::{HashMap, hash_map::RandomState},
    hash::{BuildHasher, Hash, Hasher},
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

const SHARDS: usize = 32;
const SEEN: usize = 8192;
const MAX_RANGE_ITEMS: usize = 64;
pub(super) const MAX_RANGE_BYTES: usize = 16 * 1024;

/// Seeded non-cryptographic 64-bit hasher for internal read-through cache keys.
#[derive(Clone, Copy)]
struct FastBuildHasher(u64);

impl FastBuildHasher {
    fn seeded() -> Self {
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

struct FastHasher(u64);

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
    fn finish(&self) -> u64 {
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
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

struct Cache<K, V> {
    hash: FastBuildHasher,
    shards: [RwLock<Shard<K, V>>; SHARDS],
    shard_limit: usize,
}

impl<K: Hash + Eq + Clone, V: Clone> Cache<K, V> {
    fn new(budget: usize) -> Self {
        let hash = FastBuildHasher::seeded();
        Self {
            hash,
            shards: std::array::from_fn(|_| RwLock::new(Shard::new(hash))),
            shard_limit: budget / SHARDS,
        }
    }

    #[inline]
    fn hash_key<Q: Hash + ?Sized>(&self, key: &Q) -> u64 {
        self.hash.hash_one(key)
    }

    #[inline]
    fn shard_by_hash(&self, hash: u64) -> &RwLock<Shard<K, V>> {
        &self.shards[(hash as usize) & (SHARDS - 1)]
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
        // Check-before-store avoids dirtying the cache line on repeated hot reads.
        if !slot.referenced.load(Ordering::Relaxed) {
            slot.referenced.store(true, Ordering::Relaxed);
        }
        Some(slot.value.clone())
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
        // A poisoned optional cache cannot be used again. Its contents cannot
        // become visible through get(), so it need not fault the database.
        if let Ok(mut shard) = self.shard_by_hash(hash).write() {
            shard.remove_key(key);
        }
    }

    fn charged_bytes(&self) -> u64 {
        self.shards
            .iter()
            .map(|shard| {
                shard
                    .read()
                    .unwrap_or_else(|error| error.into_inner())
                    .bytes as u64
            })
            .sum()
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) struct RangeKey {
    pub(super) epoch: u64,
    pub(super) lower: Vec<u8>,
    pub(super) upper: Vec<u8>,
    pub(super) reverse: bool,
    pub(super) count: usize,
}

impl RangeKey {
    pub(super) fn raw_prefix(&self) -> &[u8] {
        let length = if super::codec::prefix_successor(&self.lower).as_deref()
            == Some(self.upper.as_slice())
        {
            self.lower.len()
        } else {
            self.lower
                .iter()
                .zip(&self.upper)
                .take_while(|(a, b)| a == b)
                .count()
        };
        // The native interval includes the physical table byte; the visitor
        // and encoded index key do not. Every in-range key shares this prefix.
        self.lower.get(1..length).unwrap_or_default()
    }
}

/// Compact immutable secondary-index keys. Valid physical index payloads are
/// empty. Repeated bytes common to the native range are stored just once.
#[derive(Default)]
pub(super) struct PackedRange {
    prefix: Vec<u8>,
    bytes: Vec<u8>,
    max_suffix: usize,
}

impl PackedRange {
    pub(super) fn new(prefix: &[u8]) -> Self {
        Self {
            prefix: prefix.to_vec(),
            ..Self::default()
        }
    }

    pub(super) fn push(&mut self, key: &[u8], value: &[u8]) -> bool {
        if !value.is_empty() {
            return false;
        }
        let Some(suffix) = key.strip_prefix(self.prefix.as_slice()) else {
            return false;
        };
        let size = 2usize.saturating_add(suffix.len());
        if self
            .prefix
            .len()
            .saturating_add(self.bytes.len())
            .saturating_add(size)
            > MAX_RANGE_BYTES
        {
            return false;
        }
        let Ok(key_len) = u16::try_from(suffix.len()) else {
            return false;
        };
        self.bytes.extend_from_slice(&key_len.to_le_bytes());
        self.bytes.extend_from_slice(suffix);
        self.max_suffix = self.max_suffix.max(suffix.len());
        true
    }

    fn suffixes(&self) -> impl Iterator<Item = &[u8]> {
        let mut input = self.bytes.as_slice();
        std::iter::from_fn(move || {
            if input.is_empty() {
                return None;
            }
            let key_len = u16::from_le_bytes(input[..2].try_into().unwrap()) as usize;
            let key = &input[2..2 + key_len];
            input = &input[2 + key_len..];
            Some(key)
        })
    }

    pub(super) fn visit(
        &self,
        mut visit: impl FnMut(&[u8], &[u8]) -> crate::Result<bool>,
    ) -> crate::Result<()> {
        if self.prefix.is_empty() {
            for suffix in self.suffixes() {
                if !visit(suffix, b"")? {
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
        for suffix in self.suffixes() {
            let len = self.prefix.len() + suffix.len();
            key[self.prefix.len()..len].copy_from_slice(suffix);
            if !visit(&key[..len], b"")? {
                break;
            }
        }
        Ok(())
    }
}

#[inline]
fn hint_tag(hash: u64) -> u16 {
    ((hash >> 32) as u16) | 1
}

#[inline]
fn hint_contains(bucket: u64, tag: u16) -> bool {
    let t = u64::from(tag);
    (bucket & 0xffff) == t
        || ((bucket >> 16) & 0xffff) == t
        || ((bucket >> 32) & 0xffff) == t
        || ((bucket >> 48) & 0xffff) == t
}

#[inline]
fn hint_insert(bucket: &AtomicU64, tag: u16) {
    let mut current = bucket.load(Ordering::Relaxed);
    loop {
        if hint_contains(current, tag) {
            return;
        }
        let next = (current << 16) | u64::from(tag);
        match bucket.compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return,
            Err(actual) => current = actual,
        }
    }
}

pub(super) struct ReadCache {
    epoch: AtomicU64,
    points: Cache<Arc<[u8]>, Arc<[u8]>>,
    seen: Box<[AtomicU64]>,
    /// 4-way 16-bit tag buckets packed per `AtomicU64` to eliminate 1-way
    /// birthday-collision thrashing without increasing metadata memory.
    point_hints: Box<[AtomicU64]>,
    ranges: Cache<Arc<RangeKey>, Arc<PackedRange>>,
    seen_ranges: Box<[AtomicU64]>,
}

impl ReadCache {
    pub(super) fn new(budget: usize) -> Self {
        let point_budget = budget / 8;
        let hint_entries = (point_budget / 64).clamp(64, 32768);
        Self {
            epoch: AtomicU64::new(0),
            points: Cache::new(point_budget.saturating_sub(hint_entries * size_of::<AtomicU64>())),
            seen: (0..SEEN).map(|_| AtomicU64::new(0)).collect(),
            point_hints: (0..hint_entries).map(|_| AtomicU64::new(0)).collect(),
            ranges: Cache::new(budget / 8),
            seen_ranges: (0..SEEN).map(|_| AtomicU64::new(0)).collect(),
        }
    }

    pub(super) fn current(&self, epoch: u64) -> bool {
        self.epoch.load(Ordering::Acquire) == epoch
    }

    pub(super) fn charged_bytes(&self) -> u64 {
        self.points
            .charged_bytes()
            .saturating_add(self.ranges.charged_bytes())
            .saturating_add(
                ((self.seen.len() + self.seen_ranges.len() + self.point_hints.len())
                    * size_of::<AtomicU64>()) as u64,
            )
    }

    /// A hint only avoids likely absent shard lookups. Collisions, stale
    /// hints and eviction may cause a miss, never a returned value: the
    /// actual entry and snapshot epoch still need an exact locked match.
    pub(super) fn probe_point(&self, epoch: u64, key: &[u8]) -> (Option<Arc<[u8]>>, bool) {
        if !self.current(epoch) {
            return (None, false);
        }
        let hash = self.points.hash_key(key);
        let tag = hint_tag(hash);
        let hint_bucket = &self.point_hints[(hash as usize) % self.point_hints.len()];
        if hint_contains(hint_bucket.load(Ordering::Relaxed), tag)
            && let Some(value) = self.points.get_hashed(key, hash, || self.current(epoch))
        {
            return (Some(value), false);
        }
        let fingerprint = hash | 1;
        let seen = &self.seen[((fingerprint >> 1) as usize) & (SEEN - 1)];
        (
            None,
            self.current(epoch) && seen.swap(fingerprint, Ordering::Relaxed) == fingerprint,
        )
    }

    #[cfg(test)]
    fn point(&self, epoch: u64, key: &[u8]) -> Option<Arc<[u8]>> {
        if !self.current(epoch) {
            return None;
        }
        self.points.get(key, || self.current(epoch))
    }

    #[cfg(test)]
    fn admit_point(&self, epoch: u64, key: &[u8]) -> bool {
        if !self.current(epoch) {
            return false;
        }
        // Admit a key after a repeated observation. One-pass large scans and
        // mostly distinct random reads need not displace the resident set.
        let hash = self.points.hash_key(key) | 1;
        let seen = &self.seen[((hash >> 1) as usize) & (SEEN - 1)];
        seen.swap(hash, Ordering::Relaxed) == hash
    }

    pub(super) fn insert_point(&self, epoch: u64, key: &[u8], data: &[u8]) {
        let charge = key.len().saturating_add(data.len()).saturating_add(96);
        if !self.current(epoch) || charge > self.points.shard_limit / 2 {
            return;
        }
        let hash = self.points.hash_key(key);
        if self
            .points
            .insert_hashed(Arc::from(key), hash, Arc::from(data), charge, || {
                self.current(epoch)
            })
        {
            let tag = hint_tag(hash);
            let bucket = &self.point_hints[(hash as usize) % self.point_hints.len()];
            hint_insert(bucket, tag);
        }
    }

    #[cfg(test)]
    fn observe_point(&self, epoch: u64, key: &[u8], data: &[u8]) {
        if self.admit_point(epoch, key) {
            self.insert_point(epoch, key, data);
        }
    }

    pub(super) fn range_key(
        &self,
        epoch: u64,
        lower: Vec<u8>,
        upper: Vec<u8>,
        reverse: bool,
        count: usize,
    ) -> Option<RangeKey> {
        (self.current(epoch)
            && (1..=MAX_RANGE_ITEMS).contains(&count)
            && lower.len().saturating_add(upper.len()) <= MAX_RANGE_BYTES / 2)
            .then_some(RangeKey {
                epoch,
                lower,
                upper,
                reverse,
                count,
            })
    }

    pub(super) fn range(&self, key: &RangeKey) -> Option<Arc<PackedRange>> {
        self.ranges.get(key, || self.current(key.epoch))
    }

    pub(super) fn observe_range(&self, key: &RangeKey) -> bool {
        if !self.current(key.epoch) || self.ranges.shard_limit == 0 {
            return false;
        }
        let hash = self.ranges.hash_key(key) | 1;
        let seen = &self.seen_ranges[((hash >> 1) as usize) & (SEEN - 1)];
        seen.swap(hash, Ordering::Relaxed) == hash
    }

    pub(super) fn insert_range(&self, key: RangeKey, mut items: PackedRange) {
        items.prefix.shrink_to_fit();
        items.bytes.shrink_to_fit();
        let charge = 128usize
            .saturating_add(items.prefix.capacity())
            .saturating_add(items.bytes.capacity())
            .saturating_add(key.lower.len())
            .saturating_add(key.upper.len());
        if charge > MAX_RANGE_BYTES {
            return;
        }
        let epoch = key.epoch;
        self.ranges
            .insert(Arc::new(key), Arc::new(items), charge, || {
                self.current(epoch)
            });
    }

    /// Called by the sole commit coordinator before it publishes the new root.
    /// Old-root reads may finish with their old bytes, but can no longer insert
    /// or acquire current entries. Invalidate all changed point keys before any
    /// new-root reader can see the cache. Range keys include their exact epoch.
    pub(super) fn publish<'a>(&self, epoch: u64, changed_keys: impl Iterator<Item = &'a [u8]>) {
        self.epoch.store(epoch, Ordering::Release);
        for key in changed_keys {
            self.points.remove(key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn point_hints_never_grant_stale_or_colliding_values() {
        let cache = ReadCache::new(1024 * 1024);
        cache.insert_point(0, b"alpha", b"old");
        assert_eq!(&*cache.probe_point(0, b"alpha").0.unwrap(), b"old");
        // An absent key can have a positive hint. Only an exact map entry
        // can produce bytes, regardless of the tag value.
        let hash = cache.points.hash_key(b"absent".as_slice());
        let bucket = &cache.point_hints[(hash as usize) % cache.point_hints.len()];
        hint_insert(bucket, hint_tag(hash));
        assert!(cache.probe_point(0, b"absent").0.is_none());
        cache.publish(1, std::iter::once(b"alpha".as_slice()));
        assert!(cache.probe_point(0, b"alpha").0.is_none());
        assert!(cache.probe_point(1, b"alpha").0.is_none());
        cache.insert_point(0, b"alpha", b"stale");
        assert!(cache.probe_point(1, b"alpha").0.is_none());
        cache.insert_point(1, b"alpha", b"new");
        assert_eq!(&*cache.probe_point(1, b"alpha").0.unwrap(), b"new");
    }

    #[test]
    fn four_way_hint_bucket_retains_four_tags() {
        let bucket = AtomicU64::new(0);
        for tag in [0x0003u16, 0x1115, 0x2227, 0x3339] {
            hint_insert(&bucket, tag);
        }
        let packed = bucket.load(Ordering::Relaxed);
        for tag in [0x0003u16, 0x1115, 0x2227, 0x3339] {
            assert!(hint_contains(packed, tag));
        }
        // Re-inserting an existing tag must not shift out the other 3 tags.
        hint_insert(&bucket, 0x0003);
        let packed = bucket.load(Ordering::Relaxed);
        for tag in [0x0003u16, 0x1115, 0x2227, 0x3339] {
            assert!(hint_contains(packed, tag));
        }
    }

    #[test]
    fn clock_eviction_keeps_recently_referenced_entries_over_cold_ones() {
        let cache = Cache::<Arc<[u8]>, Arc<[u8]>>::new(SHARDS * 300);
        // Pick keys that land in shard 0.
        let mut keys = Vec::new();
        for n in 0u32..10_000 {
            let k: Arc<[u8]> = Arc::from(n.to_be_bytes().as_slice());
            if (cache.hash_key(k.as_ref()) as usize) & (SHARDS - 1) == 0 {
                keys.push(k);
                if keys.len() == 4 {
                    break;
                }
            }
        }
        assert_eq!(keys.len(), 4);
        // Insert 3 entries of charge 100 (filling shard_limit = 300).
        for k in &keys[..3] {
            assert!(cache.insert(k.clone(), Arc::from(b"v".as_slice()), 100, || true));
        }
        // Clear referenced bits via one clock sweep simulation by clearing them directly,
        // then re-read keys[0] so only keys[0] is marked referenced.
        {
            let shard = cache.shards[0].read().unwrap();
            for slot in &shard.slots {
                slot.referenced.store(false, Ordering::Relaxed);
            }
        }
        assert!(cache.get(keys[0].as_ref(), || true).is_some());
        // Inserting keys[3] must evict an unreferenced entry (keys[1]), keeping keys[0].
        assert!(cache.insert(keys[3].clone(), Arc::from(b"v".as_slice()), 100, || true));
        assert!(cache.get(keys[0].as_ref(), || true).is_some());
        assert!(cache.get(keys[3].as_ref(), || true).is_some());
        assert!(cache.get(keys[1].as_ref(), || true).is_none());
    }

    #[test]
    fn packed_ranges_keep_exact_owned_bytes_and_reject_oversize_atomically() {
        let mut range = PackedRange::new(b"pre");
        assert!(range.push(b"prea", b""));
        assert!(range.push(b"pre\0\xff", b""));
        assert!(!range.push(b"other", b""));
        assert!(!range.push(b"preb", b"invalid index payload"));
        let mut big = b"pre".to_vec();
        big.resize(MAX_RANGE_BYTES + 4, 0);
        assert!(!range.push(&big, b""));
        let mut items = Vec::new();
        range
            .visit(|key, value| {
                assert!(value.is_empty());
                items.push(key.to_vec());
                Ok(true)
            })
            .unwrap();
        assert_eq!(items, vec![b"prea".to_vec(), b"pre\0\xff".to_vec()]);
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
            .range_key(0, vec![3, 1, 255], vec![3, 2], false, 2)
            .unwrap();
        assert_eq!(exact.raw_prefix(), &[1, 255]);
        let partial = cache
            .range_key(0, vec![3, 7, 1], vec![3, 7, 9], true, 2)
            .unwrap();
        assert_eq!(partial.raw_prefix(), &[7]);
    }

    #[test]
    fn commit_preserves_unchanged_points_but_never_reuses_stale_rows_or_ranges() {
        let cache = ReadCache::new(1024 * 1024);
        for _ in 0..2 {
            cache.observe_point(0, b"a", b"old");
        }
        for _ in 0..2 {
            cache.observe_point(0, b"b", b"same");
        }
        assert_eq!(&*cache.point(0, b"a").unwrap(), b"old");
        let range = cache.range_key(0, vec![1], vec![2], false, 1).unwrap();
        let mut items = PackedRange::default();
        assert!(items.push(&[1], b""));
        cache.insert_range(range.clone(), items);
        assert!(cache.range(&range).is_some());
        cache.publish(1, std::iter::once(b"a".as_slice()));
        assert!(cache.point(0, b"b").is_none());
        assert!(cache.point(1, b"a").is_none());
        assert_eq!(&*cache.point(1, b"b").unwrap(), b"same");
        assert!(cache.range(&range).is_none());
        cache.observe_point(0, b"a", b"stale");
        cache.observe_point(0, b"a", b"stale");
        assert!(cache.point(1, b"a").is_none());
        for _ in 0..2 {
            cache.observe_point(1, b"a", b"new");
        }
        assert_eq!(&*cache.point(1, b"a").unwrap(), b"new");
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
                    Arc::from(b"changed".as_slice()),
                    Arc::from(b"stale".as_slice()),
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
                scope.spawn(|| cache.publish(1, std::iter::once(b"changed".as_slice())));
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
        assert!(cache.point(1, b"changed").is_none());
    }

    #[test]
    fn cache_charges_remain_bounded_under_churn() {
        let cache = ReadCache::new(1024 * 1024);
        for n in 0..20_000u32 {
            let key = n.to_be_bytes();
            cache.observe_point(0, &key, &[1; 256]);
            cache.observe_point(0, &key, &[1; 256]);
        }
        for shard in &cache.points.shards {
            let shard = shard.read().unwrap();
            assert!(shard.bytes <= cache.points.shard_limit);
            assert_eq!(shard.index.len(), shard.slots.len());
            assert_eq!(
                shard.bytes,
                shard.slots.iter().map(|slot| slot.charge).sum()
            );
        }
    }
}
