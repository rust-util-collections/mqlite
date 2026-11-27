//! Small, bounded read-through caches shared by the candidate's snapshots.

use std::{
    borrow::Borrow,
    collections::{HashMap, hash_map::RandomState},
    hash::{BuildHasher, Hash},
    sync::{
        Arc, RwLock,
        atomic::{AtomicU64, Ordering},
    },
};

const SHARDS: usize = 32;
const SEEN: usize = 8192;
const MAX_RANGE_ITEMS: usize = 64;
pub(super) const MAX_RANGE_BYTES: usize = 16 * 1024;

struct Entry<V> {
    value: V,
    charge: usize,
}

struct Shard<K, V> {
    entries: HashMap<K, Entry<V>>,
    bytes: usize,
}

struct Cache<K, V> {
    hash: RandomState,
    shards: [RwLock<Shard<K, V>>; SHARDS],
    shard_limit: usize,
}

impl<K: Hash + Eq + Clone, V: Clone> Cache<K, V> {
    fn new(budget: usize) -> Self {
        Self {
            hash: RandomState::new(),
            shards: std::array::from_fn(|_| {
                RwLock::new(Shard {
                    entries: HashMap::new(),
                    bytes: 0,
                })
            }),
            shard_limit: budget / SHARDS,
        }
    }

    fn shard<Q: Hash + ?Sized>(&self, key: &Q) -> &RwLock<Shard<K, V>> {
        &self.shards[self.hash.hash_one(key) as usize % SHARDS]
    }

    fn get<Q: Hash + Eq + ?Sized>(&self, key: &Q, valid: impl FnOnce() -> bool) -> Option<V>
    where
        K: Borrow<Q>,
    {
        let shard = self.shard(key).read().ok()?;
        if !valid() {
            return None;
        }
        shard.entries.get(key).map(|entry| entry.value.clone())
    }

    fn insert(&self, key: K, value: V, charge: usize, valid: impl FnOnce() -> bool) {
        if charge > self.shard_limit {
            return;
        }
        let Ok(mut shard) = self.shard(&key).write() else {
            return;
        };
        if !valid() || shard.entries.contains_key(&key) {
            return;
        }
        while shard.bytes.saturating_add(charge) > self.shard_limit {
            let Some(victim) = shard.entries.keys().next().cloned() else {
                return;
            };
            let entry = shard.entries.remove(&victim).expect("selected cache entry");
            shard.bytes -= entry.charge;
        }
        shard.entries.insert(key, Entry { value, charge });
        shard.bytes += charge;
    }

    fn remove<Q: Hash + Eq + ?Sized>(&self, key: &Q)
    where
        K: Borrow<Q>,
    {
        // A poisoned optional cache cannot be used again. Its contents cannot
        // become visible through get(), so it need not fault the database.
        if let Ok(mut shard) = self.shard(key).write()
            && let Some(entry) = shard.entries.remove(key)
        {
            shard.bytes -= entry.charge;
        }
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

pub(super) type RangeItem = (Vec<u8>, Vec<u8>);

pub(super) struct ReadCache {
    epoch: AtomicU64,
    points: Cache<Vec<u8>, Arc<[u8]>>,
    seen: Box<[AtomicU64]>,
    ranges: Cache<RangeKey, Arc<[RangeItem]>>,
    seen_ranges: Box<[AtomicU64]>,
}

impl ReadCache {
    pub(super) fn new(budget: usize) -> Self {
        Self {
            epoch: AtomicU64::new(0),
            points: Cache::new(budget / 4),
            seen: (0..SEEN).map(|_| AtomicU64::new(0)).collect(),
            ranges: Cache::new(budget / 8),
            seen_ranges: (0..SEEN).map(|_| AtomicU64::new(0)).collect(),
        }
    }

    pub(super) fn current(&self, epoch: u64) -> bool {
        self.epoch.load(Ordering::Acquire) == epoch
    }

    pub(super) fn point(&self, epoch: u64, key: &[u8]) -> Option<Arc<[u8]>> {
        if !self.current(epoch) {
            return None;
        }
        self.points.get(key, || self.current(epoch))
    }

    pub(super) fn observe_point(&self, epoch: u64, key: &[u8], data: &[u8]) {
        let charge = key.len().saturating_add(data.len()).saturating_add(96);
        if !self.current(epoch) || charge > self.points.shard_limit / 2 {
            return;
        }
        // Admit a key after a repeated observation. One-pass large scans and
        // mostly distinct random reads need not displace the resident set.
        let hash = self.points.hash.hash_one(key) | 1;
        let seen = &self.seen[(hash >> 1) as usize % self.seen.len()];
        if seen.swap(hash, Ordering::Relaxed) == hash {
            self.points
                .insert(key.to_vec(), Arc::from(data), charge, || {
                    self.current(epoch)
                });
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
        (self.current(epoch) && (1..=MAX_RANGE_ITEMS).contains(&count)).then_some(RangeKey {
            epoch,
            lower,
            upper,
            reverse,
            count,
        })
    }

    pub(super) fn range(&self, key: &RangeKey) -> Option<Arc<[RangeItem]>> {
        self.ranges.get(key, || self.current(key.epoch))
    }

    pub(super) fn observe_range(&self, key: &RangeKey) -> bool {
        if !self.current(key.epoch) || self.ranges.shard_limit == 0 {
            return false;
        }
        let hash = self.ranges.hash.hash_one(key) | 1;
        let seen = &self.seen_ranges[(hash >> 1) as usize % self.seen_ranges.len()];
        seen.swap(hash, Ordering::Relaxed) == hash
    }

    pub(super) fn insert_range(&self, key: RangeKey, items: Vec<RangeItem>) {
        let charge = items.iter().fold(128usize, |size, (key, value)| {
            size.saturating_add(key.len())
                .saturating_add(value.len())
                .saturating_add(64)
        });
        let charge = charge
            .saturating_add(key.lower.len())
            .saturating_add(key.upper.len());
        if charge > MAX_RANGE_BYTES {
            return;
        }
        let epoch = key.epoch;
        self.ranges
            .insert(key, Arc::from(items), charge, || self.current(epoch));
    }

    /// Called by the sole commit coordinator before it publishes the new root.
    /// Old-root reads may finish with their old bytes, but can no longer insert
    /// or acquire current entries. Invalidate all changed point keys before any
    /// new-root reader can see the cache. Range keys include their exact epoch.
    pub(super) fn publish<'a>(&self, epoch: u64, changed_rows: impl Iterator<Item = &'a [u8]>) {
        self.epoch.store(epoch, Ordering::Release);
        for key in changed_rows {
            self.points.remove(key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        cache.insert_range(range.clone(), vec![(vec![1], vec![3])]);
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
                    b"changed".to_vec(),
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
            assert_eq!(
                shard.bytes,
                shard.entries.values().map(|entry| entry.charge).sum()
            );
        }
    }
}
