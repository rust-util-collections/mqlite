//! MMDB directory lifecycle, logical key spaces and storage options.

pub(crate) mod backup;
pub(crate) mod codec;
mod layout;

pub(crate) use layout::{
    CATALOG_VERSION, FORMAT_VERSION as LOGICAL_FORMAT_VERSION, NEXT_OBJECT_ID, PhysicalTable,
};
mod mmdb_cache;
mod mmdb_store;

pub(crate) use mmdb_cache::FastBuildHasher;
pub(crate) use mmdb_store::{
    OverlayValueRef, PinnedBytes as StorageBytes, PriorOverlay, RangeCursor, StorageTxn, Store,
};

/// Memory and connection defaults for a database.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct DatabaseOptions {
    /// Total cache budget in bytes, partitioned across native block caches,
    /// write buffers, logical read and catalog caches, and conflict history.
    /// Defaults to 1 GiB. Any positive value is accepted, but individual
    /// partitions have floors: each native block-cache tier keeps at least
    /// 512 KiB, the write buffer and conflict history keep at least 1 MiB,
    /// and the catalog budget keeps at least 64 KiB. The logical read cache
    /// also accounts for at least 8 KiB of fixed metadata, so
    /// `Database::storage_stats().logical_cache_bytes` never reports less.
    /// Process RSS also includes working memory.
    pub cache_size: usize,
    /// Run logical catalog, row, index and constraint verification via
    /// `Database::check_integrity` while opening an existing database.
    pub check_integrity_on_open: bool,
    /// Maximum owned working data per statement.
    pub statement_memory_limit: usize,
    /// Maximum before-image data per transaction.
    pub undo_memory_limit: usize,
    /// Maximum private overlay and dependency data (each) for an MMDB writer.
    pub mmdb_transaction_memory_limit: usize,
    /// Writer admission policy for new connections.
    pub write_wait: crate::WriteWait,
}

impl Default for DatabaseOptions {
    fn default() -> Self {
        Self {
            cache_size: 1 << 30,
            check_integrity_on_open: false,
            statement_memory_limit: 32 * 1024 * 1024,
            undo_memory_limit: 32 * 1024 * 1024,

            mmdb_transaction_memory_limit: 32 * 1024 * 1024,
            write_wait: crate::WriteWait::Wait,
        }
    }
}

/// MMDB resource gauges and cumulative counters. These do not
/// include every allocation or replace process-level memory measurement.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct StorageStats {
    pub native_cache_bytes: u64,
    pub logical_cache_bytes: u64,
    pub memtable_bytes: u64,
    pub immutable_memtables: usize,
    pub compaction_pending: bool,
    pub cache_read_hits: u64,
    pub cache_read_misses: u64,
    pub bytes_written: Option<u64>,
    pub compaction_bytes_written: Option<u64>,
    pub compactions_completed: Option<u64>,
    pub flushes_completed: Option<u64>,
}

#[cfg(test)]
pub(crate) mod tests;
