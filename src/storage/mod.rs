//! File lifecycle, physical table definitions and the private redb adapter.

pub(crate) mod backup;
pub(crate) mod codec;
mod layout;
mod redb_store;

pub(crate) use layout::{
    CATALOG_VERSION, FORMAT_VERSION as LOGICAL_FORMAT_VERSION, NEXT_OBJECT_ID, PhysicalTable,
};
mod dispatch;
#[cfg(feature = "mmdb-prototype")]
mod mmdb_cache;
#[cfg(feature = "mmdb-prototype")]
mod mmdb_store;

pub(crate) use dispatch::{RangeCursor, StorageBytes, StorageTxn, Store};

/// Storage engine selection. The MMDB option is a diagnostic prototype.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Backend {
    #[default]
    Redb,
    #[cfg(feature = "mmdb-prototype")]
    MmdbPrototype,
}

/// Memory and connection defaults for a database.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct DatabaseOptions {
    pub backend: Backend,
    /// Cache capacity requested from the storage backend; not a process RSS limit.
    pub cache_size: usize,
    /// Run the backend's integrity verification while opening an existing database.
    pub check_integrity_on_open: bool,
    /// Maximum owned working data per statement.
    pub statement_memory_limit: usize,
    /// Maximum before-image data per transaction.
    pub undo_memory_limit: usize,
    /// Maximum private overlay and dependency data (each) for an MMDB writer.
    #[cfg(feature = "mmdb-prototype")]
    pub mmdb_transaction_memory_limit: usize,
    /// Optional native Linux SST mapping allowance for this local experiment.
    #[cfg(feature = "mmdb-prototype")]
    pub mmdb_sst_mmap_capacity: u64,
    /// Separate retained native index metadata allowance in this experiment.
    #[cfg(feature = "mmdb-prototype")]
    pub mmdb_sst_index_capacity: u64,
    /// Candidate SST data-block geometry for diagnostic builds.
    #[cfg(feature = "mmdb-prototype")]
    pub mmdb_sst_block_size: usize,
    /// Writer admission policy for new connections.
    pub write_wait: crate::WriteWait,
}

impl Default for DatabaseOptions {
    fn default() -> Self {
        Self {
            backend: Backend::Redb,
            cache_size: 16 * 1024 * 1024,
            check_integrity_on_open: false,
            statement_memory_limit: 32 * 1024 * 1024,
            undo_memory_limit: 32 * 1024 * 1024,
            #[cfg(feature = "mmdb-prototype")]
            mmdb_transaction_memory_limit: 32 * 1024 * 1024,
            #[cfg(feature = "mmdb-prototype")]
            mmdb_sst_mmap_capacity: 0,
            #[cfg(feature = "mmdb-prototype")]
            mmdb_sst_index_capacity: 0,
            #[cfg(feature = "mmdb-prototype")]
            mmdb_sst_block_size: 8192,
            write_wait: crate::WriteWait::Wait,
        }
    }
}

/// Backend-reported resource gauges and cumulative counters. These do not
/// include every allocation or replace process-level memory measurement.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct StorageStats {
    pub native_cache_bytes: u64,
    pub logical_cache_bytes: u64,
    pub mapped_sst_bytes: u64,
    pub mapping_capacity_fallbacks: u64,
    pub mapping_failures: u64,
    pub retained_sst_index_bytes: u64,
    pub index_capacity_fallbacks: u64,
    pub index_allocation_failures: u64,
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
mod tests;
