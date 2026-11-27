//! File lifecycle, physical table definitions and the private redb adapter.

pub(crate) mod backup;
pub(crate) mod codec;
mod layout;
mod redb_store;

pub(crate) use layout::{CATALOG_VERSION, NEXT_OBJECT_ID, PhysicalTable};
pub(crate) use redb_store::{RangeCursor, StorageTxn, Store};

/// Memory and connection defaults for a database.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct DatabaseOptions {
    /// Cache capacity requested from redb; not a process RSS limit.
    pub cache_size: usize,
    /// Verify native checksums and allocator state while opening an existing file.
    pub check_integrity_on_open: bool,
    /// Maximum owned working data per statement.
    pub statement_memory_limit: usize,
    /// Maximum before-image data per transaction.
    pub undo_memory_limit: usize,
    /// Writer admission policy for new connections.
    pub write_wait: crate::WriteWait,
}

impl Default for DatabaseOptions {
    fn default() -> Self {
        Self {
            cache_size: 16 * 1024 * 1024,
            check_integrity_on_open: false,
            statement_memory_limit: 32 * 1024 * 1024,
            undo_memory_limit: 32 * 1024 * 1024,
            write_wait: crate::WriteWait::Wait,
        }
    }
}

#[cfg(test)]
mod tests;
