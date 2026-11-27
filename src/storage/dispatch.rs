//! A concrete adapter boundary shared by the production engine and the MMDB study.

use std::{ops::Bound, path::Path};

use super::{Backend, DatabaseOptions, PhysicalTable, backup, redb_store};
use crate::{Error, ErrorKind, Result};

#[derive(Debug)]
pub(crate) enum Store {
    Redb(redb_store::Store),
    #[cfg(feature = "mmdb-prototype")]
    Mmdb(super::mmdb_store::Store),
}

impl Store {
    pub(crate) fn path(&self) -> &Path {
        match self {
            Self::Redb(store) => store.path(),
            #[cfg(feature = "mmdb-prototype")]
            Self::Mmdb(store) => store.path(),
        }
    }

    pub(crate) fn create_new(path: &Path, options: &DatabaseOptions) -> Result<Self> {
        match options.backend {
            Backend::Redb => redb_store::Store::create_new(path, options).map(Self::Redb),
            #[cfg(feature = "mmdb-prototype")]
            Backend::MmdbPrototype => {
                super::mmdb_store::Store::create_new(path, options).map(Self::Mmdb)
            }
        }
    }

    pub(crate) fn open(path: &Path, options: &DatabaseOptions) -> Result<Self> {
        match options.backend {
            Backend::Redb => redb_store::Store::open(path, options).map(Self::Redb),
            #[cfg(feature = "mmdb-prototype")]
            Backend::MmdbPrototype => super::mmdb_store::Store::open(path, options).map(Self::Mmdb),
        }
    }

    #[cfg(test)]
    pub(crate) fn create_test_backend(
        path: &Path,
        backend: impl redb::StorageBackend,
        options: &DatabaseOptions,
    ) -> Result<Self> {
        redb_store::Store::create_test_backend(path, backend, options).map(Self::Redb)
    }

    pub(crate) fn optimistic_writes(&self) -> bool {
        match self {
            Self::Redb(_) => false,
            #[cfg(feature = "mmdb-prototype")]
            Self::Mmdb(_) => true,
        }
    }

    pub(crate) fn is_open(&self) -> bool {
        match self {
            Self::Redb(store) => store.is_open(),
            #[cfg(feature = "mmdb-prototype")]
            Self::Mmdb(store) => store.is_open(),
        }
    }

    pub(crate) fn close(&self) -> Result<()> {
        match self {
            Self::Redb(store) => store.close(),
            #[cfg(feature = "mmdb-prototype")]
            Self::Mmdb(store) => store.close(),
        }
    }

    pub(crate) fn file_size(&self) -> Result<u64> {
        match self {
            Self::Redb(store) => store.file_size(),
            #[cfg(feature = "mmdb-prototype")]
            Self::Mmdb(store) => store.file_size(),
        }
    }

    pub(crate) fn storage_stats(&self) -> Result<crate::StorageStats> {
        match self {
            Self::Redb(store) => store.storage_stats(),
            #[cfg(feature = "mmdb-prototype")]
            Self::Mmdb(store) => store.storage_stats(),
        }
    }

    pub(crate) fn checkpoint(&self) -> Result<()> {
        match self {
            Self::Redb(_) => Ok(()), // Immediate commits have no WAL backlog to flush.
            #[cfg(feature = "mmdb-prototype")]
            Self::Mmdb(store) => store.checkpoint(),
        }
    }

    pub(crate) fn compact(&self) -> Result<bool> {
        match self {
            Self::Redb(store) => store.compact(),
            #[cfg(feature = "mmdb-prototype")]
            Self::Mmdb(store) => store.compact(),
        }
    }

    pub(crate) fn cold_copy(
        &self,
        options: &DatabaseOptions,
        copy: impl FnOnce(&Path) -> (backup::Publication, Result<()>),
    ) -> backup::ColdResult {
        match self {
            Self::Redb(store) => store.cold_copy(options, copy),
            #[cfg(feature = "mmdb-prototype")]
            Self::Mmdb(store) => store.cold_copy(options, copy),
        }
    }

    pub(crate) fn begin_read(&self) -> Result<StorageTxn> {
        match self {
            Self::Redb(store) => store.begin_read().map(StorageTxn::Redb),
            #[cfg(feature = "mmdb-prototype")]
            Self::Mmdb(store) => store.begin_read().map(StorageTxn::Mmdb),
        }
    }

    pub(crate) fn begin_write(&self) -> Result<StorageTxn> {
        match self {
            Self::Redb(store) => store.begin_write().map(StorageTxn::Redb),
            #[cfg(feature = "mmdb-prototype")]
            Self::Mmdb(store) => store.begin_write().map(StorageTxn::Mmdb),
        }
    }
}

/// A pinned value from an immutable native read snapshot.
pub(crate) enum StorageBytes {
    Redb(redb::OwnedAccessGuard<&'static [u8]>),
    #[cfg(feature = "mmdb-prototype")]
    Mmdb(super::mmdb_store::PinnedBytes),
}

impl StorageBytes {
    pub(crate) fn as_slice(&self) -> &[u8] {
        match self {
            Self::Redb(value) => value.value(),
            #[cfg(feature = "mmdb-prototype")]
            Self::Mmdb(value) => value.as_slice(),
        }
    }
}

#[derive(Debug)]
pub(crate) enum StorageTxn {
    Redb(redb_store::StorageTxn),
    #[cfg(feature = "mmdb-prototype")]
    Mmdb(super::mmdb_store::StorageTxn),
}

impl StorageTxn {
    pub(crate) fn schema_hint(&self) -> Result<Option<u64>> {
        match self {
            Self::Redb(_) => Ok(None),
            #[cfg(feature = "mmdb-prototype")]
            Self::Mmdb(txn) => Ok(Some(txn.schema_version()?)),
        }
    }

    pub(crate) fn read_pinned(
        &self,
        table: PhysicalTable,
        key: &[u8],
    ) -> Result<Option<StorageBytes>> {
        match self {
            Self::Redb(redb_store::StorageTxn::Read(snapshot)) => snapshot
                .get_pinned(table, key)
                .map(|value| value.map(StorageBytes::Redb)),
            #[cfg(feature = "mmdb-prototype")]
            Self::Mmdb(super::mmdb_store::StorageTxn::Read(snapshot)) => snapshot
                .get_pinned(table, key)
                .map(|value| value.map(StorageBytes::Mmdb)),
            _ => Err(Error::new(
                ErrorKind::InvalidState,
                "borrowed row requires a native read snapshot",
            )),
        }
    }

    pub(crate) fn mark_faulted(&self) {
        match self {
            Self::Redb(_) => {}
            #[cfg(feature = "mmdb-prototype")]
            Self::Mmdb(txn) => txn.mark_faulted(),
        }
    }

    pub(crate) fn commit(self) -> Result<()> {
        match self {
            Self::Redb(txn) => txn.commit(),
            #[cfg(feature = "mmdb-prototype")]
            Self::Mmdb(txn) => txn.commit(),
        }
    }

    pub(crate) fn rollback(self) -> Result<()> {
        match self {
            Self::Redb(txn) => txn.rollback(),
            #[cfg(feature = "mmdb-prototype")]
            Self::Mmdb(txn) => txn.rollback(),
        }
    }

    pub(crate) fn with_value<T>(
        &self,
        table: PhysicalTable,
        key: &[u8],
        read: impl FnOnce(Option<&[u8]>) -> Result<T>,
    ) -> Result<T> {
        match self {
            Self::Redb(txn) => txn.with_value(table, key, read),
            #[cfg(feature = "mmdb-prototype")]
            Self::Mmdb(txn) => txn.with_value(table, key, read),
        }
    }

    pub(crate) fn put(&self, table: PhysicalTable, key: &[u8], value: &[u8]) -> Result<()> {
        match self {
            Self::Redb(txn) => txn.put(table, key, value),
            #[cfg(feature = "mmdb-prototype")]
            Self::Mmdb(txn) => txn.put(table, key, value),
        }
    }

    pub(crate) fn delete(&self, table: PhysicalTable, key: &[u8]) -> Result<()> {
        match self {
            Self::Redb(txn) => txn.delete(table, key),
            #[cfg(feature = "mmdb-prototype")]
            Self::Mmdb(txn) => txn.delete(table, key),
        }
    }

    pub(crate) fn visit(
        &self,
        table: PhysicalTable,
        bounds: (Bound<&[u8]>, Bound<&[u8]>),
        reverse: bool,
        visit: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        match self {
            Self::Redb(txn) => txn.visit(table, bounds, reverse, visit),
            #[cfg(feature = "mmdb-prototype")]
            Self::Mmdb(txn) => txn.visit(table, bounds, reverse, visit),
        }
    }

    /// Visit no more than count ordered physical entries. Only the candidate
    /// may memoize this exact prefix, and only on an immutable read root.
    pub(crate) fn visit_bounded(
        &self,
        table: PhysicalTable,
        bounds: (Bound<&[u8]>, Bound<&[u8]>),
        reverse: bool,
        count: usize,
        mut visit: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        match self {
            #[cfg(feature = "mmdb-prototype")]
            Self::Mmdb(txn) => txn.visit_bounded(table, bounds, reverse, count, visit),
            Self::Redb(txn) => {
                let mut remaining = count;
                if remaining == 0 {
                    return Ok(());
                }
                txn.visit(table, bounds, reverse, |key, value| {
                    remaining -= 1;
                    Ok(visit(key, value)? && remaining != 0)
                })
            }
        }
    }
}

#[allow(clippy::large_enum_variant)]
pub(crate) enum RangeCursor {
    Redb(redb_store::RangeCursor),
    #[cfg(feature = "mmdb-prototype")]
    Mmdb(super::mmdb_store::RangeCursor),
}

impl RangeCursor {
    pub(crate) fn new(
        txn: &StorageTxn,
        table: PhysicalTable,
        lower: Vec<u8>,
        upper: Option<Vec<u8>>,
        reverse: bool,
    ) -> Result<Self> {
        match txn {
            StorageTxn::Redb(txn) => {
                redb_store::RangeCursor::new(txn, table, lower, upper, reverse).map(Self::Redb)
            }
            #[cfg(feature = "mmdb-prototype")]
            StorageTxn::Mmdb(txn) => {
                super::mmdb_store::RangeCursor::new(txn, table, lower, upper, reverse)
                    .map(Self::Mmdb)
            }
        }
    }

    pub(crate) fn next<T>(
        &mut self,
        txn: &StorageTxn,
        budget: usize,
        read: impl FnOnce(&[u8], &[u8]) -> Result<T>,
    ) -> Result<Option<T>> {
        match (self, txn) {
            (Self::Redb(range), StorageTxn::Redb(txn)) => range.next(txn, budget, read),
            #[cfg(feature = "mmdb-prototype")]
            (Self::Mmdb(range), StorageTxn::Mmdb(txn)) => range.next(txn, budget, read),
            #[cfg(feature = "mmdb-prototype")]
            _ => Err(Error::new(
                ErrorKind::InvalidState,
                "cursor belongs to another backend",
            )),
        }
    }
}
