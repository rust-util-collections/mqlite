//! Boundary for redb file and transaction handles.

use std::path::Path;

use super::{DatabaseOptions, layout};
use crate::{Error, Result};

#[derive(Debug)]
pub(crate) struct Store {
    _native: redb::Database,
}

enum OpenIntent {
    CreateNew,
    Existing,
}

impl Store {
    pub(crate) fn create_new(path: &Path, options: DatabaseOptions) -> Result<Self> {
        Self::open_file(path, options, OpenIntent::CreateNew, &layout::TABLES)
    }

    pub(crate) fn open(path: &Path, options: DatabaseOptions) -> Result<Self> {
        Self::open_file(path, options, OpenIntent::Existing, &layout::TABLES)
    }

    fn open_file(
        _path: &Path,
        _options: DatabaseOptions,
        intent: OpenIntent,
        _layout: &[layout::ByteTable],
    ) -> Result<Self> {
        let operation = match intent {
            OpenIntent::CreateNew => "storage.create_new",
            OpenIntent::Existing => "storage.open",
        };
        Err(Error::not_implemented(operation))
    }

    pub(crate) fn close(&self) -> Result<()> {
        Err(Error::not_implemented("storage.close"))
    }

    pub(crate) fn begin_read(&self) -> Result<StorageTxn> {
        Err(Error::not_implemented("storage.begin_read"))
    }

    pub(crate) fn begin_write(&self) -> Result<StorageTxn> {
        Err(Error::not_implemented("storage.begin_write"))
    }
}

/// Owned by the transaction layer until a single terminal operation consumes it.
#[derive(Debug)]
pub(crate) struct StorageTxn {
    _private: (),
}

impl StorageTxn {
    pub(crate) fn commit(self) -> Result<()> {
        Err(Error::not_implemented("storage.commit"))
    }

    pub(crate) fn rollback(self) -> Result<()> {
        Err(Error::not_implemented("storage.rollback"))
    }
}
