//! SQL transaction ownership, write admission and savepoint state.

mod admission;
mod savepoint;

pub(crate) use admission::Admission;

use crate::Result;
use crate::storage::{StorageTxn, Store};
use admission::WritePermit;
use savepoint::Savepoints;

/// Access mode requested at the start of a SQL transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    ReadOnly,
    ReadWrite,
}

#[derive(Debug)]
pub(crate) struct TxnView {
    native: StorageTxn,
    // The permit outlives the native transaction, including during Drop.
    _permit: Option<WritePermit>,
    _savepoints: Savepoints,
}

impl TxnView {
    pub(crate) fn begin(store: &Store, admission: &Admission, mode: Mode) -> Result<Self> {
        let (native, permit) = match mode {
            Mode::ReadOnly => (store.begin_read()?, None),
            Mode::ReadWrite => {
                let permit = admission.acquire()?;
                (store.begin_write()?, Some(permit))
            }
        };
        Ok(Self {
            native,
            _permit: permit,
            _savepoints: Savepoints::default(),
        })
    }

    pub(crate) fn commit(self) -> Result<()> {
        self.native.commit()
    }

    pub(crate) fn rollback(self) -> Result<()> {
        self.native.rollback()
    }
}

#[cfg(test)]
mod tests;
