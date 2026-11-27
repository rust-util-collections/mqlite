//! Per-database writer admission. M0 supplies FIFO, cancellation and deadlines.

use crate::{Error, Result};

#[derive(Debug, Default)]
pub(crate) struct Admission {
    _private: (),
}

#[derive(Debug)]
pub(super) struct WritePermit {
    _private: (),
}

impl Admission {
    pub(super) fn acquire(&self) -> Result<WritePermit> {
        Err(Error::not_implemented("txn.acquire_writer"))
    }
}
