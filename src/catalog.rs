//! Name and object resolution against the calling transaction's catalog.

use crate::txn::TxnView;

/// A catalog lookup must use the same snapshot as the statement's data reads.
pub(crate) struct CatalogView<'txn> {
    _txn: &'txn TxnView,
}

impl<'txn> CatalogView<'txn> {
    pub(crate) fn new(txn: &'txn TxnView) -> Self {
        Self { _txn: txn }
    }
}

#[cfg(test)]
mod tests;
