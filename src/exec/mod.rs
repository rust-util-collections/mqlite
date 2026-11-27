//! Execute physical plans in the active transaction and lend one row at a time.

use crate::{
    Error, Result,
    plan::PhysicalPlan,
    txn::TxnView,
    types::{Params, RowRef},
};

pub(crate) fn execute(
    _plan: &PhysicalPlan,
    _params: Params<'_>,
    _txn: &mut TxnView,
) -> Result<u64> {
    Err(Error::not_implemented("statement execution"))
}

pub(crate) fn query(
    _plan: &PhysicalPlan,
    _params: Params<'_>,
    _txn: &mut TxnView,
) -> Result<Cursor> {
    Err(Error::not_implemented("query execution"))
}

/// Public Rows owns the cursor and supplies the transaction when stepping a
/// stream. A buffered RETURNING result can be stepped after its transaction ends.
pub(crate) struct Cursor;

impl Cursor {
    pub(crate) fn next(&mut self, _txn: Option<&mut TxnView>) -> Result<Option<RowRef<'_>>> {
        Err(Error::not_implemented("cursor advancement"))
    }
}

#[cfg(test)]
mod tests;
