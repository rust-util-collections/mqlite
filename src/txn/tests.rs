use super::{Admission, Mode, TxnView};
use crate::storage::Store;
use crate::{ErrorKind, Result};

#[test]
fn unfinished_admission_cannot_grant_a_writer() {
    let admission = Admission::default();
    assert_eq!(
        admission.acquire().unwrap_err().kind(),
        ErrorKind::NotImplemented
    );
}

#[test]
fn terminal_operations_consume_the_view_returned_by_begin() {
    let _: fn(&Store, &Admission, Mode) -> Result<TxnView> = TxnView::begin;
    let _: fn(TxnView) -> Result<()> = TxnView::commit;
    let _: fn(TxnView) -> Result<()> = TxnView::rollback;
}
