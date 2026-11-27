use super::*;

// Compile-time contract. Every catalog view can be constructed from a borrow
// of the active transaction, without opening a separate storage handle.
const _: for<'txn> fn(&'txn TxnView) -> CatalogView<'txn> = |txn| CatalogView::new(txn);
