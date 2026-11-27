//! File lifecycle, physical table definitions and the private redb adapter.

mod layout;
mod redb_store;

pub(crate) use redb_store::{StorageTxn, Store};

/// Options shared by database creation and opening.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct DatabaseOptions {}

#[cfg(test)]
mod tests;
