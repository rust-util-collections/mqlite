//! Shared database handle and file lifecycle.

use std::{path::Path, sync::Arc};

use crate::{
    Result,
    session::Connection,
    storage::{DatabaseOptions, Store},
    txn::{Admission, Mode, TxnView},
};

/// The file and writer admission point shared by this database's connections.
#[derive(Clone, Debug)]
pub struct Database(Arc<DatabaseInner>);

#[derive(Debug)]
struct DatabaseInner {
    store: Store,
    admission: Admission,
}

impl Database {
    /// Create a new database at a path that does not already exist.
    pub fn create_new(path: &Path, options: DatabaseOptions) -> Result<Self> {
        Store::create_new(path, options).map(Self::from_store)
    }

    /// Open an existing mqldb file.
    pub fn open(path: &Path, options: DatabaseOptions) -> Result<Self> {
        Store::open(path, options).map(Self::from_store)
    }

    fn from_store(store: Store) -> Self {
        Self(Arc::new(DatabaseInner {
            store,
            admission: Admission::default(),
        }))
    }

    /// Register an independent SQL session on this database.
    pub fn connect(&self) -> Result<Connection> {
        Connection::open(self.clone())
    }

    /// Close the shared database once its sessions and transactions have drained.
    pub fn close(&self) -> Result<()> {
        self.0.store.close()
    }

    pub(crate) fn begin(&self, mode: Mode) -> Result<TxnView> {
        TxnView::begin(&self.0.store, &self.0.admission, mode)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn database_handles_can_be_shared_across_threads() {
        fn require_shared_handle<T: Clone + Send + Sync>() {}
        require_shared_handle::<Database>();
    }
}
