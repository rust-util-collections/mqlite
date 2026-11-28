//! Shared database handle and file lifecycle.

use std::{path::Path, sync::Arc};

use crate::{
    BackupError, ErrorKind, IntegrityReport, Result,
    session::Connection,
    storage::{DatabaseOptions, Store},
    txn::{
        Admission, CancellationToken, ConnectionPermit, DatabaseStats, Mode, TxnView, WriteWait,
    },
};

/// The file and writer admission point shared by this database's connections.
#[derive(Clone, Debug)]
pub struct Database(Arc<DatabaseInner>);

#[derive(Debug)]
struct DatabaseInner {
    store: Store,
    admission: Admission,
    options: DatabaseOptions,
}

impl Database {
    pub(crate) fn storage_path(&self) -> &Path {
        self.0.store.path()
    }

    /// Create a new database at a path that does not already exist.
    pub fn create_new(path: &Path, options: DatabaseOptions) -> Result<Self> {
        let store = Store::create_new(path, &options)?;
        Ok(Self::from_store(store, options))
    }

    /// Open an existing mqlite file.
    pub fn open(path: &Path, options: DatabaseOptions) -> Result<Self> {
        let store = Store::open(path, &options)?;
        #[cfg(feature = "mmdb-prototype")]
        let verify_logical =
            options.backend == crate::Backend::MmdbPrototype && options.check_integrity_on_open;
        let database = Self::from_store(store, options);
        #[cfg(feature = "mmdb-prototype")]
        if verify_logical {
            database.check_integrity()?;
        }
        Ok(database)
    }

    pub(crate) fn from_store(store: Store, options: DatabaseOptions) -> Self {
        Self(Arc::new(DatabaseInner {
            store,
            admission: Admission::default(),
            options,
        }))
    }

    /// Register an independent SQL session on this database.
    pub fn connect(&self) -> Result<Connection> {
        Connection::open(self.clone())
    }

    /// Close the shared database after all its sessions and transactions have drained.
    pub fn close(&self) -> Result<()> {
        self.0.admission.start_close()?;
        let result = self.0.store.close();
        self.0.admission.finish_close();
        result
    }

    /// Take a snapshot of lifecycle and contention metrics.
    pub fn stats(&self) -> DatabaseStats {
        self.0.admission.stats()
    }

    /// Inspect native cache and background-maintenance gauges for this handle.
    pub fn storage_stats(&self) -> Result<crate::StorageStats> {
        self.0.store.storage_stats()
    }

    /// Verify logical catalog, row, primary key, secondary index and constraint consistency.
    pub fn check_integrity(&self) -> Result<IntegrityReport> {
        let mut tx = self.begin(Mode::ReadOnly, WriteWait::NoWait, None, None)?;
        match crate::exec::verify(&tx) {
            Ok(report) => {
                tx.commit()?;
                Ok(report)
            }
            Err(error) => {
                let error = tx.fail(error);
                Err(error.after_rollback(tx.rollback()))
            }
        }
    }

    /// Return the current database file size in bytes.
    pub fn file_size(&self) -> Result<u64> {
        self.0.store.file_size()
    }

    /// Publish a cold, verified file copy. Active connections cause InUse.
    pub fn backup(&self, destination: &Path) -> std::result::Result<(), BackupError> {
        self.backup_with_wait(destination, WriteWait::NoWait)
    }

    /// Stop admission and wait for the source's connections to drain before copying.
    pub fn backup_with_wait(
        &self,
        destination: &Path,
        wait: WriteWait,
    ) -> std::result::Result<(), BackupError> {
        let permit = self.0.admission.maintenance(wait).map_err(|error| {
            let available = self.0.store.is_open()
                && !matches!(error.kind(), ErrorKind::Closed | ErrorKind::Storage);
            BackupError::before_close(error, available)
        })?;
        let result =
            self.0
                .store
                .cold_copy(&self.0.options, |source| match self.0.options.backend {
                    crate::Backend::Redb => {
                        crate::storage::backup::backup_file(source, destination)
                    }
                    #[cfg(feature = "mmdb-prototype")]
                    crate::Backend::MmdbPrototype => {
                        crate::storage::backup::backup_directory(source, destination)
                    }
                });
        permit.resume(self.0.store.is_open());
        result.finish()
    }

    /// Verify a cold backup on a work copy and publish it to a fresh path.
    pub fn restore(backup: &Path, target: &Path, options: DatabaseOptions) -> Result<Self> {
        let backup_path = backup.canonicalize().map_err(crate::Error::io)?;
        let target_parent = crate::storage::backup::parent(target)
            .canonicalize()
            .map_err(crate::Error::io)?;
        if target_parent.starts_with(backup_path) {
            return Err(crate::Error::new(
                ErrorKind::InvalidArgument,
                "restore target is inside the backup",
            ));
        }
        let mut verification_options = options.clone();
        verification_options.check_integrity_on_open = true;
        match options.backend {
            crate::Backend::Redb => {
                let file = crate::storage::backup::restore_file(backup, target)?;
                let work = Self::open(file.path(), verification_options)?;
                work.check_integrity()?;
                work.close()?;
                let published = crate::storage::backup::publish_restored(file, target)?;
                Self::open(&published, options)
            }
            #[cfg(feature = "mmdb-prototype")]
            crate::Backend::MmdbPrototype => {
                let directory = crate::storage::backup::restore_directory(backup, target)?;
                let work = Self::open(directory.path(), verification_options)?;
                work.check_integrity()?;
                work.close()?;
                crate::storage::backup::publish_restored_directory(directory, target)?;
                Self::open(target, options)
            }
        }
    }

    /// Drain native checkpoint work after active connections have been released.
    pub fn checkpoint(&self) -> Result<()> {
        let permit = self.0.admission.maintenance(WriteWait::NoWait)?;
        let result = self.0.store.checkpoint();
        permit.resume(result.is_ok());
        result
    }

    /// Compact the native file after the last connection has been released.
    pub fn compact(&self) -> Result<bool> {
        let permit = self.0.admission.maintenance(WriteWait::NoWait)?;
        let result = self.0.store.compact();
        permit.resume(result.is_ok());
        result
    }

    pub(crate) fn register(&self) -> Result<ConnectionPermit> {
        self.0.admission.register_connection()
    }

    pub(crate) fn default_wait(&self) -> WriteWait {
        self.0.options.write_wait
    }

    pub(crate) fn begin(
        &self,
        mode: Mode,
        wait: WriteWait,
        cancellation: Option<&CancellationToken>,
        connection: Option<&ConnectionPermit>,
    ) -> Result<TxnView> {
        TxnView::begin(
            &self.0.store,
            &self.0.admission,
            mode,
            wait,
            cancellation,
            (
                self.0.options.statement_memory_limit,
                self.0.options.undo_memory_limit,
            ),
            connection,
        )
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
