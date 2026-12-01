//! SQL transaction ownership, writer admission and savepoints.

mod admission;
mod savepoint;

pub(crate) use admission::{Admission, ConnectionPermit};
pub use admission::{CancellationToken, DatabaseStats, DurationHistogram, WriteWait};

use std::{ops::Bound, time::Instant};

use crate::storage::{PhysicalTable, StorageTxn, Store};
use crate::{Error, ErrorKind, Result};
use admission::Permit;
use savepoint::Savepoints;

/// Access mode requested at the start of a SQL transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    ReadOnly,
    ReadWrite,
}

#[derive(Debug)]
pub(crate) struct TxnView {
    // Drop the native transaction before returning its writer permit.
    native: Option<StorageTxn>,
    permit: Option<Permit>,
    mode: Mode,
    failed: bool,
    catalog_generation: Option<u64>,
    savepoints: Savepoints,
    statement_limit: usize,
    undo_limit: usize,
    #[cfg(test)]
    undo_replay_fail_after: Option<usize>,
}

impl TxnView {
    pub(crate) fn begin(
        store: &Store,
        admission: &Admission,
        mode: Mode,
        wait: WriteWait,
        cancellation: Option<&CancellationToken>,
        limits: (usize, usize),
        connection: Option<&ConnectionPermit>,
    ) -> Result<Self> {
        let (statement_limit, undo_limit) = limits;
        let mut permit = match (mode, connection) {
            (Mode::ReadOnly, Some(connection)) => admission.read_connection(connection)?,
            (Mode::ReadOnly, None) => admission.read()?,
            (Mode::ReadWrite, Some(connection)) => {
                admission.write_connection(connection, wait, cancellation)?
            }
            (Mode::ReadWrite, None) => admission.write(wait, cancellation)?,
        };
        let native = match mode {
            Mode::ReadOnly => store.begin_read(),
            Mode::ReadWrite => store.begin_write(),
        };
        let native = native.inspect_err(|error| admission.report_error(error))?;
        permit.started();
        let catalog_generation = Some(native.schema_version());
        Ok(Self {
            native: Some(native),
            permit: Some(permit),
            mode,
            failed: false,
            catalog_generation,
            savepoints: Savepoints::default(),
            statement_limit,
            undo_limit,
            #[cfg(test)]
            undo_replay_fail_after: None,
        })
    }

    pub(crate) fn catalog_changed(&mut self) {
        self.catalog_generation = None;
    }

    pub(crate) fn mark_ddl(&mut self) {
        if let Some(permit) = &mut self.permit {
            permit.mark_ddl();
        }
    }

    pub(crate) fn cacheable_catalog_version(&self) -> Option<u64> {
        self.catalog_generation
    }

    pub(crate) fn catalog_cache(&self) -> Option<&crate::catalog::CatalogCache> {
        self.catalog_generation?;
        self.native.as_ref().map(StorageTxn::catalog_cache)
    }

    pub(crate) fn is_read_only(&self) -> bool {
        self.mode == Mode::ReadOnly
    }

    pub(crate) fn check_active(&self) -> Result<()> {
        if self.failed {
            Err(Error::new(
                ErrorKind::FailedTransaction,
                "transaction is failed; roll back before continuing",
            ))
        } else {
            Ok(())
        }
    }

    pub(crate) fn check_write(&self) -> Result<()> {
        self.check_active()?;
        if self.mode != Mode::ReadWrite {
            return Err(Error::new(
                ErrorKind::ReadOnly,
                "write in read-only transaction",
            ));
        }
        Ok(())
    }

    pub(crate) fn fail(&mut self, error: Error) -> Error {
        self.failed = true;
        if error.requires_reopen() {
            if let Some(native) = &self.native {
                native.mark_faulted();
            }
            if let Some(permit) = &self.permit {
                permit.admission().report_error(&error);
            }
            let abort = self.finish(false);
            return error.after_rollback(abort);
        }
        error
    }

    pub(crate) fn commit(mut self) -> Result<()> {
        if self.failed {
            self.finish(false)?;
            return Err(Error::new(
                ErrorKind::RolledBack,
                "failed transaction rolled back",
            ));
        }
        if self.mode == Mode::ReadWrite
            && let Some(permit) = &self.permit
            && let Err(error) = permit.admission().check_commit_allowed()
        {
            let result = self.finish(false);
            return Err(error.after_rollback(result));
        }
        self.finish(true)
    }

    pub(crate) fn rollback(mut self) -> Result<()> {
        self.finish(false)
    }

    fn finish(&mut self, commit: bool) -> Result<()> {
        let Some(native) = self.native.take() else {
            return Ok(());
        };
        if self.mode == Mode::ReadOnly {
            let result = if commit {
                native.commit()
            } else {
                native.rollback()
            };
            if let (Err(error), Some(permit)) = (&result, &self.permit) {
                permit.admission().report_error(error);
            }
            self.permit.take();
            return result;
        }
        let commit_started = commit.then(Instant::now);
        let result = if commit {
            native.commit()
        } else {
            native.rollback()
        };
        if let (Err(error), Some(permit)) = (&result, &self.permit) {
            permit.admission().report_error(error);
        }
        if let Some(mut permit) = self.permit.take() {
            permit.finish_and_release_write(&result, commit_started);
        }
        result
    }

    pub(crate) fn native(&self) -> Result<&StorageTxn> {
        self.native
            .as_ref()
            .ok_or_else(|| Error::new(ErrorKind::FailedTransaction, "transaction has been aborted"))
    }

    pub(crate) fn exists(&self, table: PhysicalTable, key: &[u8]) -> Result<bool> {
        self.native()?.exists(table, key)
    }

    pub(crate) fn with_value<T>(
        &self,
        table: PhysicalTable,
        key: &[u8],
        read: impl FnOnce(Option<&[u8]>) -> Result<T>,
    ) -> Result<T> {
        self.native()?.with_value(table, key, read)
    }

    #[cfg(test)]
    pub(crate) fn get(&self, table: PhysicalTable, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.with_value(table, key, |value| Ok(value.map(Vec::from)))
    }

    pub(crate) fn put(&mut self, table: PhysicalTable, key: &[u8], value: &[u8]) -> Result<()> {
        self.check_write()?;
        self.native()?.validate_edit(key, Some(value))?;
        self.before_image(table, key)?;
        if table == PhysicalTable::Catalog {
            self.catalog_changed();
        }
        self.native()?.put(table, key, value)
    }

    pub(crate) fn delete(&mut self, table: PhysicalTable, key: &[u8]) -> Result<()> {
        self.check_write()?;
        self.native()?.validate_edit(key, None)?;
        self.before_image(table, key)?;
        if table == PhysicalTable::Catalog {
            self.catalog_changed();
        }
        self.native()?.delete(table, key)
    }

    fn before_image(&mut self, table: PhysicalTable, key: &[u8]) -> Result<()> {
        if !self.savepoints.needs_image(table, key) {
            return Ok(());
        }
        let native = self.native.as_ref().ok_or_else(|| {
            Error::new(ErrorKind::FailedTransaction, "transaction has been aborted")
        })?;
        let savepoints = &mut self.savepoints;
        let budget = self.undo_limit;
        native.with_overlay_value(table, key, |prior| {
            savepoints.record(table, key, prior, budget)
        })
    }

    pub(crate) fn savepoint(&mut self, name: &str) -> Result<()> {
        self.check_active()?;
        self.savepoints.push(name, self.undo_limit)
    }

    pub(crate) fn release(&mut self, name: &str) -> Result<()> {
        self.check_active()?;
        let pos = self.savepoints.position(name)?;
        if let Err(error) = self.savepoints.release(pos) {
            return Err(self.abandon(error));
        }
        Ok(())
    }

    pub(crate) fn rollback_to(&mut self, name: &str) -> Result<()> {
        self.native()?;
        let pos = self.savepoints.position(name)?;
        while let Some(images) = self.savepoints.pop_undo_frame(pos) {
            for image in images.into_iter().rev() {
                #[cfg(test)]
                if let Some(remaining) = &mut self.undo_replay_fail_after {
                    if *remaining == 0 {
                        let error = Error::new(ErrorKind::Storage, "injected undo replay failure");
                        return Err(self.abandon(error));
                    }
                    *remaining -= 1;
                }
                let native = self.native()?;
                if let Err(error) = native.restore_overlay(image.table, &image.key, image.prior) {
                    return Err(self.abandon(error));
                }
            }
        }
        self.catalog_changed();
        self.failed = false;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn inject_undo_replay_failure_after(&mut self, successful_edits: usize) {
        self.undo_replay_fail_after = Some(successful_edits);
    }

    fn abandon(&mut self, error: Error) -> Error {
        self.failed = true;
        if error.requires_reopen()
            && let Some(native) = &self.native
        {
            native.mark_faulted();
        }
        if let Some(permit) = &self.permit {
            permit.admission().report_error(&error);
        }
        error.after_rollback(self.finish(false))
    }

    pub(crate) fn is_failed(&self) -> bool {
        self.failed
    }

    pub(crate) fn visit(
        &self,
        table: PhysicalTable,
        bounds: (Bound<&[u8]>, Bound<&[u8]>),
        reverse: bool,
        visit: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        self.native()?.visit(table, bounds, reverse, visit)
    }

    pub(crate) fn has_unclaimed_space(&self) -> Result<bool> {
        self.native()?.has_unclaimed_space()
    }

    pub(crate) fn statement_limit(&self) -> usize {
        self.statement_limit
    }
}

impl Drop for TxnView {
    fn drop(&mut self) {
        // Native abort errors must close admission before waking another writer.
        let _ = self.finish(false);
    }
}

#[cfg(test)]
mod tests;
