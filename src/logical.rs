//! Versioned, engine-independent logical export and verified offline import.

use std::{
    collections::HashMap,
    fs::{self, File},
    io::{BufReader, BufWriter, Read, Write},
    ops::Bound,
    path::Path,
    sync::Arc,
};

use sha2::{Digest, Sha256};

use crate::catalog::{self, Table};
use crate::storage::{
    CATALOG_VERSION, LOGICAL_FORMAT_VERSION, NEXT_OBJECT_ID, PhysicalTable, backup,
};
use crate::txn::TxnView;
use crate::{Database, DatabaseOptions, Error, ErrorKind, Mode, Result, WriteWait};

const MAGIC: &[u8] = b"mqlite-logical-v1";
const DESCRIPTOR_LIMIT: usize = 1024 * 1024;
const ROW: u8 = 1;
const END: u8 = 0;

/// The checked contents of a durably published logical export.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogicalExportReport {
    pub tables: u64,
    pub rows: u64,
    /// SHA-256 of the complete versioned stream, excluding its digest trailer.
    pub sha256: String,
}

fn limit(message: &str) -> Error {
    Error::new(ErrorKind::ResourceLimit, message)
}

fn meta_number(txn: &TxnView, key: &[u8]) -> Result<u64> {
    txn.with_value(PhysicalTable::Meta, key, |value| {
        let number = value
            .and_then(|bytes| bytes.try_into().ok())
            .ok_or_else(|| Error::corrupt("invalid logical metadata number"))?;
        Ok(u64::from_be_bytes(number))
    })
}

struct Encoder<W> {
    output: W,
    digest: Sha256,
}

impl<W: Write> Encoder<W> {
    fn new(output: W) -> Self {
        Self {
            output,
            digest: Sha256::new(),
        }
    }
    fn bytes(&mut self, bytes: &[u8]) -> Result<()> {
        self.output.write_all(bytes).map_err(Error::io)?;
        self.digest.update(bytes);
        Ok(())
    }
    fn number(&mut self, number: u64) -> Result<()> {
        self.bytes(&number.to_be_bytes())
    }
    fn blob(&mut self, bytes: &[u8]) -> Result<()> {
        let len = u32::try_from(bytes.len())
            .map_err(|_| limit("logical record exceeds the format length limit"))?;
        self.bytes(&len.to_be_bytes())?;
        self.bytes(bytes)
    }
    fn finish(mut self) -> Result<String> {
        let digest = self.digest.finalize();
        self.output.write_all(&digest).map_err(Error::io)?;
        self.output.flush().map_err(Error::io)?;
        Ok(hex::encode(digest))
    }
}

struct Decoder<R> {
    input: R,
    digest: Sha256,
}

impl<R: Read> Decoder<R> {
    fn new(input: R) -> Self {
        Self {
            input,
            digest: Sha256::new(),
        }
    }
    fn bytes(&mut self, output: &mut [u8]) -> Result<()> {
        read_exact(&mut self.input, output)?;
        self.digest.update(&*output);
        Ok(())
    }
    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut bytes = [0; N];
        self.bytes(&mut bytes)?;
        Ok(bytes)
    }
    fn number(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(self.array()?))
    }
    fn blob(&mut self, budget: usize) -> Result<Vec<u8>> {
        let len = u32::from_be_bytes(self.array()?) as usize;
        if len > budget {
            return Err(limit("logical record exceeds the import budget"));
        }
        let mut bytes = vec![0; len];
        self.bytes(&mut bytes)?;
        Ok(bytes)
    }
    fn finish(mut self) -> Result<()> {
        let mut trailer = [0u8; 32];
        read_exact(&mut self.input, &mut trailer)?;
        if self.digest.finalize().as_slice() != trailer {
            return Err(Error::corrupt("logical export checksum mismatch"));
        }
        let mut extra = [0];
        if self.input.read(&mut extra).map_err(Error::io)? != 0 {
            return Err(Error::corrupt(
                "trailing data after logical export checksum",
            ));
        }
        Ok(())
    }
}

fn read_exact(input: &mut impl Read, output: &mut [u8]) -> Result<()> {
    input.read_exact(output).map_err(|error| {
        if error.kind() == std::io::ErrorKind::UnexpectedEof {
            Error::corrupt("truncated logical export")
        } else {
            Error::io(error)
        }
    })
}

impl Database {
    /// Export one verified committed snapshot to a fresh local file.
    ///
    /// The export is independent of the storage engine's physical page format.
    /// Concurrent writers may continue; callers migrating authority must stop
    /// application writes before export and keep them stopped until the switch.
    pub fn export_logical(&self, target: &Path) -> Result<LogicalExportReport> {
        let native = self.storage_path();
        if native.is_dir()
            && backup::parent(target)
                .canonicalize()
                .map_err(Error::io)?
                .starts_with(native.canonicalize().map_err(Error::io)?)
        {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "logical export target is inside the source database",
            ));
        }
        match fs::symlink_metadata(target) {
            Ok(_) => {
                return Err(Error::new(
                    ErrorKind::AlreadyExists,
                    "logical export target exists",
                ));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(Error::io(error)),
        }
        let mut temp =
            tempfile::NamedTempFile::new_in(backup::parent(target)).map_err(Error::io)?;
        let mut tx = self.begin(Mode::ReadOnly, WriteWait::NoWait, None, None)?;
        // Validate indexes and constraints against exactly the exported snapshot.
        let integrity = crate::exec::verify(&tx).map_err(|error| tx.fail(error))?;
        let mut encoder = Encoder::new(BufWriter::new(temp.as_file_mut()));
        encoder.bytes(MAGIC)?;
        encoder.bytes(&LOGICAL_FORMAT_VERSION.to_be_bytes())?;
        let next_id = meta_number(&tx, NEXT_OBJECT_ID).map_err(|error| tx.fail(error))?;
        if next_id == 0 {
            return Err(tx.fail(Error::corrupt("invalid object allocator")));
        }
        encoder.number(next_id)?;
        let version = meta_number(&tx, CATALOG_VERSION).map_err(|error| tx.fail(error))?;
        encoder.number(version)?;
        let tables = catalog::verified_tables(&tx).map_err(|error| tx.fail(error))?;
        encoder.number(tables.len() as u64)?;
        for table in &tables {
            let descriptor = postcard::to_allocvec(table.as_ref())
                .map_err(|error| Error::caused_by(ErrorKind::Storage, error))?;
            encoder.blob(&descriptor)?;
        }
        let mut rows = 0u64;
        let mut export_error = false;
        let result = tx.visit(
            PhysicalTable::Rows,
            (Bound::Unbounded, Bound::Unbounded),
            false,
            |key, value| {
                if let Err(error) = encoder
                    .bytes(&[ROW])
                    .and_then(|_| encoder.blob(key))
                    .and_then(|_| encoder.blob(value))
                {
                    export_error = true;
                    return Err(error);
                }
                rows = rows
                    .checked_add(1)
                    .ok_or_else(|| limit("logical row count overflow"))?;
                Ok(true)
            },
        );
        if let Err(error) = result {
            // Failure of the export destination is not a database fault.
            return Err(if export_error { error } else { tx.fail(error) });
        }
        if integrity.tables != tables.len() as u64 || integrity.rows != rows {
            return Err(tx.fail(Error::corrupt("logical export verification count mismatch")));
        }
        encoder.bytes(&[END])?;
        encoder.number(rows)?;
        let sha256 = encoder.finish()?;
        tx.commit()?;
        temp.as_file().sync_all().map_err(Error::io)?;
        temp.persist_noclobber(target)
            .map_err(|error| Error::io(error.error))?;
        backup::sync_dir(backup::parent(target))
            .map_err(|error| Error::caused_by(ErrorKind::CommitUnknown, error))?;
        Ok(LogicalExportReport {
            tables: integrity.tables,
            rows,
            sha256,
        })
    }

    /// Verify a logical export, rebuild indexes in a fresh offline staging
    /// database, then publish it atomically at a previously absent target.
    /// If the final reopen fails after publication, the verified target is
    /// retained. Retry open rather than overwriting it.
    pub fn import_logical(source: &Path, target: &Path, options: DatabaseOptions) -> Result<Self> {
        match fs::symlink_metadata(target) {
            Ok(_) => {
                return Err(Error::new(
                    ErrorKind::AlreadyExists,
                    "logical import target exists",
                ));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(Error::io(error)),
        }
        let file = File::open(source).map_err(Error::io)?;
        let mut decoder = Decoder::new(BufReader::new(file));
        if decoder.array::<{ MAGIC.len() }>()? != MAGIC {
            return Err(Error::new(
                ErrorKind::InvalidDatabase,
                "not a logical mqlite export",
            ));
        }
        if u32::from_be_bytes(decoder.array()?) != LOGICAL_FORMAT_VERSION {
            return Err(Error::new(
                ErrorKind::UnsupportedFormat,
                "unsupported logical export encoding",
            ));
        }
        let next_id = decoder.number()?;
        let version = decoder.number()?;
        let table_count = decoder.number()?;
        let budget = options.statement_memory_limit;
        if next_id == 0 {
            return Err(Error::corrupt("invalid imported object allocator"));
        }
        if table_count > budget as u64 / 64 {
            return Err(limit("import catalog exceeds statement budget"));
        }

        let staging = tempfile::Builder::new()
            .prefix(".mqlite-logical-import-")
            .tempdir_in(backup::parent(target))
            .map_err(Error::io)?;
        let path = staging.path().join("database");
        let db = Self::create_new(&path, options.clone())?;
        let mut last_id = 0;
        let mut metadata_bytes = 0usize;
        for _ in 0..table_count {
            let bytes = decoder.blob(budget.min(DESCRIPTOR_LIMIT))?;
            metadata_bytes = metadata_bytes
                .saturating_add(bytes.len())
                .saturating_add(64);
            if metadata_bytes > budget {
                return Err(limit("import catalog exceeds statement budget"));
            }
            let table = catalog::decode_table(&bytes)?;
            if postcard::to_allocvec(&table)
                .map_err(|error| Error::caused_by(ErrorKind::Corrupt, error))?
                != bytes
            {
                return Err(Error::corrupt("noncanonical logical table descriptor"));
            }
            if table.id <= last_id {
                return Err(Error::corrupt(
                    "logical table descriptors are not strictly ordered",
                ));
            }
            if table.id >= next_id || table.all_indexes().any(|index| index.id >= next_id) {
                return Err(Error::corrupt(
                    "object allocator is behind the imported catalog",
                ));
            }
            last_id = table.id;
            let mut tx = db.begin(Mode::ReadWrite, WriteWait::NoWait, None, None)?;
            catalog::create_table(&mut tx, &table)?;
            tx.commit()?;
        }
        {
            let mut tx = db.begin(Mode::ReadWrite, WriteWait::NoWait, None, None)?;
            tx.put(PhysicalTable::Meta, NEXT_OBJECT_ID, &next_id.to_be_bytes())?;
            tx.put(PhysicalTable::Meta, CATALOG_VERSION, &version.to_be_bytes())?;
            tx.catalog_changed();
            tx.commit()?;
        }
        let tables = {
            let tx = db.begin(Mode::ReadOnly, WriteWait::NoWait, None, None)?;
            let tables = catalog::verified_tables(&tx)?;
            if tables.len() as u64 != table_count {
                return Err(Error::corrupt("import catalog count mismatch"));
            }
            let by_id = tables
                .into_iter()
                .map(|table| (table.id, table))
                .collect::<HashMap<u64, Arc<Table>>>();
            tx.commit()?;
            by_id
        };
        let mut rows = 0u64;
        let mut previous = Vec::new();
        // This is an early-flush target, not a second transaction limit. A
        // single oversized row may own a batch. The row, dependency and
        // overlay paths still enforce their individual configured hard limits.
        let batch_budget = (budget / 4).min(options.mmdb_transaction_memory_limit / 8);
        let mut active: Option<TxnView> = None;
        let mut batch_bytes = 0usize;
        let mut batch_rows = 0usize;
        loop {
            match decoder.array::<1>()?[0] {
                END => break,
                ROW => {}
                _ => return Err(Error::corrupt("unknown logical record tag")),
            }
            let key = decoder.blob(budget)?;
            let value = decoder.blob(budget.saturating_sub(key.len()))?;
            if key <= previous {
                return Err(Error::corrupt("logical row keys are not strictly ordered"));
            }
            let id = key
                .get(..8)
                .and_then(|bytes| bytes.try_into().ok())
                .map(u64::from_be_bytes)
                .ok_or_else(|| Error::corrupt("invalid logical row key"))?;
            let table = tables
                .get(&id)
                .ok_or_else(|| Error::corrupt("logical row references an unknown table"))?;
            let charge = key
                .len()
                .saturating_add(value.len())
                .saturating_add(128)
                .saturating_mul(table.indexes.len().saturating_add(1));
            if active.is_some()
                && (batch_rows >= 128 || batch_bytes.saturating_add(charge) > batch_budget)
            {
                active.take().unwrap().commit()?;
                batch_bytes = 0;
                batch_rows = 0;
            }
            if active.is_none() {
                active = Some(db.begin(Mode::ReadWrite, WriteWait::NoWait, None, None)?);
            }
            crate::exec::import_row(active.as_mut().unwrap(), table, &key, &value)?;
            previous = key;
            batch_bytes = batch_bytes.saturating_add(charge);
            batch_rows += 1;
            rows = rows
                .checked_add(1)
                .ok_or_else(|| limit("logical row count overflow"))?;
        }
        if decoder.number()? != rows {
            return Err(Error::corrupt("logical row count does not match trailer"));
        }
        decoder.finish()?;
        if let Some(tx) = active.take() {
            tx.commit()?;
        }
        let report = db.check_integrity()?;
        if report.tables != table_count || report.rows != rows {
            return Err(Error::corrupt("import verification count mismatch"));
        }
        db.checkpoint()?;
        db.close()?;
        // Only the verified, closed database can acquire the final name.
        backup::publish_logical_target(&path, target)?;
        Self::open(target, options)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::CatalogView;
    use crate::expr::{Expr, ExprKind};
    use crate::types::SqlType;

    #[test]
    fn import_validates_index_roles_and_stored_expressions_even_without_rows() -> Result<()> {
        let directory = tempfile::tempdir().unwrap();
        let db = Database::create_new(&directory.path().join("source"), Default::default())?;
        let mut connection = db.connect()?;
        connection.execute(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, v BIGINT DEFAULT -(3::BIGINT + 1), CHECK (NOT (v < id) OR v IS NULL))", &[],
        )?;
        connection.execute("CREATE INDEX by_value ON t(v)", &[])?;
        let read = db.begin(Mode::ReadOnly, WriteWait::NoWait, None, None)?;
        let table = CatalogView::new(&read).table("t")?;
        let allocator = meta_number(&read, NEXT_OBJECT_ID)?;
        let version = meta_number(&read, CATALOG_VERSION)?;
        let source = directory.path().join("export");

        let check = |table: &Table, name: &str, valid: bool| -> Result<()> {
            let mut encoder = Encoder::new(File::create(&source).map_err(Error::io)?);
            encoder.bytes(MAGIC)?;
            encoder.bytes(&LOGICAL_FORMAT_VERSION.to_be_bytes())?;
            encoder.number(allocator)?;
            encoder.number(version)?;
            encoder.number(1)?;
            encoder.blob(&postcard::to_allocvec(table).unwrap())?;
            encoder.bytes(&[END])?;
            encoder.number(0)?;
            encoder.finish()?;
            let target = directory.path().join(name);
            let result = Database::import_logical(&source, &target, Default::default());
            if valid {
                result?.close()?;
            } else {
                assert_eq!(result.unwrap_err().kind(), ErrorKind::Corrupt, "{name}");
                assert!(!target.exists(), "{name}");
            }
            Ok(())
        };

        check(&table, "valid", true)?;
        let mut malformed = table.as_ref().clone();
        malformed.indexes[0].primary = true;
        check(&malformed, "secondary-primary", false)?;
        let mut malformed = table.as_ref().clone();
        malformed.checks[0].kind = ExprKind::Parameter(0);
        check(&malformed, "parameter-check", false)?;
        let mut malformed = table.as_ref().clone();
        malformed.columns[1].default = Some(Expr::column(0, SqlType::Integer));
        check(&malformed, "column-default", false)?;
        let mut malformed = table.as_ref().clone();
        malformed.checks[0].ty = Some(SqlType::Integer);
        check(&malformed, "mistyped-check", false)?;
        let mut malformed = table.as_ref().clone();
        malformed.columns[1].default = Some(Expr {
            kind: ExprKind::Cast(
                Box::new(Expr::literal(crate::Value::Boolean(true))),
                SqlType::BigInt,
            ),
            ty: Some(SqlType::BigInt),
        });
        check(&malformed, "invalid-cast-default", false)
    }
}
