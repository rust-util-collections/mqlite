use redb::TableHandle;

use super::{Store, layout};

#[test]
fn file_layout_fixes_names_and_byte_types() {
    let names = layout::TABLES.map(|table| table.name().to_owned());
    assert_eq!(
        names,
        [
            "mq_meta",
            "mq_catalog",
            "mq_rows",
            "mq_indexes",
            "mq_unique"
        ]
    );
}

#[test]
fn store_can_be_shared_across_connections() {
    fn require_shared<T: Send + Sync>() {}
    require_shared::<Store>();
}

#[derive(Debug)]
struct FaultBackend {
    file: redb::backends::FileBackend,
    fault: std::sync::Arc<std::sync::atomic::AtomicU8>,
}

impl FaultBackend {
    fn fail(&self, operation: u8) -> std::result::Result<(), redb::BackendError> {
        use std::sync::atomic::Ordering;
        if self.fault.load(Ordering::Acquire) == operation {
            let error = if operation == 2 {
                std::io::Error::new(std::io::ErrorKind::StorageFull, "injected disk full")
            } else {
                std::io::Error::other("injected sync failure")
            };
            return Err(error.into());
        }
        Ok(())
    }
}

impl redb::StorageBackend for FaultBackend {
    fn len(&self) -> std::result::Result<u64, redb::BackendError> {
        self.file.len()
    }
    fn read(&self, offset: u64, out: &mut [u8]) -> std::result::Result<(), redb::BackendError> {
        self.file.read(offset, out)
    }
    fn set_len(&self, len: u64) -> std::result::Result<(), redb::BackendError> {
        self.fail(2)?;
        self.file.set_len(len)
    }
    fn sync_data(&self) -> std::result::Result<(), redb::BackendError> {
        self.fail(1)?;
        self.file.sync_data()
    }
    fn write(&self, offset: u64, data: &[u8]) -> std::result::Result<(), redb::BackendError> {
        self.fail(2)?;
        self.file.write(offset, data)
    }
    fn close(&self) -> std::result::Result<(), redb::BackendError> {
        self.file.close()
    }
}

#[test]
fn failure_during_native_commit_is_unknown_and_requires_reopening() -> crate::Result<()> {
    use crate::{
        ErrorKind, WriteWait,
        storage::PhysicalTable,
        txn::{Admission, Mode, TxnView},
    };
    use std::{
        fs::OpenOptions,
        sync::{
            Arc,
            atomic::{AtomicU8, Ordering},
        },
    };
    // Separate files for sync and write failures. The backend only participates in
    // this single-process test, so its default unsupported lock methods suffice.
    for failure in [1, 2] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fault");
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let fault = Arc::new(AtomicU8::new(0));
        let backend = FaultBackend {
            file: redb::backends::FileBackend::new(file),
            fault: fault.clone(),
        };
        let store = Store::create_test_backend(&path, backend, &Default::default())?;
        let admission = Admission::default();
        let begin = |mode| {
            TxnView::begin(
                &store,
                &admission,
                mode,
                WriteWait::NoWait,
                None,
                (4096, 4096),
                None,
            )
        };
        let mut tx = begin(Mode::ReadWrite)?;
        tx.put(PhysicalTable::Rows, b"confirmed", b"old")?;
        tx.put(PhysicalTable::Indexes, b"confirmed-index", b"old")?;
        tx.commit()?;
        let mut tx = begin(Mode::ReadWrite)?;
        tx.put(PhysicalTable::Rows, b"new", b"new")?;
        tx.put(PhysicalTable::Indexes, b"new-index", b"new")?;
        fault.store(failure, Ordering::Release);
        let error = tx
            .commit()
            .expect_err("commit should fail with injection enabled");
        assert_eq!(error.kind(), ErrorKind::CommitUnknown);
        fault.store(0, Ordering::Release);
        assert!(matches!(begin(Mode::ReadWrite), Err(e) if e.kind() == ErrorKind::Storage));
        let _ = store.close();
        let reopened = Store::open(&path, &Default::default())?;
        let snapshot = reopened.begin_read()?;
        let present =
            |table, key: &[u8]| snapshot.with_value(table, key, |value| Ok(value.is_some()));
        assert!(present(PhysicalTable::Rows, b"confirmed")?);
        assert!(present(PhysicalTable::Indexes, b"confirmed-index")?);
        assert_eq!(
            present(PhysicalTable::Rows, b"new")?,
            present(PhysicalTable::Indexes, b"new-index")?
        );
        snapshot.commit()?;
        reopened.close()?;
    }
    Ok(())
}
