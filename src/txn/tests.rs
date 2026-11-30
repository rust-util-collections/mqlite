use super::{Admission, Mode, TxnView, WriteWait};
use crate::storage::{PhysicalTable, Store};
use crate::{CancellationToken, ErrorKind, Result};

#[test]
fn native_snapshots_keep_old_rows_across_durable_commit() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let store = Store::create_new(&path, &Default::default())?;
    let admission = Admission::default();
    let start = |mode| {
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

    let mut writer = start(Mode::ReadWrite)?;
    writer.put(PhysicalTable::Rows, b"row", b"before")?;
    writer.commit()?;
    let snapshot = start(Mode::ReadOnly)?;
    let mut writer = start(Mode::ReadWrite)?;
    writer.put(PhysicalTable::Rows, b"row", b"after")?;
    writer.put(PhysicalTable::Indexes, b"index", b"after")?;
    assert_eq!(
        writer.get(PhysicalTable::Rows, b"row")?,
        Some(b"after".to_vec())
    );
    let parallel = start(Mode::ReadWrite)?;
    assert_eq!(admission.stats().active_writers, 2);
    drop(parallel);
    let during = start(Mode::ReadOnly)?;
    assert_eq!(
        during.get(PhysicalTable::Rows, b"row")?,
        Some(b"before".to_vec())
    );
    assert_eq!(during.get(PhysicalTable::Indexes, b"index")?, None);
    writer.commit()?;
    assert_eq!(
        snapshot.get(PhysicalTable::Rows, b"row")?,
        Some(b"before".to_vec())
    );
    let newer = start(Mode::ReadOnly)?;
    assert_eq!(
        newer.get(PhysicalTable::Rows, b"row")?,
        Some(b"after".to_vec())
    );
    assert_eq!(
        newer.get(PhysicalTable::Indexes, b"index")?,
        Some(b"after".to_vec())
    );
    drop((snapshot, during, newer));
    let stats = admission.stats();
    assert_eq!(stats.active_readers, 0);
    assert_eq!(stats.committed_writes, 2);
    assert_eq!(stats.writer_admitted_waits.observations(), 3);
    assert_eq!(stats.writer_rejected_waits.observations(), 0);
    assert_eq!(stats.writer_hold_times.observations(), 3);
    assert_eq!(stats.writer_commit_times.observations(), 2);
    store.close()?;

    let reopened = Store::open(&path, &Default::default())?;
    let read = reopened.begin_read()?;
    assert_eq!(
        read.with_value(
            PhysicalTable::Rows,
            b"row",
            |value| Ok(value.map(Vec::from))
        )?,
        Some(b"after".to_vec())
    );
    read.commit()?;
    reopened.close()
}

#[test]
fn cancelled_admission_and_fault_shutdown() {
    let admission = Admission::default();
    let cancel = CancellationToken::default();
    cancel.cancel();
    assert_eq!(
        admission
            .write(WriteWait::Wait, Some(&cancel))
            .unwrap_err()
            .kind(),
        ErrorKind::Cancelled
    );
    let lease = admission.write(WriteWait::NoWait, None).unwrap();
    admission.report_error(&crate::Error::new(ErrorKind::Storage, "fault"));
    assert_eq!(
        admission.write(WriteWait::Wait, None).unwrap_err().kind(),
        ErrorKind::Storage
    );
    assert!(admission.check_commit_allowed().is_err());
    drop(lease);
    assert_eq!(admission.stats().active_writers, 0);
}

#[test]
fn a_read_lease_keeps_lifecycle_registration_until_it_is_released() {
    let admission = Admission::default();
    let connection = admission.register_connection().unwrap();
    let id = connection.id();
    let permit = admission.read_connection(&connection).unwrap();
    drop(connection);
    assert_eq!(admission.stats().oldest_read_connection, Some(id));
    assert_eq!(admission.stats().connections, 1);
    assert_eq!(
        admission.start_close().unwrap_err().kind(),
        ErrorKind::InUse
    );
    assert_eq!(
        admission
            .maintenance(WriteWait::NoWait)
            .err()
            .unwrap()
            .kind(),
        ErrorKind::InUse
    );
    drop(permit);
    assert_eq!(admission.stats().connections, 0);
    assert!(admission.start_close().is_ok());
}

#[test]
fn pre_wal_commit_rejections_preserve_writer_accounting_invariant() {
    use std::time::Instant;
    let admission = Admission::default();
    let conn = admission.register_connection().unwrap();

    // Connection-backed writer rejected with ResourceLimit during commit.
    let mut cw = admission
        .write_connection(&conn, WriteWait::NoWait, None)
        .unwrap();
    cw.started();
    cw.finish_and_release_write(
        &Err(crate::Error::new(ErrorKind::ResourceLimit, "batch limit")),
        Some(Instant::now()),
    );
    drop(cw);

    // Standalone writer rejected with ResourceLimit, plus one CommitUnknown.
    let mut w1 = admission.write(WriteWait::NoWait, None).unwrap();
    w1.started();
    w1.finish_and_release_write(
        &Err(crate::Error::new(
            ErrorKind::ResourceLimit,
            "same-key limit",
        )),
        Some(Instant::now()),
    );
    drop(w1);

    let mut w2 = admission.write(WriteWait::NoWait, None).unwrap();
    w2.started();
    w2.finish_and_release_write(
        &Err(crate::Error::new(ErrorKind::CommitUnknown, "uncertain")),
        Some(Instant::now()),
    );
    drop(w2);

    let stats = admission.stats();
    assert_eq!(stats.admitted_writers, 3);
    assert_eq!(stats.active_writers, 0);
    assert_eq!(stats.committed_writes, 0);
    assert_eq!(stats.rolled_back_writes, 2);
    assert_eq!(stats.unknown_commits, 1);
    assert_eq!(
        stats.admitted_writers,
        stats.committed_writes + stats.rolled_back_writes + stats.unknown_commits
    );
}

#[test]
fn maintenance_checks_fault_state_and_expired_deadlines_before_pausing_admission() {
    use std::time::Duration;
    let admission = Admission::default();
    let conn = admission.register_connection().unwrap();
    // Zero-duration timeout with an active connection rejects immediately without
    // toggling Lifecycle::Maintenance (so lock-free read admission stays open).
    assert_eq!(
        admission
            .maintenance(WriteWait::Timeout(Duration::ZERO))
            .err()
            .unwrap()
            .kind(),
        ErrorKind::InUse
    );
    assert!(admission.read_connection(&conn).is_ok());
    drop(conn);
    // Faulted state takes precedence over an overflowing timeout so backup reports
    // `source_available == false`.
    admission.report_error(&crate::Error::new(ErrorKind::Storage, "fault"));
    assert!(admission.is_faulted_or_closed());
    assert_eq!(
        admission
            .maintenance(WriteWait::Timeout(Duration::MAX))
            .err()
            .unwrap()
            .kind(),
        ErrorKind::Storage
    );
}
