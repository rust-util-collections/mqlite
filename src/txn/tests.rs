use super::{Admission, Mode, TxnView, WriteWait};
use crate::storage::{PhysicalTable, Store};
use crate::{CancellationToken, Error, ErrorKind, Result};
use std::{
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

fn wait_for_queue(admission: &Admission, count: usize) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while admission.stats().pending_writers != count {
        assert!(Instant::now() < deadline, "writer did not join queue");
        thread::yield_now();
    }
}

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
    assert!(matches!(start(Mode::ReadWrite), Err(e) if e.kind() == ErrorKind::Busy));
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
    assert_eq!(stats.writer_admitted_waits.observations(), 2);
    assert_eq!(stats.writer_rejected_waits.observations(), 1);
    assert_eq!(stats.writer_hold_times.observations(), 2);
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
fn writer_admission_is_fifo_even_with_immediate_requests() {
    let admission = Admission::default();
    let holder = admission.write(WriteWait::Wait, None).unwrap();
    let (send, receive) = mpsc::channel();
    let mut threads = Vec::new();
    for i in 0..8 {
        let admission = admission.clone();
        let send = send.clone();
        let monitor = admission.clone();
        threads.push(thread::spawn(move || {
            let _permit = admission.write(WriteWait::Wait, None).unwrap();
            send.send(i).unwrap();
        }));
        wait_for_queue(&monitor, i + 1);
    }
    assert_eq!(
        admission.write(WriteWait::NoWait, None).unwrap_err().kind(),
        ErrorKind::Busy
    );
    drop(holder);
    for i in 0..8 {
        assert_eq!(receive.recv_timeout(Duration::from_secs(5)).unwrap(), i);
    }
    for handle in threads {
        handle.join().unwrap();
    }
}

#[test]
fn cancellation_and_deadline_remove_waiters_before_grant() {
    let admission = Admission::default();
    let holder = admission.write(WriteWait::Wait, None).unwrap();
    let token = CancellationToken::default();
    let gate = admission.clone();
    let cancel = token.clone();
    let waiter = thread::spawn(move || gate.write(WriteWait::Wait, Some(&cancel)).unwrap_err());
    wait_for_queue(&admission, 1);
    let gate = admission.clone();
    let timeout = thread::spawn(move || {
        gate.write(WriteWait::Timeout(Duration::from_millis(25)), None)
            .unwrap_err()
    });
    token.cancel();
    assert_eq!(waiter.join().unwrap().kind(), ErrorKind::Cancelled);
    assert_eq!(timeout.join().unwrap().kind(), ErrorKind::Busy);
    assert_eq!(admission.stats().pending_writers, 0);
    drop(holder);
    assert!(admission.write(WriteWait::NoWait, None).is_ok());
}

#[test]
fn fatal_fault_wakes_waiters_and_prevents_future_admission() {
    let admission = Admission::default();
    let held = admission.write(WriteWait::Wait, None).unwrap();
    let gate = admission.clone();
    let waiter = thread::spawn(move || gate.write(WriteWait::Wait, None).unwrap_err());
    wait_for_queue(&admission, 1);
    admission.report_error(&Error::new(
        ErrorKind::CommitUnknown,
        "injected commit failure",
    ));
    drop(held);
    assert_eq!(waiter.join().unwrap().kind(), ErrorKind::Storage);
    assert_eq!(
        admission.write(WriteWait::NoWait, None).unwrap_err().kind(),
        ErrorKind::Storage
    );
}

#[test]
fn recoverable_native_open_failure_returns_the_admission_slot() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::create_new(&dir.path().join("db"), &Default::default())?;
    let admission = Admission::default();
    // The raw native holder is only reachable in this internal test. A normal
    // application cannot acquire it outside the shared admission protocol.
    let native_holder = store.begin_write()?;
    let begin = || {
        TxnView::begin(
            &store,
            &admission,
            Mode::ReadWrite,
            WriteWait::NoWait,
            None,
            (4096, 4096),
            None,
        )
    };
    assert_eq!(begin().unwrap_err().kind(), ErrorKind::Busy);
    let stats = admission.stats();
    assert_eq!(stats.active_writers, 0);
    assert_eq!(stats.committed_writes, 0);
    assert_eq!(stats.rolled_back_writes, 0);
    assert_eq!(stats.writer_hold_times.observations(), 1);
    native_holder.rollback()?;
    let mut tx = begin()?;
    tx.put(PhysicalTable::Rows, b"next", b"value")?;
    tx.commit()?;
    assert_eq!(admission.stats().committed_writes, 1);
    store.close()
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
