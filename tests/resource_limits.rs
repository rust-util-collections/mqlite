//! Bounded execution must preserve statement and transaction boundaries.

mod support;

use mqlite::{Database, ErrorKind, Mode, Result, ValueRef};

#[test]
fn sort_group_and_mutation_target_limits_fail_without_partial_results_or_writes() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let mut options = support::options();
    options.statement_memory_limit = 1024;
    let db = Database::create_new(&dir.path().join("db"), options)?;
    let mut connection = db.connect()?;
    connection.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, score INTEGER, note TEXT)",
        &[],
    )?;
    let insert = connection.prepare("INSERT INTO t VALUES($1,$1,$2)")?;
    connection.with_transaction(Mode::ReadWrite, |tx| {
        for id in 1..=64 {
            tx.execute(
                &insert,
                &[ValueRef::Integer(id), ValueRef::Text("bounded row")],
            )?;
        }
        Ok(())
    })?;
    for sql in [
        "SELECT id,note FROM t ORDER BY score DESC LIMIT 3",
        "SELECT score,COUNT(*) FROM t GROUP BY score",
    ] {
        assert_eq!(
            connection.query(sql, &[]).err().unwrap().kind(),
            ErrorKind::ResourceLimit
        );
        assert_eq!(db.stats().active_readers, 0);
    }
    let mut reader = connection.transaction(Mode::ReadOnly)?;
    reader.execute("SAVEPOINT before_sort", &[])?;
    assert_eq!(
        reader
            .query("SELECT id FROM t ORDER BY score", &[])
            .err()
            .unwrap()
            .kind(),
        ErrorKind::ResourceLimit
    );
    assert_eq!(
        reader
            .query_optional("SELECT COUNT(*) FROM t", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::FailedTransaction
    );
    reader.execute("ROLLBACK TO before_sort", &[])?;
    assert_eq!(
        reader
            .query_optional("SELECT COUNT(*) FROM t", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::BigInt(64))
    );
    reader.commit()?;

    assert_eq!(
        connection
            .execute("UPDATE t SET score=score+1 WHERE id>0", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::ResourceLimit
    );
    assert_eq!(
        connection
            .query_optional("SELECT SUM(score) FROM t", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::BigInt(2080))
    );
    let mut writer = connection.transaction(Mode::ReadWrite)?;
    writer.execute("UPDATE t SET score=100 WHERE id=1", &[])?;
    writer.execute("SAVEPOINT before_bulk", &[])?;
    assert_eq!(
        writer
            .execute("DELETE FROM t WHERE id>0", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::ResourceLimit
    );
    writer.execute("ROLLBACK TO before_bulk", &[])?;
    assert_eq!(
        writer
            .query_optional("SELECT COUNT(*) FROM t", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::BigInt(64))
    );
    assert_eq!(
        writer
            .query_optional("SELECT SUM(score) FROM t", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::BigInt(2179))
    );
    writer.commit()?;
    assert_eq!(db.check_integrity()?.rows, 64);
    Ok(())
}
