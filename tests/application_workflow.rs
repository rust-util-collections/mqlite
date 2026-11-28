//! A complete embedded application transaction, including business rejection.

use mqlite::{Connection, Database, Error, ErrorKind, Mode, PreparedStatement, Result, ValueRef};

struct Transfer {
    debit: PreparedStatement,
    credit: PreparedStatement,
    event: PreparedStatement,
}

impl Transfer {
    fn prepare(connection: &mut Connection) -> Result<Self> {
        Ok(Self {
            debit: connection
                .prepare("UPDATE account SET balance=balance-$2 WHERE id=$1 AND balance >= $2")?,
            credit: connection.prepare("UPDATE account SET balance=balance+$2 WHERE id=$1")?,
            event: connection.prepare("INSERT INTO transfer_event VALUES ($1,$2,$3,$4)")?,
        })
    }

    fn apply(
        &self,
        connection: &mut Connection,
        request: i64,
        from: i32,
        to: i32,
        amount: i64,
    ) -> Result<()> {
        connection.with_transaction(Mode::ReadWrite, |tx| {
            if amount <= 0 || from == to {
                return Err(Error::application("invalid transfer"));
            }
            if tx.execute(
                &self.debit,
                &[ValueRef::Integer(from), ValueRef::BigInt(amount)],
            )? != 1
            {
                return Err(Error::application("insufficient funds or missing source"));
            }
            if tx.execute(
                &self.credit,
                &[ValueRef::Integer(to), ValueRef::BigInt(amount)],
            )? != 1
            {
                return Err(Error::application("missing destination"));
            }
            tx.execute(
                &self.event,
                &[
                    ValueRef::BigInt(request),
                    ValueRef::Integer(from),
                    ValueRef::Integer(to),
                    ValueRef::BigInt(amount),
                ],
            )?;
            Ok(())
        })
    }
}

fn state(connection: &mut Connection, balances: [i64; 2], events: i64) -> Result<()> {
    for (i, balance) in balances.into_iter().enumerate() {
        assert_eq!(
            connection
                .query_optional(
                    "SELECT balance FROM account WHERE id=$1",
                    &[ValueRef::Integer(i as i32 + 1)]
                )?
                .unwrap()
                .get(0),
            Some(ValueRef::BigInt(balance))
        );
    }
    assert_eq!(
        connection
            .query_optional("SELECT COUNT(*) FROM transfer_event", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::BigInt(events))
    );
    Ok(())
}

#[test]
fn application_transfer_commits_or_aborts_balance_and_receipt_together() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("account-db");
    let options = mqlite::DatabaseOptions::default();
    let db = Database::create_new(&path, options.clone())?;
    let mut connection = db.connect()?;
    connection.execute(
        "CREATE TABLE account(id INTEGER PRIMARY KEY, balance BIGINT NOT NULL CHECK(balance>=0))",
        &[],
    )?;
    connection.execute(
        "CREATE TABLE transfer_event(id BIGINT PRIMARY KEY, source INTEGER NOT NULL REFERENCES account(id), destination INTEGER NOT NULL REFERENCES account(id), amount BIGINT NOT NULL CHECK(amount>0))",
        &[],
    )?;
    connection.execute("INSERT INTO account VALUES(1,100),(2,20)", &[])?;
    let transfer = Transfer::prepare(&mut connection)?;
    let mut observer = db.connect()?;
    let mut snapshot = observer.transaction(Mode::ReadOnly)?;

    let error = transfer.apply(&mut connection, 10, 1, 2, 101).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Application);
    assert_eq!(error.sqlstate(), None);
    state(&mut connection, [100, 20], 0)?;

    // The debit succeeded inside this closure, then the business rejection
    // must abort it without creating a receipt or poisoning the database.
    let error = transfer.apply(&mut connection, 10, 1, 999, 25).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Application);
    assert_eq!(error.to_string(), "missing destination");
    state(&mut connection, [100, 20], 0)?;

    transfer.apply(&mut connection, 10, 1, 2, 25)?;
    state(&mut connection, [75, 45], 1)?;
    assert_eq!(
        transfer
            .apply(&mut connection, 10, 1, 2, 1)
            .unwrap_err()
            .kind(),
        ErrorKind::UniqueViolation
    );
    state(&mut connection, [75, 45], 1)?;
    assert_eq!(
        snapshot
            .query_optional("SELECT balance FROM account WHERE id=1", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::BigInt(100))
    );
    assert_eq!(
        snapshot
            .query_optional("SELECT COUNT(*) FROM transfer_event", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::BigInt(0))
    );
    snapshot.commit()?;
    state(&mut observer, [75, 45], 1)?;
    drop((connection, observer));
    db.close()?;

    let reopened = Database::open(&path, options)?;
    let mut connection = reopened.connect()?;
    state(&mut connection, [75, 45], 1)?;
    let receipt = connection
        .query_optional(
            "SELECT source,destination,amount FROM transfer_event WHERE id=10",
            &[],
        )?
        .unwrap();
    assert_eq!(receipt.get(0), Some(ValueRef::Integer(1)));
    assert_eq!(receipt.get(1), Some(ValueRef::Integer(2)));
    assert_eq!(receipt.get(2), Some(ValueRef::BigInt(25)));
    assert_eq!(reopened.check_integrity()?.rows, 3);
    drop(connection);
    reopened.close()
}
