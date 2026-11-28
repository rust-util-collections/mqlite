//! Open a real closed database image from the mqlite v1 format baseline.

use mqlite::{Database, ErrorKind, Mode, Value, ValueRef};
use sha2::{Digest, Sha256};

fn image() -> Vec<u8> {
    let mut lines = include_str!("fixtures/redb-v1.image.txt").lines();
    assert_eq!(lines.next(), Some("mqlite-redb-format-v1"));
    assert_eq!(
        lines.next(),
        Some("source 02437a45b1a2e9bf72bc223cb460c2eb3c7b1719+mqlite-marker")
    );
    assert_eq!(lines.next(), Some("redb 5.0.0"));
    let size: usize = lines
        .next()
        .unwrap()
        .strip_prefix("size ")
        .unwrap()
        .parse()
        .unwrap();
    let checksum = lines.next().unwrap().strip_prefix("sha256 ").unwrap();
    let mut bytes = vec![0; size];
    let mut previous_end = 0;
    for line in lines {
        let mut fields = line.split_ascii_whitespace();
        assert_eq!(fields.next(), Some("segment"));
        let offset: usize = fields.next().unwrap().parse().unwrap();
        let hex = fields.next().unwrap();
        assert!(fields.next().is_none() && hex.len().is_multiple_of(2));
        let end = offset + hex.len() / 2;
        assert!(offset >= previous_end && end <= size);
        for (i, byte) in bytes[offset..end].iter_mut().enumerate() {
            *byte = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap();
        }
        previous_end = end;
    }
    assert_eq!(format!("{:x}", Sha256::digest(&bytes)), checksum);
    bytes
}

fn expected_rows(connection: &mut mqlite::Connection) -> mqlite::Result<()> {
    let expected = [
        vec![
            Value::Integer(1),
            Value::BigInt(-7),
            Value::Text("beta".into()),
            Value::Integer(200),
            Value::Boolean(false),
            Value::Bytea(vec![1, 2]),
            Value::Null,
        ],
        vec![
            Value::Integer(1),
            Value::BigInt(4294967297),
            Value::Text("alpha".into()),
            Value::Integer(105),
            Value::Boolean(true),
            Value::Bytea(vec![0, 255]),
            Value::Text("a".into()),
        ],
        vec![
            Value::Integer(2),
            Value::BigInt(9),
            Value::Text("gamma".into()),
            Value::Integer(50),
            Value::Null,
            Value::Null,
            Value::Null,
        ],
    ];
    let mut rows = connection.query(
        "SELECT tenant,id,title,balance,active,payload,alias FROM account ORDER BY tenant,id",
        &[],
    )?;
    for wanted in expected {
        assert_eq!(
            rows.next()?.expect("fixture row").to_owned().values(),
            wanted
        );
    }
    assert!(rows.next()?.is_none());
    rows.close()?;
    assert_eq!(connection.query_optional("SELECT e.delta,a.title FROM event e JOIN account a ON e.tenant=a.tenant AND e.account_id=a.id",&[])?.unwrap().values(), &[Value::Integer(5),Value::Text("alpha".into())]);
    let mut index = connection.query(
        "SELECT id FROM account WHERE tenant=1 ORDER BY balance",
        &[],
    )?;
    assert_eq!(
        index.next()?.unwrap().get(0),
        Some(ValueRef::BigInt(4294967297))
    );
    assert_eq!(index.next()?.unwrap().get(0), Some(ValueRef::BigInt(-7)));
    assert!(index.next()?.is_none());
    Ok(())
}

#[test]
fn archived_format_opens_restores_and_accepts_new_commits() -> Result<(), Box<dyn std::error::Error>>
{
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("fixture.db");
    std::fs::write(&path, image())?;
    let mut options = mqlite::DatabaseOptions::default();
    options.check_integrity_on_open = true;
    let db = Database::open(&path, options.clone())?;
    let report = db.check_integrity()?;
    assert_eq!((report.tables, report.rows), (2, 4));
    let mut connection = db.connect()?;
    expected_rows(&mut connection)?;
    assert_eq!(
        connection
            .execute("DELETE FROM account WHERE tenant=1 AND id=4294967297", &[])
            .unwrap_err()
            .kind(),
        ErrorKind::ForeignKeyViolation
    );
    assert_eq!(
        connection
            .execute(
                "INSERT INTO account VALUES(3,1,'duplicate',10,NULL,NULL,'a')",
                &[]
            )
            .unwrap_err()
            .kind(),
        ErrorKind::UniqueViolation
    );
    connection.execute("CREATE TABLE discarded (id INTEGER PRIMARY KEY)", &[])?;
    connection.execute("DROP TABLE discarded", &[])?;
    drop(connection);
    let backup = dir.path().join("backup");
    db.backup(&backup)?;
    db.close()?;
    let restored_path = dir.path().join("restored.db");
    let restored = Database::restore(&backup, &restored_path, options.clone())?;
    let mut connection = restored.connect()?;
    expected_rows(&mut connection)?;
    let mut tx = connection.transaction(Mode::ReadWrite)?;
    tx.execute(
        "UPDATE account SET balance=balance+10 WHERE tenant=1 AND id=4294967297",
        &[],
    )?;
    tx.execute("INSERT INTO event VALUES(11,1,4294967297,10)", &[])?;
    tx.commit()?;
    drop(connection);
    restored.close()?;
    let reopened = Database::open(&restored_path, options)?;
    let mut c = reopened.connect()?;
    assert_eq!(
        c.query_optional(
            "SELECT balance FROM account WHERE tenant=1 AND id=4294967297",
            &[]
        )?
        .unwrap()
        .get(0),
        Some(ValueRef::Integer(115))
    );
    assert_eq!(
        c.query_optional("SELECT SUM(delta) FROM event", &[])?
            .unwrap()
            .get(0),
        Some(ValueRef::BigInt(15))
    );
    assert_eq!(reopened.check_integrity()?.rows, 5);
    drop(c);
    reopened.close()?;
    Ok(())
}
