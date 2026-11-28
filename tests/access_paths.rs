//! Compare optimized index paths with a table that can only scan and sort.

mod support;

use mqlite::{Connection, Database, Mode, Result, Value, ValueRef};

fn rows(
    connection: &mut Connection,
    sql: &str,
    params: &[ValueRef<'_>],
) -> Result<Vec<Vec<Value>>> {
    let mut cursor = connection
        .query(sql, params)
        .unwrap_or_else(|error| panic!("query {sql}: {error}"));
    let mut result = Vec::new();
    while let Some(row) = cursor.next()? {
        result.push(row.to_owned().values().to_vec());
    }
    Ok(result)
}

#[test]
fn seeded_index_ranges_and_mutations_match_unindexed_reference() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create_new(&dir.path().join("db"), support::options())?;
    let mut connection = db.connect()?;
    for table in ["indexed", "reference"] {
        connection.execute(format!("CREATE TABLE {table}(id INTEGER PRIMARY KEY,bucket INTEGER,label TEXT,picked BOOLEAN)").as_str(), &[])?;
    }
    connection.execute("CREATE INDEX by_bucket ON indexed(bucket)", &[])?;
    let indexed = connection.prepare("INSERT INTO indexed VALUES($1,$2,$3,$4)")?;
    let reference = connection.prepare("INSERT INTO reference VALUES($1,$2,$3,$4)")?;
    let mut rng = 0x1234_5678_9abc_def0u64;
    let mut next = || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };
    let mut tx = connection.transaction(Mode::ReadWrite)?;
    for id in 1..=512 {
        let value = next();
        let bucket = if value.is_multiple_of(9) {
            ValueRef::Null
        } else {
            ValueRef::Integer((value % 31) as i32 - 15)
        };
        let label = format!("row-{id}");
        let args = [
            ValueRef::Integer(id),
            bucket,
            ValueRef::Text(&label),
            ValueRef::Boolean(value & 1 == 0),
        ];
        tx.execute(&indexed, &args)?;
        tx.execute(&reference, &args)?;
    }
    tx.commit()?;
    let indexed_plan = rows(
        &mut connection,
        "EXPLAIN SELECT id,bucket FROM indexed WHERE bucket >= -5 AND bucket < 10 ORDER BY bucket,id LIMIT 12",
        &[],
    )?;
    let reference_plan = rows(
        &mut connection,
        "EXPLAIN SELECT id,bucket FROM reference WHERE bucket >= -5 AND bucket < 10 ORDER BY bucket,id LIMIT 12",
        &[],
    )?;
    assert!(matches!(&indexed_plan[0][0], Value::Text(text) if text.contains("IndexOnlyScan")));
    assert!(matches!(&reference_plan[0][0], Value::Text(text) if text.contains("TableScan")));

    for _ in 0..100 {
        let lower = (next() % 40) as i32 - 20;
        let upper = lower + (next() % 12) as i32;
        let limit = (next() % 25) as i32;
        let offset = (next() % 5) as i32;
        let args = [
            ValueRef::Integer(lower),
            ValueRef::Integer(upper),
            ValueRef::Integer(limit),
            ValueRef::Integer(offset),
        ];
        for suffix in [
            "WHERE bucket >= $1 AND bucket < $2 ORDER BY bucket,id LIMIT $3 OFFSET $4",
            "WHERE bucket >= $1 AND bucket < $2 ORDER BY bucket DESC,id DESC LIMIT $3 OFFSET $4",
        ] {
            let optimized = rows(
                &mut connection,
                &format!("SELECT id,bucket FROM indexed {suffix}"),
                &args,
            )?;
            let scanned = rows(
                &mut connection,
                &format!("SELECT id,bucket FROM reference {suffix}"),
                &args,
            )?;
            assert_eq!(optimized, scanned);
        }
        let args = [ValueRef::Integer(lower)];
        let optimized = rows(
            &mut connection,
            "SELECT id,label FROM indexed WHERE bucket=$1 AND picked=TRUE ORDER BY id DESC LIMIT 7",
            &args,
        )?;
        let scanned = rows(
            &mut connection,
            "SELECT id,label FROM reference WHERE bucket=$1 AND picked=TRUE ORDER BY id DESC LIMIT 7",
            &args,
        )?;
        assert_eq!(optimized, scanned);
    }
    for (projection, suffix) in [
        (
            "id,bucket",
            "WHERE bucket IS NULL ORDER BY id DESC LIMIT 12",
        ),
        (
            "id,bucket",
            "ORDER BY bucket DESC NULLS LAST,id ASC LIMIT 20",
        ),
        (
            "bucket,COUNT(*),SUM(id)",
            "WHERE bucket >= -8 GROUP BY bucket ORDER BY bucket",
        ),
    ] {
        assert_eq!(
            rows(
                &mut connection,
                &format!("SELECT {projection} FROM indexed {suffix}"),
                &[]
            )?,
            rows(
                &mut connection,
                &format!("SELECT {projection} FROM reference {suffix}"),
                &[]
            )?
        );
    }
    for mutation in [
        "UPDATE {table} SET bucket=bucket+2 WHERE bucket >= -4 AND bucket < 4",
        "DELETE FROM {table} WHERE bucket >= 12 AND picked = TRUE",
    ] {
        assert_eq!(
            connection.execute(mutation.replace("{table}", "indexed").as_str(), &[])?,
            connection.execute(mutation.replace("{table}", "reference").as_str(), &[])?
        );
    }
    assert_eq!(
        rows(
            &mut connection,
            "SELECT id,bucket,label,picked FROM indexed ORDER BY id",
            &[]
        )?,
        rows(
            &mut connection,
            "SELECT id,bucket,label,picked FROM reference ORDER BY id",
            &[]
        )?
    );
    db.check_integrity()?;
    Ok(())
}
