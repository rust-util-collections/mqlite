use super::*;

#[test]
fn buffered_rows_preserve_null_and_empty_results() -> Result<()> {
    let mut cursor = Cursor::buffered(vec![vec![Value::Null]], StatementStats::default());
    assert_eq!(
        cursor.next(None)?.unwrap().values().next(),
        Some(crate::ValueRef::Null)
    );
    assert!(cursor.next(None)?.is_none());
    assert!(cursor.next(None)?.is_none());
    Ok(())
}

#[test]
fn take_optional_moves_single_row_and_rejects_duplicates() -> Result<()> {
    let mut single = Cursor::buffered(vec![vec![Value::Integer(7)]], StatementStats::default());
    let owned = single.take_optional(None)?.expect("single row");
    assert_eq!(owned.values(), &[Value::Integer(7)]);
    assert!(single.take_optional(None)?.is_none());

    let mut dup = Cursor::buffered(
        vec![vec![Value::Integer(1)], vec![Value::Integer(2)]],
        StatementStats::default(),
    );
    assert_eq!(
        dup.take_optional(None).unwrap_err().kind(),
        ErrorKind::Cardinality
    );
    Ok(())
}

#[test]
fn decode_budget_releases_deeper_tables_before_decoding_oversize_candidate() -> Result<()> {
    use crate::catalog::{Column, Index, Table};
    use crate::storage::codec::{ColumnMask, encode_row_with_layout};
    use crate::types::SqlType;

    // Build a 3-column table layout matching tests/resource_limits.rs:
    // (id INTEGER, k INTEGER, pad TEXT).
    let mut table = Table {
        id: 1,
        name: "l".to_owned(),
        columns: vec![
            Column {
                name: "id".to_owned(),
                ty: SqlType::Integer,
                nullable: false,
                default: None,
            },
            Column {
                name: "k".to_owned(),
                ty: SqlType::Integer,
                nullable: false,
                default: None,
            },
            Column {
                name: "pad".to_owned(),
                ty: SqlType::Text,
                nullable: false,
                default: None,
            },
        ],
        primary: Index {
            id: 1,
            name: "pk".to_owned(),
            columns: vec![0],
            unique: true,
            primary: true,
        },
        indexes: Vec::new(),
        checks: Vec::new(),
        foreign_keys: Vec::new(),
        types: vec![SqlType::Integer, SqlType::Integer, SqlType::Text],
        layout: crate::storage::codec::RowLayout::default(),
    };
    table.refresh_layout();

    // 1. Encoded row (1,215 B) > current allowance (884 B = 1,500 - 616):
    //    release must fire BEFORE decode populates `row`, keeping peak live
    //    accounted bytes (live_hash + row_size) <= 1,500 at every point.
    let wide = vec![
        Value::Integer(2),
        Value::Integer(20),
        Value::Text("w".repeat(1200)),
    ];
    let encoded_wide = encode_row_with_layout(&wide, &table.layout, usize::MAX)?;
    let decode_with_release =
        |encoded: &[u8], cap: usize, initial_live_hash: usize, row: &mut Vec<Value>| {
            let mut live_hash = initial_live_hash;
            let initial = cap - live_hash;
            row.clear();
            let mut release = || {
                live_hash = 0;
                cap
            };
            let mut decode_budget = scan::DecodeBudget::expandable(initial, &mut release);
            let result = scan::decode_checked_row(
                encoded,
                &table,
                &ColumnMask::all(),
                false,
                0,
                &mut decode_budget,
                row,
            );
            (result, live_hash)
        };
    let cap = 1500usize;
    let mut row = Vec::new();
    let (res, live_hash) = decode_with_release(&encoded_wide, cap, 616, &mut row);
    res?;
    assert_eq!(live_hash, 0);
    assert!(row_size(&row)? + live_hash <= cap);

    // 2. Encoded row (815 B) fits in current allowance (884 B), while its
    //    decoded owned size (896 B) exceeds current allowance: release must
    //    STILL fire BEFORE decode populates `row`.
    let medium = vec![
        Value::Integer(3),
        Value::Integer(30),
        Value::Text("m".repeat(800)),
    ];
    let encoded_medium = encode_row_with_layout(&medium, &table.layout, usize::MAX)?;
    assert!(encoded_medium.len() <= 884);
    assert!(row_size(&medium)? > 884);
    let (res, live_hash) = decode_with_release(&encoded_medium, cap, 616, &mut row);
    res?;
    assert_eq!(live_hash, 0);
    assert!(row_size(&row)? + live_hash <= cap);

    // 3. When decoded owned size exceeds even the expanded cap, `decode_checked_row`
    //    must reject BEFORE populating `row` (even though encoded bytes <= cap).
    let tight_cap = row_size(&medium)? - 1;
    assert!(encoded_medium.len() <= tight_cap);
    let (res, live_hash) = decode_with_release(&encoded_medium, tight_cap, 200, &mut row);
    let err = res.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ResourceLimit);
    assert_eq!(live_hash, 0);
    assert!(
        row.is_empty(),
        "oversize candidate must not be decoded into row"
    );
    Ok(())
}

#[test]
fn create_index_checks_source_entry_before_decoding() -> Result<()> {
    use crate::storage::PhysicalTable;
    use crate::{Database, DatabaseOptions, ValueRef};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("malformed_index_source");
    let db = Database::create_new(&path, DatabaseOptions::default())?;
    let mut c = db.connect()?;
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)", &[])?;
    c.execute(
        "INSERT INTO t VALUES (1, $1)",
        &[ValueRef::Text(&"x".repeat(1000))],
    )?;
    drop(c);
    db.close()?;
    crate::storage::tests::mutate_existing_native(&path, |native, batch| {
        let mut iter = native
            .iter_with_prefix(&[PhysicalTable::Rows as u8], &mmdb::ReadOptions::default())
            .unwrap();
        iter.seek_to_first();
        let key = iter.key().unwrap().to_vec();
        let mut value = iter.value().unwrap().to_vec();
        let pos = value.windows(10).position(|w| w == b"xxxxxxxxxx").unwrap();
        value[pos] = 0;
        drop(iter);
        batch.put(&key, &value);
    });
    for cap in [500, 4096] {
        let options = DatabaseOptions {
            statement_memory_limit: cap,
            ..DatabaseOptions::default()
        };
        let db = Database::open(&path, options)?;
        let mut c = db.connect()?;
        let err = c.execute("CREATE INDEX ix ON t(v)", &[]).unwrap_err();
        if cap == 500 {
            assert_eq!(err.sqlstate(), Some("54000"));
        } else {
            assert_eq!(err.kind(), ErrorKind::Corrupt);
        }
        drop(c);
        db.close()?;
    }
    Ok(())
}
