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
    let mut live_hash = 616usize;
    let cap = 1500usize;
    let initial = cap - live_hash;
    let mut row = Vec::new();
    let mut release = || {
        live_hash = 0;
        cap
    };
    let mut decode_budget = scan::DecodeBudget::expandable(initial, &mut release);
    scan::decode_checked_row(
        &encoded_wide,
        &table,
        &ColumnMask::all(),
        false,
        0,
        &mut decode_budget,
        &mut row,
    )?;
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
    let mut live_hash = 616usize;
    let initial = cap - live_hash;
    row.clear();
    let mut release_med = || {
        live_hash = 0;
        cap
    };
    let mut decode_budget = scan::DecodeBudget::expandable(initial, &mut release_med);
    scan::decode_checked_row(
        &encoded_medium,
        &table,
        &ColumnMask::all(),
        false,
        0,
        &mut decode_budget,
        &mut row,
    )?;
    assert_eq!(live_hash, 0);
    assert!(row_size(&row)? + live_hash <= cap);

    // 3. When decoded owned size exceeds even the expanded cap, `decode_checked_row`
    //    must reject BEFORE populating `row` (even though encoded bytes <= cap).
    let tight_cap = row_size(&medium)? - 1;
    assert!(encoded_medium.len() <= tight_cap);
    let mut live_hash = 200usize;
    let initial = tight_cap - live_hash;
    row.clear();
    let mut release_tight = || {
        live_hash = 0;
        tight_cap
    };
    let mut decode_budget = scan::DecodeBudget::expandable(initial, &mut release_tight);
    let err = scan::decode_checked_row(
        &encoded_medium,
        &table,
        &ColumnMask::all(),
        false,
        0,
        &mut decode_budget,
        &mut row,
    )
    .unwrap_err();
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
    let native = mmdb::DB::open(
        mmdb::DbOptions::default()
            .with_create_if_missing(false)
            .with_adopt_manifest_geometry(true),
        &path,
    )
    .unwrap();
    let mut iter = native
        .iter_with_prefix(&[PhysicalTable::Rows as u8], &mmdb::ReadOptions::default())
        .unwrap();
    iter.seek_to_first();
    let key = iter.key().unwrap().to_vec();
    let mut value = iter.value().unwrap().to_vec();
    let pos = value.windows(10).position(|w| w == b"xxxxxxxxxx").unwrap();
    value[pos] = 0;
    drop(iter);
    let mut batch = mmdb::WriteBatch::new();
    batch.put(&key, &value);
    native
        .write_with_options(
            &mmdb::WriteOptions::default().with_durability(mmdb::DurabilityMode::WalSync),
            batch,
        )
        .unwrap();
    native.close().unwrap();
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
