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
