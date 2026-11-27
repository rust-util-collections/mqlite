use super::*;

#[test]
fn buffered_rows_preserve_null_and_empty_results() -> Result<()> {
    let mut cursor = Cursor::buffered(vec![vec![Value::Null]], StatementStats::default());
    assert!(cursor.advance(None)?);
    assert_eq!(cursor.row().values().next(), Some(crate::ValueRef::Null));
    assert!(!cursor.advance(None)?);
    assert!(!cursor.advance(None)?);
    Ok(())
}
