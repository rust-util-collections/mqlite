use super::*;

#[test]
fn buffered_rows_preserve_null_and_empty_results() -> Result<()> {
    let mut cursor = Cursor::buffered(vec![vec![Value::Null]], StatementStats::default());
    let mut stats = StatementStats::default();
    assert_eq!(
        cursor.next(None, &mut stats)?.unwrap().values().next(),
        Some(crate::ValueRef::Null)
    );
    assert!(cursor.next(None, &mut stats)?.is_none());
    assert!(cursor.next(None, &mut stats)?.is_none());
    Ok(())
}
