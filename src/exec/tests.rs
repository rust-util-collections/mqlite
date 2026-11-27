use super::*;
use crate::ErrorKind;

#[test]
fn an_unavailable_cursor_is_distinct_from_end_of_results() {
    let mut cursor = Cursor;
    assert!(matches!(
        cursor.next(None),
        Err(error) if error.kind() == ErrorKind::NotImplemented
    ));
}
