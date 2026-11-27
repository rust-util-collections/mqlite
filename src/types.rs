//! SQL values at the API boundary. Physical row encoding belongs to storage.

/// A value that borrows variable-length data from a caller or the current row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ValueRef<'a> {
    Null,
    Boolean(bool),
    Integer(i32),
    BigInt(i64),
    Text(&'a str),
    Bytea(&'a [u8]),
}

/// Positional parameters in SQL placeholder order, starting at `$1`.
pub type Params<'a> = &'a [ValueRef<'a>];

/// A value whose contents can outlive the caller's buffer or cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Value {
    Null,
    Boolean(bool),
    Integer(i32),
    BigInt(i64),
    Text(String),
    Bytea(Vec<u8>),
}

impl From<ValueRef<'_>> for Value {
    fn from(value: ValueRef<'_>) -> Self {
        match value {
            ValueRef::Null => Self::Null,
            ValueRef::Boolean(v) => Self::Boolean(v),
            ValueRef::Integer(v) => Self::Integer(v),
            ValueRef::BigInt(v) => Self::BigInt(v),
            ValueRef::Text(v) => Self::Text(v.to_owned()),
            ValueRef::Bytea(v) => Self::Bytea(v.to_vec()),
        }
    }
}

impl<'a> From<&'a Value> for ValueRef<'a> {
    fn from(value: &'a Value) -> Self {
        match value {
            Value::Null => Self::Null,
            Value::Boolean(v) => Self::Boolean(*v),
            Value::Integer(v) => Self::Integer(*v),
            Value::BigInt(v) => Self::BigInt(*v),
            Value::Text(v) => Self::Text(v),
            Value::Bytea(v) => Self::Bytea(v),
        }
    }
}

/// A projection borrowed from the cursor's current values.
#[derive(Debug, PartialEq, Eq)]
pub struct RowRef<'a> {
    values: &'a [Value],
}

impl<'a> From<&'a [Value]> for RowRef<'a> {
    fn from(values: &'a [Value]) -> Self {
        Self { values }
    }
}

impl<'a> RowRef<'a> {
    /// Iterate over the columns, borrowing text and bytes in place.
    pub fn values(&self) -> impl ExactSizeIterator<Item = ValueRef<'a>> + 'a {
        self.values.iter().map(ValueRef::from)
    }

    pub fn to_owned(&self) -> OwnedRow {
        OwnedRow {
            values: self.values.to_vec(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnedRow {
    values: Vec<Value>,
}

impl OwnedRow {
    pub fn values(&self) -> &[Value] {
        &self.values
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copied_projection_outlives_its_source_and_keeps_sql_types() {
        let row = {
            let values = [
                Value::Null,
                Value::Text(String::from("job")),
                Value::Bytea(vec![0, 255]),
            ];
            RowRef::from(values.as_slice()).to_owned()
        };
        assert_eq!(
            row.values(),
            &[
                Value::Null,
                Value::Text("job".into()),
                Value::Bytea(vec![0, 255])
            ]
        );
    }
    #[test]
    fn projected_text_and_bytes_borrow_the_cursor_buffers() {
        let title = String::from("job");
        let payload = vec![0, 255];
        let title_ptr = title.as_ptr();
        let payload_ptr = payload.as_ptr();
        let source = [Value::Text(title), Value::Bytea(payload)];
        let row = RowRef::from(source.as_slice());
        let mut columns = row.values();

        assert_eq!(columns.len(), 2);
        assert!(matches!(columns.next(), Some(ValueRef::Text(v)) if v.as_ptr() == title_ptr));
        assert!(matches!(columns.next(), Some(ValueRef::Bytea(v)) if v.as_ptr() == payload_ptr));
        assert_eq!(columns.next(), None);
    }
}
