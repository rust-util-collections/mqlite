//! SQL values at the API boundary. Physical row encoding belongs to storage.

use crate::{Error, ErrorKind, Result};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub(crate) enum SqlType {
    Boolean,
    Integer,
    BigInt,
    Text,
    Bytea,
}

impl SqlType {
    pub(crate) fn numeric(self) -> bool {
        matches!(self, Self::Integer | Self::BigInt)
    }

    #[inline]
    pub(crate) fn is_fixed(self) -> bool {
        matches!(self, Self::Boolean | Self::Integer | Self::BigInt)
    }
}

pub(crate) fn check_text_nul(text: &str) -> Result<()> {
    if text.contains('\0') {
        Err(Error::new(
            ErrorKind::InvalidParameter,
            "TEXT cannot contain a NUL byte",
        ))
    } else {
        Ok(())
    }
}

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
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub enum Value {
    Null,
    Boolean(bool),
    Integer(i32),
    BigInt(i64),
    Text(String),
    Bytea(Vec<u8>),
}

impl<'a> ValueRef<'a> {
    pub(crate) fn sql_type(self) -> Option<SqlType> {
        Some(match self {
            Self::Null => return None,
            Self::Boolean(_) => SqlType::Boolean,
            Self::Integer(_) => SqlType::Integer,
            Self::BigInt(_) => SqlType::BigInt,
            Self::Text(_) => SqlType::Text,
            Self::Bytea(_) => SqlType::Bytea,
        })
    }

    pub(crate) fn assign(self, ty: SqlType) -> Result<Self> {
        let value = match (self, ty) {
            (Self::Null, _) => Self::Null,
            (Self::Integer(value), SqlType::BigInt) => Self::BigInt(value.into()),
            (Self::BigInt(value), SqlType::Integer) => {
                Self::Integer(i32::try_from(value).map_err(|_| {
                    Error::new(ErrorKind::NumericOverflow, "INTEGER is out of range")
                })?)
            }
            (value, ty) if value.sql_type() == Some(ty) => value,
            _ => {
                return Err(Error::new(
                    ErrorKind::TypeMismatch,
                    format!("expected {ty:?}"),
                ));
            }
        };
        if let Self::Text(text) = value {
            check_text_nul(text)?;
        }
        Ok(value)
    }

    #[inline]
    pub(crate) fn owned_size(self) -> usize {
        std::mem::size_of::<Value>().saturating_add(match self {
            Self::Text(text) => text.len(),
            Self::Bytea(bytes) => bytes.len(),
            _ => 0,
        })
    }

    #[inline]
    pub(crate) fn integer(self) -> Result<i64> {
        match self {
            Self::Integer(value) => Ok(i64::from(value)),
            Self::BigInt(value) => Ok(value),
            _ => Err(Error::new(ErrorKind::TypeMismatch, "expected an integer")),
        }
    }

    #[inline]
    pub(crate) fn truth(self) -> Result<Option<bool>> {
        match self {
            Self::Null => Ok(None),
            Self::Boolean(value) => Ok(Some(value)),
            _ => Err(Error::new(
                ErrorKind::TypeMismatch,
                "expected a Boolean expression",
            )),
        }
    }
}

impl Value {
    pub(crate) fn sql_type(&self) -> Option<SqlType> {
        ValueRef::from(self).sql_type()
    }

    pub(crate) fn owned_size(&self) -> usize {
        std::mem::size_of::<Self>()
            + match self {
                Self::Text(text) => text.capacity(),
                Self::Bytea(bytes) => bytes.capacity(),
                _ => 0,
            }
    }

    #[inline]
    pub(crate) fn integer(&self) -> Result<i64> {
        ValueRef::from(self).integer()
    }

    #[inline]
    pub(crate) fn truth(&self) -> Result<Option<bool>> {
        ValueRef::from(self).truth()
    }

    /// Assignment conversion permits lossless or checked integer-width changes.
    pub(crate) fn assign(self, ty: SqlType) -> Result<Self> {
        let assigned = ValueRef::from(&self).assign(ty)?;
        if self.sql_type() == assigned.sql_type() {
            Ok(self)
        } else {
            Ok(Value::from(assigned))
        }
    }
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

/// A validated field descriptor referencing immutable encoded row bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Field {
    Null,
    Boolean(bool),
    Integer(i32),
    BigInt(i64),
    Text { offset: usize, len: usize },
    Bytea { offset: usize, len: usize },
}

impl Field {
    pub(crate) fn owned_size(self) -> usize {
        std::mem::size_of::<Value>()
            + match self {
                Self::Text { len, .. } | Self::Bytea { len, .. } => len,
                _ => 0,
            }
    }

    fn value(self, bytes: &[u8]) -> ValueRef<'_> {
        match self {
            Self::Null => ValueRef::Null,
            Self::Boolean(v) => ValueRef::Boolean(v),
            Self::Integer(v) => ValueRef::Integer(v),
            Self::BigInt(v) => ValueRef::BigInt(v),
            Self::Text { offset, len } => {
                // The row decoder validated this immutable field before lending it.
                ValueRef::Text(
                    std::str::from_utf8(&bytes[offset..offset + len])
                        .expect("validated text field"),
                )
            }
            Self::Bytea { offset, len } => ValueRef::Bytea(&bytes[offset..offset + len]),
        }
    }
}

/// Keep common small projections inline; wide projections use bounded heap storage.
#[derive(Debug)]
pub(crate) enum Fields {
    Inline { values: [Field; 4], len: usize },
    Heap(Vec<Field>),
}

impl Fields {
    pub(crate) fn new(len: usize) -> Self {
        if len <= 4 {
            Self::Inline {
                values: [Field::Null; 4],
                len,
            }
        } else {
            Self::Heap(vec![Field::Null; len])
        }
    }

    pub(crate) fn as_slice(&self) -> &[Field] {
        match self {
            Self::Inline { values, len } => &values[..*len],
            Self::Heap(values) => values,
        }
    }

    pub(crate) fn as_mut_slice(&mut self) -> &mut [Field] {
        match self {
            Self::Inline { values, len } => &mut values[..*len],
            Self::Heap(values) => values,
        }
    }
}

#[derive(Clone, Copy)]
enum RowRepr<'a> {
    Owned(&'a [Value]),
    Encoded {
        bytes: &'a [u8],
        fields: &'a [Field],
    },
}

impl<'a> RowRepr<'a> {
    fn len(self) -> usize {
        match self {
            Self::Owned(values) => values.len(),
            Self::Encoded { fields, .. } => fields.len(),
        }
    }

    fn get(self, index: usize) -> Option<ValueRef<'a>> {
        match self {
            Self::Owned(values) => values.get(index).map(ValueRef::from),
            Self::Encoded { bytes, fields } => fields.get(index).map(|field| field.value(bytes)),
        }
    }
}

/// A projection borrowed from the cursor's current row.
pub struct RowRef<'a> {
    repr: RowRepr<'a>,
}

impl<'a> From<&'a [Value]> for RowRef<'a> {
    fn from(values: &'a [Value]) -> Self {
        Self {
            repr: RowRepr::Owned(values),
        }
    }
}

impl<'a> RowRef<'a> {
    pub(crate) fn from_encoded(bytes: &'a [u8], fields: &'a Fields) -> Self {
        Self {
            repr: RowRepr::Encoded {
                bytes,
                fields: fields.as_slice(),
            },
        }
    }

    pub fn get(&self, index: usize) -> Option<ValueRef<'a>> {
        self.repr.get(index)
    }

    /// Iterate over the columns, borrowing text and bytes in place.
    pub fn values(&self) -> impl ExactSizeIterator<Item = ValueRef<'a>> + 'a {
        let repr = self.repr;
        (0..repr.len()).map(move |index| repr.get(index).expect("valid field position"))
    }

    pub fn to_owned(&self) -> OwnedRow {
        OwnedRow {
            values: self.values().map(Value::from).collect(),
        }
    }
}

impl std::fmt::Debug for RowRef<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.values()).finish()
    }
}

impl PartialEq for RowRef<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.values().eq(other.values())
    }
}

impl Eq for RowRef<'_> {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnedRow {
    values: Vec<Value>,
}

impl OwnedRow {
    pub(crate) fn from_vec(values: Vec<Value>) -> Self {
        Self { values }
    }

    pub fn get(&self, index: usize) -> Option<ValueRef<'_>> {
        self.values.get(index).map(ValueRef::from)
    }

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
