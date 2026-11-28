//! Ordered SQL keys and versioned row encoding for the MMDB key spaces.

use crate::types::SqlType;
use crate::{Error, ErrorKind, Result, Value, ValueRef};

pub(crate) type KeyBytes = smallvec::SmallVec<[u8; 32]>;
type RowBytes = smallvec::SmallVec<[u8; 512]>;

pub(crate) trait KeySink {
    fn byte(&mut self, value: u8);
    fn bytes(&mut self, value: &[u8]);
}

impl KeySink for Vec<u8> {
    fn byte(&mut self, value: u8) {
        self.push(value);
    }
    fn bytes(&mut self, value: &[u8]) {
        self.extend_from_slice(value);
    }
}

impl KeySink for KeyBytes {
    fn byte(&mut self, value: u8) {
        self.push(value);
    }
    fn bytes(&mut self, value: &[u8]) {
        self.extend_from_slice(value);
    }
}

const ROW_VERSION: u32 = 1;

pub(crate) fn prefix_successor(prefix: &[u8]) -> Option<Vec<u8>> {
    let last = prefix.iter().rposition(|byte| *byte != 0xff)?;
    let mut upper = prefix[..=last].to_vec();
    upper[last] += 1;
    Some(upper)
}

pub(crate) fn push_key(out: &mut impl KeySink, value: &Value) {
    push_key_ref(out, value.into());
}

pub(crate) fn push_key_ref(out: &mut impl KeySink, value: ValueRef<'_>) {
    use ValueRef::*;
    if value == Null {
        out.byte(1);
        return;
    }
    out.byte(0);
    match value {
        Boolean(value) => out.byte(u8::from(value)),
        Integer(value) => out.bytes(&((value as u32) ^ (1 << 31)).to_be_bytes()),
        BigInt(value) => out.bytes(&((value as u64) ^ (1 << 63)).to_be_bytes()),
        Text(value) => escaped(out, value.as_bytes()),
        Bytea(value) => escaped(out, value),
        Null => unreachable!(),
    }
}

fn escaped(out: &mut impl KeySink, bytes: &[u8]) {
    for &byte in bytes {
        out.byte(byte);
        if byte == 0 {
            out.byte(0xff);
        }
    }
    out.bytes(&[0, 0]);
}

fn corrupt() -> Error {
    Error::new(ErrorKind::Corrupt, "malformed logical row or index key")
}

fn take<'a>(data: &mut &'a [u8], count: usize) -> Result<&'a [u8]> {
    let (value, remaining) = data.split_at_checked(count).ok_or_else(corrupt)?;
    *data = remaining;
    Ok(value)
}

pub(crate) fn read_key(data: &mut &[u8], ty: SqlType) -> Result<Value> {
    use SqlType::*;
    match take(data, 1)?[0] {
        1 => return Ok(Value::Null),
        0 => {}
        _ => return Err(corrupt()),
    }
    Ok(match ty {
        Boolean => Value::Boolean(read_bool(data)?),
        Integer => Value::Integer(
            (u32::from_be_bytes(take(data, 4)?.try_into().unwrap()) ^ (1 << 31)) as i32,
        ),
        BigInt => Value::BigInt(
            (u64::from_be_bytes(take(data, 8)?.try_into().unwrap()) ^ (1 << 63)) as i64,
        ),
        Text | Bytea => {
            let mut decoded = Vec::new();
            loop {
                let byte = take(data, 1)?[0];
                if byte != 0 {
                    decoded.push(byte);
                    continue;
                }
                match take(data, 1)?[0] {
                    0 => break,
                    0xff => decoded.push(0),
                    _ => return Err(corrupt()),
                }
            }
            if ty == Text {
                Value::Text(String::from_utf8(decoded).map_err(|_| corrupt())?)
            } else {
                Value::Bytea(decoded)
            }
        }
    })
}

pub(crate) fn encode_row(values: &[Value]) -> Result<RowBytes> {
    let bitmap_size = values.len().div_ceil(8);
    let capacity = values.iter().try_fold(4 + bitmap_size, |total, v| {
        total
            .checked_add(match v {
                Value::Null => 0,
                Value::Boolean(_) => 1,
                Value::Integer(_) => 4,
                Value::BigInt(_) => 8,
                Value::Text(text) => 4usize.saturating_add(text.len()),
                Value::Bytea(bytes) => 4usize.saturating_add(bytes.len()),
            })
            .ok_or_else(|| Error::new(ErrorKind::ResourceLimit, "encoded row size overflow"))
    })?;
    let mut out = RowBytes::with_capacity(capacity);
    out.extend_from_slice(&ROW_VERSION.to_be_bytes());
    out.resize(4 + bitmap_size, 0);
    for (i, value) in values.iter().enumerate() {
        match value {
            Value::Null => out[4 + i / 8] |= 1 << (i % 8),
            Value::Boolean(value) => out.push(u8::from(*value)),
            Value::Integer(value) => out.extend_from_slice(&value.to_be_bytes()),
            Value::BigInt(value) => out.extend_from_slice(&value.to_be_bytes()),
            Value::Text(value) => push_bytes(&mut out, value.as_bytes())?,
            Value::Bytea(value) => push_bytes(&mut out, value)?,
        }
    }
    Ok(out)
}

fn push_bytes(out: &mut RowBytes, bytes: &[u8]) -> Result<()> {
    let size = u32::try_from(bytes.len()).map_err(|_| {
        Error::new(
            ErrorKind::ResourceLimit,
            "column exceeds the logical row format",
        )
    })?;
    out.extend_from_slice(&size.to_be_bytes());
    out.extend_from_slice(bytes);
    Ok(())
}

fn read_bool(data: &mut &[u8]) -> Result<bool> {
    match take(data, 1)?[0] {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(corrupt()),
    }
}

fn read_bytes<'a>(data: &mut &'a [u8]) -> Result<&'a [u8]> {
    let length = u32::from_be_bytes(take(data, 4)?.try_into().unwrap());
    take(data, length as usize)
}

pub(crate) fn decode_row(bytes: &[u8], types: &[SqlType]) -> Result<Vec<Value>> {
    let mut values = Vec::with_capacity(types.len());
    decode_row_into(bytes, types, &mut values)?;
    Ok(values)
}

pub(crate) fn decode_row_into(
    mut bytes: &[u8],
    types: &[SqlType],
    values: &mut Vec<Value>,
) -> Result<()> {
    if take(&mut bytes, 4)? != ROW_VERSION.to_be_bytes() {
        return Err(corrupt());
    }
    let bitmap = take(&mut bytes, types.len().div_ceil(8))?;
    values.clear();
    values.reserve(types.len());
    for (i, ty) in types.iter().enumerate() {
        let value = if bitmap[i / 8] & (1 << (i % 8)) != 0 {
            Value::Null
        } else {
            match ty {
                SqlType::Boolean => Value::Boolean(read_bool(&mut bytes)?),
                SqlType::Integer => {
                    Value::Integer(i32::from_be_bytes(take(&mut bytes, 4)?.try_into().unwrap()))
                }
                SqlType::BigInt => {
                    Value::BigInt(i64::from_be_bytes(take(&mut bytes, 8)?.try_into().unwrap()))
                }
                SqlType::Text => Value::Text(
                    std::str::from_utf8(read_bytes(&mut bytes)?)
                        .map_err(|_| corrupt())?
                        .to_owned(),
                ),
                SqlType::Bytea => Value::Bytea(read_bytes(&mut bytes)?.to_vec()),
            }
        };
        values.push(value);
    }
    if !bytes.is_empty() {
        return Err(corrupt());
    }
    Ok(())
}

/// Validate the complete encoded row and decode up to four projected columns
/// directly as borrowed [`ValueRef`]s in a single pass, validating every text
/// field's UTF-8 exactly once.
pub(crate) fn project_inline<'a>(
    bytes: &'a [u8],
    types: &[SqlType],
    mut projection: &[(usize, usize)],
) -> Result<([ValueRef<'a>; 4], usize)> {
    let out_len = projection.len();
    debug_assert!(out_len <= 4);
    let mut values = [ValueRef::Null; 4];
    let mut input = bytes;
    if take(&mut input, 4)? != ROW_VERSION.to_be_bytes() {
        return Err(corrupt());
    }
    let bitmap = take(&mut input, types.len().div_ceil(8))?;
    for (column, ty) in types.iter().enumerate() {
        let value = if bitmap[column / 8] & (1 << (column % 8)) != 0 {
            ValueRef::Null
        } else {
            match ty {
                SqlType::Boolean => ValueRef::Boolean(read_bool(&mut input)?),
                SqlType::Integer => {
                    ValueRef::Integer(i32::from_be_bytes(take(&mut input, 4)?.try_into().unwrap()))
                }
                SqlType::BigInt => {
                    ValueRef::BigInt(i64::from_be_bytes(take(&mut input, 8)?.try_into().unwrap()))
                }
                SqlType::Text => {
                    let raw = read_bytes(&mut input)?;
                    ValueRef::Text(std::str::from_utf8(raw).map_err(|_| corrupt())?)
                }
                SqlType::Bytea => ValueRef::Bytea(read_bytes(&mut input)?),
            }
        };
        while let Some((&(source, slot), rest)) = projection.split_first() {
            if source != column {
                break;
            }
            values[slot] = value;
            projection = rest;
        }
    }
    if !input.is_empty() || !projection.is_empty() {
        return Err(corrupt());
    }
    Ok((values, out_len))
}

/// Validate the complete encoded row and describe each projected field without
/// copying its variable-length payload. Column positions are fixed by binding.
pub(crate) fn project_fields(
    bytes: &[u8],
    types: &[SqlType],
    mut projection: &[(usize, usize)],
) -> Result<crate::types::Fields> {
    use crate::types::{Field, Fields};
    let mut fields = Fields::new(projection.len());
    let mut input = bytes;
    if take(&mut input, 4)? != ROW_VERSION.to_be_bytes() {
        return Err(corrupt());
    }
    let bitmap = take(&mut input, types.len().div_ceil(8))?;
    for (column, ty) in types.iter().enumerate() {
        let field = if bitmap[column / 8] & (1 << (column % 8)) != 0 {
            Field::Null
        } else {
            match ty {
                SqlType::Boolean => Field::Boolean(read_bool(&mut input)?),
                SqlType::Integer => {
                    Field::Integer(i32::from_be_bytes(take(&mut input, 4)?.try_into().unwrap()))
                }
                SqlType::BigInt => {
                    Field::BigInt(i64::from_be_bytes(take(&mut input, 8)?.try_into().unwrap()))
                }
                SqlType::Text | SqlType::Bytea => {
                    let value = read_bytes(&mut input)?;
                    let offset = bytes.len() - input.len() - value.len();
                    let len = value.len();
                    if *ty == SqlType::Text {
                        std::str::from_utf8(value).map_err(|_| corrupt())?;
                        Field::Text { offset, len }
                    } else {
                        Field::Bytea { offset, len }
                    }
                }
            }
        };
        while let Some((&(source, slot), rest)) = projection.split_first() {
            if source != column {
                break;
            }
            fields.as_mut_slice()[slot] = field;
            projection = rest;
        }
    }
    if !input.is_empty() || !projection.is_empty() {
        return Err(corrupt());
    }
    Ok(fields)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inline_and_owned_key_sinks_produce_identical_canonical_bytes() {
        let values = [
            Value::Null,
            Value::Boolean(true),
            Value::Integer(i32::MIN),
            Value::BigInt(i64::MAX),
            Value::Text("long-key".repeat(20)),
            Value::Bytea(vec![0, 1, 255, 0, 2]),
        ];
        let mut owned = Vec::new();
        let mut inline = KeyBytes::new();
        for value in &values {
            push_key(&mut owned, value);
            push_key_ref(&mut inline, value.into());
        }
        assert!(inline.spilled());
        assert_eq!(owned, inline.as_slice());
        let mut fixed = KeyBytes::new();
        push_key_ref(&mut fixed, ValueRef::BigInt(-7));
        assert!(!fixed.spilled());
    }

    #[test]
    fn row_encoding_spills_without_changing_wide_payloads() {
        let wide = Value::Text("wide payload".repeat(100));
        let values = [
            Value::Integer(-1),
            wide,
            Value::Bytea(vec![0, 255]),
            Value::Null,
        ];
        let bytes = encode_row(&values).unwrap();
        assert!(bytes.spilled());
        assert_eq!(
            decode_row(
                bytes.as_slice(),
                &[
                    SqlType::Integer,
                    SqlType::Text,
                    SqlType::Bytea,
                    SqlType::Boolean
                ]
            )
            .unwrap(),
            values
        );
        assert!(
            !encode_row(&[Value::Integer(1), Value::Text("small".into())])
                .unwrap()
                .spilled()
        );
    }

    #[test]
    fn encoded_vectors_and_prefixes_match_logical_order() {
        let mut bytes = Vec::new();
        push_key(&mut bytes, &Value::Integer(i32::MIN));
        assert_eq!(bytes, [0, 0, 0, 0, 0]);
        bytes.clear();
        push_key(&mut bytes, &Value::Integer(7));
        assert_eq!(bytes, [0, 0x80, 0, 0, 7]);
        assert_eq!(prefix_successor(&[0, 255, 255]), Some(vec![1]));
        assert_eq!(prefix_successor(&[255, 255]), None);

        for (ty, values) in [
            (
                SqlType::BigInt,
                vec![
                    Value::BigInt(i64::MIN),
                    Value::BigInt(-1),
                    Value::BigInt(0),
                    Value::BigInt(i64::MAX),
                    Value::Null,
                ],
            ),
            (
                SqlType::Bytea,
                vec![
                    Value::Bytea(vec![]),
                    Value::Bytea(vec![0]),
                    Value::Bytea(vec![0, 0]),
                    Value::Bytea(vec![0, 255]),
                    Value::Bytea(vec![1]),
                    Value::Bytea(vec![255, 255]),
                    Value::Null,
                ],
            ),
        ] {
            let mut previous = Vec::new();
            for value in values {
                let mut encoded = Vec::new();
                push_key(&mut encoded, &value);
                assert!(previous < encoded);
                let mut remaining = encoded.as_slice();
                assert_eq!(read_key(&mut remaining, ty).unwrap(), value);
                assert!(remaining.is_empty());
                previous = encoded;
            }
        }
    }

    #[test]
    fn row_codec_round_trips_and_rejects_truncation() {
        let types = [
            SqlType::Integer,
            SqlType::Text,
            SqlType::BigInt,
            SqlType::Boolean,
            SqlType::Bytea,
        ];
        let row = [
            Value::Integer(-7),
            Value::Text("abc".into()),
            Value::Null,
            Value::Boolean(true),
            Value::Bytea(vec![0xff, 0]),
        ];
        let encoded = encode_row(&row).unwrap();
        assert_eq!(decode_row(&encoded, &types).unwrap(), row);
        for prefix in 0..encoded.len() {
            assert!(decode_row(&encoded[..prefix], &types).is_err());
        }
    }

    #[test]
    fn project_inline_validates_unprojected_utf8_and_handles_duplicates() {
        let types = [
            SqlType::Integer,
            SqlType::Text,
            SqlType::BigInt,
            SqlType::Text,
        ];
        let row = [
            Value::Integer(42),
            Value::Text("hello".into()),
            Value::BigInt(9001),
            Value::Text("world".into()),
        ];
        let encoded = encode_row(&row).unwrap();
        // Duplicate projection of column 1 into slots 0 and 2, plus column 2 into slot 1.
        let (values, len) = project_inline(&encoded, &types, &[(1, 0), (1, 2), (2, 1)]).unwrap();
        assert_eq!(len, 3);
        assert_eq!(values[0], ValueRef::Text("hello"));
        assert_eq!(values[1], ValueRef::BigInt(9001));
        assert_eq!(values[2], ValueRef::Text("hello"));

        // Corrupt UTF-8 in column 3 ("world"), which is NOT projected: must still fail validation.
        let mut corrupt_bytes = encoded.as_slice().to_vec();
        let pos = corrupt_bytes
            .windows(5)
            .position(|w| w == b"world")
            .expect("payload contains world");
        corrupt_bytes[pos] = 0xff;
        assert!(project_inline(&corrupt_bytes, &types, &[(0, 0)]).is_err());
    }
}
