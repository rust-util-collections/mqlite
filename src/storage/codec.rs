//! Ordered SQL keys and compact row layout for the MMDB key spaces.

use smallvec::SmallVec;

use crate::types::SqlType;
use crate::{Error, ErrorKind, Result, Value, ValueRef};

pub(crate) type KeyBytes = smallvec::SmallVec<[u8; 32]>;
pub(crate) type RowBytes = smallvec::SmallVec<[u8; 512]>;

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

pub(crate) fn prefix_successor(prefix: &[u8]) -> Option<KeyBytes> {
    let last = prefix.iter().rposition(|byte| *byte != 0xff)?;
    let mut upper = KeyBytes::from_slice(&prefix[..=last]);
    upper[last] += 1;
    Some(upper)
}

pub(crate) fn prefix_successor_len(prefix: &[u8]) -> usize {
    prefix
        .iter()
        .rposition(|&byte| byte != 0xff)
        .map_or(0, |last| last + 1)
}

#[cfg(test)]
pub(crate) fn push_key(out: &mut impl KeySink, value: &Value) {
    push_key_ref(out, value.into());
}

pub(crate) fn push_key_ref(out: &mut impl KeySink, value: ValueRef<'_>) {
    if value == ValueRef::Null {
        out.byte(1);
        return;
    }
    out.byte(0);
    push_non_null_key_ref(out, value);
}

#[inline]
pub(crate) fn push_non_null_key_ref(out: &mut impl KeySink, value: ValueRef<'_>) {
    use ValueRef::*;
    match value {
        Boolean(value) => out.byte(u8::from(value)),
        Integer(value) => out.bytes(&((value as u32) ^ (1 << 31)).to_be_bytes()),
        BigInt(value) => out.bytes(&((value as u64) ^ (1 << 63)).to_be_bytes()),
        Text(value) => escaped(out, value.as_bytes()),
        Bytea(value) => escaped(out, value),
        Null => unreachable!("non-null key encoder received NULL"),
    }
}

#[inline]
pub(crate) fn push_col_key(out: &mut impl KeySink, value: &Value, nullable: bool) {
    push_col_key_ref(out, value.into(), nullable);
}

#[inline]
pub(crate) fn push_col_key_ref(out: &mut impl KeySink, value: ValueRef<'_>, nullable: bool) {
    if nullable {
        push_key_ref(out, value);
    } else {
        push_non_null_key_ref(out, value);
    }
}

pub(crate) fn encoded_col_key_len(value: ValueRef<'_>, nullable: bool) -> usize {
    use ValueRef::*;
    if value == Null {
        debug_assert!(nullable);
        return 1;
    }
    let body = match value {
        Boolean(_) => 1,
        Integer(_) => 4,
        BigInt(_) => 8,
        Text(value) => escaped_len(value.as_bytes()),
        Bytea(value) => escaped_len(value),
        Null => unreachable!("null handled above"),
    };
    usize::from(nullable).saturating_add(body)
}

fn escaped_len(bytes: &[u8]) -> usize {
    bytes
        .len()
        .saturating_add(bytes.iter().filter(|&&b| b == 0).count())
        .saturating_add(2)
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

fn read_bool(data: &mut &[u8]) -> Result<bool> {
    match take(data, 1)?[0] {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(corrupt()),
    }
}

pub(crate) fn read_non_null_key(data: &mut &[u8], ty: SqlType) -> Result<Value> {
    use SqlType::*;
    Ok(match ty {
        Boolean => Value::Boolean(read_bool(data)?),
        Integer => Value::Integer(
            (u32::from_be_bytes(take(data, 4)?.try_into().unwrap()) ^ (1 << 31)) as i32,
        ),
        BigInt => Value::BigInt(
            (u64::from_be_bytes(take(data, 8)?.try_into().unwrap()) ^ (1 << 63)) as i64,
        ),
        Text => {
            let pos = data.iter().position(|&b| b == 0).ok_or_else(corrupt)?;
            if *data.get(pos + 1).ok_or_else(corrupt)? != 0 {
                return Err(corrupt());
            }
            let text = std::str::from_utf8(&data[..pos]).map_err(|_| corrupt())?;
            *data = &data[pos + 2..];
            Value::Text(text.to_owned())
        }
        Bytea => {
            let first_zero = data.iter().position(|&b| b == 0).ok_or_else(corrupt)?;
            match *data.get(first_zero + 1).ok_or_else(corrupt)? {
                0 => {
                    let out = data[..first_zero].to_vec();
                    *data = &data[first_zero + 2..];
                    Value::Bytea(out)
                }
                0xff => {
                    let mut decoded = Vec::with_capacity(first_zero + 16);
                    decoded.extend_from_slice(&data[..first_zero]);
                    decoded.push(0);
                    *data = &data[first_zero + 2..];
                    loop {
                        let chunk_end = data.iter().position(|&b| b == 0).ok_or_else(corrupt)?;
                        decoded.extend_from_slice(&data[..chunk_end]);
                        match *data.get(chunk_end + 1).ok_or_else(corrupt)? {
                            0 => {
                                *data = &data[chunk_end + 2..];
                                break;
                            }
                            0xff => {
                                decoded.push(0);
                                *data = &data[chunk_end + 2..];
                            }
                            _ => return Err(corrupt()),
                        }
                    }
                    Value::Bytea(decoded)
                }
                _ => return Err(corrupt()),
            }
        }
    })
}

/// Validate one encoded key component in place and return `(canonical_bytes, is_null)`
/// without allocating heap `String` or `Vec<u8>` values.
pub(crate) fn validate_col_key_slice<'a>(
    data: &mut &'a [u8],
    ty: SqlType,
    nullable: bool,
) -> Result<(&'a [u8], bool)> {
    let start = *data;
    if nullable {
        match take(data, 1)?[0] {
            1 => return Ok((&start[..1], true)),
            0 => {}
            _ => return Err(corrupt()),
        }
    }
    match ty {
        SqlType::Boolean => {
            let _ = read_bool(data)?;
        }
        SqlType::Integer => {
            let _ = take(data, 4)?;
        }
        SqlType::BigInt => {
            let _ = take(data, 8)?;
        }
        SqlType::Text => {
            let pos = data.iter().position(|&b| b == 0).ok_or_else(corrupt)?;
            if *data.get(pos + 1).ok_or_else(corrupt)? != 0
                || std::str::from_utf8(&data[..pos]).is_err()
            {
                return Err(corrupt());
            }
            *data = &data[pos + 2..];
        }
        SqlType::Bytea => loop {
            let pos = data.iter().position(|&b| b == 0).ok_or_else(corrupt)?;
            match *data.get(pos + 1).ok_or_else(corrupt)? {
                0 => {
                    *data = &data[pos + 2..];
                    break;
                }
                0xff => {
                    *data = &data[pos + 2..];
                }
                _ => return Err(corrupt()),
            }
        },
    }
    let consumed = start.len() - data.len();
    Ok((&start[..consumed], false))
}

pub(crate) fn read_key(data: &mut &[u8], ty: SqlType) -> Result<Value> {
    match take(data, 1)?[0] {
        1 => Ok(Value::Null),
        0 => read_non_null_key(data, ty),
        _ => Err(corrupt()),
    }
}

#[inline]
pub(crate) fn read_col_key(data: &mut &[u8], ty: SqlType, nullable: bool) -> Result<Value> {
    if nullable {
        read_key(data, ty)
    } else {
        read_non_null_key(data, ty)
    }
}

/// Exact bitmask of referenced source columns, inline on stack up to 64 columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ColumnMask {
    all: bool,
    words: SmallVec<[u64; 1]>,
}

impl Default for ColumnMask {
    fn default() -> Self {
        Self::all()
    }
}

impl ColumnMask {
    #[inline]
    pub(crate) fn all() -> Self {
        Self {
            all: true,
            words: SmallVec::new(),
        }
    }

    #[inline]
    pub(crate) fn empty() -> Self {
        Self {
            all: false,
            words: SmallVec::new(),
        }
    }

    #[inline]
    pub(crate) fn add(&mut self, col: usize) {
        if self.all {
            return;
        }
        let word = col / 64;
        if word >= self.words.len() {
            self.words.resize(word + 1, 0);
        }
        self.words[word] |= 1u64 << (col % 64);
    }

    #[inline]
    pub(crate) fn contains(&self, col: usize) -> bool {
        self.all
            || self
                .words
                .get(col / 64)
                .is_some_and(|w| (w & (1u64 << (col % 64))) != 0)
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct ColSlot {
    pub(crate) ty: SqlType,
    /// `u16::MAX` when `NOT NULL`, otherwise dense bit index in the NULL bitmap.
    pub(crate) null_bit: u16,
    /// Fixed byte offset for `Boolean`/`Integer`/`BigInt`, or index into the
    /// `u32` LE end-offset directory for `Text`/`Bytea`.
    pub(crate) offset_or_var: u32,
}

/// Precomputed constant-offset row layout for a bound `Table`.
///
/// Format: `[null_bitmap: ceil(nullable_cols / 8)][fixed_slots][var_end_offsets: 4B LE * var_cols][var_payloads]`.
#[derive(Debug, Clone, Default)]
pub(crate) struct RowLayout {
    pub(crate) slots: Box<[ColSlot]>,
    pub(crate) bitmap_bytes: usize,
    pub(crate) trailing_bitmap_mask: u8,
    pub(crate) var_dir_offset: usize,
    pub(crate) var_count: usize,
    pub(crate) payload_base: usize,
}

impl RowLayout {
    pub(crate) fn new(columns: impl ExactSizeIterator<Item = (SqlType, bool)> + Clone) -> Self {
        let count = columns.len();
        let nullable_count = columns.clone().filter(|&(_, nullable)| nullable).count();
        let bitmap_bytes = nullable_count.div_ceil(8);
        let trailing_bitmap_mask = if nullable_count == 0 || nullable_count % 8 == 0 {
            0
        } else {
            0xffu8 << (nullable_count % 8)
        };
        let mut slots = Vec::with_capacity(count);
        let mut next_null_bit = 0u16;
        let mut fixed_cursor = bitmap_bytes;
        let mut var_idx = 0u32;
        for (ty, nullable) in columns {
            let null_bit = if nullable {
                let b = next_null_bit;
                next_null_bit += 1;
                b
            } else {
                u16::MAX
            };
            let offset_or_var = match ty {
                SqlType::Boolean => {
                    let off = fixed_cursor as u32;
                    fixed_cursor += 1;
                    off
                }
                SqlType::Integer => {
                    let off = fixed_cursor as u32;
                    fixed_cursor += 4;
                    off
                }
                SqlType::BigInt => {
                    let off = fixed_cursor as u32;
                    fixed_cursor += 8;
                    off
                }
                SqlType::Text | SqlType::Bytea => {
                    let idx = var_idx;
                    var_idx += 1;
                    idx
                }
            };
            slots.push(ColSlot {
                ty,
                null_bit,
                offset_or_var,
            });
        }
        let var_count = var_idx as usize;
        let var_dir_offset = fixed_cursor;
        let payload_base = var_dir_offset + var_count * 4;
        Self {
            slots: slots.into_boxed_slice(),
            bitmap_bytes,
            trailing_bitmap_mask,
            var_dir_offset,
            var_count,
            payload_base,
        }
    }

    /// Exact encoded row byte length when all columns are fixed-width.
    #[inline]
    pub(crate) fn max_fixed_row_len(&self) -> Option<usize> {
        (self.var_count == 0).then_some(self.payload_base)
    }

    #[inline]
    fn is_null_trusted(&self, bytes: &[u8], slot: &ColSlot) -> bool {
        slot.null_bit != u16::MAX && {
            let bit = slot.null_bit as usize;
            (bytes[bit / 8] & (1 << (bit % 8))) != 0
        }
    }

    #[inline]
    fn var_bounds_trusted(&self, bytes: &[u8], var_idx: usize) -> (usize, usize) {
        let dir_off = self.var_dir_offset + var_idx * 4;
        let start = if var_idx == 0 {
            0
        } else {
            u32::from_le_bytes(bytes[dir_off - 4..dir_off].try_into().unwrap()) as usize
        };
        let end = u32::from_le_bytes(bytes[dir_off..dir_off + 4].try_into().unwrap()) as usize;
        (self.payload_base + start, self.payload_base + end)
    }
}

pub(crate) fn encode_row_with_layout(
    values: &[Value],
    layout: &RowLayout,
    byte_limit: usize,
) -> Result<RowBytes> {
    if values.len() != layout.slots.len() {
        return Err(corrupt());
    }
    let mut var_bytes = 0usize;
    for (slot, value) in layout.slots.iter().zip(values) {
        match (slot.ty, value) {
            (_, Value::Null) => {
                if slot.null_bit == u16::MAX {
                    return Err(corrupt());
                }
            }
            (SqlType::Text, Value::Text(s)) => {
                var_bytes = var_bytes.checked_add(s.len()).ok_or_else(|| {
                    Error::new(ErrorKind::ResourceLimit, "encoded row size overflow")
                })?;
            }
            (SqlType::Bytea, Value::Bytea(b)) => {
                var_bytes = var_bytes.checked_add(b.len()).ok_or_else(|| {
                    Error::new(ErrorKind::ResourceLimit, "encoded row size overflow")
                })?;
            }
            (SqlType::Boolean, Value::Boolean(_))
            | (SqlType::Integer, Value::Integer(_))
            | (SqlType::BigInt, Value::BigInt(_)) => {}
            _ => return Err(corrupt()),
        }
    }
    let _ = u32::try_from(var_bytes).map_err(|_| {
        Error::new(
            ErrorKind::ResourceLimit,
            "variable-length columns exceed the logical row format",
        )
    })?;
    let total = layout
        .payload_base
        .checked_add(var_bytes)
        .ok_or_else(|| Error::new(ErrorKind::ResourceLimit, "encoded row size overflow"))?;
    if total > byte_limit {
        return Err(Error::new(
            ErrorKind::ResourceLimit,
            "encoded row exceeds statement memory budget",
        ));
    }
    let mut out = RowBytes::with_capacity(total);
    out.resize(layout.payload_base, 0);
    let mut cur_var_end = 0u32;
    for (slot, value) in layout.slots.iter().zip(values) {
        match value {
            Value::Null => {
                let bit = slot.null_bit as usize;
                out[bit / 8] |= 1 << (bit % 8);
                if matches!(slot.ty, SqlType::Text | SqlType::Bytea) {
                    let dir_off = layout.var_dir_offset + (slot.offset_or_var as usize) * 4;
                    out[dir_off..dir_off + 4].copy_from_slice(&cur_var_end.to_le_bytes());
                }
            }
            Value::Boolean(v) => {
                out[slot.offset_or_var as usize] = u8::from(*v);
            }
            Value::Integer(v) => {
                let off = slot.offset_or_var as usize;
                out[off..off + 4].copy_from_slice(&v.to_le_bytes());
            }
            Value::BigInt(v) => {
                let off = slot.offset_or_var as usize;
                out[off..off + 8].copy_from_slice(&v.to_le_bytes());
            }
            Value::Text(s) => {
                out.extend_from_slice(s.as_bytes());
                cur_var_end += s.len() as u32;
                let dir_off = layout.var_dir_offset + (slot.offset_or_var as usize) * 4;
                out[dir_off..dir_off + 4].copy_from_slice(&cur_var_end.to_le_bytes());
            }
            Value::Bytea(b) => {
                out.extend_from_slice(b);
                cur_var_end += b.len() as u32;
                let dir_off = layout.var_dir_offset + (slot.offset_or_var as usize) * 4;
                out[dir_off..dir_off + 4].copy_from_slice(&cur_var_end.to_le_bytes());
            }
        }
    }
    Ok(out)
}

#[inline]
fn is_valid_sql_text(text: &[u8]) -> bool {
    let (chunks, tail) = text.as_chunks::<8>();
    for (idx, chunk) in chunks.iter().enumerate() {
        let w = u64::from_le_bytes(*chunk);
        if ((w | w.wrapping_sub(0x0101_0101_0101_0101)) & 0x8080_8080_8080_8080) != 0 {
            let rem = &text[idx * 8..];
            return !rem.contains(&0) && std::str::from_utf8(rem).is_ok();
        }
    }
    !tail.contains(&0) && std::str::from_utf8(tail).is_ok()
}

/// Validate canonical row framing, null padding, booleans, and UTF-8 payloads.
pub(crate) fn validate_row_bytes(bytes: &[u8], layout: &RowLayout) -> Result<()> {
    if bytes.len() < layout.payload_base {
        return Err(corrupt());
    }
    if layout.trailing_bitmap_mask != 0
        && (bytes[layout.bitmap_bytes - 1] & layout.trailing_bitmap_mask) != 0
    {
        return Err(corrupt());
    }
    let mut prev_end = 0usize;
    for slot in &*layout.slots {
        let is_null = layout.is_null_trusted(bytes, slot);
        match slot.ty {
            SqlType::Boolean => {
                let b = bytes[slot.offset_or_var as usize];
                if is_null {
                    if b != 0 {
                        return Err(corrupt());
                    }
                } else if b > 1 {
                    return Err(corrupt());
                }
            }
            SqlType::Integer => {
                if is_null {
                    let off = slot.offset_or_var as usize;
                    if bytes[off..off + 4] != [0; 4] {
                        return Err(corrupt());
                    }
                }
            }
            SqlType::BigInt => {
                if is_null {
                    let off = slot.offset_or_var as usize;
                    if bytes[off..off + 8] != [0; 8] {
                        return Err(corrupt());
                    }
                }
            }
            SqlType::Text | SqlType::Bytea => {
                let dir_off = layout.var_dir_offset + (slot.offset_or_var as usize) * 4;
                let end =
                    u32::from_le_bytes(bytes[dir_off..dir_off + 4].try_into().unwrap()) as usize;
                if is_null {
                    if end != prev_end {
                        return Err(corrupt());
                    }
                } else {
                    if end < prev_end {
                        return Err(corrupt());
                    }
                    let payload_end = layout.payload_base.checked_add(end).ok_or_else(corrupt)?;
                    if payload_end > bytes.len() {
                        return Err(corrupt());
                    }
                    if slot.ty == SqlType::Text
                        && !is_valid_sql_text(&bytes[layout.payload_base + prev_end..payload_end])
                    {
                        return Err(corrupt());
                    }
                    prev_end = end;
                }
            }
        }
    }
    if layout.payload_base.checked_add(prev_end) != Some(bytes.len()) {
        return Err(corrupt());
    }
    Ok(())
}

#[inline]
pub(crate) fn decode_col_trusted(bytes: &[u8], layout: &RowLayout, col: usize) -> Value {
    let slot = &layout.slots[col];
    if layout.is_null_trusted(bytes, slot) {
        return Value::Null;
    }
    match slot.ty {
        SqlType::Boolean => Value::Boolean(bytes[slot.offset_or_var as usize] != 0),
        SqlType::Integer => {
            let off = slot.offset_or_var as usize;
            Value::Integer(i32::from_le_bytes(bytes[off..off + 4].try_into().unwrap()))
        }
        SqlType::BigInt => {
            let off = slot.offset_or_var as usize;
            Value::BigInt(i64::from_le_bytes(bytes[off..off + 8].try_into().unwrap()))
        }
        SqlType::Text => {
            let (s, e) = layout.var_bounds_trusted(bytes, slot.offset_or_var as usize);
            Value::Text(
                std::str::from_utf8(&bytes[s..e])
                    .expect("validated UTF-8 column")
                    .to_owned(),
            )
        }
        SqlType::Bytea => {
            let (s, e) = layout.var_bounds_trusted(bytes, slot.offset_or_var as usize);
            Value::Bytea(bytes[s..e].to_vec())
        }
    }
}

/// Patch a fixed-width (`Boolean` / `Integer` / `BigInt`) column in place inside a
/// validated row buffer without touching any variable-length column payloads.
pub(crate) fn patch_fixed_col(bytes: &mut [u8], layout: &RowLayout, col: usize, value: &Value) {
    let slot = &layout.slots[col];
    let off = slot.offset_or_var as usize;
    if let Value::Null = value {
        debug_assert_ne!(slot.null_bit, u16::MAX);
        let bit = slot.null_bit as usize;
        bytes[bit / 8] |= 1 << (bit % 8);
        match slot.ty {
            SqlType::Boolean => bytes[off] = 0,
            SqlType::Integer => bytes[off..off + 4].fill(0),
            SqlType::BigInt => bytes[off..off + 8].fill(0),
            SqlType::Text | SqlType::Bytea => unreachable!("expected fixed-width column"),
        }
        return;
    }
    if slot.null_bit != u16::MAX {
        let bit = slot.null_bit as usize;
        bytes[bit / 8] &= !(1 << (bit % 8));
    }
    match (slot.ty, value) {
        (SqlType::Boolean, Value::Boolean(v)) => bytes[off] = u8::from(*v),
        (SqlType::Integer, Value::Integer(v)) => {
            bytes[off..off + 4].copy_from_slice(&v.to_le_bytes())
        }
        (SqlType::BigInt, Value::BigInt(v)) => {
            bytes[off..off + 8].copy_from_slice(&v.to_le_bytes())
        }
        _ => unreachable!("mismatched fixed-width column patch"),
    }
}

pub(crate) fn decode_row_with_layout(bytes: &[u8], layout: &RowLayout) -> Result<Vec<Value>> {
    let mut values = Vec::with_capacity(layout.slots.len());
    decode_row_masked(bytes, layout, &ColumnMask::all(), false, &mut values)?;
    Ok(values)
}

pub(crate) fn decode_row_masked(
    bytes: &[u8],
    layout: &RowLayout,
    mask: &ColumnMask,
    trusted: bool,
    values: &mut Vec<Value>,
) -> Result<()> {
    if !trusted {
        validate_row_bytes(bytes, layout)?;
    }
    let len = layout.slots.len();
    values.clear();
    values.reserve(len);
    for col in 0..len {
        let val = if mask.contains(col) {
            decode_col_trusted(bytes, layout, col)
        } else {
            Value::Null
        };
        values.push(val);
    }
    Ok(())
}

/// Validate (unless already `trusted`) and project only requested columns in
/// `O(projection.len())` without copying variable-length payloads.
pub(crate) fn project_fields_with_layout(
    bytes: &[u8],
    layout: &RowLayout,
    trusted: bool,
    projection: &[(usize, usize)],
) -> Result<crate::types::Fields> {
    use crate::types::{Field, Fields};
    if !trusted {
        validate_row_bytes(bytes, layout)?;
    }
    let mut fields = Fields::new(projection.len());
    let out = fields.as_mut_slice();
    let count = layout.slots.len();
    for &(source, slot_idx) in projection {
        if source >= count || slot_idx >= out.len() {
            return Err(corrupt());
        }
        let col = &layout.slots[source];
        out[slot_idx] = if layout.is_null_trusted(bytes, col) {
            Field::Null
        } else {
            match col.ty {
                SqlType::Boolean => Field::Boolean(bytes[col.offset_or_var as usize] != 0),
                SqlType::Integer => {
                    let off = col.offset_or_var as usize;
                    Field::Integer(i32::from_le_bytes(bytes[off..off + 4].try_into().unwrap()))
                }
                SqlType::BigInt => {
                    let off = col.offset_or_var as usize;
                    Field::BigInt(i64::from_le_bytes(bytes[off..off + 8].try_into().unwrap()))
                }
                SqlType::Text => {
                    let (s, e) = layout.var_bounds_trusted(bytes, col.offset_or_var as usize);
                    Field::Text {
                        offset: s,
                        len: e - s,
                    }
                }
                SqlType::Bytea => {
                    let (s, e) = layout.var_bounds_trusted(bytes, col.offset_or_var as usize);
                    Field::Bytea {
                        offset: s,
                        len: e - s,
                    }
                }
            }
        };
    }
    Ok(fields)
}

/// Compute the exact owned `Vec<Value>` byte cost of `decode_row_masked`
/// from already-validated row bytes, without allocating.
pub(crate) fn masked_owned_size(
    bytes: &[u8],
    layout: &RowLayout,
    mask: &ColumnMask,
) -> Result<usize> {
    let mut total = 0usize;
    for (col, slot) in layout.slots.iter().enumerate() {
        let payload = if !mask.contains(col) || layout.is_null_trusted(bytes, slot) {
            0
        } else {
            match slot.ty {
                SqlType::Text | SqlType::Bytea => {
                    let (s, e) = layout.var_bounds_trusted(bytes, slot.offset_or_var as usize);
                    e - s
                }
                SqlType::Boolean | SqlType::Integer | SqlType::BigInt => 0,
            }
        };
        total = total
            .checked_add(size_of::<Value>().saturating_add(payload))
            .ok_or_else(|| Error::new(ErrorKind::ResourceLimit, "row memory size overflow"))?;
    }
    Ok(total)
}

/// Compute the exact owned `Vec<Value>` byte cost of projecting `projection`
/// from already-validated row bytes, without allocating.
pub(crate) fn projected_owned_size(
    bytes: &[u8],
    layout: &RowLayout,
    projection: &[(usize, usize)],
) -> Result<usize> {
    let mut total = 0usize;
    for &(source, _) in projection {
        let slot = layout.slots.get(source).ok_or_else(corrupt)?;
        let payload = if layout.is_null_trusted(bytes, slot) {
            0
        } else {
            match slot.ty {
                SqlType::Text | SqlType::Bytea => {
                    let (s, e) = layout.var_bounds_trusted(bytes, slot.offset_or_var as usize);
                    e - s
                }
                SqlType::Boolean | SqlType::Integer | SqlType::BigInt => 0,
            }
        };
        total = total
            .checked_add(size_of::<Value>().saturating_add(payload))
            .ok_or_else(|| Error::new(ErrorKind::ResourceLimit, "row memory size overflow"))?;
    }
    Ok(total)
}

/// Validate (unless already `trusted`) and decode only requested columns directly
/// into an owned `Vec<Value>` in `O(projection.len())`.
pub(crate) fn project_owned_with_layout(
    bytes: &[u8],
    layout: &RowLayout,
    trusted: bool,
    projection: &[(usize, usize)],
) -> Result<Vec<Value>> {
    if !trusted {
        validate_row_bytes(bytes, layout)?;
    }
    let count = layout.slots.len();
    let mut out = vec![Value::Null; projection.len()];
    for &(source, slot_idx) in projection {
        if source >= count || slot_idx >= out.len() {
            return Err(corrupt());
        }
        out[slot_idx] = decode_col_trusted(bytes, layout, source);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nullable_layout(types: &[SqlType]) -> RowLayout {
        RowLayout::new(types.iter().copied().map(|ty| (ty, true)))
    }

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
        push_col_key_ref(&mut fixed, ValueRef::BigInt(-7), false);
        assert_eq!(fixed.len(), 8);
        assert!(!fixed.spilled());
    }

    #[test]
    fn row_encoding_spills_without_changing_wide_payloads_and_omits_not_null_bitmap() {
        let layout = nullable_layout(&[
            SqlType::Integer,
            SqlType::Text,
            SqlType::Bytea,
            SqlType::Boolean,
        ]);
        let wide = Value::Text("wide payload".repeat(100));
        let values = [
            Value::Integer(-1),
            wide,
            Value::Bytea(vec![0, 255]),
            Value::Null,
        ];
        let bytes = encode_row_with_layout(&values, &layout, usize::MAX).unwrap();
        assert!(bytes.spilled());
        assert_eq!(
            decode_row_with_layout(bytes.as_slice(), &layout).unwrap(),
            values
        );

        let strict_layout =
            RowLayout::new([(SqlType::Integer, false), (SqlType::BigInt, false)].into_iter());
        assert_eq!(strict_layout.bitmap_bytes, 0);
        assert_eq!(strict_layout.max_fixed_row_len(), Some(12));
        let mut strict = encode_row_with_layout(
            &[Value::Integer(7), Value::BigInt(99)],
            &strict_layout,
            usize::MAX,
        )
        .unwrap();
        assert_eq!(strict.len(), 12);
        patch_fixed_col(&mut strict, &strict_layout, 1, &Value::BigInt(1234));
        assert_eq!(
            decode_row_with_layout(&strict, &strict_layout).unwrap(),
            [Value::Integer(7), Value::BigInt(1234)]
        );
    }

    #[test]
    fn encoded_vectors_and_prefixes_match_logical_order() {
        let mut bytes = Vec::new();
        push_key(&mut bytes, &Value::Integer(i32::MIN));
        assert_eq!(bytes, [0, 0, 0, 0, 0]);
        bytes.clear();
        push_col_key(&mut bytes, &Value::Integer(7), false);
        assert_eq!(bytes, [0x80, 0, 0, 7]);
        assert_eq!(prefix_successor(&[0, 255, 255]).as_deref(), Some(&[1][..]));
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
    fn row_codec_round_trips_masks_columns_and_rejects_truncation() {
        let layout = nullable_layout(&[
            SqlType::Integer,
            SqlType::Text,
            SqlType::BigInt,
            SqlType::Boolean,
            SqlType::Bytea,
        ]);
        let row = [
            Value::Integer(-7),
            Value::Text("abc".into()),
            Value::Null,
            Value::Boolean(true),
            Value::Bytea(vec![0xff, 0]),
        ];
        let encoded = encode_row_with_layout(&row, &layout, usize::MAX).unwrap();
        assert_eq!(decode_row_with_layout(&encoded, &layout).unwrap(), row);

        let mut mask = ColumnMask::empty();
        mask.add(0);
        mask.add(3);
        let mut masked = Vec::new();
        decode_row_masked(&encoded, &layout, &mask, false, &mut masked).unwrap();
        assert_eq!(
            masked,
            [
                Value::Integer(-7),
                Value::Null,
                Value::Null,
                Value::Boolean(true),
                Value::Null,
            ]
        );

        let mut wide_mask = ColumnMask::empty();
        wide_mask.add(63);
        assert!(wide_mask.contains(63));
        assert!(!wide_mask.contains(64));

        // Embedded NUL inside TEXT is rejected during row and key validation.
        let mut nul_row = encoded.to_vec();
        let abc_pos = nul_row.windows(3).position(|w| w == b"abc").unwrap();
        nul_row[abc_pos + 1] = 0;
        assert!(validate_row_bytes(&nul_row, &layout).is_err());
        let mut nul_key = Vec::new();
        push_key(&mut nul_key, &Value::Bytea(vec![b'a', 0, b'b']));
        let mut slice = nul_key.as_slice();
        assert!(read_key(&mut slice, SqlType::Text).is_err());
        let mut slice = nul_key.as_slice();
        assert_eq!(
            read_key(&mut slice, SqlType::Bytea).unwrap(),
            Value::Bytea(vec![b'a', 0, b'b'])
        );

        for prefix in 0..encoded.len() {
            assert!(decode_row_with_layout(&encoded[..prefix], &layout).is_err());
        }
    }

    #[test]
    fn projected_fields_validate_unselected_text_and_handle_duplicates() {
        let layout = nullable_layout(&[
            SqlType::Integer,
            SqlType::Text,
            SqlType::BigInt,
            SqlType::Text,
        ]);
        let row = [
            Value::Integer(42),
            Value::Text("hello".into()),
            Value::BigInt(9001),
            Value::Text("world".into()),
        ];
        let encoded = encode_row_with_layout(&row, &layout, usize::MAX).unwrap();
        let fields =
            project_fields_with_layout(&encoded, &layout, false, &[(1, 0), (1, 2), (2, 1)])
                .unwrap();
        let row = crate::RowRef::from_encoded(&encoded, &fields);
        let values = row.values().collect::<Vec<_>>();
        assert_eq!(values.len(), 3);
        assert_eq!(values[0], ValueRef::Text("hello"));
        assert_eq!(values[1], ValueRef::BigInt(9001));
        assert_eq!(values[2], ValueRef::Text("hello"));

        // Corrupt UTF-8 in column 3 ("world"), which is NOT projected: untrusted projection must fail.
        let mut corrupt_bytes = encoded.as_slice().to_vec();
        let pos = corrupt_bytes
            .windows(5)
            .position(|w| w == b"world")
            .expect("payload contains world");
        corrupt_bytes[pos] = 0xff;
        assert!(project_fields_with_layout(&corrupt_bytes, &layout, false, &[(0, 0)]).is_err());
    }
}
