//! Point lookups, ordered scans, batched base-row fetches, and covering-index decoding.

use std::collections::VecDeque;

use super::StatementStats;
use crate::catalog::{Index, Table};
use crate::plan::{Access, AccessPath, KeyRange, Select};
use crate::storage::{
    PhysicalTable, RangeCursor, StorageBytes,
    codec::{
        ColumnMask, KeyBytes, decode_row_masked, decode_row_with_layout, push_col_key,
        read_col_key, validate_col_key_slice,
    },
};
use crate::txn::TxnView;
use crate::{Error, ErrorKind, Params, Result, Value};

const MAX_BATCH_KEYS: usize = 32;

// Leave space for the index cursor, keys and the current decoded row. Account
// for pins by logical payload length, independently of MMDB's block cache.
fn batch_key_limit(budget: usize, max_row_len: usize) -> usize {
    (budget / 4 / max_row_len.max(256)).clamp(1, MAX_BATCH_KEYS)
}

pub(super) fn row_key(table: &Table, row: &[Value]) -> KeyBytes {
    let mut key = KeyBytes::from_slice(&table.id.to_be_bytes());
    for &column in &table.primary.columns {
        push_col_key(&mut key, &row[column], false);
    }
    key
}

pub(super) fn index_prefix(table: &Table, index: &Index, row: &[Value]) -> KeyBytes {
    let mut key = KeyBytes::from_slice(&index.id.to_be_bytes());
    for &column in &index.columns {
        push_col_key(&mut key, &row[column], table.columns[column].nullable);
    }
    key
}

pub(super) fn index_key(table: &Table, index: &Index, row: &[Value], row_id: &[u8]) -> KeyBytes {
    let mut key = index_prefix(table, index, row);
    key.extend_from_slice(&row_id[8..]);
    key
}

fn missing_row() -> Error {
    Error::new(ErrorKind::Corrupt, "index entry refers to a missing row")
}

fn decode_components<'a>(
    bytes: &mut &'a [u8],
    table: &Table,
    columns: &[usize],
    mask: &ColumnMask,
    seen: &mut smallvec::SmallVec<[(usize, &'a [u8]); 8]>,
    row: &mut [Value],
) -> Result<bool> {
    let mut has_null = false;
    for &column in columns {
        let start = *bytes;
        let nullable = table.columns[column].nullable;
        let is_null = if mask.contains(column) {
            let value = read_col_key(bytes, table.types[column], nullable)?;
            let consumed = &start[..start.len() - bytes.len()];
            let is_null = value == Value::Null;
            if !is_null {
                if let Some((_, prev)) = seen.iter().find(|&&(c, _)| c == column) {
                    if *prev != consumed {
                        return Err(Error::new(
                            ErrorKind::Corrupt,
                            "index key repeats a column with different values",
                        ));
                    }
                } else {
                    seen.push((column, consumed));
                }
            }
            row[column] = value;
            is_null
        } else {
            let (consumed, is_null) = validate_col_key_slice(bytes, table.types[column], nullable)?;
            if !is_null {
                if let Some((_, prev)) = seen.iter().find(|&&(c, _)| c == column) {
                    if *prev != consumed {
                        return Err(Error::new(
                            ErrorKind::Corrupt,
                            "index key repeats a column with different values",
                        ));
                    }
                } else {
                    seen.push((column, consumed));
                }
            }
            is_null
        };
        has_null |= is_null;
    }
    Ok(has_null)
}

/// Validate an index entry's framing, UTF-8, repeated columns, and primary key
/// in place and return the encoded primary-key suffix without heap allocations.
pub(super) fn validate_and_extract_pk<'a>(
    table: &Table,
    index: &Index,
    key: &'a [u8],
    value: &'a [u8],
) -> Result<&'a [u8]> {
    let primary = if index.unique && !value.is_empty() {
        Some(value)
    } else {
        if !index.unique && !value.is_empty() {
            return Err(Error::new(ErrorKind::Corrupt, "index payload is not empty"));
        }
        None
    };
    validate_and_extract_pk_parts(table, index, key, primary, index.unique)
}

fn validate_and_extract_pk_parts<'a>(
    table: &Table,
    index: &Index,
    bytes: &'a [u8],
    primary: Option<&'a [u8]>,
    enforce_unique_null_split: bool,
) -> Result<&'a [u8]> {
    let Some(mut suffix) = bytes.strip_prefix(index.id.to_be_bytes().as_slice()) else {
        return Err(Error::new(ErrorKind::Corrupt, "invalid index identifier"));
    };
    let mut seen = smallvec::SmallVec::<[(usize, &[u8]); 8]>::new();
    let mut idx_has_null = false;
    for &column in &index.columns {
        let (consumed, is_null) = validate_col_key_slice(
            &mut suffix,
            table.types[column],
            table.columns[column].nullable,
        )?;
        idx_has_null |= is_null;
        if !is_null {
            if let Some((_, prev)) = seen.iter().find(|&&(c, _)| c == column) {
                if *prev != consumed {
                    return Err(Error::new(
                        ErrorKind::Corrupt,
                        "index key repeats a column with different values",
                    ));
                }
            } else {
                seen.push((column, consumed));
            }
        }
    }
    if primary.is_some() && !suffix.is_empty() {
        return Err(Error::new(
            ErrorKind::Corrupt,
            "trailing bytes in unique guard",
        ));
    }
    if enforce_unique_null_split {
        if primary.is_none() && !idx_has_null {
            return Err(Error::new(
                ErrorKind::Corrupt,
                "non-null unique index entry missing primary payload",
            ));
        }
        if primary.is_some() && idx_has_null {
            return Err(Error::new(
                ErrorKind::Corrupt,
                "null unique index entry has unexpected primary payload",
            ));
        }
    }
    let pk = primary.unwrap_or(suffix);
    let mut input = pk;
    for &column in &table.primary.columns {
        let (consumed, is_null) = validate_col_key_slice(&mut input, table.types[column], false)?;
        if is_null {
            return Err(Error::new(
                ErrorKind::Corrupt,
                "malformed primary key in index entry",
            ));
        }
        if let Some((_, prev)) = seen.iter().find(|&&(c, _)| c == column)
            && *prev != consumed
        {
            return Err(Error::new(
                ErrorKind::Corrupt,
                "index key repeats a column with different values",
            ));
        }
        seen.push((column, consumed));
    }
    if !input.is_empty() {
        return Err(Error::new(
            ErrorKind::Corrupt,
            "malformed primary key in index entry",
        ));
    }
    Ok(pk)
}

pub(super) fn decode_index_entry(
    table: &Table,
    index: &Index,
    key: &[u8],
    value: &[u8],
) -> Result<(Vec<Value>, Vec<u8>)> {
    let mut row = Vec::new();
    let primary =
        decode_index_entry_masked(table, index, key, value, &ColumnMask::all(), &mut row)?;
    let mut row_id = table.id.to_be_bytes().to_vec();
    row_id.extend_from_slice(primary);
    Ok((row, row_id))
}

fn decode_index_entry_masked<'a>(
    table: &Table,
    index: &Index,
    key: &'a [u8],
    value: &'a [u8],
    mask: &ColumnMask,
    row: &mut Vec<Value>,
) -> Result<&'a [u8]> {
    let primary = if index.unique && !value.is_empty() {
        Some(value)
    } else {
        if !index.unique && !value.is_empty() {
            return Err(Error::new(ErrorKind::Corrupt, "index payload is not empty"));
        }
        None
    };
    let (pk, has_null) = decode_index_masked(table, index, key, primary, mask, row)?;
    if index.unique {
        if primary.is_none() && !has_null {
            return Err(Error::new(
                ErrorKind::Corrupt,
                "non-null unique index entry missing primary payload",
            ));
        }
        if primary.is_some() && has_null {
            return Err(Error::new(
                ErrorKind::Corrupt,
                "null unique index entry has unexpected primary payload",
            ));
        }
    }
    Ok(pk)
}

fn decode_index_masked<'a>(
    table: &Table,
    index: &Index,
    bytes: &'a [u8],
    primary: Option<&'a [u8]>,
    mask: &ColumnMask,
    row: &mut Vec<Value>,
) -> Result<(&'a [u8], bool)> {
    let Some(mut suffix) = bytes.strip_prefix(index.id.to_be_bytes().as_slice()) else {
        return Err(Error::new(ErrorKind::Corrupt, "invalid index identifier"));
    };
    if row.len() == table.columns.len() {
        for &column in &index.columns {
            row[column] = Value::Null;
        }
        for &column in &table.primary.columns {
            row[column] = Value::Null;
        }
    } else {
        row.clear();
        row.resize(table.columns.len(), Value::Null);
    }
    let mut seen = smallvec::SmallVec::<[(usize, &[u8]); 8]>::new();
    let idx_has_null = decode_components(&mut suffix, table, &index.columns, mask, &mut seen, row)?;
    if primary.is_some() && !suffix.is_empty() {
        return Err(Error::new(
            ErrorKind::Corrupt,
            "trailing bytes in unique guard",
        ));
    }
    let pk = primary.unwrap_or(suffix);
    let mut input = pk;
    let pk_has_null = decode_components(
        &mut input,
        table,
        &table.primary.columns,
        mask,
        &mut seen,
        row,
    )?;
    if !input.is_empty() || pk_has_null {
        return Err(Error::new(
            ErrorKind::Corrupt,
            "malformed primary key in index entry",
        ));
    }
    Ok((pk, idx_has_null))
}

pub(super) fn get_row(
    txn: &TxnView,
    table: &Table,
    key: &[u8],
    stats: &mut StatementStats,
) -> Result<Option<Vec<Value>>> {
    stats.row_gets += 1;
    txn.with_value(PhysicalTable::Rows, key, |value| {
        value
            .map(|bytes| decode_row_with_layout(bytes, &table.layout))
            .transpose()
    })
}

pub(super) fn get_row_bounded(
    txn: &TxnView,
    table: &Table,
    key: &[u8],
    budget: usize,
    stats: &mut StatementStats,
) -> Result<Option<Vec<Value>>> {
    stats.row_gets += 1;
    txn.with_value(PhysicalTable::Rows, key, |value| {
        value
            .map(|bytes| {
                super::budget(bytes.len(), budget)?;
                decode_row_with_layout(bytes, &table.layout)
            })
            .transpose()
    })
}

pub(super) struct SourceScan {
    state: State,
}

enum State {
    Empty,
    Point(KeyBytes),
    Range(Box<RangeCursor>),
    /// Read-only uncovered secondary-index scan batching base-row lookups via
    /// MMDB's `get_many_pinned` (up to 32 keys per call) in exact index order.
    BatchedIndex {
        range: Box<RangeCursor>,
        pending: VecDeque<Option<StorageBytes>>,
        /// Deferred candidate error so earlier qualifying rows in the batch are
        /// delivered in order before surfacing a later row's error.
        deferred_error: Option<Error>,
        batch_size: usize,
        max_row_len: usize,
        exhausted: bool,
    },
}

impl SourceScan {
    pub(super) fn new(
        txn: &TxnView,
        table: &Table,
        access: &Access,
        outer: &[Value],
        params: Params<'_>,
        stats: &mut StatementStats,
    ) -> Result<Self> {
        let state = match access.range(table, outer, params)? {
            KeyRange::Empty => State::Empty,
            KeyRange::Point(key) => State::Point(key),
            KeyRange::Range { lower, upper } => {
                let physical = match access.path {
                    AccessPath::RowRange => {
                        stats.row_scans += 1;
                        PhysicalTable::Rows
                    }
                    AccessPath::IndexRange(_) => {
                        stats.index_scans += 1;
                        PhysicalTable::Indexes
                    }
                    _ => {
                        return Err(Error::new(
                            ErrorKind::InvalidState,
                            "range for point access",
                        ));
                    }
                };
                let cursor = Box::new(RangeCursor::new(
                    txn.native()?,
                    physical,
                    lower,
                    upper,
                    access.reverse,
                )?);
                if txn.is_read_only()
                    && !access.covered
                    && matches!(access.path, AccessPath::IndexRange(_))
                    && let Some(max_row_len) = table.layout.max_fixed_row_len()
                {
                    State::BatchedIndex {
                        range: cursor,
                        pending: VecDeque::new(),
                        deferred_error: None,
                        batch_size: 4,
                        max_row_len,
                        exhausted: false,
                    }
                } else {
                    State::Range(cursor)
                }
            }
        };
        Ok(Self { state })
    }

    pub(super) fn next(
        &mut self,
        txn: &TxnView,
        table: &Table,
        access: &Access,
        budget: usize,
        stats: &mut StatementStats,
    ) -> Result<Option<Vec<Value>>> {
        let mut row = Vec::new();
        Ok(self
            .next_into(
                txn,
                table,
                access,
                &ColumnMask::all(),
                budget,
                stats,
                &mut row,
            )?
            .then_some(row))
    }

    /// Consume a single-source SELECT, preserving the transaction's read dependencies
    /// on the ordinary path for a read-write transaction.
    ///
    /// When `remaining` is `Some(n)`, batched base-row fetches are capped at
    /// `min(32, n)`, mathematically guaranteeing zero overfetch past `OFFSET + LIMIT`.
    ///
    /// `retained` is owned working data that the caller already holds live
    /// (owned parameters, a retained projection, pending groups, or buffered output).
    /// Any previous decoded candidate in `row` is released before reading the next
    /// storage entry, and every candidate is charged together with `retained`.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn next_matching(
        &mut self,
        txn: &TxnView,
        select: &Select,
        access: &Access,
        mask: &ColumnMask,
        params: Params<'_>,
        stats: &mut StatementStats,
        remaining: Option<usize>,
        retained: usize,
        row: &mut Vec<Value>,
    ) -> Result<bool> {
        let table = &select.sources[0].table;
        let limit = txn.statement_limit();
        let scan_budget = limit.saturating_sub(retained);
        if let State::BatchedIndex {
            range,
            pending,
            deferred_error,
            batch_size,
            max_row_len,
            exhausted,
        } = &mut self.state
        {
            let AccessPath::IndexRange(index) = &access.path else {
                unreachable!()
            };
            let budget_cap = batch_key_limit(scan_budget, *max_row_len);
            loop {
                // Release any previously decoded row before refilling or
                // decoding the next pending base row so dead payloads do not
                // coexist with storage bytes or index-filter scratch.
                row.clear();
                if pending.is_empty() {
                    if let Some(err) = deferred_error.take() {
                        return Err(err);
                    }
                    if *exhausted {
                        return Ok(false);
                    }
                    let cap = match remaining {
                        Some(0) => return Ok(false),
                        Some(r) => r.min(budget_cap),
                        None => {
                            let cur = (*batch_size).min(budget_cap);
                            *batch_size = (*batch_size * 2).min(MAX_BATCH_KEYS);
                            cur
                        }
                    };
                    refill_batched_index(
                        range,
                        txn,
                        table,
                        index,
                        scan_budget,
                        stats,
                        cap,
                        access.index_residual.then_some((select, params)),
                        row,
                        pending,
                        deferred_error,
                        exhausted,
                    )?;
                    if pending.is_empty() {
                        if let Some(err) = deferred_error.take() {
                            return Err(err);
                        }
                        return Ok(false);
                    }
                }
                let Some(bytes) = pending.pop_front().unwrap() else {
                    return Err(missing_row());
                };
                super::budget(bytes.as_slice().len().saturating_add(retained), limit)?;
                let trusted = bytes.is_validated_for(table.id);
                decode_row_masked(bytes.as_slice(), &table.layout, mask, trusted, row)?;
                if !trusted {
                    bytes.mark_validated_for(table.id);
                }
                super::budget(super::row_size(row)?.saturating_add(retained), limit)?;
                if access.exact_predicate
                    || access.index_residual
                    || super::query::matches_predicate(select, row, params)?
                {
                    return Ok(true);
                }
            }
        }
        if access.index_residual && txn.is_read_only() {
            let State::Range(range) = &mut self.state else {
                // NULL bounds can make a planned index range empty.
                debug_assert!(matches!(self.state, State::Empty));
                row.clear();
                return Ok(false);
            };
            loop {
                row.clear();
                let Some(accepted) = range.next(txn.native()?, scan_budget, |key, value| {
                    filtered_index_row(
                        txn, select, access, mask, params, key, value, retained, stats, row,
                    )
                })?
                else {
                    break;
                };
                if accepted {
                    super::budget(super::row_size(row)?.saturating_add(retained), limit)?;
                    return Ok(true);
                }
            }
        } else {
            while self.next_into(txn, table, access, mask, scan_budget, stats, row)? {
                super::budget(super::row_size(row)?.saturating_add(retained), limit)?;
                if access.exact_predicate || super::query::matches_predicate(select, row, params)? {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn next_into(
        &mut self,
        txn: &TxnView,
        table: &Table,
        access: &Access,
        mask: &ColumnMask,
        budget: usize,
        stats: &mut StatementStats,
        row: &mut Vec<Value>,
    ) -> Result<bool> {
        // Release any previous decoded row before reading or validating the
        // next encoded entry so dead payloads do not coexist with storage bytes.
        row.clear();
        match &mut self.state {
            State::Empty => Ok(false),
            State::Point(_) => {
                let State::Point(key) = std::mem::replace(&mut self.state, State::Empty) else {
                    unreachable!()
                };
                match &access.path {
                    AccessPath::PrimaryPoint => {
                        get_row_into(txn, table, &key, mask, budget, row, stats)
                    }
                    AccessPath::UniquePoint(index) => {
                        stats.unique_gets += 1;
                        txn.with_value(PhysicalTable::Indexes, &key, |value| {
                            let Some(primary) = value else {
                                return Ok(false);
                            };
                            super::budget(key.len().saturating_add(primary.len()), budget)?;
                            if access.covered {
                                decode_index_masked(table, index, &key, Some(primary), mask, row)?;
                                super::budget(super::row_size(row)?, budget)?;
                            } else {
                                let pk = validate_and_extract_pk_parts(
                                    table,
                                    index,
                                    &key,
                                    Some(primary),
                                    false,
                                )?;
                                fetch_primary(txn, table, pk, mask, budget, row, stats)?;
                            }
                            Ok(true)
                        })
                    }
                    _ => Err(Error::new(
                        ErrorKind::InvalidState,
                        "point for range access",
                    )),
                }
            }
            State::BatchedIndex {
                range,
                pending,
                deferred_error,
                batch_size,
                max_row_len,
                exhausted,
            } => {
                let AccessPath::IndexRange(index) = &access.path else {
                    return Err(Error::new(
                        ErrorKind::InvalidState,
                        "batched index state without index path",
                    ));
                };
                if pending.is_empty() {
                    if let Some(err) = deferred_error.take() {
                        return Err(err);
                    }
                    if *exhausted {
                        return Ok(false);
                    }
                    let budget_cap = batch_key_limit(budget, *max_row_len);
                    let cap = (*batch_size).min(budget_cap);
                    *batch_size = (*batch_size * 2).min(MAX_BATCH_KEYS);
                    refill_batched_index(
                        range,
                        txn,
                        table,
                        index,
                        budget,
                        stats,
                        cap,
                        None,
                        row,
                        pending,
                        deferred_error,
                        exhausted,
                    )?;
                    if pending.is_empty() {
                        if let Some(err) = deferred_error.take() {
                            return Err(err);
                        }
                        return Ok(false);
                    }
                }
                let Some(bytes) = pending.pop_front().unwrap() else {
                    return Err(missing_row());
                };
                super::budget(bytes.as_slice().len(), budget)?;
                let trusted = bytes.is_validated_for(table.id);
                decode_row_masked(bytes.as_slice(), &table.layout, mask, trusted, row)?;
                if !trusted {
                    bytes.mark_validated_for(table.id);
                }
                Ok(true)
            }
            State::Range(range) => {
                let item = match &access.path {
                    AccessPath::RowRange => range.next(txn.native()?, budget, |_, bytes| {
                        stats.row_visits += 1;
                        super::budget(bytes.len(), budget)?;
                        decode_row_masked(bytes, &table.layout, mask, false, row)
                    }),
                    AccessPath::IndexRange(index) => {
                        range.next(txn.native()?, budget, |key, value| {
                            stats.index_visits += 1;
                            super::budget(key.len().saturating_add(value.len()), budget)?;
                            if access.covered {
                                decode_index_entry_masked(table, index, key, value, mask, row)?;
                                super::budget(super::row_size(row)?, budget)?;
                            } else {
                                let pk = validate_and_extract_pk(table, index, key, value)?;
                                fetch_primary(txn, table, pk, mask, budget, row, stats)?;
                            }
                            Ok(())
                        })
                    }
                    _ => {
                        return Err(Error::new(
                            ErrorKind::InvalidState,
                            "range for point access",
                        ));
                    }
                }?;
                Ok(item.is_some())
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn refill_batched_index(
    range: &mut RangeCursor,
    txn: &TxnView,
    table: &Table,
    index: &Index,
    budget: usize,
    stats: &mut StatementStats,
    cap: usize,
    filter: Option<(&Select, Params<'_>)>,
    scratch: &mut Vec<Value>,
    pending: &mut VecDeque<Option<StorageBytes>>,
    deferred_error: &mut Option<Error>,
    exhausted: &mut bool,
) -> Result<()> {
    let mut keys = smallvec::SmallVec::<[KeyBytes; MAX_BATCH_KEYS]>::new();
    let table_prefix = table.id.to_be_bytes();
    let byte_cap = (budget / 4).max(1);
    let mut batch_bytes = 0usize;
    while keys.len() < cap {
        let step = range.next(txn.native()?, budget, |key, value| {
            stats.index_visits += 1;
            super::budget(key.len().saturating_add(value.len()), budget)?;
            let pk = if let Some((select, params)) = filter {
                scratch.clear();
                let pk = decode_index_entry_masked(
                    table,
                    index,
                    key,
                    value,
                    &ColumnMask::all(),
                    scratch,
                )?;
                super::budget(super::row_size(scratch)?, budget)?;
                let matched = super::query::matches_predicate(select, scratch, params)?;
                scratch.clear();
                if !matched {
                    return Ok(None);
                }
                pk
            } else {
                validate_and_extract_pk(table, index, key, value)?
            };
            let mut row_id = KeyBytes::from_slice(&table_prefix);
            row_id.extend_from_slice(pk);
            Ok(Some(row_id))
        });
        match step {
            Ok(Some(Some(row_id))) => {
                // Account for both `keys` and the physical key buffer built by `read_many_pinned`.
                let key_cost = row_id
                    .len()
                    .saturating_mul(2)
                    .saturating_add(size_of::<KeyBytes>() * 2 + 64);
                if keys.is_empty() {
                    super::budget(row_id.len(), budget)?;
                }
                keys.push(row_id);
                batch_bytes = batch_bytes.saturating_add(key_cost);
                if batch_bytes >= byte_cap {
                    break;
                }
            }
            Ok(Some(None)) => {}
            Ok(None) => {
                *exhausted = true;
                break;
            }
            Err(err) => {
                if keys.is_empty() {
                    return Err(err);
                }
                *deferred_error = Some(err);
                break;
            }
        }
    }
    if !keys.is_empty() {
        stats.row_gets += keys.len() as u64;
        let fetched = txn.native()?.read_many_pinned(PhysicalTable::Rows, &keys)?;
        pending.extend(fetched);
    }
    Ok(())
}

fn get_row_into(
    txn: &TxnView,
    table: &Table,
    key: &[u8],
    mask: &ColumnMask,
    budget: usize,
    row: &mut Vec<Value>,
    stats: &mut StatementStats,
) -> Result<bool> {
    stats.row_gets += 1;
    txn.with_value(PhysicalTable::Rows, key, |value| {
        if let Some(value) = value {
            super::budget(value.len(), budget)?;
            decode_row_masked(value, &table.layout, mask, false, row)?;
            Ok(true)
        } else {
            Ok(false)
        }
    })
}

fn fetch_primary(
    txn: &TxnView,
    table: &Table,
    primary: &[u8],
    mask: &ColumnMask,
    budget: usize,
    row: &mut Vec<Value>,
    stats: &mut StatementStats,
) -> Result<()> {
    let mut row_id = KeyBytes::from_slice(&table.id.to_be_bytes());
    row_id.extend_from_slice(primary);
    if !get_row_into(txn, table, &row_id, mask, budget, row, stats)? {
        return Err(missing_row());
    }
    Ok(())
}

/// Evaluate the entire residual on columns present in the index key. Only a
/// qualifying candidate needs its base row for projection or sorting.
#[allow(clippy::too_many_arguments)]
fn filtered_index_row(
    txn: &TxnView,
    select: &Select,
    access: &Access,
    mask: &ColumnMask,
    params: Params<'_>,
    key: &[u8],
    value: &[u8],
    retained: usize,
    stats: &mut StatementStats,
    row: &mut Vec<Value>,
) -> Result<bool> {
    let AccessPath::IndexRange(index) = &access.path else {
        unreachable!()
    };
    let table = &select.sources[0].table;
    let limit = txn.statement_limit();
    stats.index_visits += 1;
    // Release any previously fetched base-row payloads before validating the
    // next index entry so stale values neither stay live nor get charged.
    row.clear();
    super::budget(
        key.len()
            .saturating_add(value.len())
            .saturating_add(retained),
        limit,
    )?;
    let primary = decode_index_entry_masked(table, index, key, value, &ColumnMask::all(), row)?;
    super::budget(super::row_size(row)?.saturating_add(retained), limit)?;
    if !super::query::matches_predicate(select, row, params)? {
        row.clear();
        return Ok(false);
    }
    // Release decoded index columns before fetching and validating the base
    // row; `primary` borrows from the encoded index entry, not from `row`.
    row.clear();
    fetch_primary(
        txn,
        table,
        primary,
        mask,
        limit.saturating_sub(retained),
        row,
        stats,
    )?;
    Ok(true)
}

/// Outcome of inspecting one row in [`visit_range`].
pub(super) enum VisitStep {
    /// Row did not qualify (filtered out by a residual predicate).
    Skip,
    /// Row qualified and counted toward `OFFSET + LIMIT`; continue scanning.
    Accepted,
    /// Required output count reached; stop scanning immediately.
    Stop,
}

/// A scoped native scan amortizes cursor setup and avoids detached guard
/// references when the plan can consume a bounded range in one call.
///
/// `retained` is the caller's live output reservation. The previous decoded
/// row is released before each candidate is validated, and every candidate is
/// charged beside `retained` (including candidates rejected by an index-side
/// residual before the visit closure runs).
#[allow(clippy::too_many_arguments)]
pub(super) fn visit_range(
    txn: &TxnView,
    select: &Select,
    access: &Access,
    mask: &ColumnMask,
    params: Params<'_>,
    stats: &mut StatementStats,
    physical_limit: Option<usize>,
    qualifying_limit: Option<usize>,
    retained: usize,
    mut visit: impl FnMut(&[Value]) -> Result<VisitStep>,
) -> Result<()> {
    use std::ops::Bound;
    let table = &select.sources[0].table;
    let limit = txn.statement_limit();
    let scan_budget = limit.saturating_sub(retained);
    let range = access.range(table, &[], params)?;
    let KeyRange::Range { lower, upper } = range else {
        if matches!(range, KeyRange::Empty) {
            return Ok(());
        }
        return Err(Error::new(ErrorKind::InvalidState, "expected a range"));
    };
    let bounds = (
        Bound::Included(lower.as_slice()),
        upper.as_deref().map_or(Bound::Unbounded, Bound::Excluded),
    );
    let mut row = Vec::with_capacity(table.columns.len());
    match &access.path {
        AccessPath::RowRange => {
            stats.row_scans += 1;
            txn.visit(PhysicalTable::Rows, bounds, access.reverse, |_, value| {
                stats.row_visits += 1;
                row.clear();
                super::budget(value.len().saturating_add(retained), limit)?;
                decode_row_masked(value, &table.layout, mask, false, &mut row)?;
                Ok(!matches!(visit(&row)?, VisitStep::Stop))
            })
        }
        AccessPath::IndexRange(index) => {
            stats.index_scans += 1;
            if !access.covered
                && txn.is_read_only()
                && let Some(max_row_len) = table.layout.max_fixed_row_len()
            {
                let mut cursor = RangeCursor::new(
                    txn.native()?,
                    PhysicalTable::Indexes,
                    lower,
                    upper,
                    access.reverse,
                )?;
                let mut pending = VecDeque::new();
                let mut deferred_error = None;
                let mut exhausted = false;
                let mut remaining = qualifying_limit;
                let mut batch_size = 4usize;
                let budget_cap = batch_key_limit(scan_budget, max_row_len);
                loop {
                    row.clear();
                    if pending.is_empty() {
                        if let Some(err) = deferred_error.take() {
                            return Err(err);
                        }
                        if exhausted {
                            return Ok(());
                        }
                        let cap = match remaining {
                            Some(0) => return Ok(()),
                            Some(r) => r.min(budget_cap),
                            None => {
                                let cur = batch_size.min(budget_cap);
                                batch_size = (batch_size * 2).min(MAX_BATCH_KEYS);
                                cur
                            }
                        };
                        refill_batched_index(
                            &mut cursor,
                            txn,
                            table,
                            index,
                            scan_budget,
                            stats,
                            cap,
                            access.index_residual.then_some((select, params)),
                            &mut row,
                            &mut pending,
                            &mut deferred_error,
                            &mut exhausted,
                        )?;
                        if pending.is_empty() {
                            if let Some(err) = deferred_error.take() {
                                return Err(err);
                            }
                            return Ok(());
                        }
                    }
                    let Some(bytes) = pending.pop_front().unwrap() else {
                        return Err(missing_row());
                    };
                    super::budget(bytes.as_slice().len().saturating_add(retained), limit)?;
                    let trusted = bytes.is_validated_for(table.id);
                    decode_row_masked(bytes.as_slice(), &table.layout, mask, trusted, &mut row)?;
                    if !trusted {
                        bytes.mark_validated_for(table.id);
                    }
                    match visit(&row)? {
                        VisitStep::Skip => {}
                        VisitStep::Accepted => {
                            if let Some(r) = &mut remaining {
                                *r = r.saturating_sub(1);
                                if *r == 0 {
                                    return Ok(());
                                }
                            }
                        }
                        VisitStep::Stop => return Ok(()),
                    }
                }
            }
            if access.index_residual && txn.is_read_only() {
                return txn.visit(
                    PhysicalTable::Indexes,
                    bounds,
                    access.reverse,
                    |key, value| {
                        if filtered_index_row(
                            txn, select, access, mask, params, key, value, retained, stats,
                            &mut row,
                        )? {
                            let cont = !matches!(visit(&row)?, VisitStep::Stop);
                            row.clear();
                            Ok(cont)
                        } else {
                            Ok(true)
                        }
                    },
                );
            }
            let read = |key: &[u8], value: &[u8]| {
                stats.index_visits += 1;
                row.clear();
                super::budget(
                    key.len()
                        .saturating_add(value.len())
                        .saturating_add(retained),
                    limit,
                )?;
                if access.covered {
                    decode_index_entry_masked(table, index, key, value, mask, &mut row)?;
                    super::budget(super::row_size(&row)?.saturating_add(retained), limit)?;
                } else {
                    let primary = validate_and_extract_pk(table, index, key, value)?;
                    fetch_primary(txn, table, primary, mask, scan_budget, &mut row, stats)?;
                }
                Ok(!matches!(visit(&row)?, VisitStep::Stop))
            };
            if let Some(count) = physical_limit {
                txn.native()?.visit_bounded(
                    PhysicalTable::Indexes,
                    bounds,
                    access.reverse,
                    count,
                    read,
                )
            } else {
                txn.visit(PhysicalTable::Indexes, bounds, access.reverse, read)
            }
        }
        _ => Err(Error::new(ErrorKind::InvalidState, "expected a scan plan")),
    }
}
