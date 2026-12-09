//! Point lookups, ordered scans, batched base-row fetches, and covering-index decoding.

use std::collections::VecDeque;

use super::StatementStats;
use crate::catalog::{Index, Table};
use crate::plan::{Access, AccessPath, KeyRange, Select};
use crate::storage::{
    PhysicalTable, RangeCursor, StorageBytes,
    codec::{
        ColumnMask, KeyBytes, decode_row_masked, decode_row_with_layout, masked_owned_size,
        push_col_key, read_col_key, validate_col_key_slice, validate_row_bytes,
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
    extra_live: usize,
    budget: usize,
    stats: &mut StatementStats,
) -> Result<Option<Vec<Value>>> {
    stats.row_gets += 1;
    // Charge the caller's live key state before the lookup so a miss is bounded
    // too; the same charge stays live beside the encoded and decoded row.
    super::budget(extra_live, budget)?;
    txn.with_value(PhysicalTable::Rows, key, |value| {
        value
            .map(|bytes| {
                // Charge the caller's keys and the encoded entry before decoding,
                // then charge the owned decoded row beside the same keys. When
                // lookup keys are retained the borrowed encoded entry is still
                // live with them, so the decoded check includes it too.
                super::budget(bytes.len().saturating_add(extra_live), budget)?;
                let decoded = decode_row_with_layout(bytes, &table.layout)?;
                super::budget(
                    super::row_size(&decoded)?
                        .saturating_add(if extra_live > 0 { bytes.len() } else { 0 })
                        .saturating_add(extra_live),
                    budget,
                )?;
                Ok(decoded)
            })
            .transpose()
    })
}

/// The planned source and the execution inputs needed to decode its rows.
pub(super) struct SourceContext<'a> {
    pub(super) txn: &'a TxnView,
    pub(super) table: &'a Table,
    pub(super) access: &'a Access,
    pub(super) mask: &'a ColumnMask,
    pub(super) params: Params<'a>,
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
    BatchedIndex(Box<BatchedIndex>),
}

/// Read-only uncovered secondary-index scan that batches base-row lookups via
/// MMDB's `get_many_pinned` (up to 32 keys per call) in exact index order.
struct BatchedIndex {
    range: RangeCursor,
    pending: VecDeque<Option<StorageBytes>>,
    /// Deferred candidate error so earlier qualifying rows in the batch are
    /// delivered in order before surfacing a later row's error.
    deferred_error: Option<Error>,
    batch_size: usize,
    max_row_len: usize,
    exhausted: bool,
}

/// Live decode allowance for a [`SourceScan`]. When deeper join hash tables can
/// be traded for nested-loop replay, `release` drops those tables and returns
/// the expanded allowance *before* any candidate allocation occurs.
pub(super) struct DecodeBudget<'a> {
    current: usize,
    release: Option<&'a mut dyn FnMut() -> usize>,
}

impl<'a> DecodeBudget<'a> {
    pub(super) fn fixed(limit: usize) -> Self {
        Self {
            current: limit,
            release: None,
        }
    }

    pub(super) fn expandable(limit: usize, release: &'a mut dyn FnMut() -> usize) -> Self {
        Self {
            current: limit,
            release: Some(release),
        }
    }

    pub(super) fn limit(&self) -> usize {
        self.current
    }

    /// Drop releasable deeper hash tables if `needed` exceeds the current live
    /// allowance, without failing if `needed` is only a conservative upper bound.
    fn prepare_for(&mut self, needed: usize) {
        if needed > self.current
            && let Some(release) = self.release.as_deref_mut()
        {
            self.current = release();
            self.release = None;
        }
    }

    /// Ensure `needed` fits within the live decode allowance, releasing deeper
    /// hash tables first when available.
    pub(super) fn reserve(&mut self, needed: usize) -> Result<()> {
        self.prepare_for(needed);
        super::budget(needed, self.current)
    }
}

/// One refill request for a [`BatchedIndex`] scan.
struct BatchFetch<'a> {
    index: &'a Index,
    cap: usize,
    filter: Option<&'a Select>,
}

impl BatchedIndex {
    /// Read up to `fetch.cap` index entries, optionally filtering them with the
    /// index-side residual, and append the matching base-row keys to `pending`.
    fn refill(
        &mut self,
        ctx: &SourceContext<'_>,
        fetch: &BatchFetch<'_>,
        budget: &mut DecodeBudget<'_>,
        stats: &mut StatementStats,
        scratch: &mut Vec<Value>,
    ) -> Result<()> {
        let BatchFetch { index, cap, filter } = *fetch;
        let mut keys = smallvec::SmallVec::<[KeyBytes; MAX_BATCH_KEYS]>::new();
        let table_prefix = ctx.table.id.to_be_bytes();
        let mut batch_bytes = 0usize;
        while keys.len() < cap {
            let step = self.range.next_with(
                ctx.txn.native()?,
                budget,
                |b, len| b.reserve(len),
                |b, key, value| {
                    stats.index_visits += 1;
                    let entry_len = key.len().saturating_add(value.len());
                    b.reserve(entry_len)?;
                    let pk = if let Some(select) = filter {
                        scratch.clear();
                        let decoded_upper = entry_len.saturating_add(
                            ctx.table.columns.len().saturating_mul(size_of::<Value>()),
                        );
                        b.prepare_for(decoded_upper);
                        let pk = decode_index_entry_masked(
                            ctx.table,
                            index,
                            key,
                            value,
                            &ColumnMask::all(),
                            scratch,
                        )?;
                        b.reserve(super::row_size(scratch)?)?;
                        let matched = super::query::matches_predicate(select, scratch, ctx.params)?;
                        scratch.clear();
                        if !matched {
                            return Ok(None);
                        }
                        pk
                    } else {
                        validate_and_extract_pk(ctx.table, index, key, value)?
                    };
                    let mut row_id = KeyBytes::from_slice(&table_prefix);
                    row_id.extend_from_slice(pk);
                    Ok(Some(row_id))
                },
            );
            match step {
                Ok(Some(Some(row_id))) => {
                    // Account for both `keys` and the physical key buffer built by `read_many_pinned`.
                    let key_cost = row_id
                        .len()
                        .saturating_mul(2)
                        .saturating_add(size_of::<KeyBytes>() * 2 + 64);
                    if keys.is_empty() {
                        budget.reserve(row_id.len())?;
                    }
                    let byte_cap = (budget.limit() / 4).max(1);
                    keys.push(row_id);
                    batch_bytes = batch_bytes.saturating_add(key_cost);
                    if batch_bytes >= byte_cap {
                        break;
                    }
                }
                Ok(Some(None)) => {}
                Ok(None) => {
                    self.exhausted = true;
                    break;
                }
                Err(err) => {
                    if keys.is_empty() {
                        return Err(err);
                    }
                    self.deferred_error = Some(err);
                    break;
                }
            }
        }
        if !keys.is_empty() {
            stats.row_gets += keys.len() as u64;
            let fetched = ctx
                .txn
                .native()?
                .read_many_pinned(PhysicalTable::Rows, &keys)?;
            self.pending.extend(fetched);
        }
        Ok(())
    }
}

impl SourceScan {
    pub(super) fn new(
        txn: &TxnView,
        table: &Table,
        access: &Access,
        outer: &[Value],
        params: Params<'_>,
        limit: usize,
        stats: &mut StatementStats,
    ) -> Result<Self> {
        Self::new_with_budget(
            txn,
            table,
            access,
            outer,
            params,
            &mut DecodeBudget::fixed(limit),
            stats,
        )
    }

    pub(super) fn new_with_budget(
        txn: &TxnView,
        table: &Table,
        access: &Access,
        outer: &[Value],
        params: Params<'_>,
        budget: &mut DecodeBudget<'_>,
        stats: &mut StatementStats,
    ) -> Result<Self> {
        let state = match access
            .range_with_budget(table, outer, params, |needed| budget.reserve(needed))?
        {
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
                let cursor =
                    RangeCursor::new(txn.native()?, physical, lower, upper, access.reverse)?;
                if txn.is_read_only()
                    && !access.covered
                    && matches!(access.path, AccessPath::IndexRange(_))
                    && let Some(max_row_len) = table.layout.max_fixed_row_len()
                {
                    State::BatchedIndex(Box::new(BatchedIndex {
                        range: cursor,
                        pending: VecDeque::new(),
                        deferred_error: None,
                        batch_size: 4,
                        max_row_len,
                        exhausted: false,
                    }))
                } else {
                    State::Range(Box::new(cursor))
                }
            }
        };
        Ok(Self { state })
    }

    pub(super) fn next(
        &mut self,
        ctx: &SourceContext<'_>,
        budget: usize,
        stats: &mut StatementStats,
    ) -> Result<Option<Vec<Value>>> {
        let mut row = Vec::new();
        Ok(self.next_into(ctx, budget, stats, &mut row)?.then_some(row))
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
    pub(super) fn next_matching(
        &mut self,
        ctx: &SourceContext<'_>,
        select: &Select,
        stats: &mut StatementStats,
        remaining: Option<usize>,
        retained: usize,
        row: &mut Vec<Value>,
    ) -> Result<bool> {
        let table = ctx.table;
        let limit = ctx.txn.statement_limit();
        let scan_budget = limit.saturating_sub(retained);
        if let State::BatchedIndex(batched) = &mut self.state {
            let AccessPath::IndexRange(index) = &ctx.access.path else {
                unreachable!()
            };
            let budget_cap = batch_key_limit(scan_budget, batched.max_row_len);
            loop {
                // Release any previously decoded row before refilling or
                // decoding the next pending base row so dead payloads do not
                // coexist with storage bytes or index-filter scratch.
                row.clear();
                if batched.pending.is_empty() {
                    if let Some(err) = batched.deferred_error.take() {
                        return Err(err);
                    }
                    if batched.exhausted {
                        return Ok(false);
                    }
                    let cap = match remaining {
                        Some(0) => return Ok(false),
                        Some(r) => r.min(budget_cap),
                        None => {
                            let cur = batched.batch_size.min(budget_cap);
                            batched.batch_size = (batched.batch_size * 2).min(MAX_BATCH_KEYS);
                            cur
                        }
                    };
                    let mut refill_budget = DecodeBudget::fixed(scan_budget);
                    batched.refill(
                        ctx,
                        &BatchFetch {
                            index,
                            cap,
                            filter: ctx.access.index_residual.then_some(select),
                        },
                        &mut refill_budget,
                        stats,
                        row,
                    )?;
                    if batched.pending.is_empty() {
                        if let Some(err) = batched.deferred_error.take() {
                            return Err(err);
                        }
                        return Ok(false);
                    }
                }
                let Some(bytes) = batched.pending.pop_front().unwrap() else {
                    return Err(missing_row());
                };
                super::budget(bytes.as_slice().len().saturating_add(retained), limit)?;
                let trusted = bytes.is_validated_for(table.id);
                decode_row_masked(bytes.as_slice(), &table.layout, ctx.mask, trusted, row)?;
                if !trusted {
                    bytes.mark_validated_for(table.id);
                }
                super::budget(super::row_size(row)?.saturating_add(retained), limit)?;
                if ctx.access.exact_predicate
                    || ctx.access.index_residual
                    || super::query::matches_predicate(select, row, ctx.params)?
                {
                    return Ok(true);
                }
            }
        }
        if ctx.access.index_residual && ctx.txn.is_read_only() {
            let State::Range(range) = &mut self.state else {
                // NULL bounds can make a planned index range empty.
                debug_assert!(matches!(self.state, State::Empty));
                row.clear();
                return Ok(false);
            };
            loop {
                row.clear();
                let Some(accepted) = range.next(ctx.txn.native()?, scan_budget, |key, value| {
                    filtered_index_row(ctx, select, key, value, retained, stats, row)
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
            while self.next_into(ctx, scan_budget, stats, row)? {
                super::budget(super::row_size(row)?.saturating_add(retained), limit)?;
                if ctx.access.exact_predicate
                    || super::query::matches_predicate(select, row, ctx.params)?
                {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    pub(super) fn next_into(
        &mut self,
        ctx: &SourceContext<'_>,
        budget: usize,
        stats: &mut StatementStats,
        row: &mut Vec<Value>,
    ) -> Result<bool> {
        self.next_into_budget(ctx, &mut DecodeBudget::fixed(budget), stats, row)
    }

    pub(super) fn next_into_budget(
        &mut self,
        ctx: &SourceContext<'_>,
        budget: &mut DecodeBudget<'_>,
        stats: &mut StatementStats,
        row: &mut Vec<Value>,
    ) -> Result<bool> {
        let txn = ctx.txn;
        let table = ctx.table;
        let access = ctx.access;
        let mask = ctx.mask;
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
                    AccessPath::PrimaryPoint => get_row_into(
                        txn,
                        table,
                        &key,
                        mask,
                        super::live_key_cost(&key),
                        budget,
                        row,
                        stats,
                    ),
                    AccessPath::UniquePoint(index) => {
                        stats.unique_gets += 1;
                        let key_cost = super::live_key_cost(&key);
                        // The logical and native index keys stay live for a hit or miss.
                        budget.reserve(key_cost)?;
                        txn.with_value(PhysicalTable::Indexes, &key, |value| {
                            let Some(primary) = value else {
                                return Ok(false);
                            };
                            let entry_len = key_cost.saturating_add(primary.len());
                            budget.reserve(entry_len)?;
                            if access.covered {
                                budget.prepare_for(entry_len.saturating_add(
                                    table.columns.len().saturating_mul(size_of::<Value>()),
                                ));
                                decode_index_masked(table, index, &key, Some(primary), mask, row)?;
                                // The index entry bytes (including the primary
                                // value) stay live beside the decoded row.
                                budget.reserve(super::row_size(row)?.saturating_add(entry_len))?;
                            } else {
                                let pk = validate_and_extract_pk_parts(
                                    table,
                                    index,
                                    &key,
                                    Some(primary),
                                    false,
                                )?;
                                // The outer index entry stays live while the
                                // base-row keys are built and charged inside
                                // `fetch_primary`.
                                fetch_primary(txn, table, pk, mask, entry_len, budget, row, stats)?;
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
            State::BatchedIndex(batched) => {
                let AccessPath::IndexRange(index) = &access.path else {
                    return Err(Error::new(
                        ErrorKind::InvalidState,
                        "batched index state without index path",
                    ));
                };
                if batched.pending.is_empty() {
                    if let Some(err) = batched.deferred_error.take() {
                        return Err(err);
                    }
                    if batched.exhausted {
                        return Ok(false);
                    }
                    let budget_cap = batch_key_limit(budget.limit(), batched.max_row_len);
                    let cap = batched.batch_size.min(budget_cap);
                    batched.batch_size = (batched.batch_size * 2).min(MAX_BATCH_KEYS);
                    batched.refill(
                        ctx,
                        &BatchFetch {
                            index,
                            cap,
                            filter: None,
                        },
                        budget,
                        stats,
                        row,
                    )?;
                    if batched.pending.is_empty() {
                        if let Some(err) = batched.deferred_error.take() {
                            return Err(err);
                        }
                        return Ok(false);
                    }
                }
                let Some(bytes) = batched.pending.pop_front().unwrap() else {
                    return Err(missing_row());
                };
                let trusted = bytes.is_validated_for(table.id);
                decode_checked_row(bytes.as_slice(), table, mask, trusted, 0, budget, row)?;
                if !trusted {
                    bytes.mark_validated_for(table.id);
                }
                Ok(true)
            }
            State::Range(range) => {
                let item = match &access.path {
                    AccessPath::RowRange => range.next_with(
                        txn.native()?,
                        budget,
                        |b, len| b.reserve(len),
                        |b, _, bytes| {
                            stats.row_visits += 1;
                            decode_checked_row(bytes, table, mask, false, 0, b, row)
                        },
                    ),
                    AccessPath::IndexRange(index) => range.next_with(
                        txn.native()?,
                        budget,
                        |b, len| b.reserve(len),
                        |b, key, value| {
                            stats.index_visits += 1;
                            let entry_len = key.len().saturating_add(value.len());
                            b.reserve(entry_len)?;
                            if access.covered {
                                b.prepare_for(entry_len.saturating_add(
                                    table.columns.len().saturating_mul(size_of::<Value>()),
                                ));
                                decode_index_entry_masked(table, index, key, value, mask, row)?;
                                b.reserve(super::row_size(row)?)?;
                            } else {
                                let pk = validate_and_extract_pk(table, index, key, value)?;
                                // The outer index entry stays live while the
                                // base-row keys are built and charged inside
                                // `fetch_primary`.
                                fetch_primary(txn, table, pk, mask, entry_len, b, row, stats)?;
                            }
                            Ok(())
                        },
                    ),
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

pub(super) fn decode_checked_row(
    bytes: &[u8],
    table: &Table,
    mask: &ColumnMask,
    trusted: bool,
    extra_live: usize,
    budget: &mut DecodeBudget<'_>,
    row: &mut Vec<Value>,
) -> Result<()> {
    budget.reserve(bytes.len().saturating_add(extra_live))?;
    if !trusted {
        validate_row_bytes(bytes, &table.layout)?;
    }
    let decoded_bytes = masked_owned_size(bytes, &table.layout, mask)?;
    // When lookup keys are retained, the decoded row grows beside the
    // still-borrowed encoded entry and those keys, so the encoded length stays
    // charged here too.
    budget.reserve(
        decoded_bytes
            .saturating_add(if extra_live > 0 { bytes.len() } else { 0 })
            .saturating_add(extra_live),
    )?;
    decode_row_masked(bytes, &table.layout, mask, true, row)
}

#[allow(clippy::too_many_arguments)]
fn get_row_into(
    txn: &TxnView,
    table: &Table,
    key: &[u8],
    mask: &ColumnMask,
    extra_live: usize,
    budget: &mut DecodeBudget<'_>,
    row: &mut Vec<Value>,
    stats: &mut StatementStats,
) -> Result<bool> {
    stats.row_gets += 1;
    // Charge the caller's live key state before the lookup so a miss is bounded,
    // then keep it charged beside the encoded and decoded row.
    budget.reserve(extra_live)?;
    txn.with_value(PhysicalTable::Rows, key, |value| {
        if let Some(value) = value {
            decode_checked_row(value, table, mask, false, extra_live, budget, row)?;
            Ok(true)
        } else {
            Ok(false)
        }
    })
}

#[allow(clippy::too_many_arguments)]
fn fetch_primary(
    txn: &TxnView,
    table: &Table,
    primary: &[u8],
    mask: &ColumnMask,
    extra_live: usize,
    budget: &mut DecodeBudget<'_>,
    row: &mut Vec<Value>,
    stats: &mut StatementStats,
) -> Result<()> {
    let mut row_id = KeyBytes::from_slice(&table.id.to_be_bytes());
    row_id.extend_from_slice(primary);
    // The physical base-row key and its native form stay live for the lookup.
    let extra_live = extra_live.saturating_add(super::live_key_cost(&row_id));
    if !get_row_into(txn, table, &row_id, mask, extra_live, budget, row, stats)? {
        return Err(missing_row());
    }
    Ok(())
}

/// Evaluate the entire residual on columns present in the index key. Only a
/// qualifying candidate needs its base row for projection or sorting.
fn filtered_index_row(
    ctx: &SourceContext<'_>,
    select: &Select,
    key: &[u8],
    value: &[u8],
    retained: usize,
    stats: &mut StatementStats,
    row: &mut Vec<Value>,
) -> Result<bool> {
    let AccessPath::IndexRange(index) = &ctx.access.path else {
        unreachable!()
    };
    let table = ctx.table;
    let limit = ctx.txn.statement_limit();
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
    // The decoded index columns coexist with the borrowed encoded entry during
    // residual evaluation, even when the residual discards the candidate.
    super::budget(
        super::row_size(row)?
            .saturating_add(key.len())
            .saturating_add(value.len())
            .saturating_add(retained),
        limit,
    )?;
    if !super::query::matches_predicate(select, row, ctx.params)? {
        row.clear();
        return Ok(false);
    }
    // Release decoded index columns before fetching and validating the base
    // row; `primary` borrows from the encoded index entry, not from `row`.
    row.clear();
    let mut base_budget = DecodeBudget::fixed(limit.saturating_sub(retained));
    fetch_primary(
        ctx.txn,
        table,
        primary,
        ctx.mask,
        key.len().saturating_add(value.len()),
        &mut base_budget,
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
pub(super) fn visit_range(
    ctx: &SourceContext<'_>,
    select: &Select,
    stats: &mut StatementStats,
    physical_limit: Option<usize>,
    qualifying_limit: Option<usize>,
    retained: usize,
    mut visit: impl FnMut(&[Value]) -> Result<VisitStep>,
) -> Result<()> {
    use std::ops::Bound;
    let txn = ctx.txn;
    let table = ctx.table;
    let access = ctx.access;
    let mask = ctx.mask;
    let params = ctx.params;
    let limit = txn.statement_limit();
    let scan_budget = limit.saturating_sub(retained);
    let range = access.range(table, &[], params, scan_budget)?;
    let KeyRange::Range { lower, upper } = range else {
        if matches!(range, KeyRange::Empty) {
            return Ok(());
        }
        return Err(Error::new(ErrorKind::InvalidState, "expected a range"));
    };
    // Both bounds stay live on the stack for the whole scan because `bounds`
    // borrows from them, so the uncovered base-row fetch allowance is net of
    // their length.
    let bound_live = lower
        .len()
        .saturating_add(upper.as_deref().map_or(0, <[u8]>::len));
    let fetch_budget = scan_budget.saturating_sub(bound_live);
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
                let mut batched = BatchedIndex {
                    range: RangeCursor::new(
                        txn.native()?,
                        PhysicalTable::Indexes,
                        lower,
                        upper,
                        access.reverse,
                    )?,
                    pending: VecDeque::new(),
                    deferred_error: None,
                    batch_size: 4,
                    max_row_len,
                    exhausted: false,
                };
                let mut remaining = qualifying_limit;
                let budget_cap = batch_key_limit(scan_budget, max_row_len);
                loop {
                    row.clear();
                    if batched.pending.is_empty() {
                        if let Some(err) = batched.deferred_error.take() {
                            return Err(err);
                        }
                        if batched.exhausted {
                            return Ok(());
                        }
                        let cap = match remaining {
                            Some(0) => return Ok(()),
                            Some(r) => r.min(budget_cap),
                            None => {
                                let cur = batched.batch_size.min(budget_cap);
                                batched.batch_size = (batched.batch_size * 2).min(MAX_BATCH_KEYS);
                                cur
                            }
                        };
                        let mut refill_budget = DecodeBudget::fixed(scan_budget);
                        batched.refill(
                            ctx,
                            &BatchFetch {
                                index,
                                cap,
                                filter: access.index_residual.then_some(select),
                            },
                            &mut refill_budget,
                            stats,
                            &mut row,
                        )?;
                        if batched.pending.is_empty() {
                            if let Some(err) = batched.deferred_error.take() {
                                return Err(err);
                            }
                            return Ok(());
                        }
                    }
                    let Some(bytes) = batched.pending.pop_front().unwrap() else {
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
                            ctx,
                            select,
                            key,
                            value,
                            retained.saturating_add(bound_live),
                            stats,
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
                // An uncovered lookup keeps the retained range bounds live beside
                // the index entry; a covered scan does not fetch a base row.
                let lookup_live =
                    retained.saturating_add(if access.covered { 0 } else { bound_live });
                super::budget(
                    key.len()
                        .saturating_add(value.len())
                        .saturating_add(lookup_live),
                    limit,
                )?;
                if access.covered {
                    decode_index_entry_masked(table, index, key, value, mask, &mut row)?;
                    super::budget(super::row_size(&row)?.saturating_add(retained), limit)?;
                } else {
                    let primary = validate_and_extract_pk(table, index, key, value)?;
                    let mut base_budget = DecodeBudget::fixed(fetch_budget);
                    fetch_primary(
                        txn,
                        table,
                        primary,
                        mask,
                        key.len().saturating_add(value.len()),
                        &mut base_budget,
                        &mut row,
                        stats,
                    )?;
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
