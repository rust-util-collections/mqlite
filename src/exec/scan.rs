//! Point lookups, ordered scans, and covering-index decoding.

use super::StatementStats;
use crate::catalog::{Index, Table};
use crate::plan::{Access, AccessPath, KeyRange, Select};
use crate::storage::{
    PhysicalTable, RangeCursor,
    codec::{KeyBytes, decode_row, decode_row_into, push_key, read_key},
};
use crate::txn::TxnView;
use crate::{Error, ErrorKind, Params, Result, Value};

pub(super) fn row_key(table: &Table, row: &[Value]) -> KeyBytes {
    let mut key = KeyBytes::from_slice(&table.id.to_be_bytes());
    for &column in &table.primary.columns {
        push_key(&mut key, &row[column]);
    }
    key
}

pub(super) fn index_prefix(index: &Index, row: &[Value]) -> KeyBytes {
    let mut key = KeyBytes::from_slice(&index.id.to_be_bytes());
    for &column in &index.columns {
        push_key(&mut key, &row[column]);
    }
    key
}

pub(super) fn index_key(index: &Index, row: &[Value], row_id: &[u8]) -> KeyBytes {
    let mut key = index_prefix(index, row);
    key.extend_from_slice(&row_id[8..]);
    key
}

fn missing_row() -> Error {
    Error::new(ErrorKind::Corrupt, "index entry refers to a missing row")
}

fn decode_components(
    bytes: &mut &[u8],
    table: &Table,
    columns: &[usize],
    row: &mut [Value],
) -> Result<()> {
    for &column in columns {
        let value = read_key(bytes, table.types[column])?;
        if row[column] != Value::Null && row[column] != value {
            return Err(Error::new(
                ErrorKind::Corrupt,
                "index key repeats a column with different values",
            ));
        }
        row[column] = value;
    }
    Ok(())
}

pub(super) fn decode_index(
    table: &Table,
    index: &Index,
    bytes: &[u8],
    primary: Option<&[u8]>,
) -> Result<(Vec<Value>, Vec<u8>)> {
    let mut row = Vec::new();
    let primary = decode_index_into(table, index, bytes, primary, &mut row)?;
    let mut row_id = table.id.to_be_bytes().to_vec();
    row_id.extend_from_slice(primary);
    Ok((row, row_id))
}

fn decode_index_into<'a>(
    table: &Table,
    index: &Index,
    bytes: &'a [u8],
    primary: Option<&'a [u8]>,
    row: &mut Vec<Value>,
) -> Result<&'a [u8]> {
    let Some(mut suffix) = bytes.strip_prefix(index.id.to_be_bytes().as_slice()) else {
        return Err(Error::new(ErrorKind::Corrupt, "invalid index identifier"));
    };
    row.clear();
    row.resize(table.columns.len(), Value::Null);
    decode_components(&mut suffix, table, &index.columns, row)?;
    if primary.is_some() && !suffix.is_empty() {
        return Err(Error::new(
            ErrorKind::Corrupt,
            "trailing bytes in unique guard",
        ));
    }
    let pk = primary.unwrap_or(suffix);
    let mut input = pk;
    decode_components(&mut input, table, &table.primary.columns, row)?;
    if !input.is_empty() || table.primary.columns.iter().any(|i| row[*i] == Value::Null) {
        return Err(Error::new(
            ErrorKind::Corrupt,
            "malformed primary key in index entry",
        ));
    }
    Ok(pk)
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
            .map(|bytes| decode_row(bytes, &table.types))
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
                State::Range(Box::new(RangeCursor::new(
                    txn.native()?,
                    physical,
                    lower,
                    upper,
                    access.reverse,
                )?))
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
            .next_into(txn, table, access, budget, stats, &mut row)?
            .then_some(row))
    }

    /// Consume a single-source SELECT, preserving the transaction's read dependencies
    /// on the ordinary path for a read-write transaction.
    pub(super) fn next_matching(
        &mut self,
        txn: &TxnView,
        select: &Select,
        access: &Access,
        params: Params<'_>,
        stats: &mut StatementStats,
        row: &mut Vec<Value>,
    ) -> Result<bool> {
        let table = &select.sources[0].table;
        let limit = txn.statement_limit();
        if access.index_residual && txn.is_read_only() {
            let State::Range(range) = &mut self.state else {
                // NULL bounds can make a planned index range empty.
                debug_assert!(matches!(self.state, State::Empty));
                return Ok(false);
            };
            while let Some(accepted) = range.next(txn.native()?, limit, |key, _| {
                filtered_index_row(txn, select, access, params, key, stats, row)
            })? {
                if accepted {
                    super::budget(super::row_size(row)?, limit)?;
                    return Ok(true);
                }
            }
        } else {
            while self.next_into(txn, table, access, limit, stats, row)? {
                super::budget(super::row_size(row)?, limit)?;
                if access.exact_predicate || super::query::matches_predicate(select, row, params)? {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    pub(super) fn next_into(
        &mut self,
        txn: &TxnView,
        table: &Table,
        access: &Access,
        budget: usize,
        stats: &mut StatementStats,
        row: &mut Vec<Value>,
    ) -> Result<bool> {
        match &mut self.state {
            State::Empty => Ok(false),
            State::Point(_) => {
                let State::Point(key) = std::mem::replace(&mut self.state, State::Empty) else {
                    unreachable!()
                };
                match &access.path {
                    AccessPath::PrimaryPoint => get_row_into(txn, table, &key, row, stats),
                    AccessPath::UniquePoint(index) => {
                        stats.unique_gets += 1;
                        txn.with_value(PhysicalTable::Unique, &key, |value| {
                            let Some(primary) = value else {
                                return Ok(false);
                            };
                            let pk = decode_index_into(table, index, &key, Some(primary), row)?;
                            if !access.covered {
                                fetch_primary(txn, table, pk, row, stats)?;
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
            State::Range(range) => {
                let item = match &access.path {
                    AccessPath::RowRange => range.next(txn.native()?, budget, |_, bytes| {
                        stats.row_visits += 1;
                        decode_row_into(bytes, &table.types, row)
                    }),
                    AccessPath::IndexRange(index) => range.next(txn.native()?, budget, |key, _| {
                        stats.index_visits += 1;
                        let pk = decode_index_into(table, index, key, None, row)?;
                        if !access.covered {
                            fetch_primary(txn, table, pk, row, stats)?;
                        }
                        Ok(())
                    }),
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

fn get_row_into(
    txn: &TxnView,
    table: &Table,
    key: &[u8],
    row: &mut Vec<Value>,
    stats: &mut StatementStats,
) -> Result<bool> {
    stats.row_gets += 1;
    txn.with_value(PhysicalTable::Rows, key, |value| {
        if let Some(value) = value {
            decode_row_into(value, &table.types, row)?;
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
    row: &mut Vec<Value>,
    stats: &mut StatementStats,
) -> Result<()> {
    let mut row_id = table.id.to_be_bytes().to_vec();
    row_id.extend_from_slice(primary);
    if !get_row_into(txn, table, &row_id, row, stats)? {
        return Err(missing_row());
    }
    Ok(())
}

/// Evaluate the entire residual on columns present in the index key. Only a
/// qualifying candidate needs its base row for projection or sorting.
fn filtered_index_row(
    txn: &TxnView,
    select: &Select,
    access: &Access,
    params: Params<'_>,
    key: &[u8],
    stats: &mut StatementStats,
    row: &mut Vec<Value>,
) -> Result<bool> {
    let AccessPath::IndexRange(index) = &access.path else {
        unreachable!()
    };
    let table = &select.sources[0].table;
    stats.index_visits += 1;
    let primary = decode_index_into(table, index, key, None, row)?;
    super::budget(super::row_size(row)?, txn.statement_limit())?;
    if !super::query::matches_predicate(select, row, params)? {
        return Ok(false);
    }
    fetch_primary(txn, table, primary, row, stats)?;
    Ok(true)
}

/// A scoped native scan amortizes cursor setup and avoids detached guard
/// references when the plan can consume a bounded range in one call.
pub(super) fn visit_range(
    txn: &TxnView,
    select: &Select,
    access: &Access,
    params: Params<'_>,
    stats: &mut StatementStats,
    physical_limit: Option<usize>,
    mut visit: impl FnMut(&[Value]) -> Result<bool>,
) -> Result<()> {
    use std::ops::Bound;
    let table = &select.sources[0].table;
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
                decode_row_into(value, &table.types, &mut row)?;
                visit(&row)
            })
        }
        AccessPath::IndexRange(index) => {
            stats.index_scans += 1;
            if access.index_residual && txn.is_read_only() {
                return txn.visit(PhysicalTable::Indexes, bounds, access.reverse, |key, _| {
                    if filtered_index_row(txn, select, access, params, key, stats, &mut row)? {
                        visit(&row)
                    } else {
                        Ok(true)
                    }
                });
            }
            let read = |key: &[u8], _: &[u8]| {
                stats.index_visits += 1;
                let primary = decode_index_into(table, index, key, None, &mut row)?;
                if !access.covered {
                    fetch_primary(txn, table, primary, &mut row, stats)?;
                }
                visit(&row)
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
