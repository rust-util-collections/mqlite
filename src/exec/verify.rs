//! Logical integrity verification over a single committed read snapshot.

use std::{collections::HashMap, ops::Bound};

use super::{StatementStats, mutate, scan};
use crate::catalog::{self, Index, Table};
use crate::storage::{PhysicalTable, codec::decode_row_with_layout};
use crate::txn::TxnView;
use crate::{Error, ErrorKind, Result, Value};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IntegrityReport {
    pub tables: u64,
    pub rows: u64,
    pub index_entries: u64,
    pub unique_entries: u64,
}

fn object_id(key: &[u8]) -> Result<u64> {
    let id = key
        .get(..8)
        .ok_or_else(|| Error::corrupt("physical key lacks an object ID"))?;
    Ok(u64::from_be_bytes(id.try_into().unwrap()))
}

pub(crate) fn verify(txn: &TxnView) -> Result<IntegrityReport> {
    let tables = catalog::verified_tables(txn)?;
    let by_id: HashMap<u64, &Table> = tables
        .iter()
        .map(|table| (table.id, table.as_ref()))
        .collect();
    let indexes: HashMap<u64, (&Table, &Index)> = tables
        .iter()
        .flat_map(|table| {
            table
                .indexes
                .iter()
                .map(|index| (index.id, (table.as_ref(), index)))
        })
        .collect();
    let mut report = IntegrityReport {
        tables: tables.len() as u64,
        ..Default::default()
    };
    let mut stats = StatementStats::default();
    let all = (Bound::Unbounded, Bound::Unbounded);
    txn.visit(PhysicalTable::Rows, all, false, |key, value| {
        let table = by_id
            .get(&object_id(key)?)
            .ok_or_else(|| Error::corrupt("row refers to an unknown table"))?;
        let row = decode_row_with_layout(value, &table.layout)?;
        validate_constraints(txn, table, &row, &mut stats)?;
        if scan::row_key(table, &row).as_slice() != key {
            return Err(Error::corrupt(
                "row key does not agree with its primary key values",
            ));
        }
        for index in &table.indexes {
            if index.unique && !mutate::has_null(&row, &index.columns) {
                let guard = scan::index_prefix(table, index, &row);
                let actual = txn.with_value(PhysicalTable::Indexes, &guard, |value| {
                    Ok(value == Some(&key[8..]))
                })?;
                if !actual {
                    return Err(Error::corrupt("missing or conflicting unique index entry"));
                }
            } else {
                let entry = scan::index_key(table, index, &row, key);
                let present = txn.with_value(PhysicalTable::Indexes, &entry, |entry| {
                    Ok(entry == Some(b""))
                })?;
                if !present {
                    return Err(Error::corrupt("missing or malformed secondary index entry"));
                }
            }
        }
        report.rows += 1;
        Ok(true)
    })?;
    txn.visit(PhysicalTable::Indexes, all, false, |key, value| {
        let (table, index) = indexes
            .get(&object_id(key)?)
            .ok_or_else(|| Error::corrupt("index entry refers to an unknown index"))?;
        let (_, primary) = scan::decode_index_entry(table, index, key, value)?;
        let row = scan::get_row(txn, table, &primary, &mut stats)?
            .ok_or_else(|| Error::corrupt("orphaned index entry"))?;
        if index.unique && !value.is_empty() {
            if mutate::has_null(&row, &index.columns)
                || scan::index_prefix(table, index, &row).as_slice() != key
                || value != &primary[8..]
            {
                return Err(Error::corrupt(
                    "unique index entry does not agree with its row",
                ));
            }
            report.unique_entries += 1;
        } else {
            if (index.unique && !mutate::has_null(&row, &index.columns))
                || scan::index_key(table, index, &row, &primary).as_slice() != key
            {
                return Err(Error::corrupt("index key does not agree with its row"));
            }
        }
        report.index_entries += 1;
        Ok(true)
    })?;
    if txn.has_unclaimed_space()? {
        return Err(Error::corrupt(
            "unexpected key outside the known physical spaces",
        ));
    }
    Ok(report)
}

fn validate_constraints(
    txn: &TxnView,
    table: &Table,
    row: &[Value],
    stats: &mut StatementStats,
) -> Result<()> {
    for value in row {
        if matches!(value, Value::Text(text) if text.contains('\0')) {
            return Err(Error::corrupt("invalid TEXT value"));
        }
    }
    mutate::validate_row(table, row).map_err(|error| {
        if error.requires_reopen() {
            error
        } else {
            Error::caused_by(ErrorKind::Corrupt, error)
        }
    })?;
    mutate::foreign_checks(txn, table, row, None, None, stats).map_err(|error| {
        if error.kind() == crate::ErrorKind::ForeignKeyViolation {
            Error::caused_by(ErrorKind::Corrupt, error)
        } else {
            error
        }
    })
}
