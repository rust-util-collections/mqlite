//! Logical integrity verification over a single committed read snapshot.

use std::{collections::HashMap, ops::Bound};

use super::{StatementStats, mutate, scan};
use crate::catalog::{self, Index, Table};
use crate::storage::{PhysicalTable, codec::decode_row};
use crate::txn::TxnView;
use crate::{Error, ErrorKind, Result, Value};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IntegrityReport {
    pub tables: u64,
    pub rows: u64,
    pub index_entries: u64,
    pub unique_entries: u64,
}

fn corrupt(message: &str) -> Error {
    Error::new(ErrorKind::Corrupt, message)
}

fn object_id(key: &[u8]) -> Result<u64> {
    let id = key
        .get(..8)
        .ok_or_else(|| corrupt("physical key lacks an object ID"))?;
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
            .ok_or_else(|| corrupt("row refers to an unknown table"))?;
        let row = decode_row(value, &table.types)?;
        validate_constraints(txn, table, &row, &mut stats)?;
        if scan::row_key(table, &row).as_slice() != key {
            return Err(corrupt(
                "row key does not agree with its primary key values",
            ));
        }
        for index in &table.indexes {
            let entry = scan::index_key(index, &row, key);
            let present = txn.with_value(PhysicalTable::Indexes, &entry, |entry| {
                Ok(entry == Some(b""))
            })?;
            if !present {
                return Err(corrupt("missing or malformed secondary index entry"));
            }
            if index.unique && !mutate::has_null(&row, &index.columns) {
                let guard = scan::index_prefix(index, &row);
                let actual = txn.with_value(PhysicalTable::Unique, &guard, |value| {
                    Ok(value == Some(&key[8..]))
                })?;
                if !actual {
                    return Err(corrupt("missing or conflicting unique guard"));
                }
            }
        }
        report.rows += 1;
        Ok(true)
    })?;
    txn.visit(PhysicalTable::Indexes, all, false, |key, value| {
        let (table, index) = indexes
            .get(&object_id(key)?)
            .ok_or_else(|| corrupt("index entry refers to an unknown index"))?;
        if !value.is_empty() {
            return Err(corrupt("index payload is not empty"));
        }
        let (_, primary) = scan::decode_index(table, index, key, None)?;
        let row = scan::get_row(txn, table, &primary, &mut stats)?
            .ok_or_else(|| corrupt("orphaned index entry"))?;
        if scan::index_key(index, &row, &primary).as_slice() != key {
            return Err(corrupt("index key does not agree with its row"));
        }
        report.index_entries += 1;
        Ok(true)
    })?;
    txn.visit(PhysicalTable::Unique, all, false, |key, value| {
        let (table, index) = indexes
            .get(&object_id(key)?)
            .ok_or_else(|| corrupt("unique guard refers to an unknown index"))?;
        if !index.unique {
            return Err(corrupt("nonunique index has a guard"));
        }
        let (_, primary) = scan::decode_index(table, index, key, Some(value))?;
        let row = scan::get_row(txn, table, &primary, &mut stats)?
            .ok_or_else(|| corrupt("orphaned unique guard"))?;
        if mutate::has_null(&row, &index.columns)
            || scan::index_prefix(index, &row).as_slice() != key
        {
            return Err(corrupt("unique guard does not agree with its row"));
        }
        report.unique_entries += 1;
        Ok(true)
    })?;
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
            return Err(corrupt("invalid TEXT value"));
        }
    }
    mutate::validate_row(table, row).map_err(|error| {
        if error.requires_reopen() {
            error
        } else {
            Error::caused_by(ErrorKind::Corrupt, error)
        }
    })?;
    mutate::foreign_checks(txn, table, row, None, stats).map_err(|error| {
        if error.kind() == crate::ErrorKind::ForeignKeyViolation {
            Error::caused_by(ErrorKind::Corrupt, error)
        } else {
            error
        }
    })
}
