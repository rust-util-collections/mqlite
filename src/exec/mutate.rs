//! Statement-start mutation targets and atomic row/index/catalog maintenance.

use std::ops::Bound;

use super::scan::{SourceScan, get_row, index_key, index_prefix, row_key};
use super::{StatementStats, budget, row_size};
use crate::catalog::{self, Index, Table};
use crate::expr::Expr;
use crate::plan::{Access, AccessPath, Insert, Modify, PhysicalPlan, Reference};
use crate::storage::{
    PhysicalTable, RangeCursor,
    codec::{decode_row, encode_row, prefix_successor, push_key},
};
use crate::txn::TxnView;
use crate::{Error, ErrorKind, Params, Result, Value};

pub(super) struct Mutation {
    pub(super) affected: u64,
    pub(super) returning: Vec<Vec<Value>>,
    pub(super) stats: StatementStats,
    returned_bytes: usize,
}

impl Mutation {
    fn new() -> Self {
        Self {
            affected: 0,
            returning: Vec::new(),
            stats: StatementStats::default(),
            returned_bytes: 0,
        }
    }

    fn record(
        &mut self,
        expressions: &[Expr],
        row: &[Value],
        params: Params<'_>,
        limit: usize,
    ) -> Result<()> {
        if !expressions.is_empty() {
            let values = expressions
                .iter()
                .map(|expr| expr.eval(row, params, &[]))
                .collect::<Result<Vec<_>>>()?;
            self.returned_bytes = self
                .returned_bytes
                .saturating_add(row_size(&values)?)
                .saturating_add(size_of::<Vec<Value>>());
            budget(self.returned_bytes, limit)?;
            self.returning.push(values);
        }
        self.affected += 1;
        Ok(())
    }
}

pub(super) fn run(plan: &PhysicalPlan, params: Params<'_>, txn: &mut TxnView) -> Result<Mutation> {
    txn.check_write()?;
    let mut result = Mutation::new();
    match plan {
        PhysicalPlan::Noop => {}
        PhysicalPlan::CreateTable(table) => create_table(txn, table.clone())?,
        PhysicalPlan::CreateIndex(table, index) => {
            create_index(txn, table, index.clone(), &mut result.stats)?
        }
        PhysicalPlan::DropTables(tables) => {
            for table in tables {
                catalog::drop_table(txn, table)?;
            }
        }
        PhysicalPlan::Insert(insert) => insert_rows(txn, insert, params, &mut result)?,
        PhysicalPlan::Modify { statement, access } => {
            modify_rows(txn, statement, access, params, &mut result)?
        }
        _ => {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "expected a write statement",
            ));
        }
    }
    Ok(result)
}

fn create_table(txn: &mut TxnView, mut table: Table) -> Result<()> {
    table.id = catalog::allocate_id(txn)?;
    table.primary.id = catalog::allocate_id(txn)?;
    for index in &mut table.indexes {
        index.id = catalog::allocate_id(txn)?;
    }
    for key in &mut table.foreign_keys {
        key.child_index = std::iter::once(&table.primary)
            .chain(&table.indexes)
            .find(|index| index.columns.starts_with(&key.child_columns))
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::InvalidState,
                    "foreign key index missing in bound schema",
                )
            })?
            .id;
    }
    catalog::create_table(txn, &table)
}

fn create_index(
    txn: &mut TxnView,
    table: &Table,
    mut index: Index,
    stats: &mut StatementStats,
) -> Result<()> {
    index.id = catalog::allocate_id(txn)?;
    let lower = table.id.to_be_bytes().to_vec();
    let upper = prefix_successor(&lower);
    let mut scan = RangeCursor::new(txn.native()?, PhysicalTable::Rows, lower, upper, false)?;
    let limit = txn.statement_limit();
    while let Some((row, primary)) = scan.next(txn.native()?, limit, |key, value| {
        stats.row_visits += 1;
        budget(key.len().saturating_add(value.len()), limit)?;
        let decoded = decode_row(value, &table.types)?;
        budget(row_size(&decoded)?.saturating_add(key.len()), limit)?;
        Ok((decoded, key.to_vec()))
    })? {
        let entry = index_prefix(&index, &row);
        if index.unique && !has_null(&row, &index.columns) {
            stats.unique_gets += 1;
            if exists(txn, PhysicalTable::Unique, &entry)? {
                return Err(unique_error(&index));
            }
            txn.put(PhysicalTable::Unique, &entry, &primary[8..])?;
            stats.unique_writes += 1;
        }
        txn.put(
            PhysicalTable::Indexes,
            &index_key(&index, &row, &primary),
            b"",
        )?;
        stats.index_writes += 1;
    }
    drop(scan);
    let mut updated = table.clone();
    catalog::add_index_name(txn, updated.id, &index)?;
    updated.indexes.push(index);
    catalog::store_table(txn, &updated)?;
    catalog::advance_version(txn)
}

pub(super) fn has_null(row: &[Value], columns: &[usize]) -> bool {
    columns.iter().any(|&column| row[column] == Value::Null)
}

pub(super) fn validate_row(table: &Table, row: &[Value]) -> Result<()> {
    for (column, value) in table.columns.iter().zip(row) {
        if value == &Value::Null && !column.nullable {
            return Err(Error::new(
                ErrorKind::NotNullViolation,
                format!("column {:?} cannot be NULL", column.name),
            ));
        }
    }
    for check in &table.checks {
        if check.eval(row, &[], &[])?.truth()? == Some(false) {
            return Err(Error::new(
                ErrorKind::CheckViolation,
                format!("CHECK constraint failed for {:?}", table.name),
            ));
        }
    }
    Ok(())
}

fn unique_error(index: &Index) -> Error {
    Error::new(
        ErrorKind::UniqueViolation,
        format!("duplicate key for {:?}", index.name),
    )
}

fn exists(txn: &TxnView, table: PhysicalTable, key: &[u8]) -> Result<bool> {
    txn.with_value(table, key, |value| Ok(value.is_some()))
}

/// Rebuild the physical indexes from a typed logical row during offline import.
/// Foreign keys are verified after all tables' rows have been staged.
pub(crate) fn import_row(
    txn: &mut TxnView,
    table: &Table,
    key: &[u8],
    encoded: &[u8],
) -> Result<()> {
    let row = crate::storage::codec::decode_row(encoded, &table.types)?;
    budget(row_size(&row)?, txn.statement_limit())?;
    validate_row(table, &row)?;
    if row
        .iter()
        .any(|value| matches!(value,Value::Text(text) if text.contains('\0')))
        || row_key(table, &row).as_slice() != key
        || encode_row(&row)?.as_slice() != encoded
    {
        return Err(Error::new(ErrorKind::Corrupt, "noncanonical logical row"));
    }
    if exists(txn, PhysicalTable::Rows, key)? {
        return Err(unique_error(&table.primary));
    }
    for index in table.indexes.iter().filter(|index| index.unique) {
        if !has_null(&row, &index.columns)
            && exists(txn, PhysicalTable::Unique, &index_prefix(index, &row))?
        {
            return Err(unique_error(index));
        }
    }
    apply_indexes(
        txn,
        table,
        None,
        Some((&row, key)),
        &mut StatementStats::default(),
    )?;
    txn.put(PhysicalTable::Rows, key, encoded)
}

fn insert_rows(
    txn: &mut TxnView,
    insert: &Insert,
    params: Params<'_>,
    result: &mut Mutation,
) -> Result<()> {
    let table = &insert.target;
    let limit = txn.statement_limit();
    for expressions in &insert.rows {
        let mut row = vec![Value::Null; table.columns.len()];
        for (expr, &column) in expressions.iter().zip(&insert.columns) {
            row[column] = expr.eval(&[], params, &[])?.assign(table.types[column])?;
        }
        for (index, column) in table.columns.iter().enumerate() {
            if !insert.columns.contains(&index)
                && let Some(default) = &column.default
            {
                row[index] = default.eval(&[], &[], &[])?.assign(column.ty)?;
            }
        }
        budget(row_size(&row)?, limit)?;
        validate_row(table, &row)?;
        let primary = row_key(table, &row);
        let mut violation = None;
        let mut skip = false;
        for index in table.all_indexes().filter(|index| index.unique) {
            if has_null(&row, &index.columns) {
                continue;
            }
            let occupied = if index.primary {
                result.stats.row_gets += 1;
                exists(txn, PhysicalTable::Rows, &primary)?
            } else {
                result.stats.unique_gets += 1;
                exists(txn, PhysicalTable::Unique, &index_prefix(index, &row))?
            };
            if occupied {
                if insert.conflict_indexes.contains(&index.id) {
                    skip = true;
                    break;
                }
                violation = Some(index);
            }
        }
        if skip {
            continue;
        }
        if let Some(index) = violation {
            return Err(unique_error(index));
        }
        foreign_checks(txn, table, &row, None, &mut result.stats)?;
        apply_indexes(
            txn,
            table,
            None,
            Some((&row, primary.as_slice())),
            &mut result.stats,
        )?;
        txn.put(PhysicalTable::Rows, &primary, &encode_row(&row)?)?;
        result.stats.row_writes += 1;
        result.record(&insert.returning, &row, params, limit)?;
    }
    Ok(())
}

pub(super) fn foreign_checks(
    txn: &TxnView,
    table: &Table,
    row: &[Value],
    old: Option<&[Value]>,
    stats: &mut StatementStats,
) -> Result<()> {
    for key in &table.foreign_keys {
        if has_null(row, &key.child_columns)
            || old.is_some_and(|old| key.child_columns.iter().all(|i| old[*i] == row[*i]))
        {
            continue;
        }
        let mut parent = key.parent_table.to_be_bytes().to_vec();
        for &column in &key.child_columns {
            push_key(&mut parent, &row[column]);
        }
        stats.row_gets += 1;
        if !exists(txn, PhysicalTable::Rows, &parent)? {
            return Err(Error::new(
                ErrorKind::ForeignKeyViolation,
                format!("missing parent row for {:?}", table.name),
            ));
        }
    }
    Ok(())
}

fn prevent_orphans(txn: &TxnView, incoming: &[Reference], old: &[Value]) -> Result<()> {
    for reference in incoming {
        let child = &reference.child;
        let fk = &reference.key;
        let index = child
            .all_indexes()
            .find(|index| index.id == fk.child_index)
            .ok_or_else(|| Error::new(ErrorKind::Corrupt, "missing foreign key index"))?;
        let (physical, id) = if index.primary {
            (PhysicalTable::Rows, child.id)
        } else {
            (PhysicalTable::Indexes, index.id)
        };
        let mut prefix = id.to_be_bytes().to_vec();
        for &column in &fk.parent_columns {
            let value = old.get(column).ok_or_else(|| {
                Error::new(ErrorKind::Corrupt, "invalid foreign key parent column")
            })?;
            push_key(&mut prefix, value);
        }
        let upper = prefix_successor(&prefix);
        let mut referenced = false;
        txn.visit(
            physical,
            (
                Bound::Included(prefix.as_slice()),
                upper.as_deref().map_or(Bound::Unbounded, Bound::Excluded),
            ),
            false,
            |_, _| {
                referenced = true;
                Ok(false)
            },
        )?;
        if referenced {
            return Err(Error::new(
                ErrorKind::ForeignKeyViolation,
                format!("row is still referenced by {:?}", child.name),
            ));
        }
    }
    Ok(())
}

fn modify_rows(
    txn: &mut TxnView,
    statement: &Modify,
    access: &Access,
    params: Params<'_>,
    result: &mut Mutation,
) -> Result<()> {
    let table = &statement.target;
    if matches!(access.path, AccessPath::PrimaryPoint)
        && let Some(assignments) = &statement.assignments
        && table
            .primary
            .columns
            .iter()
            .all(|pk_col| assignments.iter().all(|(col, _)| col != pk_col))
    {
        let Some(key) = access.point_key(table, &[], params)? else {
            return Ok(());
        };
        let Some(row) = get_row(txn, table, &key, &mut result.stats)? else {
            return Ok(());
        };
        if !access.exact_predicate
            && let Some(predicate) = &statement.predicate
            && predicate.eval(&row, params, &[])?.truth()? != Some(true)
        {
            return Ok(());
        }
        // A primary point can produce at most one target and does not move its
        // primary key. Evaluate every assigned expression against the old row
        // and swap only changed columns in place without cloning untouched
        // variable-length fields.
        if statement.key_preserving {
            return modify_key_preserving_point(
                txn,
                statement,
                assignments,
                &key,
                row,
                params,
                result,
            );
        }
        return modify_primary_point(txn, statement, assignments, &key, row, params, result);
    }
    let mut scan = SourceScan::new(txn, table, access, &[], params, &mut result.stats)?;
    let limit = txn.statement_limit();
    let mut targets = Vec::new();
    let mut bytes = 0usize;
    while let Some(row) = scan.next(txn, table, access, limit, &mut result.stats)? {
        if let Some(predicate) = &statement.predicate
            && predicate.eval(&row, params, &[])?.truth()? != Some(true)
        {
            continue;
        }
        bytes = bytes
            .saturating_add(row_size(&row)?)
            .saturating_add(size_of::<Vec<Value>>());
        budget(bytes, limit)?;
        targets.push(row);
    }
    drop(scan);
    for old in targets {
        let old_key = row_key(table, &old);
        let return_limit = limit.saturating_sub(bytes);
        if let Some(assignments) = &statement.assignments {
            let mut new = old.clone();
            for (column, expr) in assignments {
                new[*column] = expr.eval(&old, params, &[])?.assign(table.types[*column])?;
            }
            budget(
                bytes
                    .saturating_add(row_size(&new)?)
                    .saturating_add(result.returned_bytes),
                limit,
            )?;
            validate_row(table, &new)?;
            let new_key = row_key(table, &new);
            if old_key != new_key {
                prevent_orphans(txn, &statement.incoming, &old)?;
                result.stats.row_gets += 1;
                if exists(txn, PhysicalTable::Rows, &new_key)? {
                    return Err(unique_error(&table.primary));
                }
            }
            foreign_checks(txn, table, &new, Some(&old), &mut result.stats)?;
            // Unchanged unique tuples remain owned by this row, even if its primary key moves.
            for index in table.indexes.iter().filter(|idx| idx.unique) {
                if has_null(&new, &index.columns)
                    || index.columns.iter().all(|i| old[*i] == new[*i])
                {
                    continue;
                }
                result.stats.unique_gets += 1;
                if exists(txn, PhysicalTable::Unique, &index_prefix(index, &new))? {
                    return Err(unique_error(index));
                }
            }
            apply_indexes(
                txn,
                table,
                Some((&old, old_key.as_slice())),
                Some((&new, new_key.as_slice())),
                &mut result.stats,
            )?;
            if old_key != new_key {
                txn.delete(PhysicalTable::Rows, &old_key)?;
                result.stats.row_writes += 1;
            }
            if new != old {
                txn.put(PhysicalTable::Rows, &new_key, &encode_row(&new)?)?;
                result.stats.row_writes += 1;
            }
            result.record(&statement.returning, &new, params, return_limit)?;
        } else {
            prevent_orphans(txn, &statement.incoming, &old)?;
            apply_indexes(
                txn,
                table,
                Some((&old, old_key.as_slice())),
                None,
                &mut result.stats,
            )?;
            txn.delete(PhysicalTable::Rows, &old_key)?;
            result.stats.row_writes += 1;
            result.record(&statement.returning, &old, params, return_limit)?;
        }
        bytes = bytes.saturating_sub(row_size(&old)?.saturating_add(size_of::<Vec<Value>>()));
    }
    Ok(())
}

fn modify_key_preserving_point(
    txn: &mut TxnView,
    statement: &Modify,
    assignments: &[(usize, Expr)],
    key: &[u8],
    mut row: Vec<Value>,
    params: Params<'_>,
    result: &mut Mutation,
) -> Result<()> {
    let table = &statement.target;
    let limit = txn.statement_limit();
    if row_key(table, &row).as_slice() != key {
        return Err(Error::new(
            ErrorKind::Corrupt,
            "row key disagrees with primary key values",
        ));
    }
    let mut bytes = row_size(&row)?.saturating_add(size_of::<Vec<Value>>());
    budget(bytes, limit)?;
    let mut replacements = smallvec::SmallVec::<[(usize, Value); 4]>::new();
    for (column, expr) in assignments {
        let value = expr.eval(&row, params, &[])?.assign(table.types[*column])?;
        bytes = bytes
            .saturating_add(size_of::<usize>())
            .saturating_add(value.owned_size());
        budget(bytes, limit)?;
        replacements.push((*column, value));
    }
    let mut changed = false;
    for (column, value) in replacements {
        changed |= row[column] != value;
        row[column] = value;
    }
    validate_row(table, &row)?;
    if changed {
        let encoded = encode_row(&row)?;
        let encoded_bytes = if encoded.spilled() {
            encoded.capacity()
        } else {
            encoded.len()
        };
        budget(row_size(&row)?.saturating_add(encoded_bytes), limit)?;
        txn.put(PhysicalTable::Rows, key, &encoded)?;
        result.stats.row_writes += 1;
    }
    result.record(
        &statement.returning,
        &row,
        params,
        limit.saturating_sub(row_size(&row)?.saturating_add(size_of::<Vec<Value>>())),
    )
}

fn modify_primary_point(
    txn: &mut TxnView,
    statement: &Modify,
    assignments: &[(usize, Expr)],
    key: &[u8],
    mut row: Vec<Value>,
    params: Params<'_>,
    result: &mut Mutation,
) -> Result<()> {
    let table = &statement.target;
    let limit = txn.statement_limit();
    if row_key(table, &row).as_slice() != key {
        return Err(Error::new(
            ErrorKind::Corrupt,
            "row key disagrees with primary key values",
        ));
    }
    let mut bytes = row_size(&row)?.saturating_add(size_of::<Vec<Value>>());
    budget(bytes, limit)?;
    let mut replacements = smallvec::SmallVec::<[(usize, Value); 4]>::new();
    for (column, expr) in assignments {
        let value = expr.eval(&row, params, &[])?.assign(table.types[*column])?;
        bytes = bytes
            .saturating_add(size_of::<usize>())
            .saturating_add(value.owned_size());
        budget(bytes, limit)?;
        replacements.push((*column, value));
    }
    let mut old_changed = smallvec::SmallVec::<[(usize, Value); 4]>::new();
    for (column, value) in replacements {
        if row[column] != value {
            let old = std::mem::replace(&mut row[column], value);
            old_changed.push((column, old));
        }
    }
    validate_row(table, &row)?;
    if !old_changed.is_empty() {
        let column_changed = |col: usize| old_changed.iter().any(|(c, _)| *c == col);
        let old_value = |col: usize| -> &Value {
            old_changed
                .iter()
                .find_map(|(c, v)| (*c == col).then_some(v))
                .unwrap_or(&row[col])
        };
        for fk in &table.foreign_keys {
            if has_null(&row, &fk.child_columns)
                || !fk.child_columns.iter().any(|&c| column_changed(c))
            {
                continue;
            }
            let mut parent =
                crate::storage::codec::KeyBytes::from_slice(&fk.parent_table.to_be_bytes());
            for &column in &fk.child_columns {
                push_key(&mut parent, &row[column]);
            }
            result.stats.row_gets += 1;
            if !exists(txn, PhysicalTable::Rows, &parent)? {
                return Err(Error::new(
                    ErrorKind::ForeignKeyViolation,
                    format!("missing parent row for {:?}", table.name),
                ));
            }
        }
        for index in table.indexes.iter().filter(|idx| idx.unique) {
            if has_null(&row, &index.columns) || !index.columns.iter().any(|&c| column_changed(c)) {
                continue;
            }
            result.stats.unique_gets += 1;
            if exists(txn, PhysicalTable::Unique, &index_prefix(index, &row))? {
                return Err(unique_error(index));
            }
        }
        for index in &table.indexes {
            if !index.columns.iter().any(|&c| column_changed(c)) {
                continue;
            }
            let mut old_prefix =
                crate::storage::codec::KeyBytes::from_slice(&index.id.to_be_bytes());
            let mut old_has_null = false;
            for &column in &index.columns {
                let value = old_value(column);
                old_has_null |= *value == Value::Null;
                push_key(&mut old_prefix, value);
            }
            let mut old_idx_key = old_prefix.clone();
            old_idx_key.extend_from_slice(&key[8..]);
            budget(
                bytes
                    .saturating_add(old_prefix.len())
                    .saturating_add(old_idx_key.len()),
                limit,
            )?;
            txn.delete(PhysicalTable::Indexes, &old_idx_key)?;
            result.stats.index_writes += 1;
            if index.unique && !old_has_null {
                txn.delete(PhysicalTable::Unique, &old_prefix)?;
                result.stats.unique_writes += 1;
            }
            drop(old_idx_key);
            drop(old_prefix);
            let new_idx_key = index_key(index, &row, key);
            budget(bytes.saturating_add(new_idx_key.len()), limit)?;
            txn.put(PhysicalTable::Indexes, &new_idx_key, b"")?;
            result.stats.index_writes += 1;
            drop(new_idx_key);
            if index.unique && !has_null(&row, &index.columns) {
                let new_prefix = index_prefix(index, &row);
                budget(bytes.saturating_add(new_prefix.len()), limit)?;
                txn.put(PhysicalTable::Unique, &new_prefix, &key[8..])?;
                result.stats.unique_writes += 1;
            }
        }
        // Release replaced column values before allocating the encoded row buffer.
        drop(old_changed);
        let encoded = encode_row(&row)?;
        let encoded_bytes = if encoded.spilled() {
            encoded.capacity()
        } else {
            encoded.len()
        };
        budget(row_size(&row)?.saturating_add(encoded_bytes), limit)?;
        txn.put(PhysicalTable::Rows, key, &encoded)?;
        result.stats.row_writes += 1;
    } else {
        drop(old_changed);
    }
    result.record(
        &statement.returning,
        &row,
        params,
        limit.saturating_sub(row_size(&row)?.saturating_add(size_of::<Vec<Value>>())),
    )
}

fn apply_indexes(
    txn: &mut TxnView,
    table: &Table,
    old: Option<(&[Value], &[u8])>,
    new: Option<(&[Value], &[u8])>,
    stats: &mut StatementStats,
) -> Result<()> {
    for index in &table.indexes {
        if let (Some((old_row, old_pk)), Some((new_row, new_pk))) = (old, new)
            && old_pk == new_pk
            && index.columns.iter().all(|i| old_row[*i] == new_row[*i])
        {
            continue;
        }
        if let Some((row, pk)) = old {
            txn.delete(PhysicalTable::Indexes, &index_key(index, row, pk))?;
            stats.index_writes += 1;
            if index.unique && !has_null(row, &index.columns) {
                txn.delete(PhysicalTable::Unique, &index_prefix(index, row))?;
                stats.unique_writes += 1;
            }
        }
        if let Some((row, pk)) = new {
            txn.put(PhysicalTable::Indexes, &index_key(index, row, pk), b"")?;
            stats.index_writes += 1;
            if index.unique && !has_null(row, &index.columns) {
                txn.put(PhysicalTable::Unique, &index_prefix(index, row), &pk[8..])?;
                stats.unique_writes += 1;
            }
        }
    }
    Ok(())
}
