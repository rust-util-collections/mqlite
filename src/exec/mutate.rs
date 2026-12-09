//! Statement-start mutation targets and atomic row/index/catalog maintenance.

use std::collections::HashSet;
use std::ops::Bound;

use super::scan::{SourceContext, SourceScan, get_row_bounded, index_key, index_prefix, row_key};
use super::{StatementStats, budget, row_size};
use crate::catalog::{self, Index, Table};
use crate::expr::Expr;
use crate::plan::{Access, AccessPath, Insert, Modify, PhysicalPlan, Reference};
use crate::storage::{
    PhysicalTable, RangeCursor,
    codec::{
        ColumnMask, KeyBytes, RowBytes, decode_col_trusted, decode_row_with_layout,
        encode_row_with_layout, patch_fixed_col, prefix_successor, push_col_key,
        validate_row_bytes,
    },
};
use crate::txn::TxnView;
use crate::types::SqlType;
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
            let mut row_bytes = expressions.len().saturating_mul(size_of::<Value>());
            let available = limit.saturating_sub(self.returned_bytes);
            let slot = if self.returning.len() == self.returning.capacity() {
                size_of::<Vec<Value>>()
            } else {
                0
            };
            budget(row_bytes.saturating_add(slot), available)?;
            let mut values = Vec::with_capacity(expressions.len());
            for expr in expressions {
                let value = expr.eval(row, params, &[])?;
                row_bytes = row_bytes.saturating_add(value.owned_size() - size_of::<Value>());
                budget(row_bytes.saturating_add(slot), available)?;
                values.push(value);
            }
            buffer_row(
                &mut self.returning,
                values,
                row_bytes,
                &mut self.returned_bytes,
                limit,
            )?;
        }
        self.affected += 1;
        Ok(())
    }
}

// Include spare slots in the outer vector, which stays allocated as targets are consumed.
fn buffer_row(
    rows: &mut Vec<Vec<Value>>,
    row: Vec<Value>,
    row_bytes: usize,
    bytes: &mut usize,
    limit: usize,
) -> Result<()> {
    let live = bytes.saturating_add(row_bytes);
    budget(live, limit)?;
    if rows.len() == rows.capacity() {
        let slot = size_of::<Vec<Value>>();
        budget(live.saturating_add(slot), limit)?;
        let grow = rows.capacity().max(1).min((limit - live) / slot);
        let previous = rows.capacity();
        rows.reserve_exact(grow);
        *bytes = live.saturating_add((rows.capacity() - previous).saturating_mul(slot));
        budget(*bytes, limit)?;
    } else {
        *bytes = live;
    }
    rows.push(row);
    Ok(())
}

fn row_allocation(row: &[Value], capacity: usize) -> Result<usize> {
    Ok(row_size(row)?.saturating_add((capacity - row.len()).saturating_mul(size_of::<Value>())))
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
    let lower = KeyBytes::from_slice(&table.id.to_be_bytes());
    let upper = prefix_successor(&lower);
    let mut scan = RangeCursor::new(txn.native()?, PhysicalTable::Rows, lower, upper, false)?;
    let limit = txn.statement_limit();
    while let Some((row, primary)) = scan.next(txn.native()?, limit, |key, value| {
        stats.row_visits += 1;
        // The committed iterator retains its native key (tag byte plus the
        // logical key suffix) while the cursor also owns a separate copy of the
        // logical key handed to this callback, beside the encoded entry. Bound
        // all three before decoding.
        let entry_live = key
            .len()
            .saturating_add(key.len())
            .saturating_add(1)
            .saturating_add(value.len());
        budget(entry_live, limit)?;
        let decoded = decode_row_with_layout(value, &table.layout)?;
        // The borrowed entry, its decoded row and the copy of the source key
        // returned to the caller are all live at the same time.
        budget(
            entry_live
                .saturating_add(row_size(&decoded)?)
                .saturating_add(key.len()),
            limit,
        )?;
        Ok((decoded, KeyBytes::from_slice(key)))
    })? {
        // The decoded source row and its retained primary key coexist with the
        // cursor position and each generated secondary key in its logical and
        // native forms.
        let row_live = row_size(&row)?
            .saturating_add(primary.len())
            // The write cursor retains its native source key (tag byte plus the
            // primary suffix) as the next range position.
            .saturating_add(primary.len().saturating_add(1));
        if index.unique && !has_null(&row, &index.columns) {
            let entry = index_prefix(table, &index, &row);
            budget(row_live.saturating_add(super::live_key_cost(&entry)), limit)?;
            stats.unique_gets += 1;
            if exists(txn, PhysicalTable::Indexes, &entry)? {
                return Err(unique_error(&index));
            }
            txn.put(PhysicalTable::Indexes, &entry, &primary[8..])?;
            stats.unique_writes += 1;
            stats.index_writes += 1;
        } else {
            let entry = index_key(table, &index, &row, &primary);
            budget(row_live.saturating_add(super::live_key_cost(&entry)), limit)?;
            txn.put(PhysicalTable::Indexes, &entry, b"")?;
            stats.index_writes += 1;
        }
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
        if check.eval_truth(row, &[], &[])? == Some(false) {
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
    txn.exists(table, key)
}

/// Rebuild the physical indexes from a typed logical row during offline import.
/// Foreign keys are verified after all tables' rows have been staged.
pub(crate) fn import_row(
    txn: &mut TxnView,
    table: &Table,
    key: &[u8],
    encoded: &[u8],
) -> Result<()> {
    let row = decode_row_with_layout(encoded, &table.layout)?;
    let retained = row_size(&row)?
        .saturating_add(encoded.len())
        .saturating_add(key.len());
    budget(retained, txn.statement_limit())?;
    validate_row(table, &row)?;
    if row
        .iter()
        .any(|value| matches!(value, Value::Text(text) if text.contains('\0')))
        || row_key(table, &row).as_slice() != key
        || encode_row_with_layout(&row, &table.layout, encoded.len())?.as_slice() != encoded
    {
        return Err(Error::new(ErrorKind::Corrupt, "noncanonical logical row"));
    }
    if exists(txn, PhysicalTable::Rows, key)? {
        return Err(unique_error(&table.primary));
    }
    for index in table.indexes.iter().filter(|index| index.unique) {
        if !has_null(&row, &index.columns)
            && exists(
                txn,
                PhysicalTable::Indexes,
                &index_prefix(table, index, &row),
            )?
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
        retained,
        txn.statement_limit(),
    )?;
    txn.put(PhysicalTable::Rows, key, encoded)
}

// The hash set holds the final primary keys already inserted or updated by
// this VALUES list. A moved row can be reached by its new key, while its
// vacated key remains available for a later insertion.
#[derive(Default)]
struct AffectedKeys {
    keys: HashSet<Box<[u8]>>,
    bytes: usize,
}

impl AffectedKeys {
    fn new(count: usize, limit: usize) -> Result<Self> {
        if count == 0 {
            return Ok(Self::default());
        }
        // Include spare buckets, control bytes and the trailing control group.
        let buckets = count
            .saturating_mul(8)
            .div_ceil(7)
            .max(4)
            .next_power_of_two();
        let bytes = buckets
            .saturating_mul(size_of::<Box<[u8]>>() + 1)
            .saturating_add(16);
        budget(bytes, limit)?;
        Ok(Self {
            keys: HashSet::with_capacity(count),
            bytes,
        })
    }

    fn remember(&mut self, key: &[u8], limit: usize) -> Result<()> {
        self.bytes = self.bytes.saturating_add(key.len());
        budget(self.bytes, limit)?;
        self.keys.insert(Box::from(key));
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
fn unique_occupied(
    txn: &TxnView,
    table: &Table,
    index: &Index,
    row: &[Value],
    primary: &[u8],
    extra_live: usize,
    limit: usize,
    stats: &mut StatementStats,
) -> Result<bool> {
    if index.primary {
        // `extra_live` already contains the borrowed primary key; add its native
        // form only, so the same key buffer is not counted twice.
        budget(
            extra_live.saturating_add(primary.len()).saturating_add(1),
            limit,
        )?;
        stats.row_gets += 1;
        exists(txn, PhysicalTable::Rows, primary)
    } else {
        let prefix = index_prefix(table, index, row);
        budget(
            extra_live.saturating_add(super::live_key_cost(&prefix)),
            limit,
        )?;
        stats.unique_gets += 1;
        exists(txn, PhysicalTable::Indexes, &prefix)
    }
}

#[allow(clippy::too_many_arguments)]
fn conflict_row(
    txn: &TxnView,
    table: &Table,
    index: &Index,
    proposed: &[Value],
    primary: &KeyBytes,
    extra_live: usize,
    limit: usize,
    stats: &mut StatementStats,
) -> Result<Option<(KeyBytes, Vec<Value>)>> {
    let owner = if index.primary {
        // The borrowed primary key is already part of `extra_live`; cloning it
        // and its native lookup form are additional.
        budget(
            extra_live.saturating_add(super::live_key_cost(primary)),
            limit,
        )?;
        primary.clone()
    } else {
        stats.unique_gets += 1;
        let key = index_prefix(table, index, proposed);
        let probe_live = super::live_key_cost(&key);
        budget(extra_live.saturating_add(probe_live), limit)?;
        let found = txn.with_value(PhysicalTable::Indexes, &key, |value| {
            let Some(value) = value else { return Ok(None) };
            let pk = super::scan::validate_and_extract_pk(table, index, &key, value)?;
            let owner_live = 8usize.saturating_add(pk.len());
            // The stored index value (the owner primary suffix) stays borrowed
            // while the copied owner key is built from it.
            budget(
                extra_live
                    .saturating_add(probe_live)
                    .saturating_add(value.len())
                    .saturating_add(owner_live),
                limit,
            )?;
            let mut owner = KeyBytes::from_slice(&table.id.to_be_bytes());
            owner.extend_from_slice(pk);
            Ok(Some(owner))
        })?;
        let Some(owner) = found else { return Ok(None) };
        owner
    };
    // The conflict owner and its native lookup form are the only lookup keys
    // live once the secondary probe key has been dropped; charge both through
    // the base-row lookup so even a miss is bounded.
    let Some(old) = get_row_bounded(
        txn,
        table,
        &owner,
        extra_live.saturating_add(super::live_key_cost(&owner)),
        limit,
        stats,
    )?
    else {
        if index.primary {
            return Ok(None);
        }
        return Err(Error::new(
            ErrorKind::Corrupt,
            "conflicting index points to missing row",
        ));
    };
    // The decoded old row, the owner key and a reconstructed comparison key
    // coexist while the conflict target is validated.
    let old_allocation = row_allocation(&old, old.capacity())?;
    let expected = row_key(table, &old);
    budget(
        extra_live
            .saturating_add(owner.len())
            .saturating_add(old_allocation)
            .saturating_add(expected.len()),
        limit,
    )?;
    if expected != owner || index.columns.iter().any(|&col| old[col] != proposed[col]) {
        return Err(Error::new(
            ErrorKind::Corrupt,
            "conflicting row disagrees with its key",
        ));
    }
    Ok(Some((owner, old)))
}

/// The existing and proposed row values for one upsert conflict target.
struct ConflictRow {
    owner: KeyBytes,
    old: Vec<Value>,
    candidate: Vec<Value>,
}

// The binder places the old row before the proposed row in a single scope.
// Evaluate all assignments before storing any replacement in the old row.
fn update_conflict_row(
    txn: &mut TxnView,
    table: &Table,
    update: &crate::plan::ConflictUpdate,
    conflict: ConflictRow,
    params: Params<'_>,
    result: &mut Mutation,
    limit: usize,
) -> Result<(Vec<Value>, KeyBytes)> {
    let ConflictRow {
        owner,
        mut old,
        mut candidate,
    } = conflict;
    if update.copy_payload {
        let mut changed = false;
        for (column, _) in &update.assignments {
            changed |= old[*column] != candidate[*column];
            std::mem::swap(&mut old[*column], &mut candidate[*column]);
        }
        drop(candidate);
        store_payload(txn, table, &owner, &old, changed, &mut result.stats, limit)?;
        return Ok((old, owner));
    }
    drop(owner);
    let width = old.len();
    let old_bytes = row_allocation(&old, old.capacity())?;
    let candidate_bytes = row_allocation(&candidate, candidate.capacity())?;
    let input_bytes = old_bytes.saturating_add(candidate_bytes);
    // Candidate value slots are briefly live in both vectors during the move.
    budget(
        input_bytes.saturating_add(width.saturating_mul(size_of::<Value>())),
        limit,
    )?;
    old.reserve_exact(width);
    old.extend(candidate);
    let input_bytes = row_allocation(&old, old.capacity())?;
    let mut new_bytes = row_size(&old[..width])?.saturating_add(size_of::<Vec<Value>>());
    budget(input_bytes.saturating_add(new_bytes), limit)?;
    let mut new = old[..width].to_vec();
    for (column, expr) in &update.assignments {
        let value = expr.eval(&old, params, &[])?.assign(table.types[*column])?;
        budget(
            input_bytes
                .saturating_add(new_bytes)
                .saturating_add(value.owned_size()),
            limit,
        )?;
        new_bytes = new_bytes - new[*column].owned_size() + value.owned_size();
        new[*column] = value;
    }
    old.truncate(width);
    let key = store_updated_row(
        txn,
        table,
        &update.incoming,
        old,
        &new,
        &mut result.stats,
        limit,
    )?;
    Ok((new, key))
}

fn insert_rows(
    txn: &mut TxnView,
    insert: &Insert,
    params: Params<'_>,
    result: &mut Mutation,
) -> Result<()> {
    let table = &insert.target;
    let limit = txn.statement_limit();
    let arbiter = insert.conflict.as_deref();
    let tracked = if arbiter.is_some_and(|c| c.update.is_some()) {
        insert.rows.len().saturating_sub(1)
    } else {
        0
    };
    let mut affected = AffectedKeys::new(tracked, limit)?;
    let mut row = vec![Value::Null; table.columns.len()];
    for (position, expressions) in insert.rows.iter().enumerate() {
        let limit = txn.statement_limit().saturating_sub(affected.bytes);
        row.fill(Value::Null);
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
        let mut row_bytes = row_size(&row)?.saturating_add(size_of::<Vec<Value>>());
        budget(row_bytes.saturating_add(result.returned_bytes), limit)?;
        validate_row(table, &row)?;
        let primary = row_key(table, &row);
        // The candidate row, retained output and primary key overlap every
        // uniqueness probe until the conflict path consumes them.
        let extra_live = row_bytes
            .saturating_add(result.returned_bytes)
            .saturating_add(primary.len());
        let mut conflict = None;
        if let Some(arbiter) = arbiter
            && !has_null(&row, &arbiter.index.columns)
        {
            if let Some(update) = &arbiter.update {
                if let Some((owner, old)) = conflict_row(
                    txn,
                    table,
                    &arbiter.index,
                    &row,
                    &primary,
                    extra_live,
                    limit,
                    &mut result.stats,
                )? {
                    conflict = Some((update, owner, old));
                }
            } else if unique_occupied(
                txn,
                table,
                &arbiter.index,
                &row,
                &primary,
                extra_live,
                limit,
                &mut result.stats,
            )? {
                continue;
            }
        }
        let final_key = if let Some((update, owner, old)) = conflict {
            if affected.keys.contains(owner.as_slice()) {
                return Err(Error::new(
                    ErrorKind::Cardinality,
                    "upsert would affect the same row twice",
                ));
            }
            drop(primary);
            let (new, key) = update_conflict_row(
                txn,
                table,
                update,
                ConflictRow {
                    owner,
                    old,
                    candidate: row,
                },
                params,
                result,
                limit.saturating_sub(result.returned_bytes),
            )?;
            row = new;
            row_bytes =
                row_allocation(&row, row.capacity())?.saturating_add(size_of::<Vec<Value>>());
            key
        } else {
            for index in table.all_indexes().filter(|idx| idx.unique) {
                if arbiter.is_some_and(|arbiter| arbiter.index.id == index.id)
                    || has_null(&row, &index.columns)
                {
                    continue;
                }
                if unique_occupied(
                    txn,
                    table,
                    index,
                    &row,
                    &primary,
                    extra_live,
                    limit,
                    &mut result.stats,
                )? {
                    return Err(unique_error(index));
                }
            }
            foreign_checks(txn, table, &row, None, &mut result.stats)?;
            apply_indexes(
                txn,
                table,
                None,
                Some((&row, primary.as_slice())),
                &mut result.stats,
                extra_live,
                limit,
            )?;
            let encoded =
                encode_row_with_layout(&row, &table.layout, limit.saturating_sub(extra_live))?;
            txn.put(PhysicalTable::Rows, &primary, &encoded)?;
            result.stats.row_writes += 1;
            primary
        };
        if position < tracked {
            affected.remember(
                &final_key,
                txn.statement_limit().saturating_sub(
                    row_bytes
                        .saturating_add(result.returned_bytes)
                        .saturating_add(final_key.len()),
                ),
            )?;
        }
        drop(final_key);
        result.record(
            &insert.returning,
            &row,
            params,
            txn.statement_limit()
                .saturating_sub(affected.bytes.saturating_add(row_bytes)),
        )?;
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
        let mut parent = KeyBytes::from_slice(&key.parent_table.to_be_bytes());
        for &column in &key.child_columns {
            push_col_key(&mut parent, &row[column], false);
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

fn prevent_orphans(
    txn: &TxnView,
    incoming: &[Reference],
    old: &[Value],
    retained: usize,
    limit: usize,
) -> Result<()> {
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
        let mut prefix = KeyBytes::from_slice(&id.to_be_bytes());
        for (&child_col, &parent_col) in fk.child_columns.iter().zip(&fk.parent_columns) {
            let value = old.get(parent_col).ok_or_else(|| {
                Error::new(ErrorKind::Corrupt, "invalid foreign key parent column")
            })?;
            push_col_key(&mut prefix, value, child.columns[child_col].nullable);
        }
        let upper = prefix_successor(&prefix);
        // The range lookup retains both logical bounds and their native forms.
        let upper_len = upper.as_ref().map_or(0, |key| key.len());
        budget(
            retained
                .saturating_add(prefix.len().saturating_mul(2).saturating_add(1))
                .saturating_add(upper_len.saturating_mul(2).saturating_add(1)),
            limit,
        )?;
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

#[inline]
fn is_fixed_type(ty: SqlType) -> bool {
    matches!(ty, SqlType::Boolean | SqlType::Integer | SqlType::BigInt)
}

fn can_raw_patch_point(
    table: &Table,
    statement: &Modify,
    access: &Access,
    assignments: &[(usize, Expr)],
) -> bool {
    if !access.exact_predicate || !statement.returning.is_empty() || !table.checks.is_empty() {
        return false;
    }
    for &(col, _) in assignments {
        if !is_fixed_type(table.types[col]) {
            return false;
        }
    }
    true
}

fn modify_fixed_point_in_place(
    txn: &mut TxnView,
    table: &Table,
    assignments: &[(usize, Expr)],
    key: &[u8],
    params: Params<'_>,
    result: &mut Mutation,
) -> Result<()> {
    let limit = txn.statement_limit();
    let touches_col = |c: usize| assignments.iter().any(|(ac, _)| *ac == c);
    let mut needed = ColumnMask::empty();
    for &(col, ref expr) in assignments {
        needed.add(col);
        expr.for_each_column(&mut |ref_col| needed.add(ref_col));
    }
    for fk in &table.foreign_keys {
        if fk.child_columns.iter().any(|&c| touches_col(c)) {
            for &c in &fk.child_columns {
                needed.add(c);
            }
        }
    }
    for index in &table.indexes {
        if index.columns.iter().any(|&c| touches_col(c)) {
            for &c in &index.columns {
                needed.add(c);
            }
        }
    }
    type PatchStep = (
        smallvec::SmallVec<[Value; 16]>,
        smallvec::SmallVec<[(usize, Value); 4]>,
        Option<RowBytes>,
    );
    result.stats.row_gets += 1;
    // The caller key and the native lookup key stay live through the callback,
    // so even a miss must fit the statement budget.
    let key_cost = super::live_key_cost(key);
    budget(key_cost, limit)?;
    let outcome: Option<PatchStep> = txn.with_value(PhysicalTable::Rows, key, |raw| {
        let Some(raw) = raw else {
            return Ok(None);
        };
        validate_row_bytes(raw, &table.layout)?;
        let mut expected_key = KeyBytes::from_slice(&table.id.to_be_bytes());
        for &pk_col in &table.primary.columns {
            // The decoded primary value is a temporary copy that coexists with
            // the raw row, the caller key, the native key and the partially
            // reconstructed comparison key. Charge the expanded comparison key
            // while the decoded component is still live.
            let value = decode_col_trusted(raw, &table.layout, pk_col);
            push_col_key(&mut expected_key, &value, false);
            budget(
                key_cost
                    .saturating_add(raw.len())
                    .saturating_add(value.owned_size())
                    .saturating_add(expected_key.len()),
                limit,
            )?;
        }
        if expected_key.as_slice() != key {
            return Err(Error::new(
                ErrorKind::Corrupt,
                "row key disagrees with primary key values",
            ));
        }
        // The caller key, native lookup key and reconstructed comparison key
        // are live together with the raw row.
        let row_base = key_cost
            .saturating_add(expected_key.len())
            .saturating_add(raw.len());
        budget(row_base, limit)?;
        let mut row_vals = smallvec::SmallVec::<[Value; 16]>::with_capacity(table.columns.len());
        for col in 0..table.columns.len() {
            if needed.contains(col) {
                row_vals.push(decode_col_trusted(raw, &table.layout, col));
            } else {
                row_vals.push(Value::Null);
            }
        }
        let mut replacements = smallvec::SmallVec::<[(usize, Value); 4]>::new();
        let mut bytes = row_base.saturating_add(super::row_size(&row_vals)?);
        budget(bytes, limit)?;
        for (col, expr) in assignments {
            let value = expr
                .eval(&row_vals, params, &[])?
                .assign(table.types[*col])?;
            bytes = bytes
                .saturating_add(size_of::<usize>())
                .saturating_add(value.owned_size());
            budget(bytes, limit)?;
            replacements.push((*col, value));
        }
        for &(col, ref value) in &replacements {
            if *value == Value::Null && !table.columns[col].nullable {
                return Err(Error::new(
                    ErrorKind::NotNullViolation,
                    format!("column {:?} cannot be NULL", table.columns[col].name),
                ));
            }
        }
        let mut old_changed = smallvec::SmallVec::<[(usize, Value); 4]>::new();
        for (col, val) in replacements {
            if row_vals[col] != val {
                let old = std::mem::replace(&mut row_vals[col], val);
                old_changed.push((col, old));
            }
        }
        if old_changed.is_empty() {
            return Ok(Some((row_vals, old_changed, None)));
        }
        let total_bytes = bytes.saturating_add(raw.len());
        budget(total_bytes, limit)?;
        let mut patched = RowBytes::from_slice(raw);
        for &(col, _) in &old_changed {
            patch_fixed_col(&mut patched, &table.layout, col, &row_vals[col]);
        }
        Ok(Some((row_vals, old_changed, Some(patched))))
    })?;
    let Some((row_vals, old_changed, maybe_patched)) = outcome else {
        return Ok(());
    };
    // `with_value` released the raw row, the reconstructed key and the native
    // lookup key when it returned. Only the caller key, the decoded values, the
    // replaced values and the patched row stay live during index maintenance.
    let live = key
        .len()
        .saturating_add(row_size(&row_vals)?)
        .saturating_add(old_changed.iter().fold(0usize, |total, (_, value)| {
            total
                .saturating_add(size_of::<usize>())
                .saturating_add(value.owned_size())
        }))
        .saturating_add(maybe_patched.as_ref().map_or(0, |patched| patched.len()));
    if let Some(patched) = maybe_patched {
        let column_changed = |col: usize| old_changed.iter().any(|(c, _)| *c == col);
        let old_value = |col: usize| -> &Value {
            old_changed
                .iter()
                .find_map(|(c, v)| (*c == col).then_some(v))
                .unwrap_or(&row_vals[col])
        };
        for fk in &table.foreign_keys {
            if has_null(&row_vals, &fk.child_columns)
                || !fk.child_columns.iter().any(|&c| column_changed(c))
            {
                continue;
            }
            let mut parent = KeyBytes::from_slice(&fk.parent_table.to_be_bytes());
            for &column in &fk.child_columns {
                push_col_key(&mut parent, &row_vals[column], false);
            }
            result.stats.row_gets += 1;
            budget(live.saturating_add(super::live_key_cost(&parent)), limit)?;
            if !exists(txn, PhysicalTable::Rows, &parent)? {
                return Err(Error::new(
                    ErrorKind::ForeignKeyViolation,
                    format!("missing parent row for {:?}", table.name),
                ));
            }
        }
        for index in table.indexes.iter().filter(|idx| idx.unique) {
            if has_null(&row_vals, &index.columns)
                || !index.columns.iter().any(|&c| column_changed(c))
            {
                continue;
            }
            let prefix = index_prefix(table, index, &row_vals);
            budget(live.saturating_add(super::live_key_cost(&prefix)), limit)?;
            result.stats.unique_gets += 1;
            if exists(txn, PhysicalTable::Indexes, &prefix)? {
                return Err(unique_error(index));
            }
        }
        for index in &table.indexes {
            if !index.columns.iter().any(|&c| column_changed(c)) {
                continue;
            }
            let mut old_prefix = KeyBytes::from_slice(&index.id.to_be_bytes());
            let mut old_has_null = false;
            for &column in &index.columns {
                let value = old_value(column);
                old_has_null |= *value == Value::Null;
                push_col_key(&mut old_prefix, value, table.columns[column].nullable);
            }
            if index.unique && !old_has_null {
                budget(
                    super::live_key_cost(&old_prefix).saturating_add(live),
                    limit,
                )?;
                txn.delete(PhysicalTable::Indexes, &old_prefix)?;
                result.stats.index_writes += 1;
                result.stats.unique_writes += 1;
                // Release the deleted prefix before budgeting the replacement.
                drop(old_prefix);
            } else {
                let mut old_idx_key = old_prefix;
                old_idx_key.extend_from_slice(&key[8..]);
                budget(
                    super::live_key_cost(&old_idx_key).saturating_add(live),
                    limit,
                )?;
                txn.delete(PhysicalTable::Indexes, &old_idx_key)?;
                result.stats.index_writes += 1;
            }
            if index.unique && !has_null(&row_vals, &index.columns) {
                let new_prefix = index_prefix(table, index, &row_vals);
                budget(
                    super::live_key_cost(&new_prefix).saturating_add(live),
                    limit,
                )?;
                txn.put(PhysicalTable::Indexes, &new_prefix, &key[8..])?;
                result.stats.index_writes += 1;
                result.stats.unique_writes += 1;
            } else {
                let new_idx_key = index_key(table, index, &row_vals, key);
                budget(
                    super::live_key_cost(&new_idx_key).saturating_add(live),
                    limit,
                )?;
                txn.put(PhysicalTable::Indexes, &new_idx_key, b"")?;
                result.stats.index_writes += 1;
            }
        }
        txn.put(PhysicalTable::Rows, key, &patched)?;
        result.stats.row_writes += 1;
    }
    result.affected += 1;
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
        let Some(key) = access.point_key(table, &[], params, txn.statement_limit())? else {
            return Ok(());
        };
        if can_raw_patch_point(table, statement, access, assignments) {
            return modify_fixed_point_in_place(txn, table, assignments, &key, params, result);
        }
        let limit = txn.statement_limit();
        let out_of_line_key_cost = super::live_key_cost(&key);
        let Some(row) = get_row_bounded(
            txn,
            table,
            &key,
            out_of_line_key_cost,
            limit,
            &mut result.stats,
        )?
        else {
            return Ok(());
        };
        // The caller key remains live after `get_row_bounded` released the native
        // lookup key, so include its logical form beside the decoded row.
        budget(
            row_size(&row)?
                .saturating_add(size_of::<Vec<Value>>())
                .saturating_add(key.len()),
            limit,
        )?;
        if !access.exact_predicate
            && let Some(predicate) = &statement.predicate
            && predicate.eval_truth(&row, params, &[])? != Some(true)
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
    let mut scan = SourceScan::new(
        txn,
        table,
        access,
        &[],
        params,
        txn.statement_limit(),
        &mut result.stats,
    )?;
    let limit = txn.statement_limit();
    let mask = ColumnMask::all();
    let ctx = SourceContext {
        txn,
        table,
        access,
        mask: &mask,
        params,
    };
    let mut targets = Vec::new();
    let mut bytes = 0usize;
    while let Some(row) = scan.next(&ctx, limit.saturating_sub(bytes), &mut result.stats)? {
        let row_charge = row_allocation(&row, row.capacity())?;
        budget(bytes.saturating_add(row_charge), limit)?;
        if let Some(predicate) = &statement.predicate
            && predicate.eval_truth(&row, params, &[])? != Some(true)
        {
            continue;
        }
        buffer_row(&mut targets, row, row_charge, &mut bytes, limit)?;
    }
    drop(scan);
    for old in targets {
        let surviving_bytes = bytes - row_allocation(&old, old.capacity())?;
        if let Some(assignments) = &statement.assignments {
            let mut new = old.clone();
            for (column, expr) in assignments {
                new[*column] = expr.eval(&old, params, &[])?.assign(table.types[*column])?;
            }
            let new_bytes = row_size(&new)?.saturating_add(size_of::<Vec<Value>>());
            budget(
                bytes
                    .saturating_add(new_bytes)
                    .saturating_add(result.returned_bytes),
                limit,
            )?;
            let live = surviving_bytes.saturating_add(new_bytes);
            store_updated_row(
                txn,
                table,
                &statement.incoming,
                old,
                &new,
                &mut result.stats,
                limit.saturating_sub(surviving_bytes.saturating_add(result.returned_bytes)),
            )?;
            result.record(
                &statement.returning,
                &new,
                params,
                limit.saturating_sub(live),
            )?;
        } else {
            let old_key = row_key(table, &old);
            let retained = bytes
                .saturating_add(result.returned_bytes)
                .saturating_add(old_key.len());
            prevent_orphans(txn, &statement.incoming, &old, retained, limit)?;
            apply_indexes(
                txn,
                table,
                Some((&old, old_key.as_slice())),
                None,
                &mut result.stats,
                retained,
                limit,
            )?;
            delete_primary(txn, &old_key, retained, limit)?;
            result.stats.row_writes += 1;
            drop(old_key);
            result.record(
                &statement.returning,
                &old,
                params,
                limit.saturating_sub(bytes),
            )?;
        }
        bytes = surviving_bytes;
    }
    Ok(())
}

// The logical key is already included in retained. Storage creates a tagged
// copy for the deletion while that key and the caller's rows are still live.
fn delete_primary(txn: &mut TxnView, key: &[u8], retained: usize, limit: usize) -> Result<()> {
    budget(retained.saturating_add(key.len()).saturating_add(1), limit)?;
    txn.delete(PhysicalTable::Rows, key)
}

// Called with the memory available after retained targets and RETURNING rows.
fn store_updated_row(
    txn: &mut TxnView,
    table: &Table,
    incoming: &[Reference],
    old: Vec<Value>,
    new: &[Value],
    stats: &mut StatementStats,
    limit: usize,
) -> Result<KeyBytes> {
    validate_row(table, new)?;
    let old_key = row_key(table, &old);
    let new_key = row_key(table, new);
    // Bytes retained across every rewrite below: both rows and both logical
    // primary keys. The destination probe and the index rewrites add their
    // native key forms beside this state.
    let retained = row_allocation(&old, old.capacity())?
        .saturating_add(row_size(new)?)
        .saturating_add(old_key.len())
        .saturating_add(new_key.len());
    let destination_probe = old_key != new_key;
    budget(retained, limit)?;
    if destination_probe {
        prevent_orphans(txn, incoming, &old, retained, limit)?;
        // The native destination key is created only for the lookup.
        budget(
            retained.saturating_add(new_key.len().saturating_add(1)),
            limit,
        )?;
        stats.row_gets += 1;
        if exists(txn, PhysicalTable::Rows, &new_key)? {
            return Err(unique_error(&table.primary));
        }
    }
    foreign_checks(txn, table, new, Some(&old), stats)?;
    // Unchanged unique tuples remain owned by this row, even if its primary key moves.
    for index in table.indexes.iter().filter(|idx| idx.unique) {
        if has_null(new, &index.columns) || index.columns.iter().all(|i| old[*i] == new[*i]) {
            continue;
        }
        stats.unique_gets += 1;
        // The rebuilt secondary prefix and its native lookup form stay live
        // beside the old and new rows and their keys until the probe completes.
        let prefix = index_prefix(table, index, new);
        budget(
            row_allocation(&old, old.capacity())?
                .saturating_add(row_size(new)?)
                .saturating_add(old_key.len())
                .saturating_add(new_key.len())
                .saturating_add(super::live_key_cost(&prefix)),
            limit,
        )?;
        if exists(txn, PhysicalTable::Indexes, &prefix)? {
            return Err(unique_error(index));
        }
    }
    apply_indexes(
        txn,
        table,
        Some((&old, old_key.as_slice())),
        Some((new, new_key.as_slice())),
        stats,
        retained,
        limit,
    )?;
    if destination_probe {
        delete_primary(txn, &old_key, retained, limit)?;
        stats.row_writes += 1;
    }
    let changed = new != old.as_slice();
    drop(old);
    drop(old_key);
    if changed {
        let available = limit.saturating_sub(
            row_size(new)?
                .saturating_add(size_of::<Vec<Value>>())
                .saturating_add(super::live_key_cost(&new_key)),
        );
        let encoded = encode_row_with_layout(new, &table.layout, available)?;
        txn.put(PhysicalTable::Rows, &new_key, &encoded)?;
        stats.row_writes += 1;
    }
    Ok(new_key)
}

fn store_payload(
    txn: &mut TxnView,
    table: &Table,
    key: &[u8],
    row: &[Value],
    changed: bool,
    stats: &mut StatementStats,
    limit: usize,
) -> Result<()> {
    validate_row(table, row)?;
    if changed {
        let live = row_size(row)?
            .saturating_add(size_of::<Vec<Value>>())
            .saturating_add(super::live_key_cost(key));
        let encoded = encode_row_with_layout(row, &table.layout, limit.saturating_sub(live))?;
        txn.put(PhysicalTable::Rows, key, &encoded)?;
        stats.row_writes += 1;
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
    // The reconstructed comparison key, the caller key and the decoded row are
    // live together during validation.
    let expected = row_key(table, &row);
    let mut bytes = row_size(&row)?
        .saturating_add(size_of::<Vec<Value>>())
        .saturating_add(key.len());
    budget(bytes.saturating_add(expected.len()), limit)?;
    if expected.as_slice() != key {
        return Err(Error::new(
            ErrorKind::Corrupt,
            "row key disagrees with primary key values",
        ));
    }
    drop(expected);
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
    store_payload(txn, table, key, &row, changed, &mut result.stats, limit)?;
    // The caller's point key stays live while RETURNING values are buffered.
    result.record(
        &statement.returning,
        &row,
        params,
        limit.saturating_sub(
            row_size(&row)?
                .saturating_add(size_of::<Vec<Value>>())
                .saturating_add(key.len()),
        ),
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
    // The reconstructed comparison key, the caller key and the decoded row are
    // live together during validation.
    let expected = row_key(table, &row);
    let mut bytes = row_size(&row)?
        .saturating_add(size_of::<Vec<Value>>())
        .saturating_add(key.len());
    budget(bytes.saturating_add(expected.len()), limit)?;
    if expected.as_slice() != key {
        return Err(Error::new(
            ErrorKind::Corrupt,
            "row key disagrees with primary key values",
        ));
    }
    drop(expected);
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
            let mut parent = KeyBytes::from_slice(&fk.parent_table.to_be_bytes());
            for &column in &fk.child_columns {
                push_col_key(&mut parent, &row[column], false);
            }
            result.stats.row_gets += 1;
            budget(bytes.saturating_add(super::live_key_cost(&parent)), limit)?;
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
            let prefix = index_prefix(table, index, &row);
            budget(bytes.saturating_add(super::live_key_cost(&prefix)), limit)?;
            result.stats.unique_gets += 1;
            if exists(txn, PhysicalTable::Indexes, &prefix)? {
                return Err(unique_error(index));
            }
        }
        for index in &table.indexes {
            if !index.columns.iter().any(|&c| column_changed(c)) {
                continue;
            }
            let mut old_prefix = KeyBytes::from_slice(&index.id.to_be_bytes());
            let mut old_has_null = false;
            for &column in &index.columns {
                let value = old_value(column);
                old_has_null |= *value == Value::Null;
                push_col_key(&mut old_prefix, value, table.columns[column].nullable);
            }
            if index.unique && !old_has_null {
                budget(
                    super::live_key_cost(&old_prefix).saturating_add(bytes),
                    limit,
                )?;
                txn.delete(PhysicalTable::Indexes, &old_prefix)?;
                result.stats.index_writes += 1;
                result.stats.unique_writes += 1;
                // Release the deleted prefix before budgeting the replacement.
                drop(old_prefix);
            } else {
                let mut old_idx_key = old_prefix;
                old_idx_key.extend_from_slice(&key[8..]);
                budget(
                    super::live_key_cost(&old_idx_key).saturating_add(bytes),
                    limit,
                )?;
                txn.delete(PhysicalTable::Indexes, &old_idx_key)?;
                result.stats.index_writes += 1;
            }
            if index.unique && !has_null(&row, &index.columns) {
                let new_prefix = index_prefix(table, index, &row);
                budget(
                    super::live_key_cost(&new_prefix).saturating_add(bytes),
                    limit,
                )?;
                txn.put(PhysicalTable::Indexes, &new_prefix, &key[8..])?;
                result.stats.index_writes += 1;
                result.stats.unique_writes += 1;
            } else {
                let new_idx_key = index_key(table, index, &row, key);
                budget(
                    super::live_key_cost(&new_idx_key).saturating_add(bytes),
                    limit,
                )?;
                txn.put(PhysicalTable::Indexes, &new_idx_key, b"")?;
                result.stats.index_writes += 1;
            }
        }
        // Release replaced column values before allocating the encoded row buffer.
        drop(old_changed);
        let live = row_allocation(&row, row.capacity())?
            .saturating_add(size_of::<Vec<Value>>())
            .saturating_add(super::live_key_cost(key));
        let encoded = encode_row_with_layout(&row, &table.layout, limit.saturating_sub(live))?;
        txn.put(PhysicalTable::Rows, key, &encoded)?;
        result.stats.row_writes += 1;
    } else {
        drop(old_changed);
    }
    // The caller's point key stays live while RETURNING values are buffered.
    result.record(
        &statement.returning,
        &row,
        params,
        limit.saturating_sub(
            row_size(&row)?
                .saturating_add(size_of::<Vec<Value>>())
                .saturating_add(key.len()),
        ),
    )
}

fn apply_indexes(
    txn: &mut TxnView,
    table: &Table,
    old: Option<(&[Value], &[u8])>,
    new: Option<(&[Value], &[u8])>,
    stats: &mut StatementStats,
    retained: usize,
    limit: usize,
) -> Result<()> {
    for index in &table.indexes {
        let same_cols = old.zip(new).is_some_and(|((old_row, _), (new_row, _))| {
            index.columns.iter().all(|i| old_row[*i] == new_row[*i])
        });
        if let (Some((_, old_pk)), Some((_, new_pk))) = (old, new)
            && old_pk == new_pk
            && same_cols
        {
            continue;
        }
        if let Some((row, pk)) = old {
            if index.unique && !has_null(row, &index.columns) {
                if !same_cols || new.is_none() {
                    let entry = index_prefix(table, index, row);
                    budget(retained.saturating_add(super::live_key_cost(&entry)), limit)?;
                    txn.delete(PhysicalTable::Indexes, &entry)?;
                    stats.index_writes += 1;
                    stats.unique_writes += 1;
                }
            } else {
                let entry = index_key(table, index, row, pk);
                budget(retained.saturating_add(super::live_key_cost(&entry)), limit)?;
                txn.delete(PhysicalTable::Indexes, &entry)?;
                stats.index_writes += 1;
            }
        }
        if let Some((row, pk)) = new {
            if index.unique && !has_null(row, &index.columns) {
                let entry = index_prefix(table, index, row);
                budget(retained.saturating_add(super::live_key_cost(&entry)), limit)?;
                txn.put(PhysicalTable::Indexes, &entry, &pk[8..])?;
                stats.index_writes += 1;
                stats.unique_writes += 1;
            } else {
                let entry = index_key(table, index, row, pk);
                budget(retained.saturating_add(super::live_key_cost(&entry)), limit)?;
                txn.put(PhysicalTable::Indexes, &entry, b"")?;
                stats.index_writes += 1;
            }
        }
    }
    Ok(())
}
