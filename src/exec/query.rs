//! Streaming input rows, nested loops, grouping, sorting and projection.

use std::{
    cmp::Ordering,
    collections::{BinaryHeap, HashMap},
    sync::Arc,
};

use super::scan::SourceScan;
use super::{StatementStats, budget, row_size};
use crate::expr::compare;
use crate::plan::{Access, Aggregate, Order, PhysicalPlan, Select};
use crate::txn::TxnView;
use crate::{Error, ErrorKind, Params, Result, Value, ValueRef};

pub(super) struct QueryStream {
    plan: Arc<PhysicalPlan>,
    params: Vec<Value>,
    input: InputRows,
    offset: usize,
    limit: Option<usize>,
    produced: usize,
}

impl QueryStream {
    pub(super) fn new(
        plan: Arc<PhysicalPlan>,
        params: Params<'_>,
        offset: usize,
        limit: Option<usize>,
    ) -> Self {
        Self {
            plan,
            params: params.iter().copied().map(Value::from).collect(),
            input: InputRows::default(),
            offset,
            limit,
            produced: 0,
        }
    }

    pub(super) fn advance(
        &mut self,
        txn: &TxnView,
        stats: &mut StatementStats,
        output: &mut Vec<Value>,
    ) -> Result<bool> {
        if self.limit.is_some_and(|limit| self.produced >= limit) {
            return Ok(false);
        }
        let PhysicalPlan::Select {
            statement, access, ..
        } = self.plan.as_ref()
        else {
            unreachable!()
        };
        with_params(&self.params, |params| {
            while let Some(row) = self.input.next(statement, access, txn, params, stats)? {
                if self.offset > 0 {
                    self.offset -= 1;
                    continue;
                }
                output.clear();
                for expression in &statement.projection {
                    output.push(expression.eval(row, params, &[])?);
                }
                budget(row_size(output)?, txn.statement_limit())?;
                self.produced += 1;
                return Ok(true);
            }
            Ok(false)
        })
    }
}

fn with_params<T>(owned: &[Value], run: impl FnOnce(Params<'_>) -> T) -> T {
    if owned.len() <= 16 {
        let mut params = [ValueRef::Null; 16];
        for (slot, value) in params.iter_mut().zip(owned) {
            *slot = ValueRef::from(value);
        }
        run(&params[..owned.len()])
    } else {
        let params = owned.iter().map(ValueRef::from).collect::<Vec<_>>();
        run(&params)
    }
}

pub(super) fn single_point(
    select: &Select,
    access: &Access,
    txn: &TxnView,
    params: Params<'_>,
    offset: usize,
    limit: Option<usize>,
    stats: &mut StatementStats,
) -> Result<Option<Vec<Value>>> {
    if offset != 0 || limit == Some(0) {
        return Ok(None);
    }
    let table = &select.sources[0].table;
    let mut scan = SourceScan::new(txn, table, access, &[], params, stats)?;
    let Some(mut row) = scan.next(txn, table, access, txn.statement_limit(), stats)? else {
        return Ok(None);
    };
    if !access.exact_predicate && !matches_predicate(select, &row, params)? {
        return Ok(None);
    }
    budget(row_size(&row)?, txn.statement_limit())?;
    let mut output = Vec::with_capacity(select.projection.len());
    if select.projection.iter().enumerate().all(|(i, expr)| {
        matches!(expr.kind, crate::expr::ExprKind::Column(column)
            if !select.projection[..i].iter().any(|before| matches!(before.kind, crate::expr::ExprKind::Column(other) if other == column)))
    }) {
        // A simple distinct-column projection can transfer the decoded fields.
        for expr in &select.projection {
            let crate::expr::ExprKind::Column(column) = expr.kind else { unreachable!() };
            output.push(std::mem::replace(&mut row[column], Value::Null));
        }
    } else {
        for expr in &select.projection { output.push(expr.eval(&row, params, &[])?); }
    }
    budget(row_size(&output)?, txn.statement_limit())?;
    Ok(Some(output))
}

#[derive(Default)]
struct InputRows {
    single: Option<SourceScan>,
    levels: Vec<Option<SourceScan>>,
    row: Vec<Value>,
    depth: usize,
    done: bool,
    started: bool,
}

impl InputRows {
    fn next<'a>(
        &'a mut self,
        select: &Select,
        access: &[Access],
        txn: &TxnView,
        params: Params<'_>,
        stats: &mut StatementStats,
    ) -> Result<Option<&'a [Value]>> {
        if self.done {
            return Ok(None);
        }
        if select.sources.is_empty() {
            self.done = true;
            if matches_predicate(select, &[], params)? {
                return Ok(Some(&[]));
            }
            return Ok(None);
        }
        if select.sources.len() == 1 {
            let source = &select.sources[0];
            let access = &access[0];
            let scan = if let Some(scan) = &mut self.single {
                scan
            } else {
                self.single.insert(SourceScan::new(
                    txn,
                    &source.table,
                    access,
                    &[],
                    params,
                    stats,
                )?)
            };
            if scan.next_matching(txn, select, access, params, stats, &mut self.row)? {
                return Ok(Some(&self.row));
            }
            self.done = true;
            self.single = None;
            return Ok(None);
        }
        if !self.started {
            self.levels.resize_with(select.sources.len(), || None);
            self.started = true;
        }
        let scan_budget = (txn.statement_limit() / select.sources.len()).max(1);
        loop {
            let source = &select.sources[self.depth];
            let access = &access[self.depth];
            self.row.truncate(source.offset);
            let scan = if let Some(scan) = &mut self.levels[self.depth] {
                scan
            } else {
                self.levels[self.depth].insert(SourceScan::new(
                    txn,
                    &source.table,
                    access,
                    &self.row,
                    params,
                    stats,
                )?)
            };
            if let Some(row) = scan.next(txn, &source.table, access, scan_budget, stats)? {
                self.row.extend(row);
                budget(row_size(&self.row)?, txn.statement_limit())?;
                if let Some(on) = &source.on
                    && on.eval(&self.row, params, &[])?.truth()? != Some(true)
                {
                    continue;
                }
                if self.depth + 1 < select.sources.len() {
                    self.depth += 1;
                } else if matches_predicate(select, &self.row, params)? {
                    return Ok(Some(&self.row));
                }
            } else {
                self.levels[self.depth] = None;
                if self.depth == 0 {
                    self.done = true;
                    return Ok(None);
                }
                self.depth -= 1;
            }
        }
    }
}

pub(super) fn matches_predicate(
    select: &Select,
    row: &[Value],
    params: Params<'_>,
) -> Result<bool> {
    select.predicate.as_ref().map_or(Ok(true), |predicate| {
        Ok(predicate.eval(row, params, &[])?.truth()? == Some(true))
    })
}

fn project(
    select: &Select,
    row: &[Value],
    params: Params<'_>,
    aggregates: &[Value],
) -> Result<Vec<Value>> {
    select
        .projection
        .iter()
        .map(|expr| expr.eval(row, params, aggregates))
        .collect()
}

pub(super) fn limits(select: &Select, params: Params<'_>) -> Result<(usize, Option<usize>)> {
    let number = |expr: &crate::expr::Expr| {
        let value = expr.eval(&[], params, &[])?;
        if value == Value::Null {
            return Ok(None);
        }
        let n = usize::try_from(value.integer()?).map_err(|_| {
            Error::new(
                ErrorKind::InvalidParameter,
                "negative or out-of-range LIMIT or OFFSET",
            )
        })?;
        Ok(Some(n))
    };
    let offset = select
        .offset
        .as_ref()
        .map(number)
        .transpose()?
        .flatten()
        .unwrap_or(0);
    let limit = select.limit.as_ref().map(number).transpose()?.flatten();
    Ok((offset, limit))
}

struct OutputRow {
    values: Vec<Value>,
    order: Vec<Value>,
}

fn output_row(
    select: &Select,
    row: &[Value],
    params: Params<'_>,
    aggregates: &[Value],
    sort: bool,
) -> Result<OutputRow> {
    let values = project(select, row, params, aggregates)?;
    let order = if sort {
        select
            .order
            .iter()
            .map(|term| term.expr.eval(row, params, aggregates))
            .collect::<Result<Vec<_>>>()?
    } else {
        Vec::new()
    };
    Ok(OutputRow { values, order })
}

fn output_size(row: &OutputRow) -> Result<usize> {
    Ok(row_size(&row.values)?
        .saturating_add(row_size(&row.order)?)
        .saturating_add(size_of::<OutputRow>()))
}

fn compare_order(a: &OutputRow, b: &OutputRow, terms: &[Order]) -> Ordering {
    for ((a, b), term) in a.order.iter().zip(&b.order).zip(terms) {
        let cmp = compare(a, b);
        let reverse = if *a == Value::Null || *b == Value::Null {
            term.nulls_first
        } else {
            !term.ascending
        };
        if !cmp.is_eq() {
            return if reverse { cmp.reverse() } else { cmp };
        }
    }
    Ordering::Equal
}

struct RankedRow<'a> {
    row: OutputRow,
    terms: &'a [Order],
    ordinal: usize,
}

impl Ord for RankedRow<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        compare_order(&self.row, &other.row, self.terms)
            .then_with(|| self.ordinal.cmp(&other.ordinal))
    }
}

impl PartialOrd for RankedRow<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for RankedRow<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for RankedRow<'_> {}

/// Retain the best OFFSET + LIMIT rows. Even discarded rows must evaluate all
/// expressions, so projection and sort errors remain observable.
fn top_n(
    select: &Select,
    access: &[Access],
    txn: &TxnView,
    params: Params<'_>,
    keep: usize,
    offset: usize,
    stats: &mut StatementStats,
) -> Result<Vec<Vec<Value>>> {
    let mut heap: BinaryHeap<RankedRow<'_>> = BinaryHeap::new();
    let mut input = InputRows::default();
    let mut retained = 0usize;
    let mut ordinal = 0usize;
    let slot = size_of::<RankedRow>();
    let cap = txn.statement_limit();
    while let Some(values) = input.next(select, access, txn, params, stats)? {
        let working = row_size(values)?;
        let row = output_row(select, values, params, &[], true)?;
        let payload = output_size(&row)? - size_of::<OutputRow>();
        let candidate = RankedRow {
            row,
            terms: &select.order,
            ordinal,
        };
        ordinal += 1;
        let live = retained
            .saturating_add(working)
            .saturating_add(payload)
            .saturating_add(slot);
        budget(
            live.saturating_add(heap.capacity().saturating_mul(slot)),
            cap,
        )?;
        if heap.len() == keep {
            let mut worst = heap.peek_mut().unwrap();
            if candidate < *worst {
                retained -= output_size(&worst.row)? - size_of::<OutputRow>();
                *worst = candidate;
                retained += payload;
            }
        } else {
            if heap.len() == heap.capacity() {
                // Reserve geometrically, bounded by the actual inputs, K and free bytes.
                let capacity = heap
                    .len()
                    .saturating_mul(2)
                    .max(1)
                    .min(keep)
                    .min((cap - live) / slot);
                if capacity <= heap.len() {
                    return Err(Error::new(
                        ErrorKind::ResourceLimit,
                        "statement memory budget exceeded",
                    ));
                }
                heap.reserve_exact(capacity - heap.len());
            }
            heap.push(candidate);
            retained += payload;
        }
    }
    drop(input);
    // The sorted heap and the vector of result-row headers can coexist
    // while ownership of the projected values is transferred.
    budget(
        retained
            .saturating_add(heap.capacity().saturating_mul(slot))
            .saturating_add(
                heap.len()
                    .saturating_sub(offset)
                    .saturating_mul(size_of::<Vec<Value>>()),
            ),
        cap,
    )?;
    Ok(heap
        .into_sorted_vec()
        .into_iter()
        .skip(offset)
        .map(|entry| entry.row.values)
        .collect())
}

struct Group {
    totals: Vec<Value>,
}

impl Group {
    fn new(select: &Select) -> Self {
        let totals = select
            .aggregates
            .iter()
            .map(|agg| match agg {
                Aggregate::Count(_) => Value::BigInt(0),
                Aggregate::Sum(_) => Value::Null,
            })
            .collect();
        Self { totals }
    }

    fn add(&mut self, select: &Select, row: &[Value], params: Params<'_>) -> Result<()> {
        for (aggregate, total) in select.aggregates.iter().zip(&mut self.totals) {
            let increment = match aggregate {
                Aggregate::Count(None) => 1,
                Aggregate::Count(Some(value)) => {
                    if value.eval(row, params, &[])? == Value::Null {
                        continue;
                    }
                    1
                }
                Aggregate::Sum(value) => {
                    let value = value.eval(row, params, &[])?;
                    if value == Value::Null {
                        continue;
                    }
                    value.integer()?
                }
            };
            let old = if *total == Value::Null {
                0
            } else {
                total.integer()?
            };
            *total = Value::BigInt(
                old.checked_add(increment)
                    .ok_or_else(|| Error::new(ErrorKind::NumericOverflow, "aggregate overflow"))?,
            );
        }
        Ok(())
    }
}

pub(super) fn materialize(
    select: &Select,
    access: &[Access],
    txn: &TxnView,
    params: Params<'_>,
    sort: bool,
    limits: (usize, Option<usize>),
    stats: &mut StatementStats,
) -> Result<Vec<Vec<Value>>> {
    let (offset, limit) = limits;
    if limit == Some(0) {
        return Ok(Vec::new());
    }
    let cap = txn.statement_limit();
    let mut input = InputRows::default();
    let mut rows = Vec::new();
    let mut used = 0usize;
    let grouped =
        !select.group.is_empty() || !select.aggregates.is_empty() || select.having.is_some();
    if sort
        && !grouped
        && let Some(keep) = limit.and_then(|n| n.checked_add(offset))
        && keep <= cap / size_of::<RankedRow>()
    {
        return top_n(select, access, txn, params, keep, offset, stats);
    }
    if grouped {
        let mut groups: HashMap<Vec<Value>, Group> = HashMap::new();
        if select.group.is_empty() {
            let group = Group::new(select);
            used = group_cost(&[], &group)?;
            budget(used, cap)?;
            groups.insert(Vec::new(), group);
        }
        while let Some(row) = input.next(select, access, txn, params, stats)? {
            let key = select
                .group
                .iter()
                .map(|expr| expr.eval(row, params, &[]))
                .collect::<Result<Vec<_>>>()?;
            use std::collections::hash_map::Entry;
            let group = match groups.entry(key) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    let group = Group::new(select);
                    used = used.saturating_add(group_cost(entry.key(), &group)?);
                    budget(used, cap)?;
                    entry.insert(group)
                }
            };
            group.add(select, row, params)?;
        }
        drop(input);
        for (key, group) in groups {
            if let Some(having) = &select.having
                && having.eval(&key, params, &group.totals)?.truth()? != Some(true)
            {
                continue;
            }
            let row = output_row(select, &key, params, &group.totals, sort)?;
            used = used.saturating_add(output_size(&row)?);
            budget(used, cap)?;
            rows.push(row);
        }
    } else {
        while let Some(row) = input.next(select, access, txn, params, stats)? {
            let row = output_row(select, row, params, &[], sort)?;
            used = used.saturating_add(output_size(&row)?);
            budget(used, cap)?;
            rows.push(row);
        }
    }
    if sort {
        rows.sort_unstable_by(|a, b| compare_order(a, b, &select.order));
    }
    Ok(rows
        .into_iter()
        .skip(offset)
        .take(limit.unwrap_or(usize::MAX))
        .map(|row| row.values)
        .collect())
}

fn group_cost(key: &[Value], group: &Group) -> Result<usize> {
    Ok(row_size(key)?
        .saturating_add(row_size(&group.totals)?)
        .saturating_add(size_of::<Group>() * 2))
}

/// Materialize a short, fixed-width result in a single reusable flat buffer.
pub(super) fn short_range(
    select: &Select,
    access: &Access,
    txn: &TxnView,
    params: Params<'_>,
    mut offset: usize,
    limit: Option<usize>,
    stats: &mut StatementStats,
) -> Result<Option<Vec<Value>>> {
    let Some(limit) = limit else {
        return Ok(None);
    };
    let width = select.projection.len();
    let max_bytes = limit
        .saturating_mul(width)
        .saturating_mul(size_of::<Value>());
    if limit > 256
        || max_bytes > txn.statement_limit() / 2
        || select.projection.iter().any(|expr| {
            matches!(
                expr.ty,
                Some(crate::types::SqlType::Text | crate::types::SqlType::Bytea)
            )
        })
    {
        return Ok(None);
    }
    let mut output = Vec::with_capacity(limit * width);
    if limit == 0 {
        return Ok(Some(output));
    }
    let mut produced = 0;
    let physical_limit = (access.covered && access.exact_predicate)
        .then(|| offset.checked_add(limit))
        .flatten();
    // The plan guarantees the native scan order, while the residual determines
    // whether a candidate contributes to LIMIT.
    super::scan::visit_range(txn, select, access, params, stats, physical_limit, |row| {
        if !(access.exact_predicate || (access.index_residual && txn.is_read_only()))
            && !matches_predicate(select, row, params)?
        {
            return Ok(true);
        }
        if offset > 0 {
            offset -= 1;
            return Ok(true);
        }
        budget(
            row_size(row)?,
            txn.statement_limit().saturating_sub(max_bytes),
        )?;
        for expr in &select.projection {
            output.push(expr.eval(row, params, &[])?);
        }
        produced += 1;
        Ok(produced < limit)
    })?;
    Ok(Some(output))
}
