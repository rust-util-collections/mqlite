//! Index selection and parameterized byte bounds for the shared physical tables.

use super::Order;
use crate::catalog::{Index, Table};
use crate::expr::{Binary, Expr, ExprKind, Is};
use crate::storage::codec::{
    KeyBytes, encoded_col_key_len, prefix_successor, prefix_successor_len, push_col_key_ref,
};
use crate::{Error, ErrorKind, Params, Result, Value, ValueRef};

#[derive(Debug, Clone)]
pub(crate) enum AccessPath {
    PrimaryPoint,
    UniquePoint(Index),
    RowRange,
    IndexRange(Index),
}

#[derive(Debug, Clone)]
struct Equality {
    value: Expr,
    allow_null: bool,
}

#[derive(Debug, Clone)]
struct Interval {
    op: Binary,
    value: Expr,
}

#[derive(Debug, Clone)]
pub(crate) struct Access {
    pub(crate) path: AccessPath,
    pub(crate) ordered: bool,
    pub(crate) reverse: bool,
    pub(crate) covered: bool,
    pub(crate) exact_predicate: bool,
    pub(crate) index_residual: bool,
    equality: Vec<Equality>,
    intervals: Vec<Interval>,
    columns: Vec<usize>,
}

#[derive(Debug, Clone)]
pub(crate) enum KeyRange {
    Empty,
    Point(KeyBytes),
    Range {
        lower: KeyBytes,
        upper: Option<KeyBytes>,
    },
}

fn key_budget(bytes: usize, limit: usize) -> Result<()> {
    if bytes > limit {
        Err(Error::new(
            ErrorKind::ResourceLimit,
            "statement memory budget exceeded",
        ))
    } else {
        Ok(())
    }
}

fn key_source(expr: &Expr, offset: usize) -> bool {
    match expr.kind {
        ExprKind::Column(index) => index < offset,
        ExprKind::Literal(_) | ExprKind::Parameter(_) => true,
        _ => false,
    }
}

#[derive(Debug)]
struct Condition {
    column: usize,
    op: Binary,
    value: Expr,
    allow_null: bool,
}

fn conditions(expr: &Expr, offset: usize, width: usize, into: &mut Vec<Condition>) {
    let belongs = |index: usize| index >= offset && index - offset < width;
    match &expr.kind {
        ExprKind::Binary(Binary::And, a, b) => {
            conditions(a, offset, width, into);
            conditions(b, offset, width, into);
        }
        ExprKind::Binary(op, a, b)
            if matches!(
                op,
                Binary::Eq | Binary::Lt | Binary::Le | Binary::Gt | Binary::Ge
            ) =>
        {
            if let ExprKind::Column(index) = a.kind
                && belongs(index)
                && key_source(b, offset)
            {
                into.push(Condition {
                    column: index - offset,
                    op: *op,
                    value: b.as_ref().clone(),
                    allow_null: false,
                });
                return;
            }
            if let ExprKind::Column(index) = b.kind
                && belongs(index)
                && key_source(a, offset)
            {
                into.push(Condition {
                    column: index - offset,
                    op: op.flip_comparison(),
                    value: a.as_ref().clone(),
                    allow_null: false,
                });
            }
        }
        ExprKind::Is(Is::Null, false, child) => {
            if let ExprKind::Column(index) = child.kind
                && belongs(index)
            {
                into.push(Condition {
                    column: index - offset,
                    op: Binary::Eq,
                    value: Expr::literal(Value::Null),
                    allow_null: true,
                });
            }
        }
        _ => {}
    }
}

// An equality prefix proves only the matching conjuncts that are actually
// encoded into the bound. In particular a shorter unique guard does not prove
// predicates on the primary-key suffix, and wider numeric ranges can fall back.
fn exact_equality(expr: &Expr, columns: &[usize], equality: &[Equality], offset: usize) -> bool {
    let matches = |column: &Expr, value: &Expr, allow_null| {
        if let ExprKind::Column(index) = column.kind {
            columns.iter().zip(equality).any(|(col, eq)| {
                index == col + offset && eq.allow_null == allow_null && eq.value == *value
            })
        } else {
            false
        }
    };
    match &expr.kind {
        ExprKind::Binary(Binary::And, left, right) => {
            exact_equality(left, columns, equality, offset)
                && exact_equality(right, columns, equality, offset)
        }
        ExprKind::Binary(Binary::Eq, left, right) => {
            matches(left, right, false) || matches(right, left, false)
        }
        ExprKind::Is(Is::Null, false, child) => matches(child, &Expr::literal(Value::Null), true),
        _ => false,
    }
}

fn ordered(
    table: &Table,
    columns: &[usize],
    fixed: usize,
    order: &[Order],
    offset: usize,
) -> Option<bool> {
    let mut remaining = order.iter().filter(|term| {
        !matches!(term.expr.kind, ExprKind::Column(c) if c >= offset && columns[..fixed].contains(&(c-offset)))
    });
    let Some(first) = remaining.next() else {
        return Some(false);
    };
    let reverse = !first.ascending;
    let mut ordered_columns = columns[fixed..]
        .iter()
        .filter(|index| !columns[..fixed].contains(index));
    let mut seen = Vec::new();
    for term in std::iter::once(first).chain(remaining) {
        let ExprKind::Column(index) = term.expr.kind else {
            return None;
        };
        let index = index.checked_sub(offset)?;
        if seen.contains(&index) {
            continue;
        }
        let column = table.columns.get(index)?;
        if reverse == term.ascending || (column.nullable && term.nulls_first != reverse) {
            return None;
        }
        let next = ordered_columns.find(|c| !seen.contains(c));
        if next != Some(&index) {
            return None;
        }
        seen.push(index);
    }
    Some(reverse)
}

pub(super) fn choose(
    table: &Table,
    offset: usize,
    predicate: Option<&Expr>,
    order: &[Order],
    required: &[&Expr],
    allow_cover: bool,
    joining: bool,
) -> Access {
    let mut terms = Vec::new();
    if let Some(predicate) = predicate {
        conditions(predicate, offset, table.columns.len(), &mut terms);
    }
    let mut best = None;
    for index in table.all_indexes() {
        let mut columns = index.columns.clone();
        if !index.primary {
            columns.extend(table.primary.columns.iter().copied());
        }
        let mut equality = Vec::new();
        for column in &columns {
            let Some(eq) = terms
                .iter()
                .find(|term| term.column == *column && term.op == Binary::Eq)
            else {
                break;
            };
            equality.push(Equality {
                value: eq.value.clone(),
                allow_null: eq.allow_null,
            });
        }
        let point = index.primary && equality.len() == columns.len();
        let unique = !index.primary
            && index.unique
            && equality.len() >= index.columns.len()
            && equality[..index.columns.len()]
                .iter()
                .all(|eq| !eq.allow_null);
        let intervals = if let Some(next) = columns.get(equality.len()) {
            terms
                .iter()
                .filter(|condition| condition.column == *next && condition.op != Binary::Eq)
                .map(|condition| Interval {
                    op: condition.op,
                    value: condition.value.clone(),
                })
                .collect()
        } else {
            Vec::new()
        };
        let coverage = columns.iter().map(|c| c + offset).collect::<Vec<_>>();
        let covered =
            !index.primary && allow_cover && required.iter().all(|expr| expr.covered(&coverage));
        let ordering = if point || unique {
            Some(false)
        } else {
            ordered(table, &columns, equality.len(), order, offset)
        };
        let useful = index.primary
            || point
            || unique
            || !equality.is_empty()
            || !intervals.is_empty()
            || (!order.is_empty() && ordering.is_some())
            || (covered && !joining);
        if !useful {
            continue;
        }
        let path = if point {
            AccessPath::PrimaryPoint
        } else if unique {
            AccessPath::UniquePoint(index.clone())
        } else if index.primary {
            AccessPath::RowRange
        } else {
            AccessPath::IndexRange(index.clone())
        };
        // Prefer a point lookup, then bounded access. A compatible order or
        // covering index avoids more work on reads with comparable bounds.
        let score = (
            if point {
                3
            } else if unique {
                2
            } else if !equality.is_empty() || !intervals.is_empty() {
                1
            } else {
                0
            },
            equality.len(),
            !intervals.is_empty(),
            !order.is_empty() && ordering.is_some(),
            covered,
            index.primary,
        );
        let fixed = if unique {
            index.columns.len()
        } else {
            equality.len()
        };
        let exact_predicate = !joining
            && predicate.is_none_or(|predicate| {
                exact_equality(predicate, &columns[..fixed], &equality[..fixed], offset)
            });
        if best.as_ref().is_none_or(|(old, _)| score > *old) {
            best = Some((
                score,
                Access {
                    path,
                    ordered: ordering.is_some(),
                    reverse: ordering.unwrap_or(false),
                    covered,
                    exact_predicate,
                    index_residual: allow_cover
                        && !covered
                        && !exact_predicate
                        && !index.primary
                        && !unique
                        && predicate.is_some_and(|expr| expr.covered(&coverage)),
                    columns,
                    equality,
                    intervals,
                },
            ));
        }
    }
    best.expect("every table has a primary index").1
}

impl Access {
    pub(crate) fn for_each_bound_column(&self, visit: &mut impl FnMut(usize)) {
        for eq in &self.equality {
            eq.value.for_each_column(visit);
        }
        for interval in &self.intervals {
            interval.value.for_each_column(visit);
        }
    }

    pub(crate) fn is_full_table_scan(&self) -> bool {
        matches!(self.path, AccessPath::RowRange)
            && self.equality.is_empty()
            && self.intervals.is_empty()
    }

    /// Return `true` when this access path delivers all rows with identical
    /// `GROUP BY` keys contiguously, allowing streaming aggregation.
    ///
    /// Constant group keys (`Literal`, `Parameter`, or equality-fixed columns)
    /// impose no ordering requirement; the remaining non-constant group columns
    /// must match a prefix of the access path's non-fixed key columns in any
    /// permutation.
    pub(crate) fn streams_group(&self, group: &[Expr]) -> bool {
        if group.is_empty() {
            return false;
        }
        if matches!(
            self.path,
            AccessPath::PrimaryPoint | AccessPath::UniquePoint(_)
        ) {
            return true;
        }
        let fixed = self.equality.len();
        let fixed_cols = &self.columns[..fixed];
        let mut needed: Vec<usize> = Vec::new();
        for expr in group {
            match &expr.kind {
                ExprKind::Literal(_) | ExprKind::Parameter(_) => continue,
                ExprKind::Column(col) => {
                    if fixed_cols.contains(col) {
                        continue;
                    }
                    if !needed.contains(col) {
                        needed.push(*col);
                    }
                }
                _ => return false,
            }
        }
        if needed.is_empty() {
            return true;
        }
        let mut ordered_prefix: Vec<usize> = Vec::new();
        for &col in &self.columns[fixed..] {
            if fixed_cols.contains(&col) || ordered_prefix.contains(&col) {
                continue;
            }
            ordered_prefix.push(col);
            if ordered_prefix.len() == needed.len() {
                break;
            }
        }
        ordered_prefix.len() == needed.len()
            && needed.iter().all(|col| ordered_prefix.contains(col))
    }

    /// Build an exact point key without heap allocation for common fixed-width
    /// keys, and without copying variable-length parameter or literal values.
    pub(crate) fn point_key(
        &self,
        table: &Table,
        outer: &[Value],
        params: Params<'_>,
        limit: usize,
    ) -> Result<Option<KeyBytes>> {
        self.point_key_with_budget(table, outer, params, |needed| key_budget(needed, limit))
    }

    pub(crate) fn point_key_with_budget(
        &self,
        table: &Table,
        outer: &[Value],
        params: Params<'_>,
        mut reserve: impl FnMut(usize) -> Result<()>,
    ) -> Result<Option<KeyBytes>> {
        let (id, eq_len) = match &self.path {
            AccessPath::PrimaryPoint => (table.id, self.equality.len()),
            AccessPath::UniquePoint(index) => (index.id, index.columns.len()),
            _ => {
                return Err(Error::new(
                    ErrorKind::InvalidState,
                    "point key requested for range access",
                ));
            }
        };
        reserve(size_of::<u64>())?;
        let mut prefix = KeyBytes::from_slice(&id.to_be_bytes());
        for (column, eq) in self.columns.iter().zip(&self.equality[..eq_len]) {
            let borrowed = eq.value.eval_borrow(outer, params, &[])?;
            let temp = borrowed.owned_size();
            reserve(prefix.len().saturating_add(temp))?;
            let value = borrowed.as_ref();
            let nullable = table.columns[*column].nullable;
            if value == ValueRef::Null && (!eq.allow_null || !nullable) {
                return Ok(None);
            }
            let converted = match value.assign(table.types[*column]) {
                Ok(value) => value,
                Err(error) if error.kind() == ErrorKind::NumericOverflow => return Ok(None),
                Err(error) => return Err(error),
            };
            let next_len = prefix
                .len()
                .saturating_add(encoded_col_key_len(converted, nullable));
            reserve(next_len.saturating_add(temp))?;
            push_col_key_ref(&mut prefix, converted, nullable);
        }
        Ok(Some(prefix))
    }

    pub(crate) fn range(
        &self,
        table: &Table,
        outer: &[Value],
        params: Params<'_>,
        limit: usize,
    ) -> Result<KeyRange> {
        self.range_with_budget(table, outer, params, |needed| key_budget(needed, limit))
    }

    pub(crate) fn range_with_budget(
        &self,
        table: &Table,
        outer: &[Value],
        params: Params<'_>,
        mut reserve: impl FnMut(usize) -> Result<()>,
    ) -> Result<KeyRange> {
        if matches!(
            self.path,
            AccessPath::PrimaryPoint | AccessPath::UniquePoint(_)
        ) {
            return Ok(self
                .point_key_with_budget(table, outer, params, reserve)?
                .map_or(KeyRange::Empty, KeyRange::Point));
        }
        let (id, eq_len) = match &self.path {
            AccessPath::RowRange => (table.id, self.equality.len()),
            AccessPath::IndexRange(index) => (index.id, self.equality.len()),
            _ => unreachable!("point access handled above"),
        };
        reserve(size_of::<u64>())?;
        let mut prefix = KeyBytes::from_slice(&id.to_be_bytes());
        for (column, eq) in self.columns.iter().zip(&self.equality[..eq_len]) {
            let borrowed = eq.value.eval_borrow(outer, params, &[])?;
            let temp = borrowed.owned_size();
            reserve(prefix.len().saturating_add(temp))?;
            let value = borrowed.as_ref();
            let nullable = table.columns[*column].nullable;
            if value == ValueRef::Null && (!eq.allow_null || !nullable) {
                return Ok(KeyRange::Empty);
            }
            let converted = match value.assign(table.types[*column]) {
                Ok(value) => value,
                Err(error) if error.kind() == ErrorKind::NumericOverflow => {
                    return Ok(KeyRange::Empty);
                }
                Err(error) => return Err(error),
            };
            let next_len = prefix
                .len()
                .saturating_add(encoded_col_key_len(converted, nullable));
            reserve(next_len.saturating_add(temp))?;
            push_col_key_ref(&mut prefix, converted, nullable);
        }
        let Some(&next) = self
            .columns
            .get(eq_len)
            .filter(|_| !self.intervals.is_empty())
        else {
            let upper_len = prefix_successor_len(&prefix);
            reserve(prefix.len().saturating_add(upper_len))?;
            let upper = prefix_successor(&prefix);
            let lower = prefix;
            return Ok(if upper.as_ref().is_some_and(|upper| lower >= *upper) {
                KeyRange::Empty
            } else {
                KeyRange::Range { lower, upper }
            });
        };
        let next_nullable = table.columns[next].nullable;
        let init_upper_len = if next_nullable {
            prefix.len().saturating_add(1)
        } else {
            prefix_successor_len(&prefix)
        };
        reserve(
            prefix
                .len()
                .saturating_mul(2)
                .saturating_add(init_upper_len),
        )?;
        let mut lower = prefix.clone();
        let mut upper = if next_nullable {
            // Non-NULL nullable values begin with `0x00`, while `NULL` begins
            // with `0x01`. Every comparison interval excludes `NULL`, so cap
            // `upper` before the trailing `0x01` NULL run.
            let mut null_fence = KeyBytes::with_capacity(prefix.len() + 1);
            null_fence.extend_from_slice(&prefix);
            null_fence.push(1);
            Some(null_fence)
        } else {
            prefix_successor(&prefix)
        };
        for interval in &self.intervals {
            let live_base = prefix
                .len()
                .saturating_add(lower.len())
                .saturating_add(upper.as_ref().map_or(0, |u| u.len()));
            let borrowed = interval.value.eval_borrow(outer, params, &[])?;
            let temp = borrowed.owned_size();
            reserve(live_base.saturating_add(temp))?;
            let value = borrowed.as_ref();
            if value == ValueRef::Null {
                return Ok(KeyRange::Empty);
            }
            let converted = match value.assign(table.types[next]) {
                Ok(value) => value,
                // A wider integer bound may lie outside this column's domain.
                // Scan the equality prefix and allow the residual comparison to decide.
                Err(error) if error.kind() == ErrorKind::NumericOverflow => continue,
                Err(error) => return Err(error),
            };
            let bound_len = prefix
                .len()
                .saturating_add(encoded_col_key_len(converted, next_nullable));
            reserve(live_base.saturating_add(temp).saturating_add(bound_len))?;
            let mut bound = KeyBytes::with_capacity(bound_len);
            bound.extend_from_slice(&prefix);
            push_col_key_ref(&mut bound, converted, next_nullable);
            drop(borrowed);
            match interval.op {
                Binary::Ge => {
                    if bound > lower {
                        lower = bound;
                    }
                }
                Binary::Gt => {
                    let succ_len = prefix_successor_len(&bound);
                    reserve(
                        live_base
                            .saturating_add(bound.len())
                            .saturating_add(succ_len),
                    )?;
                    let Some(successor) = prefix_successor(&bound) else {
                        return Ok(KeyRange::Empty);
                    };
                    if successor > lower {
                        lower = successor;
                    }
                }
                Binary::Lt => {
                    if upper.as_ref().is_none_or(|old| bound < *old) {
                        upper = Some(bound);
                    }
                }
                Binary::Le => {
                    let succ_len = prefix_successor_len(&bound);
                    reserve(
                        live_base
                            .saturating_add(bound.len())
                            .saturating_add(succ_len),
                    )?;
                    if let Some(new) = prefix_successor(&bound)
                        && upper.as_ref().is_none_or(|old| new < *old)
                    {
                        upper = Some(new);
                    }
                }
                _ => {
                    return Err(Error::new(
                        ErrorKind::InvalidState,
                        "invalid range operator",
                    ));
                }
            }
        }
        if upper.as_ref().is_some_and(|upper| lower >= *upper) {
            Ok(KeyRange::Empty)
        } else {
            Ok(KeyRange::Range { lower, upper })
        }
    }

    pub(crate) fn description(&self, table: &Table) -> String {
        let name = match &self.path {
            AccessPath::PrimaryPoint => format!("PrimaryKeyLookup({})", table.name),
            AccessPath::UniquePoint(index) => {
                let kind = if self.covered {
                    "UniqueIndexOnlyLookup"
                } else {
                    "UniqueLookup"
                };
                format!("{kind}({}.{})", table.name, index.name)
            }
            AccessPath::RowRange if self.equality.is_empty() && self.intervals.is_empty() => {
                format!("TableScan({})", table.name)
            }
            AccessPath::RowRange => format!("PrimaryKeyRange({})", table.name),
            AccessPath::IndexRange(index) => {
                let kind = if self.covered {
                    "IndexOnlyScan"
                } else {
                    "IndexScan"
                };
                format!("{kind}({}.{})", table.name, index.name)
            }
        };
        let effective_equalities = match &self.path {
            AccessPath::UniquePoint(index) => index.columns.len(),
            _ => self.equality.len(),
        };
        let column_names = |columns: &[usize]| {
            columns
                .iter()
                .map(|&column| table.columns[column].name.as_str())
                .collect::<Vec<_>>()
                .join(",")
        };
        let equality = self
            .columns
            .iter()
            .zip(&self.equality[..effective_equalities])
            .map(|(&column, eq)| {
                let column = &table.columns[column].name;
                if eq.allow_null {
                    format!("{column} IS NULL")
                } else {
                    format!("{column} = {}", describe_input(&eq.value))
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        // A unique guard is addressed by the unique tuple, not by the
        // appended primary key columns of the corresponding query index.
        let intervals = if matches!(self.path, AccessPath::RowRange | AccessPath::IndexRange(_)) {
            self.columns
                .get(effective_equalities)
                .map(|&column| {
                    self.intervals
                        .iter()
                        .map(|interval| {
                            format!(
                                "{} {} {}",
                                table.columns[column].name,
                                match interval.op {
                                    Binary::Lt => "<",
                                    Binary::Le => "<=",
                                    Binary::Gt => ">",
                                    Binary::Ge => ">=",
                                    _ => unreachable!("bound comparison"),
                                },
                                describe_input(&interval.value)
                            )
                        })
                        .collect::<Vec<_>>()
                        .join(", ")
                })
                .unwrap_or_default()
        } else {
            String::new()
        };
        let available = match self.path {
            AccessPath::UniquePoint(_) | AccessPath::IndexRange(_) => column_names(&self.columns),
            _ => table
                .columns
                .iter()
                .map(|column| column.name.as_str())
                .collect::<Vec<_>>()
                .join(","),
        };
        let key_columns = match &self.path {
            AccessPath::UniquePoint(index) => &self.columns[..index.columns.len()],
            _ => self.columns.as_slice(),
        };
        format!(
            "{name}[keys=({}), equality_prefix={effective_equalities}, equality=({equality}), range=({intervals}), available=({available}), fetch={}, direction={}]",
            column_names(key_columns),
            if self.covered {
                "index_only"
            } else {
                "base_row"
            },
            if self.reverse { "reverse" } else { "forward" },
        )
    }
}

// Key bounds are bound literals or parameter/outer-column references; do not
// turn EXPLAIN into an execution step or expand large text/binary literals.
fn describe_input(expr: &Expr) -> String {
    match &expr.kind {
        ExprKind::Parameter(index) => format!("${}", index + 1),
        ExprKind::Column(index) => format!("outer_column#{}", index + 1),
        ExprKind::Literal(Value::Null) => "NULL".into(),
        ExprKind::Literal(Value::Boolean(value)) => if *value { "TRUE" } else { "FALSE" }.into(),
        ExprKind::Literal(Value::Integer(value)) => value.to_string(),
        ExprKind::Literal(Value::BigInt(value)) => value.to_string(),
        ExprKind::Literal(Value::Text(value)) => format!("TEXT_LITERAL({} bytes)", value.len()),
        ExprKind::Literal(Value::Bytea(value)) => format!("BYTEA_LITERAL({} bytes)", value.len()),
        _ => "expression".into(),
    }
}
