//! Streaming input rows, hash/nested-loop joins, streaming & hash grouping, sorting and projection.

use std::{
    cmp::Ordering,
    collections::{BinaryHeap, HashMap},
    sync::Arc,
};

use super::scan::{DecodeBudget, SourceContext, SourceScan, VisitStep};
use super::{StatementStats, budget, row_size};
use crate::expr::compare;
use crate::plan::{Access, Aggregate, HashJoinSpec, Order, PhysicalPlan, Select};
use crate::storage::{FastBuildHasher, codec::ColumnMask};
use crate::txn::TxnView;
use crate::{Error, ErrorKind, Params, Result, Value, ValueRef};

fn clone_params_bounded(params: Params<'_>, cap: usize) -> Result<Vec<Value>> {
    let total = params.iter().try_fold(0usize, |acc, param| {
        let payload = match *param {
            ValueRef::Text(text) => text.len(),
            ValueRef::Bytea(bytes) => bytes.len(),
            _ => 0,
        };
        acc.checked_add(size_of::<Value>().saturating_add(payload))
            .ok_or_else(|| Error::new(ErrorKind::ResourceLimit, "row memory size overflow"))
    })?;
    budget(total, cap)?;
    let mut owned = Vec::new();
    owned
        .try_reserve_exact(params.len())
        .map_err(|error| Error::caused_by(ErrorKind::ResourceLimit, error))?;
    owned.extend(params.iter().copied().map(Value::from));
    Ok(owned)
}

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
        cap: usize,
    ) -> Result<Self> {
        let owned = clone_params_bounded(params, cap)?;
        Ok(Self {
            plan,
            params: owned,
            input: InputRows::default(),
            offset,
            limit,
            produced: 0,
        })
    }

    /// `retained` is an owned projection that the caller still holds while
    /// this pull runs (the first row of a cardinality probe). It is charged
    /// beside owned parameters through every candidate and projection check.
    pub(super) fn advance(
        &mut self,
        txn: &TxnView,
        stats: &mut StatementStats,
        output: &mut Vec<Value>,
        retained: usize,
    ) -> Result<bool> {
        // The caller still holds the previously projected row here. Release it
        // before any input pull so its payload is gone before the next decoded
        // row is charged.
        output.clear();
        if self.limit.is_some_and(|limit| self.produced >= limit) {
            return Ok(false);
        }
        let PhysicalPlan::Select {
            statement,
            access,
            source_masks,
            hash_joins,
            ..
        } = self.plan.as_ref()
        else {
            unreachable!()
        };
        let cap = txn.statement_limit();
        let extra_live = row_size(&self.params)?.saturating_add(retained);
        with_params(&self.params, |params| {
            let query = QueryInput {
                select: statement,
                access,
                source_masks,
                hash_joins,
                txn,
                params,
            };
            loop {
                debug_assert!(
                    output.is_empty(),
                    "the previous projected row must be released before the next input pull"
                );
                // Recompute remaining before every pull so consuming OFFSET across
                // a batch boundary never over-requests keys on subsequent refills.
                let remaining = self
                    .limit
                    .and_then(|limit| (limit - self.produced).checked_add(self.offset));
                let Some((row, hash_bytes)) = self
                    .input
                    .next_with_hash_bytes(query, stats, remaining, extra_live)?
                else {
                    return Ok(false);
                };
                let base_live = row_size(row)?
                    .saturating_add(extra_live)
                    .saturating_add(hash_bytes);
                budget(base_live, cap)?;
                if self.offset > 0 {
                    eval_discarded(&statement.projection, row, params, &[], base_live, cap)?;
                    self.offset -= 1;
                    continue;
                }
                let mut output_bytes = 0usize;
                for expression in &statement.projection {
                    let value = expression.eval(row, params, &[])?;
                    output_bytes =
                        output_bytes
                            .checked_add(value.owned_size())
                            .ok_or_else(|| {
                                Error::new(ErrorKind::ResourceLimit, "row memory size overflow")
                            })?;
                    budget(base_live.saturating_add(output_bytes), cap)?;
                    output.push(value);
                }
                self.produced += 1;
                return Ok(true);
            }
        })
    }
}

/// Streaming grouped aggregation over an access path that delivers identical
/// group keys contiguously. Retains only O(1) group state and stops early on LIMIT.
pub(super) struct StreamAggCursor {
    plan: Arc<PhysicalPlan>,
    params: Vec<Value>,
    input: InputRows,
    offset: usize,
    limit: Option<usize>,
    produced: usize,
    pending_key: Option<Vec<Value>>,
    pending_group: Option<Group>,
    /// The first row of the next group stays in the single-source input
    /// buffer until this key is consumed, even across separate cursor calls.
    boundary_key: Option<Vec<Value>>,
    exhausted: bool,
}

impl StreamAggCursor {
    pub(super) fn new(
        plan: Arc<PhysicalPlan>,
        params: Params<'_>,
        offset: usize,
        limit: Option<usize>,
        cap: usize,
    ) -> Result<Self> {
        let owned = clone_params_bounded(params, cap)?;
        Ok(Self {
            plan,
            params: owned,
            input: InputRows::default(),
            offset,
            limit,
            produced: 0,
            pending_key: None,
            pending_group: None,
            boundary_key: None,
            exhausted: false,
        })
    }

    /// `retained` is an owned projection that the caller still holds across
    /// this pull; it is charged with owned parameters and the pending group.
    pub(super) fn advance(
        &mut self,
        txn: &TxnView,
        stats: &mut StatementStats,
        output: &mut Vec<Value>,
        retained: usize,
    ) -> Result<bool> {
        // Release the previous projected row before any input pull or boundary
        // handling; the caller cannot observe it once it re-enters the cursor.
        output.clear();
        if self.exhausted || self.limit.is_some_and(|limit| self.produced >= limit) {
            self.exhausted = true;
            return Ok(false);
        }
        let PhysicalPlan::Select {
            statement,
            access,
            source_masks,
            hash_joins,
            ..
        } = self.plan.as_ref()
        else {
            unreachable!()
        };
        let cap = txn.statement_limit();
        let extra_live = row_size(&self.params)?.saturating_add(retained);
        with_params(&self.params, |params| {
            let query = QueryInput {
                select: statement,
                access,
                source_masks,
                hash_joins,
                txn,
                params,
            };
            loop {
                if let Some(bkey) = self.boundary_key.take() {
                    let row = &self.input.row;
                    let mut next_group = Group::new(statement);
                    next_group.add(statement, row, params)?;
                    let live = extra_live
                        .saturating_add(group_cost(&bkey, &next_group)?)
                        .saturating_add(row_size(row)?)
                        .saturating_add(self.input.total_hash_bytes());
                    budget(live, cap)?;
                    self.pending_key = Some(bkey);
                    self.pending_group = Some(next_group);
                    // The boundary row has been folded into the new group, so
                    // the input buffer can release it before the next candidate
                    // is validated and decoded.
                    self.input.row.clear();
                }
                debug_assert!(
                    output.is_empty(),
                    "the previous projected row must be released before the next input pull"
                );
                // The pending group remains owned while the next candidate is
                // decoded and tested against the residual predicate.
                let pending_bytes = match (self.pending_key.as_ref(), self.pending_group.as_ref()) {
                    (Some(key), Some(group)) => group_cost(key, group)?,
                    _ => 0,
                };
                match self.input.next(
                    query,
                    stats,
                    None,
                    extra_live.saturating_add(pending_bytes),
                )? {
                    Some(row) => {
                        if let Some(pkey) = self.pending_key.as_ref()
                            && group_key_matches(&statement.group, pkey, row, params)?
                        {
                            let group = self.pending_group.as_mut().unwrap();
                            group.add(statement, row, params)?;
                            let live = extra_live
                                .saturating_add(group_cost(
                                    self.pending_key.as_ref().unwrap(),
                                    group,
                                )?)
                                .saturating_add(row_size(row)?)
                                .saturating_add(self.input.total_hash_bytes());
                            budget(live, cap)?;
                            continue;
                        }
                        let key = eval_group_key(&statement.group, row, params)?;
                        if self.pending_group.is_none() {
                            let mut next_group = Group::new(statement);
                            next_group.add(statement, row, params)?;
                            let live = extra_live
                                .saturating_add(group_cost(&key, &next_group)?)
                                .saturating_add(row_size(row)?)
                                .saturating_add(self.input.total_hash_bytes());
                            budget(live, cap)?;
                            self.pending_key = Some(key);
                            self.pending_group = Some(next_group);
                            continue;
                        }
                        let fkey = self.pending_key.take().unwrap();
                        let fgroup = self.pending_group.take().unwrap();
                        let boundary_bytes = row_size(&key)?
                            .saturating_add(row_size(row)?)
                            .saturating_add(2 * size_of::<Vec<Value>>());
                        let fgroup_bytes = group_cost(&fkey, &fgroup)?;
                        let base_live = extra_live
                            .saturating_add(fgroup_bytes)
                            .saturating_add(boundary_bytes)
                            .saturating_add(self.input.total_hash_bytes());
                        budget(base_live, cap)?;
                        self.boundary_key = Some(key);
                        if let Some(having) = &statement.having
                            && having.eval_truth(&fkey, params, &fgroup.totals)? != Some(true)
                        {
                            continue;
                        }
                        if self.offset > 0 {
                            eval_discarded(
                                &statement.projection,
                                &fkey,
                                params,
                                &fgroup.totals,
                                base_live,
                                cap,
                            )?;
                            self.offset -= 1;
                            continue;
                        }
                        for expression in &statement.projection {
                            output.push(expression.eval(&fkey, params, &fgroup.totals)?);
                        }
                        budget(base_live.saturating_add(row_size(output)?), cap)?;
                        self.produced += 1;
                        return Ok(true);
                    }
                    None => {
                        self.exhausted = true;
                        debug_assert!(
                            self.input.row.is_empty(),
                            "the decoded input row must be released before final-group projection"
                        );
                        let Some((fkey, fgroup)) =
                            self.pending_key.take().zip(self.pending_group.take())
                        else {
                            return Ok(false);
                        };
                        if let Some(having) = &statement.having
                            && having.eval_truth(&fkey, params, &fgroup.totals)? != Some(true)
                        {
                            return Ok(false);
                        }
                        let base_live = extra_live
                            .saturating_add(group_cost(&fkey, &fgroup)?)
                            .saturating_add(self.input.total_hash_bytes());
                        budget(base_live, cap)?;
                        if self.offset > 0 {
                            eval_discarded(
                                &statement.projection,
                                &fkey,
                                params,
                                &fgroup.totals,
                                base_live,
                                cap,
                            )?;
                            self.offset -= 1;
                            return Ok(false);
                        }
                        for expression in &statement.projection {
                            output.push(expression.eval(&fkey, params, &fgroup.totals)?);
                        }
                        budget(base_live.saturating_add(row_size(output)?), cap)?;
                        self.produced += 1;
                        return Ok(true);
                    }
                }
            }
        })
    }
}

fn group_key_matches(
    exprs: &[crate::expr::Expr],
    current: &[Value],
    row: &[Value],
    params: Params<'_>,
) -> Result<bool> {
    if exprs.len() != current.len() {
        return Ok(false);
    }
    for (expr, cur) in exprs.iter().zip(current) {
        let val = expr.eval_borrow(row, params, &[])?;
        if ValueRef::from(cur) != val.as_ref() {
            return Ok(false);
        }
    }
    Ok(true)
}

fn eval_group_key(
    exprs: &[crate::expr::Expr],
    row: &[Value],
    params: Params<'_>,
) -> Result<Vec<Value>> {
    exprs
        .iter()
        .map(|expr| expr.eval(row, params, &[]))
        .collect()
}

/// Evaluate projection expressions whose values are discarded by OFFSET.
/// PostgreSQL computes the target list for every row it reads, so an
/// expression error remains observable even when the row is skipped.
fn eval_discarded(
    expressions: &[crate::expr::Expr],
    row: &[Value],
    params: Params<'_>,
    aggregates: &[Value],
    base_live: usize,
    cap: usize,
) -> Result<()> {
    let mut evaluated = 0usize;
    for expression in expressions {
        let value = expression.eval(row, params, aggregates)?;
        evaluated = evaluated
            .checked_add(value.owned_size())
            .ok_or_else(|| Error::new(ErrorKind::ResourceLimit, "row memory size overflow"))?;
        budget(base_live.saturating_add(evaluated), cap)?;
    }
    Ok(())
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

/// The planned select, its per-source access paths and masks, and the
/// transaction view and parameters shared by every input pull.
#[derive(Clone, Copy)]
pub(super) struct QueryInput<'a> {
    pub(super) select: &'a Select,
    pub(super) access: &'a [Access],
    pub(super) source_masks: &'a [ColumnMask],
    pub(super) hash_joins: &'a [Option<HashJoinSpec>],
    pub(super) txn: &'a TxnView,
    pub(super) params: Params<'a>,
}

impl<'a> QueryInput<'a> {
    /// The [`SourceContext`] for one source of this select.
    fn source(&self, depth: usize) -> SourceContext<'a> {
        SourceContext {
            txn: self.txn,
            table: &self.select.sources[depth].table,
            access: &self.access[depth],
            mask: &self.source_masks[depth],
            params: self.params,
        }
    }
}

pub(super) fn single_point(
    query: QueryInput<'_>,
    stats: &mut StatementStats,
    offset: usize,
    limit: Option<usize>,
) -> Result<Option<Vec<Value>>> {
    if limit == Some(0) {
        return Ok(None);
    }
    let select = query.select;
    let txn = query.txn;
    let params = query.params;
    let ctx = query.source(0);
    let table = ctx.table;
    let access = ctx.access;
    let mut scan = SourceScan::new(
        txn,
        table,
        access,
        &[],
        params,
        txn.statement_limit(),
        stats,
    )?;
    let mut row = Vec::new();
    if !scan.next_into(&ctx, txn.statement_limit(), stats, &mut row)? {
        return Ok(None);
    }
    let row_bytes = row_size(&row)?;
    budget(row_bytes, txn.statement_limit())?;
    if !access.exact_predicate && !matches_predicate(select, &row, params)? {
        return Ok(None);
    }
    for term in &select.order {
        let value = term.expr.eval(&row, params, &[])?;
        budget(
            row_bytes.saturating_add(value.owned_size()),
            txn.statement_limit(),
        )?;
    }
    if offset != 0 {
        eval_discarded(
            &select.projection,
            &row,
            params,
            &[],
            row_bytes,
            txn.statement_limit(),
        )?;
        return Ok(None);
    }
    if select.projection.iter().enumerate().all(|(i, expr)| {
        matches!(expr.kind, crate::expr::ExprKind::Column(column)
            if !select.projection[..i].iter().any(|before| matches!(before.kind, crate::expr::ExprKind::Column(other) if other == column)))
    }) {
        // A simple distinct-column projection transfers payloads without
        // cloning them, while both `Value` slot arrays remain live together.
        let combined = select
            .projection
            .len()
            .checked_mul(size_of::<Value>())
            .and_then(|slots| row_bytes.checked_add(slots))
            .ok_or_else(|| Error::new(ErrorKind::ResourceLimit, "row memory size overflow"))?;
        budget(combined, txn.statement_limit())?;
        let mut output = Vec::with_capacity(select.projection.len());
        for expr in &select.projection {
            let crate::expr::ExprKind::Column(column) = expr.kind else {
                unreachable!()
            };
            output.push(std::mem::replace(&mut row[column], Value::Null));
        }
        Ok(Some(output))
    } else {
        let mut output = Vec::with_capacity(select.projection.len());
        let mut output_bytes = 0usize;
        for expr in &select.projection {
            let value = expr.eval(&row, params, &[])?;
            output_bytes = output_bytes
                .checked_add(value.owned_size())
                .ok_or_else(|| Error::new(ErrorKind::ResourceLimit, "row memory size overflow"))?;
            budget(
                row_bytes.saturating_add(output_bytes),
                txn.statement_limit(),
            )?;
            output.push(value);
        }
        Ok(Some(output))
    }
}

/// Canonical join-key atom where `INTEGER` and `BIGINT` share one numeric
/// representation (`Int(i64)`), matching `expr::compare` cross-width equality.
#[derive(Clone, PartialEq, Eq, Hash)]
enum JoinKeyAtom {
    Boolean(bool),
    Int(i64),
    Text(String),
    Bytea(Vec<u8>),
}

impl JoinKeyAtom {
    fn from_value(value: &Value) -> Option<Self> {
        Some(match value {
            Value::Null => return None,
            Value::Boolean(b) => Self::Boolean(*b),
            Value::Integer(v) => Self::Int(i64::from(*v)),
            Value::BigInt(v) => Self::Int(*v),
            Value::Text(s) => Self::Text(s.clone()),
            Value::Bytea(b) => Self::Bytea(b.clone()),
        })
    }

    fn owned_size(&self) -> usize {
        size_of::<Self>()
            + match self {
                Self::Text(s) => s.capacity(),
                Self::Bytea(b) => b.capacity(),
                _ => 0,
            }
    }
}

type JoinKey = smallvec::SmallVec<[JoinKeyAtom; 2]>;

fn extract_join_key(row: &[Value], cols: &[usize]) -> Option<JoinKey> {
    let mut key = JoinKey::with_capacity(cols.len());
    for &col in cols {
        key.push(JoinKeyAtom::from_value(row.get(col)?)?);
    }
    Some(key)
}

fn join_key_size(key: &JoinKey) -> usize {
    key.iter().fold(size_of::<JoinKey>(), |acc, atom| {
        acc.saturating_add(atom.owned_size())
    })
}

/// Size of the join key `extract_join_key` will allocate for `row`, computed
/// without cloning the owned `Text`/`Bytea` atoms so the budget can be checked
/// before the allocation. Returns `None` when a NULL component makes the row
/// unmatchable.
fn join_key_size_for_row(row: &[Value], cols: &[usize]) -> Option<usize> {
    let mut size = size_of::<JoinKey>();
    for &col in cols {
        size = size.saturating_add(match row.get(col)? {
            Value::Null => return None,
            Value::Text(text) => size_of::<JoinKeyAtom>() + text.len(),
            Value::Bytea(bytes) => size_of::<JoinKeyAtom>() + bytes.len(),
            Value::Boolean(_) | Value::Integer(_) | Value::BigInt(_) => size_of::<JoinKeyAtom>(),
        });
    }
    Some(size)
}

struct HashBuild {
    map: HashMap<JoinKey, Vec<Vec<Value>>, FastBuildHasher>,
    bytes: usize,
}

enum JoinLevel {
    Scan(Option<SourceScan>),
    Hash {
        table: Option<HashBuild>,
        fallback: bool,
        fallback_scan: Option<SourceScan>,
        probe_key: Option<JoinKey>,
        match_index: usize,
        probing: bool,
    },
}

impl JoinLevel {
    fn hash_bytes(&self) -> usize {
        match self {
            Self::Hash {
                table, probe_key, ..
            } => table
                .as_ref()
                .map_or(0, |build| build.bytes)
                .saturating_add(probe_key.as_ref().map_or(0, join_key_size)),
            _ => 0,
        }
    }
}

#[derive(Default)]
struct InputRows {
    single: Option<SourceScan>,
    levels: Vec<JoinLevel>,
    row: Vec<Value>,
    scratch: Vec<Value>,
    depth: usize,
    done: bool,
    started: bool,
}

/// Drop completed hash tables held by deeper join sources so a candidate at an
/// outer source can use their memory before decoding. Nothing below the outer
/// source has produced output for the incoming candidate, so replacing those
/// levels with nested-loop scans preserves row order and multiplicity.
fn release_hash_tables(levels: &mut [JoinLevel]) -> usize {
    let mut freed = 0usize;
    for level in levels {
        if let JoinLevel::Hash {
            table,
            fallback,
            fallback_scan,
            probe_key,
            match_index,
            probing,
        } = level
            && let Some(built) = table.take()
        {
            freed = freed.saturating_add(built.bytes);
            *fallback = true;
            *fallback_scan = None;
            *probe_key = None;
            *match_index = 0;
            *probing = false;
        }
    }
    freed
}

impl InputRows {
    fn total_hash_bytes(&self) -> usize {
        self.levels
            .iter()
            .fold(0usize, |acc, lvl| acc.saturating_add(lvl.hash_bytes()))
    }

    fn next_with_hash_bytes<'a>(
        &'a mut self,
        query: QueryInput<'_>,
        stats: &mut StatementStats,
        remaining: Option<usize>,
        retained: usize,
    ) -> Result<Option<(&'a [Value], usize)>> {
        if self.next(query, stats, remaining, retained)?.is_none() {
            return Ok(None);
        }
        let hb = self.total_hash_bytes();
        Ok(Some((&self.row, hb)))
    }

    fn next<'a>(
        &'a mut self,
        query: QueryInput<'_>,
        stats: &mut StatementStats,
        remaining: Option<usize>,
        retained: usize,
    ) -> Result<Option<&'a [Value]>> {
        let QueryInput {
            select,
            access,
            hash_joins,
            txn,
            params,
            ..
        } = query;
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
                    txn.statement_limit().saturating_sub(retained),
                    stats,
                )?)
            };
            if scan.next_matching(
                &query.source(0),
                select,
                stats,
                remaining,
                retained,
                &mut self.row,
            )? {
                return Ok(Some(&self.row));
            }
            self.done = true;
            self.single = None;
            // Exhaustion releases the last decoded row. A streaming group has
            // already consumed its boundary row before the pull that returns
            // None, so the final projection cannot still need this buffer.
            self.row.clear();
            return Ok(None);
        }
        if !self.started {
            self.levels = (0..select.sources.len())
                .map(|depth| {
                    if hash_joins.get(depth).is_some_and(Option::is_some) {
                        JoinLevel::Hash {
                            table: None,
                            fallback: false,
                            fallback_scan: None,
                            probe_key: None,
                            match_index: 0,
                            probing: false,
                        }
                    } else {
                        JoinLevel::Scan(None)
                    }
                })
                .collect();
            self.started = true;
        }
        let hash_level_count = hash_joins.iter().filter(|h| h.is_some()).count().max(1);
        let cap = txn.statement_limit();
        let hash_budget = (cap / 2 / hash_level_count).max(1);
        loop {
            let depth = self.depth;
            let source = &select.sources[depth];
            let access = &access[depth];
            let ctx = query.source(depth);
            self.row.truncate(source.offset);
            let outer_live = row_size(&self.row)?;
            let shallow_hash = self.levels[..depth]
                .iter()
                .fold(0usize, |acc, lvl| acc.saturating_add(lvl.hash_bytes()));
            let level_hash = self.levels[depth].hash_bytes();
            let mut deeper_hash = self.levels[depth + 1..]
                .iter()
                .fold(0usize, |acc, lvl| acc.saturating_add(lvl.hash_bytes()));
            // Size the next source's live decode allowance from all currently
            // live bytes: caller-owned values, accumulated outer rows, and live
            // hash tables. Completed tables strictly below `depth` can be
            // released before decoding when a wider candidate needs their
            // budget; hash state at or above `depth` stays charged.
            let expanded_budget = cap
                .saturating_sub(retained)
                .saturating_sub(outer_live)
                .saturating_sub(shallow_hash)
                .saturating_sub(level_hash);
            let current_budget = expanded_budget.saturating_sub(deeper_hash);
            let (head, deeper) = self.levels.split_at_mut(depth + 1);
            let mut matched = false;
            match &mut head[depth] {
                JoinLevel::Scan(slot) => {
                    let mut release_deeper = || {
                        release_hash_tables(deeper);
                        expanded_budget
                    };
                    let mut decode_budget = if deeper_hash > 0 {
                        DecodeBudget::expandable(current_budget, &mut release_deeper)
                    } else {
                        DecodeBudget::fixed(current_budget)
                    };
                    let scan = if let Some(scan) = slot {
                        scan
                    } else {
                        slot.insert(SourceScan::new_with_budget(
                            txn,
                            &source.table,
                            access,
                            &self.row,
                            params,
                            &mut decode_budget,
                            stats,
                        )?)
                    };
                    let has_row =
                        scan.next_into_budget(&ctx, &mut decode_budget, stats, &mut self.scratch)?;
                    if has_row {
                        self.row.append(&mut self.scratch);
                        matched = true;
                    } else {
                        *slot = None;
                    }
                }
                JoinLevel::Hash {
                    table,
                    fallback,
                    fallback_scan,
                    probe_key,
                    match_index,
                    probing,
                } => {
                    let spec = hash_joins[depth].as_ref().expect("hash join spec");
                    // An equality join cannot match a NULL key component. Wait for
                    // a viable outer row before opening the inner scan or building
                    // its hash table, including after a budget fallback.
                    if !*probing
                        && fallback_scan.is_none()
                        && spec
                            .outer_cols
                            .iter()
                            .any(|&column| self.row[column] == Value::Null)
                    {
                        self.depth -= 1;
                        continue;
                    }
                    if !*fallback && table.is_none() {
                        // Lazily build the inner hash table on first probe. The
                        // table may use the headroom left beside the live outer
                        // row and caller-owned bytes; the probe path falls back
                        // to a nested-loop scan when a joined row no longer fits.
                        let scan_budget = current_budget;
                        let level_cap = hash_budget.min(scan_budget);
                        if level_cap == 0 {
                            *fallback = true;
                        } else {
                            let mut build_scan = SourceScan::new(
                                txn,
                                &source.table,
                                access,
                                &[],
                                params,
                                scan_budget,
                                stats,
                            )?;
                            let mut map: HashMap<JoinKey, Vec<Vec<Value>>, FastBuildHasher> =
                                HashMap::default();
                            let mut used = 0usize;
                            let mut exceeded = false;
                            loop {
                                // The partial table's owned rows, keys and headers
                                // are live beside the outer row, caller-owned values
                                // and completed hash tables. Charge them before the
                                // next decode; if a candidate does not fit beside a
                                // non-empty partial table, drop the table before
                                // decoding and fall back to a nested loop so queries
                                // that fit without hashing still succeed.
                                let allowance = scan_budget.saturating_sub(used);
                                let has_row = match build_scan.next_into(
                                    &ctx,
                                    allowance,
                                    stats,
                                    &mut self.scratch,
                                ) {
                                    Ok(has_row) => has_row,
                                    Err(err)
                                        if err.kind() == ErrorKind::ResourceLimit && used > 0 =>
                                    {
                                        exceeded = true;
                                        break;
                                    }
                                    Err(err) => return Err(err),
                                };
                                if !has_row {
                                    break;
                                }
                                let Some(key) = extract_join_key(&self.scratch, &spec.inner_cols)
                                else {
                                    // An equality join cannot match a NULL key
                                    // component. Release the decoded candidate
                                    // before the next pull. One that no longer
                                    // fits beside the partial table drops it and
                                    // replays as a nested loop; only a row that
                                    // cannot fit without hashing is fatal.
                                    let row_bytes = row_size(&self.scratch)?;
                                    self.scratch.clear();
                                    if row_bytes > allowance {
                                        if row_bytes > scan_budget {
                                            return Err(Error::new(
                                                ErrorKind::ResourceLimit,
                                                "statement memory budget exceeded",
                                            ));
                                        }
                                        exceeded = true;
                                        break;
                                    }
                                    continue;
                                };
                                let inner_row = std::mem::take(&mut self.scratch);
                                let row_bytes = row_size(&inner_row)?;
                                let key_overhead = if map.contains_key(&key) {
                                    0
                                } else {
                                    join_key_size(&key).saturating_add(64)
                                };
                                let entry_cost = row_bytes
                                    .saturating_add(size_of::<Vec<Value>>())
                                    .saturating_add(key_overhead);
                                let next_used = used.saturating_add(entry_cost);
                                if next_used > level_cap {
                                    // Hash entry overhead (key, vector header, and
                                    // map slot) or a partial table can push `next_used`
                                    // above the remaining budget even though the row
                                    // itself still fits beside the outer row. Drop the
                                    // table and replay as a nested loop unless the row
                                    // alone exceeds `scan_budget`.
                                    if row_bytes > scan_budget {
                                        return Err(Error::new(
                                            ErrorKind::ResourceLimit,
                                            "statement memory budget exceeded",
                                        ));
                                    }
                                    exceeded = true;
                                    break;
                                }
                                used = next_used;
                                map.entry(key).or_default().push(inner_row);
                            }
                            drop(build_scan);
                            if exceeded {
                                drop(map);
                                *fallback = true;
                            } else {
                                *table = Some(HashBuild { map, bytes: used });
                            }
                        }
                    }
                    if *fallback {
                        let mut release_deeper = || {
                            release_hash_tables(deeper);
                            expanded_budget
                        };
                        let mut decode_budget = if deeper_hash > 0 {
                            DecodeBudget::expandable(current_budget, &mut release_deeper)
                        } else {
                            DecodeBudget::fixed(current_budget)
                        };
                        let scan = if let Some(scan) = fallback_scan {
                            scan
                        } else {
                            fallback_scan.insert(SourceScan::new_with_budget(
                                txn,
                                &source.table,
                                access,
                                &self.row,
                                params,
                                &mut decode_budget,
                                stats,
                            )?)
                        };
                        let has_row = scan.next_into_budget(
                            &ctx,
                            &mut decode_budget,
                            stats,
                            &mut self.scratch,
                        )?;
                        if has_row {
                            self.row.append(&mut self.scratch);
                            matched = true;
                        } else {
                            *fallback_scan = None;
                        }
                    } else {
                        if !*probing {
                            // Decide before cloning the probe key whether it can
                            // coexist with the outer row, the build table and any
                            // completed deeper tables. Release the deeper tables
                            // first; if it still does not fit before the first
                            // match, release this table and replay as a nested
                            // loop instead of rejecting a plan that can execute.
                            if let Some(probe_size) =
                                join_key_size_for_row(&self.row, &spec.outer_cols)
                            {
                                let build = table.as_ref().expect("hash table built");
                                let mut needed = outer_live
                                    .saturating_add(shallow_hash)
                                    .saturating_add(build.bytes)
                                    .saturating_add(deeper_hash)
                                    .saturating_add(retained)
                                    .saturating_add(probe_size);
                                if needed > cap && deeper_hash > 0 {
                                    let freed = release_hash_tables(deeper);
                                    needed = needed.saturating_sub(freed);
                                    // The released tables no longer contribute to the
                                    // deeper charge checked again below.
                                    deeper_hash = deeper_hash.saturating_sub(freed);
                                }
                                if needed > cap {
                                    *table = None;
                                    *fallback = true;
                                    *probing = false;
                                    *probe_key = None;
                                    *match_index = 0;
                                    continue;
                                }
                            }
                            *probe_key = extract_join_key(&self.row, &spec.outer_cols);
                            *match_index = 0;
                            *probing = true;
                        }
                        let build = table.as_ref().expect("hash table built");
                        if let Some(key) = probe_key.as_ref()
                            && let Some(rows) = build.map.get(key)
                            && *match_index < rows.len()
                        {
                            let match_bytes = row_size(&rows[*match_index])?;
                            let mut needed = outer_live
                                .saturating_add(match_bytes)
                                .saturating_add(shallow_hash)
                                .saturating_add(build.bytes)
                                .saturating_add(deeper_hash)
                                .saturating_add(retained)
                                // The retained probe key stays live beside the
                                // cloned match, consistent with `hash_bytes`.
                                .saturating_add(join_key_size(key));
                            if needed > cap && deeper_hash > 0 {
                                let freed = release_hash_tables(deeper);
                                needed = needed.saturating_sub(freed);
                            }
                            if needed > cap {
                                if *match_index == 0 {
                                    // Before any match has been emitted for this outer
                                    // row, release the hash table before cloning the
                                    // match and replay the probe as a nested-loop scan.
                                    *table = None;
                                    *fallback = true;
                                    *probing = false;
                                    *probe_key = None;
                                    *match_index = 0;
                                    continue;
                                }
                                budget(needed, cap)?;
                            }
                            self.row.extend(rows[*match_index].iter().cloned());
                            *match_index += 1;
                            matched = true;
                        } else {
                            *probing = false;
                            *probe_key = None;
                            *match_index = 0;
                        }
                    }
                }
            }
            if matched {
                let row_bytes = row_size(&self.row)?;
                let total_hash = self.total_hash_bytes();
                budget(
                    row_bytes
                        .saturating_add(total_hash)
                        .saturating_add(retained),
                    cap,
                )?;
                if let Some(on) = &source.on
                    && on.eval_truth(&self.row, params, &[])? != Some(true)
                {
                    continue;
                }
                if depth + 1 < select.sources.len() {
                    self.depth += 1;
                } else if matches_predicate(select, &self.row, params)? {
                    return Ok(Some(&self.row));
                }
            } else {
                if depth == 0 {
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
        Ok(predicate.eval_truth(row, params, &[])? == Some(true))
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
        let Some(value) = expr.eval_i64(&[], params, &[])? else {
            return Ok(None);
        };
        let n = usize::try_from(value).map_err(|_| {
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

fn compare_order_slices(a: &[Value], b: &[Value], terms: &[Order]) -> Ordering {
    for ((a, b), term) in a.iter().zip(b).zip(terms) {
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

fn compare_order(a: &OutputRow, b: &OutputRow, terms: &[Order]) -> Ordering {
    compare_order_slices(&a.order, &b.order, terms)
}

#[inline]
fn param_owned_size(param: ValueRef<'_>) -> usize {
    let extra = match param {
        ValueRef::Text(s) => s.len(),
        ValueRef::Bytea(b) => b.len(),
        _ => 0,
    };
    size_of::<Value>().saturating_add(extra)
}

struct RankedRow<'a> {
    row: OutputRow,
    terms: &'a [Order],
    ordinal: usize,
    payload: usize,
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
    query: QueryInput<'_>,
    stats: &mut StatementStats,
    keep: usize,
    offset: usize,
) -> Result<Vec<Vec<Value>>> {
    let select = query.select;
    let txn = query.txn;
    let params = query.params;
    let mut heap: BinaryHeap<RankedRow<'_>> = BinaryHeap::new();
    let mut input = InputRows::default();
    let mut retained = 0usize;
    let mut ordinal = 0usize;
    let slot = size_of::<RankedRow>();
    let cap = txn.statement_limit();
    let mut order_buf: Vec<Value> = Vec::with_capacity(select.order.len());
    let mut computed_buf: smallvec::SmallVec<[(usize, Value); 4]> = smallvec::SmallVec::new();
    loop {
        // Release the previous candidate's sort keys and computed projections
        // before pulling the next input row. A discarded candidate may carry
        // wide scratch payloads that would otherwise stay live across the next
        // decode and the final heap conversion.
        order_buf.clear();
        computed_buf.clear();
        debug_assert!(
            order_buf.is_empty() && computed_buf.is_empty(),
            "sort and projection scratch must be released before the next input pull"
        );
        let Some((values, hash_bytes)) = input.next_with_hash_bytes(
            query,
            stats,
            None,
            retained.saturating_add(heap.capacity().saturating_mul(slot)),
        )?
        else {
            break;
        };
        let working = row_size(values)?;
        let mut order_bytes = 0usize;
        for term in &select.order {
            let v = term.expr.eval(values, params, &[])?;
            order_bytes = order_bytes
                .checked_add(v.owned_size())
                .ok_or_else(|| Error::new(ErrorKind::ResourceLimit, "row memory size overflow"))?;
            order_buf.push(v);
        }
        let mut proj_bytes = 0usize;
        for (idx, expr) in select.projection.iter().enumerate() {
            let elem_size = match &expr.kind {
                crate::expr::ExprKind::Literal(v) => v.owned_size(),
                crate::expr::ExprKind::Column(c) if *c < values.len() => values[*c].owned_size(),
                crate::expr::ExprKind::Parameter(p) if *p < params.len() => {
                    param_owned_size(params[*p])
                }
                _ => {
                    let v = expr.eval(values, params, &[])?;
                    let sz = v.owned_size();
                    computed_buf.push((idx, v));
                    sz
                }
            };
            proj_bytes = proj_bytes
                .checked_add(elem_size)
                .ok_or_else(|| Error::new(ErrorKind::ResourceLimit, "row memory size overflow"))?;
        }
        let payload = proj_bytes.saturating_add(order_bytes);
        let cur_ordinal = ordinal;
        ordinal += 1;
        let live = retained
            .saturating_add(working)
            .saturating_add(payload)
            .saturating_add(hash_bytes)
            .saturating_add(slot);
        budget(
            live.saturating_add(heap.capacity().saturating_mul(slot)),
            cap,
        )?;
        if heap.len() == keep {
            // `cur_ordinal > worst.ordinal`, so ties always sort after `worst`.
            if !compare_order_slices(&order_buf, &heap.peek().unwrap().row.order, &select.order)
                .is_lt()
            {
                continue;
            }
            let mut proj_vals = Vec::with_capacity(select.projection.len());
            let mut comp_iter = computed_buf.drain(..).peekable();
            for (idx, expr) in select.projection.iter().enumerate() {
                if comp_iter.peek().is_some_and(|(ci, _)| *ci == idx) {
                    proj_vals.push(comp_iter.next().unwrap().1);
                } else {
                    proj_vals.push(expr.eval(values, params, &[])?);
                }
            }
            let stored = row_size(&proj_vals)?.saturating_add(row_size(&order_buf)?);
            let mut worst = heap.peek_mut().unwrap();
            retained -= worst.payload;
            std::mem::swap(&mut worst.row.order, &mut order_buf);
            worst.row.values = proj_vals;
            worst.ordinal = cur_ordinal;
            worst.payload = stored;
            retained += stored;
            // The evicted row's sort keys now live in the scratch buffer; drop
            // them immediately instead of holding them until the next pull.
            order_buf.clear();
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
            let mut proj_vals = Vec::with_capacity(select.projection.len());
            let mut comp_iter = computed_buf.drain(..).peekable();
            for (idx, expr) in select.projection.iter().enumerate() {
                if comp_iter.peek().is_some_and(|(ci, _)| *ci == idx) {
                    proj_vals.push(comp_iter.next().unwrap().1);
                } else {
                    proj_vals.push(expr.eval(values, params, &[])?);
                }
            }
            let candidate_order =
                std::mem::replace(&mut order_buf, Vec::with_capacity(select.order.len()));
            let stored = row_size(&proj_vals)?.saturating_add(row_size(&candidate_order)?);
            heap.push(RankedRow {
                row: OutputRow {
                    values: proj_vals,
                    order: candidate_order,
                },
                terms: &select.order,
                ordinal: cur_ordinal,
                payload: stored,
            });
            retained += stored;
        }
    }
    drop(input);
    debug_assert!(
        order_buf.is_empty() && computed_buf.is_empty(),
        "sort and projection scratch must be released before final heap conversion"
    );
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
                Aggregate::Sum(_) | Aggregate::Min(_) | Aggregate::Max(_) => Value::Null,
            })
            .collect();
        Self { totals }
    }

    fn add(&mut self, select: &Select, row: &[Value], params: Params<'_>) -> Result<()> {
        for (aggregate, total) in select.aggregates.iter().zip(&mut self.totals) {
            let increment = match aggregate {
                Aggregate::Count(None) => 1,
                Aggregate::Count(Some(value)) => {
                    if value.eval_is_null(row, params, &[])? {
                        continue;
                    }
                    1
                }
                Aggregate::Sum(value) => {
                    let Some(val) = value.eval_i64(row, params, &[])? else {
                        continue;
                    };
                    val
                }
                Aggregate::Min(expr) | Aggregate::Max(expr) => {
                    let value = expr.eval(row, params, &[])?;
                    if value != Value::Null {
                        let extreme = if matches!(aggregate, Aggregate::Min(_)) {
                            Ordering::Less
                        } else {
                            Ordering::Greater
                        };
                        if *total == Value::Null || compare(&value, total) == extreme {
                            *total = value;
                        }
                    }
                    continue;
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
    query: QueryInput<'_>,
    stats: &mut StatementStats,
    flags: (bool, bool),
    limits: (usize, Option<usize>),
) -> Result<Vec<Vec<Value>>> {
    let select = query.select;
    let txn = query.txn;
    let params = query.params;
    let (sort, stream_aggregate) = flags;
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
        return top_n(query, stats, keep, offset);
    }
    if grouped && select.group.is_empty() {
        // Ungrouped aggregate (e.g. SELECT COUNT(*), SUM(x)): always produces one
        // group even on empty input, without allocating a HashMap.
        let mut group = Group::new(select);
        let mut group_live = group_cost(&[], &group)?;
        budget(group_live, cap)?;
        while let Some(row) = input.next(query, stats, None, group_live)? {
            group.add(select, row, params)?;
            group_live = group_cost(&[], &group)?;
            budget(
                group_live
                    .saturating_add(row_size(row)?)
                    .saturating_add(input.total_hash_bytes()),
                cap,
            )?;
        }
        drop(input);
        let passes = match &select.having {
            Some(having) => having.eval_truth(&[], params, &group.totals)? == Some(true),
            None => true,
        };
        if passes {
            let group_bytes = group_cost(&[], &group)?;
            let row = output_row(select, &[], params, &group.totals, sort)?;
            let row_bytes = output_size(&row)?;
            budget(group_bytes.saturating_add(row_bytes), cap)?;
            rows.push(row);
            used = row_bytes;
        }
    } else if grouped && stream_aggregate {
        // Ordered streaming aggregate followed by a post-aggregate sort (e.g. ORDER BY COUNT(*)):
        // only O(1) active group state is held during the scan.
        let mut current_key: Option<Vec<Value>> = None;
        let mut current_group: Option<Group> = None;
        let emit_group = |key: Vec<Value>,
                          group: Group,
                          extra_live: usize,
                          used: &mut usize,
                          rows: &mut Vec<OutputRow>|
         -> Result<()> {
            if let Some(having) = &select.having
                && having.eval_truth(&key, params, &group.totals)? != Some(true)
            {
                return Ok(());
            }
            let group_bytes = group_cost(&key, &group)?;
            let row = output_row(select, &key, params, &group.totals, sort)?;
            let row_bytes = output_size(&row)?;
            budget(
                used.saturating_add(row_bytes)
                    .saturating_add(group_bytes)
                    .saturating_add(extra_live),
                cap,
            )?;
            *used = used.saturating_add(row_bytes);
            rows.push(row);
            Ok(())
        };
        loop {
            let current_live = match (current_key.as_ref(), current_group.as_ref()) {
                (Some(key), Some(group)) => group_cost(key, group)?,
                _ => 0,
            };
            let Some(row) = input.next(query, stats, None, used.saturating_add(current_live))?
            else {
                break;
            };
            if let Some(ckey) = current_key.as_ref()
                && group_key_matches(&select.group, ckey, row, params)?
            {
                let group = current_group.as_mut().unwrap();
                group.add(select, row, params)?;
                let cur_bytes = group_cost(current_key.as_ref().unwrap(), group)?;
                budget(
                    used.saturating_add(cur_bytes)
                        .saturating_add(row_size(row)?)
                        .saturating_add(input.total_hash_bytes()),
                    cap,
                )?;
                continue;
            }
            let key = eval_group_key(&select.group, row, params)?;
            let mut next_group = Group::new(select);
            next_group.add(select, row, params)?;
            let row_bytes = row_size(row)?;
            let next_bytes = group_cost(&key, &next_group)?;
            let prev_bytes = match (current_key.as_ref(), current_group.as_ref()) {
                (Some(pk), Some(pg)) => group_cost(pk, pg)?,
                _ => 0,
            };
            let hash_bytes = input.total_hash_bytes();
            budget(
                used.saturating_add(prev_bytes)
                    .saturating_add(next_bytes)
                    .saturating_add(row_bytes)
                    .saturating_add(hash_bytes),
                cap,
            )?;
            if let (Some(prev_key), Some(prev_group)) =
                (current_key.replace(key), current_group.replace(next_group))
            {
                emit_group(
                    prev_key,
                    prev_group,
                    // The decoded boundary row stays live until the next input
                    // pull, so it coexists with the emitted projection, the next
                    // group state and any join state.
                    row_bytes
                        .saturating_add(next_bytes)
                        .saturating_add(hash_bytes),
                    &mut used,
                    &mut rows,
                )?;
            }
        }
        debug_assert!(
            input.row.is_empty(),
            "exhaustion must release the decoded row before final-group projection"
        );
        drop(input);
        if let (Some(last_key), Some(last_group)) = (current_key.take(), current_group.take()) {
            emit_group(last_key, last_group, 0, &mut used, &mut rows)?;
        }
    } else if grouped {
        let mut groups: HashMap<Vec<Value>, Group, FastBuildHasher> = HashMap::default();
        let mut key_buf: Vec<Value> = Vec::with_capacity(select.group.len());
        loop {
            debug_assert!(
                key_buf.is_empty(),
                "temporary group key must be released before the next input pull"
            );
            let Some((row, hash_bytes)) = input.next_with_hash_bytes(query, stats, None, used)?
            else {
                break;
            };
            for expr in &select.group {
                key_buf.push(expr.eval(row, params, &[])?);
            }
            let row_bytes = row_size(row)?;
            let key_bytes = row_size(&key_buf)?;
            if let Some(group) = groups.get_mut(key_buf.as_slice()) {
                let totals_before = row_size(&group.totals)?;
                group.add(select, row, params)?;
                let totals_after = row_size(&group.totals)?;
                used = used
                    .saturating_sub(totals_before)
                    .saturating_add(totals_after);
                // The temporary lookup key coexists with its charged owned copy,
                // and the input row plus join state stay live for this iteration.
                budget(
                    used.saturating_add(row_bytes)
                        .saturating_add(key_bytes)
                        .saturating_add(hash_bytes),
                    cap,
                )?;
                // The retained group owns its key. Release the temporary values
                // before the next input pull or the final output projection so
                // they cannot outlive their accounting window.
                key_buf.clear();
                continue;
            }
            let mut group = Group::new(select);
            group.add(select, row, params)?;
            let group_bytes = group_cost(&key_buf, &group)?;
            let owned_key = std::mem::replace(&mut key_buf, Vec::with_capacity(select.group.len()));
            groups.insert(owned_key, group);
            used = used.saturating_add(group_bytes);
            // The owned key and group state are charged through `group_bytes`;
            // the input row and retained join hashes remain live until the next
            // pull replaces the row.
            budget(
                used.saturating_add(row_bytes).saturating_add(hash_bytes),
                cap,
            )?;
        }
        drop(input);
        debug_assert!(
            key_buf.is_empty(),
            "temporary group key must be released before output projection"
        );
        for (key, group) in groups {
            let group_bytes = group_cost(&key, &group)?;
            let remaining = used.saturating_sub(group_bytes);
            if let Some(having) = &select.having
                && having.eval_truth(&key, params, &group.totals)? != Some(true)
            {
                // The skipped group's key and state are dropped here. Retire
                // their charge so later projections are not overcounted.
                used = remaining;
                continue;
            }
            let row = output_row(select, &key, params, &group.totals, sort)?;
            let row_bytes = output_size(&row)?;
            // The projected group still owns its key and state while the row is
            // built; the remaining groups and buffered output stay charged.
            // Once this iteration drops the group, only its output remains.
            budget(
                remaining
                    .saturating_add(group_bytes)
                    .saturating_add(row_bytes),
                cap,
            )?;
            used = remaining.saturating_add(row_bytes);
            rows.push(row);
        }
    } else {
        while let Some(row) = input.next(query, stats, None, used)? {
            // The decoded input row stays live while the projection and sort
            // keys are built beside earlier buffered output and join state.
            let row_bytes = row_size(row)?;
            let row = output_row(select, row, params, &[], sort)?;
            let output_bytes = output_size(&row)?;
            budget(
                used.saturating_add(row_bytes)
                    .saturating_add(output_bytes)
                    .saturating_add(input.total_hash_bytes()),
                cap,
            )?;
            used = used.saturating_add(output_bytes);
            rows.push(row);
        }
        // Release the input, including any retained join hash state and probe
        // key, before the final destination-header accounting and collection.
        drop(input);
    }
    if sort {
        rows.sort_unstable_by(|a, b| compare_order(a, b, &select.order));
    }
    // The buffered rows stay owned while the destination vector allocates one
    // header per delivered row. Their value buffers move rather than copy, so
    // only the new headers are added to the output already charged in `used`.
    let delivered = rows
        .len()
        .saturating_sub(offset)
        .min(limit.unwrap_or(usize::MAX));
    budget(
        used.saturating_add(delivered.saturating_mul(size_of::<Vec<Value>>())),
        cap,
    )?;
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
    query: QueryInput<'_>,
    stats: &mut StatementStats,
    mut offset: usize,
    limit: Option<usize>,
) -> Result<Option<Vec<Value>>> {
    let select = query.select;
    let txn = query.txn;
    let params = query.params;
    let ctx = query.source(0);
    let access = ctx.access;
    let Some(limit) = limit else {
        return Ok(None);
    };
    let width = select.projection.len();
    let max_bytes = limit
        .saturating_mul(width)
        .saturating_mul(size_of::<Value>());
    if width == 0
        || limit > 256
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
    let qualifying_limit = offset.checked_add(limit);
    let physical_limit = (access.covered && access.exact_predicate)
        .then_some(qualifying_limit)
        .flatten();
    let direct_cols: Option<smallvec::SmallVec<[usize; 8]>> = select
        .projection
        .iter()
        .map(|expr| match expr.kind {
            crate::expr::ExprKind::Column(col) => Some(col),
            _ => None,
        })
        .collect();
    let row_limit = txn.statement_limit().saturating_sub(max_bytes);
    let fixed_covered = access.covered
        && match &access.path {
            crate::plan::AccessPath::IndexRange(index) => {
                let table = &select.sources[0].table;
                index
                    .columns
                    .iter()
                    .chain(&table.primary.columns)
                    .all(|&c| {
                        !matches!(
                            table.types[c],
                            crate::types::SqlType::Text | crate::types::SqlType::Bytea
                        )
                    })
            }
            _ => false,
        };
    let mut checked_fixed = false;
    // The plan guarantees the native scan order, while the residual determines
    // whether a candidate contributes to LIMIT. The reserved output slots stay
    // live for the whole scan, so every candidate is charged beside them.
    super::scan::visit_range(
        &ctx,
        select,
        stats,
        physical_limit,
        qualifying_limit,
        max_bytes,
        |row| {
            if fixed_covered {
                if !checked_fixed {
                    budget(row.len().saturating_mul(size_of::<Value>()), row_limit)?;
                    checked_fixed = true;
                }
            } else {
                budget(row_size(row)?, row_limit)?;
            }
            if !(access.exact_predicate || (access.index_residual && txn.is_read_only()))
                && !matches_predicate(select, row, params)?
            {
                return Ok(VisitStep::Skip);
            }
            if offset > 0 {
                if direct_cols.is_none() {
                    let base_live = if fixed_covered {
                        row.len().saturating_mul(size_of::<Value>())
                    } else {
                        row_size(row)?
                    };
                    eval_discarded(&select.projection, row, params, &[], base_live, row_limit)?;
                }
                offset -= 1;
                return Ok(VisitStep::Accepted);
            }
            if let Some(cols) = &direct_cols {
                for &col in cols {
                    output.push(row[col].clone());
                }
            } else {
                for expr in &select.projection {
                    output.push(expr.eval(row, params, &[])?);
                }
            }
            produced += 1;
            Ok(if produced < limit {
                VisitStep::Accepted
            } else {
                VisitStep::Stop
            })
        },
    )?;
    Ok(Some(output))
}
