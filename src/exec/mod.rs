//! Execute physical plans in the active transaction and lend one row at a time.

mod mutate;
mod query;
mod scan;
mod verify;

pub(crate) use mutate::import_row;
pub use verify::IntegrityReport;
pub(crate) use verify::verify;

use std::sync::Arc;

use crate::plan::PhysicalPlan;
use crate::txn::TxnView;
use crate::types::OwnedRow;
use crate::{Error, ErrorKind, Params, Result, RowRef, Value};
use query::QueryStream;

// Borrow cached prepared plans without `Arc` refcount churn until promotion to
// a streaming cursor. A one-shot plan is allocated once as a shared plan so
// promotion only moves the handle instead of allocating a second copy.
pub(crate) enum PlanHandle<'a> {
    Owned(Arc<PhysicalPlan>),
    Borrowed(std::cell::Ref<'a, Arc<PhysicalPlan>>),
}

impl PlanHandle<'_> {
    #[inline]
    pub(crate) fn as_ref(&self) -> &PhysicalPlan {
        match self {
            Self::Owned(plan) => plan,
            Self::Borrowed(plan) => plan,
        }
    }

    #[inline]
    pub(crate) fn into_shared(self) -> Arc<PhysicalPlan> {
        match self {
            Self::Owned(plan) => plan,
            Self::Borrowed(plan) => Arc::clone(&*plan),
        }
    }
}

/// Logical data operations performed by a statement, excluding catalog probes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StatementStats {
    pub row_gets: u64,
    pub unique_gets: u64,
    pub row_scans: u64,
    pub index_scans: u64,
    pub row_visits: u64,
    pub index_visits: u64,
    pub row_writes: u64,
    pub index_writes: u64,
    pub unique_writes: u64,
}

pub(crate) fn execute(
    plan: &PhysicalPlan,
    params: Params<'_>,
    txn: &mut TxnView,
) -> Result<(u64, StatementStats)> {
    if matches!(
        plan,
        PhysicalPlan::Noop
            | PhysicalPlan::CreateTable(_)
            | PhysicalPlan::CreateIndex(..)
            | PhysicalPlan::DropTables(_)
    ) {
        txn.mark_ddl();
    }
    let mutation = mutate::run(plan, params, txn)?;
    Ok((mutation.affected, mutation.stats))
}

pub(crate) fn query(plan: PlanHandle<'_>, params: Params<'_>, txn: &mut TxnView) -> Result<Cursor> {
    let cursor = match plan.as_ref() {
        PhysicalPlan::Explain(description) => {
            budget(
                description.len().saturating_add(size_of::<Value>()),
                txn.statement_limit(),
            )?;
            Cursor::buffered(
                vec![vec![Value::Text(description.clone())]],
                StatementStats::default(),
            )
        }
        PhysicalPlan::Select {
            statement,
            access,
            source_masks,
            sort,
            stream_aggregate,
            hash_joins,
            point_projection,
        } => {
            let (offset, limit) = query::limits(statement, params)?;
            if limit == Some(0) {
                return Ok(Cursor::buffered(Vec::new(), StatementStats::default()));
            }
            if *stream_aggregate && !*sort {
                Cursor {
                    state: CursorState::StreamAggregate(Box::new(query::StreamAggCursor::new(
                        plan.into_shared(),
                        params,
                        offset,
                        limit,
                        txn.statement_limit(),
                    )?)),
                    current: Vec::new(),
                    stats: StatementStats::default(),
                }
            } else if *sort
                || !statement.aggregates.is_empty()
                || !statement.group.is_empty()
                || statement.having.is_some()
            {
                let mut stats = StatementStats::default();
                let rows = query::materialize(
                    query::QueryInput {
                        select: statement,
                        access,
                        source_masks,
                        hash_joins,
                        txn,
                        params,
                    },
                    &mut stats,
                    (*sort, *stream_aggregate),
                    (offset, limit),
                )?;
                Cursor::buffered(rows, stats)
            } else if statement.sources.len() == 1
                && matches!(
                    access[0].path,
                    crate::plan::AccessPath::PrimaryPoint | crate::plan::AccessPath::UniquePoint(_)
                )
            {
                if txn.is_read_only()
                    && let Some(fields) = point_projection
                {
                    return encoded_point(
                        &statement.sources[0].table,
                        &access[0],
                        fields,
                        txn,
                        params,
                        (offset, limit),
                    );
                }
                let mut stats = StatementStats::default();
                let row = query::single_point(
                    query::QueryInput {
                        select: statement,
                        access,
                        source_masks,
                        hash_joins,
                        txn,
                        params,
                    },
                    &mut stats,
                    offset,
                    limit,
                )?;
                Cursor {
                    state: CursorState::Single(row),
                    current: Vec::new(),
                    stats,
                }
            } else if statement.sources.len() == 1 {
                let mut stats = StatementStats::default();
                if let Some(rows) = query::short_range(
                    query::QueryInput {
                        select: statement,
                        access,
                        source_masks,
                        hash_joins,
                        txn,
                        params,
                    },
                    &mut stats,
                    offset,
                    limit,
                )? {
                    Cursor {
                        state: CursorState::Flat {
                            values: rows,
                            width: statement.projection.len(),
                            next: 0,
                        },
                        current: Vec::new(),
                        stats,
                    }
                } else {
                    Cursor {
                        state: CursorState::Stream(Box::new(QueryStream::new(
                            plan.into_shared(),
                            params,
                            offset,
                            limit,
                            txn.statement_limit(),
                        )?)),
                        current: Vec::new(),
                        stats,
                    }
                }
            } else {
                Cursor {
                    state: CursorState::Stream(Box::new(QueryStream::new(
                        plan.into_shared(),
                        params,
                        offset,
                        limit,
                        txn.statement_limit(),
                    )?)),
                    current: Vec::new(),
                    stats: StatementStats::default(),
                }
            }
        }
        _ => {
            let mutation = mutate::run(plan.as_ref(), params, txn)?;
            Cursor::buffered(mutation.returning, mutation.stats)
        }
    };
    Ok(cursor)
}

/// Fast path for `query_optional` on an exact primary-key column projection:
/// borrows `ReadCache` / `COLD_BLOCK_SCRATCH` in place and decodes directly into
/// `OwnedRow` without constructing a `Cursor` or bumping `Arc` refcounts.
pub(crate) fn try_query_optional(
    plan: &PhysicalPlan,
    params: Params<'_>,
    txn: &TxnView,
) -> Option<Result<(Option<OwnedRow>, StatementStats)>> {
    let PhysicalPlan::Select {
        statement,
        access,
        point_projection: Some(projection),
        ..
    } = plan
    else {
        return None;
    };
    Some((|| {
        let (offset, limit) = query::limits(statement, params)?;
        if limit == Some(0) {
            return Ok((None, StatementStats::default()));
        }
        let table = &statement.sources[0].table;
        let cap = txn.statement_limit();
        let Some(key) = access[0].point_key(table, &[], params, cap)? else {
            return Ok((None, StatementStats::default()));
        };
        let key_cost = live_key_cost(&key);
        // Charge both live key forms before the lookup so a miss is bounded too.
        budget(key_cost, cap)?;
        let stats = StatementStats {
            row_gets: 1,
            ..Default::default()
        };
        let native = txn.native()?;
        let row = native.with_point_row(table.id, &key, |entry| {
            let Some((bytes, trusted)) = entry else {
                return Ok(None);
            };
            budget(bytes.len().saturating_add(key_cost), cap)?;
            if !trusted {
                crate::storage::codec::validate_row_bytes(bytes, &table.layout)?;
            }
            if offset != 0 {
                return Ok(None);
            }
            let prospective =
                crate::storage::codec::projected_owned_size(bytes, &table.layout, projection)?;
            budget(
                bytes
                    .len()
                    .saturating_add(prospective)
                    .saturating_add(key_cost),
                cap,
            )?;
            let values = crate::storage::codec::project_owned_with_layout(
                bytes,
                &table.layout,
                true,
                projection,
            )?;
            Ok(Some(OwnedRow::from_vec(values)))
        })?;
        Ok((row, stats))
    })())
}

fn encoded_point(
    table: &crate::catalog::Table,
    access: &crate::plan::Access,
    projection: &[(usize, usize)],
    txn: &TxnView,
    params: Params<'_>,
    limits: (usize, Option<usize>),
) -> Result<Cursor> {
    let (offset, limit) = limits;
    let mut stats = StatementStats::default();
    let cap = txn.statement_limit();
    let key = if limit != Some(0) {
        access.point_key(table, &[], params, cap)?
    } else {
        None
    };
    let key_cost = key.as_ref().map_or(0, |key| live_key_cost(key));
    // Charge both live key forms before the lookup so a miss is bounded too.
    // Without a key the cost is zero, which never exceeds the cap.
    budget(key_cost, cap)?;
    let bytes = match key.as_ref() {
        Some(key) => {
            stats.row_gets = 1;
            txn.native()?
                .read_pinned(crate::storage::PhysicalTable::Rows, key, cap)?
        }
        None => None,
    };
    // `read_pinned` drops the native lookup key it built, so only the caller's
    // logical key stays live beside the encoded row and the projected fields.
    let key_live = key.as_ref().map_or(0, |key| key.len());
    let value = bytes
        .map(|bytes| {
            budget(
                bytes
                    .as_slice()
                    .len()
                    .saturating_add(
                        projection
                            .len()
                            .saturating_mul(size_of::<crate::types::Field>()),
                    )
                    .saturating_add(key_live),
                cap,
            )?;
            let trusted = bytes.is_validated_for(table.id);
            let fields = crate::storage::codec::project_fields_with_layout(
                bytes.as_slice(),
                &table.layout,
                trusted,
                projection,
            )?;
            if !trusted {
                bytes.mark_validated_for(table.id);
            }
            Ok(if offset == 0 {
                Some((bytes, fields))
            } else {
                None
            })
        })
        .transpose()?
        .flatten();
    Ok(Cursor {
        state: CursorState::Encoded {
            value,
            emitted: false,
        },
        current: Vec::new(),
        stats,
    })
}

pub(crate) struct Cursor {
    state: CursorState,
    current: Vec<Value>,
    stats: StatementStats,
}

enum CursorState {
    Encoded {
        value: Option<(crate::storage::StorageBytes, crate::types::Fields)>,
        emitted: bool,
    },
    Flat {
        values: Vec<Value>,
        width: usize,
        next: usize,
    },
    Single(Option<Vec<Value>>),
    Stream(Box<QueryStream>),
    StreamAggregate(Box<query::StreamAggCursor>),
    Buffered(std::vec::IntoIter<Vec<Value>>),
    Finished,
}

impl Cursor {
    fn buffered(rows: Vec<Vec<Value>>, stats: StatementStats) -> Self {
        Self {
            state: CursorState::Buffered(rows.into_iter()),
            current: Vec::new(),
            stats,
        }
    }

    pub(crate) fn next(&mut self, txn: Option<&TxnView>) -> Result<Option<RowRef<'_>>> {
        let result = match &mut self.state {
            CursorState::Encoded { value, emitted } => {
                if !*emitted && value.is_some() {
                    *emitted = true;
                    Ok(true)
                } else {
                    Ok(false)
                }
            }
            CursorState::Stream(stream) => stream.advance(
                txn.ok_or_else(|| Error::new(ErrorKind::InvalidState, "stream has no snapshot"))?,
                &mut self.stats,
                &mut self.current,
                0,
            ),
            CursorState::StreamAggregate(stream) => stream.advance(
                txn.ok_or_else(|| Error::new(ErrorKind::InvalidState, "stream has no snapshot"))?,
                &mut self.stats,
                &mut self.current,
                0,
            ),
            CursorState::Flat {
                values,
                width,
                next,
            } => {
                if *next < values.len() {
                    *next += *width;
                    Ok(true)
                } else {
                    Ok(false)
                }
            }
            CursorState::Single(row) => {
                if let Some(row) = row.take() {
                    self.current = row;
                    Ok(true)
                } else {
                    Ok(false)
                }
            }
            CursorState::Buffered(rows) => {
                if let Some(row) = rows.next() {
                    self.current = row;
                    Ok(true)
                } else {
                    Ok(false)
                }
            }
            CursorState::Finished => Ok(false),
        };
        match result {
            Ok(true) => Ok(Some(self.row())),
            Ok(false) => {
                self.finish();
                Ok(None)
            }
            Err(error) => {
                self.finish();
                Err(error)
            }
        }
    }

    pub(crate) fn take_optional(&mut self, txn: Option<&TxnView>) -> Result<Option<OwnedRow>> {
        let cardinality_error =
            || Error::new(ErrorKind::Cardinality, "query returned more than one row");
        let outcome = (|| match &mut self.state {
            CursorState::Encoded { value, emitted } => {
                let row = if !*emitted {
                    *emitted = true;
                    if let Some((bytes, fields)) = value.as_ref() {
                        let prospective =
                            fields.as_slice().iter().try_fold(0usize, |total, field| {
                                total.checked_add(field.owned_size()).ok_or_else(|| {
                                    Error::new(ErrorKind::ResourceLimit, "row memory size overflow")
                                })
                            })?;
                        if let Some(view) = txn {
                            budget(
                                bytes.as_slice().len().saturating_add(prospective),
                                view.statement_limit(),
                            )?;
                        }
                        Some(RowRef::from_encoded(bytes.as_slice(), fields).to_owned())
                    } else {
                        None
                    }
                } else {
                    None
                };
                Ok(row)
            }
            CursorState::Single(row) => Ok(row.take().map(OwnedRow::from_vec)),
            CursorState::Flat {
                values,
                width,
                next,
            } => {
                debug_assert!(*width > 0);
                let remaining = values.len().saturating_sub(*next);
                if remaining == 0 {
                    Ok(None)
                } else if remaining > *width {
                    Err(cardinality_error())
                } else if *next == 0 {
                    Ok(Some(OwnedRow::from_vec(std::mem::take(values))))
                } else {
                    Ok(Some(OwnedRow::from_vec(values.drain(*next..).collect())))
                }
            }
            CursorState::Buffered(rows) => match rows.next() {
                None => Ok(None),
                Some(first) => {
                    if rows.next().is_some() {
                        Err(cardinality_error())
                    } else {
                        Ok(Some(OwnedRow::from_vec(first)))
                    }
                }
            },
            CursorState::Stream(stream) => {
                let view = txn
                    .ok_or_else(|| Error::new(ErrorKind::InvalidState, "stream has no snapshot"))?;
                if !stream.advance(view, &mut self.stats, &mut self.current, 0)? {
                    Ok(None)
                } else {
                    let first = std::mem::take(&mut self.current);
                    // The retained first projection stays live while the second
                    // candidate is decoded and tested for cardinality.
                    let retained = row_size(&first)?;
                    if stream.advance(view, &mut self.stats, &mut self.current, retained)? {
                        Err(cardinality_error())
                    } else {
                        Ok(Some(OwnedRow::from_vec(first)))
                    }
                }
            }
            CursorState::StreamAggregate(stream) => {
                let view = txn
                    .ok_or_else(|| Error::new(ErrorKind::InvalidState, "stream has no snapshot"))?;
                if !stream.advance(view, &mut self.stats, &mut self.current, 0)? {
                    Ok(None)
                } else {
                    let first = std::mem::take(&mut self.current);
                    let retained = row_size(&first)?;
                    if stream.advance(view, &mut self.stats, &mut self.current, retained)? {
                        Err(cardinality_error())
                    } else {
                        Ok(Some(OwnedRow::from_vec(first)))
                    }
                }
            }
            CursorState::Finished => Ok(None),
        })();
        self.finish();
        outcome
    }

    fn row(&self) -> RowRef<'_> {
        match &self.state {
            CursorState::Encoded {
                value: Some((value, fields)),
                emitted: true,
            } => RowRef::from_encoded(value.as_slice(), fields),
            CursorState::Flat {
                values,
                width,
                next,
            } => RowRef::from(&values[*next - *width..*next]),
            _ => RowRef::from(self.current.as_slice()),
        }
    }

    pub(crate) fn stats(&self) -> StatementStats {
        self.stats
    }

    pub(crate) fn finish(&mut self) {
        self.state = CursorState::Finished;
        self.current.clear();
    }
}

/// Live cost of a logical lookup key and the one-byte-prefixed native MMDB key
/// built from it. Both remain live across a point lookup and its callbacks.
pub(super) fn live_key_cost(key: &[u8]) -> usize {
    key.len().saturating_mul(2).saturating_add(1)
}

fn budget(size: usize, limit: usize) -> Result<()> {
    if size > limit {
        Err(Error::new(
            ErrorKind::ResourceLimit,
            "statement memory budget exceeded",
        ))
    } else {
        Ok(())
    }
}

fn row_size(row: &[Value]) -> Result<usize> {
    row.iter().try_fold(0usize, |total, value| {
        total
            .checked_add(value.owned_size())
            .ok_or_else(|| Error::new(ErrorKind::ResourceLimit, "row memory size overflow"))
    })
}

#[cfg(test)]
mod tests;
