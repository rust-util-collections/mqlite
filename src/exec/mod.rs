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
use crate::{Error, ErrorKind, Params, Result, RowRef, Value};
use query::QueryStream;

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

pub(crate) fn query(
    plan: Arc<PhysicalPlan>,
    params: Params<'_>,
    txn: &mut TxnView,
) -> Result<Cursor> {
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
                        plan,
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
                    statement,
                    access,
                    hash_joins,
                    txn,
                    params,
                    (*sort, *stream_aggregate),
                    (offset, limit),
                    &mut stats,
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
                        &plan,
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
                    statement, &access[0], txn, params, offset, limit, &mut stats,
                )?;
                Cursor {
                    state: CursorState::Single(row),
                    current: Vec::new(),
                    stats,
                }
            } else if statement.sources.len() == 1 {
                let mut stats = StatementStats::default();
                if let Some(rows) = query::short_range(
                    statement, &access[0], txn, params, offset, limit, &mut stats,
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
                            plan,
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
                        plan,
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
            let mutation = mutate::run(&plan, params, txn)?;
            Cursor::buffered(mutation.returning, mutation.stats)
        }
    };
    Ok(cursor)
}

fn encoded_point(
    plan: &Arc<PhysicalPlan>,
    table: &crate::catalog::Table,
    access: &crate::plan::Access,
    projection: &[(usize, usize)],
    txn: &TxnView,
    params: Params<'_>,
    limits: (usize, Option<usize>),
) -> Result<Cursor> {
    let (offset, limit) = limits;
    let mut stats = StatementStats::default();
    let bytes = if offset == 0
        && limit != Some(0)
        && let Some(key) = access.point_key(table, &[], params)?
    {
        stats.row_gets = 1;
        txn.native()?
            .read_pinned(crate::storage::PhysicalTable::Rows, &key)?
    } else {
        None
    };
    if projection.len() <= 4 {
        if let Some(bytes) = &bytes {
            budget(
                bytes.as_slice().len().saturating_add(
                    projection
                        .len()
                        .saturating_mul(size_of::<crate::ValueRef<'_>>()),
                ),
                txn.statement_limit(),
            )?;
        }
        return Ok(Cursor {
            state: CursorState::EncodedInline {
                value: bytes,
                plan: Arc::clone(plan),
                emitted: false,
            },
            current: Vec::new(),
            stats,
        });
    }
    let value = bytes
        .map(|bytes| {
            budget(
                bytes.as_slice().len().saturating_add(
                    projection
                        .len()
                        .saturating_mul(size_of::<crate::types::Field>()),
                ),
                txn.statement_limit(),
            )?;
            let fields =
                crate::storage::codec::project_fields(bytes.as_slice(), &table.types, projection)?;
            Ok((bytes, fields))
        })
        .transpose()?;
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
    EncodedInline {
        value: Option<crate::storage::StorageBytes>,
        plan: Arc<PhysicalPlan>,
        emitted: bool,
    },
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

    pub(crate) fn next(
        &mut self,
        txn: Option<&TxnView>,
        last_stats: &mut StatementStats,
    ) -> Result<Option<RowRef<'_>>> {
        if let CursorState::EncodedInline { value, emitted, .. } = &mut self.state {
            if !*emitted && value.is_some() {
                *emitted = true;
                *last_stats = self.stats;
                let CursorState::EncodedInline {
                    value: Some(bytes),
                    plan,
                    ..
                } = &self.state
                else {
                    unreachable!()
                };
                let PhysicalPlan::Select {
                    statement,
                    point_projection: Some(projection),
                    ..
                } = plan.as_ref()
                else {
                    unreachable!()
                };
                let (values, len) = crate::storage::codec::project_inline(
                    bytes.as_slice(),
                    &statement.sources[0].table.types,
                    projection,
                )?;
                return Ok(Some(RowRef::from_inline(values, len)));
            }
            *last_stats = self.stats;
            self.finish();
            return Ok(None);
        }
        let result = match &mut self.state {
            CursorState::EncodedInline { .. } => unreachable!(),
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
            ),
            CursorState::StreamAggregate(stream) => stream.advance(
                txn.ok_or_else(|| Error::new(ErrorKind::InvalidState, "stream has no snapshot"))?,
                &mut self.stats,
                &mut self.current,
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
        *last_stats = self.stats;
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
