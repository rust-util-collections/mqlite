//! Binding and physical access planning against the execution transaction.

mod access;
mod ddl;
mod expressions;

pub(crate) use access::{Access, AccessPath, KeyRange};
pub(crate) use expressions::{Aggregate, validate_catalog_expressions};

use sqlparser::ast::{self, Statement};
use std::sync::Arc;

use crate::catalog::{CatalogView, ForeignKey, Index, Table};
use crate::expr::Expr;
use crate::sql::ParsedStatement;
use crate::{Error, ErrorKind, Params, Result, sql};
use expressions::{Binder, Projection, Scope, assignment, bind_group_output};

#[derive(Debug, Clone)]
pub(crate) struct Source {
    pub(crate) table: Arc<Table>,
    pub(crate) offset: usize,
    pub(crate) on: Option<Expr>,
}

#[derive(Debug, Clone)]
pub(crate) struct Order {
    pub(crate) expr: Expr,
    pub(crate) ascending: bool,
    pub(crate) nulls_first: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct Select {
    pub(crate) sources: Vec<Source>,
    pub(crate) predicate: Option<Expr>,
    pub(crate) projection: Vec<Expr>,
    pub(crate) group: Vec<Expr>,
    pub(crate) aggregates: Vec<Aggregate>,
    pub(crate) having: Option<Expr>,
    pub(crate) order: Vec<Order>,
    pub(crate) limit: Option<Expr>,
    pub(crate) offset: Option<Expr>,
}

#[derive(Debug, Clone)]
pub(crate) struct Reference {
    pub(crate) child: Arc<Table>,
    pub(crate) key: ForeignKey,
}

#[derive(Debug, Clone)]
pub(crate) struct Insert {
    pub(crate) target: Arc<Table>,
    pub(crate) columns: Vec<usize>,
    pub(crate) rows: Vec<Vec<Expr>>,
    pub(crate) conflict: Option<Box<OnConflict>>,
    pub(crate) returning: Vec<Expr>,
}

#[derive(Debug, Clone)]
pub(crate) struct OnConflict {
    pub(crate) index: Index,
    pub(crate) update: Option<ConflictUpdate>,
}

#[derive(Debug, Clone)]
pub(crate) struct ConflictUpdate {
    /// Each SET moves the same column from excluded without changing any key.
    pub(crate) copy_payload: bool,
    pub(crate) assignments: Vec<(usize, Expr)>,
    pub(crate) incoming: Vec<Reference>,
}

#[derive(Debug, Clone)]
pub(crate) struct Modify {
    pub(crate) target: Arc<Table>,
    pub(crate) predicate: Option<Expr>,
    pub(crate) assignments: Option<Vec<(usize, Expr)>>,
    /// An UPDATE that cannot change any primary, secondary or foreign key.
    pub(crate) key_preserving: bool,
    pub(crate) incoming: Vec<Reference>,
    pub(crate) returning: Vec<Expr>,
}

#[derive(Debug, Clone)]
pub(crate) enum BoundStatement {
    Noop,
    CreateTable(Table),
    CreateIndex(Arc<Table>, Index),
    DropTables(Vec<Arc<Table>>),
    Insert(Insert),
    Modify(Modify),
    Select(Select),
    Explain(Box<BoundStatement>),
}

#[derive(Debug, Clone)]
pub(crate) struct HashJoinSpec {
    pub(crate) outer_cols: Vec<usize>,
    pub(crate) inner_cols: Vec<usize>,
}

#[derive(Debug, Clone)]
pub(crate) enum PhysicalPlan {
    Noop,
    CreateTable(Table),
    CreateIndex(Arc<Table>, Index),
    DropTables(Vec<Arc<Table>>),
    Insert(Insert),
    Modify {
        statement: Modify,
        access: Box<Access>,
    },
    Select {
        statement: Select,
        access: Vec<Access>,
        source_masks: Box<[crate::storage::codec::ColumnMask]>,
        sort: bool,
        stream_aggregate: bool,
        hash_joins: Vec<Option<HashJoinSpec>>,
        /// (source column, output slot) sorted by source column for one-pass decoding.
        point_projection: Option<Box<[(usize, usize)]>>,
    },
    Explain(String),
}

pub(crate) fn bind(
    statement: &ParsedStatement,
    params: Params<'_>,
    catalog: &CatalogView<'_>,
) -> Result<BoundStatement> {
    bind_ast(&statement.ast, params, catalog)
}

fn bind_ast(
    statement: &Statement,
    params: Params<'_>,
    catalog: &CatalogView<'_>,
) -> Result<BoundStatement> {
    match statement {
        Statement::CreateTable(create) => ddl::create_table(create, catalog),
        Statement::CreateIndex(create) => ddl::create_index(create, catalog),
        Statement::Drop {
            object_type: ast::ObjectType::Table,
            if_exists,
            names,
            cascade: false,
            purge: false,
            temporary: false,
            table: None,
            ..
        } => ddl::drop_tables(names, *if_exists, catalog),
        Statement::Insert(insert) => bind_insert(insert, params, catalog),
        Statement::Update(update) => bind_update(update, params, catalog),
        Statement::Delete(delete) => bind_delete(delete, params, catalog),
        Statement::Query(query) => Ok(BoundStatement::Select(bind_select(query, params, catalog)?)),
        Statement::Explain {
            statement,
            describe_alias: ast::DescribeAlias::Explain,
            analyze: false,
            verbose: false,
            query_plan: false,
            estimate: false,
            format: None,
            options: None,
            ..
        } => Ok(BoundStatement::Explain(Box::new(bind_ast(
            statement, params, catalog,
        )?))),
        _ => Err(Error::not_implemented("statement binding")),
    }
}

pub(crate) fn plan(bound: BoundStatement) -> Result<PhysicalPlan> {
    Ok(match bound {
        BoundStatement::Noop => PhysicalPlan::Noop,
        BoundStatement::CreateTable(table) => PhysicalPlan::CreateTable(table),
        BoundStatement::CreateIndex(table, index) => PhysicalPlan::CreateIndex(table, index),
        BoundStatement::DropTables(tables) => PhysicalPlan::DropTables(tables),
        BoundStatement::Insert(insert) => PhysicalPlan::Insert(insert),
        BoundStatement::Modify(statement) => {
            let access = access::choose(
                &statement.target,
                0,
                statement.predicate.as_ref(),
                &[],
                &[],
                false,
                false,
            );
            PhysicalPlan::Modify {
                statement,
                access: Box::new(access),
            }
        }
        BoundStatement::Select(statement) => {
            let grouped = !statement.group.is_empty()
                || !statement.aggregates.is_empty()
                || statement.having.is_some();
            let single = statement.sources.len() == 1;
            let mut access = Vec::new();
            let mut covered_inputs: Vec<&Expr> = if grouped {
                // Final projections, HAVING and ORDER BY read the computed
                // group key and totals. Only these expressions read source columns.
                statement
                    .group
                    .iter()
                    .chain(statement.aggregates.iter().filter_map(|agg| match agg {
                        Aggregate::Count(expr) => expr.as_ref(),
                        Aggregate::Sum(expr) | Aggregate::Min(expr) | Aggregate::Max(expr) => {
                            Some(expr)
                        }
                    }))
                    .collect()
            } else {
                statement
                    .projection
                    .iter()
                    .chain(statement.order.iter().map(|o| &o.expr))
                    .collect()
            };
            covered_inputs.extend(statement.predicate.iter());
            let group_order: Option<Vec<Order>> =
                if single && grouped && !statement.group.is_empty() {
                    if !statement.order.is_empty() {
                        statement
                            .order
                            .iter()
                            .map(|term| match term.expr.kind {
                                crate::expr::ExprKind::Column(g_idx) => {
                                    let group_expr = statement.group.get(g_idx)?;
                                    if matches!(group_expr.kind, crate::expr::ExprKind::Column(_)) {
                                        Some(Order {
                                            expr: group_expr.clone(),
                                            ascending: term.ascending,
                                            nulls_first: term.nulls_first,
                                        })
                                    } else {
                                        None
                                    }
                                }
                                _ => None,
                            })
                            .collect()
                    } else {
                        let cols: Option<Vec<Order>> = statement
                            .group
                            .iter()
                            .filter_map(|expr| match expr.kind {
                                crate::expr::ExprKind::Literal(_)
                                | crate::expr::ExprKind::Parameter(_) => None,
                                crate::expr::ExprKind::Column(_) => Some(Some(Order {
                                    expr: expr.clone(),
                                    ascending: true,
                                    nulls_first: false,
                                })),
                                _ => Some(None),
                            })
                            .collect();
                        cols.filter(|v| !v.is_empty())
                    }
                } else {
                    None
                };
            for source in &statement.sources {
                let (predicate, order) = if single {
                    (
                        statement.predicate.as_ref(),
                        if !grouped {
                            statement.order.as_slice()
                        } else {
                            group_order.as_deref().unwrap_or(&[])
                        },
                    )
                } else {
                    // A fallible ON expression must be evaluated for every
                    // candidate pair, so it cannot contribute index bounds that
                    // skip a row before a runtime error (e.g. division by zero)
                    // surfaces. Infallible predicates keep their indexed access.
                    (
                        source.on.as_ref().filter(|on| is_infallible_expr(on)),
                        &[][..],
                    )
                };
                access.push(access::choose(
                    &source.table,
                    source.offset,
                    predicate,
                    order,
                    &covered_inputs,
                    single,
                    !single,
                ));
            }
            let stream_aggregate = single
                && grouped
                && !statement.group.is_empty()
                && access[0].streams_group(&statement.group);
            let grouped_order_satisfied =
                stream_aggregate && group_order.is_some() && access[0].ordered;
            let sort = !statement.order.is_empty()
                && if grouped {
                    !grouped_order_satisfied
                } else {
                    !single || !access[0].ordered
                };
            let hash_joins = if statement.sources.len() >= 2 {
                statement
                    .sources
                    .iter()
                    .enumerate()
                    .map(|(depth, _)| {
                        if depth == 0 || !access[depth].is_full_table_scan() {
                            return None;
                        }
                        extract_hash_join(&statement.sources, depth, statement.predicate.as_ref())
                    })
                    .collect()
            } else {
                vec![None; statement.sources.len()]
            };
            let point_projection = if single
                && !grouped
                && statement.order.is_empty()
                && access[0].exact_predicate
                && matches!(access[0].path, AccessPath::PrimaryPoint)
            {
                let fields: Option<Vec<_>> = statement
                    .projection
                    .iter()
                    .enumerate()
                    .map(|(slot, expr)| match expr.kind {
                        crate::expr::ExprKind::Column(column) => Some((column, slot)),
                        _ => None,
                    })
                    .collect();
                fields.map(|mut fields| {
                    fields.sort_unstable();
                    fields.into_boxed_slice()
                })
            } else {
                None
            };
            let mut source_masks =
                vec![crate::storage::codec::ColumnMask::empty(); statement.sources.len()];
            {
                let mut mark_global = |col: usize| {
                    if let Some((idx, src)) =
                        statement.sources.iter().enumerate().find(|(_, s)| {
                            col >= s.offset && col < s.offset + s.table.columns.len()
                        })
                    {
                        source_masks[idx].add(col - src.offset);
                    }
                };
                for expr in &covered_inputs {
                    expr.for_each_column(&mut mark_global);
                }
                for src in &statement.sources {
                    if let Some(on) = &src.on {
                        on.for_each_column(&mut mark_global);
                    }
                }
                for acc in &access {
                    acc.for_each_bound_column(&mut mark_global);
                }
                for spec in hash_joins.iter().flatten() {
                    for &outer in &spec.outer_cols {
                        mark_global(outer);
                    }
                }
            }
            for (depth, hj) in hash_joins.iter().enumerate() {
                if let Some(spec) = hj {
                    for &inner in &spec.inner_cols {
                        source_masks[depth].add(inner);
                    }
                }
            }
            PhysicalPlan::Select {
                statement,
                access,
                source_masks: source_masks.into_boxed_slice(),
                sort,
                stream_aggregate,
                hash_joins,
                point_projection,
            }
        }
        BoundStatement::Explain(statement) => {
            PhysicalPlan::Explain(plan(*statement)?.description())
        }
    })
}

fn extract_hash_join(
    sources: &[Source],
    depth: usize,
    predicate: Option<&Expr>,
) -> Option<HashJoinSpec> {
    let source = &sources[depth];
    // Never prune pairs before evaluating a fallible ON expression (e.g. 1/d > 0).
    if source.on.as_ref().is_some_and(|on| !is_infallible_expr(on)) {
        return None;
    }
    let start = source.offset;
    let end = start + source.table.columns.len();
    let mut outer_cols = Vec::new();
    let mut inner_cols = Vec::new();
    let mut collect = |expr: &Expr| {
        fn walk(
            expr: &Expr,
            start: usize,
            end: usize,
            outer_cols: &mut Vec<usize>,
            inner_cols: &mut Vec<usize>,
        ) {
            use crate::expr::{Binary, ExprKind};
            match &expr.kind {
                ExprKind::Binary(Binary::And, left, right) => {
                    walk(left, start, end, outer_cols, inner_cols);
                    walk(right, start, end, outer_cols, inner_cols);
                }
                ExprKind::Binary(Binary::Eq, left, right) => {
                    if let (ExprKind::Column(a), ExprKind::Column(b)) = (&left.kind, &right.kind) {
                        let pair = if *a < start && *b >= start && *b < end {
                            Some((*a, *b - start))
                        } else if *b < start && *a >= start && *a < end {
                            Some((*b, *a - start))
                        } else {
                            None
                        };
                        if let Some((outer, inner)) = pair
                            && !outer_cols
                                .iter()
                                .zip(inner_cols.iter())
                                .any(|(&o, &i)| o == outer && i == inner)
                        {
                            outer_cols.push(outer);
                            inner_cols.push(inner);
                        }
                    }
                }
                _ => {}
            }
        }
        walk(expr, start, end, &mut outer_cols, &mut inner_cols);
    };
    if let Some(on) = &source.on {
        collect(on);
    }
    // Only pull equi-join predicates from WHERE when WHERE and every remaining
    // join's ON clause are infallible so pruning cannot suppress a runtime error.
    if let Some(pred) = predicate
        && is_infallible_expr(pred)
        && sources[depth..]
            .iter()
            .all(|s| s.on.as_ref().is_none_or(is_infallible_expr))
    {
        collect(pred);
    }
    (!outer_cols.is_empty()).then_some(HashJoinSpec {
        outer_cols,
        inner_cols,
    })
}

fn is_infallible_expr(expr: &Expr) -> bool {
    use crate::expr::{Binary, ExprKind};
    match &expr.kind {
        ExprKind::Literal(_) | ExprKind::Parameter(_) | ExprKind::Column(_) => true,
        ExprKind::Is(_, _, child) => is_infallible_expr(child),
        ExprKind::Unary(crate::expr::Unary::Not, child) => is_infallible_expr(child),
        ExprKind::Binary(
            Binary::And
            | Binary::Or
            | Binary::Eq
            | Binary::Ne
            | Binary::Lt
            | Binary::Le
            | Binary::Gt
            | Binary::Ge,
            left,
            right,
        ) => is_infallible_expr(left) && is_infallible_expr(right),
        _ => false,
    }
}

impl PhysicalPlan {
    pub(crate) fn description(&self) -> String {
        match self {
            Self::Select {
                statement,
                access,
                sort,
                stream_aggregate,
                hash_joins,
                ..
            } => {
                let mut parts = Vec::new();
                for (source, access) in statement.sources.iter().zip(access) {
                    parts.push(access.description(&source.table));
                }
                if parts.is_empty() {
                    parts.push("Constant".to_owned());
                }
                if parts.len() > 1 {
                    let has_hash = hash_joins.iter().any(Option::is_some);
                    parts.push(if has_hash {
                        "HashJoin".into()
                    } else {
                        "NestedLoop".into()
                    });
                    if statement.sources.iter().any(|source| source.on.is_some()) {
                        parts.push("JoinFilter".into());
                    }
                }
                if statement.predicate.is_some()
                    && !(access.len() == 1 && access[0].exact_predicate)
                {
                    parts.push(if access.len() == 1 && access[0].index_residual {
                        "ResidualFilter[index_before_fetch_if_read_only]".into()
                    } else {
                        "ResidualFilter".into()
                    });
                }
                let grouped = !statement.aggregates.is_empty()
                    || !statement.group.is_empty()
                    || statement.having.is_some();
                if grouped {
                    parts.push(if *stream_aggregate {
                        "StreamAggregate".into()
                    } else {
                        "Aggregate".into()
                    });
                }
                if statement.having.is_some() {
                    parts.push("HavingFilter".into());
                }
                if *sort {
                    parts.push(if !grouped && statement.limit.is_some() {
                        "Sort[bounded_if_finite_limit]".into()
                    } else {
                        "Sort".into()
                    });
                }
                if statement.offset.is_some() {
                    parts.push("Offset".into());
                }
                if statement.limit.is_some() {
                    parts.push(if (grouped && !*stream_aggregate) || *sort {
                        "Limit[after_materialization]".into()
                    } else {
                        "Limit[stop_after_qualifying_output]".into()
                    });
                }
                parts.join(" -> ")
            }
            Self::Modify { statement, access } => {
                let mut parts = vec![access.description(&statement.target)];
                if statement.predicate.is_some() && !access.exact_predicate {
                    parts.push("ResidualFilter".into());
                }
                parts.push(if statement.assignments.is_some() {
                    "Update".into()
                } else {
                    "Delete".into()
                });
                parts.join(" -> ")
            }
            Self::Insert(_) => "Insert".into(),
            Self::CreateTable(_) => "CreateTable".into(),
            Self::CreateIndex(_, _) => "CreateIndex".into(),
            Self::DropTables(_) => "DropTable".into(),
            Self::Noop => "Noop".into(),
            Self::Explain(_) => "Explain".into(),
        }
    }
}

fn query_options(query: &ast::Query) -> Result<()> {
    if query.with.is_some()
        || query.fetch.is_some()
        || !query.locks.is_empty()
        || query.for_clause.is_some()
        || query.settings.is_some()
        || query.format_clause.is_some()
        || !query.pipe_operators.is_empty()
    {
        return Err(Error::not_implemented("query modifiers"));
    }
    Ok(())
}

fn relation(factor: &ast::TableFactor, catalog: &CatalogView<'_>) -> Result<(Arc<Table>, String)> {
    let ast::TableFactor::Table {
        name,
        alias,
        args: None,
        with_hints,
        version: None,
        with_ordinality: false,
        partitions,
        json_path: None,
        sample: None,
        index_directives,
        inheritance: None,
    } = factor
    else {
        return Err(Error::not_implemented("table expression"));
    };
    if !with_hints.is_empty() || !partitions.is_empty() || !index_directives.is_empty() {
        return Err(Error::not_implemented("table options"));
    }
    let name = sql::object_name(name)?;
    let table = catalog.table(&name)?;
    let alias = if let Some(alias) = alias {
        if !alias.columns.is_empty() || alias.at.is_some() {
            return Err(Error::not_implemented("column alias list"));
        }
        sql::identifier_checked(&alias.name)?
    } else {
        name
    };
    Ok((table, alias))
}

fn bind_select(
    query: &ast::Query,
    params: Params<'_>,
    catalog: &CatalogView<'_>,
) -> Result<Select> {
    query_options(query)?;
    let ast::SetExpr::Select(select) = query.body.as_ref() else {
        return Err(Error::not_implemented("set queries"));
    };
    if select.distinct.is_some()
        || select.select_modifiers.is_some()
        || select.top.is_some()
        || !select.optimizer_hints.is_empty()
        || select.exclude.is_some()
        || select.into.is_some()
        || !select.lateral_views.is_empty()
        || select.prewhere.is_some()
        || !select.connect_by.is_empty()
        || !select.cluster_by.is_empty()
        || !select.distribute_by.is_empty()
        || !select.sort_by.is_empty()
        || !select.named_window.is_empty()
        || select.qualify.is_some()
        || select.value_table_mode.is_some()
        || select.flavor != ast::SelectFlavor::Standard
    {
        return Err(Error::not_implemented("SELECT modifiers"));
    }

    let mut sources = Vec::new();
    let mut scope = Scope::default();
    let mut aliases = std::collections::HashSet::new();
    let mut offset = 0;
    for from in &select.from {
        // A JOIN binds more tightly than a comma between FROM items.
        let first_visible = offset;
        let (table, alias) = relation(&from.relation, catalog)?;
        if !aliases.insert(alias.clone()) {
            return Err(Error::new(
                ErrorKind::DuplicateObject,
                "duplicate table alias",
            ));
        }
        scope.add(&alias, &table.columns);
        sources.push(Source {
            offset,
            on: None,
            table: table.clone(),
        });
        offset += table.columns.len();
        for join in &from.joins {
            if join.global {
                return Err(Error::not_implemented("GLOBAL JOIN"));
            }
            let (table, alias) = relation(&join.relation, catalog)?;
            if !aliases.insert(alias.clone()) {
                return Err(Error::new(
                    ErrorKind::DuplicateObject,
                    "duplicate table alias",
                ));
            }
            scope.add(&alias, &table.columns);
            let on = match &join.join_operator {
                ast::JoinOperator::Join(ast::JoinConstraint::On(expr))
                | ast::JoinOperator::Inner(ast::JoinConstraint::On(expr)) => {
                    Some(Binder::new(&scope, params).join_predicate(expr, first_visible)?)
                }
                ast::JoinOperator::CrossJoin(ast::JoinConstraint::None) => None,
                _ => return Err(Error::not_implemented("join type or constraint")),
            };
            sources.push(Source {
                offset,
                on,
                table: table.clone(),
            });
            offset += table.columns.len();
        }
    }
    let mut binder = Binder::new(&scope, params);
    let predicate = select
        .selection
        .as_ref()
        .map(|e| binder.predicate(e))
        .transpose()?;
    // GROUP BY positions and output aliases refer to the projected expressions.
    // Still bind an unqualified input column first when its name collides.
    binder.allow_aggregates(true);
    let mut projection = binder.project(&select.projection)?;
    binder.allow_aggregates(false);
    let group = match &select.group_by {
        ast::GroupByExpr::Expressions(expressions, modifiers) if modifiers.is_empty() => {
            expressions
                .iter()
                .map(|e| group_expression(&mut binder, e, &projection))
                .collect::<Result<Vec<_>>>()?
        }
        _ => return Err(Error::not_implemented("GROUP BY modifiers")),
    };
    binder.allow_aggregates(true);
    let mut having = select
        .having
        .as_ref()
        .map(|e| binder.predicate(e))
        .transpose()?;
    let mut order = Vec::new();
    if let Some(order_by) = &query.order_by {
        let ast::OrderByKind::Expressions(expressions) = &order_by.kind else {
            return Err(Error::not_implemented("ORDER BY ALL"));
        };
        if order_by.interpolate.is_some() {
            return Err(Error::not_implemented("ORDER BY modifiers"));
        }
        for expr in expressions {
            if expr.with_fill.is_some() {
                return Err(Error::not_implemented("ORDER BY WITH FILL"));
            }
            let ascending = match expr.options.sort {
                None | Some(ast::OrderBySort::Asc) => true,
                Some(ast::OrderBySort::Desc) => false,
                Some(ast::OrderBySort::Using(_)) => {
                    return Err(Error::not_implemented("ORDER BY USING"));
                }
            };
            let bound = order_expression(&mut binder, &expr.expr, &projection)?;
            order.push(Order {
                expr: bound,
                ascending,
                nulls_first: expr.options.nulls_first.unwrap_or(!ascending),
            });
        }
    }
    let aggregates = binder.into_aggregates();
    if !aggregates.is_empty() || !group.is_empty() || having.is_some() {
        for expr in projection
            .iter_mut()
            .map(|p| &mut p.expr)
            .chain(order.iter_mut().map(|o| &mut o.expr))
            .chain(having.iter_mut())
        {
            bind_group_output(expr, &group)?;
        }
    }
    let empty = Scope::default();
    let mut binder = Binder::new(&empty, params);
    let (limit, offset) = match &query.limit_clause {
        None => (None, None),
        Some(ast::LimitClause::LimitOffset {
            limit,
            offset,
            limit_by,
        }) if limit_by.is_empty() => (
            limit.as_ref().map(|e| binder.bind(e)).transpose()?,
            offset.as_ref().map(|o| binder.bind(&o.value)).transpose()?,
        ),
        _ => return Err(Error::not_implemented("LIMIT form")),
    };
    if limit
        .iter()
        .chain(&offset)
        .any(|e| e.ty.is_some_and(|t| !t.numeric()))
    {
        return Err(Error::new(
            ErrorKind::TypeMismatch,
            "LIMIT and OFFSET must be integers",
        ));
    }
    Ok(Select {
        sources,
        predicate,
        projection: projection.into_iter().map(|p| p.expr).collect(),
        group,
        aggregates,
        having,
        order,
        limit,
        offset,
    })
}

fn group_expression(
    binder: &mut Binder<'_>,
    ast: &ast::Expr,
    projection: &[Projection],
) -> Result<Expr> {
    let ast = unparenthesized(ast);
    let expression = if let Some(position) = projection_position(ast, "GROUP BY")? {
        projected_position(projection, position, "GROUP BY")?
    } else if let ast::Expr::Identifier(identifier) = ast {
        match binder.group_key(ast) {
            Ok(expression) => expression,
            Err(error) if error.kind() == ErrorKind::ColumnNotFound => {
                let name = sql::identifier_checked(identifier)?;
                let mut matches = projection.iter().filter(|item| item.name == name);
                let found = matches.next().ok_or(error)?;
                if matches.any(|other| other.expr != found.expr) {
                    return Err(Error::new(
                        ErrorKind::AmbiguousColumn,
                        "GROUP BY projection is ambiguous",
                    ));
                }
                found.expr.clone()
            }
            Err(error) => return Err(error),
        }
    } else {
        binder.group_key(ast)?
    };
    fn has_aggregate(expr: &Expr) -> bool {
        use crate::expr::ExprKind;
        match &expr.kind {
            ExprKind::Aggregate(_) => true,
            ExprKind::Unary(_, child) | ExprKind::Cast(child, _) | ExprKind::Is(_, _, child) => {
                has_aggregate(child)
            }
            ExprKind::Binary(_, left, right) => has_aggregate(left) || has_aggregate(right),
            ExprKind::Coalesce(args) => args.iter().any(has_aggregate),
            ExprKind::InList(left, items) => has_aggregate(left) || items.iter().any(has_aggregate),
            _ => false,
        }
    }
    if has_aggregate(&expression) {
        return Err(Error::new(
            ErrorKind::Grouping,
            "aggregate cannot be a GROUP BY key",
        ));
    }
    Ok(expression)
}

fn unparenthesized(mut expr: &ast::Expr) -> &ast::Expr {
    while let ast::Expr::Nested(child) = expr {
        expr = child;
    }
    expr
}

fn projection_position(ast: &ast::Expr, clause: &str) -> Result<Option<i32>> {
    let non_integer = || {
        Error::new(
            ErrorKind::Syntax,
            format!("non-integer constant in {clause}"),
        )
    };
    match ast {
        ast::Expr::Value(value) => match &value.value {
            ast::Value::Placeholder(_) => Ok(None),
            ast::Value::Number(number, false) => {
                number.parse::<i32>().map(Some).map_err(|_| non_integer())
            }
            _ => Err(non_integer()),
        },
        ast::Expr::UnaryOp {
            op: ast::UnaryOperator::Minus,
            expr,
        } => match expr.as_ref() {
            ast::Expr::Value(value) => match &value.value {
                ast::Value::Number(number, false) => number
                    .parse::<i32>()
                    .map(|n| Some(-n))
                    .map_err(|_| non_integer()),
                ast::Value::Number(_, true) => Err(non_integer()),
                _ => Ok(None),
            },
            _ => Ok(None),
        },
        _ => Ok(None),
    }
}

fn projected_position(projection: &[Projection], position: i32, clause: &str) -> Result<Expr> {
    usize::try_from(position)
        .ok()
        .and_then(|i| i.checked_sub(1))
        .and_then(|i| projection.get(i))
        .map(|item| item.expr.clone())
        .ok_or_else(|| {
            Error::new(
                ErrorKind::InvalidColumnReference,
                format!("{clause} position is out of range"),
            )
        })
}

fn order_expression(
    binder: &mut Binder<'_>,
    ast: &ast::Expr,
    projection: &[Projection],
) -> Result<Expr> {
    let ast = unparenthesized(ast);
    if let ast::Expr::Identifier(ident) = ast {
        let name = sql::identifier_checked(ident)?;
        let mut matches = projection.iter().filter(|p| p.name == name);
        if let Some(found) = matches.next() {
            if matches.any(|p| p.expr != found.expr) {
                return Err(Error::new(
                    ErrorKind::AmbiguousColumn,
                    "ORDER BY projection is ambiguous",
                ));
            }
            return Ok(found.expr.clone());
        }
    }
    if let Some(position) = projection_position(ast, "ORDER BY")? {
        return projected_position(projection, position, "ORDER BY");
    }
    binder.bind(ast)
}

fn target_scope(table: &Table, alias: &str) -> Scope {
    let mut scope = Scope::default();
    scope.add(alias, &table.columns);
    scope
}

fn target_relation(
    table: &ast::TableWithJoins,
    catalog: &CatalogView<'_>,
) -> Result<(Arc<Table>, String)> {
    if !table.joins.is_empty() {
        return Err(Error::not_implemented("joined write"));
    }
    relation(&table.relation, catalog)
}

fn returning(binder: &mut Binder<'_>, items: Option<&[ast::SelectItem]>) -> Result<Vec<Expr>> {
    items
        .map(|i| {
            binder
                .project(i)
                .map(|p| p.into_iter().map(|p| p.expr).collect())
        })
        .unwrap_or(Ok(Vec::new()))
}

fn bind_insert(
    stmt: &ast::Insert,
    params: Params<'_>,
    catalog: &CatalogView<'_>,
) -> Result<BoundStatement> {
    if !stmt.optimizer_hints.is_empty()
        || stmt.or.is_some()
        || stmt.ignore
        || !stmt.into
        || stmt.has_table_keyword
        || stmt.by_name
        || stmt.overriding.is_some()
        || stmt.overwrite
        || !stmt.assignments.is_empty()
        || stmt.partitioned.is_some()
        || !stmt.after_columns.is_empty()
        || stmt.output.is_some()
        || stmt.replace_into
        || stmt.priority.is_some()
        || stmt.insert_alias.is_some()
        || stmt.settings.is_some()
        || stmt.format_clause.is_some()
        || stmt.multi_table_insert_type.is_some()
        || !stmt.multi_table_into_clauses.is_empty()
        || !stmt.multi_table_when_clauses.is_empty()
        || stmt.multi_table_else_clause.is_some()
    {
        return Err(Error::not_implemented("INSERT options"));
    }
    let ast::TableObject::TableName(name) = &stmt.table else {
        return Err(Error::not_implemented("INSERT target"));
    };
    let target = catalog.table(&sql::object_name(name)?)?;
    let alias = match &stmt.table_alias {
        Some(alias) => sql::identifier_checked(&alias.alias)?,
        None => target.name.clone(),
    };
    let columns = if stmt.columns.is_empty() {
        (0..target.columns.len()).collect()
    } else {
        stmt.columns
            .iter()
            .map(|name| target.column(&sql::object_name(name)?))
            .collect::<Result<Vec<_>>>()?
    };
    reject_duplicate_columns(&columns)?;
    let query = stmt
        .source
        .as_ref()
        .ok_or_else(|| Error::not_implemented("INSERT without VALUES"))?;
    query_options(query)?;
    if query.order_by.is_some() || query.limit_clause.is_some() {
        return Err(Error::not_implemented("INSERT query modifiers"));
    }
    let ast::SetExpr::Values(values) = query.body.as_ref() else {
        return Err(Error::not_implemented("INSERT SELECT"));
    };
    if values.explicit_row {
        return Err(Error::new(
            ErrorKind::Syntax,
            "VALUES ROW syntax is not supported",
        ));
    }
    let mut rows = Vec::new();
    let empty = Scope::default();
    let mut binder = Binder::new(&empty, params);
    for row in &values.rows {
        if row.len() != columns.len() {
            return Err(Error::new(
                ErrorKind::InvalidParameter,
                "INSERT column count does not match VALUES",
            ));
        }
        let mut bound = Vec::new();
        for (expr, column) in row.iter().zip(&columns) {
            let value = binder.bind(expr)?;
            assignment(&value, target.columns[*column].ty)?;
            bound.push(value);
        }
        rows.push(bound);
    }
    let conflict = match &stmt.on {
        None => None,
        Some(ast::OnInsert::OnConflict(ast::OnConflict {
            conflict_target:
                Some(ast::ConflictTarget::Columns {
                    columns: cols,
                    predicate: None,
                }),
            action,
        })) => {
            let mut cols = cols
                .iter()
                .map(|name| target.column(&sql::identifier_checked(name)?))
                .collect::<Result<Vec<_>>>()?;
            reject_duplicate_columns(&cols)?;
            cols.sort_unstable();
            // Multiple unique indexes on this column set identify the same
            // owner for a non-NULL tuple. Prefer the primary if it matches.
            let index = target
                .all_indexes()
                .find(|idx| {
                    if !idx.unique {
                        return false;
                    }
                    let mut keys = idx.columns.clone();
                    keys.sort_unstable();
                    keys == cols
                })
                .ok_or_else(|| {
                    Error::new(
                        ErrorKind::InvalidColumnReference,
                        "ON CONFLICT target has no matching unique constraint",
                    )
                })?;
            let update = match action {
                ast::OnConflictAction::DoNothing => None,
                ast::OnConflictAction::DoUpdate(update) if update.selection.is_none() => {
                    let mut scope = target_scope(&target, &alias);
                    scope.add("excluded", &target.columns);
                    let mut binder = Binder::new(&scope, params);
                    let assignments = bind_assignments(&update.assignments, &target, &mut binder)?;
                    let incoming = incoming_for_update(catalog, &target, &assignments)?;
                    let copy_payload = assignments.iter().all(|(column, expr)| {
                        matches!(expr.kind, crate::expr::ExprKind::Column(i) if i == target.columns.len() + column)
                    }) && preserves_keys(&target, &assignments);
                    Some(ConflictUpdate {
                        copy_payload,
                        assignments,
                        incoming,
                    })
                }
                _ => return Err(Error::not_implemented("ON CONFLICT update predicate")),
            };
            Some(Box::new(OnConflict {
                index: index.clone(),
                update,
            }))
        }
        _ => return Err(Error::not_implemented("ON CONFLICT action or target")),
    };
    let scope = target_scope(&target, &alias);
    let returning = returning(&mut Binder::new(&scope, params), stmt.returning.as_deref())?;
    Ok(BoundStatement::Insert(Insert {
        target,
        columns,
        rows,
        conflict,
        returning,
    }))
}

fn bind_assignments(
    items: &[ast::Assignment],
    target: &Table,
    binder: &mut Binder<'_>,
) -> Result<Vec<(usize, Expr)>> {
    let mut assignments = Vec::new();
    let mut columns = Vec::new();
    for item in items {
        let ast::AssignmentTarget::ColumnName(name) = &item.target else {
            return Err(Error::not_implemented("tuple assignment"));
        };
        let column = target.column(&sql::object_name(name)?)?;
        let value = binder.bind(&item.value)?;
        assignment(&value, target.columns[column].ty)?;
        columns.push(column);
        assignments.push((column, value));
    }
    reject_duplicate_columns(&columns)?;
    Ok(assignments)
}

fn preserves_keys(target: &Table, assignments: &[(usize, Expr)]) -> bool {
    let assigned = |column: &usize| assignments.iter().any(|(i, _)| i == column);
    target
        .all_indexes()
        .all(|index| !index.columns.iter().any(assigned))
        && target
            .foreign_keys
            .iter()
            .all(|key| !key.child_columns.iter().any(assigned))
}

fn incoming_for_update(
    catalog: &CatalogView<'_>,
    target: &Table,
    assignments: &[(usize, Expr)],
) -> Result<Vec<Reference>> {
    if assignments
        .iter()
        .any(|(column, _)| target.primary.columns.contains(column))
    {
        incoming(catalog, target.id)
    } else {
        Ok(Vec::new())
    }
}

fn bind_update(
    stmt: &ast::Update,
    params: Params<'_>,
    catalog: &CatalogView<'_>,
) -> Result<BoundStatement> {
    if !stmt.optimizer_hints.is_empty()
        || stmt.on_cluster.is_some()
        || stmt.settings.is_some()
        || stmt.from.is_some()
        || stmt.output.is_some()
        || stmt.or.is_some()
        || !stmt.order_by.is_empty()
        || stmt.limit.is_some()
    {
        return Err(Error::not_implemented("UPDATE options"));
    }
    let (target, alias) = target_relation(&stmt.table, catalog)?;
    let scope = target_scope(&target, &alias);
    let mut binder = Binder::new(&scope, params);
    let assignments = bind_assignments(&stmt.assignments, &target, &mut binder)?;
    let predicate = stmt
        .selection
        .as_ref()
        .map(|e| binder.predicate(e))
        .transpose()?;
    let returning = returning(&mut binder, stmt.returning.as_deref())?;
    let incoming = incoming_for_update(catalog, &target, &assignments)?;
    let key_preserving = preserves_keys(&target, &assignments);
    Ok(BoundStatement::Modify(Modify {
        target,
        predicate,
        assignments: Some(assignments),
        key_preserving,
        incoming,
        returning,
    }))
}

fn bind_delete(
    stmt: &ast::Delete,
    params: Params<'_>,
    catalog: &CatalogView<'_>,
) -> Result<BoundStatement> {
    if !stmt.optimizer_hints.is_empty()
        || stmt.on_cluster.is_some()
        || stmt.settings.is_some()
        || !stmt.tables.is_empty()
        || stmt.using.is_some()
        || stmt.output.is_some()
        || !stmt.order_by.is_empty()
        || stmt.limit.is_some()
    {
        return Err(Error::not_implemented("DELETE options"));
    }
    let ast::FromTable::WithFromKeyword(from) = &stmt.from else {
        return Err(Error::not_implemented("DELETE source"));
    };
    let [from] = from.as_slice() else {
        return Err(Error::not_implemented("multi-table DELETE"));
    };
    let (target, alias) = target_relation(from, catalog)?;
    let scope = target_scope(&target, &alias);
    let mut binder = Binder::new(&scope, params);
    let predicate = stmt
        .selection
        .as_ref()
        .map(|e| binder.predicate(e))
        .transpose()?;
    let returning = returning(&mut binder, stmt.returning.as_deref())?;
    let incoming = incoming(catalog, target.id)?;
    Ok(BoundStatement::Modify(Modify {
        target,
        predicate,
        assignments: None,
        key_preserving: false,
        incoming,
        returning,
    }))
}

fn incoming(catalog: &CatalogView<'_>, table_id: u64) -> Result<Vec<Reference>> {
    let mut references = Vec::new();
    for child in catalog.tables()? {
        for key in child
            .foreign_keys
            .iter()
            .filter(|key| key.parent_table == table_id)
        {
            references.push(Reference {
                child: child.clone(),
                key: key.clone(),
            });
        }
    }
    Ok(references)
}

fn reject_duplicate_columns(columns: &[usize]) -> Result<()> {
    let mut seen = std::collections::HashSet::new();
    if columns.is_empty() || !columns.iter().all(|col| seen.insert(col)) {
        return Err(Error::new(
            ErrorKind::InvalidParameter,
            "empty or duplicate column list",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
