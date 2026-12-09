use std::sync::Arc;

use sqlparser::ast;

use super::expressions::{Binder, Scope, assignment, sql_type};
use super::{BoundStatement, reject_duplicate_columns};
use crate::catalog::{CatalogView, Column, ForeignKey, Index, Table};
use crate::expr::Expr;
use crate::types::SqlType;
use crate::{Error, ErrorKind, Result, sql};

struct KeySpec {
    name: Option<String>,
    columns: Vec<usize>,
}

pub(super) fn create_table(
    create: &ast::CreateTable,
    catalog: &CatalogView<'_>,
) -> Result<BoundStatement> {
    let accepted = ast::helpers::stmt_create_table::CreateTableBuilder::new(create.name.clone())
        .columns(create.columns.clone())
        .constraints(create.constraints.clone())
        .if_not_exists(create.if_not_exists)
        .build();
    if accepted != *create {
        return Err(Error::not_implemented("CREATE TABLE modifiers"));
    }
    let name = sql::object_name(&create.name)?;
    if catalog.relation_exists(&name)? {
        if create.if_not_exists {
            return Ok(BoundStatement::Noop);
        }
        return Err(Error::new(
            ErrorKind::DuplicateObject,
            format!("table {name:?} already exists"),
        ));
    }
    if create.columns.is_empty() || create.columns.len() > 1024 {
        return Err(Error::new(
            ErrorKind::InvalidArgument,
            "a table must have 1 to 1024 columns",
        ));
    }
    let mut columns = Vec::new();
    let mut column_names = std::collections::HashSet::new();
    for definition in &create.columns {
        let name = sql::identifier_checked(&definition.name)?;
        if !column_names.insert(name.clone()) {
            return Err(Error::new(ErrorKind::DuplicateObject, "duplicate column"));
        }
        columns.push(Column {
            name,
            ty: sql_type(&definition.data_type)?,
            nullable: true,
            default: None,
        });
    }
    let mut primary = None;
    let mut unique = Vec::new();
    let mut checks = Vec::new();
    let mut foreign = Vec::new();
    let mut constraint_names = std::collections::HashSet::new();
    let mut record_constraint = |explicit: Option<&String>| -> Result<()> {
        if let Some(cname) = explicit
            && !constraint_names.insert(cname.clone())
        {
            return Err(Error::new(
                ErrorKind::DuplicateObject,
                format!("constraint {cname:?} for table {name:?} already exists"),
            ));
        }
        Ok(())
    };
    let mut explicit_null = vec![false; columns.len()];
    let mut explicit_not_null = vec![false; columns.len()];
    for (i, definition) in create.columns.iter().enumerate() {
        for option in &definition.options {
            let constraint_name = option
                .name
                .as_ref()
                .map(sql::identifier_checked)
                .transpose()?;
            match &option.option {
                ast::ColumnOption::Null => {
                    if explicit_not_null[i] {
                        return Err(Error::new(
                            ErrorKind::Syntax,
                            format!(
                                "conflicting NULL/NOT NULL declarations for column {:?}",
                                columns[i].name
                            ),
                        ));
                    }
                    explicit_null[i] = true;
                }
                ast::ColumnOption::NotNull => {
                    if explicit_null[i] {
                        return Err(Error::new(
                            ErrorKind::Syntax,
                            format!(
                                "conflicting NULL/NOT NULL declarations for column {:?}",
                                columns[i].name
                            ),
                        ));
                    }
                    record_constraint(constraint_name.as_ref())?;
                    explicit_not_null[i] = true;
                    columns[i].nullable = false;
                }
                ast::ColumnOption::Default(expr) => {
                    if columns[i].default.is_some() {
                        return Err(Error::new(
                            ErrorKind::DuplicateObject,
                            "duplicate column default",
                        ));
                    }
                    let expr = Binder::for_catalog(&Scope::default()).bind(expr)?;
                    assignment(&expr, columns[i].ty)?;
                    columns[i].default = Some(expr);
                }
                ast::ColumnOption::PrimaryKey(pk) => {
                    check_primary(pk)?;
                    let explicit = match constraint_name {
                        Some(name) => Some(name),
                        None => pk.name.as_ref().map(sql::identifier_checked).transpose()?,
                    };
                    set_primary(
                        &mut primary,
                        KeySpec {
                            name: explicit.clone(),
                            columns: vec![i],
                        },
                    )?;
                    record_constraint(explicit.as_ref())?;
                }
                ast::ColumnOption::Unique(uk) => {
                    check_unique(uk)?;
                    let explicit = match constraint_name {
                        Some(name) => Some(name),
                        None => uk.name.as_ref().map(sql::identifier_checked).transpose()?,
                    };
                    record_constraint(explicit.as_ref())?;
                    unique.push(KeySpec {
                        name: explicit,
                        columns: vec![i],
                    });
                }
                ast::ColumnOption::Check(check) => {
                    let expr = checked_expr(check)?;
                    let explicit = match constraint_name {
                        Some(name) => Some(name),
                        None => check
                            .name
                            .as_ref()
                            .map(sql::identifier_checked)
                            .transpose()?,
                    };
                    record_constraint(explicit.as_ref())?;
                    checks.push(expr);
                }
                ast::ColumnOption::ForeignKey(fk) => {
                    let explicit = match constraint_name {
                        Some(name) => Some(name),
                        None => fk.name.as_ref().map(sql::identifier_checked).transpose()?,
                    };
                    record_constraint(explicit.as_ref())?;
                    foreign.push((vec![i], fk));
                }
                _ => return Err(Error::not_implemented("column constraint")),
            }
        }
    }
    for constraint in &create.constraints {
        match constraint {
            ast::TableConstraint::PrimaryKey(pk) => {
                check_primary(pk)?;
                let explicit = pk.name.as_ref().map(sql::identifier_checked).transpose()?;
                set_primary(
                    &mut primary,
                    KeySpec {
                        name: explicit.clone(),
                        columns: index_columns(&pk.columns, &columns)?,
                    },
                )?;
                record_constraint(explicit.as_ref())?;
            }
            ast::TableConstraint::Unique(uk) => {
                check_unique(uk)?;
                let explicit = uk.name.as_ref().map(sql::identifier_checked).transpose()?;
                record_constraint(explicit.as_ref())?;
                unique.push(KeySpec {
                    name: explicit,
                    columns: index_columns(&uk.columns, &columns)?,
                });
            }
            ast::TableConstraint::Check(check) => {
                let expr = checked_expr(check)?;
                let explicit = check
                    .name
                    .as_ref()
                    .map(sql::identifier_checked)
                    .transpose()?;
                record_constraint(explicit.as_ref())?;
                checks.push(expr);
            }
            ast::TableConstraint::ForeignKey(fk) => {
                let list = fk
                    .columns
                    .iter()
                    .map(|name| column(&columns, &sql::identifier_checked(name)?))
                    .collect::<Result<Vec<_>>>()?;
                reject_duplicate_columns(&list)?;
                let explicit = fk.name.as_ref().map(sql::identifier_checked).transpose()?;
                record_constraint(explicit.as_ref())?;
                foreign.push((list, fk));
            }
            _ => return Err(Error::not_implemented("table constraint")),
        }
    }
    let primary = primary.ok_or_else(|| {
        Error::new(
            ErrorKind::InvalidArgument,
            "an explicit primary key is required",
        )
    })?;
    for &col in &primary.columns {
        if explicit_null[col] {
            return Err(Error::new(
                ErrorKind::Syntax,
                format!(
                    "conflicting NULL/PRIMARY KEY declarations for column {:?}",
                    columns[col].name
                ),
            ));
        }
        columns[col].nullable = false;
    }
    let mut reserved = constraint_names;
    reserved.insert(name.clone());
    if let Some(explicit) = &primary.name {
        reserved.insert(explicit.clone());
    }
    for spec in &unique {
        if let Some(explicit) = &spec.name {
            reserved.insert(explicit.clone());
        }
    }
    let primary_name = match primary.name {
        Some(explicit) => explicit,
        None => fresh_index_name(format!("{name}_pkey"), &mut reserved, catalog)?,
    };
    let primary = Index {
        id: 0,
        name: primary_name,
        unique: true,
        primary: true,
        columns: primary.columns,
    };
    let mut indexes = Vec::with_capacity(unique.len());
    for spec in unique {
        let index_name = match spec.name {
            Some(explicit) => explicit,
            None => {
                let base = format!(
                    "{}_{}_key",
                    name,
                    spec.columns
                        .iter()
                        .map(|i| columns[*i].name.as_str())
                        .collect::<Vec<_>>()
                        .join("_")
                );
                fresh_index_name(base, &mut reserved, catalog)?
            }
        };
        indexes.push(Index {
            id: 0,
            name: index_name,
            columns: spec.columns,
            unique: true,
            primary: false,
        });
    }

    let foreign_keys = foreign
        .into_iter()
        .map(|(cols, fk)| bind_foreign(catalog, &columns, cols, fk))
        .collect::<Result<Vec<_>>>()?;
    for fk in &foreign_keys {
        if !std::iter::once(&primary)
            .chain(&indexes)
            .any(|idx| idx.columns.starts_with(&fk.child_columns))
        {
            let base = format!(
                "{}_{}_fkey_idx",
                name,
                fk.child_columns
                    .iter()
                    .map(|i| columns[*i].name.as_str())
                    .collect::<Vec<_>>()
                    .join("_")
            );
            let index_name = fresh_index_name(base, &mut reserved, catalog)?;
            indexes.push(Index {
                id: 0,
                name: index_name,
                columns: fk.child_columns.clone(),
                unique: false,
                primary: false,
            });
        }
    }
    let mut scope = Scope::default();
    scope.add(&name, &columns);
    let mut binder = Binder::for_catalog(&scope);
    let checks = checks
        .into_iter()
        .map(|expr| binder.predicate(expr))
        .collect::<Result<Vec<Expr>>>()?;
    let types = columns.iter().map(|col| col.ty).collect();
    let mut table = Table {
        id: 0,
        name,
        columns,
        primary,
        indexes,
        checks,
        foreign_keys,
        types,
        layout: Default::default(),
    };
    table.refresh_layout();
    Ok(BoundStatement::CreateTable(table))
}

fn set_primary(target: &mut Option<KeySpec>, value: KeySpec) -> Result<()> {
    if target.is_some() {
        return Err(Error::new(
            ErrorKind::DuplicateObject,
            "multiple primary keys",
        ));
    }
    *target = Some(value);
    Ok(())
}

fn check_characteristics(value: Option<ast::ConstraintCharacteristics>) -> Result<()> {
    if let Some(value) = value
        && (value.deferrable == Some(true)
            || value.initially == Some(ast::DeferrableInitial::Deferred)
            || value.enforced == Some(false))
    {
        return Err(Error::not_implemented("deferred or unenforced constraints"));
    }
    Ok(())
}

fn check_primary(pk: &ast::PrimaryKeyConstraint) -> Result<()> {
    if pk.index_name.is_some()
        || pk.index_type.is_some()
        || !pk.include.is_empty()
        || !pk.index_options.is_empty()
    {
        return Err(Error::not_implemented("primary-key options"));
    }
    check_characteristics(pk.characteristics)
}

fn check_unique(uk: &ast::UniqueConstraint) -> Result<()> {
    if uk.index_name.is_some()
        || uk.index_type.is_some()
        || uk.index_type_display != ast::KeyOrIndexDisplay::None
        || !uk.include.is_empty()
        || !uk.index_options.is_empty()
        || uk.nulls_distinct == ast::NullsDistinctOption::NotDistinct
    {
        return Err(Error::not_implemented("unique constraint options"));
    }
    check_characteristics(uk.characteristics)
}

fn checked_expr(check: &ast::CheckConstraint) -> Result<&ast::Expr> {
    if check.enforced == Some(false) || check.no_inherit {
        Err(Error::not_implemented("CHECK constraint modifiers"))
    } else {
        Ok(&check.expr)
    }
}

fn column(columns: &[Column], name: &str) -> Result<usize> {
    columns
        .iter()
        .position(|col| col.name == name)
        .ok_or_else(|| {
            Error::new(
                ErrorKind::ColumnNotFound,
                format!("column {name:?} does not exist"),
            )
        })
}

fn index_columns(indexes: &[ast::IndexColumn], columns: &[Column]) -> Result<Vec<usize>> {
    let mut result = Vec::new();
    for index in indexes {
        if index.operator_class.is_some()
            || index.column.with_fill.is_some()
            || !matches!(
                index.column.options.sort,
                None | Some(ast::OrderBySort::Asc)
            )
            || index.column.options.nulls_first == Some(true)
        {
            return Err(Error::not_implemented(
                "non-default index ordering or operator class",
            ));
        }
        let ast::Expr::Identifier(name) = &index.column.expr else {
            return Err(Error::not_implemented("expression indexes"));
        };
        result.push(column(columns, &sql::identifier_checked(name)?)?);
    }
    reject_duplicate_columns(&result)?;
    Ok(result)
}

fn bind_foreign(
    catalog: &CatalogView<'_>,
    columns: &[Column],
    mut child_columns: Vec<usize>,
    fk: &ast::ForeignKeyConstraint,
) -> Result<ForeignKey> {
    check_characteristics(fk.characteristics)?;
    if fk.index_name.is_some()
        || fk
            .match_kind
            .is_some_and(|kind| kind != ast::ConstraintReferenceMatchKind::Simple)
        || [fk.on_delete, fk.on_update].iter().any(|action| {
            !matches!(
                action,
                None | Some(ast::ReferentialAction::NoAction | ast::ReferentialAction::Restrict)
            )
        })
    {
        return Err(Error::not_implemented("foreign key options"));
    }
    let parent = catalog.table(&sql::object_name(&fk.foreign_table)?)?;
    let mut parent_columns = if fk.referred_columns.is_empty() {
        parent.primary.columns.clone()
    } else {
        fk.referred_columns
            .iter()
            .map(|name| parent.column(&sql::identifier_checked(name)?))
            .collect::<Result<Vec<_>>>()?
    };
    if parent_columns.len() != child_columns.len()
        || parent_columns.len() != parent.primary.columns.len()
    {
        return Err(Error::new(
            ErrorKind::InvalidArgument,
            "foreign key must reference the parent primary key",
        ));
    }
    // Encode child index values in the same component order as the referenced primary key.
    let mut ordered_child = Vec::new();
    for column in &parent.primary.columns {
        let position = parent_columns
            .iter()
            .position(|value| value == column)
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::InvalidArgument,
                    "foreign key must reference the parent primary key",
                )
            })?;
        ordered_child.push(child_columns[position]);
    }
    child_columns = ordered_child;
    parent_columns = parent.primary.columns.clone();
    for (&child_col, &parent_col) in child_columns.iter().zip(&parent_columns) {
        let a: SqlType = columns[child_col].ty;
        let b = parent.columns[parent_col].ty;
        if a != b {
            return Err(Error::new(
                ErrorKind::TypeMismatch,
                "foreign key column types must match",
            ));
        }
    }
    Ok(ForeignKey {
        child_columns,
        parent_table: parent.id,
        parent_columns,
        child_index: 0,
    })
}

pub(super) fn create_index(
    create: &ast::CreateIndex,
    catalog: &CatalogView<'_>,
) -> Result<BoundStatement> {
    if create.concurrently
        || create.r#async
        || !create.include.is_empty()
        || create.nulls_distinct == Some(false)
        || !create.with.is_empty()
        || create.predicate.is_some()
        || !create.index_options.is_empty()
        || !create.alter_options.is_empty()
        || create
            .using
            .as_ref()
            .is_some_and(|method| !method.to_string().eq_ignore_ascii_case("btree"))
    {
        return Err(Error::not_implemented("CREATE INDEX options"));
    }
    let table = catalog.table(&sql::object_name(&create.table_name)?)?;
    let columns = index_columns(&create.columns, &table.columns)?;
    let name = match &create.name {
        Some(name) => {
            let name = sql::object_name(name)?;
            if catalog.relation_exists(&name)? {
                if create.if_not_exists {
                    return Ok(BoundStatement::Noop);
                }
                return Err(Error::new(
                    ErrorKind::DuplicateObject,
                    format!("index {name:?} already exists"),
                ));
            }
            name
        }
        None => {
            if create.if_not_exists {
                return Err(Error::new(
                    ErrorKind::Syntax,
                    "CREATE INDEX IF NOT EXISTS requires an index name",
                ));
            }
            let base = format!(
                "{}_{}_idx",
                table.name,
                columns
                    .iter()
                    .map(|i| table.columns[*i].name.as_str())
                    .collect::<Vec<_>>()
                    .join("_")
            );
            let mut reserved = std::collections::HashSet::new();
            fresh_index_name(base, &mut reserved, catalog)?
        }
    };
    Ok(BoundStatement::CreateIndex(
        table,
        Index {
            id: 0,
            name,
            columns,
            unique: create.unique,
            primary: false,
        },
    ))
}

fn fresh_index_name(
    base: String,
    reserved: &mut std::collections::HashSet<String>,
    catalog: &CatalogView<'_>,
) -> Result<String> {
    if !reserved.contains(&base) && !catalog.relation_exists(&base)? {
        reserved.insert(base.clone());
        return Ok(base);
    }
    for suffix in 1u64.. {
        let candidate = format!("{base}{suffix}");
        if !reserved.contains(&candidate) && !catalog.relation_exists(&candidate)? {
            reserved.insert(candidate.clone());
            return Ok(candidate);
        }
    }
    unreachable!("unbounded suffix search")
}

pub(super) fn drop_tables(
    names: &[ast::ObjectName],
    if_exists: bool,
    catalog: &CatalogView<'_>,
) -> Result<BoundStatement> {
    let mut tables: Vec<Arc<Table>> = Vec::new();
    for name in names {
        let name = sql::object_name(name)?;
        match catalog.table_optional(&name)? {
            Some(table) if !tables.iter().any(|t| t.id == table.id) => tables.push(table),
            Some(_) => {}
            None if catalog.index_exists(&name)? => {
                return Err(Error::new(
                    ErrorKind::WrongObjectType,
                    format!("{name:?} is not a table"),
                ));
            }
            None if if_exists => {}
            None => {
                return Err(Error::new(
                    ErrorKind::TableNotFound,
                    format!("table {name:?} does not exist"),
                ));
            }
        }
    }
    let ids: std::collections::HashSet<_> = tables.iter().map(|t| t.id).collect();
    for table in catalog.tables()? {
        if !ids.contains(&table.id)
            && table
                .foreign_keys
                .iter()
                .any(|fk| ids.contains(&fk.parent_table))
        {
            return Err(Error::new(
                ErrorKind::Dependency,
                format!("table {:?} still references this table", table.name),
            ));
        }
    }
    Ok(BoundStatement::DropTables(tables))
}
