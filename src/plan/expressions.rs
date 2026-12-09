use sqlparser::ast;
use std::collections::HashMap;

use crate::catalog::{Column, Table};
use crate::expr::{Binary, Expr, ExprKind, Is, Unary};
use crate::types::SqlType;
use crate::{Error, ErrorKind, Params, Result, Value, sql};

#[derive(Debug, Clone)]
pub(super) struct ScopedColumn {
    name: String,
    qualifier: String,
    starts_relation: bool,
    ty: SqlType,
}

#[derive(Default)]
pub(super) struct Scope {
    columns: Vec<ScopedColumn>,
}

impl Scope {
    pub(super) fn add(&mut self, name: &str, columns: &[Column]) {
        self.columns.extend(
            columns
                .iter()
                .enumerate()
                .map(|(position, column)| ScopedColumn {
                    name: column.name.clone(),
                    qualifier: name.to_owned(),
                    starts_relation: position == 0,
                    ty: column.ty,
                }),
        );
    }
}

#[derive(Debug, Clone)]
pub(super) struct Projection {
    pub(crate) name: String,
    pub(crate) expr: Expr,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum Aggregate {
    Count(Option<Expr>),
    Sum(Expr),
    Min(Expr),
    Max(Expr),
}

pub(super) struct Binder<'a> {
    scope: &'a Scope,
    first_visible: usize,
    params: Params<'a>,
    aggregate_slots: HashMap<Aggregate, usize>,
    allow_aggregate: bool,
    grouping: bool,
    stored: bool,
}

impl<'a> Binder<'a> {
    pub(super) fn new(scope: &'a Scope, params: Params<'a>) -> Self {
        Self {
            scope,
            first_visible: 0,
            params,
            aggregate_slots: HashMap::new(),
            allow_aggregate: false,
            grouping: false,
            stored: false,
        }
    }

    pub(super) fn for_catalog(scope: &'a Scope) -> Self {
        Self {
            stored: true,
            ..Self::new(scope, &[])
        }
    }

    fn resolve(&self, qualifier: Option<&str>, name: &str) -> Result<Expr> {
        let visible = &self.scope.columns[self.first_visible..];
        if let Some(qualifier) = qualifier {
            let mut relations = visible
                .iter()
                .filter(|c| c.starts_relation && c.qualifier == qualifier);
            if relations.next().is_none() {
                return Err(Error::new(
                    ErrorKind::TableNotFound,
                    format!("table {qualifier:?} is outside the expression scope"),
                ));
            }
            if relations.next().is_some() {
                return Err(Error::new(
                    ErrorKind::AmbiguousAlias,
                    format!("table reference {qualifier:?} is ambiguous"),
                ));
            }
        }
        let mut columns = visible.iter().enumerate().filter(|(_, column)| {
            column.name == name && qualifier.is_none_or(|q| column.qualifier == q)
        });
        let (index, column) = columns.next().ok_or_else(|| {
            Error::new(
                ErrorKind::ColumnNotFound,
                format!("column {name:?} does not exist"),
            )
        })?;
        if columns.next().is_some() {
            return Err(Error::new(
                ErrorKind::AmbiguousColumn,
                format!("column {name:?} is ambiguous"),
            ));
        }
        Ok(Expr::column(self.first_visible + index, column.ty))
    }

    pub(super) fn join_predicate(mut self, expr: &ast::Expr, first_visible: usize) -> Result<Expr> {
        self.first_visible = first_visible;
        self.predicate(expr)
    }

    pub(super) fn into_aggregates(self) -> Vec<Aggregate> {
        let mut aggregates = vec![Aggregate::Count(None); self.aggregate_slots.len()];
        for (aggregate, slot) in self.aggregate_slots {
            aggregates[slot] = aggregate;
        }
        aggregates
    }

    pub(super) fn allow_aggregates(&mut self, allow: bool) {
        self.allow_aggregate = allow;
    }

    /// Bind a GROUP BY expression. Supported aggregates are recognized so they
    /// receive a grouping error instead of the generic unsupported-function
    /// classification, but no aggregate slot is registered for a grouping key.
    pub(super) fn group_key(&mut self, expr: &ast::Expr) -> Result<Expr> {
        let previous = self.allow_aggregate;
        self.allow_aggregate = true;
        self.grouping = true;
        let result = self.bind(expr);
        self.grouping = false;
        self.allow_aggregate = previous;
        result
    }

    pub(super) fn predicate(&mut self, expr: &ast::Expr) -> Result<Expr> {
        let bound = self.bind(expr)?;
        require_boolean(bound.ty)?;
        Ok(bound)
    }

    pub(super) fn project(&mut self, items: &[ast::SelectItem]) -> Result<Vec<Projection>> {
        let mut result = Vec::new();
        for item in items {
            match item {
                ast::SelectItem::UnnamedExpr(expr) => {
                    result.push(Projection {
                        name: output_name(expr)?,
                        expr: self.bind(expr)?,
                    });
                }
                ast::SelectItem::ExprWithAlias { expr, alias } => {
                    result.push(Projection {
                        name: sql::identifier_checked(alias)?,
                        expr: self.bind(expr)?,
                    });
                }
                ast::SelectItem::Wildcard(options) if *options == Default::default() => {
                    self.expand(&mut result, None)?;
                }
                ast::SelectItem::QualifiedWildcard(
                    ast::SelectItemQualifiedWildcardKind::ObjectName(name),
                    options,
                ) if *options == Default::default() => {
                    self.expand(&mut result, Some(&sql::object_name(name)?))?;
                }
                _ => return Err(Error::not_implemented("projection syntax")),
            }
        }
        Ok(result)
    }

    fn expand(&self, output: &mut Vec<Projection>, qualifier: Option<&str>) -> Result<()> {
        let old_len = output.len();
        for (index, column) in self.scope.columns.iter().enumerate() {
            if qualifier.is_none_or(|q| q == column.qualifier) {
                output.push(Projection {
                    name: column.name.clone(),
                    expr: Expr::column(index, column.ty),
                });
            }
        }
        if output.len() == old_len {
            return Err(match qualifier {
                Some(qualifier) => Error::new(
                    ErrorKind::TableNotFound,
                    format!("table {qualifier:?} is outside the expression scope"),
                ),
                None => Error::new(ErrorKind::ColumnNotFound, "wildcard has no source columns"),
            });
        }
        Ok(())
    }

    pub(super) fn bind(&mut self, expr: &ast::Expr) -> Result<Expr> {
        use ast::Expr as A;
        let (kind, ty) = match expr {
            A::Identifier(ident) => return self.resolve(None, &sql::identifier_checked(ident)?),
            A::CompoundIdentifier(ids) if ids.len() == 2 => {
                let qualifier = sql::identifier_checked(&ids[0])?;
                let name = sql::identifier_checked(&ids[1])?;
                return self.resolve(Some(&qualifier), &name);
            }
            A::Nested(child) => return self.bind(child),
            A::Value(value) => return self.literal(&value.value),
            A::TypedString(value) => {
                let child = self.literal(&value.value.value)?;
                let ty = sql_type(&value.data_type)?;
                (ExprKind::Cast(Box::new(child), ty), Some(ty))
            }
            A::UnaryOp { op, expr } => {
                if *op == ast::UnaryOperator::Minus
                    && let A::Value(value) = expr.as_ref()
                    && let ast::Value::Number(number, false) = &value.value
                    && let Ok(value) = format!("-{number}").parse::<i64>()
                {
                    return Ok(integer_literal(value));
                }
                let child = self.bind(expr)?;
                let op = match op {
                    ast::UnaryOperator::Plus => Unary::Plus,
                    ast::UnaryOperator::Minus => Unary::Minus,
                    ast::UnaryOperator::Not => Unary::Not,
                    _ => return Err(Error::not_implemented("unary operator")),
                };
                let ty = unary_type(op, child.ty)?;
                (ExprKind::Unary(op, Box::new(child)), ty)
            }
            A::BinaryOp { left, op, right } => {
                let left = self.bind(left)?;
                let right = self.bind(right)?;
                let op = binary_operator(op)?;
                let ty = binary_type(op, left.ty, right.ty)?;
                (ExprKind::Binary(op, Box::new(left), Box::new(right)), ty)
            }
            A::IsNull(child) => return self.bind_is(Is::Null, false, child),
            A::IsNotNull(child) => return self.bind_is(Is::Null, true, child),
            A::IsTrue(child) => return self.bind_is(Is::True, false, child),
            A::IsNotTrue(child) => return self.bind_is(Is::True, true, child),
            A::IsFalse(child) => return self.bind_is(Is::False, false, child),
            A::IsNotFalse(child) => return self.bind_is(Is::False, true, child),
            A::IsUnknown(child) => return self.bind_is(Is::Unknown, false, child),
            A::IsNotUnknown(child) => return self.bind_is(Is::Unknown, true, child),
            A::In {
                expr,
                target: ast::InTarget::List(items),
                negated,
                global: false,
            } => {
                return self.in_list(expr, items, *negated);
            }
            A::Between {
                expr,
                negated,
                low,
                high,
            } => {
                let value = self.bind(expr)?;
                let low = self.bind(low)?;
                let high = self.bind(high)?;
                binary_type(Binary::Ge, value.ty, low.ty)?;
                binary_type(Binary::Le, value.ty, high.ty)?;
                binary_type(Binary::Eq, low.ty, high.ty)?;
                let ge = Expr {
                    kind: ExprKind::Binary(Binary::Ge, Box::new(value.clone()), Box::new(low)),
                    ty: Some(SqlType::Boolean),
                };
                let le = Expr {
                    kind: ExprKind::Binary(Binary::Le, Box::new(value), Box::new(high)),
                    ty: Some(SqlType::Boolean),
                };
                return Ok(boolean_expr(
                    ExprKind::Binary(Binary::And, Box::new(ge), Box::new(le)),
                    *negated,
                ));
            }
            A::Cast {
                kind: ast::CastKind::Cast | ast::CastKind::DoubleColon,
                expr,
                data_type,
                format: None,
                ..
            } => {
                let child = self.bind(expr)?;
                let ty = sql_type(data_type)?;
                validate_cast(child.ty, ty)?;
                (ExprKind::Cast(Box::new(child), ty), Some(ty))
            }
            A::Function(function) => return self.function(function),
            _ => return Err(Error::not_implemented("SQL expression")),
        };
        Ok(Expr { kind, ty })
    }

    fn in_list(&mut self, left: &ast::Expr, items: &[ast::Expr], negated: bool) -> Result<Expr> {
        if self.stored {
            return Err(Error::not_implemented("IN in a stored expression"));
        }
        let left = self.bind(left)?;
        let mut list = Vec::with_capacity(items.len());
        for item in items {
            if !list_atom(item) {
                return Err(Error::not_implemented(
                    "IN list requires literals or parameters",
                ));
            }
            let item = self.bind(item)?;
            binary_type(Binary::Eq, left.ty, item.ty)?;
            list.push(item);
        }
        Ok(boolean_expr(
            ExprKind::InList(Box::new(left), list),
            negated,
        ))
    }

    fn bind_is(&mut self, op: Is, negated: bool, child: &ast::Expr) -> Result<Expr> {
        let child = self.bind(child)?;
        if op != Is::Null {
            require_boolean(child.ty)?;
        }
        Ok(Expr {
            kind: ExprKind::Is(op, negated, Box::new(child)),
            ty: Some(SqlType::Boolean),
        })
    }

    fn literal(&self, value: &ast::Value) -> Result<Expr> {
        use ast::Value as A;
        let value = match value {
            A::Null => Value::Null,
            A::Boolean(value) => Value::Boolean(*value),
            A::SingleQuotedString(value) | A::EscapedStringLiteral(value) => {
                Value::Text(value.clone())
            }
            A::DollarQuotedString(value) => Value::Text(value.value.clone()),
            A::Number(number, false) => {
                return Ok(integer_literal(number.parse::<i64>().map_err(|err| {
                    if matches!(
                        err.kind(),
                        std::num::IntErrorKind::PosOverflow | std::num::IntErrorKind::NegOverflow
                    ) {
                        Error::new(
                            ErrorKind::NumericOverflow,
                            "integer literal is out of range",
                        )
                    } else {
                        Error::not_implemented("non-integer numeric literals")
                    }
                })?));
            }
            A::Placeholder(name) => {
                let index = sql::parameter_index(name)?;
                let param = self.params.get(index).ok_or_else(|| {
                    Error::new(ErrorKind::InvalidParameter, "parameter is missing")
                })?;
                return Ok(Expr {
                    kind: ExprKind::Parameter(index),
                    ty: param.sql_type(),
                });
            }
            _ => return Err(Error::not_implemented("literal kind")),
        };
        if matches!(&value, Value::Text(text) if text.contains('\0')) {
            return Err(Error::new(
                ErrorKind::InvalidParameter,
                "TEXT cannot contain a NUL byte",
            ));
        }
        Ok(Expr::literal(value))
    }

    fn function(&mut self, f: &ast::Function) -> Result<Expr> {
        let ast::FunctionArguments::List(args) = &f.args else {
            return Err(Error::not_implemented("function argument form"));
        };
        if f.uses_odbc_syntax
            || !matches!(f.parameters, ast::FunctionArguments::None)
            || f.filter.is_some()
            || f.over.is_some()
            || f.null_treatment.is_some()
            || !f.within_group.is_empty()
            || args.duplicate_treatment.is_some()
            || !args.clauses.is_empty()
        {
            return Err(Error::not_implemented("function modifiers"));
        }
        let name = sql::object_name(&f.name)?;
        if name == "coalesce" {
            return self.coalesce(&args.args);
        }
        // Any supported aggregate in a GROUP BY key is a grouping error,
        // including one nested inside another aggregate. Validate the call
        // first so malformed forms keep their arity (`0A000`), missing-column
        // (`42703`) and input-type (`0A000`) classifications; the grouping
        // error then precedes aggregate-slot registration.
        if !self.allow_aggregate && !self.grouping {
            return Err(Error::not_implemented("aggregate in this expression"));
        }
        let allow = self.allow_aggregate;
        self.allow_aggregate = false;
        let aggregate = match (name.as_str(), args.args.as_slice()) {
            ("count", [ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Wildcard)]) => {
                Aggregate::Count(None)
            }
            ("count", [ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(expr))]) => {
                Aggregate::Count(Some(self.bind(expr)?))
            }
            ("sum", [ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(expr))]) => {
                let expr = self.bind(expr)?;
                if !matches!(expr.ty, Some(SqlType::Integer) | None) {
                    return Err(Error::not_implemented("SUM requires INTEGER input"));
                }
                Aggregate::Sum(expr)
            }
            ("min" | "max", [ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(expr))]) => {
                let expr = self.bind(expr)?;
                if !expr.ty.is_some_and(SqlType::numeric) {
                    return Err(Error::not_implemented(
                        "MIN and MAX require typed integer input",
                    ));
                }
                if name == "min" {
                    Aggregate::Min(expr)
                } else {
                    Aggregate::Max(expr)
                }
            }
            _ => return Err(Error::not_implemented("SQL function")),
        };
        self.allow_aggregate = allow;
        if self.grouping {
            return Err(Error::new(
                ErrorKind::Grouping,
                "aggregate cannot be a GROUP BY key",
            ));
        }
        let ty = match &aggregate {
            Aggregate::Min(expr) | Aggregate::Max(expr) => expr.ty,
            Aggregate::Count(_) | Aggregate::Sum(_) => Some(SqlType::BigInt),
        };
        let next = self.aggregate_slots.len();
        let index = *self.aggregate_slots.entry(aggregate).or_insert(next);
        Ok(Expr {
            kind: ExprKind::Aggregate(index),
            ty,
        })
    }

    fn coalesce(&mut self, args: &[ast::FunctionArg]) -> Result<Expr> {
        if self.stored {
            return Err(Error::not_implemented("COALESCE in a stored expression"));
        }
        if args.is_empty() {
            return Err(Error::new(
                ErrorKind::Syntax,
                "COALESCE requires at least one argument",
            ));
        }
        let mut items = Vec::with_capacity(args.len());
        let mut ty = None;
        for arg in args {
            let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(arg)) = arg else {
                return Err(Error::not_implemented("COALESCE argument"));
            };
            let arg = self.bind(arg)?;
            if let Some(arg_type) = arg.ty {
                ty = Some(match ty {
                    None => arg_type,
                    Some(previous) if previous == arg_type => previous,
                    Some(previous) if previous.numeric() && arg_type.numeric() => SqlType::BigInt,
                    _ => {
                        return Err(Error::new(
                            ErrorKind::TypeMismatch,
                            "incompatible COALESCE arguments",
                        ));
                    }
                });
            }
            items.push(arg);
        }
        Ok(Expr {
            kind: ExprKind::Coalesce(items),
            ty: Some(ty.unwrap_or(SqlType::Text)),
        })
    }
}

fn boolean_expr(kind: ExprKind, negated: bool) -> Expr {
    let ty = Some(SqlType::Boolean);
    let expr = Expr { kind, ty };
    if negated {
        Expr {
            kind: ExprKind::Unary(Unary::Not, Box::new(expr)),
            ty,
        }
    } else {
        expr
    }
}

fn list_atom(mut expr: &ast::Expr) -> bool {
    use ast::Expr as A;
    let mut signed = false;
    loop {
        match expr {
            A::Nested(inner) | A::Cast { expr: inner, .. } => expr = inner,
            A::UnaryOp {
                op: ast::UnaryOperator::Plus | ast::UnaryOperator::Minus,
                expr: inner,
            } if !signed => {
                signed = true;
                expr = inner;
            }
            A::Value(value) => return !signed || matches!(value.value, ast::Value::Number(..)),
            A::TypedString(_) => return !signed,
            _ => return false,
        }
    }
}

// Columns and functions supply their own output name through parentheses and
// casts. Other cast expressions take the outermost type name.
fn output_name(mut expr: &ast::Expr) -> Result<String> {
    let mut cast_type = None;
    loop {
        match expr {
            ast::Expr::Identifier(ident) => return sql::identifier_checked(ident),
            ast::Expr::CompoundIdentifier(ids) if ids.len() == 2 => {
                return sql::identifier_checked(&ids[1]);
            }
            ast::Expr::Function(function) => return sql::object_name(&function.name),
            ast::Expr::Nested(inner) => expr = inner,
            ast::Expr::Cast {
                expr: inner,
                data_type,
                ..
            } => {
                cast_type.get_or_insert(data_type);
                expr = inner;
            }
            ast::Expr::TypedString(value) => {
                cast_type.get_or_insert(&value.data_type);
                break;
            }
            _ => break,
        }
    }
    Ok(match cast_type.map(sql_type).transpose()? {
        Some(SqlType::Boolean) => "bool",
        Some(SqlType::Integer) => "int4",
        Some(SqlType::BigInt) => "int8",
        Some(SqlType::Bytea) => "bytea",
        Some(SqlType::Text) => "text",
        None => "?column?",
    }
    .to_owned())
}

fn integer_literal(value: i64) -> Expr {
    Expr::literal(
        i32::try_from(value)
            .map(Value::Integer)
            .unwrap_or(Value::BigInt(value)),
    )
}

pub(super) fn sql_type(ty: &ast::DataType) -> Result<SqlType> {
    use ast::DataType::*;
    Ok(match ty {
        Bool | Boolean => SqlType::Boolean,
        Int(None) | Int4(None) | Integer(None) => SqlType::Integer,
        Int8(None) | BigInt(None) => SqlType::BigInt,
        Text => SqlType::Text,
        Bytea => SqlType::Bytea,
        _ => return Err(Error::not_implemented(&format!("SQL type {ty}"))),
    })
}

fn require_boolean(ty: Option<SqlType>) -> Result<()> {
    if ty.is_none_or(|ty| ty == SqlType::Boolean) {
        Ok(())
    } else {
        Err(Error::new(
            ErrorKind::TypeMismatch,
            "predicate must have Boolean type",
        ))
    }
}

fn require_numeric(ty: Option<SqlType>) -> Result<()> {
    if ty.is_none_or(SqlType::numeric) {
        Ok(())
    } else {
        Err(Error::new(
            ErrorKind::TypeMismatch,
            "expected a numeric operand",
        ))
    }
}

fn binary_operator(op: &ast::BinaryOperator) -> Result<Binary> {
    use ast::BinaryOperator as A;
    Ok(match op {
        A::Eq => Binary::Eq,
        A::NotEq => Binary::Ne,
        A::Lt => Binary::Lt,
        A::LtEq => Binary::Le,
        A::Gt => Binary::Gt,
        A::GtEq => Binary::Ge,
        A::Plus => Binary::Add,
        A::Minus => Binary::Sub,
        A::Multiply => Binary::Mul,
        A::Divide => Binary::Div,
        A::Modulo => Binary::Rem,
        A::And => Binary::And,
        A::Or => Binary::Or,
        A::StringConcat => Binary::Concat,
        _ => return Err(Error::not_implemented("binary operator")),
    })
}

fn unary_type(op: Unary, child: Option<SqlType>) -> Result<Option<SqlType>> {
    if op == Unary::Not {
        require_boolean(child)?;
        Ok(Some(SqlType::Boolean))
    } else {
        require_numeric(child)?;
        Ok(child)
    }
}

fn binary_type(
    op: Binary,
    left: Option<SqlType>,
    right: Option<SqlType>,
) -> Result<Option<SqlType>> {
    use Binary::*;
    if matches!(op, And | Or) {
        require_boolean(left)?;
        require_boolean(right)?;
        return Ok(Some(SqlType::Boolean));
    }
    if op.is_comparison() {
        if let (Some(a), Some(b)) = (left, right)
            && a != b
            && !(a.numeric() && b.numeric())
        {
            return Err(Error::new(
                ErrorKind::TypeMismatch,
                "incompatible comparison operands",
            ));
        }
        return Ok(Some(SqlType::Boolean));
    }
    if op == Concat {
        let ty = left.or(right).unwrap_or(SqlType::Text);
        if matches!(ty, SqlType::Text | SqlType::Bytea)
            && [left, right].iter().all(|t| t.is_none_or(|t| t == ty))
        {
            return Ok(Some(ty));
        }
        return Err(Error::new(
            ErrorKind::TypeMismatch,
            "incompatible concatenation operands",
        ));
    }
    require_numeric(left)?;
    require_numeric(right)?;
    Ok(
        if left == Some(SqlType::BigInt) || right == Some(SqlType::BigInt) {
            Some(SqlType::BigInt)
        } else {
            left.or(right)
        },
    )
}

/// After aggregation, column positions address the group key. Aggregate
/// arguments and GROUP BY expressions themselves still address the input row.
pub(super) fn bind_group_output(expr: &mut Expr, group: &[Expr]) -> Result<()> {
    if let Some(position) = group.iter().position(|key| key == expr) {
        expr.kind = ExprKind::Column(position);
        return Ok(());
    }
    match &mut expr.kind {
        ExprKind::Column(_) => Err(Error::new(
            ErrorKind::Grouping,
            "column must appear in GROUP BY or an aggregate",
        )),
        ExprKind::Unary(_, child) | ExprKind::Cast(child, _) | ExprKind::Is(_, _, child) => {
            bind_group_output(child, group)
        }
        ExprKind::Binary(_, left, right) => {
            bind_group_output(left, group)?;
            bind_group_output(right, group)
        }
        ExprKind::Coalesce(args) => args
            .iter_mut()
            .try_for_each(|arg| bind_group_output(arg, group)),
        ExprKind::InList(left, items) => {
            bind_group_output(left, group)?;
            items
                .iter_mut()
                .try_for_each(|item| bind_group_output(item, group))
        }
        _ => Ok(()),
    }
}

pub(super) fn assignment(expr: &Expr, ty: SqlType) -> Result<()> {
    if expr
        .ty
        .is_none_or(|from| from == ty || (from.numeric() && ty.numeric()))
    {
        Ok(())
    } else {
        Err(Error::new(
            ErrorKind::TypeMismatch,
            format!("value cannot be assigned to {ty:?}"),
        ))
    }
}

fn validate_cast(from: Option<SqlType>, to: SqlType) -> Result<()> {
    let supported = match (from, to) {
        (None, _) => true,
        (Some(from), to) if from == to => true,
        (Some(from), to) if from.numeric() && to.numeric() => true,
        (Some(SqlType::Text), _) | (_, SqlType::Text) => true,
        (Some(SqlType::Boolean), SqlType::Integer) | (Some(SqlType::Integer), SqlType::Boolean) => {
            true
        }
        _ => false,
    };
    if supported {
        Ok(())
    } else {
        Err(Error::new(
            ErrorKind::TypeMismatch,
            format!("cannot cast {:?} to {to:?}", from.unwrap()),
        ))
    }
}

/// Recheck stored CHECK and DEFAULT expressions using the binder's type rules
/// before publishing their descriptor, including when the table has no rows.
pub(crate) fn validate_catalog_expressions(table: &Table) -> Result<()> {
    for column in &table.columns {
        if let Some(default) = &column.default {
            catalog_expression_type(default, &[])?;
            assignment(default, column.ty)?;
        }
    }
    for check in &table.checks {
        require_boolean(catalog_expression_type(check, &table.types)?)?;
    }
    Ok(())
}

fn catalog_expression_type(expr: &Expr, columns: &[SqlType]) -> Result<Option<SqlType>> {
    let ty = match &expr.kind {
        ExprKind::Literal(Value::Text(text)) if text.contains('\0') => {
            return Err(Error::new(
                ErrorKind::Corrupt,
                "NUL in catalog TEXT literal",
            ));
        }
        ExprKind::Literal(value) => value.sql_type(),
        ExprKind::Column(index) => Some(*columns.get(*index).ok_or_else(|| {
            Error::new(
                ErrorKind::Corrupt,
                "catalog expression references an unavailable column",
            )
        })?),
        ExprKind::Parameter(_)
        | ExprKind::Aggregate(_)
        | ExprKind::InList(..)
        | ExprKind::Coalesce(_) => {
            return Err(Error::new(
                ErrorKind::Corrupt,
                "catalog expression requires statement context",
            ));
        }
        ExprKind::Unary(op, child) => unary_type(*op, catalog_expression_type(child, columns)?)?,
        ExprKind::Binary(op, left, right) => binary_type(
            *op,
            catalog_expression_type(left, columns)?,
            catalog_expression_type(right, columns)?,
        )?,
        ExprKind::Is(op, _, child) => {
            let child = catalog_expression_type(child, columns)?;
            if *op != Is::Null {
                require_boolean(child)?;
            }
            Some(SqlType::Boolean)
        }
        ExprKind::Cast(child, target) => {
            let from = catalog_expression_type(child, columns)?;
            validate_cast(from, *target)?;
            Some(*target)
        }
    };
    if ty != expr.ty {
        return Err(Error::new(
            ErrorKind::Corrupt,
            "inconsistent catalog expression type",
        ));
    }
    Ok(ty)
}
