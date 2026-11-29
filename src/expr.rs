//! Typed, owned expressions. Catalog checks use the same representation as queries.

use serde::{Deserialize, Serialize};
use std::cmp::Ordering;

use crate::types::SqlType;
use crate::{Error, ErrorKind, Params, Result, Value, ValueRef};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Expr {
    pub(crate) kind: ExprKind,
    pub(crate) ty: Option<SqlType>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum ExprKind {
    Literal(Value),
    Parameter(usize),
    Column(usize),
    Aggregate(usize),
    Unary(Unary, Box<Expr>),
    Binary(Binary, Box<Expr>, Box<Expr>),
    Is(Is, bool, Box<Expr>),
    Cast(Box<Expr>, SqlType),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Unary {
    Plus,
    Minus,
    Not,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Binary {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Add,
    Sub,
    Mul,
    Div,
    Rem,
    And,
    Or,
    Concat,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Is {
    Null,
    True,
    False,
    Unknown,
}

impl Binary {
    pub(crate) fn flip_comparison(self) -> Self {
        match self {
            Self::Lt => Self::Gt,
            Self::Le => Self::Ge,
            Self::Gt => Self::Lt,
            Self::Ge => Self::Le,
            other => other,
        }
    }

    pub(crate) fn is_comparison(self) -> bool {
        matches!(
            self,
            Self::Eq | Self::Ne | Self::Lt | Self::Le | Self::Gt | Self::Ge
        )
    }
}

impl Expr {
    pub(crate) fn literal(value: Value) -> Self {
        Self {
            ty: value.sql_type(),
            kind: ExprKind::Literal(value),
        }
    }

    pub(crate) fn column(index: usize, ty: SqlType) -> Self {
        Self {
            kind: ExprKind::Column(index),
            ty: Some(ty),
        }
    }

    /// Whether an expression can be evaluated using only the supplied columns.
    pub(crate) fn covered(&self, available: &[usize]) -> bool {
        match &self.kind {
            ExprKind::Column(index) => available.contains(index),
            ExprKind::Unary(_, child) | ExprKind::Is(_, _, child) | ExprKind::Cast(child, _) => {
                child.covered(available)
            }
            ExprKind::Binary(_, left, right) => left.covered(available) && right.covered(available),
            ExprKind::Aggregate(_) => false,
            _ => true,
        }
    }

    pub(crate) fn for_each_column(&self, visit: &mut impl FnMut(usize)) {
        match &self.kind {
            ExprKind::Column(index) => visit(*index),
            ExprKind::Unary(_, child) | ExprKind::Is(_, _, child) | ExprKind::Cast(child, _) => {
                child.for_each_column(visit);
            }
            ExprKind::Binary(_, left, right) => {
                left.for_each_column(visit);
                right.for_each_column(visit);
            }
            ExprKind::Literal(_) | ExprKind::Parameter(_) | ExprKind::Aggregate(_) => {}
        }
    }

    /// Inspect existing values in place for COUNT(expr) and IS NULL. Computed
    /// expressions still run so that their errors and NULL propagation survive.
    pub(crate) fn eval_is_null(
        &self,
        row: &[Value],
        params: Params<'_>,
        aggregates: &[Value],
    ) -> Result<bool> {
        let direct = match &self.kind {
            ExprKind::Literal(value) => Some(ValueRef::from(value)),
            ExprKind::Parameter(index) => params.get(*index).copied(),
            ExprKind::Column(index) => row.get(*index).map(ValueRef::from),
            ExprKind::Aggregate(index) => aggregates.get(*index).map(ValueRef::from),
            _ => None,
        };
        match direct {
            Some(value) => Ok(value == ValueRef::Null),
            None => Ok(self.eval(row, params, aggregates)? == Value::Null),
        }
    }

    pub(crate) fn eval(
        &self,
        row: &[Value],
        params: Params<'_>,
        aggregates: &[Value],
    ) -> Result<Value> {
        match &self.kind {
            ExprKind::Literal(value) => Ok(value.clone()),
            ExprKind::Parameter(index) => params
                .get(*index)
                .copied()
                .map(Value::from)
                .ok_or_else(|| Error::new(ErrorKind::InvalidParameter, "parameter is missing")),
            ExprKind::Column(index) => row.get(*index).cloned().ok_or_else(|| {
                Error::new(ErrorKind::Corrupt, "column position is outside the row")
            }),
            ExprKind::Aggregate(index) => aggregates
                .get(*index)
                .cloned()
                .ok_or_else(|| Error::new(ErrorKind::InvalidState, "aggregate outside group")),
            ExprKind::Unary(op, child) => {
                let value = child.eval(row, params, aggregates)?;
                unary(*op, value)
            }
            ExprKind::Binary(op, left, right) => {
                let left = left.eval(row, params, aggregates)?;
                if *op == Binary::And && left == Value::Boolean(false) {
                    return Ok(left);
                }
                if *op == Binary::Or && left == Value::Boolean(true) {
                    return Ok(left);
                }
                binary(*op, left, right.eval(row, params, aggregates)?)
            }
            ExprKind::Is(op, negated, child) => {
                let truth = || child.eval(row, params, aggregates)?.truth();
                let yes = match op {
                    Is::Null => child.eval_is_null(row, params, aggregates)?,
                    Is::True => truth()? == Some(true),
                    Is::False => truth()? == Some(false),
                    Is::Unknown => truth()?.is_none(),
                };
                Ok(Value::Boolean(yes != *negated))
            }
            ExprKind::Cast(child, ty) => cast(child.eval(row, params, aggregates)?, *ty),
        }
    }
}

pub(crate) fn compare(left: &Value, right: &Value) -> Ordering {
    use Value::*;
    match (left, right) {
        (Null, Null) => Ordering::Equal,
        (Null, _) => Ordering::Greater,
        (_, Null) => Ordering::Less,
        (Boolean(a), Boolean(b)) => a.cmp(b),
        (Integer(a), Integer(b)) => a.cmp(b),
        (BigInt(a), BigInt(b)) => a.cmp(b),
        (Integer(a), BigInt(b)) => i64::from(*a).cmp(b),
        (BigInt(a), Integer(b)) => a.cmp(&i64::from(*b)),
        (Text(a), Text(b)) => a.cmp(b),
        (Bytea(a), Bytea(b)) => a.cmp(b),
        // Sorting operates on a typed expression. The tag order is a defensive total order.
        (a, b) => type_rank(a).cmp(&type_rank(b)),
    }
}

fn type_rank(value: &Value) -> u8 {
    match value {
        Value::Null => 4,
        Value::Boolean(_) => 0,
        Value::Integer(_) | Value::BigInt(_) => 1,
        Value::Text(_) => 2,
        Value::Bytea(_) => 3,
    }
}

fn overflow() -> Error {
    Error::new(ErrorKind::NumericOverflow, "integer overflow")
}

fn unary(op: Unary, value: Value) -> Result<Value> {
    if value == Value::Null {
        return Ok(value);
    }
    match (op, value) {
        (Unary::Not, Value::Boolean(value)) => Ok(Value::Boolean(!value)),
        (Unary::Plus, value @ (Value::Integer(_) | Value::BigInt(_))) => Ok(value),
        (Unary::Minus, Value::Integer(value)) => {
            Ok(Value::Integer(value.checked_neg().ok_or_else(overflow)?))
        }
        (Unary::Minus, Value::BigInt(value)) => {
            Ok(Value::BigInt(value.checked_neg().ok_or_else(overflow)?))
        }
        _ => Err(Error::new(ErrorKind::TypeMismatch, "invalid unary operand")),
    }
}

fn binary(op: Binary, left: Value, right: Value) -> Result<Value> {
    use Binary::*;
    if matches!(op, And | Or) {
        let result = match (op, left.truth()?, right.truth()?) {
            (And, Some(false), _) | (And, _, Some(false)) => Some(false),
            (Or, Some(true), _) | (Or, _, Some(true)) => Some(true),
            (And, Some(true), Some(true)) => Some(true),
            (Or, Some(false), Some(false)) => Some(false),
            _ => None,
        };
        return Ok(result.map(Value::Boolean).unwrap_or(Value::Null));
    }
    if matches!(left, Value::Null) || matches!(right, Value::Null) {
        return Ok(Value::Null);
    }
    if op.is_comparison() {
        let ordering = compare(&left, &right);
        return Ok(Value::Boolean(match op {
            Eq => ordering.is_eq(),
            Ne => !ordering.is_eq(),
            Lt => ordering.is_lt(),
            Le => !ordering.is_gt(),
            Gt => ordering.is_gt(),
            Ge => !ordering.is_lt(),
            _ => unreachable!(),
        }));
    }
    if op == Concat {
        return match (left, right) {
            (Value::Text(mut a), Value::Text(b)) => {
                a.push_str(&b);
                Ok(Value::Text(a))
            }
            (Value::Bytea(mut a), Value::Bytea(b)) => {
                a.extend(b);
                Ok(Value::Bytea(a))
            }
            _ => Err(Error::new(
                ErrorKind::TypeMismatch,
                "invalid concatenation operands",
            )),
        };
    }
    let narrow = matches!((&left, &right), (Value::Integer(_), Value::Integer(_)));
    let (a, b) = (left.integer()?, right.integer()?);
    if b == 0 && matches!(op, Div | Rem) {
        return Err(Error::new(ErrorKind::DivisionByZero, "division by zero"));
    }
    let value = match op {
        Add => a.checked_add(b),
        Sub => a.checked_sub(b),
        Mul => a.checked_mul(b),
        Div => a.checked_div(b),
        // The mathematical remainder is zero even for MIN % -1. Unlike
        // division, PostgreSQL integer remainder does not overflow here.
        Rem if b == -1 => Some(0),
        Rem => a.checked_rem(b),
        _ => unreachable!(),
    }
    .ok_or_else(overflow)?;
    if narrow {
        Ok(Value::Integer(
            i32::try_from(value).map_err(|_| overflow())?,
        ))
    } else {
        Ok(Value::BigInt(value))
    }
}

fn cast(value: Value, ty: SqlType) -> Result<Value> {
    use Value::*;
    let invalid = || {
        Error::new(
            ErrorKind::InvalidTextRepresentation,
            format!("invalid cast to {ty:?}"),
        )
    };
    let integer_error = |error: std::num::ParseIntError| match error.kind() {
        std::num::IntErrorKind::PosOverflow | std::num::IntErrorKind::NegOverflow => overflow(),
        _ => invalid(),
    };
    match (value, ty) {
        (Text(value), SqlType::Integer) => value
            .trim()
            .parse::<i32>()
            .map(Integer)
            .map_err(integer_error),
        (Text(value), SqlType::BigInt) => value
            .trim()
            .parse::<i64>()
            .map(BigInt)
            .map_err(integer_error),
        (Text(value), SqlType::Boolean) => {
            let value = value.trim().to_ascii_lowercase();
            let affirmative = value == "1"
                || (!value.is_empty()
                    && ["true", "yes", "on"]
                        .iter()
                        .any(|word| word.starts_with(&value)));
            let negative = value == "0"
                || (!value.is_empty()
                    && ["false", "no", "off"]
                        .iter()
                        .any(|word| word.starts_with(&value)));
            if affirmative != negative {
                Ok(Boolean(affirmative))
            } else {
                Err(invalid())
            }
        }
        (Text(value), SqlType::Bytea) => {
            if let Some(hex) = value.strip_prefix("\\x") {
                if hex.len() % 2 != 0 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                    return Err(invalid());
                }
                let bytes = hex
                    .as_bytes()
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|part| {
                        // ASCII hexadecimal is validated above.
                        let digit = |c: u8| c.to_ascii_lowercase().checked_sub(b'0').unwrap();
                        let hi = if part[0].is_ascii_digit() {
                            digit(part[0])
                        } else {
                            part[0].to_ascii_lowercase() - b'a' + 10
                        };
                        let lo = if part[1].is_ascii_digit() {
                            digit(part[1])
                        } else {
                            part[1].to_ascii_lowercase() - b'a' + 10
                        };
                        (hi << 4) | lo
                    })
                    .collect();
                Ok(Bytea(bytes))
            } else if !value.contains('\\') {
                Ok(Bytea(value.into_bytes()))
            } else {
                Err(Error::not_implemented("escape-format BYTEA literals"))
            }
        }
        (Bytea(value), SqlType::Text) => {
            use std::fmt::Write;
            let mut result = String::from("\\x");
            for byte in value {
                write!(result, "{byte:02x}").unwrap();
            }
            Ok(Text(result))
        }
        (Boolean(value), SqlType::Text) => Ok(Text(value.to_string())),
        (Integer(value), SqlType::Text) => Ok(Text(value.to_string())),
        (BigInt(value), SqlType::Text) => Ok(Text(value.to_string())),
        (Boolean(value), SqlType::Integer) => Ok(Integer(i32::from(value))),
        (Integer(value), SqlType::Boolean) => Ok(Boolean(value != 0)),
        (value, ty) => value.assign(ty),
    }
}
