//! Typed, owned expressions. Catalog checks use the same representation as queries.

use serde::{Deserialize, Serialize};
use std::cmp::Ordering;

use crate::types::SqlType;
use crate::{Error, ErrorKind, Params, Result, Value, ValueRef};

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub(crate) struct Expr {
    pub(crate) kind: ExprKind,
    pub(crate) ty: Option<SqlType>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub(crate) enum ExprKind {
    Literal(Value),
    Parameter(usize),
    Column(usize),
    Aggregate(usize),
    Unary(Unary, Box<Expr>),
    Binary(Binary, Box<Expr>, Box<Expr>),
    Is(Is, bool, Box<Expr>),
    Cast(Box<Expr>, SqlType),
    // These forms are statement-only. Keep the persisted catalog tags above stable.
    #[serde(skip)]
    Coalesce(Vec<Expr>),
    #[serde(skip)]
    InList(Box<Expr>, Vec<Expr>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub(crate) enum Unary {
    Plus,
    Minus,
    Not,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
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
            ExprKind::Coalesce(args) => args.iter().all(|arg| arg.covered(available)),
            ExprKind::InList(left, items) => {
                left.covered(available) && items.iter().all(|item| item.covered(available))
            }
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
            ExprKind::Coalesce(args) => {
                for arg in args {
                    arg.for_each_column(visit);
                }
            }
            ExprKind::InList(left, items) => {
                left.for_each_column(visit);
                for item in items {
                    item.for_each_column(visit);
                }
            }
            ExprKind::Literal(_) | ExprKind::Parameter(_) | ExprKind::Aggregate(_) => {}
        }
    }

    #[inline]
    fn try_leaf_ref<'a>(
        &'a self,
        row: &'a [Value],
        params: Params<'a>,
        aggregates: &'a [Value],
    ) -> Option<Result<ValueRef<'a>>> {
        match &self.kind {
            ExprKind::Literal(value) => Some(Ok(ValueRef::from(value))),
            ExprKind::Parameter(index) => Some(
                params
                    .get(*index)
                    .copied()
                    .ok_or_else(|| Error::new(ErrorKind::InvalidParameter, "parameter is missing")),
            ),
            ExprKind::Column(index) => Some(row.get(*index).map(ValueRef::from).ok_or_else(|| {
                Error::new(ErrorKind::Corrupt, "column position is outside the row")
            })),
            ExprKind::Aggregate(index) => Some(
                aggregates
                    .get(*index)
                    .map(ValueRef::from)
                    .ok_or_else(|| Error::new(ErrorKind::InvalidState, "aggregate outside group")),
            ),
            _ => None,
        }
    }

    #[inline]
    pub(crate) fn eval_borrow<'a>(
        &'a self,
        row: &'a [Value],
        params: Params<'a>,
        aggregates: &'a [Value],
    ) -> Result<EvalBorrow<'a>> {
        if let Some(res) = self.try_leaf_ref(row, params, aggregates) {
            return res.map(EvalBorrow::Ref);
        }
        self.eval(row, params, aggregates).map(EvalBorrow::Owned)
    }

    /// Inspect existing values in place for COUNT(expr) and IS NULL. Computed
    /// expressions still run so that their errors and NULL propagation survive.
    pub(crate) fn eval_is_null(
        &self,
        row: &[Value],
        params: Params<'_>,
        aggregates: &[Value],
    ) -> Result<bool> {
        match self.try_leaf_ref(row, params, aggregates) {
            Some(res) => Ok(res? == ValueRef::Null),
            None => Ok(self.eval(row, params, aggregates)? == Value::Null),
        }
    }

    /// Evaluate a predicate or boolean expression without cloning leaf values.
    pub(crate) fn eval_truth(
        &self,
        row: &[Value],
        params: Params<'_>,
        aggregates: &[Value],
    ) -> Result<Option<bool>> {
        if let Some(res) = self.try_leaf_ref(row, params, aggregates) {
            return res?.truth();
        }
        match &self.kind {
            ExprKind::Unary(Unary::Not, child) => {
                Ok(child.eval_truth(row, params, aggregates)?.map(|v| !v))
            }
            ExprKind::Binary(Binary::And, left, right) => {
                let l = left.eval_truth(row, params, aggregates)?;
                if l == Some(false) {
                    return Ok(Some(false));
                }
                let r = right.eval_truth(row, params, aggregates)?;
                Ok(match (l, r) {
                    (_, Some(false)) => Some(false),
                    (Some(true), Some(true)) => Some(true),
                    _ => None,
                })
            }
            ExprKind::Binary(Binary::Or, left, right) => {
                let l = left.eval_truth(row, params, aggregates)?;
                if l == Some(true) {
                    return Ok(Some(true));
                }
                let r = right.eval_truth(row, params, aggregates)?;
                Ok(match (l, r) {
                    (_, Some(true)) => Some(true),
                    (Some(false), Some(false)) => Some(false),
                    _ => None,
                })
            }
            ExprKind::Binary(op, left, right) if op.is_comparison() => {
                let l = left.eval_borrow(row, params, aggregates)?;
                let r = right.eval_borrow(row, params, aggregates)?;
                let (l_ref, r_ref) = (l.as_ref(), r.as_ref());
                if matches!(l_ref, ValueRef::Null) || matches!(r_ref, ValueRef::Null) {
                    return Ok(None);
                }
                let ordering = compare_ref(l_ref, r_ref);
                Ok(Some(match *op {
                    Binary::Eq => ordering.is_eq(),
                    Binary::Ne => !ordering.is_eq(),
                    Binary::Lt => ordering.is_lt(),
                    Binary::Le => !ordering.is_gt(),
                    Binary::Gt => ordering.is_gt(),
                    Binary::Ge => !ordering.is_lt(),
                    _ => unreachable!(),
                }))
            }
            ExprKind::InList(left, items) => {
                let left = left.eval_borrow(row, params, aggregates)?;
                let left = left.as_ref();
                let mut matched = false;
                let mut saw_null = false;
                for item in items {
                    let item = item.eval_borrow(row, params, aggregates)?;
                    let item = item.as_ref();
                    if left == ValueRef::Null || matched {
                        continue;
                    }
                    if item == ValueRef::Null {
                        saw_null = true;
                    } else if compare_ref(left, item).is_eq() {
                        matched = true;
                    }
                }
                Ok(if left == ValueRef::Null {
                    None
                } else if matched {
                    Some(true)
                } else if saw_null {
                    None
                } else {
                    Some(false)
                })
            }
            ExprKind::Is(op, negated, child) => {
                let yes = match op {
                    Is::Null => child.eval_is_null(row, params, aggregates)?,
                    Is::True => child.eval_truth(row, params, aggregates)? == Some(true),
                    Is::False => child.eval_truth(row, params, aggregates)? == Some(false),
                    Is::Unknown => child.eval_truth(row, params, aggregates)?.is_none(),
                };
                Ok(Some(yes != *negated))
            }
            _ => self.eval(row, params, aggregates)?.truth(),
        }
    }

    fn eval_int_operand(
        &self,
        row: &[Value],
        params: Params<'_>,
        aggregates: &[Value],
    ) -> Result<IntOperand> {
        if let Some(res) = self.try_leaf_ref(row, params, aggregates) {
            return Ok(match res? {
                ValueRef::Null => IntOperand::Null,
                ValueRef::Integer(v) => IntOperand::Int {
                    val: i64::from(v),
                    narrow: true,
                },
                ValueRef::BigInt(v) => IntOperand::Int {
                    val: v,
                    narrow: false,
                },
                _ => IntOperand::NonInt,
            });
        }
        match &self.kind {
            ExprKind::Unary(Unary::Plus, child) => {
                match child.eval_int_operand(row, params, aggregates)? {
                    IntOperand::Null => Ok(IntOperand::Null),
                    int @ IntOperand::Int { .. } => Ok(int),
                    IntOperand::NonInt => {
                        Err(Error::new(ErrorKind::TypeMismatch, "invalid unary operand"))
                    }
                }
            }
            ExprKind::Unary(Unary::Minus, child) => {
                match child.eval_int_operand(row, params, aggregates)? {
                    IntOperand::Null => Ok(IntOperand::Null),
                    IntOperand::Int { val, narrow: true } => i32::try_from(val)
                        .ok()
                        .and_then(i32::checked_neg)
                        .map(|v| IntOperand::Int {
                            val: i64::from(v),
                            narrow: true,
                        })
                        .ok_or_else(overflow),
                    IntOperand::Int { val, narrow: false } => val
                        .checked_neg()
                        .map(|v| IntOperand::Int {
                            val: v,
                            narrow: false,
                        })
                        .ok_or_else(overflow),
                    IntOperand::NonInt => {
                        Err(Error::new(ErrorKind::TypeMismatch, "invalid unary operand"))
                    }
                }
            }
            ExprKind::Binary(
                op @ (Binary::Add | Binary::Sub | Binary::Mul | Binary::Div | Binary::Rem),
                left,
                right,
            ) => {
                let l = left.eval_int_operand(row, params, aggregates)?;
                let r = right.eval_int_operand(row, params, aggregates)?;
                if matches!(l, IntOperand::Null) || matches!(r, IntOperand::Null) {
                    return Ok(IntOperand::Null);
                }
                let (
                    IntOperand::Int { val: a, narrow: nl },
                    IntOperand::Int { val: b, narrow: nr },
                ) = (l, r)
                else {
                    return Err(Error::new(ErrorKind::TypeMismatch, "expected an integer"));
                };
                if b == 0 && matches!(op, Binary::Div | Binary::Rem) {
                    return Err(Error::new(ErrorKind::DivisionByZero, "division by zero"));
                }
                let value = match op {
                    Binary::Add => a.checked_add(b),
                    Binary::Sub => a.checked_sub(b),
                    Binary::Mul => a.checked_mul(b),
                    Binary::Div => a.checked_div(b),
                    // The mathematical remainder is zero even for MIN % -1. Unlike
                    // division, PostgreSQL integer remainder does not overflow here.
                    Binary::Rem if b == -1 => Some(0),
                    Binary::Rem => a.checked_rem(b),
                    _ => unreachable!(),
                }
                .ok_or_else(overflow)?;
                let narrow = nl && nr;
                if narrow {
                    i32::try_from(value).map_err(|_| overflow())?;
                }
                Ok(IntOperand::Int { val: value, narrow })
            }
            _ => match self.eval(row, params, aggregates)? {
                Value::Null => Ok(IntOperand::Null),
                Value::Integer(v) => Ok(IntOperand::Int {
                    val: i64::from(v),
                    narrow: true,
                }),
                Value::BigInt(v) => Ok(IntOperand::Int {
                    val: v,
                    narrow: false,
                }),
                _ => Ok(IntOperand::NonInt),
            },
        }
    }

    /// Evaluate an integer expression directly into `Option<i64>` without boxing `Value`.
    pub(crate) fn eval_i64(
        &self,
        row: &[Value],
        params: Params<'_>,
        aggregates: &[Value],
    ) -> Result<Option<i64>> {
        match self.eval_int_operand(row, params, aggregates)? {
            IntOperand::Null => Ok(None),
            IntOperand::Int { val, .. } => Ok(Some(val)),
            IntOperand::NonInt => Err(Error::new(ErrorKind::TypeMismatch, "expected an integer")),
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
            ExprKind::Coalesce(args) => {
                for arg in args {
                    let value = arg.eval(row, params, aggregates)?;
                    if value != Value::Null {
                        return value.assign(self.ty.expect("COALESCE has a common result type"));
                    }
                }
                Ok(Value::Null)
            }
            ExprKind::Unary(Unary::Not, _) | ExprKind::Is(..) | ExprKind::InList(..) => Ok(self
                .eval_truth(row, params, aggregates)?
                .map_or(Value::Null, Value::Boolean)),
            ExprKind::Unary(Unary::Plus | Unary::Minus, _)
            | ExprKind::Binary(
                Binary::Add | Binary::Sub | Binary::Mul | Binary::Div | Binary::Rem,
                ..,
            ) => match self.eval_int_operand(row, params, aggregates)? {
                IntOperand::Null => Ok(Value::Null),
                IntOperand::Int { val, narrow: true } => Ok(Value::Integer(val as i32)),
                IntOperand::Int { val, narrow: false } => Ok(Value::BigInt(val)),
                IntOperand::NonInt => {
                    Err(Error::new(ErrorKind::TypeMismatch, "expected an integer"))
                }
            },
            ExprKind::Binary(op, ..)
                if matches!(op, Binary::And | Binary::Or) || op.is_comparison() =>
            {
                Ok(self
                    .eval_truth(row, params, aggregates)?
                    .map_or(Value::Null, Value::Boolean))
            }
            ExprKind::Binary(Binary::Concat, left, right) => concat(
                left.eval(row, params, aggregates)?,
                right.eval(row, params, aggregates)?,
            ),
            ExprKind::Binary(..) => unreachable!(),
            ExprKind::Cast(child, ty) => cast(child.eval(row, params, aggregates)?, *ty),
        }
    }
}

pub(crate) enum EvalBorrow<'a> {
    Ref(ValueRef<'a>),
    Owned(Value),
}

impl EvalBorrow<'_> {
    #[inline]
    pub(crate) fn as_ref(&self) -> ValueRef<'_> {
        match self {
            Self::Ref(r) => *r,
            Self::Owned(v) => ValueRef::from(v),
        }
    }

    #[inline]
    pub(crate) fn owned_size(&self) -> usize {
        match self {
            Self::Ref(_) => 0,
            Self::Owned(v) => v.owned_size(),
        }
    }
}

#[derive(Clone, Copy)]
enum IntOperand {
    Null,
    Int { val: i64, narrow: bool },
    NonInt,
}

pub(crate) fn compare(left: &Value, right: &Value) -> Ordering {
    compare_ref(ValueRef::from(left), ValueRef::from(right))
}

pub(crate) fn compare_ref(left: ValueRef<'_>, right: ValueRef<'_>) -> Ordering {
    use ValueRef::*;
    match (left, right) {
        (Null, Null) => Ordering::Equal,
        (Null, _) => Ordering::Greater,
        (_, Null) => Ordering::Less,
        (Boolean(a), Boolean(b)) => a.cmp(&b),
        (Integer(a), Integer(b)) => a.cmp(&b),
        (BigInt(a), BigInt(b)) => a.cmp(&b),
        (Integer(a), BigInt(b)) => i64::from(a).cmp(&b),
        (BigInt(a), Integer(b)) => a.cmp(&i64::from(b)),
        (Text(a), Text(b)) => a.cmp(b),
        (Bytea(a), Bytea(b)) => a.cmp(b),
        // Sorting operates on a typed expression. The tag order is a defensive total order.
        (a, b) => type_rank_ref(a).cmp(&type_rank_ref(b)),
    }
}

fn type_rank_ref(value: ValueRef<'_>) -> u8 {
    match value {
        ValueRef::Null => 4,
        ValueRef::Boolean(_) => 0,
        ValueRef::Integer(_) | ValueRef::BigInt(_) => 1,
        ValueRef::Text(_) => 2,
        ValueRef::Bytea(_) => 3,
    }
}

fn overflow() -> Error {
    Error::new(ErrorKind::NumericOverflow, "integer overflow")
}

fn concat(left: Value, right: Value) -> Result<Value> {
    if matches!(left, Value::Null) || matches!(right, Value::Null) {
        return Ok(Value::Null);
    }
    match (left, right) {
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
    }
}

enum IntCastError {
    Invalid,
    Overflow,
}

fn parse_pg_int(input: &str) -> std::result::Result<i64, IntCastError> {
    let (negative, rest) = if let Some(rest) = input.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = input.strip_prefix('+') {
        (false, rest)
    } else {
        (false, input)
    };
    let (radix, digits, has_prefix) =
        if let Some(digits) = rest.strip_prefix("0x").or_else(|| rest.strip_prefix("0X")) {
            (16u32, digits, true)
        } else if let Some(digits) = rest.strip_prefix("0o").or_else(|| rest.strip_prefix("0O")) {
            (8u32, digits, true)
        } else if let Some(digits) = rest.strip_prefix("0b").or_else(|| rest.strip_prefix("0B")) {
            (2u32, digits, true)
        } else {
            (10u32, rest, false)
        };
    let mut has_digit = false;
    let mut allow_underscore = has_prefix;
    let mut prev_underscore = false;
    for &b in digits.as_bytes() {
        if b == b'_' {
            if !allow_underscore || prev_underscore {
                return Err(IntCastError::Invalid);
            }
            prev_underscore = true;
        } else if (b as char).is_digit(radix) {
            has_digit = true;
            allow_underscore = true;
            prev_underscore = false;
        } else {
            return Err(IntCastError::Invalid);
        }
    }
    if !has_digit || prev_underscore {
        return Err(IntCastError::Invalid);
    }
    let mut acc = 0i64;
    for &b in digits.as_bytes() {
        if b == b'_' {
            continue;
        }
        let digit = i64::from((b as char).to_digit(radix).unwrap());
        acc = acc
            .checked_mul(i64::from(radix))
            .ok_or(IntCastError::Overflow)?;
        acc = if negative {
            acc.checked_sub(digit)
        } else {
            acc.checked_add(digit)
        }
        .ok_or(IntCastError::Overflow)?;
    }
    Ok(acc)
}

fn is_pg_ascii_whitespace(c: char) -> bool {
    c.is_ascii_whitespace() || c == '\x0b'
}

fn cast(value: Value, ty: SqlType) -> Result<Value> {
    use Value::*;
    let invalid = || {
        Error::new(
            ErrorKind::InvalidTextRepresentation,
            format!("invalid cast to {ty:?}"),
        )
    };
    let integer_error = |error: IntCastError| match error {
        IntCastError::Overflow => overflow(),
        IntCastError::Invalid => invalid(),
    };
    match (value, ty) {
        (Text(value), SqlType::Integer) => {
            let trimmed = value.trim_matches(is_pg_ascii_whitespace);
            parse_pg_int(trimmed)
                .and_then(|v| i32::try_from(v).map_err(|_| IntCastError::Overflow))
                .map(Integer)
                .map_err(integer_error)
        }
        (Text(value), SqlType::BigInt) => {
            let trimmed = value.trim_matches(is_pg_ascii_whitespace);
            parse_pg_int(trimmed).map(BigInt).map_err(integer_error)
        }
        (Text(value), SqlType::Boolean) => {
            let value = value
                .trim_matches(is_pg_ascii_whitespace)
                .to_ascii_lowercase();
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
