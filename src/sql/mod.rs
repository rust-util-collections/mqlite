//! PostgreSQL-style parsing and statement classification.

use sqlparser::{
    ast::{self, Statement},
    dialect::PostgreSqlDialect,
    parser::Parser,
    tokenizer::{Token, Tokenizer},
};

use crate::{Error, ErrorKind, Params, Result, txn::Mode};

#[derive(Debug)]
pub(crate) struct ParsedStatement {
    pub(crate) ast: Statement,
    parameter_count: usize,
    class: StatementClass,
}

#[derive(Debug, Clone)]
pub(crate) enum Control {
    Begin(Mode),
    Commit,
    Rollback,
    Savepoint(String),
    RollbackTo(String),
    Release(String),
}

#[derive(Debug, Clone)]
pub(crate) enum StatementClass {
    Control(Control),
    Data { mode: Mode, returns_rows: bool },
}

impl ParsedStatement {
    pub(crate) fn class(&self) -> &StatementClass {
        &self.class
    }

    pub(crate) fn check_parameters(&self, params: Params<'_>) -> Result<()> {
        if params.len() != self.parameter_count {
            return Err(Error::new(
                ErrorKind::InvalidParameter,
                format!(
                    "expected {} positional parameters, received {}",
                    self.parameter_count,
                    params.len()
                ),
            ));
        }
        if params
            .iter()
            .any(|param| matches!(param, crate::ValueRef::Text(text) if text.contains('\0')))
        {
            return Err(Error::new(
                ErrorKind::InvalidParameter,
                "TEXT cannot contain a NUL byte",
            ));
        }
        Ok(())
    }
}

pub(crate) fn identifier(ident: &ast::Ident) -> String {
    if ident.quote_style.is_some() {
        ident.value.clone()
    } else {
        ident.value.to_ascii_lowercase()
    }
}

pub(crate) fn object_name(name: &ast::ObjectName) -> Result<String> {
    match name.0.as_slice() {
        [part] => part
            .as_ident()
            .map(identifier)
            .ok_or_else(|| Error::not_implemented("computed identifiers")),
        _ => Err(Error::not_implemented("qualified database objects")),
    }
}

pub(crate) fn parameter_index(name: &str) -> Result<usize> {
    let index = name
        .strip_prefix('$')
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|i| *i > 0 && *i <= 65_535)
        .ok_or_else(|| {
            Error::new(
                ErrorKind::InvalidParameter,
                format!("invalid positional parameter {name}"),
            )
        })?;
    Ok(index - 1)
}

pub(crate) fn parse(sql: &str) -> Result<ParsedStatement> {
    if sql.len() > 1024 * 1024 {
        return Err(Error::new(
            ErrorKind::ResourceLimit,
            "SQL text exceeds 1 MiB",
        ));
    }
    let dialect = PostgreSqlDialect {};
    let tokens = Tokenizer::new(&dialect, sql)
        .tokenize_with_location()
        .map_err(|err| Error::caused_by(ErrorKind::Syntax, err))?;
    let mut parameter_count = 0;
    for item in &tokens {
        match &item.token {
            Token::Placeholder(name) => {
                parameter_count = parameter_count.max(parameter_index(name)? + 1);
            }
            Token::Word(word) if word.quote_style.is_some() && word.value.is_empty() => {
                return Err(Error::new(
                    ErrorKind::Syntax,
                    "zero-length delimited identifier",
                ));
            }
            _ => {}
        }
    }
    let mut parser = Parser::new(&dialect)
        .with_recursion_limit(64)
        .with_tokens_with_locations(tokens);
    let mut statements = parser
        .parse_statements()
        .map_err(|err| Error::caused_by(ErrorKind::Syntax, err))?;
    if parser.peek_token_ref().token != Token::EOF {
        return Err(Error::new(
            ErrorKind::Syntax,
            "unexpected trailing SQL tokens",
        ));
    }
    if statements.len() != 1 {
        return Err(Error::new(
            ErrorKind::Syntax,
            "execute exactly one SQL statement per call",
        ));
    }
    let ast = statements.pop().unwrap();
    let class = classify(&ast)?;
    Ok(ParsedStatement {
        ast,
        parameter_count,
        class,
    })
}

fn classify(statement: &Statement) -> Result<StatementClass> {
    use Statement::*;
    let data = |mode, returns_rows| Ok(StatementClass::Data { mode, returns_rows });
    let control = match statement {
        Query(_)
        | Explain {
            describe_alias: ast::DescribeAlias::Explain,
            analyze: false,
            verbose: false,
            query_plan: false,
            estimate: false,
            format: None,
            options: None,
            ..
        } => return data(Mode::ReadOnly, true),
        CreateTable(_) | CreateIndex(_) | Drop { .. } => return data(Mode::ReadWrite, false),
        Insert(insert) => return data(Mode::ReadWrite, insert.returning.is_some()),
        Update(update) => return data(Mode::ReadWrite, update.returning.is_some()),
        Delete(delete) => return data(Mode::ReadWrite, delete.returning.is_some()),
        StartTransaction {
            modes,
            modifier,
            statements,
            exception,
            has_end_keyword,
            ..
        } if modifier.is_none()
            && statements.is_empty()
            && exception.is_none()
            && !has_end_keyword =>
        {
            let mut mode = Mode::ReadWrite;
            let mut access_set = false;
            let mut isolation_set = false;
            for item in modes {
                match item {
                    ast::TransactionMode::AccessMode(access) if !access_set => {
                        access_set = true;
                        mode = match access {
                            ast::TransactionAccessMode::ReadOnly => Mode::ReadOnly,
                            ast::TransactionAccessMode::ReadWrite => Mode::ReadWrite,
                        };
                    }
                    ast::TransactionMode::IsolationLevel(
                        ast::TransactionIsolationLevel::Serializable,
                    ) if !isolation_set => {
                        isolation_set = true;
                    }
                    _ => return Err(Error::not_implemented("transaction mode")),
                }
            }
            Control::Begin(mode)
        }
        Commit {
            chain: false,
            modifier: None,
            ..
        } => Control::Commit,
        Rollback {
            chain: false,
            savepoint: None,
        } => Control::Rollback,
        Rollback {
            chain: false,
            savepoint: Some(name),
        } => Control::RollbackTo(identifier(name)),
        Savepoint { name } => Control::Savepoint(identifier(name)),
        ReleaseSavepoint { name } => Control::Release(identifier(name)),
        _ => return Err(Error::not_implemented("SQL statement")),
    };
    Ok(StatementClass::Control(control))
}

#[cfg(test)]
mod tests;
