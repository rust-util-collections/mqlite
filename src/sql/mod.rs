//! PostgreSQL-style parsing and statement classification.

use std::collections::VecDeque;

use sqlparser::{
    ast::{self, Statement},
    dialect::PostgreSqlDialect,
    parser::Parser,
    tokenizer::{Token, TokenWithSpan, Tokenizer},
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
    let tokens = tokenize(&dialect, sql)?;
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

fn tokenize(dialect: &PostgreSqlDialect, sql: &str) -> Result<Vec<TokenWithSpan>> {
    if !sql
        .as_bytes()
        .windows(2)
        .any(|window| matches!(window, [b'e' | b'E', b'\'']))
    {
        return Tokenizer::new(dialect, sql)
            .tokenize_with_location()
            .map_err(|err| Error::caused_by(ErrorKind::Syntax, err));
    }
    let (sanitized, mut literals) = extract_escape_strings(sql)?;
    let mut tokens = Tokenizer::new(dialect, &sanitized)
        .tokenize_with_location()
        .map_err(|err| Error::caused_by(ErrorKind::Syntax, err))?;
    for item in &mut tokens {
        if let Token::EscapedStringLiteral(slot) = &mut item.token {
            *slot = literals.pop_front().ok_or_else(|| {
                Error::new(ErrorKind::InvalidState, "unexpected escape string token")
            })?;
        }
    }
    if !literals.is_empty() {
        return Err(Error::new(
            ErrorKind::InvalidState,
            "unconsumed escape string literal",
        ));
    }
    Ok(tokens)
}

fn is_word_or_dollar(ch: char) -> bool {
    ch.is_alphanumeric() || ch == '_' || ch == '$'
}

fn extract_escape_strings(sql: &str) -> Result<(String, VecDeque<String>)> {
    let bytes = sql.as_bytes();
    let mut sanitized = String::with_capacity(sql.len());
    let mut literals = VecDeque::new();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                let start = i;
                i += 2;
                while i < bytes.len() && !matches!(bytes[i], b'\n' | b'\r') {
                    i += 1;
                }
                sanitized.push_str(&sql[start..i]);
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                let start = i;
                i += 2;
                let mut depth = 1usize;
                while i < bytes.len() && depth > 0 {
                    if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                        depth += 1;
                        i += 2;
                    } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                        depth -= 1;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
                sanitized.push_str(&sql[start..i]);
            }
            b'"' => {
                let start = i;
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'"' {
                        if bytes.get(i + 1) == Some(&b'"') {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
                sanitized.push_str(&sql[start..i]);
            }
            b'$' => {
                let start = i;
                let mut tag_end = i + 1;
                for (rel, ch) in sql[i + 1..].char_indices() {
                    if ch.is_alphanumeric() || ch == '_' {
                        tag_end = i + 1 + rel + ch.len_utf8();
                    } else {
                        break;
                    }
                }
                if bytes.get(tag_end) == Some(&b'$') {
                    let delim = &sql[start..=tag_end];
                    let body_start = tag_end + 1;
                    if let Some(rel) = sql[body_start..].find(delim) {
                        i = body_start + rel + delim.len();
                    } else {
                        i = bytes.len();
                    }
                    sanitized.push_str(&sql[start..i]);
                } else {
                    sanitized.push('$');
                    i += 1;
                }
            }
            b'\'' => {
                let start = i;
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        if bytes.get(i + 1) == Some(&b'\'') {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
                sanitized.push_str(&sql[start..i]);
            }
            b'e' | b'E'
                if bytes.get(i + 1) == Some(&b'\'')
                    && sql[..i]
                        .chars()
                        .next_back()
                        .is_none_or(|ch| !is_word_or_dollar(ch)) =>
            {
                let (decoded, end) = decode_escape_string(sql, i)?;
                sanitized.push_str("E''");
                for &b in &bytes[i + 3..end] {
                    sanitized.push(if b == b'\n' { '\n' } else { ' ' });
                }
                literals.push_back(decoded);
                i = end;
            }
            _ => {
                let ch = sql[i..].chars().next().unwrap();
                sanitized.push(ch);
                i += ch.len_utf8();
            }
        }
    }
    Ok((sanitized, literals))
}

fn decode_escape_string(sql: &str, start: usize) -> Result<(String, usize)> {
    let bytes = sql.as_bytes();
    let mut i = start + 2;
    let mut raw = Vec::new();
    let end = loop {
        let mut closed = false;
        while i < bytes.len() {
            match bytes[i] {
                b'\'' => {
                    if bytes.get(i + 1) == Some(&b'\'') {
                        raw.push(b'\'');
                        i += 2;
                    } else {
                        i += 1;
                        closed = true;
                        break;
                    }
                }
                b'\\' => {
                    i += 1;
                    if i >= bytes.len() {
                        return Err(Error::new(
                            ErrorKind::Syntax,
                            "unterminated escape string literal",
                        ));
                    }
                    match bytes[i] {
                        b'b' => {
                            raw.push(0x08);
                            i += 1;
                        }
                        b'f' => {
                            raw.push(0x0c);
                            i += 1;
                        }
                        b'n' => {
                            raw.push(b'\n');
                            i += 1;
                        }
                        b'r' => {
                            raw.push(b'\r');
                            i += 1;
                        }
                        b't' => {
                            raw.push(b'\t');
                            i += 1;
                        }
                        b'x' => {
                            i += 1;
                            let mut val = 0u8;
                            let mut digits = 0;
                            while digits < 2 && i < bytes.len() {
                                if let Some(d) = (bytes[i] as char).to_digit(16) {
                                    val = (val << 4) | (d as u8);
                                    digits += 1;
                                    i += 1;
                                } else {
                                    break;
                                }
                            }
                            if digits == 0 {
                                raw.push(b'x');
                            } else if val == 0 {
                                return Err(Error::new(
                                    ErrorKind::CharacterNotInRepertoire,
                                    "invalid byte sequence for encoding \"UTF8\": 0x00",
                                ));
                            } else {
                                raw.push(val);
                            }
                        }
                        b'0'..=b'7' => {
                            let mut val = 0u32;
                            let mut digits = 0;
                            while digits < 3 && i < bytes.len() && (b'0'..=b'7').contains(&bytes[i])
                            {
                                val = (val << 3) | u32::from(bytes[i] - b'0');
                                digits += 1;
                                i += 1;
                            }
                            let byte = (val & 0xff) as u8;
                            if byte == 0 {
                                return Err(Error::new(
                                    ErrorKind::CharacterNotInRepertoire,
                                    "invalid byte sequence for encoding \"UTF8\": 0x00",
                                ));
                            }
                            raw.push(byte);
                        }
                        b'u' | b'U' => {
                            let count = if bytes[i] == b'u' { 4 } else { 8 };
                            i += 1;
                            let cp = parse_unicode_hex(bytes, &mut i, count)?;
                            let scalar = if cp == 0 || cp > 0x10_ffff {
                                return Err(Error::new(
                                    ErrorKind::Syntax,
                                    "invalid Unicode escape value",
                                ));
                            } else if (0xdc00..=0xdfff).contains(&cp) {
                                return Err(Error::new(
                                    ErrorKind::Syntax,
                                    "invalid Unicode surrogate pair",
                                ));
                            } else if (0xd800..=0xdbff).contains(&cp) {
                                let low = parse_low_surrogate(bytes, &mut i)?;
                                let combined = 0x1_0000 + ((cp - 0xd800) << 10) + (low - 0xdc00);
                                char::from_u32(combined).ok_or_else(|| {
                                    Error::new(ErrorKind::Syntax, "invalid Unicode surrogate pair")
                                })?
                            } else {
                                char::from_u32(cp).ok_or_else(|| {
                                    Error::new(ErrorKind::Syntax, "invalid Unicode escape value")
                                })?
                            };
                            let mut buf = [0u8; 4];
                            raw.extend_from_slice(scalar.encode_utf8(&mut buf).as_bytes());
                        }
                        _ => {
                            let ch = sql[i..].chars().next().unwrap();
                            if ch == '\0' {
                                return Err(Error::new(
                                    ErrorKind::InvalidParameter,
                                    "TEXT cannot contain a NUL byte",
                                ));
                            }
                            raw.extend_from_slice(&bytes[i..i + ch.len_utf8()]);
                            i += ch.len_utf8();
                        }
                    }
                }
                _ => {
                    let ch = sql[i..].chars().next().unwrap();
                    if ch == '\0' {
                        return Err(Error::new(
                            ErrorKind::InvalidParameter,
                            "TEXT cannot contain a NUL byte",
                        ));
                    }
                    raw.extend_from_slice(&bytes[i..i + ch.len_utf8()]);
                    i += ch.len_utf8();
                }
            }
        }
        if !closed {
            return Err(Error::new(
                ErrorKind::Syntax,
                "unterminated escape string literal",
            ));
        }
        if let Some(next_start) = quote_continuation(bytes, i) {
            i = next_start;
        } else {
            break i;
        }
    };
    let text = String::from_utf8(raw).map_err(|_| {
        Error::new(
            ErrorKind::CharacterNotInRepertoire,
            "invalid byte sequence for encoding \"UTF8\"",
        )
    })?;
    Ok((text, end))
}

fn parse_unicode_hex(bytes: &[u8], i: &mut usize, count: usize) -> Result<u32> {
    if bytes.len().saturating_sub(*i) < count {
        return Err(Error::new(
            ErrorKind::InvalidEscapeSequence,
            "invalid Unicode escape",
        ));
    }
    let mut cp = 0u32;
    for &b in &bytes[*i..*i + count] {
        let Some(d) = (b as char).to_digit(16) else {
            return Err(Error::new(
                ErrorKind::InvalidEscapeSequence,
                "invalid Unicode escape",
            ));
        };
        cp = (cp << 4) | d;
    }
    *i += count;
    Ok(cp)
}

fn parse_low_surrogate(bytes: &[u8], i: &mut usize) -> Result<u32> {
    let invalid = || Error::new(ErrorKind::Syntax, "invalid Unicode surrogate pair");
    if bytes.get(*i) != Some(&b'\\') {
        return Err(invalid());
    }
    let count = match bytes.get(*i + 1) {
        Some(b'u') => 4,
        Some(b'U') => 8,
        _ => return Err(invalid()),
    };
    let mut cursor = *i + 2;
    let low = parse_unicode_hex(bytes, &mut cursor, count).map_err(|_| invalid())?;
    if !(0xdc00..=0xdfff).contains(&low) {
        return Err(invalid());
    }
    *i = cursor;
    Ok(low)
}

fn quote_continuation(bytes: &[u8], mut j: usize) -> Option<usize> {
    let mut saw_newline = false;
    while j < bytes.len() {
        match bytes[j] {
            b' ' | b'\t' | 0x0c | 0x0b => j += 1,
            b'\n' | b'\r' => {
                saw_newline = true;
                j += 1;
            }
            b'-' if bytes.get(j + 1) == Some(&b'-') => {
                j += 2;
                while j < bytes.len() && !matches!(bytes[j], b'\n' | b'\r') {
                    j += 1;
                }
            }
            b'\'' if saw_newline => return Some(j + 1),
            _ => return None,
        }
    }
    None
}

#[cfg(test)]
mod tests;
