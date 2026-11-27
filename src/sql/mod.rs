//! SQL text and the parsed statement passed to transaction selection and binding.

use crate::{Error, Result, txn::Mode};

/// The parser will classify a statement before a connection takes a write slot.
#[derive(Debug)]
pub(crate) struct ParsedStatement {
    access: Mode,
}

impl ParsedStatement {
    pub(crate) fn access_mode(&self) -> Mode {
        self.access
    }
}

pub(crate) fn parse(_sql: &str) -> Result<ParsedStatement> {
    Err(Error::not_implemented("SQL parsing"))
}

#[cfg(test)]
mod tests;
