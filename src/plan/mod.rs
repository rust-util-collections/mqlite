//! Typed hand-offs from catalog binding to physical access planning.

use crate::{Error, Result, catalog::CatalogView, sql::ParsedStatement, types::Params};

/// The binding stage will resolve identifiers and assign SQL types here.
#[derive(Debug)]
pub(crate) struct BoundStatement;

/// Access paths and parameterized key bounds belong to this stage.
#[derive(Debug)]
pub(crate) struct PhysicalPlan;

pub(crate) fn bind(
    _statement: &ParsedStatement,
    _params: Params<'_>,
    _catalog: &CatalogView<'_>,
) -> Result<BoundStatement> {
    Err(Error::not_implemented("statement binding"))
}

pub(crate) fn plan(_statement: &BoundStatement) -> Result<PhysicalPlan> {
    Err(Error::not_implemented("physical planning"))
}

#[cfg(test)]
mod tests;
