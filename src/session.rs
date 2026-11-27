//! SQL sessions, transaction guards, and statement execution.

use std::sync::Arc;

use crate::{
    Database, Error, Result,
    catalog::CatalogView,
    exec::{self, Cursor},
    plan::{self, PhysicalPlan},
    sql::{self, ParsedStatement},
    txn::{Mode, TxnView},
    types::{OwnedRow, Params, RowRef},
};

/// One serial stream of statements against a shared database.
pub struct Connection {
    database: Database,
    identity: ConnectionIdentity,
}

#[derive(Clone, Default)]
struct ConnectionIdentity(Arc<()>);

impl ConnectionIdentity {
    fn check_owner(&self, owner: &Self) -> Result<()> {
        if Arc::ptr_eq(&self.0, &owner.0) {
            Ok(())
        } else {
            Err(Error::wrong_connection())
        }
    }
}

/// An owned statement handle associated with its preparing connection.
pub struct PreparedStatement {
    sql: Box<str>,
    parsed: ParsedStatement,
    owner: ConnectionIdentity,
}

impl PreparedStatement {
    /// Return the original statement text.
    pub fn sql(&self) -> &str {
        &self.sql
    }
}

/// Statement input for either a one-shot or a prepared call.
#[derive(Clone, Copy)]
pub enum Input<'a> {
    Sql(&'a str),
    Prepared(&'a PreparedStatement),
}

impl<'a> From<&'a str> for Input<'a> {
    fn from(sql: &'a str) -> Self {
        Self::Sql(sql)
    }
}

impl<'a> From<&'a PreparedStatement> for Input<'a> {
    fn from(statement: &'a PreparedStatement) -> Self {
        Self::Prepared(statement)
    }
}

impl Input<'_> {
    fn with_parsed<T>(
        self,
        identity: &ConnectionIdentity,
        run: impl FnOnce(&ParsedStatement) -> Result<T>,
    ) -> Result<T> {
        match self {
            Input::Sql(sql) => run(&sql::parse(sql)?),
            Input::Prepared(stmt) => {
                identity.check_owner(&stmt.owner)?;
                run(&stmt.parsed)
            }
        }
    }
}

impl Connection {
    pub(crate) fn open(_database: Database) -> Result<Self> {
        // M0 registers a session with the database lifecycle before publishing it.
        Err(Error::not_implemented("connection registration"))
    }

    pub fn prepare(&mut self, sql: &str) -> Result<PreparedStatement> {
        let parsed = sql::parse(sql)?;
        Ok(PreparedStatement {
            sql: sql.into(),
            parsed,
            owner: self.identity.clone(),
        })
    }

    pub fn transaction(&mut self, mode: Mode) -> Result<Transaction<'_>> {
        let view = self.database.begin(mode)?;
        Ok(Transaction {
            connection: self,
            view,
        })
    }

    pub fn with_transaction<T>(
        &mut self,
        mode: Mode,
        body: impl FnOnce(&mut Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        let mut tx = self.transaction(mode)?;
        match body(&mut tx) {
            Ok(value) => {
                tx.commit()?;
                Ok(value)
            }
            Err(error) => Err(error.after_rollback(tx.rollback())),
        }
    }

    pub fn execute<'q>(&mut self, input: impl Into<Input<'q>>, args: Params<'_>) -> Result<u64> {
        input.into().with_parsed(&self.identity, |parsed| {
            let (count, view) =
                self.run_autocommit(parsed.access_mode(), |view| execute_in(parsed, args, view))?;
            view.commit()?;
            Ok(count)
        })
    }

    pub fn query<'q>(&mut self, input: impl Into<Input<'q>>, args: Params<'_>) -> Result<Rows<'_>> {
        input.into().with_parsed(&self.identity, |parsed| {
            let mode = parsed.access_mode();
            let (cursor, view) = self.run_autocommit(mode, |view| query_in(parsed, args, view))?;
            let owner = match mode {
                Mode::ReadOnly => CursorOwner::Snapshot(view),
                Mode::ReadWrite => {
                    // Auto-commit RETURNING rows are buffered by the executor.
                    view.commit()?;
                    CursorOwner::Buffered
                }
            };
            Ok(Rows { cursor, owner })
        })
    }

    // A successful writer will be committed by the caller. A successful read
    // cursor keeps its snapshot. Failed statements share the explicit abort path.
    fn run_autocommit<T>(
        &self,
        mode: Mode,
        run: impl FnOnce(&mut TxnView) -> Result<T>,
    ) -> Result<(T, TxnView)> {
        let mut view = self.database.begin(mode)?;
        match run(&mut view) {
            Ok(value) => Ok((value, view)),
            Err(error) => Err(error.after_rollback(view.rollback())),
        }
    }

    pub fn query_optional<'q>(
        &mut self,
        _input: impl Into<Input<'q>>,
        _args: Params<'_>,
    ) -> Result<Option<OwnedRow>> {
        Err(Error::not_implemented("query_optional"))
    }
}

/// An explicit transaction exclusively borrowing its connection.
pub struct Transaction<'connection> {
    connection: &'connection mut Connection,
    view: TxnView,
}

impl Transaction<'_> {
    pub fn execute<'q>(&mut self, input: impl Into<Input<'q>>, args: Params<'_>) -> Result<u64> {
        input
            .into()
            .with_parsed(&self.connection.identity, |parsed| {
                execute_in(parsed, args, &mut self.view)
            })
    }

    pub fn query<'q>(&mut self, input: impl Into<Input<'q>>, args: Params<'_>) -> Result<Rows<'_>> {
        input
            .into()
            .with_parsed(&self.connection.identity, |parsed| {
                let cursor = query_in(parsed, args, &mut self.view)?;
                Ok(Rows {
                    cursor,
                    owner: CursorOwner::Transaction(&mut self.view),
                })
            })
    }

    pub fn query_optional<'q>(
        &mut self,
        _input: impl Into<Input<'q>>,
        _args: Params<'_>,
    ) -> Result<Option<OwnedRow>> {
        Err(Error::not_implemented("query_optional"))
    }

    pub fn commit(self) -> Result<()> {
        self.view.commit()
    }

    pub fn rollback(self) -> Result<()> {
        self.view.rollback()
    }
}

fn physical_plan(
    parsed: &ParsedStatement,
    args: Params<'_>,
    view: &TxnView,
) -> Result<PhysicalPlan> {
    let catalog = CatalogView::new(view);
    let bound = plan::bind(parsed, args, &catalog)?;
    plan::plan(&bound)
}

fn execute_in(parsed: &ParsedStatement, args: Params<'_>, view: &mut TxnView) -> Result<u64> {
    let plan = physical_plan(parsed, args, view)?;
    exec::execute(&plan, args, view)
}

fn query_in(parsed: &ParsedStatement, args: Params<'_>, view: &mut TxnView) -> Result<Cursor> {
    let plan = physical_plan(parsed, args, view)?;
    exec::query(&plan, args, view)
}

/// Result rows exclusively borrowing the executor during iteration.
#[doc = include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/borrow_contracts.md"))]
pub struct Rows<'executor> {
    cursor: Cursor,
    owner: CursorOwner<'executor>,
}

enum CursorOwner<'executor> {
    Snapshot(TxnView),
    Transaction(&'executor mut TxnView),
    Buffered,
}

impl Rows<'_> {
    /// Lend the next row until this cursor is advanced again.
    #[allow(clippy::should_implement_trait)] // Iterator cannot lend an item from this borrow.
    pub fn next(&mut self) -> Result<Option<RowRef<'_>>> {
        let view = match &mut self.owner {
            CursorOwner::Snapshot(view) => Some(view),
            CursorOwner::Transaction(view) => Some(&mut **view),
            CursorOwner::Buffered => None,
        };
        self.cursor.next(view)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prepared_statement_identity_is_connection_specific() {
        let connection = ConnectionIdentity::default();
        let owner = connection.clone();
        assert!(connection.check_owner(&owner).is_ok());
        let err = ConnectionIdentity::default()
            .check_owner(&owner)
            .unwrap_err();
        assert_eq!(err.kind(), crate::ErrorKind::WrongConnection);
    }

    #[test]
    fn sql_input_borrows_the_callers_statement() {
        let text = String::from("SELECT $1");
        assert!(matches!(
            Input::from(text.as_str()),
            Input::Sql("SELECT $1")
        ));
    }
}
