//! Connection state and the public statement and transaction interfaces.

use std::{cell::RefCell, sync::Arc};

use crate::{
    Database, Error, ErrorKind, Result,
    catalog::CatalogView,
    exec::{self, Cursor, PlanHandle, StatementStats},
    plan::{self, PhysicalPlan},
    sql::{self, Control, ParsedStatement, StatementClass},
    txn::{CancellationToken, ConnectionPermit, Mode, TxnView, WriteWait},
    types::{OwnedRow, Params, RowRef, SqlType},
};

/// One serial stream of SQL statements against a shared database.
pub struct Connection {
    active: Option<TxnView>,
    database: Database,
    identity: ConnectionIdentity,
    _registration: ConnectionPermit,
    write_wait: WriteWait,
    cancellation: Option<CancellationToken>,
    last_stats: StatementStats,
    last_completion: Option<Completion>,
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

/// The completion of a successful SQL transaction-control statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Completion {
    Begin,
    Commit,
    Rollback,
    Savepoint,
    RollbackTo,
    Release,
}

/// An owned statement associated with the connection that prepared it.
pub struct PreparedStatement {
    sql: Box<str>,
    parsed: ParsedStatement,
    owner: ConnectionIdentity,
    cache: RefCell<smallvec::SmallVec<[CachedPlan; 4]>>,
}

struct CachedPlan {
    version: u64,
    types: smallvec::SmallVec<[Option<SqlType>; 8]>,
    plan: Arc<PhysicalPlan>,
}

impl PreparedStatement {
    pub fn sql(&self) -> &str {
        &self.sql
    }

    fn plan_ref(
        &self,
        txn: &mut TxnView,
        args: Params<'_>,
    ) -> Result<std::cell::Ref<'_, Arc<PhysicalPlan>>> {
        let version = txn.cacheable_catalog_version();
        if let Some(version) = version {
            let cache = self.cache.borrow();
            if let Ok(hit) = std::cell::Ref::filter_map(cache, |entries| {
                entries
                    .iter()
                    .find(|entry| {
                        entry.version == version
                            && entry.types.len() == args.len()
                            && entry
                                .types
                                .iter()
                                .copied()
                                .eq(args.iter().map(|value| value.sql_type()))
                    })
                    .map(|entry| &entry.plan)
            }) {
                return Ok(hit);
            }
            let plan = Arc::new(physical_plan(&self.parsed, args, txn)?);
            {
                let mut cache = self.cache.borrow_mut();
                cache.retain(|entry| entry.version == version);
                if cache.len() >= 4 {
                    cache.remove(0);
                }
                cache.push(CachedPlan {
                    version,
                    types: args.iter().map(|value| value.sql_type()).collect(),
                    plan,
                });
            }
            return Ok(std::cell::Ref::map(self.cache.borrow(), |entries| {
                &entries.last().unwrap().plan
            }));
        }
        Err(Error::new(ErrorKind::InvalidState, "uncacheable catalog"))
    }

    fn plan_handle(&self, txn: &mut TxnView, args: Params<'_>) -> Result<PlanHandle<'_>> {
        if txn.cacheable_catalog_version().is_some() {
            Ok(PlanHandle::Borrowed(self.plan_ref(txn, args)?))
        } else {
            Ok(PlanHandle::Owned(Arc::new(physical_plan(
                &self.parsed,
                args,
                txn,
            )?)))
        }
    }
}

/// Statement input for a one-shot or a prepared call.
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

// A one-shot parse is boxed to keep the resolved handle small; prepared
// statements stay borrowed from their caller.
enum Resolved<'a> {
    Direct(Box<ParsedStatement>),
    Prepared(&'a PreparedStatement),
}

impl<'a> Resolved<'a> {
    fn new(input: Input<'a>, identity: &ConnectionIdentity) -> Result<Self> {
        let statement = match input {
            Input::Sql(sql) => Self::Direct(Box::new(sql::parse(sql)?)),
            Input::Prepared(statement) => {
                identity.check_owner(&statement.owner)?;
                Self::Prepared(statement)
            }
        };
        Ok(statement)
    }

    fn parsed(&self) -> &ParsedStatement {
        match self {
            Self::Direct(parsed) => parsed,
            Self::Prepared(prepared) => &prepared.parsed,
        }
    }

    fn plan_handle(&self, txn: &mut TxnView, args: Params<'_>) -> Result<PlanHandle<'_>> {
        match self {
            Self::Direct(parsed) => Ok(PlanHandle::Owned(Arc::new(physical_plan(
                parsed, args, txn,
            )?))),
            Self::Prepared(prepared) => prepared.plan_handle(txn, args),
        }
    }
}

impl Connection {
    pub(crate) fn open(database: Database) -> Result<Self> {
        let registration = database.register()?;
        let write_wait = database.default_wait();
        Ok(Self {
            active: None,
            database,
            identity: ConnectionIdentity::default(),
            _registration: registration,
            write_wait,
            cancellation: None,
            last_stats: StatementStats::default(),
            last_completion: None,
        })
    }

    /// Set the admission policy for subsequent writes.
    pub fn set_write_wait(&mut self, wait: WriteWait) {
        self.write_wait = wait;
    }

    /// Set a one-way cancellation token for subsequent admission requests.
    pub fn set_write_cancellation(&mut self, cancellation: Option<CancellationToken>) {
        self.cancellation = cancellation;
    }

    /// Identifier used for this connection's reader lifetime metrics.
    pub fn id(&self) -> u64 {
        self._registration.id()
    }

    /// List the SQL tables visible in this transaction or a fresh read snapshot.
    /// Names retain their stored spelling and are ordered by UTF-8 bytes.
    pub fn table_names(&mut self) -> Result<Vec<String>> {
        self.last_completion = None;
        self.last_stats = StatementStats::default();
        if let Some(txn) = &mut self.active {
            txn.check_active()?;
            return CatalogView::new(txn)
                .table_names()
                .map_err(|error| txn.fail(error));
        }
        let mut txn = self.database.begin(
            Mode::ReadOnly,
            self.write_wait,
            self.cancellation.as_ref(),
            Some(&self._registration),
        )?;
        match CatalogView::new(&txn).table_names() {
            Ok(names) => {
                txn.commit()?;
                Ok(names)
            }
            Err(error) => {
                let error = txn.fail(error);
                Err(error.after_rollback(txn.rollback()))
            }
        }
    }

    pub fn last_statement_stats(&self) -> StatementStats {
        self.last_stats
    }

    /// In particular, SQL COMMIT on a failed transaction reports Rollback.
    pub fn last_completion(&self) -> Option<Completion> {
        self.last_completion
    }

    pub fn prepare(&mut self, sql: &str) -> Result<PreparedStatement> {
        let parsed = sql::parse(sql).map_err(|error| self.statement_error(error))?;
        Ok(PreparedStatement {
            sql: sql.into(),
            parsed,
            owner: self.identity.clone(),
            cache: RefCell::new(smallvec::SmallVec::new()),
        })
    }

    fn begin(&mut self, mode: Mode) -> Result<()> {
        if self.active.is_some() {
            return Err(Error::new(
                ErrorKind::InvalidState,
                "a transaction is already active",
            ));
        }
        self.active = Some(self.database.begin(
            mode,
            self.write_wait,
            self.cancellation.as_ref(),
            Some(&self._registration),
        )?);
        self.last_completion = Some(Completion::Begin);
        Ok(())
    }

    pub fn transaction(&mut self, mode: Mode) -> Result<Transaction<'_>> {
        self.last_completion = None;
        self.last_stats = StatementStats::default();
        self.begin(mode)?;
        Ok(Transaction { connection: self })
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
        self.execute_internal(input.into(), args, false)
    }

    fn execute_internal<'q>(
        &mut self,
        input: Input<'q>,
        args: Params<'_>,
        guarded: bool,
    ) -> Result<u64> {
        self.last_completion = None;
        self.last_stats = StatementStats::default();
        let statement = self.resolve(input, args)?;
        match statement.parsed().class() {
            StatementClass::Control(control) => {
                let control = control.clone();
                let result = self.control(control, guarded);
                // Commit/rollback remove the native transaction before returning.
                result.map_err(|error| self.statement_error(error))?;
                Ok(0)
            }
            StatementClass::Data {
                mode,
                returns_rows: false,
            } => {
                let mode = *mode;
                if let Some(txn) = &mut self.active {
                    let run = execute_in(&statement, args, mode, txn);
                    let (affected, stats) = run.map_err(|error| txn.fail(error))?;
                    self.last_stats = stats;
                    Ok(affected)
                } else {
                    let mut txn = self.database.begin(
                        mode,
                        self.write_wait,
                        self.cancellation.as_ref(),
                        Some(&self._registration),
                    )?;
                    let (affected, stats) = match execute_in(&statement, args, mode, &mut txn) {
                        Ok(result) => result,
                        Err(error) => {
                            let error = txn.fail(error);
                            return Err(error.after_rollback(txn.rollback()));
                        }
                    };
                    txn.commit()?;
                    self.last_stats = stats;
                    Ok(affected)
                }
            }
            StatementClass::Data {
                returns_rows: true, ..
            } => Err(self.statement_error(Error::new(
                ErrorKind::InvalidArgument,
                "this statement returns rows; use query instead",
            ))),
        }
    }

    pub fn query<'q>(&mut self, input: impl Into<Input<'q>>, args: Params<'_>) -> Result<Rows<'_>> {
        self.query_internal(input.into(), args, false)
    }

    fn query_internal<'q>(
        &mut self,
        input: Input<'q>,
        args: Params<'_>,
        read_only: bool,
    ) -> Result<Rows<'_>> {
        self.last_completion = None;
        self.last_stats = StatementStats::default();
        let statement = self.resolve(input, args)?;
        let mode = match statement.parsed().class() {
            StatementClass::Data {
                mode,
                returns_rows: true,
            } if !read_only || *mode == Mode::ReadOnly => *mode,
            _ => {
                return Err(self.statement_error(Error::new(
                    ErrorKind::InvalidArgument,
                    if read_only {
                        "query_optional requires a read-only query"
                    } else {
                        "this statement does not return rows"
                    },
                )));
            }
        };
        let Self {
            active,
            database,
            write_wait,
            cancellation,
            last_stats,
            _registration,
            ..
        } = self;
        match active {
            Some(txn) => {
                let cursor = match query_in(&statement, args, mode, txn) {
                    Ok(cursor) => cursor,
                    Err(error) => return Err(txn.fail(error)),
                };
                Ok(Rows {
                    cursor,
                    owner: CursorOwner::Transaction(txn),
                    last_stats,
                })
            }
            None => {
                let mut txn = database.begin(
                    mode,
                    *write_wait,
                    cancellation.as_ref(),
                    Some(_registration),
                )?;
                let cursor = match query_in(&statement, args, mode, &mut txn) {
                    Ok(cursor) => cursor,
                    Err(error) => {
                        let error = txn.fail(error);
                        return Err(error.after_rollback(txn.rollback()));
                    }
                };
                let owner = match mode {
                    Mode::ReadOnly => CursorOwner::Snapshot(txn),
                    Mode::ReadWrite => {
                        txn.commit()?;
                        CursorOwner::Detached
                    }
                };
                Ok(Rows {
                    cursor,
                    owner,
                    last_stats,
                })
            }
        }
    }

    pub fn query_optional<'q>(
        &mut self,
        input: impl Into<Input<'q>>,
        args: Params<'_>,
    ) -> Result<Option<OwnedRow>> {
        let input = input.into();
        self.last_completion = None;
        self.last_stats = StatementStats::default();
        let statement = self.resolve(input, args)?;
        let mode = match statement.parsed().class() {
            StatementClass::Data {
                mode,
                returns_rows: true,
            } if *mode == Mode::ReadOnly => *mode,
            _ => {
                return Err(self.statement_error(Error::new(
                    ErrorKind::InvalidArgument,
                    "query_optional requires a read-only query",
                )));
            }
        };
        let Self {
            active,
            database,
            write_wait,
            cancellation,
            last_stats,
            _registration,
            ..
        } = self;
        match active {
            Some(txn) => {
                if let Err(error) = validate_mode(txn, mode) {
                    return Err(txn.fail(error));
                }
                let plan = match statement.plan_handle(txn, args) {
                    Ok(plan) => plan,
                    Err(error) => return Err(txn.fail(error)),
                };
                if let Some(outcome) = exec::try_query_optional(plan.as_ref(), args, txn) {
                    return match outcome {
                        Ok((row, stats)) => {
                            *last_stats = stats;
                            Ok(row)
                        }
                        Err(error) => Err(txn.fail(error)),
                    };
                }
                let cursor = match exec::query(plan, args, txn) {
                    Ok(cursor) => cursor,
                    Err(error) => return Err(txn.fail(error)),
                };
                let mut rows = Rows {
                    cursor,
                    owner: CursorOwner::Transaction(txn),
                    last_stats,
                };
                rows.take_optional()
            }
            None => {
                let mut txn = database.begin(
                    mode,
                    *write_wait,
                    cancellation.as_ref(),
                    Some(_registration),
                )?;
                let plan = match statement.plan_handle(&mut txn, args) {
                    Ok(plan) => plan,
                    Err(error) => {
                        let error = txn.fail(error);
                        return Err(error.after_rollback(txn.rollback()));
                    }
                };
                if let Some(outcome) = exec::try_query_optional(plan.as_ref(), args, &txn) {
                    return match outcome {
                        Ok((row, stats)) => {
                            txn.commit()?;
                            *last_stats = stats;
                            Ok(row)
                        }
                        Err(error) => {
                            let error = txn.fail(error);
                            Err(error.after_rollback(txn.rollback()))
                        }
                    };
                }
                let cursor = match exec::query(plan, args, &mut txn) {
                    Ok(cursor) => cursor,
                    Err(error) => {
                        let error = txn.fail(error);
                        return Err(error.after_rollback(txn.rollback()));
                    }
                };
                let mut rows = Rows {
                    cursor,
                    owner: CursorOwner::Snapshot(txn),
                    last_stats,
                };
                rows.take_optional()
            }
        }
    }

    fn control(&mut self, control: Control, guarded: bool) -> Result<()> {
        if guarded
            && matches!(
                control,
                Control::Begin(_) | Control::Commit | Control::Rollback
            )
        {
            return Err(Error::new(
                ErrorKind::InvalidState,
                "the Rust transaction guard owns transaction termination",
            ));
        }
        match control {
            Control::Begin(mode) => self.begin(mode),
            Control::Commit => self.end(true, true),
            Control::Rollback => self.end(false, true),
            Control::Savepoint(name) => {
                self.active()?.savepoint(&name)?;
                self.last_completion = Some(Completion::Savepoint);
                Ok(())
            }
            Control::RollbackTo(name) => {
                self.active()?.rollback_to(&name)?;
                self.last_completion = Some(Completion::RollbackTo);
                Ok(())
            }
            Control::Release(name) => {
                self.active()?.release(&name)?;
                self.last_completion = Some(Completion::Release);
                Ok(())
            }
        }
    }

    fn active(&mut self) -> Result<&mut TxnView> {
        self.active
            .as_mut()
            .ok_or_else(|| Error::new(ErrorKind::InvalidState, "no active transaction"))
    }

    fn end(&mut self, commit: bool, sql: bool) -> Result<()> {
        self.last_completion = None;
        let txn = self
            .active
            .take()
            .ok_or_else(|| Error::new(ErrorKind::InvalidState, "no active transaction"))?;
        let failed = txn.is_failed();
        if commit && failed {
            txn.rollback()?;
            self.last_completion = Some(Completion::Rollback);
            if sql {
                return Ok(());
            }
            return Err(Error::new(
                ErrorKind::RolledBack,
                "failed transaction rolled back",
            ));
        }
        if commit {
            txn.commit()?;
            self.last_completion = Some(Completion::Commit);
        } else {
            txn.rollback()?;
            self.last_completion = Some(Completion::Rollback);
        }
        Ok(())
    }

    fn statement_error(&mut self, error: Error) -> Error {
        if let Some(txn) = &mut self.active {
            txn.fail(error)
        } else {
            error
        }
    }

    fn resolve<'q>(&mut self, input: Input<'q>, args: Params<'_>) -> Result<Resolved<'q>> {
        let statement =
            Resolved::new(input, &self.identity).map_err(|error| self.statement_error(error))?;
        // Once a statement has been classified, a failed transaction accepts
        // only termination or rollback to a savepoint. Check this before
        // ordinary parameter and execute/query entry validation.
        if !matches!(
            statement.parsed().class(),
            StatementClass::Control(Control::Commit | Control::Rollback | Control::RollbackTo(_))
        ) && let Some(txn) = &self.active
        {
            txn.check_active()?;
        }
        statement
            .parsed()
            .check_parameters(args)
            .map_err(|error| self.statement_error(error))?;
        Ok(statement)
    }
}

/// An explicit transaction exclusively borrowing its connection.
pub struct Transaction<'connection> {
    connection: &'connection mut Connection,
}

impl Transaction<'_> {
    /// List table names in this transaction, including its private schema changes.
    pub fn table_names(&mut self) -> Result<Vec<String>> {
        self.connection.table_names()
    }

    pub fn prepare(&mut self, sql: &str) -> Result<PreparedStatement> {
        self.connection.prepare(sql)
    }

    pub fn execute<'q>(&mut self, input: impl Into<Input<'q>>, args: Params<'_>) -> Result<u64> {
        self.connection.execute_internal(input.into(), args, true)
    }

    pub fn query<'q>(&mut self, input: impl Into<Input<'q>>, args: Params<'_>) -> Result<Rows<'_>> {
        self.connection.query(input, args)
    }

    pub fn query_optional<'q>(
        &mut self,
        input: impl Into<Input<'q>>,
        args: Params<'_>,
    ) -> Result<Option<OwnedRow>> {
        self.connection.query_optional(input, args)
    }

    pub fn last_statement_stats(&self) -> StatementStats {
        self.connection.last_statement_stats()
    }

    pub fn commit(self) -> Result<()> {
        self.connection.end(true, false)
    }
    pub fn rollback(self) -> Result<()> {
        self.connection.end(false, false)
    }
}

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        if let Some(txn) = self.connection.active.take() {
            drop(txn);
        }
    }
}

fn physical_plan(
    parsed: &ParsedStatement,
    args: Params<'_>,
    view: &TxnView,
) -> Result<PhysicalPlan> {
    let catalog = CatalogView::new(view);
    plan::plan(plan::bind(parsed, args, &catalog)?)
}

fn validate_mode(txn: &TxnView, mode: Mode) -> Result<()> {
    txn.check_active()?;
    if mode == Mode::ReadWrite {
        txn.check_write()?;
    }
    Ok(())
}

fn execute_in(
    statement: &Resolved<'_>,
    args: Params<'_>,
    mode: Mode,
    view: &mut TxnView,
) -> Result<(u64, StatementStats)> {
    validate_mode(view, mode)?;
    let plan = statement.plan_handle(view, args)?;
    exec::execute(plan.as_ref(), args, view)
}

fn query_in(
    statement: &Resolved<'_>,
    args: Params<'_>,
    mode: Mode,
    view: &mut TxnView,
) -> Result<Cursor> {
    validate_mode(view, mode)?;
    let plan = statement.plan_handle(view, args)?;
    exec::query(plan, args, view)
}

/// Result rows exclusively borrowing the executor during iteration.
#[doc = include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/borrow_contracts.md"))]
pub struct Rows<'executor> {
    // Drop an owned native range before the enclosing read transaction.
    cursor: Cursor,
    owner: CursorOwner<'executor>,
    last_stats: &'executor mut StatementStats,
}

// Keep the autocommit snapshot inline to avoid another allocation per read.
enum CursorOwner<'executor> {
    Snapshot(TxnView),
    Transaction(&'executor mut TxnView),
    Detached,
}

impl Rows<'_> {
    /// Lend the current row until the cursor advances or is dropped.
    pub fn next_row(&mut self) -> Result<Option<RowRef<'_>>> {
        let Self { cursor, owner, .. } = self;
        let view = match owner {
            CursorOwner::Snapshot(view) => Some(&*view),
            CursorOwner::Transaction(view) => Some(&**view),
            CursorOwner::Detached => None,
        };
        match cursor.next(view) {
            Ok(Some(row)) => Ok(Some(row)),
            Ok(None) => {
                release_owner(owner)?;
                Ok(None)
            }
            Err(error) => Err(fail_owner(owner, error)),
        }
    }

    fn take_optional(&mut self) -> Result<Option<OwnedRow>> {
        let Self { cursor, owner, .. } = self;
        let view = match owner {
            CursorOwner::Snapshot(view) => Some(&*view),
            CursorOwner::Transaction(view) => Some(&**view),
            CursorOwner::Detached => None,
        };
        match cursor.take_optional(view) {
            Ok(row) => {
                release_owner(owner)?;
                Ok(row)
            }
            Err(error) => Err(fail_owner(owner, error)),
        }
    }

    pub fn stats(&self) -> StatementStats {
        self.cursor.stats()
    }

    pub fn close(mut self) -> Result<()> {
        self.cursor.finish();
        release_owner(&mut self.owner)
    }
}

fn release_owner(owner: &mut CursorOwner<'_>) -> Result<()> {
    if matches!(owner, CursorOwner::Snapshot(_)) {
        let CursorOwner::Snapshot(txn) = std::mem::replace(owner, CursorOwner::Detached) else {
            unreachable!()
        };
        txn.commit()?;
    }
    Ok(())
}

fn fail_owner(owner: &mut CursorOwner<'_>, error: Error) -> Error {
    match owner {
        CursorOwner::Transaction(txn) => txn.fail(error),
        CursorOwner::Snapshot(_) => {
            let CursorOwner::Snapshot(mut txn) = std::mem::replace(owner, CursorOwner::Detached)
            else {
                unreachable!()
            };
            let error = txn.fail(error);
            error.after_rollback(txn.rollback())
        }
        CursorOwner::Detached => error,
    }
}

impl Drop for Rows<'_> {
    fn drop(&mut self) {
        *self.last_stats = self.cursor.stats();
        self.cursor.finish();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partially_replayed_savepoint_never_commits_after_a_storage_failure() -> Result<()> {
        use crate::{DatabaseOptions, ValueRef};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let options = DatabaseOptions::default();
        let db = Database::create_new(&path, options.clone())?;
        let mut connection = db.connect()?;
        connection.execute(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, token TEXT UNIQUE)",
            &[],
        )?;
        connection.execute("INSERT INTO t VALUES(1,'original')", &[])?;
        connection.execute("BEGIN", &[])?;
        connection.execute("SAVEPOINT s", &[])?;
        connection.execute("UPDATE t SET token='temporary' WHERE id=1", &[])?;
        connection.execute("INSERT INTO t VALUES(2,'other')", &[])?;
        connection.execute("CREATE TABLE ephemeral(id INTEGER PRIMARY KEY)", &[])?;
        connection
            .active
            .as_mut()
            .unwrap()
            .inject_undo_replay_failure_after(2);
        let error = connection.execute("ROLLBACK TO s", &[]).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Storage);
        assert_eq!(
            connection
                .execute("INSERT INTO t VALUES(3,'blocked')", &[])
                .unwrap_err()
                .kind(),
            ErrorKind::FailedTransaction
        );
        connection.execute("COMMIT", &[])?;
        assert_eq!(connection.last_completion(), Some(Completion::Rollback));
        assert_eq!(
            connection
                .execute("INSERT INTO t VALUES(3,'blocked')", &[])
                .unwrap_err()
                .kind(),
            ErrorKind::Storage
        );
        drop(connection);
        db.close()?;

        let db = Database::open(&path, options)?;
        let mut connection = db.connect()?;
        let row = connection
            .query_optional("SELECT token FROM t WHERE id=1", &[])?
            .unwrap();
        assert_eq!(row.get(0), Some(ValueRef::Text("original")));
        assert!(
            connection
                .query_optional("SELECT id FROM t WHERE token='original'", &[])?
                .is_some()
        );
        assert!(
            connection
                .query_optional("SELECT id FROM t WHERE token='temporary'", &[])?
                .is_none()
        );
        assert!(
            connection
                .query_optional("SELECT id FROM t WHERE id=2", &[])?
                .is_none()
        );
        assert_eq!(
            connection
                .query_optional("SELECT id FROM ephemeral", &[])
                .unwrap_err()
                .kind(),
            ErrorKind::TableNotFound
        );
        assert_eq!(db.check_integrity()?.rows, 1);
        drop(connection);
        db.close()?;
        Ok(())
    }

    #[test]
    fn point_query_checks_unselected_fields_before_lending_a_cursor() -> Result<()> {
        use crate::Value;
        use crate::storage::{PhysicalTable, codec};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let db = Database::create_new(&path, Default::default())?;
        let mut connection = db.connect()?;
        connection.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, note TEXT)", &[])?;
        connection.execute("INSERT INTO t VALUES (1, 'note')", &[])?;
        connection.execute("BEGIN", &[])?;
        let writer = connection.active.as_mut().unwrap();
        let table = CatalogView::new(writer).table("t")?;
        let mut key = table.id.to_be_bytes().to_vec();
        codec::push_col_key(&mut key, &Value::Integer(1), false);
        let mut row = writer.get(PhysicalTable::Rows, &key)?.unwrap();
        row.pop();
        writer.put(PhysicalTable::Rows, &key, &row)?;
        connection.execute("COMMIT", &[])?;
        let mut reader = connection.transaction(Mode::ReadOnly)?;
        let result = reader.query("SELECT id FROM t WHERE id = 1", &[]).err();
        assert_eq!(result.map(|error| error.kind()), Some(ErrorKind::Corrupt));
        assert_eq!(reader.commit().unwrap_err().kind(), ErrorKind::RolledBack);
        Ok(())
    }

    #[test]
    fn prepared_statement_identity_is_connection_specific() {
        let connection = ConnectionIdentity::default();
        let owner = connection.clone();
        assert!(connection.check_owner(&owner).is_ok());
        let err = ConnectionIdentity::default()
            .check_owner(&owner)
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::WrongConnection);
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
