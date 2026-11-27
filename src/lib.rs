//! An embedded SQL database with PostgreSQL-style syntax.
//!
//! Local relational queries and native snapshot transactions with durable commits.

#![forbid(unsafe_code)]

mod catalog;
mod database;
mod error;
mod exec;
mod expr;
mod logical;
mod plan;
mod session;
mod sql;
mod storage;
mod txn;
mod types;

pub use database::Database;
pub use error::{Error, ErrorKind, Result};
pub use exec::{IntegrityReport, StatementStats};
pub use logical::LogicalExportReport;
pub use session::{Completion, Connection, Input, PreparedStatement, Rows, Transaction};
pub use storage::backup::{BackupError, Publication as BackupPublication};
pub use storage::{Backend, DatabaseOptions, StorageStats};
pub use txn::{CancellationToken, DatabaseStats, DurationHistogram, Mode, WriteWait};
pub use types::{OwnedRow, Params, RowRef, Value, ValueRef};
