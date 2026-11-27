//! An embedded SQL database with PostgreSQL-style syntax.
//!
//! The crate currently defines the module and API skeleton. Database operations
//! return [`ErrorKind::NotImplemented`] until the corresponding milestone lands.

#![forbid(unsafe_code)]

mod catalog;
mod database;
mod error;
mod exec;
mod plan;
mod session;
mod sql;
mod storage;
mod txn;
mod types;

pub use database::Database;
pub use error::{Error, ErrorKind, Result};
pub use session::{Connection, Input, PreparedStatement, Rows, Transaction};
pub use storage::DatabaseOptions;
pub use txn::Mode;
pub use types::{OwnedRow, Params, RowRef, Value, ValueRef};
