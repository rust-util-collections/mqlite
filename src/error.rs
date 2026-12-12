//! Backend-independent errors returned through the public API.

use std::{error, fmt, io};

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ErrorKind {
    NotImplemented,
    WrongConnection,
    RollbackFailed,
    AlreadyExists,
    NotFound,
    InvalidDatabase,
    UnsupportedFormat,
    InUse,
    Closed,
    Busy,
    SerializationFailure,
    Cancelled,
    ReadOnly,
    FailedTransaction,
    RolledBack,
    CommitUnknown,
    InvalidSavepoint,
    InvalidState,
    Syntax,
    InvalidParameter,
    TypeMismatch,
    TableNotFound,
    WrongObjectType,
    ColumnNotFound,
    AmbiguousColumn,
    AmbiguousAlias,
    DuplicateObject,
    UniqueViolation,
    NotNullViolation,
    CheckViolation,
    ForeignKeyViolation,
    Dependency,
    NumericOverflow,
    DivisionByZero,
    ResourceLimit,
    Cardinality,
    Corrupt,
    Storage,
    InvalidArgument,
    /// An application-level rejection, not a database or SQL failure.
    Application,
    InvalidTextRepresentation,
    CharacterNotInRepertoire,
    InvalidEscapeSequence,
    Grouping,
    InvalidColumnReference,
}

#[derive(Debug)]
pub struct Error(Detail);

#[derive(Debug)]
enum Detail {
    Message {
        kind: ErrorKind,
        message: String,
        source: Option<Box<dyn error::Error + Send + Sync>>,
    },
    RollbackFailed(Box<(Error, Error)>),
}

impl Error {
    /// Reject a business operation inside a transaction closure.
    ///
    /// Returning this error from `Connection::with_transaction` rolls back
    /// the transaction just as returning a database error would. It cannot
    /// manufacture an engine-specific outcome such as `CommitUnknown`.
    pub fn application(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Application, message)
    }

    pub(crate) fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self(Detail::Message {
            kind,
            message: message.into(),
            source: None,
        })
    }

    pub(crate) fn caused_by(
        kind: ErrorKind,
        source: impl error::Error + Send + Sync + 'static,
    ) -> Self {
        Self(Detail::Message {
            kind,
            message: source.to_string(),
            source: Some(Box::new(source)),
        })
    }

    pub(crate) fn io(source: io::Error) -> Self {
        let kind = match source.kind() {
            io::ErrorKind::AlreadyExists => ErrorKind::AlreadyExists,
            io::ErrorKind::NotFound => ErrorKind::NotFound,
            io::ErrorKind::InvalidData => ErrorKind::InvalidDatabase,
            _ => ErrorKind::Storage,
        };
        Self::caused_by(kind, source)
    }

    pub(crate) fn not_implemented(operation: &str) -> Self {
        Self::new(
            ErrorKind::NotImplemented,
            format!("{operation} is not supported"),
        )
    }

    pub(crate) fn wrong_connection() -> Self {
        Self::new(
            ErrorKind::WrongConnection,
            "prepared statement belongs to another connection",
        )
    }

    pub(crate) fn corrupt(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Corrupt, message)
    }

    pub(crate) fn statement_budget_exceeded() -> Self {
        Self::new(ErrorKind::ResourceLimit, "statement memory budget exceeded")
    }

    pub(crate) fn check_budget(used: usize, limit: usize) -> Result<()> {
        if used > limit {
            Err(Self::statement_budget_exceeded())
        } else {
            Ok(())
        }
    }

    pub(crate) fn row_size_overflow() -> Self {
        Self::new(ErrorKind::ResourceLimit, "row memory size overflow")
    }

    /// Preserve both causes when aborting a failed transaction also fails.
    pub(crate) fn after_rollback(self, rollback: Result<()>) -> Self {
        match rollback {
            Ok(()) => self,
            Err(rollback) => Self(Detail::RollbackFailed(Box::new((self, rollback)))),
        }
    }

    pub fn kind(&self) -> ErrorKind {
        match &self.0 {
            Detail::Message { kind, .. } => *kind,
            Detail::RollbackFailed(_) => ErrorKind::RollbackFailed,
        }
    }

    /// Return the original operation error and the subsequent rollback error.
    pub fn rollback_errors(&self) -> Option<(&Self, &Self)> {
        match &self.0 {
            Detail::RollbackFailed(errors) => Some((&errors.0, &errors.1)),
            _ => None,
        }
    }

    /// A SQLSTATE code, when the error has a SQL counterpart.
    pub fn sqlstate(&self) -> Option<&'static str> {
        Some(match self.kind() {
            ErrorKind::NotImplemented => "0A000",
            ErrorKind::Busy => "55P03",
            ErrorKind::SerializationFailure => "40001",
            ErrorKind::Cancelled => "57014",
            ErrorKind::ReadOnly => "25006",
            ErrorKind::FailedTransaction => "25P02",
            ErrorKind::RolledBack => "40000",
            ErrorKind::CommitUnknown => "40003",
            ErrorKind::InvalidSavepoint => "3B001",
            ErrorKind::InvalidState => "25000",
            ErrorKind::Syntax => "42601",
            ErrorKind::InvalidParameter => "22023",
            ErrorKind::InvalidTextRepresentation => "22P02",
            ErrorKind::CharacterNotInRepertoire => "22021",
            ErrorKind::InvalidEscapeSequence => "22025",
            ErrorKind::TypeMismatch => "42804",
            ErrorKind::Grouping => "42803",
            ErrorKind::TableNotFound => "42P01",
            ErrorKind::WrongObjectType => "42809",
            ErrorKind::ColumnNotFound => "42703",
            ErrorKind::AmbiguousColumn => "42702",
            ErrorKind::AmbiguousAlias => "42P09",
            ErrorKind::InvalidColumnReference => "42P10",
            ErrorKind::DuplicateObject => "42710",
            ErrorKind::UniqueViolation => "23505",
            ErrorKind::NotNullViolation => "23502",
            ErrorKind::CheckViolation => "23514",
            ErrorKind::ForeignKeyViolation => "23503",
            ErrorKind::Dependency => "2BP01",
            ErrorKind::NumericOverflow => "22003",
            ErrorKind::DivisionByZero => "22012",
            ErrorKind::ResourceLimit => "54000",
            ErrorKind::Cardinality => "21000",
            ErrorKind::Corrupt => "XX001",
            _ => return None,
        })
    }

    pub(crate) fn requires_reopen(&self) -> bool {
        match self.kind() {
            ErrorKind::Storage | ErrorKind::Corrupt | ErrorKind::CommitUnknown => true,
            ErrorKind::RollbackFailed => {
                self.rollback_errors().is_some_and(|(operation, rollback)| {
                    operation.requires_reopen() || rollback.requires_reopen()
                })
            }
            _ => false,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Detail::Message { message, .. } => f.write_str(message),
            Detail::RollbackFailed(errors) => write!(
                f,
                "operation failed ({}), then rollback failed ({})",
                errors.0, errors.1
            ),
        }
    }
}

impl error::Error for Error {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match &self.0 {
            Detail::Message { source, .. } => source.as_deref().map(|e| e as &dyn error::Error),
            Detail::RollbackFailed(errors) => Some(&errors.1),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unsupported_operation_is_identifiable_without_parsing_its_message() {
        let err = Error::not_implemented("prepare");
        assert_eq!(err.kind(), ErrorKind::NotImplemented);
        assert_eq!(err.sqlstate(), Some("0A000"));
        assert!(err.to_string().contains("prepare"));
    }

    #[test]
    fn application_rejection_has_no_engine_failure_or_sqlstate() {
        let error = Error::application("insufficient funds");
        assert_eq!(error.kind(), ErrorKind::Application);
        assert_eq!(error.to_string(), "insufficient funds");
        assert_eq!(error.sqlstate(), None);
        assert!(!error.requires_reopen());
        let error = error.after_rollback(Err(Error::new(ErrorKind::Storage, "abort failed")));
        let (original, rollback) = error.rollback_errors().unwrap();
        assert_eq!(original.kind(), ErrorKind::Application);
        assert_eq!(rollback.kind(), ErrorKind::Storage);
        assert!(error.requires_reopen());
    }

    #[test]
    fn successful_rollback_preserves_the_original_error() {
        let err = Error::wrong_connection().after_rollback(Ok(()));
        assert_eq!(err.kind(), ErrorKind::WrongConnection);
        assert!(err.rollback_errors().is_none());
    }

    #[test]
    fn failed_rollback_exposes_both_errors() {
        let err = Error::wrong_connection().after_rollback(Err(Error::not_implemented("abort")));
        let (operation, rollback) = err.rollback_errors().unwrap();
        assert_eq!(err.kind(), ErrorKind::RollbackFailed);
        assert_eq!(operation.kind(), ErrorKind::WrongConnection);
        assert_eq!(rollback.kind(), ErrorKind::NotImplemented);
        assert_eq!(
            error::Error::source(&err).unwrap().to_string(),
            rollback.to_string()
        );
    }
}
