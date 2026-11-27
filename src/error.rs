//! Backend-independent errors returned through the public API.

use std::{error, fmt};

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ErrorKind {
    NotImplemented,
    WrongConnection,
    RollbackFailed,
}

#[derive(Debug)]
pub struct Error(Detail);

#[derive(Debug)]
enum Detail {
    NotImplemented(&'static str),
    WrongConnection,
    RollbackFailed(Box<(Error, Error)>),
}

impl Error {
    pub(crate) fn not_implemented(operation: &'static str) -> Self {
        Self(Detail::NotImplemented(operation))
    }

    pub(crate) fn wrong_connection() -> Self {
        Self(Detail::WrongConnection)
    }

    /// Keep the operation error when aborting its transaction.
    pub(crate) fn after_rollback(self, rollback: Result<()>) -> Self {
        match rollback {
            Ok(()) => self,
            Err(rollback) => Self(Detail::RollbackFailed(Box::new((self, rollback)))),
        }
    }

    pub fn kind(&self) -> ErrorKind {
        match self.0 {
            Detail::NotImplemented(_) => ErrorKind::NotImplemented,
            Detail::WrongConnection => ErrorKind::WrongConnection,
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
        match self.0 {
            Detail::NotImplemented(_) => Some("0A000"),
            Detail::WrongConnection | Detail::RollbackFailed(_) => None,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Detail::NotImplemented(operation) => write!(f, "{operation} is not implemented"),
            Detail::WrongConnection => {
                f.write_str("prepared statement belongs to another connection")
            }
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
        let (_, rollback) = self.rollback_errors()?;
        Some(rollback)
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
