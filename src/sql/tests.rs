use super::*;
use crate::{ErrorKind, ValueRef};

#[test]
fn classifies_before_writer_admission_and_checks_parameter_shape() {
    let select = parse("SELECT $1, '$9'").unwrap();
    assert!(matches!(
        select.class(),
        StatementClass::Data {
            mode: Mode::ReadOnly,
            returns_rows: true
        }
    ));
    assert!(select.check_parameters(&[ValueRef::Integer(1)]).is_ok());
    assert_eq!(
        select.check_parameters(&[]).unwrap_err().kind(),
        ErrorKind::InvalidParameter
    );
    assert!(matches!(
        parse("INSERT INTO t VALUES ($1) RETURNING id")
            .unwrap()
            .class(),
        StatementClass::Data {
            mode: Mode::ReadWrite,
            returns_rows: true
        }
    ));
    assert!(matches!(
        parse("BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY")
            .unwrap()
            .class(),
        StatementClass::Control(Control::Begin(Mode::ReadOnly))
    ));
    assert!(
        matches!(parse("ROLLBACK TO s").unwrap().class(), StatementClass::Control(Control::RollbackTo(name)) if name == "s")
    );
}

#[test]
fn rejects_unsupported_modes_and_multiple_statements() {
    assert_eq!(
        parse("BEGIN ISOLATION LEVEL READ COMMITTED")
            .unwrap_err()
            .kind(),
        ErrorKind::NotImplemented
    );
    assert_eq!(
        parse("SELECT 1; DELETE FROM t").unwrap_err().kind(),
        ErrorKind::Syntax
    );
    assert_eq!(
        parse("SELECT $0").unwrap_err().kind(),
        ErrorKind::InvalidParameter
    );
    for sql in [
        "SELECT 1 END",
        "SELECT 1 END; SELECT 2",
        "DELETE FROM t END; DROP TABLE t",
        "SELECT 1 END @@@",
        "SELECT 1 END; SELECT $1",
        "CREATE TABLE \"\" (id INTEGER PRIMARY KEY)",
        "CREATE TABLE t (\"\" INTEGER PRIMARY KEY)",
        "SELECT \"\" FROM t",
    ] {
        assert_eq!(parse(sql).unwrap_err().kind(), ErrorKind::Syntax, "{sql}");
    }
}

#[test]
fn decodes_multibyte_and_surrogate_escape_strings_and_rejects_malformed() {
    assert!(parse(r"SELECT E'\xC3\xA9', E'\uD83D\uDE00', e'\303\251'").is_ok());
    assert_eq!(
        parse(r"SELECT E'\xFF'").unwrap_err().kind(),
        ErrorKind::CharacterNotInRepertoire
    );
    assert_eq!(
        parse(r"SELECT E'\x00'").unwrap_err().kind(),
        ErrorKind::CharacterNotInRepertoire
    );
    assert_eq!(
        parse(r"SELECT E'\uD83D'").unwrap_err().kind(),
        ErrorKind::Syntax
    );
    assert_eq!(
        parse(r"SELECT E'\u12'").unwrap_err().kind(),
        ErrorKind::InvalidEscapeSequence
    );
}
