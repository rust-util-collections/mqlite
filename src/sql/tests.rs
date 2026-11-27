use super::*;
use crate::ErrorKind;

#[test]
fn a_parsed_statement_exposes_its_required_access() {
    for mode in [Mode::ReadOnly, Mode::ReadWrite] {
        assert_eq!(ParsedStatement { access: mode }.access_mode(), mode);
    }
}

#[test]
fn the_parser_reports_unavailable_instead_of_accepting_sql() {
    let error = parse("SELECT 1").unwrap_err();
    assert_eq!(error.kind(), ErrorKind::NotImplemented);
}
