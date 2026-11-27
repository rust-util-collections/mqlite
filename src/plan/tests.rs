use super::*;
use crate::expr::ExprKind;
use crate::types::SqlType;

#[test]
fn query_plan_can_outlive_catalog_borrows() {
    fn owns_inputs<T: 'static>() {}
    owns_inputs::<BoundStatement>();
    owns_inputs::<PhysicalPlan>();
    let expr = Expr::column(0, SqlType::Integer);
    assert_eq!(expr.kind, ExprKind::Column(0));
}
