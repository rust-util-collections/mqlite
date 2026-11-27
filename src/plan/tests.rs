use super::*;
use crate::ErrorKind;

// Prepared plans may be retained after the catalog transaction has ended.
const _: () = {
    fn owns_inputs<T: 'static>() {}
    let _ = owns_inputs::<BoundStatement>;
    let _ = owns_inputs::<PhysicalPlan>;
};

#[test]
fn an_unimplemented_planner_cannot_publish_a_plan() {
    assert_eq!(
        plan(&BoundStatement).unwrap_err().kind(),
        ErrorKind::NotImplemented,
    );
}
