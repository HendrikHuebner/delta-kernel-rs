use std::collections::HashSet;

use rstest::rstest;

use super::*;
use crate::engine::sync::plan::SyncPlanExecutor;
use crate::plans::{Operation, PlanExecutor, PlanResult};
use crate::{KernelError, KernelResult};

/// Cases where the sync executor's Arrow evaluation deviates from the documented contract.
const SYNC_EXPECTED_FAILURES: &[&str] = &[
    // One unparseable row nulls every row of its batch (see `ParseJsonExpression`'s default
    // engine notes).
    "expr/parse_json/unparseable_row_does_not_null_other_rows",
    // A literal IN a literal array evaluates to a single row instead of one per input row.
    "pred/in/literal_in_literal_array/value",
    "pred/in/literal_in_literal_array/filter",
];

mod sync_executor {
    use super::{SYNC_EXPECTED_FAILURES, SyncPlanExecutor};

    crate::plan_conformance_tests! {
        executor: SyncPlanExecutor::default(),
        expected_failures: SYNC_EXPECTED_FAILURES,
    }
}

#[test]
fn case_ids_are_unique_and_prefixed_by_their_suite() {
    let mut seen = HashSet::new();
    for suite in suites() {
        for case in suite.cases().unwrap() {
            assert!(
                case.id.starts_with(&format!("{}/", suite.name)),
                "{} is not in suite {}",
                case.id,
                suite.name
            );
            assert!(
                seen.insert(case.id.clone()),
                "duplicate case id {}",
                case.id
            );
        }
    }
}

#[test]
fn every_case_serializes_to_proto() {
    for case in cases().unwrap() {
        let bytes = Operation::QueryPlan(case.plan).to_proto_bytes();
        assert!(!bytes.is_empty(), "{} serialized to nothing", case.id);
    }
}

#[rstest]
#[case::nan_payloads_match(Value::Double(f64::NAN), Value::Double(-f64::NAN), true)]
#[case::signed_zeros_differ(Value::Double(0.0), Value::Double(-0.0), false)]
#[case::map_entry_order_ignored(
    Value::Map(vec![(Value::Integer(1), Value::Null), (Value::Integer(2), Value::Long(2))]),
    Value::Map(vec![(Value::Integer(2), Value::Long(2)), (Value::Integer(1), Value::Null)]),
    true
)]
#[case::array_order_matters(
    Value::Array(vec![Value::Long(1), Value::Long(2)]),
    Value::Array(vec![Value::Long(2), Value::Long(1)]),
    false
)]
#[case::types_must_match(Value::Integer(1), Value::Long(1), false)]
fn value_equality(#[case] expected: Value, #[case] actual: Value, #[case] same: bool) {
    assert_eq!(Expected::from(expected).matches(&actual), same);
}

#[test]
fn one_of_and_struct_matchers() {
    let null_or_empty = Expected::one_of([Expected::NULL, Expected::Struct(vec![Expected::NULL])]);
    assert!(null_or_empty.matches(&Value::Null));
    assert!(null_or_empty.matches(&Value::Struct(vec![Value::Null])));
    assert!(!null_or_empty.matches(&Value::Struct(vec![Value::Long(1)])));
}

/// Returns a fixed outcome for every operation.
struct StubExecutor(fn() -> KernelResult<PlanResult>);

impl PlanExecutor for StubExecutor {
    fn execute_op(&self, _: Operation) -> KernelResult<PlanResult> {
        (self.0)()
    }
}

fn case(id: &str) -> ConformanceCase {
    cases()
        .unwrap()
        .into_iter()
        .find(|case| case.id == id)
        .unwrap()
}

#[test]
fn executor_errors_and_panics_fail_row_cases() {
    let failing = StubExecutor(|| Err(KernelError::generic("boom")));
    let panicking = StubExecutor(|| panic!("not implemented"));
    let case = case("op/values/emits_every_row");

    let failure = run_case(&failing, &case).unwrap_err();
    assert!(
        failure.message.contains("executor returned an error"),
        "{failure}"
    );
    assert!(
        failure.message.contains("#0 values"),
        "plan missing from: {failure}"
    );

    let failure = run_case(&panicking, &case).unwrap_err();
    assert!(
        failure
            .message
            .contains("executor panicked: not implemented"),
        "{failure}"
    );
}

#[test]
fn any_error_satisfies_error_cases() {
    let failing = StubExecutor(|| Err(KernelError::generic("boom")));
    let case = case("expr/arithmetic/long_divide_by_zero_fails");
    assert!(run_case(&failing, &case).is_ok());
}

#[test]
fn wrong_rows_are_reported_with_both_sides() {
    let mut case = case("op/values/emits_every_row");
    case.expect = Expectation::Rows {
        rows: vec![vec![Expected::NULL; 3]],
        order: RowOrder::Any,
    };
    let failure = run_case(&SyncPlanExecutor::default(), &case).unwrap_err();
    assert!(
        failure.message.contains("expected 1 row(s), got 4"),
        "{failure}"
    );
    assert!(failure.message.contains("actual: 4 row(s)"), "{failure}");
}

#[test]
fn schema_mismatch_is_reported() {
    let other_plan = StubExecutor(|| {
        let plan = case("op/values/emits_every_row").plan;
        SyncPlanExecutor::default().execute_op(Operation::QueryPlan(plan))
    });
    let failure = run_case(&other_plan, &case("op/filter/keeps_only_true_rows")).unwrap_err();
    assert!(
        failure.message.contains("result schema does not match"),
        "{failure}"
    );
}

#[test]
fn expected_failure_list_is_checked_both_ways() {
    let executor = SyncPlanExecutor::default();
    let expected_failures = ["op/values/emits_every_row", "op/values/no_such_case"];
    let report = ConformanceRun::new(&executor)
        .with_expected_failures(&expected_failures)
        .with_filter("op/values/emits_every_row")
        .run_suite("op/values");
    assert_eq!(report.unexpected_passes, ["op/values/emits_every_row"]);
    assert_eq!(report.unknown_expected_failures, ["op/values/no_such_case"]);
    assert!(!report.is_ok());
}
