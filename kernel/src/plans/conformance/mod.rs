//! Conformance cases that check a [`PlanExecutor`](crate::plans::PlanExecutor) implements the plan
//! IR.
//!
//! The rustdoc of [`ir::nodes`](super::ir::nodes) and [`crate::expressions`] is the contract an
//! executor implements. This module turns that contract into executable cases: each
//! [`ConformanceCase`] is a self-contained plan whose sources are literal
//! [`Values`](super::ir::nodes::Values) rows, plus the result the contract requires. Kernel owns
//! the cases, the runner, and the assertions; an engine supplies only its executor.
//!
//! Kernel's own Arrow-based executor is not the reference. It runs the suite like any other
//! engine, and where it deviates from the contract it lists the case as an expected failure.
//!
//! # Running the suite
//!
//! From Rust, [`plan_conformance_tests!`](crate::plan_conformance_tests) generates one `#[test]`
//! per suite. For finer control use [`ConformanceRun`] or [`run_case`].
//!
//! ```ignore
//! delta_kernel::plan_conformance_tests! {
//!     executor: MyExecutor::new(),
//!     expected_failures: &["expr/parse_json/unparseable_row_does_not_null_other_rows"],
//! }
//! ```
//!
//! An executor that is still being written declares the [`Features`] it supports. Cases that need
//! more are skipped rather than failed, and the report lists which features would unlock them.
//!
//! Engines on the other side of the FFI (such as a Java executor behind the unified kernel) run
//! the same cases through the FFI plan executor, which is itself a
//! [`PlanExecutor`](crate::plans::PlanExecutor): the engine
//! receives each case's plan exactly as it would in production.
//!
//! # What a case asserts
//!
//! A case asserts only what the rustdoc names as required, and [`ConformanceCase::spec`] points at
//! that rustdoc. Behavior the rustdoc leaves open gets no case, so executors are free to differ
//! there. In particular the runner never checks:
//!
//! - Row order. Every case compares rows as a bag, unless its operator specifies an order.
//! - Error kinds or messages. [`Expectation::Error`] only requires that execution fails.
//! - Nullability enforcement. Executors may, but need not, reject NULLs in non-nullable fields (see
//!   [Nullability](crate::plans#nullability)), so the result schema is checked for field names and
//!   data types only.
//! - Batch boundaries.
//!
//! Plans Kernel never generates (for example, a comparison between FLOAT and DOUBLE) cannot appear
//! in a case: every case is built with [`PlanBuilder`](crate::PlanBuilder), which rejects them.
//! Where the contract allows several results, a case accepts each of them with
//! [`Expected::OneOf`].
//!
//! # Adding cases
//!
//! Write the contract into rustdoc first, then add cases for it to the matching suite under
//! `catalog/`. Case ids are `<suite>/<case>` and must stay stable: engines list them as expected
//! failures.

mod builders;
mod catalog;
mod features;
mod runner;
mod value;

#[cfg(test)]
mod tests;

pub use features::{Feature, Features};
pub use runner::{CONFORMANCE_FILTER_ENV, CaseFailure, ConformanceRun, Report, run_case};
pub use value::{Expected, Value};

use crate::KernelResult;
use crate::plans::Plan;

/// One executor test: a plan and the result the IR contract requires for it.
#[derive(Debug, Clone)]
pub struct ConformanceCase {
    /// Stable id, `<suite>/<case>[/<variant>]`.
    pub id: String,
    /// Rustdoc path of the contract the expectation comes from.
    pub spec: &'static str,
    /// The plan to execute. Its sources are literal rows, so it needs no files or engine state.
    pub plan: Plan,
    /// What executing `plan` must produce.
    pub expect: Expectation,
}

impl ConformanceCase {
    /// The features an executor needs to run this case.
    pub fn required_features(&self) -> Features {
        Features::required_by(&self.plan)
    }
}

/// The required outcome of a [`ConformanceCase`].
#[derive(Debug, Clone)]
pub enum Expectation {
    /// Execution succeeds and yields exactly these rows, one [`Expected`] per output column.
    Rows {
        rows: Vec<Vec<Expected>>,
        order: RowOrder,
    },
    /// Execution fails, either when the plan is submitted or while its results are read.
    Error,
}

/// Whether [`Expectation::Rows`] is order-sensitive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowOrder {
    /// Rows must appear in this order.
    Exact,
    /// Rows compare as a bag.
    Any,
}

/// A named group of cases covering one operator or expression family.
#[derive(Debug)]
pub struct Suite {
    /// Prefix of every case id in the suite, e.g. `op/filter`.
    pub name: &'static str,
    build: fn() -> KernelResult<Vec<ConformanceCase>>,
}

impl Suite {
    /// Builds the suite's cases.
    pub fn cases(&self) -> KernelResult<Vec<ConformanceCase>> {
        (self.build)()
    }
}

/// Every suite in the catalog.
pub fn suites() -> &'static [Suite] {
    catalog::SUITES
}

/// Every case in the catalog, suite by suite.
pub fn cases() -> KernelResult<Vec<ConformanceCase>> {
    let mut all = Vec::new();
    for suite in suites() {
        all.extend(suite.cases()?);
    }
    Ok(all)
}

/// Generates one `#[test]` per conformance suite, each running that suite against an executor.
///
/// - `executor`: an expression evaluated once per generated test, whose value implements
///   [`PlanExecutor`](crate::plans::PlanExecutor).
/// - `features` (optional, default [`Features::all`]): what the executor supports. Cases that need
///   anything else are skipped, and each test prints which missing features would unlock how many
///   cases (visible with `--nocapture`).
/// - `expected_failures` (optional): a `&[&str]` of case ids the executor supports but is known to
///   fail; see [`ConformanceRun`] for how the list is checked.
///
/// Each test panics with a report covering every failing case of its suite. Set
/// [`CONFORMANCE_FILTER_ENV`] to run only matching case ids. Invoke the macro once per test crate
/// or module, since the generated item names are fixed.
///
/// A new executor typically starts from [`Features::minimal`] and adds features as it implements
/// them, finishing at the default:
///
/// ```ignore
/// use delta_kernel::plans::conformance::{Feature, Features};
///
/// delta_kernel::plan_conformance_tests! {
///     executor: MyExecutor::new(),
///     features: Features::minimal().with([Feature::Filter, Feature::LessThan, Feature::IsNull]),
/// }
/// ```
#[macro_export]
macro_rules! plan_conformance_tests {
    (
        executor: $executor:expr
        $(, features: $features:expr)?
        $(, expected_failures: $failures:expr)?
        $(,)?
    ) => {
        fn __plan_conformance_run(
            executor: &dyn $crate::plans::PlanExecutor,
        ) -> $crate::plans::conformance::ConformanceRun<'_> {
            $crate::plans::conformance::ConformanceRun::new(executor)
                $(.with_features($features))?
                $(.with_expected_failures($failures))?
        }

        $crate::__plan_conformance_suite_tests! {
            [$executor]
            op_values "op/values",
            op_project "op/project",
            op_filter "op/filter",
            op_union_all "op/union_all",
            op_semi_join "op/semi_join",
            op_aggregate "op/aggregate",
            expr_arithmetic "expr/arithmetic",
            expr_variadic "expr/variadic",
            expr_case_when "expr/case_when",
            expr_map "expr/map",
            expr_uri "expr/uri",
            expr_parse_json "expr/parse_json",
            pred_comparison "pred/comparison",
            pred_is_null "pred/is_null",
            pred_in "pred/in",
            pred_junction "pred/junction",
            pred_map "pred/map",
            pred_uri "pred/uri",
        }
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __plan_conformance_suite_tests {
    ([$executor:expr] $($test:ident $suite:literal),* $(,)?) => {
        $(
            #[test]
            fn $test() {
                let executor = $executor;
                let report = __plan_conformance_run(&executor).run_suite($suite);
                println!("{}", report.summary());
                report.assert_ok();
            }
        )*

        #[test]
        fn plan_conformance_covers_every_suite() {
            let generated: &[&str] = &[$($suite),*];
            let catalog: Vec<&str> = $crate::plans::conformance::suites()
                .iter()
                .map(|suite| suite.name)
                .collect();
            assert_eq!(generated, catalog.as_slice(), "plan_conformance_tests! is out of date");
        }
    };
}
