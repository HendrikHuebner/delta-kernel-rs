//! Runs conformance cases against a [`PlanExecutor`] and reports the outcome.

use std::collections::{BTreeMap, HashSet};
use std::fmt::{self, Write as _};
use std::panic::{AssertUnwindSafe, catch_unwind};

use super::value::decode_cell;
use super::{ConformanceCase, Expectation, Expected, Feature, Features, RowOrder, Value, cases};
use crate::arrow::datatypes::Schema as ArrowSchema;
use crate::engine::arrow_conversion::TryFromArrow as _;
use crate::engine::arrow_data::ArrowEngineData;
use crate::plans::ir::nodes::Operator;
use crate::plans::{Operation, Plan, PlanExecutor};
use crate::schema::{DataType, StructType};
use crate::{KernelError, KernelResult};

/// Environment variable that narrows a [`ConformanceRun`] to case ids containing its value.
pub const CONFORMANCE_FILTER_ENV: &str = "KERNEL_PLAN_CONFORMANCE_FILTER";

/// Why a case failed, rendered for a human reading a test log.
#[derive(Debug, Clone)]
pub struct CaseFailure {
    /// The failing case's id.
    pub case_id: String,
    /// Multi-line description: spec anchor, plan, expected and actual rows, and the mismatch.
    pub message: String,
}

impl fmt::Display for CaseFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.message)
    }
}

/// Executes `case` on `executor` and checks the result against the case's expectation.
///
/// A panic inside the executor counts as a failure rather than unwinding into the caller, so one
/// broken operator does not hide the rest of a suite.
pub fn run_case(executor: &dyn PlanExecutor, case: &ConformanceCase) -> Result<(), CaseFailure> {
    let outcome = catch_unwind(AssertUnwindSafe(|| execute(executor, case.plan.clone())))
        .unwrap_or_else(|panic| {
            let message = panic
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| panic.downcast_ref::<&str>().copied())
                .unwrap_or("<non-string panic payload>");
            Err(Outcome::Panicked(message.to_string()))
        });
    let problem = match (&case.expect, outcome) {
        (Expectation::Error, Err(Outcome::Failed(_))) => return Ok(()),
        (Expectation::Error, Ok(rows)) => {
            format!(
                "expected the executor to fail, but it returned {} row(s)",
                rows.len()
            ) + &render_rows("actual", rows.iter())
        }
        (Expectation::Rows { rows, order }, Ok(actual)) => {
            match compare_rows(rows, &actual, *order) {
                Ok(()) => return Ok(()),
                Err(problem) => format!(
                    "{problem}{}{}",
                    render_expected(rows, *order),
                    render_rows("actual", actual.iter())
                ),
            }
        }
        (_, Err(Outcome::Failed(error))) => format!("executor returned an error: {error}"),
        (_, Err(Outcome::ResultInvalid(error))) => format!("result is invalid: {error}"),
        (_, Err(Outcome::Panicked(message))) => format!("executor panicked: {message}"),
    };
    Err(CaseFailure {
        case_id: case.id.clone(),
        message: format!(
            "case {}\nspec: {}\n{}\n{problem}",
            case.id,
            case.spec,
            render_plan(&case.plan)
        ),
    })
}

/// A configured run of the conformance catalog against one executor.
///
/// Two settings let an executor adopt the catalog step by step:
///
/// - `features` declares what the executor supports. A case whose plan needs anything else is
///   skipped and counted under the missing features, so the report doubles as a to-do list.
/// - `expected_failures` lists case ids the executor is known to fail despite supporting their
///   features. The run checks the list in both directions: a listed case that passes, or a listed
///   id that names no case, fails the run, so the list never goes stale.
pub struct ConformanceRun<'a> {
    executor: &'a dyn PlanExecutor,
    features: Features,
    expected_failures: HashSet<&'a str>,
    filter: Option<String>,
}

impl<'a> ConformanceRun<'a> {
    /// A run over `executor` with no expected failures. Picks up a case-id filter from
    /// [`CONFORMANCE_FILTER_ENV`] when set.
    pub fn new(executor: &'a dyn PlanExecutor) -> Self {
        Self {
            executor,
            features: Features::all(),
            expected_failures: HashSet::new(),
            filter: std::env::var(CONFORMANCE_FILTER_ENV)
                .ok()
                .filter(|f| !f.is_empty()),
        }
    }

    /// Runs only cases whose plans need nothing beyond `features`; skips the rest.
    pub fn with_features(mut self, features: Features) -> Self {
        self.features = features;
        self
    }

    /// Marks `case_ids` as known failures of this executor.
    pub fn with_expected_failures(mut self, case_ids: &'a [&'a str]) -> Self {
        self.expected_failures.extend(case_ids.iter().copied());
        self
    }

    /// Runs only cases whose id contains `filter`.
    pub fn with_filter(mut self, filter: impl Into<String>) -> Self {
        self.filter = Some(filter.into());
        self
    }

    /// Runs every case of the suite named `suite` (see [`super::suites`]).
    pub fn run_suite(&self, suite: &str) -> Report {
        let prefix = format!("{suite}/");
        self.run_matching(|id| id.starts_with(&prefix))
    }

    /// Runs the whole catalog.
    pub fn run_all(&self) -> Report {
        self.run_matching(|_| true)
    }

    fn run_matching(&self, selected: impl Fn(&str) -> bool) -> Report {
        let mut report = Report::default();
        let catalog = match cases() {
            Ok(catalog) => catalog,
            Err(error) => {
                report.catalog_error = Some(error.to_string());
                return report;
            }
        };
        let known: HashSet<&str> = catalog.iter().map(|case| case.id.as_str()).collect();
        report.unknown_expected_failures = self
            .expected_failures
            .iter()
            .filter(|id| !known.contains(**id))
            .map(|id| id.to_string())
            .collect();
        report.unknown_expected_failures.sort();
        let filter = self.filter.as_deref().unwrap_or_default();
        for case in catalog
            .iter()
            .filter(|case| selected(&case.id) && case.id.contains(filter))
        {
            let missing = self.features.missing_from(&case.required_features());
            if !missing.is_empty() {
                report.skipped.push((case.id.clone(), missing));
                continue;
            }
            let expected_to_fail = self.expected_failures.contains(case.id.as_str());
            match (run_case(self.executor, case), expected_to_fail) {
                (Ok(()), false) => report.passed.push(case.id.clone()),
                (Ok(()), true) => report.unexpected_passes.push(case.id.clone()),
                (Err(failure), false) => report.failures.push(failure),
                (Err(failure), true) => report.expected_failures.push(failure),
            }
        }
        report
    }
}

/// The outcome of a [`ConformanceRun`].
#[derive(Debug, Default)]
pub struct Report {
    /// Cases that passed.
    pub passed: Vec<String>,
    /// Cases that failed and were not expected to.
    pub failures: Vec<CaseFailure>,
    /// Cases that failed as expected.
    pub expected_failures: Vec<CaseFailure>,
    /// Cases skipped because they need features the executor does not declare, with the missing
    /// features.
    pub skipped: Vec<(String, Vec<Feature>)>,
    /// Cases listed as expected failures that passed.
    pub unexpected_passes: Vec<String>,
    /// Expected-failure ids that name no case in the catalog.
    pub unknown_expected_failures: Vec<String>,
    /// Set when the catalog itself could not be built.
    pub catalog_error: Option<String>,
}

impl Report {
    /// Whether the run found nothing to fix.
    pub fn is_ok(&self) -> bool {
        self.failures.is_empty()
            && self.unexpected_passes.is_empty()
            && self.unknown_expected_failures.is_empty()
            && self.catalog_error.is_none()
    }

    /// One line of counts, then how many skipped cases each missing feature would unlock.
    pub fn summary(&self) -> String {
        let mut out = format!(
            "plan conformance: {} passed, {} failed, {} expected failure(s), {} unexpected \
             pass(es), {} skipped",
            self.passed.len(),
            self.failures.len(),
            self.expected_failures.len(),
            self.unexpected_passes.len(),
            self.skipped.len(),
        );
        let mut unlocks: BTreeMap<Feature, usize> = BTreeMap::new();
        for (_, missing) in &self.skipped {
            for feature in missing {
                *unlocks.entry(*feature).or_default() += 1;
            }
        }
        if !unlocks.is_empty() {
            let mut unlocks: Vec<_> = unlocks.into_iter().collect();
            unlocks.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
            let unlocks: Vec<_> = unlocks.iter().map(|(f, n)| format!("{f} ({n})")).collect();
            let _ = write!(out, "\nskipped cases need: {}", unlocks.join(", "));
        }
        out
    }

    /// Panics with the full report unless [`Self::is_ok`]. Intended as the last line of a test.
    #[track_caller]
    #[allow(clippy::panic, reason = "a test assertion for engines' test suites")]
    pub fn assert_ok(&self) {
        if !self.is_ok() {
            panic!("{self}");
        }
    }
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "{}", self.summary())?;
        if let Some(error) = &self.catalog_error {
            writeln!(f, "\ncatalog could not be built: {error}")?;
        }
        for failure in &self.failures {
            writeln!(f, "\n=== FAILED ===\n{failure}")?;
        }
        for id in &self.unexpected_passes {
            writeln!(
                f,
                "\n=== UNEXPECTED PASS: {id} (remove it from expected failures)"
            )?;
        }
        for id in &self.unknown_expected_failures {
            writeln!(f, "\n=== UNKNOWN EXPECTED FAILURE: {id} (no such case)")?;
        }
        Ok(())
    }
}

enum Outcome {
    /// The executor reported an error, as an executor may for a case expecting one.
    Failed(KernelError),
    /// The executor returned data the runner cannot accept, e.g. a result schema mismatch.
    ResultInvalid(String),
    Panicked(String),
}

fn execute(executor: &dyn PlanExecutor, plan: Plan) -> Result<Vec<Vec<Value>>, Outcome> {
    let declared = plan.schema.clone();
    let batches = executor
        .execute_op(Operation::QueryPlan(plan))
        .and_then(|result| result.into_data())
        .map_err(Outcome::Failed)?;
    let mut rows = Vec::new();
    for batch in batches {
        let batch = batch.map_err(Outcome::Failed)?;
        let batch = ArrowEngineData::try_from_engine_data(batch)
            .map_err(|e| Outcome::ResultInvalid(e.to_string()))?;
        let batch = batch.record_batch();
        check_schema(&declared, &batch.schema()).map_err(Outcome::ResultInvalid)?;
        for row in 0..batch.num_rows() {
            let decoded = batch
                .columns()
                .iter()
                .map(|column| decode_cell(column.as_ref(), row))
                .collect::<KernelResult<_>>()
                .map_err(|e| Outcome::ResultInvalid(e.to_string()))?;
            rows.push(decoded);
        }
    }
    Ok(rows)
}

/// Checks that `actual` has the declared field names and data types. Nullability and metadata are
/// not compared: the plan contract makes nullability enforcement best-effort.
fn check_schema(declared: &StructType, actual: &ArrowSchema) -> Result<(), String> {
    let actual = StructType::try_from_arrow(actual)
        .map_err(|e| format!("result schema has no kernel equivalent: {e}"))?;
    if same_shape(&declared.clone().into(), &actual.clone().into()) {
        Ok(())
    } else {
        Err(format!(
            "result schema does not match the plan's output schema (names and types)\n  \
             declared: {}\n  actual:   {}",
            render_schema(declared),
            render_schema(&actual)
        ))
    }
}

fn same_shape(declared: &DataType, actual: &DataType) -> bool {
    match (declared, actual) {
        (DataType::Struct(a), DataType::Struct(b)) => {
            a.num_fields() == b.num_fields()
                && a.fields()
                    .zip(b.fields())
                    .all(|(a, b)| a.name() == b.name() && same_shape(a.data_type(), b.data_type()))
        }
        (DataType::Array(a), DataType::Array(b)) => same_shape(a.element_type(), b.element_type()),
        (DataType::Map(a), DataType::Map(b)) => {
            same_shape(a.key_type(), b.key_type()) && same_shape(a.value_type(), b.value_type())
        }
        _ => declared == actual,
    }
}

fn compare_rows(
    expected: &[Vec<Expected>],
    actual: &[Vec<Value>],
    order: RowOrder,
) -> Result<(), String> {
    if expected.len() != actual.len() {
        return Err(format!(
            "expected {} row(s), got {}",
            expected.len(),
            actual.len()
        ));
    }
    match order {
        RowOrder::Exact => match expected
            .iter()
            .zip(actual)
            .position(|(e, a)| !row_matches(e, a))
        {
            None => Ok(()),
            Some(i) => Err(format!("row {i} differs")),
        },
        RowOrder::Any => {
            let mut used = vec![false; actual.len()];
            if assign(expected, actual, &mut used) {
                Ok(())
            } else {
                Err("rows differ (compared as a bag; order ignored)".to_string())
            }
        }
    }
}

/// Backtracking bag match, needed because `OneOf` rows can match more than one actual row.
fn assign(expected: &[Vec<Expected>], actual: &[Vec<Value>], used: &mut [bool]) -> bool {
    let Some((first, rest)) = expected.split_first() else {
        return true;
    };
    for i in 0..actual.len() {
        if !used[i] && row_matches(first, &actual[i]) {
            used[i] = true;
            if assign(rest, actual, used) {
                return true;
            }
            used[i] = false;
        }
    }
    false
}

fn row_matches(expected: &[Expected], actual: &[Value]) -> bool {
    expected.len() == actual.len() && expected.iter().zip(actual).all(|(e, a)| e.matches(a))
}

fn render_expected(rows: &[Vec<Expected>], order: RowOrder) -> String {
    let label = match order {
        RowOrder::Exact => "expected (in order)",
        RowOrder::Any => "expected (any order)",
    };
    render_rows(label, rows.iter())
}

fn render_rows<'r, T: fmt::Display + 'r>(
    label: &str,
    rows: impl ExactSizeIterator<Item = &'r Vec<T>>,
) -> String {
    let mut out = format!("\n{label}: {} row(s)", rows.len());
    for row in rows {
        let cells: Vec<String> = row.iter().map(ToString::to_string).collect();
        let _ = write!(out, "\n  [{}]", cells.join(", "));
    }
    out
}

/// One line per node, with the operator's payload in compact form.
pub(super) fn render_plan(plan: &Plan) -> String {
    let mut out = String::from("plan:");
    for (i, node) in plan.nodes.iter().enumerate() {
        let inputs = node
            .inputs
            .iter()
            .map(|i| format!("#{i}"))
            .collect::<Vec<_>>();
        let detail = match &node.op {
            Operator::Values(values) => {
                let mut detail = render_schema(&values.schema);
                for row in &values.rows {
                    let cells: Vec<String> = row.iter().map(ToString::to_string).collect();
                    let _ = write!(detail, "\n      [{}]", cells.join(", "));
                }
                detail
            }
            Operator::Project(project) => {
                format!("{} AS {}", project.expr, render_schema(&project.schema))
            }
            Operator::Filter(filter) => filter.predicate.to_string(),
            Operator::SemiJoin(join) => format!(
                "{} on {:?}",
                if join.inverted { "anti" } else { "semi" },
                join.keys
                    .iter()
                    .map(|key| format!("{} = {}", key.probe(), key.build()))
                    .collect::<Vec<_>>()
            ),
            Operator::Aggregate(agg) => format!("group by {:?}: {:?}", agg.group_by, agg.aggs),
            other => format!("{other:?}"),
        };
        let _ = write!(out, "\n  #{i} {}({}) {detail}", node.op, inputs.join(", "));
    }
    out
}

fn render_schema(schema: &StructType) -> String {
    DataType::from(schema.clone()).to_string()
}
