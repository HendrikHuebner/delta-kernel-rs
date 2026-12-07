//! Concise constructors for catalog cases.

use std::sync::Arc;

use super::{ConformanceCase, Expectation, Expected, RowOrder};
use crate::expressions::{Expression, Predicate, Scalar, col};
use crate::plans::{Plan, PlanBuilder};
use crate::schema::{DataType, SchemaRef, StructField, StructType};
use crate::{KernelError, KernelResult};

/// Name of the column [`ExprInput`] prepends to every input row.
const ROW_ID: &str = "row_id";
/// Name of the evaluated column in an expression case's output.
const RESULT: &str = "result";

/// Input rows for expression and predicate cases.
///
/// Each row gets a leading `row_id` so cases can compare results as a bag: an executor may emit
/// rows in any order, and the id keeps each result attached to its input.
pub(super) struct ExprInput {
    schema: SchemaRef,
    rows: Vec<Vec<Scalar>>,
}

impl ExprInput {
    pub(super) fn new(fields: StructType, rows: Vec<Vec<Scalar>>) -> KernelResult<Self> {
        let schema = Arc::new(StructType::try_new(
            std::iter::once(StructField::not_null(ROW_ID, DataType::LONG))
                .chain(fields.fields().cloned()),
        )?);
        let rows = rows
            .into_iter()
            .zip(0i64..)
            .map(|(row, id)| std::iter::once(Scalar::from(id)).chain(row).collect())
            .collect();
        Ok(Self { schema, rows })
    }

    /// A one-column input, one row per value.
    pub(super) fn column(
        name: &str,
        data_type: impl Into<DataType>,
        values: impl IntoIterator<Item = Scalar>,
    ) -> KernelResult<Self> {
        let fields = StructType::try_new([StructField::nullable(name, data_type)])?;
        Self::new(fields, values.into_iter().map(|v| vec![v]).collect())
    }

    fn source(&self) -> KernelResult<PlanBuilder> {
        PlanBuilder::values(Arc::clone(&self.schema), self.rows.clone())
    }

    fn len(&self) -> usize {
        self.rows.len()
    }

    /// A case that projects `expr` (of `result_type`) for every input row.
    pub(super) fn expr(
        &self,
        id: &str,
        spec: &'static str,
        expr: impl Into<Expression>,
        result_type: impl Into<DataType>,
    ) -> KernelResult<ExprCase> {
        let output = Arc::new(StructType::try_new([
            StructField::not_null(ROW_ID, DataType::LONG),
            StructField::nullable(RESULT, result_type),
        ])?);
        let plan = self
            .source()?
            .project(Expression::struct_from([col!(ROW_ID), expr.into()]), output)?
            .build()?;
        Ok(ExprCase {
            id: id.to_string(),
            spec,
            plan,
            rows: self.len(),
        })
    }

    /// Two cases for `pred`: projected as a three-valued BOOLEAN (`<id>/value`), and applied as a
    /// filter, which must keep exactly the TRUE rows (`<id>/filter`).
    pub(super) fn pred(
        &self,
        id: &str,
        spec: &'static str,
        pred: Predicate,
    ) -> KernelResult<PredCase> {
        let value = self.expr(
            &format!("{id}/value"),
            spec,
            Expression::from_pred(pred.clone()),
            DataType::BOOLEAN,
        )?;
        let kept = Arc::new(StructType::try_new([StructField::not_null(
            ROW_ID,
            DataType::LONG,
        )])?);
        let filter = self
            .source()?
            .filter(pred)?
            .project(Expression::struct_from([col!(ROW_ID)]), kept)?
            .build()?;
        Ok(PredCase {
            value,
            filter: ConformanceCase {
                id: format!("{id}/filter"),
                spec,
                plan: filter,
                expect: Expectation::Error,
            },
        })
    }
}

/// An expression case awaiting its expected results.
pub(super) struct ExprCase {
    id: String,
    spec: &'static str,
    plan: Plan,
    rows: usize,
}

impl ExprCase {
    /// Expects one result per input row, in input order; `None` is NULL.
    pub(super) fn expect<T: Into<Scalar>>(
        self,
        results: impl IntoIterator<Item = Option<T>>,
    ) -> KernelResult<ConformanceCase> {
        self.expect_matching(results.into_iter().map(|result| match result {
            Some(value) => Expected::from(value.into()),
            None => Expected::NULL,
        }))
    }

    /// Like [`Self::expect`], with arbitrary matchers per row.
    pub(super) fn expect_matching(
        self,
        results: impl IntoIterator<Item = Expected>,
    ) -> KernelResult<ConformanceCase> {
        let results: Vec<_> = results.into_iter().collect();
        if results.len() != self.rows {
            return Err(KernelError::generic(format!(
                "conformance case {}: {} expected result(s) for {} input row(s)",
                self.id,
                results.len(),
                self.rows
            )));
        }
        let rows = results
            .into_iter()
            .zip(0i64..)
            .map(|(result, id)| vec![Expected::from(Scalar::from(id)), result])
            .collect();
        Ok(ConformanceCase {
            id: self.id,
            spec: self.spec,
            plan: self.plan,
            expect: Expectation::Rows {
                rows,
                order: RowOrder::Any,
            },
        })
    }

    /// Expects the executor to fail.
    pub(super) fn expect_error(self) -> ConformanceCase {
        ConformanceCase {
            id: self.id,
            spec: self.spec,
            plan: self.plan,
            expect: Expectation::Error,
        }
    }
}

/// A predicate case awaiting its expected three-valued results.
pub(super) struct PredCase {
    value: ExprCase,
    filter: ConformanceCase,
}

impl PredCase {
    /// Expects one result per input row, in input order; `None` is NULL.
    pub(super) fn expect(
        self,
        results: impl IntoIterator<Item = Option<bool>>,
    ) -> KernelResult<[ConformanceCase; 2]> {
        let results: Vec<_> = results.into_iter().collect();
        let kept = results
            .iter()
            .zip(0i64..)
            .filter(|(result, _)| **result == Some(true))
            .map(|(_, id)| vec![Expected::from(Scalar::from(id))])
            .collect();
        let value = self.value.expect(results)?;
        let filter = ConformanceCase {
            expect: Expectation::Rows {
                rows: kept,
                order: RowOrder::Any,
            },
            ..self.filter
        };
        Ok([value, filter])
    }
}

/// An operator case: `plan` must produce `rows` in any order.
pub(super) fn plan_case(
    id: &str,
    spec: &'static str,
    plan: PlanBuilder,
    rows: Vec<Vec<Scalar>>,
) -> KernelResult<ConformanceCase> {
    plan_case_matching(
        id,
        spec,
        plan,
        rows.into_iter()
            .map(|row| row.into_iter().map(Expected::from).collect())
            .collect(),
    )
}

/// Like [`plan_case`], with arbitrary matchers per cell.
pub(super) fn plan_case_matching(
    id: &str,
    spec: &'static str,
    plan: PlanBuilder,
    rows: Vec<Vec<Expected>>,
) -> KernelResult<ConformanceCase> {
    Ok(ConformanceCase {
        id: id.to_string(),
        spec,
        plan: plan.build()?,
        expect: Expectation::Rows {
            rows,
            order: RowOrder::Any,
        },
    })
}
