//! Cases for predicates, each both projected as a three-valued BOOLEAN and applied as a filter.

use std::sync::Arc;

use super::null;
use crate::KernelResult;
use crate::expressions::{StructData, col};
use crate::plans::conformance::ConformanceCase;
use crate::plans::conformance::builders::ExprInput;
use crate::schema::{DataType, StructField, StructType};

const UNARY_PREDICATE: &str = "delta_kernel::expressions::UnaryPredicateOp";

pub(super) fn is_null() -> KernelResult<Vec<ConformanceCase>> {
    let inner = Arc::new(StructType::try_new([StructField::nullable(
        "x",
        DataType::LONG,
    )])?);
    let input = ExprInput::new(
        StructType::try_new([
            StructField::nullable("a", DataType::LONG),
            StructField::nullable("s", inner.as_ref().clone()),
        ])?,
        vec![
            vec![
                1i64.into(),
                StructData::try_new(Arc::clone(&inner), vec![1i64.into()])?.into(),
            ],
            vec![
                null(DataType::LONG),
                StructData::try_new(Arc::clone(&inner), vec![null(DataType::LONG)])?.into(),
            ],
            vec![null(DataType::LONG), null(inner.as_ref().clone())],
        ],
    )?;
    let nested = ExprInput::column(
        "s",
        inner.as_ref().clone(),
        [
            StructData::try_new(Arc::clone(&inner), vec![1i64.into()])?.into(),
            StructData::try_new(Arc::clone(&inner), vec![null(DataType::LONG)])?.into(),
        ],
    )?;
    let (t, f) = (Some(true), Some(false));
    Ok(input
        .pred("pred/is_null/is_null", UNARY_PREDICATE, col!("a").is_null())?
        .expect([f, t, t])?
        .into_iter()
        .chain(
            input
                .pred(
                    "pred/is_null/is_not_null",
                    UNARY_PREDICATE,
                    col!("a").is_not_null(),
                )?
                .expect([t, f, f])?,
        )
        .chain(
            input
                .pred(
                    "pred/is_null/struct_of_nulls_is_not_null",
                    UNARY_PREDICATE,
                    col!("s").is_null(),
                )?
                .expect([f, f, t])?,
        )
        .chain(
            nested
                .pred(
                    "pred/is_null/nested_field_is_null",
                    UNARY_PREDICATE,
                    col!("s.x").is_null(),
                )?
                .expect([f, t])?,
        )
        .collect())
}
