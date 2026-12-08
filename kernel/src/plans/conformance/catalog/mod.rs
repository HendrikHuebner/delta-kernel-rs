//! The case catalog, one suite per operator or expression family.

mod expressions;
mod operators;
mod predicates;

use super::{ConformanceCase, Suite};
use crate::KernelResult;
use crate::expressions::Scalar;
use crate::schema::DataType;

pub(super) static SUITES: &[Suite] = &[
    suite("op/values", stub),
    suite("op/project", stub),
    suite("op/filter", stub),
    suite("op/union_all", stub),
    suite("op/semi_join", operators::semi_join),
    suite("op/aggregate", stub),
    suite("expr/arithmetic", stub),
    suite("expr/variadic", stub),
    suite("expr/case_when", stub),
    suite("expr/map", stub),
    suite("expr/uri", stub),
    suite("expr/parse_json", expressions::parse_json),
    suite("pred/comparison", stub),
    suite("pred/is_null", predicates::is_null),
    suite("pred/in", stub),
    suite("pred/junction", stub),
    suite("pred/map", stub),
    suite("pred/uri", stub),
];

const fn suite(name: &'static str, build: fn() -> KernelResult<Vec<ConformanceCase>>) -> Suite {
    Suite { name, build }
}

/// A suite whose cases are not written yet.
fn stub() -> KernelResult<Vec<ConformanceCase>> {
    Ok(Vec::new())
}

fn null(data_type: impl Into<DataType>) -> Scalar {
    Scalar::Null(data_type.into())
}
