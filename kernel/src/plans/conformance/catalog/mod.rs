//! The case catalog, one suite per operator or expression family.

mod expressions;
mod operators;
mod predicates;

use super::Suite;
use crate::expressions::Scalar;
use crate::schema::DataType;

pub(super) static SUITES: &[Suite] = &[
    suite("op/values", operators::values),
    suite("op/project", operators::project),
    suite("op/filter", operators::filter),
    suite("op/union_all", operators::union_all),
    suite("op/semi_join", operators::semi_join),
    suite("op/aggregate", operators::aggregate),
    suite("expr/arithmetic", expressions::arithmetic),
    suite("expr/variadic", expressions::variadic),
    suite("expr/case_when", expressions::case_when),
    suite("expr/map", expressions::map),
    suite("expr/uri", expressions::uri),
    suite("expr/parse_json", expressions::parse_json),
    suite("pred/comparison", predicates::comparison),
    suite("pred/is_null", predicates::is_null),
    suite("pred/in", predicates::in_list),
    suite("pred/junction", predicates::junction),
    suite("pred/map", predicates::map),
    suite("pred/uri", predicates::uri),
];

const fn suite(
    name: &'static str,
    build: fn() -> crate::KernelResult<Vec<super::ConformanceCase>>,
) -> Suite {
    Suite { name, build }
}

fn null(data_type: impl Into<DataType>) -> Scalar {
    Scalar::Null(data_type.into())
}
