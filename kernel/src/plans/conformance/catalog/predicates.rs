//! Cases for predicates, each both projected as a three-valued BOOLEAN and applied as a filter.

use std::sync::Arc;

use super::null;
use crate::KernelResult;
use crate::expressions::{
    ArrayData, BinaryPredicateOp, Expression, MapData, Predicate, Scalar, StructData,
    UnaryPredicateOp, col, lit, null_lit,
};
use crate::plans::conformance::ConformanceCase;
use crate::plans::conformance::builders::ExprInput;
use crate::schema::{ArrayType, DataType, MapType, StructField, StructType};

const BINARY_PREDICATE: &str = "delta_kernel::expressions::BinaryPredicateOp";
const UNARY_PREDICATE: &str = "delta_kernel::expressions::UnaryPredicateOp";
const NOT: &str = "delta_kernel::expressions::Predicate::Not";
const JUNCTION: &str = "delta_kernel::expressions::JunctionPredicateOp";

pub(super) fn comparison() -> KernelResult<Vec<ConformanceCase>> {
    let long = |v: Option<i64>| v.map_or(null(DataType::LONG), Scalar::from);
    // (a, b) pairs covering less, equal, greater, and each NULL position.
    let pairs = [
        (Some(1), Some(2)),
        (Some(2), Some(2)),
        (Some(3), Some(2)),
        (None, Some(2)),
        (Some(1), None),
        (None, None),
    ];
    let input = ExprInput::new(
        StructType::try_new([
            StructField::nullable("a", DataType::LONG),
            StructField::nullable("b", DataType::LONG),
        ])?,
        pairs.iter().map(|&(a, b)| vec![long(a), long(b)]).collect(),
    )?;
    let strings = ExprInput::new(
        StructType::try_new([
            StructField::nullable("a", DataType::STRING),
            StructField::nullable("b", DataType::STRING),
        ])?,
        vec![
            vec!["x".into(), "x".into()],
            vec!["x".into(), "y".into()],
            vec!["".into(), null(DataType::STRING)],
        ],
    )?;
    let (t, f, n) = (Some(true), Some(false), None);
    let mut cases = Vec::new();
    for (id, spec, pred, expected) in [
        (
            "lt",
            BINARY_PREDICATE,
            col!("a").lt(col!("b")),
            [t, f, f, n, n, n],
        ),
        (
            "gt",
            BINARY_PREDICATE,
            col!("a").gt(col!("b")),
            [f, f, t, n, n, n],
        ),
        (
            "eq",
            BINARY_PREDICATE,
            col!("a").eq(col!("b")),
            [f, t, f, n, n, n],
        ),
        (
            "distinct",
            BINARY_PREDICATE,
            col!("a").distinct(col!("b")),
            [t, f, t, t, t, f],
        ),
        (
            "not_lt",
            NOT,
            Predicate::not(col!("a").lt(col!("b"))),
            [f, t, t, n, n, n],
        ),
        (
            "not_eq",
            NOT,
            Predicate::not(col!("a").eq(col!("b"))),
            [t, f, t, n, n, n],
        ),
        (
            "not_distinct",
            NOT,
            Predicate::not(col!("a").distinct(col!("b"))),
            [f, t, f, f, f, t],
        ),
        (
            "lt_literal",
            BINARY_PREDICATE,
            col!("a").lt(lit(2i64)),
            [t, f, f, n, t, n],
        ),
    ] {
        cases.extend(
            input
                .pred(&format!("pred/comparison/long_{id}"), spec, pred)?
                .expect(expected)?,
        );
    }
    cases.extend(
        strings
            .pred(
                "pred/comparison/string_eq",
                BINARY_PREDICATE,
                col!("a").eq(col!("b")),
            )?
            .expect([t, f, n])?,
    );
    Ok(cases)
}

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

pub(super) fn in_list() -> KernelResult<Vec<ConformanceCase>> {
    let list_type = ArrayType::new(DataType::LONG, true);
    let list = |values: &[Option<i64>]| -> KernelResult<Scalar> {
        Ok(ArrayData::try_new(
            list_type.clone(),
            values
                .iter()
                .map(|v| v.map_or(null(DataType::LONG), Scalar::from)),
        )?
        .into())
    };
    let input = ExprInput::column(
        "elements",
        list_type.clone(),
        [
            list(&[Some(1), Some(2), Some(3)])?,
            list(&[Some(1), Some(3)])?,
            list(&[None, Some(2)])?,
            list(&[None])?,
            list(&[])?,
        ],
    )?;
    let in_list = |left, right| Predicate::binary(BinaryPredicateOp::In, left, right);
    let (t, f) = (Some(true), Some(false));
    let mut cases = Vec::new();
    cases.extend(
        input
            .pred(
                "pred/in/literal_in_list_column",
                BINARY_PREDICATE,
                in_list(lit(2i64), col!("elements")),
            )?
            .expect([t, f, t, f, f])?,
    );
    cases.extend(
        input
            .pred(
                "pred/in/null_left_is_false",
                BINARY_PREDICATE,
                in_list(null_lit(DataType::LONG), col!("elements")),
            )?
            .expect([f, f, f, f, f])?,
    );
    cases.extend(
        input
            .pred(
                "pred/in/literal_in_literal_array",
                BINARY_PREDICATE,
                in_list(lit(3i64), Expression::literal(list(&[None, Some(3)])?)),
            )?
            .expect([t, t, t, t, t])?,
    );
    Ok(cases)
}

pub(super) fn junction() -> KernelResult<Vec<ConformanceCase>> {
    let flag = |v: Option<bool>| v.map_or(null(DataType::BOOLEAN), Scalar::from);
    let values = [Some(true), Some(false), None];
    let combos: Vec<_> = values
        .iter()
        .flat_map(|p| values.iter().map(move |q| (*p, *q)))
        .collect();
    let input = ExprInput::new(
        StructType::try_new([
            StructField::nullable("p", DataType::BOOLEAN),
            StructField::nullable("q", DataType::BOOLEAN),
        ])?,
        combos
            .iter()
            .map(|&(p, q)| vec![flag(p), flag(q)])
            .collect(),
    )?;
    let kleene_and = |p: Option<bool>, q: Option<bool>| match (p, q) {
        (Some(false), _) | (_, Some(false)) => Some(false),
        (Some(true), Some(true)) => Some(true),
        _ => None,
    };
    let kleene_or = |p: Option<bool>, q: Option<bool>| match (p, q) {
        (Some(true), _) | (_, Some(true)) => Some(true),
        (Some(false), Some(false)) => Some(false),
        _ => None,
    };
    let p = || Predicate::from_expr(col!("p"));
    let q = || Predicate::from_expr(col!("q"));
    let mut cases = Vec::new();
    cases.extend(
        input
            .pred(
                "pred/junction/and_truth_table",
                JUNCTION,
                Predicate::and(p(), q()),
            )?
            .expect(combos.iter().map(|&(p, q)| kleene_and(p, q)))?,
    );
    cases.extend(
        input
            .pred(
                "pred/junction/or_truth_table",
                JUNCTION,
                Predicate::or(p(), q()),
            )?
            .expect(combos.iter().map(|&(p, q)| kleene_or(p, q)))?,
    );
    cases.extend(
        input
            .pred(
                "pred/junction/three_way_and",
                JUNCTION,
                Predicate::and_from([p(), q(), Predicate::TRUE]),
            )?
            .expect(combos.iter().map(|&(p, q)| kleene_and(p, q)))?,
    );
    Ok(cases)
}

pub(super) fn map() -> KernelResult<Vec<ConformanceCase>> {
    let map_type = MapType::new(DataType::STRING, DataType::LONG, true);
    let map = |entries: &[(&str, Option<i64>)]| -> KernelResult<Scalar> {
        Ok(MapData::try_new(
            map_type.clone(),
            entries
                .iter()
                .map(|(k, v)| (*k, v.map_or(null(DataType::LONG), Scalar::from))),
        )?
        .into())
    };
    let input = ExprInput::column(
        "m",
        map_type.clone(),
        [
            map(&[("k", Some(1))])?,
            map(&[("k", None)])?,
            map(&[("x", Some(1))])?,
            null(map_type.clone()),
        ],
    )?;
    let (t, f, n) = (Some(true), Some(false), None);
    let mut cases = Vec::new();
    cases.extend(
        input
            .pred(
                "pred/map/has_key",
                BINARY_PREDICATE,
                Predicate::map_has_key(col!("m"), lit("k")),
            )?
            .expect([t, t, f, n])?,
    );
    cases.extend(
        input
            .pred(
                "pred/map/has_key_null_key_is_null",
                BINARY_PREDICATE,
                Predicate::map_has_key(col!("m"), null_lit(DataType::STRING)),
            )?
            .expect([n, n, n, n])?,
    );
    Ok(cases)
}

pub(super) fn uri() -> KernelResult<Vec<ConformanceCase>> {
    // The worked examples from `UnaryPredicateOp::HasUriScheme`.
    let input = ExprInput::column(
        "path",
        DataType::STRING,
        [
            "s3://bucket/a b.parquet".into(),
            "C:/data".into(),
            "data/a:b.parquet".into(),
            "1abc:/a".into(),
            null(DataType::STRING),
        ],
    )?;
    let has_scheme = || Predicate::unary(UnaryPredicateOp::HasUriScheme, col!("path"));
    let (t, f, n) = (Some(true), Some(false), None);
    let mut cases = Vec::new();
    cases.extend(
        input
            .pred("pred/uri/has_uri_scheme", UNARY_PREDICATE, has_scheme())?
            .expect([t, t, f, f, n])?,
    );
    cases.extend(
        input
            .pred(
                "pred/uri/not_has_uri_scheme",
                UNARY_PREDICATE,
                Predicate::not(has_scheme()),
            )?
            .expect([f, f, t, t, n])?,
    );
    Ok(cases)
}
