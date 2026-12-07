//! Cases for value expressions, each evaluated by a Project over literal rows.

use std::sync::Arc;

use super::null;
use crate::KernelResult;
use crate::expressions::{
    ArrayData, BinaryExpressionOp, Expression, MapData, Predicate, Scalar, UnaryExpressionOp, col,
    lit, null_lit,
};
use crate::plans::conformance::builders::ExprInput;
use crate::plans::conformance::{ConformanceCase, Expected};
use crate::schema::{ArrayType, DataType, MapType, StructField, StructType};

const BINARY_EXPRESSION: &str = "delta_kernel::expressions::BinaryExpressionOp";
const VARIADIC: &str = "delta_kernel::expressions::VariadicExpressionOp";
const CASE_WHEN: &str = "delta_kernel::expressions::CaseWhenExpression";
const UNARY_EXPRESSION: &str = "delta_kernel::expressions::UnaryExpressionOp";
const PARSE_JSON: &str = "delta_kernel::expressions::ParseJsonExpression";

pub(super) fn arithmetic() -> KernelResult<Vec<ConformanceCase>> {
    let longs = |pairs: &[(i64, i64)]| {
        ExprInput::new(
            StructType::try_new([
                StructField::nullable("a", DataType::LONG),
                StructField::nullable("b", DataType::LONG),
            ])?,
            pairs
                .iter()
                .map(|&(a, b)| vec![a.into(), b.into()])
                .collect(),
        )
    };
    let ints = ExprInput::new(
        StructType::try_new([
            StructField::nullable("a", DataType::INTEGER),
            StructField::nullable("b", DataType::INTEGER),
        ])?,
        vec![
            vec![7i32.into(), 2i32.into()],
            vec![(-7i32).into(), 2i32.into()],
        ],
    )?;
    let doubles = ExprInput::new(
        StructType::try_new([
            StructField::nullable("a", DataType::DOUBLE),
            StructField::nullable("b", DataType::DOUBLE),
        ])?,
        vec![
            vec![1.0f64.into(), 0.0f64.into()],
            vec![(-1.0f64).into(), 0.0f64.into()],
            vec![0.0f64.into(), 0.0f64.into()],
            vec![7.0f64.into(), 2.0f64.into()],
        ],
    )?;
    let binary = |op| Expression::binary(op, col!("a"), col!("b"));
    let basic = longs(&[(2, 3), (-4, 10), (0, 0)])?;

    Ok(vec![
        basic
            .expr(
                "expr/arithmetic/plus",
                BINARY_EXPRESSION,
                binary(BinaryExpressionOp::Plus),
                DataType::LONG,
            )?
            .expect([Some(5i64), Some(6), Some(0)])?,
        basic
            .expr(
                "expr/arithmetic/minus",
                BINARY_EXPRESSION,
                binary(BinaryExpressionOp::Minus),
                DataType::LONG,
            )?
            .expect([Some(-1i64), Some(-14), Some(0)])?,
        basic
            .expr(
                "expr/arithmetic/multiply",
                BINARY_EXPRESSION,
                binary(BinaryExpressionOp::Multiply),
                DataType::LONG,
            )?
            .expect([Some(6i64), Some(-40), Some(0)])?,
        longs(&[(7, 2), (-7, 2), (7, -2), (-7, -2)])?
            .expr(
                "expr/arithmetic/long_divide_truncates_toward_zero",
                BINARY_EXPRESSION,
                binary(BinaryExpressionOp::Divide),
                DataType::LONG,
            )?
            .expect([Some(3i64), Some(-3), Some(-3), Some(3)])?,
        ints.expr(
            "expr/arithmetic/integer_divide_truncates_toward_zero",
            BINARY_EXPRESSION,
            binary(BinaryExpressionOp::Divide),
            DataType::INTEGER,
        )?
        .expect([Some(3i32), Some(-3)])?,
        longs(&[(1, 0)])?
            .expr(
                "expr/arithmetic/long_divide_by_zero_fails",
                BINARY_EXPRESSION,
                binary(BinaryExpressionOp::Divide),
                DataType::LONG,
            )?
            .expect_error(),
        doubles
            .expr(
                "expr/arithmetic/double_divide_follows_ieee754",
                BINARY_EXPRESSION,
                binary(BinaryExpressionOp::Divide),
                DataType::DOUBLE,
            )?
            .expect([
                Some(f64::INFINITY),
                Some(f64::NEG_INFINITY),
                Some(f64::NAN),
                Some(3.5),
            ])?,
    ])
}

pub(super) fn variadic() -> KernelResult<Vec<ConformanceCase>> {
    let long = |v: Option<i64>| v.map_or(null(DataType::LONG), Scalar::from);
    let input = ExprInput::new(
        StructType::try_new([
            StructField::nullable("a", DataType::LONG),
            StructField::nullable("b", DataType::LONG),
            StructField::nullable("c", DataType::LONG),
        ])?,
        [
            [Some(1), Some(2), Some(3)],
            [None, Some(2), Some(3)],
            [None, None, Some(3)],
            [None, None, None],
        ]
        .iter()
        .map(|row| row.iter().map(|v| long(*v)).collect())
        .collect(),
    )?;
    let array_type = ArrayType::new(DataType::LONG, true);
    let array = |values: &[Option<i64>]| -> KernelResult<Option<Scalar>> {
        Ok(Some(
            ArrayData::try_new(array_type.clone(), values.iter().map(|v| long(*v)))?.into(),
        ))
    };

    Ok(vec![
        input
            .expr(
                "expr/variadic/coalesce_returns_first_non_null",
                VARIADIC,
                Expression::coalesce([col!("a"), col!("b"), col!("c")]),
                DataType::LONG,
            )?
            .expect([Some(1i64), Some(2), Some(3), None])?,
        input
            .expr(
                "expr/variadic/coalesce_single_argument",
                VARIADIC,
                Expression::coalesce([col!("b")]),
                DataType::LONG,
            )?
            .expect([Some(2i64), Some(2), None, None])?,
        input
            .expr(
                "expr/variadic/coalesce_literal_fallback",
                VARIADIC,
                Expression::coalesce([col!("a"), lit(-1i64)]),
                DataType::LONG,
            )?
            .expect([Some(1i64), Some(-1), Some(-1), Some(-1)])?,
        input
            .expr(
                "expr/variadic/array_keeps_null_elements",
                VARIADIC,
                Expression::array([col!("a"), col!("c")]),
                array_type.clone(),
            )?
            .expect([
                array(&[Some(1), Some(3)])?,
                array(&[None, Some(3)])?,
                array(&[None, Some(3)])?,
                array(&[None, None])?,
            ])?,
    ])
}

pub(super) fn case_when() -> KernelResult<Vec<ConformanceCase>> {
    let input = ExprInput::column(
        "a",
        DataType::LONG,
        [
            5i64.into(),
            (-5i64).into(),
            0i64.into(),
            null(DataType::LONG),
        ],
    )?;
    let flags = ExprInput::column(
        "p",
        DataType::BOOLEAN,
        [true.into(), false.into(), null(DataType::BOOLEAN)],
    )?;
    Ok(vec![
        input
            .expr(
                "expr/case_when/false_and_null_conditions_fall_through",
                CASE_WHEN,
                Expression::case_when(
                    [
                        (col!("a").gt(lit(0i64)), lit("pos")),
                        (col!("a").lt(lit(0i64)), lit("neg")),
                    ],
                    lit("other"),
                ),
                DataType::STRING,
            )?
            .expect([Some("pos"), Some("neg"), Some("other"), Some("other")])?,
        input
            .expr(
                "expr/case_when/first_true_condition_wins",
                CASE_WHEN,
                Expression::case_when(
                    [
                        (col!("a").gt(lit(0i64)), lit("first")),
                        (col!("a").gt(lit(1i64)), lit("second")),
                    ],
                    lit("else"),
                ),
                DataType::STRING,
            )?
            .expect([Some("first"), Some("else"), Some("else"), Some("else")])?,
        flags
            .expr(
                "expr/case_when/typed_null_else",
                CASE_WHEN,
                Expression::case_when(
                    [(Predicate::from_expr(col!("p")), lit(1i64))],
                    null_lit(DataType::LONG),
                ),
                DataType::LONG,
            )?
            .expect([Some(1i64), None, None])?,
    ])
}

pub(super) fn map() -> KernelResult<Vec<ConformanceCase>> {
    let map_type = MapType::new(DataType::STRING, DataType::LONG, true);
    let input = ExprInput::column(
        "m",
        map_type.clone(),
        [
            MapData::try_new(
                map_type.clone(),
                [("k", Scalar::from(1i64)), ("n", null(DataType::LONG))],
            )?
            .into(),
            MapData::try_new(map_type.clone(), Vec::<(Scalar, Scalar)>::new())?.into(),
            null(map_type),
        ],
    )?;
    Ok(vec![
        input
            .expr(
                "expr/map/map_len_counts_entries",
                UNARY_EXPRESSION,
                col!("m").map_len(),
                DataType::INTEGER,
            )?
            .expect([Some(2i32), Some(0), None])?,
    ])
}

pub(super) fn uri() -> KernelResult<Vec<ConformanceCase>> {
    // The worked examples from `UnaryExpressionOp::UriEncodeFileLocation`.
    let input = ExprInput::column(
        "path",
        DataType::STRING,
        [
            "data/a b.parquet".into(),
            "s3://bucket/a#1.parquet".into(),
            "data/München".into(),
            "data/a%20b.parquet".into(),
            null(DataType::STRING),
        ],
    )?;
    Ok(vec![
        input
            .expr(
                "expr/uri/encode_file_location",
                UNARY_EXPRESSION,
                Expression::unary(UnaryExpressionOp::UriEncodeFileLocation, col!("path")),
                DataType::STRING,
            )?
            .expect([
                Some("data/a%20b.parquet"),
                Some("s3://bucket/a%231.parquet"),
                Some("data/M%C3%BCnchen"),
                Some("data/a%2520b.parquet"),
                None,
            ])?,
    ])
}

pub(super) fn parse_json() -> KernelResult<Vec<ConformanceCase>> {
    let output = Arc::new(StructType::try_new([StructField::nullable(
        "a",
        DataType::LONG,
    )])?);
    let parse = || Expression::parse_json(col!("json"), Arc::clone(&output));
    let json = |values: &[Option<&str>]| {
        ExprInput::column(
            "json",
            DataType::STRING,
            values
                .iter()
                .map(|v| v.map_or(null(DataType::STRING), Scalar::from)),
        )
    };
    let parsed = |a: Option<i64>| {
        Expected::Struct(vec![a.map_or(Expected::NULL, |a| Scalar::from(a).into())])
    };
    let unparseable = || Expected::one_of([Expected::NULL, parsed(None)]);
    let result_type = output.as_ref().clone();

    Ok(vec![
        // The table in `ParseJsonExpression`'s docs.
        json(&[
            None,
            Some("{}"),
            Some(r#"{"a":null}"#),
            Some(r#"{"a":1}"#),
            Some("null"),
        ])?
        .expr(
            "expr/parse_json/documented_inputs",
            PARSE_JSON,
            parse(),
            result_type.clone(),
        )?
        .expect_matching([
            Expected::NULL,
            parsed(None),
            parsed(None),
            parsed(Some(1)),
            Expected::NULL,
        ])?,
        json(&[Some("not json"), Some("")])?
            .expr(
                "expr/parse_json/unparseable_input_degrades_to_null",
                PARSE_JSON,
                parse(),
                result_type.clone(),
            )?
            .expect_matching([unparseable(), unparseable()])?,
        json(&[Some(r#"{"a":1}"#), Some("{"), Some(r#"{"a":2}"#)])?
            .expr(
                "expr/parse_json/unparseable_row_does_not_null_other_rows",
                PARSE_JSON,
                parse(),
                result_type,
            )?
            .expect_matching([parsed(Some(1)), unparseable(), parsed(Some(2))])?,
    ])
}
