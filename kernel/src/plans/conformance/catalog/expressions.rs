//! Cases for value expressions, each evaluated by a Project over literal rows.

use std::sync::Arc;

use super::null;
use crate::KernelResult;
use crate::expressions::{Expression, Scalar, col};
use crate::plans::conformance::builders::ExprInput;
use crate::plans::conformance::{ConformanceCase, Expected};
use crate::schema::{DataType, StructField, StructType};

const PARSE_JSON: &str = "delta_kernel::expressions::ParseJsonExpression";

pub(super) fn parse_json() -> KernelResult<Vec<ConformanceCase>> {
    let flat = Arc::new(StructType::try_new([StructField::nullable(
        "a",
        DataType::LONG,
    )])?);
    let inner = StructType::try_new([StructField::nullable("x", DataType::LONG)])?;
    let nested = Arc::new(StructType::try_new([
        StructField::nullable("a", DataType::LONG),
        StructField::nullable("s", inner),
    ])?);
    let json = |values: &[Option<&str>]| {
        ExprInput::column(
            "json",
            DataType::STRING,
            values
                .iter()
                .map(|v| v.map_or(null(DataType::STRING), Scalar::from)),
        )
    };
    let parse = |id: &str, input: ExprInput, schema: &Arc<StructType>| {
        input.expr(
            id,
            PARSE_JSON,
            Expression::parse_json(col!("json"), Arc::clone(schema)),
            schema.as_ref().clone(),
        )
    };
    let long = |v: Option<i64>| v.map_or(Expected::NULL, |v| Scalar::from(v).into());
    let parsed = |a: Option<i64>| Expected::Struct(vec![long(a)]);
    let unparseable = || Expected::one_of([Expected::NULL, parsed(None)]);

    Ok(vec![
        // The table in `ParseJsonExpression`'s docs.
        parse(
            "expr/parse_json/documented_inputs",
            json(&[
                None,
                Some("{}"),
                Some(r#"{"a":null}"#),
                Some(r#"{"a":1}"#),
                Some("null"),
            ])?,
            &flat,
        )?
        .expect_matching([
            Expected::NULL,
            parsed(None),
            parsed(None),
            parsed(Some(1)),
            Expected::NULL,
        ])?,
        parse(
            "expr/parse_json/nested_objects",
            json(&[
                Some(r#"{"a":1,"s":{"x":2}}"#),
                Some(r#"{"s":{}}"#),
                Some(r#"{"a":3,"s":null}"#),
            ])?,
            &nested,
        )?
        .expect_matching([
            Expected::Struct(vec![long(Some(1)), Expected::Struct(vec![long(Some(2))])]),
            Expected::Struct(vec![Expected::NULL, Expected::Struct(vec![Expected::NULL])]),
            Expected::Struct(vec![long(Some(3)), Expected::NULL]),
        ])?,
        // An empty string is not valid JSON, unlike for `MapToStructExpression`.
        parse(
            "expr/parse_json/unparseable_input_degrades_to_null",
            json(&[Some("not json"), Some("")])?,
            &flat,
        )?
        .expect_matching([unparseable(), unparseable()])?,
        parse(
            "expr/parse_json/unparseable_row_does_not_null_other_rows",
            json(&[Some(r#"{"a":1}"#), Some("{"), Some(r#"{"a":2}"#)])?,
            &flat,
        )?
        .expect_matching([parsed(Some(1)), unparseable(), parsed(Some(2))])?,
    ])
}
