//! Cases for plan operators, each applied to literal inputs.

use std::sync::Arc;

use crate::KernelResult;
use crate::expressions::{Predicate, Scalar, StructData, column_name};
use crate::plans::PlanBuilder;
use crate::plans::conformance::ConformanceCase;
use crate::plans::conformance::builders::plan_case;
use crate::schema::{DataType, SchemaRef, StructField, StructType};

const SEMI_JOIN: &str = "delta_kernel::plans::ir::nodes::SemiJoin";

pub(super) fn semi_join() -> KernelResult<Vec<ConformanceCase>> {
    let probe_schema = schema([
        StructField::not_null("key", DataType::STRING),
        StructField::not_null("version", DataType::LONG),
    ])?;
    let build_schema = schema([StructField::not_null("k", DataType::STRING)])?;
    let probe_rows = vec![
        vec!["a".into(), 1i64.into()],
        vec!["b".into(), 2i64.into()],
        vec!["c".into(), 3i64.into()],
        vec!["b".into(), 4i64.into()],
    ];
    let probe = || PlanBuilder::values(Arc::clone(&probe_schema), probe_rows.clone());
    let build = |keys: &[&str]| {
        PlanBuilder::values(
            Arc::clone(&build_schema),
            keys.iter().map(|k| vec![Scalar::from(*k)]).collect(),
        )
    };
    let probe_with = |ids: &[usize]| ids.iter().map(|&i| probe_rows[i].clone()).collect();
    let keys = || ([column_name!("key")], [column_name!("k")]);

    let pair = schema([
        StructField::not_null("x", DataType::INTEGER),
        StructField::not_null("y", DataType::STRING),
    ])?;
    let pair_rows = vec![
        vec![1i32.into(), "p".into()],
        vec![1i32.into(), "q".into()],
        vec![2i32.into(), "p".into()],
    ];
    let pair_build = PlanBuilder::values(
        Arc::clone(&pair),
        vec![vec![1i32.into(), "q".into()], vec![2i32.into(), "q".into()]],
    )?;

    let struct_key = StructType::try_new([
        StructField::not_null("x", DataType::INTEGER),
        StructField::not_null("y", DataType::STRING),
    ])?;
    let struct_schema = schema([StructField::not_null("s", struct_key.clone())])?;
    let struct_key = Arc::new(struct_key);
    let struct_row = |x: i32, y: &str| -> KernelResult<Vec<Scalar>> {
        Ok(vec![
            StructData::try_new(Arc::clone(&struct_key), vec![x.into(), y.into()])?.into(),
        ])
    };

    let (probe_keys, build_keys) = keys();
    Ok(vec![
        plan_case(
            "op/semi_join/semi_keeps_matching_probe_rows",
            SEMI_JOIN,
            probe()?.semi_join(build(&["b", "d"])?, probe_keys, build_keys)?,
            probe_with(&[1, 3]),
        )?,
        plan_case(
            "op/semi_join/anti_keeps_unmatched_probe_rows",
            SEMI_JOIN,
            probe()?.anti_join(build(&["b", "d"])?, keys().0, keys().1)?,
            probe_with(&[0, 2]),
        )?,
        plan_case(
            "op/semi_join/duplicate_build_rows_do_not_multiply_output",
            SEMI_JOIN,
            probe()?.semi_join(build(&["a", "a", "a"])?, keys().0, keys().1)?,
            probe_with(&[0]),
        )?,
        plan_case(
            "op/semi_join/anti_with_build_empty_at_runtime",
            SEMI_JOIN,
            probe()?.anti_join(build(&["a"])?.filter(Predicate::FALSE)?, keys().0, keys().1)?,
            probe_with(&[0, 1, 2, 3]),
        )?,
        plan_case(
            "op/semi_join/multiple_keys_must_all_match",
            SEMI_JOIN,
            PlanBuilder::values(Arc::clone(&pair), pair_rows.clone())?.semi_join(
                pair_build,
                [column_name!("x"), column_name!("y")],
                [column_name!("x"), column_name!("y")],
            )?,
            vec![pair_rows[1].clone()],
        )?,
        plan_case(
            "op/semi_join/struct_keys_compare_field_by_field",
            SEMI_JOIN,
            PlanBuilder::values(
                Arc::clone(&struct_schema),
                vec![struct_row(1, "p")?, struct_row(1, "q")?],
            )?
            .semi_join(
                PlanBuilder::values(struct_schema, vec![struct_row(1, "q")?])?,
                [column_name!("s")],
                [column_name!("s")],
            )?,
            vec![struct_row(1, "q")?],
        )?,
    ])
}

fn schema(fields: impl IntoIterator<Item = StructField>) -> KernelResult<SchemaRef> {
    Ok(Arc::new(StructType::try_new(fields)?))
}
