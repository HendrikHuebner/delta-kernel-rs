//! Cases for plan operators, each applied to literal inputs.

use std::sync::Arc;

use super::null;
use crate::KernelResult;
use crate::expressions::{
    ArrayData, Expression, MapData, Predicate, Scalar, StructData, col, column_name, lit, null_lit,
};
use crate::plans::PlanBuilder;
use crate::plans::conformance::builders::{plan_case, plan_case_matching};
use crate::plans::conformance::{ConformanceCase, Expected};
use crate::plans::ir::nodes::{Agg, AggregateBuilder};
use crate::schema::{ArrayType, DataType, MapType, SchemaRef, StructField, StructType};

const VALUES: &str = "delta_kernel::plans::ir::nodes::Values";
const PROJECT: &str = "delta_kernel::plans::ir::nodes::Project";
const FILTER: &str = "delta_kernel::plans::ir::nodes::Filter";
const UNION_ALL: &str = "delta_kernel::plans::ir::nodes::UnionAll";
const SEMI_JOIN: &str = "delta_kernel::plans::ir::nodes::SemiJoin";
const AGGREGATE: &str = "delta_kernel::plans::ir::nodes::Aggregate";
const AGG: &str = "delta_kernel::plans::ir::nodes::Agg";

pub(super) fn values() -> KernelResult<Vec<ConformanceCase>> {
    let flat = schema([
        StructField::nullable("id", DataType::LONG),
        StructField::nullable("name", DataType::STRING),
        StructField::nullable("flag", DataType::BOOLEAN),
    ])?;
    let flat_rows = vec![
        vec![1i64.into(), "a".into(), true.into()],
        vec![2i64.into(), null(DataType::STRING), false.into()],
        vec![null(DataType::LONG), "c".into(), null(DataType::BOOLEAN)],
        // Bag semantics: duplicates are rows like any other.
        vec![2i64.into(), null(DataType::STRING), false.into()],
    ];

    let decimal = DataType::decimal(10, 2)?;
    let primitives = schema([
        StructField::nullable("byte", DataType::BYTE),
        StructField::nullable("short", DataType::SHORT),
        StructField::nullable("int", DataType::INTEGER),
        StructField::nullable("long", DataType::LONG),
        StructField::nullable("float", DataType::FLOAT),
        StructField::nullable("double", DataType::DOUBLE),
        StructField::nullable("string", DataType::STRING),
        StructField::nullable("binary", DataType::BINARY),
        StructField::nullable("date", DataType::DATE),
        StructField::nullable("ts", DataType::TIMESTAMP),
        StructField::nullable("ts_ntz", DataType::TIMESTAMP_NTZ),
        StructField::nullable("decimal", decimal.clone()),
    ])?;
    let primitive_row = vec![
        (-1i8).into(),
        (-2i16).into(),
        (-3i32).into(),
        (-4i64).into(),
        1.5f32.into(),
        (-2.25f64).into(),
        "grüße".into(),
        Scalar::Binary(vec![0xde, 0xad]),
        Scalar::Date(19_000),
        Scalar::Timestamp(1_700_000_000_123_456),
        Scalar::TimestampNtz(-1),
        Scalar::decimal(12_345, 10, 2)?,
    ];
    let primitive_nulls = primitives
        .fields()
        .map(|field| null(field.data_type().clone()))
        .collect();

    let inner = schema([
        StructField::nullable("x", DataType::LONG),
        StructField::nullable("y", DataType::STRING),
    ])?;
    let array_type = ArrayType::new(DataType::LONG, true);
    let map_type = MapType::new(DataType::STRING, DataType::LONG, true);
    let nested = schema([
        StructField::nullable("s", inner.as_ref().clone()),
        StructField::nullable("arr", array_type.clone()),
        StructField::nullable("m", map_type.clone()),
    ])?;
    let nested_rows = vec![
        vec![
            StructData::try_new(Arc::clone(&inner), vec![1i64.into(), "a".into()])?.into(),
            ArrayData::try_new(
                array_type.clone(),
                [1i64.into(), null(DataType::LONG), 3i64.into()],
            )?
            .into(),
            MapData::try_new(
                map_type.clone(),
                [("k", Scalar::from(1i64)), ("n", null(DataType::LONG))],
            )?
            .into(),
        ],
        vec![
            null(inner.as_ref().clone()),
            null(array_type.clone()),
            null(map_type.clone()),
        ],
        // A struct of NULL fields and empty collections are values, distinct from NULL.
        vec![
            StructData::try_new(
                Arc::clone(&inner),
                vec![null(DataType::LONG), null(DataType::STRING)],
            )?
            .into(),
            ArrayData::try_new(array_type, Vec::<Scalar>::new())?.into(),
            MapData::try_new(map_type, Vec::<(Scalar, Scalar)>::new())?.into(),
        ],
    ];

    Ok(vec![
        plan_case(
            "op/values/emits_every_row",
            VALUES,
            PlanBuilder::values(flat, flat_rows.clone())?,
            flat_rows,
        )?,
        plan_case(
            "op/values/primitive_types",
            VALUES,
            PlanBuilder::values(
                Arc::clone(&primitives),
                vec![primitive_row.clone(), primitive_nulls],
            )?,
            vec![
                primitive_row,
                primitives
                    .fields()
                    .map(|field| null(field.data_type().clone()))
                    .collect(),
            ],
        )?,
        plan_case(
            "op/values/nested_types",
            VALUES,
            PlanBuilder::values(nested, nested_rows.clone())?,
            nested_rows,
        )?,
    ])
}

pub(super) fn project() -> KernelResult<Vec<ConformanceCase>> {
    let inner = schema([
        StructField::nullable("x", DataType::LONG),
        StructField::nullable("y", DataType::STRING),
    ])?;
    let input = schema([
        StructField::nullable("a", DataType::LONG),
        StructField::nullable("b", DataType::STRING),
        StructField::nullable("s", inner.as_ref().clone()),
    ])?;
    let rows = vec![
        vec![
            1i64.into(),
            "one".into(),
            StructData::try_new(Arc::clone(&inner), vec![10i64.into(), "ten".into()])?.into(),
        ],
        vec![
            null(DataType::LONG),
            null(DataType::STRING),
            StructData::try_new(
                Arc::clone(&inner),
                vec![null(DataType::LONG), "null x".into()],
            )?
            .into(),
        ],
    ];
    let source = || PlanBuilder::values(Arc::clone(&input), rows.clone());

    let reordered = schema([
        StructField::nullable("first", DataType::STRING),
        StructField::nullable("second", DataType::LONG),
    ])?;
    let literals = schema([
        StructField::nullable("a", DataType::LONG),
        StructField::not_null("seven", DataType::INTEGER),
        StructField::nullable("nothing", DataType::STRING),
    ])?;
    let nested_access = schema([
        StructField::nullable("x", DataType::LONG),
        StructField::nullable("y", DataType::STRING),
    ])?;
    let nested_output = schema([
        StructField::nullable("a", DataType::LONG),
        StructField::nullable(
            "pair",
            StructType::try_new([
                StructField::nullable("b", DataType::STRING),
                StructField::nullable("x", DataType::LONG),
            ])?,
        ),
    ])?;

    Ok(vec![
        plan_case(
            "op/project/reorders_and_renames_columns",
            PROJECT,
            source()?.project(Expression::struct_from([col!("b"), col!("a")]), reordered)?,
            vec![
                vec!["one".into(), 1i64.into()],
                vec![null(DataType::STRING), null(DataType::LONG)],
            ],
        )?,
        plan_case(
            "op/project/literal_columns",
            PROJECT,
            source()?.project(
                Expression::struct_from([col!("a"), lit(7i32), null_lit(DataType::STRING)]),
                literals,
            )?,
            vec![
                vec![1i64.into(), 7i32.into(), null(DataType::STRING)],
                vec![null(DataType::LONG), 7i32.into(), null(DataType::STRING)],
            ],
        )?,
        plan_case(
            "op/project/nested_field_access",
            PROJECT,
            source()?.project(
                Expression::struct_from([col!("s.x"), col!("s.y")]),
                nested_access,
            )?,
            vec![
                vec![10i64.into(), "ten".into()],
                vec![null(DataType::LONG), "null x".into()],
            ],
        )?,
        plan_case_matching(
            "op/project/struct_output_column",
            PROJECT,
            source()?.project(
                Expression::struct_from([
                    col!("a").into(),
                    Arc::new(Expression::struct_from([col!("b"), col!("s.x")])),
                ]),
                nested_output,
            )?,
            vec![
                vec![
                    Scalar::from(1i64).into(),
                    Expected::Struct(vec![Scalar::from("one").into(), Scalar::from(10i64).into()]),
                ],
                vec![
                    Expected::NULL,
                    Expected::Struct(vec![Expected::NULL, Expected::NULL]),
                ],
            ],
        )?,
    ])
}

pub(super) fn filter() -> KernelResult<Vec<ConformanceCase>> {
    let input = schema([
        StructField::not_null("id", DataType::LONG),
        StructField::nullable("keep", DataType::BOOLEAN),
        StructField::nullable("n", DataType::LONG),
    ])?;
    let rows = vec![
        vec![0i64.into(), true.into(), 5i64.into()],
        vec![1i64.into(), false.into(), 1i64.into()],
        vec![2i64.into(), null(DataType::BOOLEAN), null(DataType::LONG)],
        vec![3i64.into(), true.into(), 2i64.into()],
    ];
    let source = || PlanBuilder::values(Arc::clone(&input), rows.clone());
    let rows_with_ids = |ids: &[usize]| ids.iter().map(|&i| rows[i].clone()).collect();

    Ok(vec![
        plan_case(
            "op/filter/keeps_only_true_rows",
            FILTER,
            source()?.filter(Predicate::from_expr(col!("keep")))?,
            rows_with_ids(&[0, 3]),
        )?,
        plan_case(
            "op/filter/comparison_drops_null_rows",
            FILTER,
            source()?.filter(col!("n").gt(lit(1i64)))?,
            rows_with_ids(&[0, 3]),
        )?,
        plan_case(
            "op/filter/false_drops_every_row",
            FILTER,
            source()?.filter(Predicate::FALSE)?,
            vec![],
        )?,
        plan_case(
            "op/filter/stacked_filters",
            FILTER,
            source()?
                .filter(Predicate::from_expr(col!("keep")))?
                .filter(col!("n").lt(lit(3i64)))?,
            rows_with_ids(&[3]),
        )?,
    ])
}

pub(super) fn union_all() -> KernelResult<Vec<ConformanceCase>> {
    let input = schema([StructField::nullable("id", DataType::LONG)])?;
    let rows = |ids: &[Option<i64>]| -> Vec<Vec<Scalar>> {
        ids.iter()
            .map(|id| vec![id.map_or(null(DataType::LONG), Scalar::from)])
            .collect()
    };
    let source = |ids: &[Option<i64>]| PlanBuilder::values(Arc::clone(&input), rows(ids));

    Ok(vec![
        plan_case(
            "op/union_all/keeps_duplicates",
            UNION_ALL,
            PlanBuilder::union_all([
                source(&[Some(1), Some(2), Some(3)])?,
                source(&[Some(3), None])?,
            ])?,
            rows(&[Some(1), Some(2), Some(3), Some(3), None]),
        )?,
        plan_case(
            "op/union_all/three_inputs",
            UNION_ALL,
            PlanBuilder::union_all([
                source(&[Some(1)])?,
                source(&[Some(2)])?,
                source(&[Some(1)])?,
            ])?,
            rows(&[Some(1), Some(2), Some(1)]),
        )?,
        plan_case(
            "op/union_all/input_empty_at_runtime",
            UNION_ALL,
            PlanBuilder::union_all([
                source(&[Some(1), Some(2)])?,
                source(&[Some(3)])?.filter(Predicate::FALSE)?,
            ])?,
            rows(&[Some(1), Some(2)]),
        )?,
    ])
}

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
            "op/semi_join/semi_with_build_empty_at_runtime",
            SEMI_JOIN,
            probe()?.semi_join(build(&["a"])?.filter(Predicate::FALSE)?, keys().0, keys().1)?,
            vec![],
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

pub(super) fn aggregate() -> KernelResult<Vec<ConformanceCase>> {
    let input = schema([
        StructField::nullable("g", DataType::STRING),
        StructField::nullable("v", DataType::LONG),
    ])?;
    let row = |g: Option<&str>, v: Option<i64>| -> Vec<Scalar> {
        vec![
            g.map_or(null(DataType::STRING), Scalar::from),
            v.map_or(null(DataType::LONG), Scalar::from),
        ]
    };
    let source = |rows: Vec<Vec<Scalar>>| PlanBuilder::values(Arc::clone(&input), rows);
    let all_aggs = |a: AggregateBuilder| {
        a.aggregate_as(Agg::min(column_name!("v")), "min")
            .aggregate_as(Agg::max(column_name!("v")), "max")
            .aggregate_as(Agg::sum(column_name!("v")), "sum")
            .aggregate_as(Agg::count(column_name!("v")), "count")
            .aggregate_as(Agg::count_star(), "count_star")
    };
    let mixed = vec![
        row(Some("a"), Some(3)),
        row(Some("a"), None),
        row(Some("a"), Some(5)),
        row(Some("a"), Some(1)),
    ];

    let sentinel_input = schema([
        StructField::nullable("key", DataType::LONG),
        StructField::nullable("sentinel", DataType::BOOLEAN),
        StructField::nullable("value", DataType::STRING),
    ])?;
    let by_row = |key: Option<i64>, sentinel: bool, value: Option<&str>| -> Vec<Scalar> {
        vec![
            key.map_or(null(DataType::LONG), Scalar::from),
            if sentinel {
                true.into()
            } else {
                null(DataType::BOOLEAN)
            },
            value.map_or(null(DataType::STRING), Scalar::from),
        ]
    };
    // The worked example from `Agg::max_non_null_by`.
    let by_rows = vec![
        by_row(Some(1), true, Some("a")),
        by_row(Some(3), true, Some("c")),
        by_row(Some(5), true, None),
        by_row(Some(7), false, Some("d")),
        by_row(None, true, Some("e")),
    ];
    let by_source = |rows: Vec<Vec<Scalar>>| PlanBuilder::values(Arc::clone(&sentinel_input), rows);
    let max_by = || {
        Agg::max_non_null_by(
            column_name!("value"),
            column_name!("sentinel"),
            column_name!("key"),
        )
    };
    let min_by = || {
        Agg::min_non_null_by(
            column_name!("value"),
            column_name!("sentinel"),
            column_name!("key"),
        )
    };

    let long = |v: i64| Scalar::from(v);
    let no_long = || null(DataType::LONG);
    Ok(vec![
        plan_case(
            "op/aggregate/ungrouped_basic_aggs",
            AGG,
            source(mixed.clone())?.aggregate_ungrouped(all_aggs)?,
            vec![vec![long(1), long(5), long(9), long(3), long(4)]],
        )?,
        plan_case(
            "op/aggregate/ungrouped_all_null_input",
            AGG,
            source(vec![row(Some("a"), None), row(Some("b"), None)])?
                .aggregate_ungrouped(all_aggs)?,
            vec![vec![no_long(), no_long(), no_long(), long(0), long(2)]],
        )?,
        plan_case(
            "op/aggregate/ungrouped_over_empty_input_emits_one_row",
            AGGREGATE,
            source(vec![])?.aggregate_ungrouped(all_aggs)?,
            vec![vec![no_long(), no_long(), no_long(), long(0), long(0)]],
        )?,
        plan_case(
            "op/aggregate/ungrouped_over_input_empty_at_runtime_emits_one_row",
            AGGREGATE,
            source(mixed.clone())?
                .filter(Predicate::FALSE)?
                .aggregate_ungrouped(all_aggs)?,
            vec![vec![no_long(), no_long(), no_long(), long(0), long(0)]],
        )?,
        plan_case(
            "op/aggregate/grouped_over_input_empty_at_runtime_emits_no_rows",
            AGGREGATE,
            source(mixed)?
                .filter(Predicate::FALSE)?
                .aggregate_by([column_name!("g")], all_aggs)?,
            vec![],
        )?,
        plan_case(
            "op/aggregate/null_group_key_forms_its_own_group",
            AGGREGATE,
            source(vec![
                row(Some("a"), Some(1)),
                row(None, Some(2)),
                row(Some("a"), Some(3)),
                row(None, None),
                row(Some("b"), None),
            ])?
            .aggregate_by([column_name!("g")], all_aggs)?,
            vec![
                vec!["a".into(), long(1), long(3), long(4), long(2), long(2)],
                vec![
                    null(DataType::STRING),
                    long(2),
                    long(2),
                    long(2),
                    long(1),
                    long(2),
                ],
                vec![
                    "b".into(),
                    no_long(),
                    no_long(),
                    no_long(),
                    long(0),
                    long(1),
                ],
            ],
        )?,
        plan_case(
            "op/aggregate/multiple_group_keys_with_nulls",
            AGGREGATE,
            source(vec![
                row(Some("a"), Some(1)),
                row(Some("a"), None),
                row(None, Some(1)),
                row(None, None),
                row(None, None),
                row(Some("a"), Some(1)),
            ])?
            .aggregate_by([column_name!("g"), column_name!("v")], |a| {
                a.aggregate_as(Agg::count_star(), "n")
            })?,
            vec![
                vec!["a".into(), long(1), long(2)],
                vec!["a".into(), no_long(), long(1)],
                vec![null(DataType::STRING), long(1), long(1)],
                vec![null(DataType::STRING), no_long(), long(2)],
            ],
        )?,
        plan_case(
            "op/aggregate/first_non_null_skips_nulls",
            AGG,
            source(vec![
                row(Some("a"), None),
                row(Some("a"), Some(7)),
                row(None, None),
            ])?
            .aggregate_ungrouped(|a| a.first_non_null(column_name!("v")))?,
            vec![vec![long(7)]],
        )?,
        plan_case(
            "op/aggregate/first_non_null_all_null_is_null",
            AGG,
            source(vec![row(Some("a"), None), row(Some("b"), None)])?
                .aggregate_ungrouped(|a| a.first_non_null(column_name!("v")))?,
            vec![vec![no_long()]],
        )?,
        plan_case_matching(
            "op/aggregate/first_non_null_picks_some_non_null_value",
            AGG,
            source(vec![
                row(Some("a"), Some(4)),
                row(None, None),
                row(Some("a"), Some(8)),
            ])?
            .aggregate_ungrouped(|a| a.first_non_null(column_name!("v")))?,
            vec![vec![Expected::one_of([long(4), long(8)])]],
        )?,
        plan_case(
            "op/aggregate/max_non_null_by_documented_example",
            AGG,
            by_source(by_rows.clone())?.aggregate_ungrouped(|a| a.aggregate(max_by()))?,
            vec![vec![null(DataType::STRING)]],
        )?,
        plan_case(
            "op/aggregate/min_non_null_by_documented_example",
            AGG,
            by_source(by_rows)?.aggregate_ungrouped(|a| a.aggregate(min_by()))?,
            vec![vec!["a".into()]],
        )?,
        plan_case(
            "op/aggregate/non_null_by_without_qualifying_rows_is_null",
            AGG,
            by_source(vec![
                by_row(Some(1), false, Some("a")),
                by_row(None, true, Some("b")),
            ])?
            .aggregate_ungrouped(|a| a.aggregate(max_by()))?,
            vec![vec![null(DataType::STRING)]],
        )?,
        plan_case_matching(
            "op/aggregate/max_non_null_by_tie_picks_one_winner",
            AGG,
            by_source(vec![
                by_row(Some(9), true, Some("x")),
                by_row(Some(9), true, Some("y")),
                by_row(Some(1), true, Some("z")),
            ])?
            .aggregate_ungrouped(|a| a.aggregate(max_by()))?,
            vec![vec![Expected::one_of([
                Scalar::from("x"),
                Scalar::from("y"),
            ])]],
        )?,
        plan_case(
            "op/aggregate/grouped_max_non_null_by",
            AGG,
            by_source(vec![
                by_row(Some(1), true, Some("a")),
                by_row(Some(2), true, Some("b")),
                by_row(Some(2), false, Some("c")),
            ])?
            .aggregate_by([column_name!("sentinel")], |a| a.aggregate(max_by()))?,
            vec![
                vec![true.into(), "b".into()],
                vec![null(DataType::BOOLEAN), null(DataType::STRING)],
            ],
        )?,
    ])
}

fn schema(fields: impl IntoIterator<Item = StructField>) -> KernelResult<SchemaRef> {
    Ok(Arc::new(StructType::try_new(fields)?))
}
