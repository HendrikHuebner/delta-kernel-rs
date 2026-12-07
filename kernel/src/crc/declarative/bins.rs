//! The plan that bins the live adds into [`CrcRows`]: one row per non-empty file-size bin and per
//! non-empty deleted-record bin, and one per live transaction and domain.

use std::sync::{Arc, LazyLock};

use super::common::{bin_expr, long_columns};
use crate::KernelResult;
use crate::actions::{ADD_NAME, DOMAIN_METADATA_NAME, SET_TRANSACTION_NAME, fields};
use crate::crc::rows::{CrcRows, DvBin, SizeBin, columns};
use crate::crc::{DeletedRecordCountsHistogram, FileSizeHistogram};
use crate::expressions::{ColumnName, Expression as Expr, TryFromStructRows, col, lit};
use crate::plans::PlanBuilder;
use crate::plans::ir::nodes::{Agg, AggregateBuilder};
use crate::schema::{DataType, SchemaRef, StructField, StructType, ToSchema as _};

/// The schema of [`crc_rows_plan`]'s rows.
pub(crate) fn crc_row_schema() -> &'static SchemaRef {
    <<CrcRows as TryFromStructRows>::Row as crate::schema::ToSchema>::schema_ref()
}

/// The columns of [`SizeBin`], then those of [`DvBin`].
pub(crate) static CRC_STAT_COLUMNS: LazyLock<Vec<&'static str>> = LazyLock::new(|| {
    [
        field_names(SizeBin::schema_ref()),
        field_names(DvBin::schema_ref()),
    ]
    .concat()
});

/// The names of `schema`'s fields, in order.
pub(crate) fn field_names(schema: &'static SchemaRef) -> Vec<&'static str> {
    schema.fields().map(|field| field.name().as_str()).collect()
}

/// The file-size bin boundaries of a CRC without a histogram.
pub(crate) fn default_size_boundaries() -> Vec<i64> {
    FileSizeHistogram::create_default()
        .sorted_bin_boundaries()
        .to_vec()
}

/// The [`SizeBin`] columns of the LONG `size` column of `relation`, grouped by its LONG `keys` and
/// the bin, after the keys.
pub(crate) fn size_bins(
    relation: PlanBuilder,
    keys: &[&str],
    boundaries: &[i64],
) -> KernelResult<PlanBuilder> {
    let size = ColumnName::new([fields::SIZE]);
    binned(
        relation,
        keys,
        fields::SIZE,
        bin_expr(col!(fields::SIZE), boundaries),
        columns::SIZE_BIN,
        |aggregate| {
            aggregate
                .aggregate_as(Agg::count_star(), columns::FILES)
                .aggregate_as(Agg::sum(size.clone()), columns::BYTES)
                .aggregate_as(Agg::count(size.clone()), columns::SIZED_FILES)
                .aggregate_as(Agg::min(size), columns::MIN_SIZE)
        },
    )
}

/// The [`DvBin`] columns of the LONG `cardinality` column of `relation`, grouped by its LONG
/// `keys` and the bin, after the keys. A file without a DV falls in bin 0.
pub(crate) fn dv_bins(relation: PlanBuilder, keys: &[&str]) -> KernelResult<PlanBuilder> {
    let cardinality = ColumnName::new([fields::CARDINALITY]);
    let bin = bin_expr(
        Expr::coalesce([col!(fields::CARDINALITY), lit(0i64)]),
        &DeletedRecordCountsHistogram::BIN_BOUNDARIES,
    );
    binned(
        relation,
        keys,
        fields::CARDINALITY,
        bin,
        columns::DV_BIN,
        |aggregate| {
            aggregate
                .aggregate_as(Agg::count_star(), columns::DV_FILES)
                .aggregate_as(Agg::count(cardinality.clone()), columns::DV_COUNT)
                .aggregate_as(Agg::sum(cardinality.clone()), columns::DELETED_ROWS)
                .aggregate_as(Agg::min(cardinality), columns::MIN_CARDINALITY)
        },
    )
}

/// `names` as column references, for [`PlanBuilder::project_onto`].
pub(crate) fn columns_named(names: &[&'static str]) -> Vec<(&'static str, Expr)> {
    names
        .iter()
        .map(|name| (*name, Expr::column([*name])))
        .collect()
}

/// The [`CrcRows`] of live adds `adds` and live non-file actions `non_file`.
pub(crate) fn crc_rows_plan(
    adds: PlanBuilder,
    non_file: PlanBuilder,
    track_dv: bool,
) -> KernelResult<PlanBuilder> {
    let schema = crc_row_schema();
    let narrow = long_columns(
        adds,
        &[
            (fields::SIZE, col!(ADD_NAME, fields::SIZE)),
            (
                fields::CARDINALITY,
                col!(ADD_NAME, fields::DELETION_VECTOR, fields::CARDINALITY),
            ),
        ],
    )?;
    let mut branches = vec![
        size_bins(narrow.clone(), &[], &default_size_boundaries())?.project_onto(
            schema,
            [(columns::SIZE_BINS, payload(SizeBin::schema_ref()))],
        )?,
    ];
    if track_dv {
        branches.push(
            dv_bins(narrow, &[])?
                .project_onto(schema, [(columns::DV_BINS, payload(DvBin::schema_ref()))])?,
        );
    }
    branches.push(non_file.project_onto(
        schema,
        [
            (SET_TRANSACTION_NAME, col!(SET_TRANSACTION_NAME)),
            (DOMAIN_METADATA_NAME, col!(DOMAIN_METADATA_NAME)),
        ],
    )?);
    PlanBuilder::union_all(branches)
}

/// A struct of `schema`'s fields, each read from the input column of the same name.
fn payload(schema: &SchemaRef) -> Expr {
    Expr::struct_from(schema.fields().map(|field| Expr::column([field.name()])))
}

/// `relation`'s LONG `keys`, `value`, and the bin of `value` as `bin`, aggregated by the keys and
/// the bin.
fn binned(
    relation: PlanBuilder,
    keys: &[&str],
    value: &str,
    bin: Expr,
    bin_name: &str,
    aggregates: impl FnOnce(AggregateBuilder) -> AggregateBuilder,
) -> KernelResult<PlanBuilder> {
    let inputs: Vec<&str> = keys.iter().copied().chain([value]).collect();
    let mut exprs: Vec<Expr> = inputs.iter().map(|name| Expr::column([*name])).collect();
    exprs.push(bin);
    let projected = inputs
        .iter()
        .chain([&bin_name])
        .map(|name| StructField::nullable(*name, DataType::LONG));
    let group_by: Vec<ColumnName> = keys
        .iter()
        .chain([&bin_name])
        .map(|name| ColumnName::new([*name]))
        .collect();
    relation
        .project(
            Expr::struct_from(exprs),
            Arc::new(StructType::new_unchecked(projected)),
        )?
        .aggregate_by(group_by, aggregates)
}
