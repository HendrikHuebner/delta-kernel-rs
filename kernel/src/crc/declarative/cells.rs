//! The aggregate both CRC plans end with, and the rows it returns.
//!
//! Every input row has a `kind` (see [`kind`]) and the `size` and DV `cardinality` of a file
//! action. The aggregate groups by `kind` and the size and DV buckets, so one row holds the files
//! of one size bucket and one DV bucket, a [`FileCell`]:
//!
//! ```text
//! kind | sizeBucket | dvBucket | files | bytes | deletedRows | operation
//! -----+------------+----------+-------+-------+-------------+----------
//! ADD  |          0 |     NULL |     1 |    30 |        NULL | NULL
//! ADD  |          1 |        1 |     1 |  9500 |           5 | NULL
//! ```
//!
//! The incremental plan also groups by commit `version`, so Kernel can apply each commit's file
//! statistics policy as log replay does, and returns each commit's `commitInfo` operation (see
//! [`kind::COMMIT`]). Its rows grow with the commits it reads, by the cells each one fills.

use std::sync::{Arc, LazyLock};

use super::common::{bin_expr, kind};
use crate::action_reconciliation::plan::VERSION;
use crate::crc::DeletedRecordCountsHistogram;
use crate::crc::rows::FileCell;
use crate::engine_data::{GetData, RowVisitor, TypedGetData as _};
use crate::expressions::{ColumnName, Expression as Expr, col, column_name};
use crate::plans::ir::nodes::Agg;
use crate::plans::{Plan, PlanBuilder, PlanExecutor};
use crate::schema::{ColumnNamesAndTypes, DataType, SchemaRef, StructField, StructType};
use crate::utils::require;
use crate::{KernelError, KernelResult, Version};

pub(crate) const KIND: &str = "kind";
pub(crate) const SIZE: &str = "size";
pub(crate) const CARDINALITY: &str = "cardinality";
pub(crate) const OPERATION: &str = "operation";
const SIZE_BUCKET: &str = "sizeBucket";
const DV_BUCKET: &str = "dvBucket";
const FILES: &str = "files";
const BYTES: &str = "bytes";
const DELETED_ROWS: &str = "deletedRows";

/// The input schema of [`cells_plan`]: `kind`, `size`, `cardinality`, `operation`, and the commit
/// `version` when `per_commit`.
pub(crate) fn input_schema(per_commit: bool) -> SchemaRef {
    let mut fields = vec![
        StructField::nullable(KIND, DataType::LONG),
        StructField::nullable(SIZE, DataType::LONG),
        StructField::nullable(CARDINALITY, DataType::LONG),
        StructField::nullable(OPERATION, DataType::STRING),
    ];
    if per_commit {
        fields.push(StructField::nullable(VERSION, DataType::LONG));
    }
    Arc::new(StructType::new_unchecked(fields))
}

/// Groups `relation`, of [`input_schema`], into cells: by `kind`, the size and DV buckets, and the
/// commit version when `per_commit`, with the file count, the byte and deleted-row sums, and one
/// operation per group.
pub(crate) fn cells_plan(
    relation: PlanBuilder,
    per_commit: bool,
    size_boundaries: &[i64],
) -> KernelResult<PlanBuilder> {
    let mut fields = vec![
        StructField::nullable(KIND, DataType::LONG),
        StructField::nullable(SIZE_BUCKET, DataType::LONG),
        StructField::nullable(DV_BUCKET, DataType::LONG),
        StructField::nullable(SIZE, DataType::LONG),
        StructField::nullable(CARDINALITY, DataType::LONG),
        StructField::nullable(OPERATION, DataType::STRING),
    ];
    let mut values = vec![
        col!(KIND),
        bin_expr(col!(SIZE), size_boundaries),
        bin_expr(
            col!(CARDINALITY),
            &DeletedRecordCountsHistogram::BIN_BOUNDARIES,
        ),
        col!(SIZE),
        col!(CARDINALITY),
        col!(OPERATION),
    ];
    let mut keys = vec![
        column_name!(KIND),
        column_name!(SIZE_BUCKET),
        column_name!(DV_BUCKET),
    ];
    if per_commit {
        fields.push(StructField::nullable(VERSION, DataType::LONG));
        values.push(col!(VERSION));
        keys.push(column_name!(VERSION));
    }
    relation
        .project(
            Expr::struct_from(values),
            Arc::new(StructType::new_unchecked(fields)),
        )?
        .aggregate_by(keys, |aggregate| {
            aggregate
                .aggregate_as(Agg::count_star(), FILES)
                .aggregate_as(Agg::sum(column_name!(SIZE)), BYTES)
                .aggregate_as(Agg::sum(column_name!(CARDINALITY)), DELETED_ROWS)
                .aggregate_as(Agg::first_non_null(column_name!(OPERATION)), OPERATION)
        })
}

/// The output schema of [`cells_plan`].
pub(crate) fn output_schema(per_commit: bool) -> SchemaRef {
    let mut fields = vec![
        StructField::nullable(KIND, DataType::LONG),
        StructField::nullable(SIZE_BUCKET, DataType::LONG),
        StructField::nullable(DV_BUCKET, DataType::LONG),
        StructField::not_null(FILES, DataType::LONG),
        StructField::nullable(BYTES, DataType::LONG),
        StructField::nullable(DELETED_ROWS, DataType::LONG),
        StructField::nullable(OPERATION, DataType::STRING),
    ];
    if per_commit {
        fields.push(StructField::nullable(VERSION, DataType::LONG));
    }
    Arc::new(StructType::new_unchecked(fields))
}

/// One group of the aggregate: the files of one kind and cell, or one commit's `commitInfo`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Cell {
    pub(crate) kind: i64,
    pub(crate) file: FileCell,
    pub(crate) operation: Option<String>,
    /// The commit version of an incremental plan's cell.
    pub(crate) version: Option<Version>,
}

impl Cell {
    pub(crate) fn is_file(&self) -> bool {
        matches!(self.kind, kind::ADD | kind::REMOVE)
    }
}

/// Runs `plan`, built by [`cells_plan`], on `executor` and reads its rows.
pub(crate) fn execute(
    executor: &dyn PlanExecutor,
    plan: Plan,
    per_commit: bool,
) -> KernelResult<Vec<Cell>> {
    let mut visitor = CellVisitor {
        per_commit,
        cells: vec![],
    };
    for batch in executor.execute_plan(plan)?.into_data()? {
        visitor.visit_rows_of(batch?.as_ref())?;
    }
    Ok(visitor.cells)
}

/// The top-level columns of the output, by `per_commit`.
static COLUMNS: LazyLock<[ColumnNamesAndTypes; 2]> =
    LazyLock::new(|| [false, true].map(top_level_columns));

fn top_level_columns(per_commit: bool) -> ColumnNamesAndTypes {
    let schema = output_schema(per_commit);
    let (names, types): (Vec<ColumnName>, Vec<DataType>) = schema
        .fields()
        .map(|field| (ColumnName::new([field.name()]), field.data_type().clone()))
        .unzip();
    (names, types).into()
}

struct CellVisitor {
    per_commit: bool,
    cells: Vec<Cell>,
}

impl RowVisitor for CellVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        COLUMNS[usize::from(self.per_commit)].as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        let expected = if self.per_commit { 8 } else { 7 };
        require!(
            getters.len() == expected,
            KernelError::internal_error(format!(
                "Wrong number of CRC cell getters: {}",
                getters.len()
            ))
        );
        for i in 0..row_count {
            let Some(kind) = getters[0].get_opt(i, KIND)? else {
                continue;
            };
            let version = if self.per_commit {
                let version: i64 = getters[7].get(i, VERSION)?;
                Some(
                    Version::try_from(version)
                        .map_err(|_| KernelError::internal_error("negative commit version"))?,
                )
            } else {
                None
            };
            self.cells.push(Cell {
                kind,
                file: FileCell {
                    size_bin: getters[1].get_opt(i, SIZE_BUCKET)?,
                    dv_bin: getters[2].get_opt(i, DV_BUCKET)?,
                    files: getters[3].get(i, FILES)?,
                    bytes: getters[4].get_opt(i, BYTES)?,
                    deleted_rows: getters[5].get_opt(i, DELETED_ROWS)?,
                },
                operation: getters[6].get_opt(i, OPERATION)?,
                version,
            });
        }
        Ok(())
    }
}
