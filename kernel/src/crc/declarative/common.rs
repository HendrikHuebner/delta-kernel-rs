//! Helpers shared by the full and incremental CRC plans.

use std::sync::LazyLock;

use crate::action_reconciliation::plan::MetadataPlanner;
use crate::action_reconciliation::plan::action_set::ActionSet;
use crate::actions::deletion_vector::DeletionVectorDescriptor;
use crate::actions::{ADD_NAME, REMOVE_NAME, fields};
use crate::expressions::{Expression as Expr, lit, null_lit};
use crate::plans::PlanBuilder;
use crate::scan::StatsOptions;
use crate::schema::{DataType, SchemaRef, StructField, StructType, ToSchema as _, lazy_schema_ref};
use crate::snapshot::Snapshot;
use crate::{Engine, KernelError, KernelResult};

/// The `add` fields the CRC reads: file identity, size and DV cardinality.
const FILE_FIELDS: [&str; 3] = [fields::PATH, fields::SIZE, fields::DELETION_VECTOR];

/// The file actions the incremental CRC reads from commit files: identity, size and DV
/// cardinality.
pub(crate) static ACTION_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    (file_action_field(ADD_NAME)),
    (file_action_field(REMOVE_NAME)),
};

/// The `kind` codes of the plans' rows.
pub(crate) mod kind {
    pub(crate) const ADD: i64 = 1;
    pub(crate) const REMOVE: i64 = 2;
    /// A `commitInfo` whose operation has a known file statistics policy.
    pub(crate) const COMMIT: i64 = 3;
    /// A `commitInfo` whose operation has no known file statistics policy.
    pub(crate) const UNKNOWN_COMMIT: i64 = 4;
}

/// The live adds at `snapshot`'s version, with their identity, size and DV, reconstructed by the
/// newest-action-wins replay that the scan and checkpoint plans share.
pub(crate) fn live_adds(snapshot: &Snapshot, engine: &dyn Engine) -> KernelResult<PlanBuilder> {
    let actions = ActionSet {
        live_adds: true,
        ..Default::default()
    };
    MetadataPlanner::new(
        snapshot.log_segment(),
        actions,
        /* use_compactions */ false,
    )
    .with_add_fields(&FILE_FIELDS)
    .with_stats(StatsOptions::none())
    .with_checkpoint_info(snapshot.checkpoint_info(engine)?)
    .replay()
}

/// `BucketIndex(value, boundaries)` as a CASE WHEN: the largest `i` with `boundaries[i] <= value`,
/// -1 below the first boundary, and NULL for a NULL `value`, as [`CrcRowsBuilder`] bins files. A
/// binary search of nested CASE WHENs, so each row is compared about log2(buckets) times.
///
/// [`CrcRowsBuilder`]: crate::crc::rows::CrcRowsBuilder
pub(crate) fn bin_expr(value: Expr, boundaries: &[i64]) -> Expr {
    let Some(&first) = boundaries.first() else {
        return null_lit(DataType::LONG);
    };
    Expr::case_when(
        [
            (value.clone().is_null(), null_lit(DataType::LONG)),
            (value.clone().lt(lit(first)), lit(-1i64)),
        ],
        bin_search(&value, boundaries, 0, boundaries.len() - 1),
    )
}

pub(crate) fn invalid_file() -> KernelError {
    KernelError::ChecksumWriteUnsupported(
        "Cannot resolve a CRC to write: a file action has an invalid size or DV".to_owned(),
    )
}

/// An `add` or `remove` with only its identity, size and deletion vector. As in `ADD_SCHEMA`, a
/// deletion vector without a cardinality fails the read.
fn file_action_field(name: &str) -> StructField {
    StructField::nullable(
        name,
        StructType::new_unchecked([
            StructField::nullable(fields::PATH, DataType::STRING),
            StructField::nullable(fields::SIZE, DataType::LONG),
            StructField::nullable(
                fields::DELETION_VECTOR,
                DeletionVectorDescriptor::to_schema(),
            ),
        ]),
    )
}

/// The bucket of a non-NULL `value` at or above the first boundary, among buckets `low..=high`.
fn bin_search(value: &Expr, boundaries: &[i64], low: usize, high: usize) -> Expr {
    if low >= high {
        return lit(low as i64);
    }
    let middle = (low + high).div_ceil(2);
    Expr::case_when(
        [(
            value.clone().ge(lit(boundaries[middle])),
            bin_search(value, boundaries, middle, high),
        )],
        bin_search(value, boundaries, low, middle - 1),
    )
}
