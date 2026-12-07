//! Helpers shared by the full and incremental CRC plans.

use std::sync::LazyLock;

use crate::action_reconciliation::calculate_transaction_expiration_timestamp;
use crate::action_reconciliation::plan::MetadataPlanner;
use crate::action_reconciliation::plan::action_set::ActionSet;
use crate::actions::deletion_vector::DeletionVectorDescriptor;
use crate::actions::{
    ADD_NAME, DOMAIN_METADATA_FIELD, DOMAIN_METADATA_NAME, REMOVE_NAME, SET_TRANSACTION_FIELD,
    SET_TRANSACTION_NAME, SetTransaction, fields,
};
use crate::expressions::{Expression as Expr, Predicate, col, lit, null_lit};
use crate::plans::PlanBuilder;
use crate::scan::StatsOptions;
use crate::schema::{DataType, SchemaRef, StructField, StructType, ToSchema as _, lazy_schema_ref};
use crate::snapshot::Snapshot;
use crate::{Engine, KernelError, KernelResult};

/// The `add` fields the CRC reads: file identity, size and DV cardinality.
const FILE_FIELDS: [&str; 3] = [fields::PATH, fields::SIZE, fields::DELETION_VECTOR];

/// The actions the incremental CRC reads from the tail: file identity, size and DV cardinality, and
/// the whole `txn` and `domainMetadata` actions.
pub(crate) static ACTION_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    (file_action_field(ADD_NAME)),
    (file_action_field(REMOVE_NAME)),
    (&SET_TRANSACTION_FIELD),
    (&DOMAIN_METADATA_FIELD),
};

/// The live actions at `snapshot`'s version: one row per live add, transaction and domain, with
/// the `add`, `txn` and `domainMetadata` columns. Reconstructed by the newest-action-wins replay
/// that the scan and checkpoint plans share, then filtered by retention as the checkpoint plan
/// does, so the CRC reconciles and expires actions exactly as checkpoints do.
pub(crate) fn live_actions(snapshot: &Snapshot, engine: &dyn Engine) -> KernelResult<PlanBuilder> {
    let expiration = calculate_transaction_expiration_timestamp(snapshot.table_properties())?;
    let actions = ActionSet {
        live_adds: true,
        transactions: true,
        domain_metadata: true,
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
    .replay()?
    // Retention follows replay, so expired transactions and removed domains still hide older
    // actions with the same key.
    .filter(non_content_retention_predicate(expiration))
}

pub(crate) fn is_file_action() -> Predicate {
    Predicate::or(
        col!(ADD_NAME, fields::PATH).is_not_null(),
        col!(REMOVE_NAME, fields::PATH).is_not_null(),
    )
}

pub(crate) fn is_non_file_action() -> Predicate {
    Predicate::or(
        col!(SET_TRANSACTION_NAME, fields::APP_ID).is_not_null(),
        col!(DOMAIN_METADATA_NAME, fields::DOMAIN).is_not_null(),
    )
}

/// The index of the bin of `value` among `boundaries`: the number of boundaries after the first
/// that are at most `value`. NULL when `value` is NULL; values below the first boundary fall in
/// bin 0. A binary search of nested CASE WHENs, so each row is compared about log2(bins) times.
pub(crate) fn bin_expr(value: Expr, boundaries: &[i64]) -> Expr {
    let last_bin = boundaries.len().saturating_sub(1);
    Expr::case_when(
        [(value.clone().is_null(), null_lit(DataType::LONG))],
        bin_search(&value, boundaries, 0, last_bin),
    )
}

/// `relation` reduced to the LONG `columns`. The reference executor filters a CASE's whole input
/// batch at every branch, so the bins are computed over this narrow relation, not the action rows.
pub(crate) fn long_columns(
    relation: PlanBuilder,
    columns: &[(&str, Expr)],
) -> KernelResult<PlanBuilder> {
    relation.project(
        Expr::struct_from(columns.iter().map(|(_, expr)| expr.clone())),
        StructType::new_unchecked(
            columns
                .iter()
                .map(|(name, _)| StructField::nullable(*name, DataType::LONG)),
        ),
    )
}

/// 1 when `predicate` is TRUE, else 0.
pub(crate) fn indicator(predicate: Predicate) -> Expr {
    Expr::case_when([(predicate, lit(1i64))], lit(0i64))
}

/// Whether the CRC records deletion vector statistics. See [`rows::tracks_dv_stats`].
///
/// [`rows::tracks_dv_stats`]: crate::crc::rows::tracks_dv_stats
pub(crate) fn tracks_dv_stats(snapshot: &Snapshot) -> bool {
    let config = snapshot.table_configuration();
    crate::crc::rows::tracks_dv_stats(config.protocol(), config.metadata())
}

pub(crate) fn invalid_file() -> KernelError {
    unsupported("a live file has an invalid size or DV")
}

/// Whether a deleted-record-bin row has a negative DV cardinality.
pub(crate) fn has_invalid_cardinality(min_cardinality: Option<i64>) -> bool {
    min_cardinality.is_some_and(|min| min < 0)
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

/// Keeps every action except expired transactions and removed domains. A transaction expires when
/// its `lastUpdated` is at or before `txn_cutoff`, or missing, as in Delta's
/// `InMemoryLogReplay.getTransactions`. The same predicate as the checkpoint plan's; share it once
/// that plan exposes it.
fn non_content_retention_predicate(txn_cutoff: Option<i64>) -> Predicate {
    let txn_retained = match txn_cutoff {
        Some(cutoff) => Predicate::or(
            col!(SET_TRANSACTION_NAME, fields::APP_ID).is_null(),
            col!(SET_TRANSACTION_NAME, fields::LAST_UPDATED).gt(lit(cutoff)),
        ),
        None => Predicate::TRUE,
    };
    Predicate::and(
        txn_retained,
        Expr::coalesce([col!(DOMAIN_METADATA_NAME, fields::REMOVED), lit(false)]).eq(lit(false)),
    )
}

/// Whether `txn` survives retention with cutoff `txn_cutoff`, as in
/// [`non_content_retention_predicate`]. Unlike [`SetTransaction::is_expired`], a transaction
/// without `lastUpdated` expires.
pub(crate) fn is_retained(txn: &SetTransaction, txn_cutoff: Option<i64>) -> bool {
    txn_cutoff.is_none_or(|cutoff| txn.last_updated.is_some_and(|updated| updated > cutoff))
}

/// The bin of a non-NULL `value` among bins `low..=high`.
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

fn unsupported(reason: &str) -> KernelError {
    KernelError::ChecksumWriteUnsupported(format!("Cannot resolve a CRC to write: {reason}"))
}
