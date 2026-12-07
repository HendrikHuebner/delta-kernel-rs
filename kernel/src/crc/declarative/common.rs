//! Helpers shared by the full and incremental CRC plans.

use crate::action_reconciliation::calculate_transaction_expiration_timestamp;
use crate::action_reconciliation::plan::MetadataPlanner;
use crate::action_reconciliation::plan::action_set::ActionSet;
use crate::actions::{DOMAIN_METADATA_NAME, SET_TRANSACTION_NAME, fields};
use crate::expressions::{Expression as Expr, Predicate, col, lit, null_lit};
use crate::plans::PlanBuilder;
use crate::scan::StatsOptions;
use crate::schema::{DataType, StructField, StructType};
use crate::snapshot::Snapshot;
use crate::{Engine, KernelResult};

/// The `add` fields the CRC reads: file identity, size and DV cardinality.
const FILE_FIELDS: [&str; 3] = [fields::PATH, fields::SIZE, fields::DELETION_VECTOR];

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

/// Whether the CRC records deletion vector statistics. See [`rows::tracks_dv_stats`].
///
/// [`rows::tracks_dv_stats`]: crate::crc::rows::tracks_dv_stats
pub(crate) fn tracks_dv_stats(snapshot: &Snapshot) -> bool {
    let config = snapshot.table_configuration();
    crate::crc::rows::tracks_dv_stats(config.protocol(), config.metadata())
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
