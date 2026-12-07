//! The incremental CRC: advances a base CRC over the tail commits with a plan.
//!
//! The plan reads only the commits after the base and aggregates their adds and removes per
//! file-size bin and per deleted-record bin, separately for adds and removes. It also returns, per
//! commit, the number of file actions and whether its operation has a known file statistics
//! policy, and the newest `txn` and `domainMetadata` per key, tombstones included. Like Kernel's
//! log replay, it ignores the adds of operations that only re-add files and the removes of
//! deletion vector tombstones. Kernel builds the same [`CrcDelta`] its log replay builds and
//! applies it to the base with [`Crc::apply`]. Like log replay, it trusts that every remove names
//! a live file with its size; it does not reconcile files.
//!
//! When the base has DV statistics, [`Crc::apply`] advances them by the tail's net DV changes, as
//! it does for Kernel's log replay.

use std::collections::HashMap;
use std::sync::LazyLock;

use super::bins::{
    CRC_STAT_COLUMNS, columns_named, default_size_boundaries, dv_bins, field_names, size_bins,
};
use super::common::{
    ACTION_SCHEMA, has_invalid_cardinality, indicator, invalid_file, is_file_action,
    is_non_file_action, is_retained, long_columns, tracks_dv_stats,
};
use crate::action_reconciliation::calculate_transaction_expiration_timestamp;
use crate::action_reconciliation::plan::VERSION;
use crate::action_reconciliation::plan::action_set::ACTION_KEY;
use crate::actions::{
    ADD_NAME, COMMIT_INFO_NAME, DOMAIN_METADATA_FIELD, DOMAIN_METADATA_NAME, DomainMetadata,
    REMOVE_NAME, SET_TRANSACTION_FIELD, SET_TRANSACTION_NAME, SetTransaction, fields,
};
use crate::crc::file_stats::{
    APPLY_ALL_OPERATIONS, IGNORE_ADDS_OPERATIONS, IGNORE_REMOVES_OPERATIONS,
};
use crate::crc::rows::{DvBin, SizeBin, add_checked, bin_slot, bin_sum, overflow};
use crate::crc::{
    Crc, CrcDelta, DeletedRecordCountsHistogram, DeletionVectorStatsDelta, FileSizeHistogram,
    FileStatsDelta, SetTransactionState,
};
use crate::engine_data::{GetData, RowVisitor, TypedGetData as _};
use crate::expressions::{
    ColumnName, Expression as Expr, Predicate, Scalar, col, column_name, lit,
};
use crate::plans::ir::nodes::{Agg, ScanFile};
use crate::plans::{Plan, PlanBuilder};
use crate::schema::{
    ColumnNamesAndTypes, DataType, SchemaRef, StructField, ToSchema as _, lazy_schema_ref, schema,
    schema_ref,
};
use crate::snapshot::Snapshot;
use crate::{Engine, KernelError, KernelResult, Version};

const IS_ADD: &str = "is_add";
const FILE_ACTIONS: &str = "file_actions";
const KNOWN_OPS: &str = "known_ops";
const FILE_ACTION: &str = "file_action";
const KNOWN_OP: &str = "known_op";
const ACTION: &str = "action";

static STAT_COLUMNS: LazyLock<Vec<&'static str>> = LazyLock::new(|| {
    [
        &[IS_ADD][..],
        &CRC_STAT_COLUMNS,
        &[VERSION, FILE_ACTIONS, KNOWN_OPS],
    ]
    .concat()
});

static ROW_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    ..(STAT_COLUMNS.iter().map(|name| StructField::nullable(*name, DataType::LONG))),
    (&SET_TRANSACTION_FIELD),
    (&DOMAIN_METADATA_FIELD),
};

/// The LONG statistic columns of the plan's rows, then the `txn` and `domainMetadata` leaves.
static ROW_COLUMNS: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| {
    let mut names: Vec<ColumnName> = STAT_COLUMNS
        .iter()
        .map(|name| ColumnName::new([*name]))
        .collect();
    let mut types = vec![DataType::LONG; names.len()];
    for (action, field, data_type) in [
        (SET_TRANSACTION_NAME, fields::APP_ID, DataType::STRING),
        (SET_TRANSACTION_NAME, fields::VERSION, DataType::LONG),
        (SET_TRANSACTION_NAME, fields::LAST_UPDATED, DataType::LONG),
        (DOMAIN_METADATA_NAME, fields::DOMAIN, DataType::STRING),
        (
            DOMAIN_METADATA_NAME,
            fields::CONFIGURATION,
            DataType::STRING,
        ),
        (DOMAIN_METADATA_NAME, fields::REMOVED, DataType::BOOLEAN),
    ] {
        names.push(ColumnName::new([action, field]));
        types.push(data_type);
    }
    (names, types).into()
});

/// [`ACTION_SCHEMA`] plus `commitInfo.operation` and the version tag.
static TAIL_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    ..(ACTION_SCHEMA.fields().cloned()),
    nullable (COMMIT_INFO_NAME): { nullable (fields::OPERATION): STRING },
    nullable (VERSION): LONG,
};

/// The plan [`build_crc`] runs to advance `base` to `snapshot`'s version.
pub(crate) fn plan_for_base(snapshot: &Snapshot, base: &Crc) -> KernelResult<Plan> {
    let track_dv = tracks_base_dv_stats(snapshot, base);
    plan(snapshot, base.version, &size_boundaries(base), track_dv)
}

/// Advances `base` to `snapshot`'s version over the commits after it.
pub(crate) fn build_crc(snapshot: &Snapshot, engine: &dyn Engine, base: &Crc) -> KernelResult<Crc> {
    if base.version == snapshot.version() {
        return Ok(base.clone());
    }
    let base_histogram = base
        .file_stats()
        .and_then(|stats| stats.file_size_histogram());
    let boundaries = size_boundaries(base);
    let track_dv = tracks_base_dv_stats(snapshot, base);
    let mut rows = RowCollector::default();
    let plan = plan(snapshot, base.version, &boundaries, track_dv)?;
    for batch in engine
        .require_plan_executor()?
        .execute_plan(plan)?
        .into_data()?
    {
        rows.visit_rows_of(batch?.as_ref())?;
    }

    let mut safe = true;
    let (mut adds, mut removes) = (Gross::default(), Gross::default());
    let mut net_histogram = base_histogram
        .map(|_| FileSizeHistogram::create_empty_with_boundaries(boundaries.clone()))
        .transpose()?;
    let mut dv_delta = DvDelta {
        dvs: 0,
        deleted_rows: 0,
        histogram: vec![0; DeletedRecordCountsHistogram::BIN_BOUNDARIES.len()],
    };
    for row in &rows.stats {
        let [
            is_add,
            size_bin,
            files,
            bytes,
            sized,
            min_size,
            dv_bin,
            dv_files,
            dv_count,
            dv_rows,
            min_card,
            version,
            file_actions,
            known_ops,
        ] = row[..]
        else {
            return Err(KernelError::internal_error(
                "wrong number of CRC stat columns",
            ));
        };
        // A commit with file actions needs an operation whose policy is known.
        if version.is_some() && file_actions.unwrap_or(0) > 0 && known_ops.unwrap_or(0) == 0 {
            safe = false;
        }
        let sign = if is_add == Some(1) { 1 } else { -1 };
        if let Some(files) = files {
            if min_size.is_some_and(|min| min < 0) || (sign > 0 && sized != Some(files)) {
                return Err(invalid_file());
            }
            // Only a remove may omit its size, which leaves the file statistics indeterminate.
            if sized != Some(files) {
                safe = false;
                continue;
            }
            let bytes = bin_sum(bytes)?;
            let gross = if sign > 0 { &mut adds } else { &mut removes };
            add_checked(&mut gross.files, files)?;
            add_checked(&mut gross.bytes, bytes)?;
            if let Some(histogram) = net_histogram.as_mut() {
                add_checked(
                    bin_slot(&mut histogram.file_counts, size_bin)?,
                    sign * files,
                )?;
                add_checked(
                    bin_slot(&mut histogram.total_bytes, size_bin)?,
                    sign * bytes,
                )?;
            }
        }
        if let Some(dv_files) = dv_files {
            if has_invalid_cardinality(min_card) {
                return Err(invalid_file());
            }
            add_checked(&mut dv_delta.dvs, sign * dv_count.unwrap_or(0))?;
            add_checked(&mut dv_delta.deleted_rows, sign * bin_sum(dv_rows)?)?;
            add_checked(bin_slot(&mut dv_delta.histogram, dv_bin)?, sign * dv_files)?;
        }
    }
    // `Crc::apply` adds the net totals to the base unchecked.
    if let (true, Some(stats)) = (safe, base.file_stats()) {
        stats
            .num_files
            .checked_add(adds.files - removes.files)
            .ok_or_else(overflow)?;
        stats
            .table_size_bytes
            .checked_add(adds.bytes - removes.bytes)
            .ok_or_else(overflow)?;
    }

    let delta = CrcDelta {
        file_stats: FileStatsDelta {
            gross_add_files: to_u64(adds.files)?,
            gross_remove_files: to_u64(removes.files)?,
            gross_add_bytes: to_u64(adds.bytes)?,
            gross_remove_bytes: to_u64(removes.bytes)?,
            net_histogram,
            deletion_vector_stats: track_dv
                .then(|| {
                    Some(DeletionVectorStatsDelta {
                        net_deletion_vectors: dv_delta.dvs,
                        net_deleted_records: dv_delta.deleted_rows,
                        net_histogram: dv_delta.histogram.try_into().ok()?,
                    })
                })
                .flatten(),
        },
        protocol: Some(snapshot.table_configuration().protocol().clone()),
        metadata: Some(snapshot.table_configuration().metadata().clone()),
        domain_metadata: HashMap::from_iter(
            rows.domain_metadata
                .into_iter()
                .map(|domain| (domain.domain().to_owned(), domain)),
        ),
        set_transactions: HashMap::from_iter(
            rows.set_transactions
                .into_iter()
                .map(|txn| (txn.app_id.clone(), txn)),
        ),
        in_commit_timestamp: snapshot.get_in_commit_timestamp(engine)?,
        #[cfg(feature = "adaptive-metadata-in-dev")]
        last_manifest_commit: None,
        is_incremental_safe: safe,
        unsupported_operation: None,
        invalid_file_stats: None,
    };
    let mut crc = base.clone().apply(delta, snapshot.version());
    // Expire after merging, so that an expired newest transaction still replaces the base's.
    let expiration = calculate_transaction_expiration_timestamp(snapshot.table_properties())?;
    let (SetTransactionState::Complete(transactions) | SetTransactionState::Partial(transactions)) =
        &mut crc.set_transaction_state;
    transactions.retain(|_, txn| is_retained(txn, expiration));

    Ok(crc)
}

pub(crate) fn plan(
    snapshot: &Snapshot,
    base_version: Version,
    size_boundaries: &[i64],
    track_dv: bool,
) -> KernelResult<Plan> {
    if base_version >= snapshot.version() {
        return Err(KernelError::ChecksumWriteUnsupported(format!(
            "Cannot advance the CRC at version {base_version} to version {}: the base must be \
             older than the snapshot",
            snapshot.version()
        )));
    }
    let files = tail_files(snapshot, base_version)?;
    let first = snapshot
        .log_segment()
        .listed
        .ascending_commit_files
        .iter()
        .find(|commit| commit.version > base_version);
    if first.map(|commit| commit.version) != Some(base_version + 1) {
        return Err(KernelError::ChecksumWriteUnsupported(format!(
            "Cannot advance the CRC at version {base_version}: the log segment does not list \
             commit {}",
            base_version + 1
        )));
    }
    let tail = PlanBuilder::scan_json(files, &[VERSION], TAIL_SCHEMA.clone())?;

    // The adds and removes that count, each with its size, DV cardinality and bins.
    let operation = col!(COMMIT_INFO_NAME, fields::OPERATION);
    let versions_of = |operations: &[&str]| -> KernelResult<PlanBuilder> {
        tail.clone()
            .filter(is_one_of(&operation, operations))?
            .project(
                Expr::struct_from([col!(VERSION)]),
                schema_ref! { nullable (VERSION): LONG },
            )
    };
    let adds = tail
        .clone()
        .filter(col!(ADD_NAME, fields::PATH).is_not_null())?
        .anti_join(
            versions_of(IGNORE_ADDS_OPERATIONS)?,
            [column_name!(VERSION)],
            [column_name!(VERSION)],
        )?;
    let removes = tail
        .clone()
        .filter(col!(REMOVE_NAME, fields::PATH).is_not_null())?
        .anti_join(
            versions_of(IGNORE_REMOVES_OPERATIONS)?,
            [column_name!(VERSION)],
            [column_name!(VERSION)],
        )?;
    let file_actions = PlanBuilder::union_all([adds, removes])?;
    let size = Expr::coalesce([
        col!(ADD_NAME, fields::SIZE),
        col!(REMOVE_NAME, fields::SIZE),
    ]);
    let cardinality = Expr::coalesce([
        col!(ADD_NAME, fields::DELETION_VECTOR, fields::CARDINALITY),
        col!(REMOVE_NAME, fields::DELETION_VECTOR, fields::CARDINALITY),
    ]);
    let narrow = long_columns(
        file_actions,
        &[
            (
                IS_ADD,
                indicator(col!(ADD_NAME, fields::PATH).is_not_null()),
            ),
            (fields::SIZE, size),
            (fields::CARDINALITY, cardinality),
        ],
    )?;
    let mut branches = vec![project_onto(
        size_bins(narrow.clone(), &[IS_ADD], size_boundaries)?,
        &with_is_add(&field_names(SizeBin::schema_ref())),
    )?];
    if track_dv {
        branches.push(project_onto(
            dv_bins(narrow, &[IS_ADD])?,
            &with_is_add(&field_names(DvBin::schema_ref())),
        )?);
    }

    // Per commit: its file actions, and whether its operation has a known policy.
    let known = [
        IGNORE_ADDS_OPERATIONS,
        IGNORE_REMOVES_OPERATIONS,
        APPLY_ALL_OPERATIONS,
    ]
    .concat();
    branches.push(project_onto(
        tail.clone()
            .project(
                Expr::struct_from([
                    col!(VERSION),
                    indicator(is_file_action()),
                    indicator(is_one_of(&operation, &known)),
                ]),
                schema_ref! {
                    nullable (VERSION): LONG,
                    nullable (FILE_ACTION): LONG,
                    nullable (KNOWN_OP): LONG,
                },
            )?
            .aggregate_by([column_name!(VERSION)], |aggregate| {
                aggregate
                    .aggregate_as(Agg::sum(column_name!(FILE_ACTION)), FILE_ACTIONS)
                    .aggregate_as(Agg::sum(column_name!(KNOWN_OP)), KNOWN_OPS)
            })?,
        &columns_named(&[VERSION, FILE_ACTIONS, KNOWN_OPS]),
    )?);

    // The newest transaction per app ID and domain per name over the tail, tombstones included.
    let winners = tail
        .filter(is_non_file_action())?
        .project_patch(|patch| {
            patch
                .append(
                    StructField::not_null(
                        ACTION_KEY,
                        schema! {
                            nullable (SET_TRANSACTION_NAME): STRING,
                            nullable (DOMAIN_METADATA_NAME): STRING,
                        },
                    ),
                    Expr::struct_from([
                        col!(SET_TRANSACTION_NAME, fields::APP_ID),
                        col!(DOMAIN_METADATA_NAME, fields::DOMAIN),
                    ]),
                )
                .append(
                    StructField::nullable(
                        ACTION,
                        schema! { (&SET_TRANSACTION_FIELD), (&DOMAIN_METADATA_FIELD) },
                    ),
                    Expr::struct_from([col!(SET_TRANSACTION_NAME), col!(DOMAIN_METADATA_NAME)]),
                )
        })?
        .aggregate_by([column_name!(ACTION_KEY)], |aggregate| {
            aggregate.max_non_null_by(
                column_name!(ACTION),
                column_name!(ACTION_KEY),
                column_name!(VERSION),
            )
        })?;
    branches.push(project_onto(
        winners,
        &[
            (SET_TRANSACTION_NAME, col!(ACTION, SET_TRANSACTION_NAME)),
            (DOMAIN_METADATA_NAME, col!(ACTION, DOMAIN_METADATA_NAME)),
        ],
    )?);
    PlanBuilder::union_all(branches)?.build()
}

/// Gross adds or removes of the tail.
#[derive(Default)]
struct Gross {
    files: i64,
    bytes: i64,
}

/// Net changes of the tail's DV statistics.
struct DvDelta {
    dvs: i64,
    deleted_rows: i64,
    histogram: Vec<i64>,
}

/// The commits after `base_version`, tagged with their version.
fn tail_files(snapshot: &Snapshot, base_version: Version) -> KernelResult<Vec<ScanFile>> {
    snapshot
        .log_segment()
        .listed
        .ascending_commit_files
        .iter()
        .filter(|commit| commit.version > base_version)
        .map(|commit| {
            Ok(ScanFile {
                meta: commit.location.clone(),
                file_constants: vec![Scalar::Long(commit.version_as_i64()?)],
            })
        })
        .collect()
}

fn project_onto(relation: PlanBuilder, exprs: &[(&str, Expr)]) -> KernelResult<PlanBuilder> {
    relation.project_onto(&ROW_SCHEMA, exprs.iter().cloned())
}

/// Collects the plan's rows: the statistic columns of each row in which any is set, and the
/// newest transactions and domains, tombstones included.
#[derive(Default)]
struct RowCollector {
    stats: Vec<Vec<Option<i64>>>,
    set_transactions: Vec<SetTransaction>,
    domain_metadata: Vec<DomainMetadata>,
}

impl RowVisitor for RowCollector {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        ROW_COLUMNS.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        let n = STAT_COLUMNS.len();
        for i in 0..row_count {
            let stats: Vec<Option<i64>> = getters[..n]
                .iter()
                .map(|getter| getter.get_opt(i, "stat"))
                .collect::<KernelResult<_>>()?;
            if stats.iter().any(Option::is_some) {
                self.stats.push(stats);
            }
            if let Some(app_id) = getters[n].get_opt(i, "txn.appId")? {
                let version: i64 = getters[n + 1].get(i, "txn.version")?;
                let last_updated = getters[n + 2].get_opt(i, "txn.lastUpdated")?;
                self.set_transactions
                    .push(SetTransaction::new(app_id, version, last_updated));
            }
            if let Some(domain) = getters[n + 3].get_opt(i, "domainMetadata.domain")? {
                let configuration: String =
                    getters[n + 4].get(i, "domainMetadata.configuration")?;
                let removed: Option<bool> = getters[n + 5].get_opt(i, "domainMetadata.removed")?;
                self.domain_metadata.push(if removed.unwrap_or(false) {
                    DomainMetadata::remove(domain, configuration)
                } else {
                    DomainMetadata::new(domain, configuration)
                });
            }
        }
        Ok(())
    }
}

/// `columns` after the `is_add` key.
fn with_is_add(columns: &[&'static str]) -> Vec<(&'static str, Expr)> {
    columns_named(&[&[IS_ADD], columns].concat())
}

/// Whether `value` equals one of `options`. An empty list matches nothing.
fn is_one_of(value: &Expr, options: &[&str]) -> Predicate {
    Predicate::or_from(options.iter().map(|option| value.clone().eq(lit(*option))))
}

fn to_u64(value: i64) -> KernelResult<u64> {
    u64::try_from(value).map_err(|_| KernelError::internal_error("negative file statistic"))
}

/// The file-size bin boundaries of `base`'s histogram, or the default ones.
fn size_boundaries(base: &Crc) -> Vec<i64> {
    base.file_stats()
        .and_then(|stats| stats.file_size_histogram())
        .map(|histogram| histogram.sorted_bin_boundaries().to_vec())
        .unwrap_or_else(default_size_boundaries)
}

/// Whether the plan aggregates the tail's DV changes: when the table tracks DV statistics and
/// `base` has any of them for [`Crc::apply`] to advance.
fn tracks_base_dv_stats(snapshot: &Snapshot, base: &Crc) -> bool {
    tracks_dv_stats(snapshot)
        && (base.num_deletion_vectors_opt.is_some()
            || base.num_deleted_records_opt.is_some()
            || base.deleted_record_counts_histogram_opt.is_some())
}
