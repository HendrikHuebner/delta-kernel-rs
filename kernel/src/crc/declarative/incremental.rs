//! The incremental CRC: aggregates the file actions of the commit files after a base CRC into
//! cells, which [`into_crc_delta`] turns into a [`CrcDelta`] for [`Crc::apply`].
//!
//! The plan reads the commits in one scan and one aggregate without joins. The cells are grouped
//! by commit version, and each commit's `commitInfo` operation is a row of its own, so
//! [`into_crc_delta`] applies each commit's file statistics policy as Kernel's log replay does: it
//! skips the adds of operations that only re-add files and the removes of deletion vector
//! tombstones. The plan returns at most 2 × 97 × 12 file cells per commit, and usually a few.
//! Like log replay, it trusts that every remove names a live file with its size.
//!
//! A commit with file actions and an operation without a known file statistics policy, or without
//! a `commitInfo`, makes the file statistics indeterminate, as in log replay. The plan doesn't
//! read transactions or domains, so the CRC omits them.
//!
//! [`commit_file_stats`] aggregates a declarative commit's own file actions the same way.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use super::cells::{self, Cell, KIND, cells_plan, input_schema};
use super::common::{ACTION_SCHEMA, invalid_file, kind};
use super::{CrcTarget, default_size_boundaries};
use crate::action_reconciliation::plan::VERSION;
use crate::actions::{ADD_NAME, COMMIT_INFO_NAME, REMOVE_NAME, fields};
use crate::crc::file_stats::{
    APPLY_ALL_OPERATIONS, FileStatsPolicy, IGNORE_ADDS_OPERATIONS, IGNORE_REMOVES_OPERATIONS,
};
use crate::crc::rows::tracks_dv_stats;
use crate::crc::{Crc, CrcDelta, FileStatsDelta};
use crate::expressions::{Expression as Expr, Predicate, Scalar, col, lit, null_lit};
use crate::path::ParsedLogPath;
use crate::plans::ir::nodes::{RelationRef, ScanFile};
use crate::plans::{Plan, PlanBuilder, PlanExecutor};
use crate::schema::{DataType, SchemaRef, StructType};
use crate::{KernelError, KernelResult, Version};

/// [`ACTION_SCHEMA`] plus `commitInfo.operation` and the version tag.
static TAIL_SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| {
    let operation = StructType::new_unchecked([crate::schema::StructField::nullable(
        fields::OPERATION,
        DataType::STRING,
    )]);
    Arc::new(StructType::new_unchecked(
        ACTION_SCHEMA.fields().cloned().chain([
            crate::schema::StructField::nullable(COMMIT_INFO_NAME, operation),
            crate::schema::StructField::nullable(VERSION, DataType::LONG),
        ]),
    ))
});

/// The plan that aggregates `commits`, the commit files right after `base`, in ascending order
/// without gaps.
pub(crate) fn plan(base: &Crc, commits: &[ParsedLogPath]) -> KernelResult<Plan> {
    validate_commits(base.version, commits)?;
    let files = commits
        .iter()
        .map(|commit| {
            Ok(ScanFile {
                meta: commit.location.clone(),
                file_constants: vec![Scalar::Long(commit.version_as_i64()?)],
            })
        })
        .collect::<KernelResult<Vec<_>>>()?;
    // TODO: Cache each commit file's operation, keyed by its path, filled by `commit_policies`
    // and by Kernel's own commits. For cached commits, drop the ignored adds and removes with
    // `version IN (...)` filters before `cells_plan`, and group them by a NULL version so the
    // output stays bounded. Skip a cached commit's file when nothing in it counts.
    let actions = tag(
        PlanBuilder::scan_json(files, &[VERSION], TAIL_SCHEMA.clone())?,
        Some(col!(VERSION)),
        Some(col!(COMMIT_INFO_NAME, fields::OPERATION)),
    )?;
    cells_plan(actions, true, &size_boundaries(base))?.build()
}

/// Advances `base` to `target` over `commits`: runs [`plan`] on `executor`, builds the delta with
/// [`into_crc_delta`] and applies it.
pub(crate) fn build_crc(
    executor: &dyn PlanExecutor,
    base: &Crc,
    target: &CrcTarget,
    commits: &[ParsedLogPath],
) -> KernelResult<Crc> {
    if commits.last().map(|commit| commit.version) != Some(target.version) {
        return Err(KernelError::internal_error(format!(
            "the incremental CRC's commits don't end at version {}",
            target.version
        )));
    }
    let cells = cells::execute(executor, plan(base, commits)?, true)?;
    let delta = into_crc_delta(cells, base, target)?;
    Ok(base.clone().apply(delta, target.version))
}

/// The [`CrcDelta`] of the commits after `base` whose file actions aggregate to `cells`, ending at
/// `target`.
///
/// Fails on a file action with a negative size or DV cardinality and on an add without a size. A
/// remove without a size, or an operation without a known policy, makes the delta not
/// incremental-safe.
pub(crate) fn into_crc_delta(
    cells: Vec<Cell>,
    base: &Crc,
    target: &CrcTarget,
) -> KernelResult<CrcDelta> {
    let mut safe = true;
    let mut unsupported_operation = None;
    let mut invalid_file_stats = None;
    let policies = commit_policies(&cells)?;
    let (mut added, mut removed) = (vec![], vec![]);
    for cell in cells.into_iter().filter(Cell::is_file) {
        let version = cell
            .version
            .ok_or_else(|| KernelError::internal_error("a CRC file cell has no commit version"))?;
        let (policy, operation) = policies.get(&version).map_or(
            (FileStatsPolicy::Unsupported, None),
            |(policy, operation)| (*policy, operation.as_deref()),
        );
        match policy {
            FileStatsPolicy::IgnoreAdds if cell.kind == kind::ADD => continue,
            FileStatsPolicy::IgnoreRemoves if cell.kind == kind::REMOVE => continue,
            FileStatsPolicy::Unsupported => {
                safe = false;
                if unsupported_operation.is_none() {
                    unsupported_operation = operation.map(str::to_owned);
                }
                continue;
            }
            FileStatsPolicy::ApplyAll
            | FileStatsPolicy::IgnoreAdds
            | FileStatsPolicy::IgnoreRemoves => {}
        }
        if cell.file.size_bin == Some(-1) || cell.file.dv_bin == Some(-1) {
            return Err(invalid_file());
        }
        if cell.file.size_bin.is_none() {
            if cell.kind == kind::ADD {
                return Err(invalid_file());
            }
            // Only a remove may omit its size, which leaves the file statistics indeterminate.
            safe = false;
            invalid_file_stats = Some("a remove has no size".to_owned());
            continue;
        }
        if cell.kind == kind::ADD {
            added.push(cell.file);
        } else {
            removed.push(cell.file);
        }
    }
    let base_boundaries = base
        .file_stats()
        .and_then(|stats| stats.file_size_histogram())
        .map(|histogram| histogram.sorted_bin_boundaries());
    let mut file_stats = FileStatsDelta::try_from_cells(&added, &removed, base_boundaries)?;
    if !tracks_base_dv_stats(base, target) {
        file_stats.deletion_vector_stats = None;
    }
    Ok(CrcDelta {
        file_stats,
        protocol: Some(target.protocol.clone()),
        metadata: Some(target.metadata.clone()),
        domain_metadata_unknown: true,
        set_transactions_unknown: true,
        in_commit_timestamp: target.in_commit_timestamp,
        is_incremental_safe: safe,
        unsupported_operation,
        invalid_file_stats,
        ..Default::default()
    })
}

/// The file statistics of a declarative commit's `actions`, in the commit schema, with a net
/// histogram over `bin_boundaries` when given. Every add and remove counts: the committing
/// transaction decides whether its operation is incremental-safe. Fails on a file action with a
/// missing or negative size or a negative DV cardinality.
pub(crate) fn commit_file_stats(
    executor: &dyn PlanExecutor,
    actions: &RelationRef,
    bin_boundaries: Option<&[i64]>,
) -> KernelResult<FileStatsDelta> {
    let actions = tag(PlanBuilder::relation_source(actions.clone()), None, None)?;
    let boundaries = bin_boundaries.map_or_else(default_size_boundaries, <[i64]>::to_vec);
    let plan = cells_plan(actions, false, &boundaries)?.build()?;
    let (mut added, mut removed) = (vec![], vec![]);
    for cell in cells::execute(executor, plan, false)? {
        if cell.file.invalid_file_stats().is_some() {
            return Err(invalid_file());
        }
        if cell.kind == kind::ADD {
            added.push(cell.file);
        } else {
            removed.push(cell.file);
        }
    }
    FileStatsDelta::try_from_cells(&added, &removed, Some(&boundaries))
}

/// Checks that `commits` start right after `base_version` and have no gaps.
fn validate_commits(base_version: Version, commits: &[ParsedLogPath]) -> KernelResult<()> {
    if commits.is_empty() {
        return Err(KernelError::ChecksumWriteUnsupported(format!(
            "Cannot advance the CRC at version {base_version}: no commits after it"
        )));
    }
    for (expected, commit) in (base_version + 1..).zip(commits) {
        if commit.version != expected {
            return Err(KernelError::ChecksumWriteUnsupported(format!(
                "Cannot advance the CRC at version {base_version}: expected commit {expected}, \
                 got {}",
                commit.version
            )));
        }
    }
    Ok(())
}

/// `relation`'s file actions as plan rows of [`input_schema`]: `kind`, the file action's `size`
/// and DV `cardinality`, the `commitInfo` `operation`, and `version` when given. Rows of other
/// actions are dropped. Without an `operation`, as for a declarative commit's actions, no row is
/// a commit.
fn tag(
    relation: PlanBuilder,
    version: Option<Expr>,
    operation: Option<Expr>,
) -> KernelResult<PlanBuilder> {
    let known = [
        IGNORE_ADDS_OPERATIONS,
        IGNORE_REMOVES_OPERATIONS,
        APPLY_ALL_OPERATIONS,
    ]
    .concat();
    let mut cases = vec![
        (col!(ADD_NAME, fields::PATH).is_not_null(), lit(kind::ADD)),
        (
            col!(REMOVE_NAME, fields::PATH).is_not_null(),
            lit(kind::REMOVE),
        ),
    ];
    if let Some(operation) = &operation {
        cases.push((is_one_of(operation, &known), lit(kind::COMMIT)));
        cases.push((operation.clone().is_not_null(), lit(kind::UNKNOWN_COMMIT)));
    }
    let per_commit = version.is_some();
    let mut values = vec![
        Expr::case_when(cases, null_lit(DataType::LONG)),
        Expr::coalesce([
            col!(ADD_NAME, fields::SIZE),
            col!(REMOVE_NAME, fields::SIZE),
        ]),
        Expr::coalesce([
            col!(ADD_NAME, fields::DELETION_VECTOR, fields::CARDINALITY),
            col!(REMOVE_NAME, fields::DELETION_VECTOR, fields::CARDINALITY),
        ]),
        operation.unwrap_or_else(|| null_lit(DataType::STRING)),
    ];
    values.extend(version);
    relation
        .project(Expr::struct_from(values), input_schema(per_commit))?
        .filter(col!(KIND).is_not_null())
}

/// Each commit's file statistics policy and operation, from its `commitInfo` row. A commit
/// without one has no entry.
// TODO: Record these operations in the commit operation cache (see `plan`), and sum the cells of
// cached commits, which have no version and were filtered in the plan, without a policy.
fn commit_policies(
    cells: &[Cell],
) -> KernelResult<HashMap<Version, (FileStatsPolicy, Option<String>)>> {
    let mut policies = HashMap::new();
    for cell in cells
        .iter()
        .filter(|cell| matches!(cell.kind, kind::COMMIT | kind::UNKNOWN_COMMIT))
    {
        let version = cell
            .version
            .ok_or_else(|| KernelError::internal_error("a CRC commit cell has no version"))?;
        let policy = match (cell.kind, cell.operation.as_deref()) {
            (kind::COMMIT, Some(operation)) => FileStatsPolicy::for_operation(operation),
            _ => FileStatsPolicy::Unsupported,
        };
        policies.insert(version, (policy, cell.operation.clone()));
    }
    Ok(policies)
}

/// Whether `value` equals one of `options`. An empty list matches nothing.
fn is_one_of(value: &Expr, options: &[&str]) -> Predicate {
    Predicate::or_from(options.iter().map(|option| value.clone().eq(lit(*option))))
}

/// The file-size bin boundaries of `base`'s histogram, or the default ones.
fn size_boundaries(base: &Crc) -> Vec<i64> {
    base.file_stats()
        .and_then(|stats| stats.file_size_histogram())
        .map(|histogram| histogram.sorted_bin_boundaries().to_vec())
        .unwrap_or_else(default_size_boundaries)
}

/// Whether the delta advances DV statistics: when the table tracks them at `target` and `base`
/// has any of them for [`Crc::apply`] to advance.
fn tracks_base_dv_stats(base: &Crc, target: &CrcTarget) -> bool {
    tracks_dv_stats(&target.protocol, &target.metadata)
        && (base.num_deletion_vectors_opt.is_some()
            || base.num_deleted_records_opt.is_some()
            || base.deleted_record_counts_histogram_opt.is_some())
}
