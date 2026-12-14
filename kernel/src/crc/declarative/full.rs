//! The full CRC: aggregates the live adds of the newest-action-wins replay into file cells, which
//! [`CrcRows::into_crc`] sums into the CRC with protocol, metadata and the in-commit timestamp
//! from the snapshot, as for the CRC Kernel builds from a checkpoint.

use super::cells::{self, cells_plan, input_schema};
use super::common::{kind, live_adds};
use super::{CrcTarget, default_size_boundaries};
use crate::actions::{ADD_NAME, fields};
use crate::crc::Crc;
use crate::crc::rows::{CrcRows, tracks_dv_stats};
use crate::expressions::{Expression as Expr, col, lit, null_lit};
use crate::plans::Plan;
use crate::schema::DataType;
use crate::snapshot::Snapshot;
use crate::utils::require;
use crate::{Engine, KernelError, KernelResult};

pub(crate) fn plan(snapshot: &Snapshot, engine: &dyn Engine) -> KernelResult<Plan> {
    let segment = snapshot.log_segment();
    if segment.checkpoint_version.is_none() {
        let first = segment.listed.ascending_commit_files.first();
        require!(
            first.is_some_and(|commit| commit.version == 0),
            KernelError::MissingVersion(0)
        );
    }
    let adds = live_adds(snapshot, engine)?.project(
        Expr::struct_from([
            lit(kind::ADD),
            col!(ADD_NAME, fields::SIZE),
            col!(ADD_NAME, fields::DELETION_VECTOR, fields::CARDINALITY),
            null_lit(DataType::STRING),
        ]),
        input_schema(false),
    )?;
    cells_plan(adds, false, &default_size_boundaries())?.build()
}

/// The CRC at `snapshot`'s version. A live file with a missing or negative size or cardinality
/// makes the file statistics [`Indeterminate`](crate::crc::FileStatsState::Indeterminate) with the
/// reason. The plan doesn't read transactions or domains, so the CRC omits them.
pub(crate) fn build_crc(snapshot: &Snapshot, engine: &dyn Engine) -> KernelResult<Crc> {
    let executor = engine.require_plan_executor()?;
    let cells = cells::execute(executor.as_ref(), plan(snapshot, engine)?, false)?;
    let target = CrcTarget::from_snapshot(snapshot, engine)?;
    let track_dv = tracks_dv_stats(&target.protocol, &target.metadata);
    let rows = CrcRows {
        files: cells.into_iter().map(|cell| cell.file).collect(),
        set_transactions: None,
        domain_metadata: None,
    };
    let crc = rows.into_crc(
        target.version,
        target.protocol,
        target.metadata,
        target.in_commit_timestamp,
        &default_size_boundaries(),
        track_dv,
    )?;
    crc.validate()?;
    Ok(crc)
}
