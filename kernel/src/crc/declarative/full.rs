//! The full CRC: the plan returns the [`CrcRows`] of [`bins`](super::bins), and
//! [`CrcRows::into_crc`] builds the CRC from them with protocol, metadata and the in-commit
//! timestamp from the snapshot, as Kernel's checkpoint replay does.

use super::bins::crc_rows_plan;
use super::common::{live_actions, tracks_dv_stats};
use crate::actions::{ADD_NAME, fields};
use crate::crc::Crc;
use crate::crc::rows::CrcRows;
use crate::expressions::col;
use crate::plans::{Plan, PlanExecutorExt as _};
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
    let live = live_actions(snapshot, engine)?;
    let add_path = col!(ADD_NAME, fields::PATH);
    crc_rows_plan(
        live.clone().filter(add_path.clone().is_not_null())?,
        live.filter(add_path.is_null())?,
        tracks_dv_stats(snapshot),
    )?
    .build()
}

pub(crate) fn build_crc(snapshot: &Snapshot, engine: &dyn Engine) -> KernelResult<Crc> {
    let rows: CrcRows = engine
        .require_plan_executor()?
        .execute_plan_into(plan(snapshot, engine)?)?;
    let config = snapshot.table_configuration();
    let crc = rows.into_crc(
        snapshot.version(),
        config.protocol().clone(),
        config.metadata().clone(),
        snapshot.get_in_commit_timestamp(engine)?,
        &super::bins::default_size_boundaries(),
        tracks_dv_stats(snapshot),
    )?;
    crc.validate()?;
    Ok(crc)
}
