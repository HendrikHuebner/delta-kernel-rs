//! CRC computation with declarative plans.
//!
//! [`full_crc`] computes the CRC at a snapshot's version from the live files, transactions and
//! domains of the newest-action-wins replay that the scan and checkpoint plans share.
//! [`incremental_crc`] advances an existing CRC over the commits after it, aggregating their adds
//! and removes per bin as Kernel's log replay does. [`full_crc_plan`] and [`incremental_crc_plan`]
//! return the plans without running them. Protocol, metadata and the in-commit timestamp come from
//! the snapshot.
//!
//! The plans sum file sizes and DV cardinalities with `Sum`, so the plan executor's `Sum` must fail
//! on LONG overflow. Kernel checks every total it adds up from the plan's rows, but cannot detect a
//! sum that an executor wrapped back to a non-negative value.

mod bins;
mod common;
mod full;
mod incremental;
#[cfg(test)]
mod tests;

use crate::crc::Crc;
use crate::path::ParsedLogPath;
use crate::plans::Plan;
use crate::snapshot::{ChecksumWriteResult, Snapshot};
use crate::{Engine, KernelError, KernelResult, Result};

/// The plan that returns the per-bin rows and live non-file actions of the full CRC at
/// `snapshot`'s version.
pub fn full_crc_plan(snapshot: &Snapshot, engine: &dyn Engine) -> KernelResult<Plan> {
    full::plan(snapshot, engine)
}

/// The full CRC at `snapshot`'s version: runs [`full_crc_plan`] on the engine's plan executor and
/// sums its rows. A live file with a missing or negative size or cardinality makes the file stats
/// [`Indeterminate`](crate::crc::FileStatsState::Indeterminate) with the reason. Fails when a total
/// overflows.
pub fn full_crc(snapshot: &Snapshot, engine: &dyn Engine) -> KernelResult<Crc> {
    full::build_crc(snapshot, engine)
}

/// The plan that aggregates the commits after `base`'s version. Fails unless `base` is older than
/// `snapshot`.
pub fn incremental_crc_plan(snapshot: &Snapshot, base: &Crc) -> KernelResult<Plan> {
    incremental::plan_for_base(snapshot, base)
}

/// Advances `base` to `snapshot`'s version by running [`incremental_crc_plan`]. Returns `base`
/// unchanged when it is already at `snapshot`'s version, and fails when a total overflows.
pub fn incremental_crc(snapshot: &Snapshot, engine: &dyn Engine, base: &Crc) -> KernelResult<Crc> {
    incremental::build_crc(snapshot, engine, base)
}

/// Writes `crc` as the CRC file of `snapshot`'s version. Never replaces a CRC file: returns
/// [`ChecksumWriteResult::AlreadyExists`] when the snapshot lists one or another writer creates it
/// first.
pub fn write_crc(
    snapshot: &Snapshot,
    engine: &dyn Engine,
    crc: &Crc,
) -> Result<ChecksumWriteResult> {
    if crc.version != snapshot.version() {
        return Err(KernelError::internal_error(format!(
            "Cannot write the CRC of version {} as the CRC of version {}",
            crc.version,
            snapshot.version()
        ))
        .into());
    }
    let listed = &snapshot.log_segment().listed.latest_crc_file;
    if listed
        .as_ref()
        .is_some_and(|file| file.version == snapshot.version())
    {
        return Ok(ChecksumWriteResult::AlreadyExists);
    }
    snapshot
        .table_configuration()
        .ensure_read_write_supported()?;
    let path = ParsedLogPath::new_crc(snapshot.table_root(), snapshot.version())?;
    match super::try_write_crc_file(engine, &path.location, crc) {
        Ok(_) => Ok(ChecksumWriteResult::Written),
        Err(KernelError::FileAlreadyExists(_)) => Ok(ChecksumWriteResult::AlreadyExists),
        Err(error) => Err(error.into()),
    }
}
