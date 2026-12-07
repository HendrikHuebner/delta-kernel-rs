//! The live state of a table version as per-bin file statistics and live non-file actions, and the
//! [`Crc`] built from it. The full CRC plan returns [`CrcRows`]; the checkpoint replay folds the
//! checkpoint's live files into them with [`CrcRowsBuilder`]. Both build the CRC with
//! [`CrcRows::into_crc`].
//!
//! Each row sets exactly one of its columns:
//!
//! ```text
//! sizeBins: {sizeBin, files, bytes, sizedFiles, minSize}            one per non-empty size bin
//! dvBins: {dvBin, dvFiles, dvCount, deletedRows, minCardinality}    one per non-empty DV bin
//! txn: {appId, version, lastUpdated}                                one per live transaction
//! domainMetadata: {domain, configuration, removed}                  one per live domain
//!
//! | sizeBins                | dvBins          | txn                        | domainMetadata |
//! |-------------------------|-----------------|----------------------------|----------------|
//! | {0, 3, 3072, 3, 1000}   | NULL            | NULL                       | NULL           |
//! | NULL                    | {1, 1, 1, 5, 5} | NULL                       | NULL           |
//! | NULL                    | NULL            | {"app", 4, 1700000001000}  | NULL           |
//! ```

use std::collections::BTreeMap;
use std::collections::hash_map::{Entry, HashMap};

#[cfg(feature = "declarative-plans")]
use delta_kernel_derive::TryFromStructRows;
use delta_kernel_derive::{ToSchema, TryFromStructData};

use super::{
    Crc, DeletedRecordCountsHistogram, DomainMetadataState, FileSizeHistogram, FileStats,
    FileStatsState, SetTransactionState,
};
use crate::actions::{DomainMetadata, Metadata, Protocol, SetTransaction};
use crate::table_features::TableFeature;
use crate::{KernelError, KernelResult, Version};

/// Column names of the rows. Each matches a field of [`SizeBin`], [`DvBin`] or [`CrcRows`].
#[cfg_attr(not(feature = "declarative-plans"), allow(dead_code))]
pub(crate) mod columns {
    pub(crate) const SIZE_BIN: &str = "sizeBin";
    pub(crate) const FILES: &str = "files";
    pub(crate) const BYTES: &str = "bytes";
    pub(crate) const SIZED_FILES: &str = "sizedFiles";
    pub(crate) const MIN_SIZE: &str = "minSize";
    pub(crate) const DV_BIN: &str = "dvBin";
    pub(crate) const DV_FILES: &str = "dvFiles";
    pub(crate) const DV_COUNT: &str = "dvCount";
    pub(crate) const DELETED_ROWS: &str = "deletedRows";
    pub(crate) const MIN_CARDINALITY: &str = "minCardinality";
    pub(crate) const SIZE_BINS: &str = "sizeBins";
    pub(crate) const DV_BINS: &str = "dvBins";
}

/// The size statistics of the live files in one file-size bin. `size_bin` is NULL for the files
/// without a size.
#[derive(Debug, Clone, PartialEq, Eq, ToSchema, TryFromStructData)]
pub(crate) struct SizeBin {
    pub(crate) size_bin: Option<i64>,
    pub(crate) files: i64,
    pub(crate) bytes: Option<i64>,
    pub(crate) sized_files: i64,
    pub(crate) min_size: Option<i64>,
}

/// The deleted-record statistics of the live files in one deleted-record bin. A file without a
/// deletion vector falls in bin 0.
#[derive(Debug, Clone, PartialEq, Eq, ToSchema, TryFromStructData)]
pub(crate) struct DvBin {
    pub(crate) dv_bin: Option<i64>,
    pub(crate) dv_files: i64,
    pub(crate) dv_count: i64,
    pub(crate) deleted_rows: Option<i64>,
    pub(crate) min_cardinality: Option<i64>,
}

/// The per-bin file statistics and live non-file actions of a table version.
#[derive(Debug, Default)]
#[cfg_attr(feature = "declarative-plans", derive(TryFromStructRows))]
pub(crate) struct CrcRows {
    pub(crate) size_bins: Vec<SizeBin>,
    pub(crate) dv_bins: Vec<DvBin>,
    pub(crate) txn: Vec<SetTransaction>,
    pub(crate) domain_metadata: Vec<DomainMetadata>,
}

impl CrcRows {
    /// The CRC at `version` of a table whose live state is `self`, with size bins over
    /// `size_boundaries`. Records deletion vector statistics when `track_dv`.
    ///
    /// A live file with a missing or negative size or a negative DV cardinality makes the file
    /// statistics [`Indeterminate`](FileStatsState::Indeterminate) with the reason in
    /// `invalid_file_stats`, since it suggests a corrupted table. Fails when a total overflows.
    /// The CRC is not validated: a caller without the in-commit timestamp sets it afterwards.
    pub(crate) fn into_crc(
        self,
        version: Version,
        protocol: Protocol,
        metadata: Metadata,
        in_commit_timestamp: Option<i64>,
        size_boundaries: &[i64],
        track_dv: bool,
    ) -> KernelResult<Crc> {
        let (file_stats_state, dv_stats) = match self.invalid_file_stats() {
            Some(reason) => (
                FileStatsState::Indeterminate {
                    unsupported_operation: None,
                    invalid_file_stats: Some(reason.to_owned()),
                },
                None,
            ),
            None => (
                FileStatsState::Complete(self.file_stats(size_boundaries)?),
                track_dv.then(|| self.dv_stats()).transpose()?,
            ),
        };
        let (num_dvs, deleted_rows, dv_histogram) = match dv_stats {
            Some((num_dvs, deleted_rows, histogram)) => {
                (Some(num_dvs), Some(deleted_rows), Some(histogram))
            }
            None => (None, None, None),
        };
        Ok(Crc {
            version,
            metadata,
            protocol,
            file_stats_state,
            in_commit_timestamp_opt: in_commit_timestamp,
            set_transaction_state: SetTransactionState::try_complete(self.txn)?,
            domain_metadata_state: DomainMetadataState::try_complete(
                self.domain_metadata
                    .into_iter()
                    .filter(|domain| !domain.is_removed()),
            )?,
            num_deleted_records_opt: deleted_rows,
            num_deletion_vectors_opt: num_dvs,
            deleted_record_counts_histogram_opt: dv_histogram,
            ..Default::default()
        })
    }

    /// Why the live files' statistics are invalid, if they are.
    fn invalid_file_stats(&self) -> Option<&'static str> {
        if self
            .size_bins
            .iter()
            .any(|bin| bin.sized_files != bin.files || bin.min_size.is_none_or(|min| min < 0))
        {
            return Some("a live file has a missing or negative size");
        }
        if self
            .dv_bins
            .iter()
            .any(|bin| bin.min_cardinality.is_some_and(|min| min < 0))
        {
            return Some("a live file has a deletion vector with a negative cardinality");
        }
        None
    }

    fn file_stats(&self, size_boundaries: &[i64]) -> KernelResult<FileStats> {
        let mut histogram =
            FileSizeHistogram::create_empty_with_boundaries(size_boundaries.to_vec())?;
        let (mut num_files, mut table_size_bytes) = (0i64, 0i64);
        for bin in &self.size_bins {
            let bytes = bin_sum(bin.bytes)?;
            add_checked(
                bin_slot(&mut histogram.file_counts, bin.size_bin)?,
                bin.files,
            )?;
            add_checked(bin_slot(&mut histogram.total_bytes, bin.size_bin)?, bytes)?;
            add_checked(&mut num_files, bin.files)?;
            add_checked(&mut table_size_bytes, bytes)?;
        }
        Ok(FileStats {
            num_files,
            table_size_bytes,
            file_size_histogram: Some(histogram),
        })
    }

    fn dv_stats(&self) -> KernelResult<(i64, i64, DeletedRecordCountsHistogram)> {
        let mut counts = vec![0i64; DeletedRecordCountsHistogram::BIN_BOUNDARIES.len()];
        let (mut num_dvs, mut deleted_rows) = (0i64, 0i64);
        for bin in &self.dv_bins {
            add_checked(bin_slot(&mut counts, bin.dv_bin)?, bin.dv_files)?;
            add_checked(&mut num_dvs, bin.dv_count)?;
            add_checked(&mut deleted_rows, bin_sum(bin.deleted_rows)?)?;
        }
        Ok((
            num_dvs,
            deleted_rows,
            DeletedRecordCountsHistogram::try_new(counts)?,
        ))
    }
}

/// Folds live files and non-file actions into [`CrcRows`], binning and aggregating the files as
/// the full CRC plan does.
#[derive(Debug)]
pub(crate) struct CrcRowsBuilder {
    size_boundaries: Vec<i64>,
    size_bins: BTreeMap<Option<i64>, SizeBin>,
    dv_bins: BTreeMap<Option<i64>, DvBin>,
    set_transactions: HashMap<String, SetTransaction>,
    domain_metadata: HashMap<String, DomainMetadata>,
}

impl CrcRowsBuilder {
    /// A builder that bins file sizes over `size_boundaries`.
    pub(crate) fn new(size_boundaries: Vec<i64>) -> Self {
        Self {
            size_boundaries,
            size_bins: BTreeMap::new(),
            dv_bins: BTreeMap::new(),
            set_transactions: HashMap::new(),
            domain_metadata: HashMap::new(),
        }
    }

    /// Adds a live file with `size` and its deletion vector's `cardinality`. Fails when a bin's
    /// total overflows.
    pub(crate) fn add_file(
        &mut self,
        size: Option<i64>,
        cardinality: Option<i64>,
    ) -> KernelResult<()> {
        let size_bin = size.map(|size| bin_index(&self.size_boundaries, size));
        let bin = self.size_bins.entry(size_bin).or_insert(SizeBin {
            size_bin,
            files: 0,
            bytes: None,
            sized_files: 0,
            min_size: None,
        });
        add_checked(&mut bin.files, 1)?;
        if let Some(size) = size {
            add_checked(bin.bytes.get_or_insert(0), size)?;
            add_checked(&mut bin.sized_files, 1)?;
            bin.min_size = Some(bin.min_size.map_or(size, |min| min.min(size)));
        }

        let dv_bin = DeletedRecordCountsHistogram::bin_index(cardinality.unwrap_or(0)) as i64;
        let bin = self.dv_bins.entry(Some(dv_bin)).or_insert(DvBin {
            dv_bin: Some(dv_bin),
            dv_files: 0,
            dv_count: 0,
            deleted_rows: None,
            min_cardinality: None,
        });
        add_checked(&mut bin.dv_files, 1)?;
        if let Some(cardinality) = cardinality {
            add_checked(&mut bin.dv_count, 1)?;
            add_checked(bin.deleted_rows.get_or_insert(0), cardinality)?;
            bin.min_cardinality = Some(
                bin.min_cardinality
                    .map_or(cardinality, |min| min.min(cardinality)),
            );
        }
        Ok(())
    }

    /// Adds a live transaction, unless one with its app ID was added before.
    pub(crate) fn add_set_transaction(&mut self, txn: SetTransaction) {
        if let Entry::Vacant(entry) = self.set_transactions.entry(txn.app_id.clone()) {
            entry.insert(txn);
        }
    }

    /// Adds a domain, unless one with its name was added before.
    pub(crate) fn add_domain_metadata(&mut self, domain: DomainMetadata) {
        if let Entry::Vacant(entry) = self.domain_metadata.entry(domain.domain().to_owned()) {
            entry.insert(domain);
        }
    }

    pub(crate) fn build(self) -> CrcRows {
        CrcRows {
            size_bins: self.size_bins.into_values().collect(),
            dv_bins: self.dv_bins.into_values().collect(),
            txn: self.set_transactions.into_values().collect(),
            domain_metadata: self.domain_metadata.into_values().collect(),
        }
    }
}

/// Whether a CRC records deletion vector statistics: when the table supports deletion vectors and
/// enables them, as Delta computes them only for tables it can write deletion vectors to.
pub(crate) fn tracks_dv_stats(protocol: &Protocol, metadata: &Metadata) -> bool {
    protocol.has_table_feature(&TableFeature::DeletionVectors)
        && metadata.parse_table_properties().enable_deletion_vectors == Some(true)
}

/// The bin of `value` among sorted `boundaries`: the number of boundaries after the first that are
/// at most `value`, so values below the first boundary fall in bin 0. The full CRC plan computes
/// the same bin.
fn bin_index(boundaries: &[i64], value: i64) -> i64 {
    let after_first = boundaries.get(1..).unwrap_or_default();
    after_first.partition_point(|boundary| *boundary <= value) as i64
}

pub(crate) fn overflow() -> KernelError {
    KernelError::ChecksumWriteUnsupported(
        "Cannot resolve a CRC to write: the table's file statistics overflow".to_owned(),
    )
}

/// Adds `value` to `total`. Fails when the sum overflows.
pub(crate) fn add_checked(total: &mut i64, value: i64) -> KernelResult<()> {
    *total = total.checked_add(value).ok_or_else(overflow)?;
    Ok(())
}

/// A per-bin sum of non-negative values, which is negative only when the sum wrapped.
pub(crate) fn bin_sum(sum: Option<i64>) -> KernelResult<i64> {
    match sum {
        Some(sum) if sum < 0 => Err(overflow()),
        sum => Ok(sum.unwrap_or(0)),
    }
}

/// `bins[bin]`. Fails when `bin` is NULL or out of range.
pub(crate) fn bin_slot(bins: &mut [i64], bin: Option<i64>) -> KernelResult<&mut i64> {
    bin.and_then(|bin| usize::try_from(bin).ok())
        .and_then(|bin| bins.get_mut(bin))
        .ok_or_else(|| KernelError::internal_error("CRC bin out of range"))
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case::below_first(&[10, 20, 30], 5, 0)]
    #[case::at_first(&[10, 20, 30], 10, 0)]
    #[case::at_boundary(&[10, 20, 30], 20, 1)]
    #[case::between(&[10, 20, 30], 25, 1)]
    #[case::beyond_last(&[10, 20, 30], 99, 2)]
    #[case::negative(&[0, 1, 10], -1, 0)]
    fn bin_index_counts_boundaries_after_the_first(
        #[case] boundaries: &[i64],
        #[case] value: i64,
        #[case] expected: i64,
    ) {
        assert_eq!(bin_index(boundaries, value), expected);
    }

    #[test]
    fn builder_bins_files_as_the_plan_does() {
        let mut builder = CrcRowsBuilder::new(vec![0, 100]);
        builder.add_file(Some(10), None).unwrap();
        builder.add_file(Some(30), Some(4)).unwrap();
        builder.add_file(Some(150), Some(0)).unwrap();
        builder.add_file(None, None).unwrap();
        let rows = builder.build();
        assert_eq!(
            rows.size_bins,
            [
                SizeBin {
                    size_bin: None,
                    files: 1,
                    bytes: None,
                    sized_files: 0,
                    min_size: None,
                },
                SizeBin {
                    size_bin: Some(0),
                    files: 2,
                    bytes: Some(40),
                    sized_files: 2,
                    min_size: Some(10),
                },
                SizeBin {
                    size_bin: Some(1),
                    files: 1,
                    bytes: Some(150),
                    sized_files: 1,
                    min_size: Some(150),
                },
            ]
        );
        assert_eq!(
            rows.dv_bins,
            [
                DvBin {
                    dv_bin: Some(0),
                    dv_files: 3,
                    dv_count: 1,
                    deleted_rows: Some(0),
                    min_cardinality: Some(0),
                },
                DvBin {
                    dv_bin: Some(1),
                    dv_files: 1,
                    dv_count: 1,
                    deleted_rows: Some(4),
                    min_cardinality: Some(4),
                },
            ]
        );
    }

    #[test]
    fn invalid_files_make_file_stats_indeterminate() {
        let mut negative_size = CrcRowsBuilder::new(vec![0, 100]);
        negative_size.add_file(Some(-1), None).unwrap();
        let mut negative_cardinality = CrcRowsBuilder::new(vec![0, 100]);
        negative_cardinality.add_file(Some(10), Some(-2)).unwrap();
        let mut missing_size = CrcRowsBuilder::new(vec![0, 100]);
        missing_size.add_file(None, None).unwrap();
        for (builder, reason) in [
            (negative_size, "missing or negative size"),
            (negative_cardinality, "negative cardinality"),
            (missing_size, "missing or negative size"),
        ] {
            assert!(
                builder
                    .build()
                    .invalid_file_stats()
                    .is_some_and(|invalid| invalid.contains(reason))
            );
        }
    }
}
