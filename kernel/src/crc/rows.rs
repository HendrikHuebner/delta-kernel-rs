//! The live state of a table version as file cells and live non-file actions, and the [`Crc`]
//! built from it.
//!
//! A [`FileCell`] counts the live files of one file-size bin and one deleted-record bin. One set of
//! cells yields both histograms and every file total. The checkpoint replay folds the checkpoint's
//! live files into cells with [`CrcRowsBuilder`]; the declarative CRC plans compute them with an
//! aggregate. [`CrcRows::into_crc`] builds the CRC from either.
//!
//! ```text
//! sizeBin | dvBin | files | bytes | deletedRows
//! --------+-------+-------+-------+------------
//!       0 |  NULL |     1 |    30 |        NULL      one file of 30 bytes without a DV
//!       1 |     1 |     2 | 18500 |          10      two files with DVs of 1..9 deleted rows
//! ```
//!
//! A NULL size bin is a file without a size, a NULL DV bin a file without a DV, and bin -1 a
//! negative size or cardinality.

use std::collections::BTreeMap;
use std::collections::hash_map::{Entry, HashMap};

use super::{
    Crc, DeletedRecordCountsHistogram, DomainMetadataState, FileSizeHistogram, FileStats,
    FileStatsState, SetTransactionState,
};
use crate::actions::{DomainMetadata, Metadata, Protocol, SetTransaction};
use crate::table_features::TableFeature;
use crate::{KernelError, KernelResult, Version};

/// The files of one file-size bin and one deleted-record bin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FileCell {
    /// The file-size bin, NULL for files without a size, -1 for a negative size.
    pub(crate) size_bin: Option<i64>,
    /// The deleted-record bin, NULL for files without a DV, -1 for a negative cardinality.
    pub(crate) dv_bin: Option<i64>,
    pub(crate) files: i64,
    /// The sum of the files' sizes, NULL when none has one.
    pub(crate) bytes: Option<i64>,
    /// The sum of the files' DV cardinalities, NULL when none has a DV.
    pub(crate) deleted_rows: Option<i64>,
}

impl FileCell {
    /// Why the cell's files make the file statistics invalid: a missing or negative size, or a
    /// negative cardinality.
    pub(crate) fn invalid_file_stats(&self) -> Option<&'static str> {
        if self.size_bin.is_none_or(|bin| bin < 0) {
            Some("a live file has a missing or negative size")
        } else if self.dv_bin == Some(-1) {
            Some("a live file has a deletion vector with a negative cardinality")
        } else {
            None
        }
    }
}

/// The file cells and live non-file actions of a table version. Transactions or domains that are
/// `None` are unknown, and the CRC omits them.
#[derive(Debug, Default)]
pub(crate) struct CrcRows {
    pub(crate) files: Vec<FileCell>,
    pub(crate) set_transactions: Option<Vec<SetTransaction>>,
    pub(crate) domain_metadata: Option<Vec<DomainMetadata>>,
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
        let mut crc = Crc {
            version,
            metadata,
            protocol,
            in_commit_timestamp_opt: in_commit_timestamp,
            set_transaction_state: match self.set_transactions {
                Some(txns) => SetTransactionState::try_complete(txns)?,
                None => SetTransactionState::Partial(HashMap::new()),
            },
            domain_metadata_state: match self.domain_metadata {
                Some(domains) => DomainMetadataState::try_complete(
                    domains.into_iter().filter(|domain| !domain.is_removed()),
                )?,
                None => DomainMetadataState::Partial(HashMap::new()),
            },
            ..Default::default()
        };
        if let Some(reason) = self.files.iter().find_map(FileCell::invalid_file_stats) {
            crc.file_stats_state = FileStatsState::Indeterminate {
                unsupported_operation: None,
                invalid_file_stats: Some(reason.to_owned()),
            };
            return Ok(crc);
        }
        let mut histogram =
            FileSizeHistogram::create_empty_with_boundaries(size_boundaries.to_vec())?;
        let mut dv_histogram = vec![0i64; DeletedRecordCountsHistogram::BIN_BOUNDARIES.len()];
        let (mut num_files, mut table_size_bytes) = (0i64, 0i64);
        let (mut num_dvs, mut deleted_rows) = (0i64, 0i64);
        for cell in &self.files {
            let bytes = bin_sum(cell.bytes)?;
            add_checked(
                bin_slot(&mut histogram.file_counts, cell.size_bin)?,
                cell.files,
            )?;
            add_checked(bin_slot(&mut histogram.total_bytes, cell.size_bin)?, bytes)?;
            add_checked(&mut num_files, cell.files)?;
            add_checked(&mut table_size_bytes, bytes)?;
            // A file without a DV counts in deleted-record bin 0, but not as a DV.
            add_checked(
                bin_slot(&mut dv_histogram, Some(cell.dv_bin.unwrap_or(0)))?,
                cell.files,
            )?;
            if cell.dv_bin.is_some() {
                add_checked(&mut num_dvs, cell.files)?;
                add_checked(&mut deleted_rows, bin_sum(cell.deleted_rows)?)?;
            }
        }
        crc.file_stats_state = FileStatsState::Complete(FileStats {
            num_files,
            table_size_bytes,
            file_size_histogram: Some(histogram),
        });
        if track_dv {
            crc.num_deletion_vectors_opt = Some(num_dvs);
            crc.num_deleted_records_opt = Some(deleted_rows);
            crc.deleted_record_counts_histogram_opt =
                Some(DeletedRecordCountsHistogram::try_new(dv_histogram)?);
        }
        Ok(crc)
    }
}

/// Folds live files, transactions and domains into [`CrcRows`]. The first action per transaction
/// or domain wins, so callers add them newest first.
#[derive(Debug)]
pub(crate) struct CrcRowsBuilder {
    size_boundaries: Vec<i64>,
    files: BTreeMap<(Option<i64>, Option<i64>), FileCell>,
    set_transactions: HashMap<String, SetTransaction>,
    domain_metadata: HashMap<String, DomainMetadata>,
}

impl CrcRowsBuilder {
    pub(crate) fn new(size_boundaries: Vec<i64>) -> Self {
        Self {
            size_boundaries,
            files: BTreeMap::new(),
            set_transactions: HashMap::new(),
            domain_metadata: HashMap::new(),
        }
    }

    /// Adds a live file with `size` bytes and a DV of `cardinality` deleted rows, if it has one.
    pub(crate) fn add_file(
        &mut self,
        size: Option<i64>,
        cardinality: Option<i64>,
    ) -> KernelResult<()> {
        let size_bin = size.map(|size| bin_index(&self.size_boundaries, size));
        let dv_bin = cardinality.map(|cardinality| {
            if cardinality < 0 {
                -1
            } else {
                DeletedRecordCountsHistogram::bin_index(cardinality) as i64
            }
        });
        let cell = self.files.entry((size_bin, dv_bin)).or_insert(FileCell {
            size_bin,
            dv_bin,
            files: 0,
            bytes: None,
            deleted_rows: None,
        });
        add_checked(&mut cell.files, 1)?;
        if let Some(size) = size {
            add_checked(cell.bytes.get_or_insert(0), size)?;
        }
        if let Some(cardinality) = cardinality {
            add_checked(cell.deleted_rows.get_or_insert(0), cardinality)?;
        }
        Ok(())
    }

    pub(crate) fn add_set_transaction(&mut self, txn: SetTransaction) {
        if let Entry::Vacant(entry) = self.set_transactions.entry(txn.app_id.clone()) {
            entry.insert(txn);
        }
    }

    pub(crate) fn add_domain_metadata(&mut self, domain: DomainMetadata) {
        if let Entry::Vacant(entry) = self.domain_metadata.entry(domain.domain().to_owned()) {
            entry.insert(domain);
        }
    }

    pub(crate) fn build(self) -> CrcRows {
        CrcRows {
            files: self.files.into_values().collect(),
            set_transactions: Some(self.set_transactions.into_values().collect()),
            domain_metadata: Some(self.domain_metadata.into_values().collect()),
        }
    }
}

/// Whether a CRC of a table with `protocol` and `metadata` records deletion vector statistics: the
/// table supports deletion vectors and enables them.
pub(crate) fn tracks_dv_stats(protocol: &Protocol, metadata: &Metadata) -> bool {
    protocol.has_table_feature(&TableFeature::DeletionVectors)
        && metadata.parse_table_properties().enable_deletion_vectors == Some(true)
}

/// The bin of `value` among sorted `boundaries`, whose first is 0: the largest `i` with
/// `boundaries[i] <= value`, or -1 for a negative value.
fn bin_index(boundaries: &[i64], value: i64) -> i64 {
    boundaries.partition_point(|boundary| *boundary <= value) as i64 - 1
}

pub(crate) fn overflow() -> KernelError {
    KernelError::ChecksumWriteUnsupported(
        "Cannot resolve a CRC to write: the table's file statistics overflow".to_owned(),
    )
}

/// Adds `value` to `total`, failing on overflow.
pub(crate) fn add_checked(total: &mut i64, value: i64) -> KernelResult<()> {
    *total = total.checked_add(value).ok_or_else(overflow)?;
    Ok(())
}

/// A bin's sum, 0 when the bin has none. A negative sum of non-negative values means it wrapped.
pub(crate) fn bin_sum(sum: Option<i64>) -> KernelResult<i64> {
    match sum {
        Some(sum) if sum < 0 => Err(overflow()),
        sum => Ok(sum.unwrap_or(0)),
    }
}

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
    #[case::at_first(&[0, 20, 30], 0, 0)]
    #[case::at_boundary(&[0, 20, 30], 20, 1)]
    #[case::between(&[0, 20, 30], 25, 1)]
    #[case::beyond_last(&[0, 20, 30], 99, 2)]
    #[case::negative(&[0, 1, 10], -1, -1)]
    fn bin_index_is_the_largest_boundary_at_or_below(
        #[case] boundaries: &[i64],
        #[case] value: i64,
        #[case] expected: i64,
    ) {
        assert_eq!(bin_index(boundaries, value), expected);
    }

    #[test]
    fn builder_bins_files_by_size_and_deleted_records() {
        let mut builder = CrcRowsBuilder::new(vec![0, 100]);
        builder.add_file(Some(10), None).unwrap();
        builder.add_file(Some(30), Some(4)).unwrap();
        builder.add_file(Some(20), None).unwrap();
        builder.add_file(Some(150), Some(0)).unwrap();
        builder.add_file(None, None).unwrap();
        let cell = |size_bin, dv_bin, files, bytes, deleted_rows| FileCell {
            size_bin,
            dv_bin,
            files,
            bytes,
            deleted_rows,
        };
        assert_eq!(
            builder.build().files,
            [
                cell(None, None, 1, None, None),
                cell(Some(0), None, 2, Some(30), None),
                cell(Some(0), Some(1), 1, Some(30), Some(4)),
                cell(Some(1), Some(0), 1, Some(150), Some(0)),
            ]
        );
    }

    fn crc_of(builder: CrcRowsBuilder) -> Crc {
        builder
            .build()
            .into_crc(
                1,
                Protocol::default(),
                Metadata::default(),
                None,
                &[0, 100],
                true,
            )
            .unwrap()
    }

    #[test]
    fn cells_sum_into_both_histograms() {
        let mut builder = CrcRowsBuilder::new(vec![0, 100]);
        builder.add_file(Some(10), None).unwrap();
        builder.add_file(Some(30), Some(4)).unwrap();
        builder.add_file(Some(150), Some(0)).unwrap();
        let crc = crc_of(builder);
        let stats = crc.file_stats().unwrap();
        assert_eq!((stats.num_files, stats.table_size_bytes), (3, 190));
        let histogram = stats.file_size_histogram.as_ref().unwrap();
        assert_eq!(histogram.file_counts, [2, 1]);
        assert_eq!(histogram.total_bytes, [40, 150]);
        assert_eq!(crc.num_deletion_vectors_opt, Some(2));
        assert_eq!(crc.num_deleted_records_opt, Some(4));
        // The file without a DV and the DV with 0 deleted rows fall in bin 0.
        let dv_histogram = crc.deleted_record_counts_histogram_opt.unwrap();
        assert_eq!(&dv_histogram.deleted_record_counts[..2], [2, 1]);
    }

    #[rstest]
    #[case::negative_size(Some(-1), None, "missing or negative size")]
    #[case::missing_size(None, None, "missing or negative size")]
    #[case::negative_cardinality(Some(10), Some(-2), "negative cardinality")]
    fn invalid_files_make_file_stats_indeterminate(
        #[case] size: Option<i64>,
        #[case] cardinality: Option<i64>,
        #[case] reason: &str,
    ) {
        let mut builder = CrcRowsBuilder::new(vec![0, 100]);
        builder.add_file(size, cardinality).unwrap();
        let crc = crc_of(builder);
        assert!(matches!(
            crc.file_stats_state,
            FileStatsState::Indeterminate {
                invalid_file_stats: Some(ref invalid),
                ..
            } if invalid.contains(reason)
        ));
    }
}
