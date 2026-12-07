//! Delta read rules that the coordinator and every leaf apply identically.
//!
//! The coordinator validates a snapshot when it plans; a leaf validates the serialized task it
//! receives. Both ends must reach the same verdict on the same snapshot, so the rules live here
//! once, and each end calls the same function with its own evidence: the coordinator with the
//! kernel's protocol and the file's footer, the leaf with the task and the footer it reads itself.
//!
//! This crate has no kernel dependency, because it is also built for `wasm32-unknown-unknown`.
//! Where kernel has a public check of its own, the caller runs that check first and treats
//! these rules as a further restriction (see the coordinator's `resolve`).

/// Reader features whose read semantics every Axon leaf implements.
///
/// | Feature | Why a leaf can read it |
/// |---|---|
/// | `columnMapping` | The task carries the physical read schema (physical names and `parquet.field.id`s), the logical schema, the mapping mode and a kernel transform that renames physical columns to logical ones. |
/// | `deletionVectors` | The coordinator ships each file's exact DV descriptor; leaves apply it to file-relative row positions before filtering and aggregation. |
/// | `timestampNtz` | Introduces only a column type (`timestamp_ntz`). Parquet stores it as an unadjusted INT64 timestamp; partition values of this type arrive pre-parsed as kernel literals inside the transform. No log or row semantics change. |
/// | `v2Checkpoint` | Changes only the checkpoint layout (top-level checkpoint plus sidecars). Log replay happens once, in the coordinator, through the kernel; leaves never read the log. |
/// | `vacuumProtocolCheck` | Constrains VACUUM writers only. It has no read semantics. |
///
/// Everything else is refused, notably `typeWidening(-preview)` (leaves would have to widen
/// physical types per file), `variantType*`, `variantShredding*`, `geospatial`,
/// `catalogManaged`/`catalogOwned-preview` (commit discovery requires a catalog) and any unknown
/// feature. Sorted.
pub const SUPPORTED_READER_FEATURES: &[&str] = &[
    "columnMapping",
    "deletionVectors",
    "timestampNtz",
    "v2Checkpoint",
    "vacuumProtocolCheck",
];

/// The highest Delta reader version Axon reads. Version 1 has no reader features, version 2
/// implies `columnMapping`, and version 3 lists its features explicitly.
pub const MAX_READER_VERSION: i32 = 3;

/// A reader version or feature outside [`SUPPORTED_READER_FEATURES`] / [`MAX_READER_VERSION`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unsupported reader feature {feature}: {reason}")]
pub struct UnsupportedReaderFeature {
    /// The refused feature name, or `minReaderVersion=<n>`.
    pub feature: String,
    pub reason: String,
}

/// The effective reader features of a protocol: the explicit list for reader version 3,
/// `columnMapping` for version 2 and nothing for version 1, sorted and deduplicated, after
/// checking each against [`SUPPORTED_READER_FEATURES`]. The coordinator puts the result in
/// `TableRefV1::reader_features`.
pub fn effective_reader_features(
    min_reader_version: i32,
    reader_features: Option<&[String]>,
) -> Result<Vec<String>, UnsupportedReaderFeature> {
    let mut features: Vec<String> = match min_reader_version {
        1 => Vec::new(),
        2 => vec!["columnMapping".to_string()],
        MAX_READER_VERSION => reader_features.unwrap_or_default().to_vec(),
        other => {
            return Err(UnsupportedReaderFeature {
                feature: format!("minReaderVersion={other}"),
                reason: format!("only reader versions 1..={MAX_READER_VERSION} are supported"),
            })
        }
    };
    features.sort();
    features.dedup();
    check_reader_features(&features)?;
    Ok(features)
}

/// Checks a task's effective reader features (`TableRefV1::reader_features`) against
/// [`SUPPORTED_READER_FEATURES`]. Leaves run this on every task, so a task that bypassed the
/// coordinator still fails closed.
pub fn check_reader_features<S: AsRef<str>>(
    features: &[S],
) -> Result<(), UnsupportedReaderFeature> {
    match features
        .iter()
        .map(AsRef::as_ref)
        .find(|f| !SUPPORTED_READER_FEATURES.contains(f))
    {
        Some(feature) => Err(UnsupportedReaderFeature {
            feature: feature.to_string(),
            reason: "reader feature is not in Axon's leaf allowlist".to_string(),
        }),
        None => Ok(()),
    }
}

/// A data file whose `add` action contradicts the Delta protocol or its Parquet footer, or whose
/// footer contradicts itself.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FileRowsError {
    #[error("the footer declares {declared} rows but its row groups hold {row_groups}")]
    FooterRows { declared: i64, row_groups: u64 },
    #[error("footer row group {index} has a negative row count {num_rows}")]
    NegativeRowGroupRows { index: usize, num_rows: i64 },
    #[error("footer row counts overflow")]
    RowCountOverflow,
    #[error(
        "stats.numRecords is {num_records} but the file holds {physical_rows} rows \
         (numRecords counts every physical row, deletion-vector deletes included)"
    )]
    NumRecords {
        num_records: u64,
        physical_rows: u64,
    },
    #[error("deletion vector cardinality {cardinality} is negative")]
    NegativeCardinality { cardinality: i64 },
    #[error("deletion vector cardinality {cardinality} exceeds the file's {physical_rows} rows")]
    CardinalityExceedsRows {
        cardinality: i64,
        physical_rows: u64,
    },
}

/// The row-count rule for one data file, with or without a deletion vector.
///
/// `physical_rows` is the sum of the footer's row-group row counts. The Delta protocol
/// ("Per-file Statistics") defines `stats.numRecords` as the number of records **in the data
/// file**, and for a file with a deletion vector it must be "present and accurate ... equal the
/// number of records in the data file, not the valid records in the logical file". So:
///
/// * A present `numRecords` must equal `physical_rows`, whether or not the file has a DV. (Before
///   this rule was shared, the coordinator skipped this check for DV-bearing files while leaves
///   applied it, so a file whose `numRecords` counted only surviving rows planned cleanly and
///   then failed every leaf as corrupt.)
/// * An absent `numRecords` is accepted, with or without a deletion vector, and the footer's rows
///   are used: Axon never relies on the count (task sizing and row positions come from the
///   footer). The protocol makes the count mandatory on a commit's DV-bearing `add`, but a valid
///   checkpoint written with `delta.checkpoint.writeStatsAsJson=false` and
///   `writeStatsAsStruct=false` drops every `stats`, and kernel exposes no signal for where a scan
///   row came from, so an absent count cannot be refused without refusing such tables.
/// * A *present* count must be a valid non-negative integer (the coordinator refuses anything
///   else when it reads the log, because kernel 0.30.1 turns an invalid count into "no stats").
/// * A DV's `cardinality` must lie in `0..=physical_rows`.
///
/// `physical_rows` comes from [`footer_rows`], which the coordinator and leaves both apply to the
/// footer first.
///
/// Callers keep their own checks of row-group offsets and of decoded DV positions against the
/// footer; this rule only reconciles the `add` action with the file.
pub fn check_file_rows(
    num_records: Option<u64>,
    dv_cardinality: Option<i64>,
    physical_rows: u64,
) -> Result<(), FileRowsError> {
    if let Some(num_records) = num_records {
        if num_records != physical_rows {
            return Err(FileRowsError::NumRecords {
                num_records,
                physical_rows,
            });
        }
    }
    if let Some(cardinality) = dv_cardinality {
        let Ok(deleted) = u64::try_from(cardinality) else {
            return Err(FileRowsError::NegativeCardinality { cardinality });
        };
        if deleted > physical_rows {
            return Err(FileRowsError::CardinalityExceedsRows {
                cardinality,
                physical_rows,
            });
        }
    }
    Ok(())
}

/// The physical row count of a Parquet file from its footer: the sum of the row groups' row
/// counts, which must equal the row count the footer itself declares (`FileMetaData.num_rows`).
/// A footer that contradicts itself is refused by the coordinator when it plans and by every
/// leaf that reads the file, with the same verdict.
pub fn footer_rows(
    declared: i64,
    row_groups: impl IntoIterator<Item = i64>,
) -> Result<u64, FileRowsError> {
    let mut total = 0u64;
    for (index, num_rows) in row_groups.into_iter().enumerate() {
        let rows = u64::try_from(num_rows)
            .map_err(|_| FileRowsError::NegativeRowGroupRows { index, num_rows })?;
        total = total
            .checked_add(rows)
            .ok_or(FileRowsError::RowCountOverflow)?;
    }
    if u64::try_from(declared).ok() != Some(total) {
        return Err(FileRowsError::FooterRows {
            declared,
            row_groups: total,
        });
    }
    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn features(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn allowlist_is_sorted_and_unique() {
        let mut sorted = SUPPORTED_READER_FEATURES.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted, SUPPORTED_READER_FEATURES);
    }

    #[test]
    fn legacy_versions() {
        assert!(effective_reader_features(1, None).unwrap().is_empty());
        // Version 1 and 2 ignore any listed features (the protocol forbids listing them).
        assert_eq!(
            effective_reader_features(2, Some(&features(&["typeWidening"]))).unwrap(),
            features(&["columnMapping"])
        );
    }

    #[test]
    fn allowlisted_features_are_sorted_and_deduplicated() {
        let listed = features(&["timestampNtz", "deletionVectors", "deletionVectors"]);
        assert_eq!(
            effective_reader_features(3, Some(&listed)).unwrap(),
            features(&["deletionVectors", "timestampNtz"])
        );
        assert!(effective_reader_features(3, None).unwrap().is_empty());
    }

    #[test]
    fn rejects_unknown_and_unsupported_features_at_both_ends() {
        for bad in [
            "typeWidening",
            "typeWidening-preview",
            "variantType",
            "variantType-preview",
            "variantShredding-preview",
            "geospatial",
            "catalogManaged",
            "catalogOwned-preview",
            "someFutureFeature",
            "",
        ] {
            let listed = features(&["deletionVectors", bad]);
            let planned = effective_reader_features(3, Some(&listed)).unwrap_err();
            assert_eq!(planned.feature, bad);
            let leaf = check_reader_features(&listed).unwrap_err();
            assert_eq!(leaf, planned, "{bad}: both ends refuse it the same way");
        }
        for good in SUPPORTED_READER_FEATURES {
            assert!(check_reader_features(&[good]).is_ok());
        }
    }

    #[test]
    fn rejects_unknown_reader_versions() {
        for version in [0, 4, -1, i32::MAX] {
            let e = effective_reader_features(version, None).unwrap_err();
            assert_eq!(e.feature, format!("minReaderVersion={version}"));
        }
    }

    #[test]
    fn num_records_counts_physical_rows_with_or_without_a_deletion_vector() {
        // Exact or absent, with and without a DV (a checkpoint written without stats keeps the
        // DV and drops the count).
        for (num_records, dv) in [
            (Some(10), None),
            (None, None),
            (Some(10), Some(3)),
            (None, Some(3)),
        ] {
            assert_eq!(
                check_file_rows(num_records, dv, 10),
                Ok(()),
                "{num_records:?} {dv:?}"
            );
        }
        // The case the coordinator used to accept and leaves refused: numRecords counting only
        // the rows the DV keeps.
        assert_eq!(
            check_file_rows(Some(7), Some(3), 10),
            Err(FileRowsError::NumRecords {
                num_records: 7,
                physical_rows: 10
            })
        );
        for num_records in [0, 9, 11, u64::MAX] {
            for dv in [None, Some(0), Some(3)] {
                assert!(
                    matches!(
                        check_file_rows(Some(num_records), dv, 10),
                        Err(FileRowsError::NumRecords { .. })
                    ),
                    "{num_records} {dv:?}"
                );
            }
        }
    }

    #[test]
    fn an_absent_count_falls_back_to_the_footer_with_a_deletion_vector() {
        // The cardinality bound still applies against the footer's rows.
        assert_eq!(check_file_rows(None, Some(0), 10), Ok(()));
        assert_eq!(check_file_rows(None, Some(10), 10), Ok(()));
        assert_eq!(
            check_file_rows(None, Some(11), 10),
            Err(FileRowsError::CardinalityExceedsRows {
                cardinality: 11,
                physical_rows: 10
            })
        );
        assert_eq!(
            check_file_rows(None, Some(-1), 10),
            Err(FileRowsError::NegativeCardinality { cardinality: -1 })
        );
    }

    #[test]
    fn footer_rows_must_match_the_declared_count() {
        assert_eq!(footer_rows(10, [4, 6]), Ok(10));
        assert_eq!(footer_rows(0, []), Ok(0));
        assert_eq!(
            footer_rows(11, [4, 6]),
            Err(FileRowsError::FooterRows {
                declared: 11,
                row_groups: 10
            })
        );
        assert_eq!(
            footer_rows(-1, []),
            Err(FileRowsError::FooterRows {
                declared: -1,
                row_groups: 0
            })
        );
        assert_eq!(
            footer_rows(10, [11, -1]),
            Err(FileRowsError::NegativeRowGroupRows {
                index: 1,
                num_rows: -1
            })
        );
        assert_eq!(
            footer_rows(0, [i64::MAX, i64::MAX, i64::MAX]),
            Err(FileRowsError::RowCountOverflow)
        );
    }

    #[test]
    fn deletion_vector_cardinality_fits_the_file() {
        assert_eq!(check_file_rows(Some(0), Some(0), 0), Ok(()));
        assert_eq!(check_file_rows(Some(10), Some(10), 10), Ok(()));
        assert_eq!(
            check_file_rows(Some(10), Some(11), 10),
            Err(FileRowsError::CardinalityExceedsRows {
                cardinality: 11,
                physical_rows: 10
            })
        );
        assert_eq!(
            check_file_rows(Some(10), Some(-1), 10),
            Err(FileRowsError::NegativeCardinality { cardinality: -1 })
        );
    }
}
