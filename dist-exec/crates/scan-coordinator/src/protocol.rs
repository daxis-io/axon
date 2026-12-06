//! Fail-closed reader-protocol check.
//!
//! The coordinator only plans scans whose read semantics every Milestone 1 leaf implements. The
//! kernel can read more than that, so this check runs on the resolved snapshot before the scan is
//! built and rejects every reader feature that is not explicitly allowed.

use crate::PlanError;

/// Reader features whose read semantics are safe to fan out to Milestone 1 leaves.
///
/// | Feature | Why it is safe |
/// |---|---|
/// | `deletionVectors` | The coordinator ships each file's exact DV descriptor; leaves apply it to file-relative row positions before filtering and aggregation. |
/// | `columnMapping` | The task carries the physical read schema (physical names and `parquet.field.id`s), the logical schema, the mapping mode and a kernel transform that renames physical columns to logical ones. |
/// | `timestampNtz` | Introduces only a column type (`timestamp_ntz`). Parquet stores it as an unadjusted INT64 timestamp; partition values of this type arrive pre-parsed as kernel literals inside the transform. No log or row semantics change. |
/// | `v2Checkpoint` | Changes only the checkpoint layout (top-level checkpoint plus sidecars). Log replay happens once, in the coordinator, through the kernel; leaves never read the log. |
/// | `vacuumProtocolCheck` | Constrains VACUUM writers only. It has no read semantics. |
///
/// Everything else is rejected, notably `typeWidening(-preview)` (leaves would have to widen
/// physical types per file), `variantType*`, `variantShredding*`, `geospatial`,
/// `catalogManaged`/`catalogOwned-preview` (commit discovery requires a catalog) and any unknown
/// feature.
pub const SUPPORTED_READER_FEATURES: &[&str] = &[
    "columnMapping",
    "deletionVectors",
    "timestampNtz",
    "v2Checkpoint",
    "vacuumProtocolCheck",
];

/// Reader versions the coordinator understands. Version 1 has no reader features, version 2
/// implies `columnMapping`, and version 3 lists its features explicitly.
const MAX_READER_VERSION: i32 = 3;

/// Checks a protocol against [`SUPPORTED_READER_FEATURES`] and returns the effective reader
/// features, sorted and deduplicated: the explicit list for reader version 3, `columnMapping` for
/// version 2 and nothing for version 1.
pub(crate) fn effective_reader_features(
    min_reader_version: i32,
    reader_features: Option<&[String]>,
) -> Result<Vec<String>, PlanError> {
    let mut features: Vec<String> = match min_reader_version {
        1 => Vec::new(),
        2 => vec!["columnMapping".to_string()],
        MAX_READER_VERSION => reader_features.unwrap_or_default().to_vec(),
        other => {
            return Err(PlanError::UnsupportedFeature {
                feature: format!("minReaderVersion={other}"),
                reason: format!("only reader versions 1..={MAX_READER_VERSION} are supported"),
            })
        }
    };
    features.sort();
    features.dedup();
    if let Some(feature) = features
        .iter()
        .find(|f| !SUPPORTED_READER_FEATURES.contains(&f.as_str()))
    {
        return Err(PlanError::UnsupportedFeature {
            feature: feature.clone(),
            reason: "reader feature is not in the Milestone 1 leaf allowlist".to_string(),
        });
    }
    Ok(features)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn features(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn legacy_versions() {
        assert!(effective_reader_features(1, None).unwrap().is_empty());
        assert_eq!(
            effective_reader_features(2, None).unwrap(),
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
    }

    #[test]
    fn rejects_unknown_and_unsupported_features() {
        for bad in [
            "typeWidening",
            "typeWidening-preview",
            "variantType",
            "geospatial",
            "catalogManaged",
            "someFutureFeature",
        ] {
            let listed = features(&["deletionVectors", bad]);
            match effective_reader_features(3, Some(&listed)) {
                Err(PlanError::UnsupportedFeature { feature, .. }) => assert_eq!(feature, bad),
                other => panic!("{bad}: expected UnsupportedFeature, got {other:?}"),
            }
        }
    }

    #[test]
    fn rejects_unknown_reader_versions() {
        for version in [0, 4, -1] {
            assert!(matches!(
                effective_reader_features(version, None),
                Err(PlanError::UnsupportedFeature { .. })
            ));
        }
    }
}
