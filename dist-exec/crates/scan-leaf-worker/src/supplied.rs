//! The private supplied-bytes envelope: the wire contract a trusted private adapter uses to hand
//! one authorized, bounded, exact managed snapshot to the scan leaf.
//!
//! This module is pure (no Worker APIs) so every refusal rule is tested natively. It runs before
//! scan admission, so a request that fails here never takes the single scan slot:
//!
//! * **Authentication** is the adapter secret header, checked by the Worker before this module
//!   runs. It proves who called. It grants no authority over bytes.
//! * **Authority** is the adapter's own read of the accepted managed snapshot. This module checks
//!   that the envelope is internally consistent with that read: its snapshot key names the task's
//!   snapshot version, and its objects are exactly the task's data files, each with the declared
//!   length and SHA-256.
//! * **Execution** still goes through the public [`execute_supplied_task_v1`], which re-runs the
//!   library's own binding check after admission. This module never calls the raw binder.
//!
//! The envelope has no bearer, token or Flow credential field; unknown fields are refused. Object
//! entries use Arco's bundle shape (`path`, `byte_size`, `sha256`, `data_base64`), so the adapter
//! passes through the data-file entries of the bundle unchanged. Log entries are not part of the
//! scan, so the adapter omits them.
use std::collections::{BTreeMap, BTreeSet};

use axon_scan_leaf::{Bytes, SuppliedFile, SuppliedLimits};
use axon_scan_task::location::TableRoot;
use axon_scan_task::{DvStorageTypeV1, ScanTaskV1};
use base64::Engine as _;
use serde::Deserialize;
use sha2::{Digest, Sha256};

use crate::pure::Rejection;

/// The header carrying `PRIVATE_ADAPTER_SECRET`. Distinct from the public `LEAF_SHARED_SECRET`.
pub const ADAPTER_SECRET_HEADER: &str = "x-axon-private-adapter-secret";
/// Room for the task JSON, schemas and object metadata beyond the base64 payload.
pub const ENVELOPE_ALLOWANCE_BYTES: usize = 1024 * 1024;

/// Length of the canonical padded base64 encoding of `bytes` bytes.
pub fn base64_len(bytes: u64) -> u64 {
    bytes.div_ceil(3) * 4
}

/// The largest request body the private route reads: the base64 form of the byte budget plus the
/// allowance. The body is refused before it is read past this bound.
pub fn max_body_bytes(max_total_bytes: u64) -> usize {
    usize::try_from(base64_len(max_total_bytes))
        .unwrap_or(usize::MAX)
        .saturating_add(ENVELOPE_ALLOWANCE_BYTES)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    task: serde_json::Value,
    snapshot: SnapshotWire,
    objects: Vec<ObjectWire>,
}

/// The accepted managed snapshot the adapter read, by its exact key.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SnapshotWire {
    catalog_id: String,
    table_id: String,
    snapshot_id: String,
    delta_version: u64,
}

/// One data object, in Arco's bundle shape.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ObjectWire {
    path: String,
    byte_size: u64,
    sha256: String,
    data_base64: String,
}

/// An envelope that passed every pre-admission check. Binding and execution happen after
/// admission, through the public executor.
pub struct Admitted {
    pub task: ScanTaskV1,
    pub files: Vec<SuppliedFile>,
}

fn refuse(status: u16, code: &'static str) -> Rejection {
    Rejection::new(status, code)
}

/// Checks one envelope against `limits` and returns the task and its exact objects.
///
/// Every refusal here happens before admission, so a refused request never occupies the scan slot.
pub fn check(json: &str, limits: SuppliedLimits) -> Result<Admitted, Rejection> {
    let envelope: Envelope =
        serde_json::from_str(json).map_err(|_| refuse(400, "invalid_supplied_envelope"))?;

    if envelope
        .task
        .get("contract_version")
        .and_then(|v| v.as_u64())
        != Some(1)
    {
        return Err(refuse(400, "unsupported_contract_version"));
    }
    let task: ScanTaskV1 =
        serde_json::from_value(envelope.task).map_err(|_| refuse(400, "invalid_task_json"))?;
    task.validate()
        .map_err(|_| refuse(400, "invalid_task_json"))?;

    let snapshot = &envelope.snapshot;
    if !is_id(&snapshot.catalog_id)
        || !is_id(&snapshot.table_id)
        || parse_digest(&snapshot.snapshot_id).is_none()
    {
        return Err(refuse(400, "invalid_supplied_envelope"));
    }
    if snapshot.delta_version != task.table.snapshot_version {
        return Err(refuse(409, "supplied_snapshot_mismatch"));
    }

    // Count and declared size bounds come before any base64 is decoded.
    if envelope.objects.len() > limits.max_files {
        return Err(refuse(413, "supplied_limit_exceeded"));
    }
    let mut declared: u64 = 0;
    for object in &envelope.objects {
        declared = declared
            .checked_add(object.byte_size)
            .filter(|total| *total <= limits.max_total_bytes)
            .ok_or_else(|| refuse(413, "supplied_limit_exceeded"))?;
        if object.data_base64.len() as u64 != base64_len(object.byte_size) {
            return Err(refuse(422, "supplied_binding_mismatch"));
        }
    }

    // The bundle carries data files only. An external deletion vector has no object in it, so the
    // task cannot be served from this snapshot.
    for file in &task.files {
        if let Some(dv) = &file.deletion_vector {
            if dv.storage_type != DvStorageTypeV1::Inline {
                return Err(refuse(400, "unsupported_task_shape"));
            }
        }
    }
    let root = TableRoot::parse(&task.table.root_uri)
        .map_err(|_| refuse(400, "unsupported_task_shape"))?;
    let mut expected: BTreeMap<String, u64> = BTreeMap::new();
    for file in &task.files {
        let location = root
            .resolve_file(&file.path)
            .map_err(|_| refuse(400, "unsupported_task_shape"))?
            .url;
        if expected.insert(location, file.size).is_some() {
            return Err(refuse(400, "unsupported_task_shape"));
        }
    }

    let mut seen = BTreeSet::new();
    let mut files = Vec::with_capacity(envelope.objects.len());
    for object in envelope.objects {
        let sha256 =
            parse_digest(&object.sha256).ok_or_else(|| refuse(400, "invalid_supplied_envelope"))?;
        let location = root
            .resolve_file(&object.path)
            .map_err(|_| refuse(422, "supplied_binding_mismatch"))?
            .url;
        let size = *expected
            .get(&location)
            .ok_or_else(|| refuse(422, "supplied_binding_mismatch"))?;
        if !seen.insert(location.clone()) || object.byte_size != size {
            return Err(refuse(422, "supplied_binding_mismatch"));
        }
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(&object.data_base64)
            .map_err(|_| refuse(422, "supplied_binding_mismatch"))?;
        if bytes.len() as u64 != object.byte_size || Sha256::digest(&bytes).as_slice() != sha256 {
            return Err(refuse(422, "supplied_binding_mismatch"));
        }
        files.push(SuppliedFile {
            location,
            size: object.byte_size,
            sha256,
            bytes: Bytes::from(bytes),
        });
    }
    if seen.len() != expected.len() {
        return Err(refuse(422, "supplied_binding_mismatch"));
    }
    Ok(Admitted { task, files })
}

/// A lowercase 64-hex SHA-256 digest.
fn parse_digest(value: &str) -> Option<[u8; 32]> {
    let bytes = value.as_bytes();
    if bytes.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for (slot, pair) in out.iter_mut().zip(bytes.chunks_exact(2)) {
        *slot = (nibble(pair[0])? << 4) | nibble(pair[1])?;
    }
    Some(out)
}

fn nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    }
}

/// A catalog or table identifier: short, non-empty, ASCII alphanumerics and hyphens.
fn is_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    /// A valid one-file version 1 task over the object `part.parquet` (100 bytes, snapshot 4).
    const PLAIN: &str = include_str!("../../scan-task/tests/fixtures/plain.json");

    fn limits() -> SuppliedLimits {
        SuppliedLimits::default()
    }

    fn digest(bytes: &[u8]) -> String {
        Sha256::digest(bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect()
    }

    fn object(path: &str, bytes: &[u8]) -> Value {
        json!({
            "path": path,
            "byte_size": bytes.len(),
            "sha256": digest(bytes),
            "data_base64": base64::engine::general_purpose::STANDARD.encode(bytes),
        })
    }

    fn snapshot(delta_version: u64) -> Value {
        json!({
            "catalog_id": "11111111-2222-4333-8444-555555555555",
            "table_id": "66666666-7777-4888-8999-aaaaaaaaaaaa",
            "snapshot_id": "a".repeat(64),
            "delta_version": delta_version,
        })
    }

    fn task() -> Value {
        serde_json::from_str(PLAIN).unwrap()
    }

    fn envelope(task: Value, snapshot: Value, objects: Vec<Value>) -> String {
        json!({"task": task, "snapshot": snapshot, "objects": objects}).to_string()
    }

    fn good_object() -> Value {
        object("part.parquet", &[7u8; 100])
    }

    fn refused(json: &str, limits: SuppliedLimits) -> Rejection {
        match check(json, limits) {
            Ok(_) => panic!("envelope was admitted but must be refused"),
            Err(rejection) => rejection,
        }
    }

    fn assert_refused(json: &str, status: u16, code: &str) {
        let rejection = refused(json, limits());
        assert_eq!(
            (rejection.status, rejection.code),
            (status, code),
            "wrong refusal for {json}"
        );
    }

    #[test]
    fn exact_objects_with_matching_digests_are_admitted() {
        let admitted = check(
            &envelope(task(), snapshot(4), vec![good_object()]),
            limits(),
        )
        .unwrap_or_else(|r| panic!("refused: {} {}", r.status, r.code));
        assert_eq!(admitted.files.len(), 1);
        assert_eq!(admitted.files[0].location, "s3://bucket/table/part.parquet");
        assert_eq!(admitted.files[0].size, 100);
        assert_eq!(admitted.files[0].bytes.len(), 100);
    }

    #[test]
    fn a_missing_data_object_is_refused() {
        assert_refused(
            &envelope(task(), snapshot(4), vec![]),
            422,
            "supplied_binding_mismatch",
        );
    }

    #[test]
    fn an_extra_or_duplicate_object_is_refused() {
        let extra = object("other.parquet", &[1u8; 4]);
        assert_refused(
            &envelope(task(), snapshot(4), vec![good_object(), extra]),
            422,
            "supplied_binding_mismatch",
        );
        assert_refused(
            &envelope(task(), snapshot(4), vec![good_object(), good_object()]),
            422,
            "supplied_binding_mismatch",
        );
    }

    #[test]
    fn a_wrong_digest_or_length_is_refused() {
        let mut wrong_digest = good_object();
        wrong_digest["sha256"] = json!("0".repeat(64));
        assert_refused(
            &envelope(task(), snapshot(4), vec![wrong_digest]),
            422,
            "supplied_binding_mismatch",
        );

        let mut wrong_size = good_object();
        wrong_size["byte_size"] = json!(99);
        assert_refused(
            &envelope(task(), snapshot(4), vec![wrong_size]),
            422,
            "supplied_binding_mismatch",
        );

        let mut truncated = good_object();
        truncated["data_base64"] = json!("AAAA");
        assert_refused(
            &envelope(task(), snapshot(4), vec![truncated]),
            422,
            "supplied_binding_mismatch",
        );
    }

    #[test]
    fn a_corrupt_byte_with_the_right_length_is_refused() {
        let mut bytes = [7u8; 100];
        let digest_of_good = digest(&bytes);
        bytes[50] ^= 1;
        let mut corrupt = object("part.parquet", &bytes);
        corrupt["sha256"] = json!(digest_of_good);
        assert_refused(
            &envelope(task(), snapshot(4), vec![corrupt]),
            422,
            "supplied_binding_mismatch",
        );
    }

    #[test]
    fn a_wrong_snapshot_is_refused_and_a_missing_one_is_a_bad_envelope() {
        assert_refused(
            &envelope(task(), snapshot(3), vec![good_object()]),
            409,
            "supplied_snapshot_mismatch",
        );
        let without_snapshot = json!({"task": task(), "objects": [good_object()]}).to_string();
        assert_refused(&without_snapshot, 400, "invalid_supplied_envelope");
        let bad_digest = {
            let mut s = snapshot(4);
            s["snapshot_id"] = json!("NOT-A-DIGEST");
            envelope(task(), s, vec![good_object()])
        };
        assert_refused(&bad_digest, 400, "invalid_supplied_envelope");
    }

    #[test]
    fn credentials_and_unknown_fields_are_refused_by_name() {
        let with_token = json!({
            "task": task(),
            "snapshot": snapshot(4),
            "objects": [good_object()],
            "flow_bearer": "secret",
        })
        .to_string();
        assert_refused(&with_token, 400, "invalid_supplied_envelope");

        let with_extra_object_field = {
            let mut o = good_object();
            o["reader_lease_ref"] = json!("pin_x");
            envelope(task(), snapshot(4), vec![o])
        };
        assert_refused(&with_extra_object_field, 400, "invalid_supplied_envelope");
    }

    #[test]
    fn only_contract_version_one_is_accepted() {
        let mut v2 = task();
        v2["contract_version"] = json!(2);
        assert_refused(
            &envelope(v2, snapshot(4), vec![good_object()]),
            400,
            "unsupported_contract_version",
        );
    }

    #[test]
    fn declared_sizes_are_bounded_before_decoding() {
        let tight = SuppliedLimits {
            max_files: 1,
            max_total_bytes: 99,
        };
        let json = envelope(task(), snapshot(4), vec![good_object()]);
        assert_eq!(refused(&json, tight).status, 413);

        let no_files = SuppliedLimits {
            max_files: 0,
            max_total_bytes: 1 << 20,
        };
        assert_eq!(refused(&json, no_files).status, 413);

        let mut huge = good_object();
        huge["byte_size"] = json!(u64::MAX);
        let json = envelope(task(), snapshot(4), vec![huge]);
        assert_eq!(refused(&json, limits()).status, 413);
    }

    #[test]
    fn malformed_json_and_digests_are_bad_envelopes() {
        assert_refused("{", 400, "invalid_supplied_envelope");
        let mut bad_sha = good_object();
        bad_sha["sha256"] = json!("A".repeat(64));
        assert_refused(
            &envelope(task(), snapshot(4), vec![bad_sha]),
            400,
            "invalid_supplied_envelope",
        );
    }

    #[test]
    fn external_deletion_vectors_cannot_be_served_from_the_bundle() {
        let mut t = task();
        t["files"][0]["deletion_vector"] = json!({
            "storage_type": "u",
            "path_or_inline_dv": "ab",
            "offset": null,
            "size_in_bytes": 1,
            "cardinality": 0,
        });
        assert_eq!(
            refused(&envelope(t, snapshot(4), vec![good_object()]), limits()).status,
            400
        );
    }

    #[test]
    fn the_body_bound_follows_the_byte_budget() {
        assert!(max_body_bytes(16 * 1024 * 1024) >= 22_369_624);
        assert!(max_body_bytes(16 * 1024 * 1024) < 24 * 1024 * 1024);
        assert_eq!(base64_len(0), 0);
        assert_eq!(base64_len(1), 4);
        assert_eq!(base64_len(3), 4);
        assert_eq!(base64_len(4), 8);
    }
}
