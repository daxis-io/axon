//! The private supplied-bytes envelope: the wire contract a trusted private adapter uses to hand
//! one authorized, bounded, exact managed snapshot to the scan leaf.
//!
//! This module parses and bounds the request. It does not verify bytes. Its duties, all before any
//! allocation that scales with the request:
//!
//! * **Shape and identity.** The envelope has exactly `task`, `snapshot` and `objects`
//!   (`deny_unknown_fields`), so no Flow bearer, token or lease reference can ride along. The task
//!   must be contract version 1. The snapshot key must name the task's snapshot version.
//! * **Bounds.** Object count, declared lengths and the base64 length of each object are checked
//!   against the source budget before any base64 is decoded.
//! * **Decode.** Each object is decoded into a [`SuppliedObject`] named by its table-relative path.
//!
//! Location resolution, exact object set, lengths, SHA-256 and the task's limits are the leaf's one
//! shared validation, [`axon_scan_leaf::PreparedSuppliedTaskV1::prepare`]. The Worker does not
//! repeat those checks. Authentication is the adapter secret, checked by the Worker before this
//! module runs; it proves who called and grants no authority over bytes.
use axon_scan_leaf::{Bytes, SuppliedLimits, SuppliedObject};
use axon_scan_task::ScanTaskV1;
use base64::Engine as _;
use serde::Deserialize;
use std::borrow::Cow;

use crate::pure::Rejection;

/// The header carrying `PRIVATE_ADAPTER_SECRET`. Distinct from the public `LEAF_SHARED_SECRET`.
pub const ADAPTER_SECRET_HEADER: &str = "x-axon-private-adapter-secret";

/// The source-data cap per scan, consistent with Arco #608's bounded reader (8 MiB of source
/// bytes in total, logs and data files together). A configured `MAX_BUFFERED_BYTES` lowers it.
pub const MAX_SOURCE_BYTES: u64 = 8 * 1024 * 1024;
/// The largest group count a private scan may produce (recipient-owned; only ever lowers a task).
pub const RECIPIENT_MAX_GROUPS: u64 = 1_000;
/// The largest serialized aggregate output a private scan may produce (recipient-owned).
pub const RECIPIENT_MAX_OUTPUT_BYTES: u64 = 1024 * 1024;
/// The largest serialized response: the output cap plus the result envelope's fixed fields.
pub const MAX_RESPONSE_BYTES: usize = RECIPIENT_MAX_OUTPUT_BYTES as usize + 64 * 1024;
/// Room for the task JSON, schemas and object metadata beyond the base64 payload.
pub const ENVELOPE_ALLOWANCE_BYTES: usize = 1024 * 1024;

/// Length of the canonical padded base64 encoding of `bytes` bytes.
pub fn base64_len(bytes: u64) -> u64 {
    bytes.div_ceil(3) * 4
}

/// The largest request body the private route reads for a source budget of `max_total_bytes`:
/// the base64 form of that budget plus the envelope allowance. Refused on its declared length, and
/// read no further than this bound.
pub fn max_body_bytes(max_total_bytes: u64) -> usize {
    usize::try_from(base64_len(max_total_bytes))
        .unwrap_or(usize::MAX)
        .saturating_add(ENVELOPE_ALLOWANCE_BYTES)
}

/// The source-budget limits for one scan: at most [`MAX_SOURCE_BYTES`] and the configured
/// buffered-byte ceiling, whichever is smaller.
pub fn source_limits(ceiling: u64) -> SuppliedLimits {
    SuppliedLimits {
        max_files: axon_scan_leaf::MAX_SUPPLIED_FILES,
        max_total_bytes: MAX_SOURCE_BYTES.min(ceiling),
    }
}

/// The recipient's ceilings for one prepared task. Each is applied as a minimum with the task's own
/// limit, so a task can only ask for less.
pub fn caps(remaining_ms: u64, per_scan_buffer_bytes: u64) -> axon_scan_leaf::LimitCaps {
    axon_scan_leaf::LimitCaps {
        deadline_ms: remaining_ms,
        max_buffered_bytes: per_scan_buffer_bytes,
        max_groups: RECIPIENT_MAX_GROUPS,
        max_output_bytes: RECIPIENT_MAX_OUTPUT_BYTES,
    }
}

/// The largest task metadata (the `task` object's JSON bytes) a request may carry. Real task
/// schemas, file lists and aggregates are far below this. The bound applies before any typed or
/// untyped task value is built.
pub const MAX_TASK_METADATA_BYTES: usize = 256 * 1024;
/// The longest accepted table-relative object path, in bytes.
pub const MAX_OBJECT_PATH_BYTES: usize = 1024;
/// The most objects one envelope may carry. Equals the leaf's `MAX_SUPPLIED_FILES`.
const MAX_OBJECTS: usize = axon_scan_leaf::MAX_SUPPLIED_FILES;
/// The serde error text for an object list over [`MAX_OBJECTS`], raised during parsing.
const OBJECT_LIMIT_MARKER: &str = "supplied_object_limit_exceeded";

/// The envelope, borrowing from the request body. The task stays raw JSON until its byte length
/// has passed [`MAX_TASK_METADATA_BYTES`]. Object strings are borrowed unless they contain escapes.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope<'a> {
    #[serde(borrow)]
    task: &'a serde_json::value::RawValue,
    #[serde(borrow)]
    snapshot: SnapshotWire<'a>,
    #[serde(borrow)]
    objects: Objects<'a>,
}

/// The accepted managed snapshot the adapter read, by its exact key.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SnapshotWire<'a> {
    #[serde(borrow)]
    catalog_id: Cow<'a, str>,
    #[serde(borrow)]
    table_id: Cow<'a, str>,
    #[serde(borrow)]
    snapshot_id: Cow<'a, str>,
    delta_version: u64,
}

/// One data object, in Arco's bundle shape.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ObjectWire<'a> {
    #[serde(borrow)]
    path: Cow<'a, str>,
    byte_size: u64,
    #[serde(borrow)]
    sha256: Cow<'a, str>,
    #[serde(borrow)]
    data_base64: Cow<'a, str>,
}

/// The object list. It keeps at most [`MAX_OBJECTS`] entries. The next entry, if any, is skipped
/// without being built, and the list is refused.
struct Objects<'a>(Vec<ObjectWire<'a>>);

impl<'de: 'a, 'a> Deserialize<'de> for Objects<'a> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ObjectList<'a>(std::marker::PhantomData<&'a ()>);
        impl<'de: 'a, 'a> serde::de::Visitor<'de> for ObjectList<'a> {
            type Value = Vec<ObjectWire<'a>>;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a list of objects")
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Self::Value, A::Error> {
                let mut out = Vec::new();
                while out.len() < MAX_OBJECTS {
                    match seq.next_element::<ObjectWire<'a>>()? {
                        Some(object) => out.push(object),
                        None => return Ok(out),
                    }
                }
                if seq.next_element::<serde::de::IgnoredAny>()?.is_some() {
                    return Err(serde::de::Error::custom(OBJECT_LIMIT_MARKER));
                }
                Ok(out)
            }
        }
        deserializer
            .deserialize_seq(ObjectList(std::marker::PhantomData))
            .map(Objects)
    }
}

/// A parsed envelope: the task and its decoded objects, ready for the leaf's one validation.
pub struct Parsed {
    pub task: ScanTaskV1,
    pub objects: Vec<SuppliedObject>,
}

fn refuse(status: u16, code: &'static str) -> Rejection {
    Rejection::new(status, code)
}

/// Maps an envelope parse error. The object-count refusal is raised by [`Objects`] and carries
/// its own marker. Every other shape error is an invalid envelope.
fn envelope_error(error: &serde_json::Error) -> Rejection {
    if error.to_string().contains(OBJECT_LIMIT_MARKER) {
        refuse(413, "supplied_limit_exceeded")
    } else {
        refuse(400, "invalid_supplied_envelope")
    }
}

/// Parses one request body. Refusals here happen before admission. Nothing is decoded until the
/// declared sizes of every object have passed the budget.
///
/// Order, so that a hostile body never builds an unbounded value:
/// 1. Envelope shape. Unknown keys are refused by name without their values being built. The
///    object list is counted as it is read.
/// 2. Task metadata byte length. Then the version probe, then the typed task. No untyped tree.
/// 3. Snapshot key, then the object count, declared sizes and base64 lengths.
/// 4. Decode of each object's payload.
pub fn parse(body: &[u8], limits: SuppliedLimits) -> Result<Parsed, Rejection> {
    let Envelope {
        task,
        snapshot,
        objects,
    } = serde_json::from_slice(body).map_err(|e| envelope_error(&e))?;
    let objects = objects.0;

    let raw = task.get();
    if raw.len() > MAX_TASK_METADATA_BYTES {
        return Err(refuse(413, "task_metadata_too_large"));
    }
    #[derive(Deserialize)]
    struct Probe {
        contract_version: Option<u64>,
    }
    let probe: Probe = serde_json::from_str(raw).map_err(|_| refuse(400, "invalid_task_json"))?;
    if probe.contract_version != Some(1) {
        return Err(refuse(400, "unsupported_contract_version"));
    }
    let task: ScanTaskV1 =
        serde_json::from_str(raw).map_err(|_| refuse(400, "invalid_task_json"))?;
    if task.files.len() > limits.max_files {
        return Err(refuse(413, "supplied_limit_exceeded"));
    }

    if !is_id(&snapshot.catalog_id)
        || !is_id(&snapshot.table_id)
        || parse_digest(&snapshot.snapshot_id).is_none()
    {
        return Err(refuse(400, "invalid_supplied_envelope"));
    }
    if snapshot.delta_version != task.table.snapshot_version {
        return Err(refuse(409, "supplied_snapshot_mismatch"));
    }

    if objects.len() > limits.max_files {
        return Err(refuse(413, "supplied_limit_exceeded"));
    }
    let mut declared: u64 = 0;
    for object in &objects {
        declared = declared
            .checked_add(object.byte_size)
            .filter(|total| *total <= limits.max_total_bytes)
            .ok_or_else(|| refuse(413, "supplied_limit_exceeded"))?;
        if object.data_base64.len() as u64 != base64_len(object.byte_size) {
            return Err(refuse(422, "supplied_binding_mismatch"));
        }
        if object.path.len() > MAX_OBJECT_PATH_BYTES {
            return Err(refuse(400, "invalid_supplied_envelope"));
        }
    }

    let mut decoded = Vec::with_capacity(objects.len());
    for object in objects {
        let sha256 =
            parse_digest(&object.sha256).ok_or_else(|| refuse(400, "invalid_supplied_envelope"))?;
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(object.data_base64.as_bytes())
            .map_err(|_| refuse(422, "supplied_binding_mismatch"))?;
        decoded.push(SuppliedObject {
            path: object.path.into_owned(),
            size: object.byte_size,
            sha256,
            bytes: Bytes::from(bytes),
        });
    }
    Ok(Parsed {
        task,
        objects: decoded,
    })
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
    use sha2::{Digest, Sha256};

    /// A valid one-file version 1 task over `part.parquet` (100 bytes, snapshot 4).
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

    fn refused_by(json: &str, limits: SuppliedLimits) -> Rejection {
        match parse(json.as_bytes(), limits) {
            Ok(_) => panic!("envelope was parsed but must be refused"),
            Err(rejection) => rejection,
        }
    }

    fn assert_refused(json: &str, status: u16, code: &str) {
        let rejection = refused_by(json, limits());
        assert_eq!(
            (rejection.status, rejection.code),
            (status, code),
            "wrong refusal for {json}"
        );
    }

    #[test]
    fn a_well_formed_envelope_decodes_to_its_named_objects() {
        let parsed = parse(
            envelope(task(), snapshot(4), vec![good_object()]).as_bytes(),
            limits(),
        )
        .unwrap_or_else(|r| panic!("refused: {} {}", r.status, r.code));
        assert_eq!(parsed.objects.len(), 1);
        assert_eq!(parsed.objects[0].path, "part.parquet");
        assert_eq!(parsed.objects[0].size, 100);
        assert_eq!(parsed.objects[0].bytes.len(), 100);
        assert_eq!(parsed.task.table.snapshot_version, 4);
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
        let mut bad = snapshot(4);
        bad["snapshot_id"] = json!("NOT-A-DIGEST");
        assert_refused(
            &envelope(task(), bad, vec![good_object()]),
            400,
            "invalid_supplied_envelope",
        );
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

        let mut o = good_object();
        o["reader_lease_ref"] = json!("pin_x");
        assert_refused(
            &envelope(task(), snapshot(4), vec![o]),
            400,
            "invalid_supplied_envelope",
        );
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
    fn declared_sizes_are_bounded_before_any_base64_is_decoded() {
        let json = envelope(task(), snapshot(4), vec![good_object()]);
        let tight = SuppliedLimits {
            max_files: 1,
            max_total_bytes: 99,
        };
        assert_eq!(refused_by(&json, tight).status, 413);
        let no_files = SuppliedLimits {
            max_files: 0,
            max_total_bytes: 1 << 20,
        };
        assert_eq!(refused_by(&json, no_files).status, 413);

        // A huge declared length with an empty payload is refused on the declaration alone.
        let mut huge = good_object();
        huge["byte_size"] = json!(u64::MAX);
        huge["data_base64"] = json!("");
        assert_eq!(
            refused_by(&envelope(task(), snapshot(4), vec![huge]), limits()).status,
            413
        );
    }

    #[test]
    fn a_payload_that_does_not_match_its_declared_length_is_refused_before_decoding() {
        let mut truncated = good_object();
        truncated["data_base64"] = json!("AAAA");
        assert_refused(
            &envelope(task(), snapshot(4), vec![truncated]),
            422,
            "supplied_binding_mismatch",
        );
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
    fn the_source_budget_is_the_smaller_of_the_eight_mib_cap_and_the_ceiling() {
        assert_eq!(
            source_limits(16 * 1024 * 1024).max_total_bytes,
            MAX_SOURCE_BYTES
        );
        assert_eq!(source_limits(1024).max_total_bytes, 1024);
        assert_eq!(MAX_SOURCE_BYTES, 8 * 1024 * 1024);
    }

    #[test]
    fn the_body_bound_follows_the_source_budget() {
        assert!(max_body_bytes(MAX_SOURCE_BYTES) >= 11_184_812);
        assert!(max_body_bytes(MAX_SOURCE_BYTES) < 12 * 1024 * 1024 + 1024 * 1024 + 1);
        assert_eq!(base64_len(0), 0);
        assert_eq!(base64_len(1), 4);
        assert_eq!(base64_len(3), 4);
        assert_eq!(base64_len(4), 8);
    }

    #[test]
    fn oversized_task_metadata_is_refused_before_any_typed_parse() {
        let mut t = task();
        t["physical_schema"] = json!({"pad": "x".repeat(MAX_TASK_METADATA_BYTES)});
        assert_refused(
            &envelope(t, snapshot(4), vec![good_object()]),
            413,
            "task_metadata_too_large",
        );
    }

    #[test]
    fn malformed_task_metadata_within_the_byte_cap_is_an_invalid_task() {
        let mut t = task();
        t["files"] = json!({});
        assert_refused(
            &envelope(t, snapshot(4), vec![good_object()]),
            400,
            "invalid_task_json",
        );
    }

    #[test]
    fn deep_nesting_in_task_metadata_is_refused_by_the_parser_depth_bound() {
        let mut t = task();
        let mut deep = json!(1);
        for _ in 0..200 {
            deep = json!([deep]);
        }
        t["physical_schema"] = deep;
        assert_refused(
            &envelope(t, snapshot(4), vec![good_object()]),
            400,
            "invalid_task_json",
        );
    }

    #[test]
    fn an_object_list_over_the_count_bound_is_refused_during_parsing() {
        let objects: Vec<Value> = (0..MAX_OBJECTS + 1).map(|_| good_object()).collect();
        assert_refused(
            &envelope(task(), snapshot(4), objects),
            413,
            "supplied_limit_exceeded",
        );
        let at_limit: Vec<Value> = (0..MAX_OBJECTS).map(|_| good_object()).collect();
        assert!(parse(
            envelope(task(), snapshot(4), at_limit).as_bytes(),
            SuppliedLimits {
                max_files: MAX_OBJECTS,
                max_total_bytes: 1 << 20,
            },
        )
        .is_ok());
    }

    #[test]
    fn an_unknown_top_level_key_with_nested_content_is_refused_by_name() {
        let mut nested = json!(0);
        for _ in 0..100 {
            nested = json!([nested]);
        }
        let with_padding = json!({
            "task": task(),
            "snapshot": snapshot(4),
            "objects": [good_object()],
            "padding": nested,
        })
        .to_string();
        assert_refused(&with_padding, 400, "invalid_supplied_envelope");
    }

    #[test]
    fn an_over_long_object_path_is_refused() {
        let mut o = good_object();
        o["path"] = json!("p".repeat(MAX_OBJECT_PATH_BYTES + 1));
        assert_refused(
            &envelope(task(), snapshot(4), vec![o]),
            400,
            "invalid_supplied_envelope",
        );
    }

    #[test]
    fn recipient_caps_only_ever_lower_the_task_limits() {
        let c = caps(5_000, 2 * 1024 * 1024);
        assert_eq!(c.deadline_ms, 5_000);
        assert_eq!(c.max_buffered_bytes, 2 * 1024 * 1024);
        assert_eq!(c.max_groups, RECIPIENT_MAX_GROUPS);
        assert_eq!(c.max_output_bytes, RECIPIENT_MAX_OUTPUT_BYTES);
    }
}
