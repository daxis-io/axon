//! Local, one-shot receiver for a trusted host's v1 supplied-scan envelope.
//! The host has already verified the owner claim, scope, hold, descriptor, Delta log,
//! active file and Parquet footer. A digest alone does not authorize a read.
//! Stdin only. No storage client, discovery, output writer or network fallback.
use std::io::{Read, Write};

use axon_object_commit::checksum::sha256_hex;
use axon_scan_leaf::{execute_task, MemoryRangeReader, SystemClock};
use axon_scan_task::{ColumnMappingModeV1, ScanTaskV1};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::{json, Value};

const MAX_FILE: usize = 8 << 20;
const MAX_META: usize = 256 << 10;
const MAX_WIRE: usize = MAX_FILE.div_ceil(3) * 4 + MAX_META;

fn digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

fn decode(raw: &[u8], expected: &str) -> Option<(ScanTaskV1, MemoryRangeReader)> {
    if raw.len() > MAX_WIRE || sha256_hex(raw) != expected {
        return None;
    }
    let mut envelope: Value = serde_json::from_slice(raw).ok()?;
    envelope.sort_all_objects();
    // Require compact sorted JSON, including unique fields (no last-key-wins decoding).
    if serde_json::to_vec(&envelope).ok()? != raw || envelope.as_object()?.len() != 3 {
        return None;
    }
    let [object] = envelope["objects"].as_array()?.as_slice() else {
        return None;
    };
    let encoded = object["data_base64"].as_str()?;
    let size = usize::try_from(object["byte_size"].as_u64()?).ok()?;
    let path = object["path"].as_str()?;
    if object.as_object()?.len() != 4
        || !(1..=MAX_FILE).contains(&size)
        || encoded.len() != size.div_ceil(3) * 4
        || raw.len() - encoded.len() > MAX_META
        || !path.ends_with(".parquet")
        || path.len() > 256
        || !path
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    {
        return None;
    }
    let snapshot = &envelope["snapshot"];
    let pin = snapshot["snapshot_id"].as_str()?;
    let task: ScanTaskV1 = serde_json::from_value(envelope["task"].clone()).ok()?;
    let root = format!("s3://supplied-fixture/{pin}/{}/", task.query_id);
    let [file] = task.files.as_slice() else {
        return None;
    };
    let [group] = file.row_groups.as_slice() else {
        return None;
    };
    if snapshot.as_object()?.len() != 4
        || !digest(pin)
        || snapshot["catalog_id"].as_str()?.is_empty()
        || snapshot["table_id"].as_str()?.is_empty()
        || snapshot["delta_version"].as_u64()? != 0
        || task.table.snapshot_version != 0
        || !digest(&task.query_id)
        || task.task_id != task.query_id
        || task.attempt != 1
        || task.table.root_uri != root
        || !task.table.reader_features.is_empty()
        || task.table.column_mapping_mode != ColumnMappingModeV1::None
        || file.path != format!("{root}{path}")
        || file.size != size as u64
        || file.deletion_vector.is_some()
        || file.transform.is_some()
        || !file.partition_values.is_empty()
        || group.index != 0
        || group.first_row_index != 0
        || group.num_rows == 0
        || file.num_records != Some(group.num_rows)
        || task.aggregate.is_none()
        || task.physical_predicate.is_some()
        || task.residual_filter.is_some()
        || task.physical_schema != task.logical_schema
        || task.limits.max_groups != 1
        || task.limits.max_buffered_bytes > MAX_FILE as u64
        || task.limits.max_output_bytes > 16384
        || task.limits.deadline_ms > 4000
    {
        return None;
    }
    task.validate().ok()?;
    let data = STANDARD.decode(encoded).ok()?;
    if data.len() != size || object["sha256"] != sha256_hex(&data) {
        return None;
    }
    let mut reader = MemoryRangeReader::new();
    reader.insert(file.path.clone(), data);
    Some((task, reader))
}

fn run() -> Option<()> {
    let mut args = std::env::args().skip(1);
    let expected = args.next()?;
    if args.next().is_some() {
        return None;
    }
    if expected == "--capabilities" {
        println!(
            "{}",
            json!({"contract":"supplied-scan-v1","max_file":MAX_FILE,
            "max_metadata":MAX_META,"max_objects":1,"input":"stdin","storage":"none"})
        );
        return Some(());
    }
    let mut raw = Vec::new();
    std::io::stdin()
        .take(MAX_WIRE as u64 + 1)
        .read_to_end(&mut raw)
        .ok()?;
    let (task, reader) = decode(&raw, &expected)?;
    drop(raw);
    let result =
        futures::executor::block_on(execute_task(&task, &reader, &SystemClock::default())).ok()?;
    result.validate().ok()?;
    result.outcome.as_ref().ok()?;
    let reply = serde_json::to_vec(&result).ok()?;
    if reply.len() > 65536 {
        return None;
    }
    std::io::stdout().write_all(&reply).ok()
}

fn main() {
    if run().is_none() {
        eprintln!("supplied_scan_refused");
        std::process::exit(1);
    }
}
