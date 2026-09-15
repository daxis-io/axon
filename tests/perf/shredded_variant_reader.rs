//! Baseline-only external example for datafusion-wasmtest with narrow-delta-query.
//! Uses the pinned Parquet reader and Apache expected binaries; no Delta execution.
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::variant::{Variant, VariantArray, VariantMetadata, unshred_variant};
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    error::Error,
    fs,
    path::{Component, Path},
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const CASES: [u32; 15] = [1, 2, 4, 6, 31, 44, 45, 46, 83, 86, 130, 133, 134, 135, 136];

#[derive(Deserialize)]
struct Object {
    relative_path: String,
    size_bytes: u64,
    sha256: String,
}
#[derive(Deserialize)]
struct Manifest {
    fixture_revision: String,
    source_commit: String,
    selected_cases: Vec<u32>,
    row_count: usize,
    active_file_count: usize,
    objects: Vec<Object>,
}
#[derive(Deserialize)]
struct Row {
    case_number: u32,
    source_row: usize,
    sql_null: bool,
    variant_binary: Option<String>,
    sha256: Option<String>,
}
#[derive(Deserialize)]
struct Oracle {
    rows: Vec<Row>,
}

fn file(root: &Path, name: &str) -> Result<Vec<u8>> {
    if name.is_empty()
        || !Path::new(name)
            .components()
            .all(|c| matches!(c, Component::Normal(_)))
    {
        return Err("unsafe fixture path".into());
    }
    let mut path = root.to_path_buf();
    for part in Path::new(name).components() {
        path.push(part);
        if fs::symlink_metadata(&path)?.file_type().is_symlink() {
            return Err("symlink fixture path".into());
        }
    }
    Ok(fs::read(path)?)
}
fn hash(body: &[u8]) -> String {
    Sha256::digest(body)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn table_files(root: &Path, path: &Path, files: &mut BTreeSet<String>) -> Result<()> {
    let metadata = fs::symlink_metadata(path)?;
    if metadata.is_dir() {
        for child in fs::read_dir(path)? {
            table_files(root, &child?.path(), files)?;
        }
    } else if metadata.is_file() {
        files.insert(
            path.strip_prefix(root)?
                .to_str()
                .ok_or("non-UTF8 fixture path")?
                .to_owned(),
        );
    } else {
        return Err("non-regular fixture object".into());
    }
    Ok(())
}

fn check(root: &Path) -> Result<serde_json::Value> {
    let manifest_bytes = file(root, "fixture-manifest.json")?;
    let oracle_bytes = file(root, "independent-oracle.json")?;
    // Pin both documents, not self-reported source identities within mutable JSON.
    if ![
        "7e7a3c82f516770194e2e834bf2f16e2cfaa8d99f05005e02ab43cadfcdd4912",
        "644363b070ffd6f989ab35eb00976cbe58a64c80ff04349a060308b073c81eba",
    ]
    .contains(&hash(&manifest_bytes).as_str())
        || hash(&oracle_bytes) != "9d785df95923aa0306078f9665fef15b71af8a2612e2a78d36d88c04ccf82738"
    {
        return Err("pinned manifest or oracle hash mismatch".into());
    }
    let manifest: Manifest = serde_json::from_slice(&manifest_bytes)?;
    let oracle: Oracle = serde_json::from_slice(&oracle_bytes)?;
    if manifest.fixture_revision != "full-stack-shredded-variant-v1"
        || manifest.source_commit != "09f3cdbde45302f0f0c689c950e465e98a9df960"
        || manifest.selected_cases != CASES
        || manifest.row_count != 21
        || manifest.active_file_count != CASES.len()
        || oracle.rows.len() != 21
    {
        return Err("unexpected pinned corpus identity or counts".into());
    }
    let mut objects = BTreeMap::new();
    for object in &manifest.objects {
        let body = file(&root.join("table"), &object.relative_path)?;
        if body.len() as u64 != object.size_bytes
            || hash(&body) != object.sha256
            || objects
                .insert(object.relative_path.as_str(), body)
                .is_some()
        {
            return Err("object hash, size, or uniqueness mismatch".into());
        }
    }
    let table = root.join("table");
    let mut actual_files = BTreeSet::new();
    table_files(&table, &table, &mut actual_files)?;
    if actual_files != objects.keys().map(|name| (*name).to_owned()).collect() {
        return Err("table object closure mismatch".into());
    }
    let mut reports = vec![];
    let mut total = 0;
    let mut nulls = 0;
    for number in CASES {
        let expected: Vec<_> = oracle
            .rows
            .iter()
            .filter(|r| r.case_number == number)
            .collect();
        if expected.is_empty() || expected.iter().enumerate().any(|(i, r)| i != r.source_row) {
            return Err("missing or unordered expected rows".into());
        }
        let name = format!("case-{number:03}.parquet");
        let body = objects
            .remove(name.as_str())
            .ok_or("missing Parquet object")?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(body))?;
        let row_groups = builder.metadata().num_row_groups();
        let physical_schema = format!("{:?}", builder.schema());
        let mut count = 0;
        for batch in builder.build()? {
            let batch = batch?;
            let column = batch.column_by_name("var").ok_or("missing var column")?;
            let values = unshred_variant(&VariantArray::try_new(column.as_ref())?)?;
            for index in 0..values.len() {
                let row = expected.get(count).ok_or("unexpected extra decoded row")?;
                if row.sql_null {
                    if row.variant_binary.is_some()
                        || row.sha256.is_some()
                        || !values.is_null(index)
                    {
                        return Err("SQL NULL mismatch".into());
                    }
                    nulls += 1;
                } else {
                    if values.is_null(index) {
                        return Err("unexpected SQL NULL".into());
                    }
                    let binary = file(
                        &root.join("expected"),
                        row.variant_binary
                            .as_deref()
                            .ok_or("missing expected binary")?,
                    )?;
                    if row.sha256.as_deref() != Some(hash(&binary).as_str()) {
                        return Err("expected binary hash mismatch".into());
                    }
                    let offset = VariantMetadata::try_new(binary.as_slice())?.size();
                    let expected_value = Variant::try_new(&binary[..offset], &binary[offset..])?;
                    if values.value(index) != expected_value {
                        return Err(format!(
                            "semantic Variant mismatch: case {number}, row {count}"
                        )
                        .into());
                    }
                }
                count += 1;
            }
        }
        if count != expected.len() {
            return Err("decoded row count mismatch".into());
        }
        total += count;
        reports.push(json!({"case_number":number,"rows":count,"row_groups":row_groups,"physical_schema":physical_schema}));
    }
    if total != 21
        || nulls != 1
        || objects.len() != 1
        || !objects.contains_key("_delta_log/00000000000000000000.json")
    {
        return Err("unexpected rows, SQL NULL count, or object closure".into());
    }
    Ok(
        json!({"status":"passed","scope":"direct Parquet fixture validation; Delta query execution unqualified",
        "manifest_sha256":hash(&manifest_bytes),"oracle_sha256":hash(&oracle_bytes),
        "rows":total,"sql_nulls":nulls,"files":reports}),
    )
}
fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.len() != 1 {
        return Err("usage: shredded_variant_reader <fixture-root>".into());
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&check(Path::new(&args[0]))?)?
    );
    Ok(())
}
