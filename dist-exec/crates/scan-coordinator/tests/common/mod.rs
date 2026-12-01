//! Shared helpers for the coordinator integration tests.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex};

use axon_scan_coordinator::{ScanPlan, ScanRequest};
use axon_scan_task::{ScanTask, ScanTaskV1, TaskLimitsV2};
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::signer::Url;
use object_store::{
    CopyOptions, GetOptions, GetRange, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use serde_json::{json, Value};

/// `dir` with every symlink resolved. The planner emits canonical local roots, so tests build
/// paths from canonical bases and pass whether or not the checkout or `CARGO_TARGET_TMPDIR` sits
/// below a symlinked ancestor (e.g. macOS `/tmp` -> `/private/tmp`).
pub fn canonical_dir(dir: &str) -> std::path::PathBuf {
    std::fs::canonicalize(dir).unwrap_or_else(|e| panic!("{dir}: {e}"))
}

pub fn table_path(name: &str) -> String {
    format!(
        "{}/tests/data/{name}",
        canonical_dir(env!("CARGO_MANIFEST_DIR")).display()
    )
}

/// `raw` (an `add.path`) resolved against a plan's table root, as tasks carry it.
pub fn resolve(table_root: &str, raw: &str) -> String {
    Url::parse(table_root)
        .unwrap()
        .join(raw)
        .unwrap()
        .to_string()
}

/// A task file path relative to the plan's table root.
pub fn relative<'a>(plan: &ScanPlan, path: &'a str) -> &'a str {
    path.strip_prefix(plan.table_root.as_str())
        .unwrap_or_else(|| panic!("{path} is not under {}", plan.table_root))
}

/// Protocol (reader 3, `deletionVectors`) and metadata for an `id: long, value: string` table,
/// the schema of the `multi-rg-dv` files.
pub fn protocol_and_metadata(id: &str) -> Vec<Value> {
    let schema = json!({"type": "struct", "fields": [
        {"name": "id", "type": "long", "nullable": true, "metadata": {}},
        {"name": "value", "type": "string", "nullable": true, "metadata": {}},
    ]});
    vec![
        json!({"protocol": {"minReaderVersion": 3, "minWriterVersion": 7,
            "readerFeatures": ["deletionVectors"], "writerFeatures": ["deletionVectors"]}}),
        json!({"metaData": {"id": id, "format": {"provider": "parquet", "options": {}},
            "schemaString": schema.to_string(), "partitionColumns": [],
            "configuration": {}, "createdTime": 1_700_000_000_000i64}}),
    ]
}

/// An `add` action; `stats` and `deletion_vector` are omitted when `None`.
pub fn add_action(path: &str, size: u64, stats: Option<&str>, dv: Option<Value>) -> Value {
    let mut add = json!({"path": path, "partitionValues": {}, "size": size,
        "modificationTime": 1_700_000_000_000i64, "dataChange": true});
    if let Some(stats) = stats {
        add["stats"] = json!(stats);
    }
    if let Some(dv) = dv {
        add["deletionVector"] = dv;
    }
    json!({ "add": add })
}

/// Where [`temp_table`] creates the table called `name`.
pub fn temp_dir(name: &str) -> std::path::PathBuf {
    canonical_dir(env!("CARGO_TARGET_TMPDIR")).join(format!("{name}-{}", std::process::id()))
}

/// Recursively copies the committed table `table` into `dst` (created fresh).
pub fn copy_table(table: &str, dst: &std::path::Path) {
    fn copy(src: &std::path::Path, dst: &std::path::Path) {
        std::fs::create_dir_all(dst).unwrap();
        for entry in std::fs::read_dir(src).unwrap() {
            let entry = entry.unwrap();
            let target = dst.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                copy(&entry.path(), &target);
            } else {
                std::fs::copy(entry.path(), target).unwrap();
            }
        }
    }
    let _ = std::fs::remove_dir_all(dst);
    copy(std::path::Path::new(&table_path(table)), dst);
}

pub const SMALL_FILE: &str = "part-00001-single-rg.snappy.parquet";

pub fn small_file_size() -> u64 {
    std::fs::metadata(format!("{}/{SMALL_FILE}", table_path("multi-rg-dv")))
        .unwrap()
        .len()
}

/// A fresh single-commit table under the cargo tmp dir holding copies of `multi-rg-dv` files.
pub fn temp_table(name: &str, files: &[&str], actions: &[Value]) -> std::path::PathBuf {
    let dir = temp_dir(name);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("_delta_log")).unwrap();
    for file in files {
        std::fs::copy(
            format!("{}/{file}", table_path("multi-rg-dv")),
            dir.join(file),
        )
        .unwrap();
    }
    let lines: Vec<String> = actions.iter().map(Value::to_string).collect();
    std::fs::write(
        dir.join("_delta_log/00000000000000000000.json"),
        lines.join("\n") + "\n",
    )
    .unwrap();
    dir
}

pub fn limits() -> TaskLimitsV2 {
    TaskLimitsV2 {
        max_buffered_bytes: 64 << 20,
        max_groups: 10_000,
        max_output_bytes: 64 << 20,
        deadline_ms: 30_000,
        max_distinct_values: 100_000,
    }
}

pub fn request(projection: &[&str]) -> ScanRequest {
    ScanRequest {
        query_id: "q-test".to_string(),
        snapshot_version: None,
        projection: projection.iter().map(|s| s.to_string()).collect(),
        predicate: None,
        aggregate: None,
        limits: limits(),
        output_partitions: None,
        target_task_bytes: 128 << 20,
    }
}

/// The version 1 task a request without version 2 features plans.
pub trait V1Task {
    fn v1(&self) -> &ScanTaskV1;
}
impl V1Task for ScanTask {
    fn v1(&self) -> &ScanTaskV1 {
        self.as_v1().expect("a version 1 task")
    }
}

pub fn all_tasks(plan: &ScanPlan) -> Vec<&ScanTaskV1> {
    plan.tasks.iter().map(|t| t.task.v1()).collect()
}

/// Asserts every task validates, survives a JSON round trip through the contract crate and
/// shares the plan's snapshot-wide state.
pub fn assert_contract_round_trip(plan: &ScanPlan) {
    let first = plan.tasks.first().map(|t| t.task.v1());
    for planned in &plan.tasks {
        let task = planned.task.v1();
        task.validate().expect("emitted task validates");
        let json = serde_json::to_string(task).unwrap();
        let decoded = ScanTaskV1::from_json(&json).expect("contract decodes emitted JSON");
        assert_eq!(&decoded, task);
        decoded.validate().unwrap();
        assert_eq!(ScanTask::from_json(&json).unwrap(), planned.task);
        assert_eq!(task.table.snapshot_version, plan.snapshot_version);
        assert_eq!(task.table.root_uri, plan.table_root);
        assert_eq!(task.table.reader_features, plan.reader_features);
        assert_eq!(task.attempt, 0);
        if let Some(first) = first {
            assert_eq!(task.physical_schema, first.physical_schema);
            assert_eq!(task.logical_schema, first.logical_schema);
            assert_eq!(task.physical_predicate, first.physical_predicate);
            assert_eq!(task.residual_filter, first.residual_filter);
            assert_eq!(task.table, first.table);
        }
    }
}

/// Live `add` actions after replaying JSON commits `0..=version`, keyed by path, holding the raw
/// `deletionVector` JSON (or `Value::Null`). Only for tables without checkpoints in that range.
pub fn replay_json_log(table: &str, version: u64) -> BTreeMap<String, Value> {
    let mut live: BTreeMap<(String, String), Value> = BTreeMap::new();
    let dv_key = |dv: Option<&Value>| match dv {
        Some(dv) if !dv.is_null() => format!(
            "{}|{}|{}",
            dv["storageType"], dv["pathOrInlineDv"], dv["offset"]
        ),
        _ => String::new(),
    };
    for v in 0..=version {
        let path = format!("{}/_delta_log/{v:020}.json", table_path(table));
        let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path}: {e}"));
        for line in text.lines().filter(|l| !l.trim().is_empty()) {
            let action: Value = serde_json::from_str(line).unwrap();
            if let Some(remove) = action.get("remove") {
                let key = (
                    remove["path"].as_str().unwrap().to_string(),
                    dv_key(remove.get("deletionVector")),
                );
                live.remove(&key);
            }
            if let Some(add) = action.get("add") {
                let dv = add.get("deletionVector").cloned().unwrap_or(Value::Null);
                let key = (add["path"].as_str().unwrap().to_string(), dv_key(Some(&dv)));
                live.insert(key, dv);
            }
        }
    }
    let mut by_path = BTreeMap::new();
    for ((path, _), dv) in live {
        assert!(
            by_path.insert(path.clone(), dv).is_none(),
            "{path} live twice"
        );
    }
    by_path
}

/// One recorded `get_opts` call.
#[derive(Debug, Clone)]
pub struct RecordedGet {
    pub path: String,
    pub head: bool,
    pub range: Option<GetRange>,
}

/// Runs once, before the store's first read.
pub type Hook = Box<dyn FnOnce() + Send>;

/// Delegating store that records every read so tests can prove footer I/O shape.
pub struct RecordingStore {
    pub inner: Arc<dyn ObjectStore>,
    pub gets: Mutex<Vec<RecordedGet>>,
    /// Prefixes passed to `list` / `list_with_delimiter`.
    pub lists: Mutex<Vec<String>>,
    pub before_first_get: Mutex<Option<Hook>>,
}

impl fmt::Debug for RecordingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RecordingStore")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl RecordingStore {
    pub fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            gets: Mutex::new(Vec::new()),
            lists: Mutex::new(Vec::new()),
            before_first_get: Mutex::new(None),
        }
    }
}

impl fmt::Display for RecordingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RecordingStore({})", self.inner)
    }
}

// `ObjectStore` is an `async_trait`; these are its desugared signatures.
impl ObjectStore for RecordingStore {
    fn put_opts<'a, 'b, 'c>(
        &'a self,
        location: &'b Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> BoxFuture<'c, object_store::Result<PutResult>>
    where
        'a: 'c,
        'b: 'c,
        Self: 'c,
    {
        self.inner.put_opts(location, payload, opts)
    }

    fn put_multipart_opts<'a, 'b, 'c>(
        &'a self,
        location: &'b Path,
        opts: PutMultipartOptions,
    ) -> BoxFuture<'c, object_store::Result<Box<dyn MultipartUpload>>>
    where
        'a: 'c,
        'b: 'c,
        Self: 'c,
    {
        self.inner.put_multipart_opts(location, opts)
    }

    fn get_opts<'a, 'b, 'c>(
        &'a self,
        location: &'b Path,
        options: GetOptions,
    ) -> BoxFuture<'c, object_store::Result<GetResult>>
    where
        'a: 'c,
        'b: 'c,
        Self: 'c,
    {
        if let Some(hook) = self.before_first_get.lock().unwrap().take() {
            hook();
        }
        self.gets.lock().unwrap().push(RecordedGet {
            path: location.to_string(),
            head: options.head,
            range: options.range.clone(),
        });
        self.inner.get_opts(location, options)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.lists
            .lock()
            .unwrap()
            .push(prefix.map(Path::to_string).unwrap_or_default());
        self.inner.list(prefix)
    }

    fn list_with_delimiter<'a, 'b, 'c>(
        &'a self,
        prefix: Option<&'b Path>,
    ) -> BoxFuture<'c, object_store::Result<ListResult>>
    where
        'a: 'c,
        'b: 'c,
        Self: 'c,
    {
        self.lists
            .lock()
            .unwrap()
            .push(prefix.map(Path::to_string).unwrap_or_default());
        self.inner.list_with_delimiter(prefix)
    }

    fn copy_opts<'a, 'b, 'c, 'd>(
        &'a self,
        from: &'b Path,
        to: &'c Path,
        options: CopyOptions,
    ) -> BoxFuture<'d, object_store::Result<()>>
    where
        'a: 'd,
        'b: 'd,
        'c: 'd,
        Self: 'd,
    {
        self.inner.copy_opts(from, to, options)
    }
}
