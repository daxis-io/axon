mod common;

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use axon_scan_coordinator::{plan_scan, Placement, PlanError, ScanCoordinator, ScanPlan};
use axon_scan_task::{
    AggFuncV1, AggSpecV1, ColumnMappingModeV1, PartialAggSpecV1, PartialAggSpecV2, RowGroupRefV1,
};
use common::*;
use delta_kernel::object_store::GetRange;
use delta_kernel::{Expression, Predicate, Snapshot};
use delta_kernel_default_engine::storage::store_from_url;
use delta_kernel_default_engine::DefaultEngineBuilder;
use serde_json::{json, Value};

const MULTI_RG: &str = "multi-rg-dv";
const MULTI_RG_FILE: &str = "part-00000-multi-rg.snappy.parquet";

/// Every table the coordinator accepts.
const SUPPORTED_TABLES: &[&str] = &[
    "data-reader-timestamp_ntz",
    "basic_partitioned",
    "dv-with-columnmapping",
    "multi-rg-dv",
    "parquet_row_group_skipping",
    "table-with-columnmapping-mode-id",
    "table-with-columnmapping-mode-name",
    "table-with-dv-small",
    "table-without-dv-small",
    "v2-checkpoints-parquet-with-sidecars",
    "with-short-dv",
];

async fn plan(table: &str, request: axon_scan_coordinator::ScanRequest) -> ScanPlan {
    plan_scan(&table_path(table), request)
        .await
        .unwrap_or_else(|e| panic!("{table}: {e}"))
}

fn all_columns(table: &str) -> Vec<String> {
    let url = delta_kernel::try_parse_uri(table_path(table)).unwrap();
    let engine = DefaultEngineBuilder::new(store_from_url(&url).unwrap()).build();
    let snapshot = Snapshot::builder_for(url.as_str()).build(&engine).unwrap();
    snapshot.schema().field_names().cloned().collect()
}

fn field_names(schema: &Value) -> Vec<String> {
    schema["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["name"].as_str().unwrap().to_string())
        .collect()
}

/// `(task index, file path, row group index, first_row_index, num_rows)` in plan order.
fn row_group_layout(plan: &ScanPlan) -> Vec<(usize, String, u32, u64, u64)> {
    plan.tasks
        .iter()
        .enumerate()
        .flat_map(|(i, t)| {
            t.task.v1().files.iter().flat_map(move |f| {
                f.row_groups.iter().map(move |rg| {
                    let path = relative(plan, &f.path).to_string();
                    (i, path, rg.index, rg.first_row_index, rg.num_rows)
                })
            })
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn pinned_and_latest_versions() {
    let latest = plan("table-with-dv-small", request(&["value"])).await;
    assert_eq!(latest.snapshot_version, 1);
    assert_eq!(latest.reader_features, ["deletionVectors"]);
    let dv = latest.tasks[0].task.v1().files[0].deletion_vector.as_ref();
    assert_eq!(dv.map(|d| d.cardinality), Some(2));
    assert_contract_round_trip(&latest);

    let mut pinned_request = request(&["value"]);
    pinned_request.snapshot_version = Some(0);
    let pinned = plan("table-with-dv-small", pinned_request).await;
    assert_eq!(pinned.snapshot_version, 0);
    assert!(pinned.tasks[0].task.v1().files[0].deletion_vector.is_none());
    assert!(pinned
        .tasks
        .iter()
        .all(|t| t.task.v1().table.snapshot_version == 0));
    assert_contract_round_trip(&pinned);

    // The synthetic table: the DV only exists from version 1.
    let mut v0 = request(&["id"]);
    v0.snapshot_version = Some(0);
    let v0 = plan(MULTI_RG, v0).await;
    assert_eq!(v0.stats.rows_deleted_by_dv, 0);
    let v1 = plan(MULTI_RG, request(&["id"])).await;
    assert_eq!(v1.snapshot_version, 1);
    assert_eq!(v1.stats.rows_deleted_by_dv, 5);

    let mut future = request(&["value"]);
    future.snapshot_version = Some(99);
    assert!(matches!(
        plan_scan(&table_path("table-with-dv-small"), future).await,
        Err(PlanError::Kernel(_))
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn unsupported_reader_feature_is_rejected() {
    // Version 0 is a plain 1/2 protocol; later versions require typeWidening-preview.
    match plan_scan(&table_path("type-widening"), request(&[])).await {
        Err(PlanError::UnsupportedFeature { feature, .. }) => {
            assert_eq!(feature, "typeWidening-preview")
        }
        other => panic!("expected UnsupportedFeature, got {other:?}"),
    }
    let mut v0 = request(&[]);
    v0.snapshot_version = Some(0);
    let plan = plan("type-widening", v0).await;
    assert!(plan.reader_features.is_empty());
    assert_contract_round_trip(&plan);

    // The kernel itself cannot parse this table's geometry type; still fail closed.
    assert!(plan_scan(&table_path("table-with-geo"), request(&[]))
        .await
        .is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn dv_descriptors_match_the_raw_log_exactly() {
    let mut with_dv = 0;
    for (table, version) in [
        ("table-with-dv-small", 1),
        ("with-short-dv", 0),
        (MULTI_RG, 0),
        (MULTI_RG, 1),
        // Version 10 has a checkpoint; versions 0..=9 are JSON-only.
        ("dv-with-columnmapping", 9),
    ] {
        let mut req = request(&[]);
        req.snapshot_version = Some(version);
        req.target_task_bytes = 1;
        let plan = plan(table, req).await;
        let actual = plan_dvs(&plan);
        let expected = resolve_keys(&plan, replay_json_log(table, version));
        assert_eq!(actual, expected, "{table}@{version}");
        with_dv += expected.values().filter(|v| !v.is_null()).count();
        assert_contract_round_trip(&plan);
    }
    assert!(with_dv >= 5, "the fixtures must exercise real DVs");
}

/// Every file's DV JSON keyed by task path; split slices must agree.
fn plan_dvs(plan: &ScanPlan) -> BTreeMap<String, Value> {
    let mut dvs = BTreeMap::new();
    for file in plan.tasks.iter().flat_map(|t| &t.task.v1().files) {
        let dv = serde_json::to_value(&file.deletion_vector).unwrap();
        if let Some(previous) = dvs.insert(file.path.clone(), dv.clone()) {
            assert_eq!(
                previous, dv,
                "split slices disagree on the DV of {}",
                file.path
            );
        }
    }
    dvs
}

/// Re-keys raw `add.path`s by their resolved URL, as tasks carry them.
fn resolve_keys(plan: &ScanPlan, raw: BTreeMap<String, Value>) -> BTreeMap<String, Value> {
    raw.into_iter()
        .map(|(path, dv)| (resolve(&plan.table_root, &path), dv))
        .collect()
}

/// `add.path -> add.deletionVector` (JSON, or null) decoded straight from a checkpoint parquet.
fn checkpoint_dvs(table: &str, checkpoint: &str) -> BTreeMap<String, Value> {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Int32Type, Int64Type};
    use arrow_array::Array;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    let path = format!("{}/_delta_log/{checkpoint}", table_path(table));
    let reader = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(path).unwrap())
        .unwrap()
        .build()
        .unwrap();
    let mut out = BTreeMap::new();
    for batch in reader {
        let batch = batch.unwrap();
        let add = batch.column_by_name("add").unwrap().as_struct();
        let paths = add.column_by_name("path").unwrap().as_string::<i32>();
        let dv = add.column_by_name("deletionVector").unwrap().as_struct();
        let column = |name: &str| dv.column_by_name(name).unwrap().clone();
        let (storage, inline) = (column("storageType"), column("pathOrInlineDv"));
        let (storage, inline) = (storage.as_string::<i32>(), inline.as_string::<i32>());
        let offset = column("offset");
        let offset = offset.as_primitive::<Int32Type>();
        let size = column("sizeInBytes");
        let size = size.as_primitive::<Int32Type>();
        let cardinality = column("cardinality");
        let cardinality = cardinality.as_primitive::<Int64Type>();
        for row in 0..batch.num_rows() {
            if add.is_null(row) || paths.is_null(row) {
                continue;
            }
            let value = if dv.is_null(row) || storage.is_null(row) {
                Value::Null
            } else {
                json!({
                    "storageType": storage.value(row),
                    "pathOrInlineDv": inline.value(row),
                    "offset": (!offset.is_null(row)).then(|| offset.value(row)),
                    "sizeInBytes": size.value(row),
                    "cardinality": cardinality.value(row),
                })
            };
            out.insert(paths.value(row).to_string(), value);
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn dv_descriptors_from_a_checkpoint_match_the_raw_actions_exactly() {
    let table = "dv-with-columnmapping";
    // The classic checkpoint at version 10 serves that version entirely; 15 adds JSON 11..=15.
    let checkpoint = checkpoint_dvs(table, "00000000000000000010.checkpoint.parquet");
    assert!(checkpoint.values().filter(|v| !v.is_null()).count() >= 2);
    for version in [10, 15] {
        let mut req = request(&[]);
        req.snapshot_version = Some(version);
        req.target_task_bytes = 1;
        let plan = plan(table, req).await;
        assert_eq!(plan.reader_features, ["columnMapping", "deletionVectors"]);
        let actual = plan_dvs(&plan);
        // The raw actions that the checkpoint encodes, replayed from the JSON commits.
        let expected = resolve_keys(&plan, replay_json_log(table, version));
        assert_eq!(actual, expected, "@{version}");
        if version == 10 {
            assert_eq!(actual, resolve_keys(&plan, checkpoint.clone()));
        }
        let partition_key = "col-60c949ca-b8bc-4330-b931-b73fb4c60037";
        assert!(plan
            .tasks
            .iter()
            .flat_map(|t| &t.task.v1().files)
            .all(|f| f.partition_values.keys().eq([partition_key])));
        assert_contract_round_trip(&plan);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn partition_values_and_transforms_are_shipped() {
    let plan = plan("basic_partitioned", request(&["letter", "number"])).await;
    let task = plan.tasks[0].task.v1();
    assert_eq!(field_names(&task.logical_schema), ["letter", "number"]);
    assert_eq!(field_names(&task.physical_schema), ["number"]);
    let files: Vec<_> = plan.tasks.iter().flat_map(|t| &t.task.v1().files).collect();
    assert_eq!(files.len(), 6);
    for file in &files {
        let letter = file.partition_values.get("letter").expect("explicit key");
        let transform = file.transform.as_ref().expect("partition column projected");
        let decoded: Expression = serde_json::from_value(transform.clone()).unwrap();
        assert_eq!(&serde_json::to_value(&decoded).unwrap(), transform);
        let text = transform.to_string();
        match letter {
            Some(letter) => {
                assert!(relative(&plan, &file.path).starts_with(&format!("letter={letter}/")));
                assert!(text.contains(&format!("\"{letter}\"")), "{text}");
            }
            None => assert!(
                relative(&plan, &file.path).starts_with("letter=__HIVE_DEFAULT_PARTITION__/")
            ),
        }
    }
    assert!(plan.stats.projected_compressed_bytes > 0);
    assert_contract_round_trip(&plan);
}

#[tokio::test(flavor = "multi_thread")]
async fn predicate_prunes_files_and_ships_the_residual_filter() {
    let predicate = Predicate::eq(Expression::column(["letter"]), Expression::literal("a"));
    let mut req = request(&["number"]);
    req.predicate = Some(predicate.clone());
    let plan = plan("basic_partitioned", req).await;
    let files: Vec<_> = plan.tasks.iter().flat_map(|t| &t.task.v1().files).collect();
    assert_eq!(files.len(), 2);
    assert!(files
        .iter()
        .all(|f| relative(&plan, &f.path).starts_with("letter=a/")));
    let task = plan.tasks[0].task.v1();
    // The predicate column is read but not output.
    assert_eq!(task.projection, ["number"]);
    assert_eq!(field_names(&task.logical_schema), ["letter", "number"]);
    let residual: Predicate =
        serde_json::from_value(task.residual_filter.clone().unwrap()).unwrap();
    assert_eq!(residual, predicate);
    let physical: Predicate =
        serde_json::from_value(task.physical_predicate.clone().unwrap()).unwrap();
    assert_eq!(
        physical, predicate,
        "no column mapping: physical == logical"
    );
    assert_contract_round_trip(&plan);
}

#[tokio::test(flavor = "multi_thread")]
async fn column_mapping_ships_physical_names_and_sizes_physical_columns() {
    let table = "table-with-columnmapping-mode-name";
    let two = plan(table, request(&["IntegerType", "StringType"])).await;
    let task = two.tasks[0].task.v1();
    assert_eq!(task.table.column_mapping_mode, ColumnMappingModeV1::Name);
    assert_eq!(two.reader_features, ["columnMapping"]);
    assert_eq!(
        field_names(&task.logical_schema),
        ["IntegerType", "StringType"]
    );
    assert!(field_names(&task.physical_schema)
        .iter()
        .all(|n| n.starts_with("col-")));
    assert!(task.files.iter().all(|f| f.transform.is_some()));
    // Footer sizing matched the physical names against the Parquet schema.
    assert!(two.stats.projected_compressed_bytes > 0);
    let columns = all_columns(table);
    let columns: Vec<&str> = columns.iter().map(String::as_str).collect();
    let all = plan(table, request(&columns)).await;
    assert!(all.stats.projected_compressed_bytes > two.stats.projected_compressed_bytes);
    assert_contract_round_trip(&two);
    assert_contract_round_trip(&all);
}

#[tokio::test(flavor = "multi_thread")]
async fn multi_row_group_file_splits_with_file_relative_row_indexes() {
    let mut req = request(&["id", "value"]);
    req.target_task_bytes = 1;
    let split = plan(MULTI_RG, req).await;
    assert_eq!(split.tasks.len(), 5, "one task per row group");
    let layout: Vec<_> = row_group_layout(&split)
        .into_iter()
        .filter(|(_, path, ..)| path == MULTI_RG_FILE)
        .map(|(_, _, index, first, rows)| (index, first, rows))
        .collect();
    assert_eq!(layout, [(0, 0, 25), (1, 25, 25), (2, 50, 25), (3, 75, 25)]);
    for file in split
        .tasks
        .iter()
        .flat_map(|t| &t.task.v1().files)
        .filter(|f| relative(&split, &f.path) == MULTI_RG_FILE)
    {
        let dv = file
            .deletion_vector
            .as_ref()
            .expect("every slice keeps the DV");
        assert_eq!(dv.cardinality, 5);
        assert_eq!(file.num_records, Some(100));
    }
    assert_eq!(split.stats.split_files, 1);
    assert_eq!(split.stats.row_groups, 5);
    assert_eq!(split.stats.rows, 110);
    assert_eq!(split.stats.rows_deleted_by_dv, 5);
    assert_contract_round_trip(&split);

    // A target of two narrow row groups keeps row groups 0 and 1 together.
    let narrow =
        split.tasks[0].projected_compressed_bytes + split.tasks[1].projected_compressed_bytes;
    let mut req = request(&["id", "value"]);
    req.target_task_bytes = narrow;
    let packed = plan(MULTI_RG, req).await;
    let first: Vec<u32> = packed.tasks[0].task.v1().files[0]
        .row_groups
        .iter()
        .map(|rg| rg.index)
        .collect();
    assert_eq!(first, [0, 1]);
    let all: Vec<_> = row_group_layout(&packed)
        .into_iter()
        .map(|(_, path, index, first, _)| (path, index, first))
        .collect();
    let expected: Vec<_> = row_group_layout(&split)
        .into_iter()
        .map(|(_, path, index, first, _)| (path, index, first))
        .collect();
    assert_eq!(all, expected, "packing preserves file and row-group order");
    assert!(packed.tasks.len() < split.tasks.len());
    assert_contract_round_trip(&packed);
}

#[tokio::test(flavor = "multi_thread")]
async fn oversize_row_group_is_placed_native() {
    let mut req = request(&["id", "value"]);
    req.target_task_bytes = 1;
    let per_rg = plan(MULTI_RG, req).await;
    let mut sizes: Vec<u64> = per_rg
        .tasks
        .iter()
        .map(|t| t.max_row_group_uncompressed_bytes)
        .collect();
    sizes.sort_unstable();
    let (second, widest) = (sizes[sizes.len() - 2], sizes[sizes.len() - 1]);
    assert!(
        widest > 4 * second,
        "row group 2 is the wide one: {sizes:?}"
    );
    let threshold = (second + widest) / 2;

    let mut req = request(&["id", "value"]);
    req.limits.max_buffered_bytes = threshold;
    let plan_wide = plan(MULTI_RG, req).await;
    let native: Vec<_> = plan_wide
        .tasks
        .iter()
        .filter(|t| t.placement == Placement::Native)
        .collect();
    assert_eq!(native.len(), 1);
    assert_eq!(plan_wide.stats.native_tasks, 1);
    let native_files = &native[0].task.v1().files;
    assert_eq!(native_files.len(), 1);
    assert_eq!(relative(&plan_wide, &native_files[0].path), MULTI_RG_FILE);
    assert_eq!(native_files[0].row_groups.len(), 1);
    assert_eq!(native_files[0].row_groups[0].index, 2);
    assert_eq!(native_files[0].row_groups[0].first_row_index, 50);
    assert!(native[0].max_row_group_uncompressed_bytes > threshold);
    for leaf in plan_wide
        .tasks
        .iter()
        .filter(|t| t.placement == Placement::Leaf)
    {
        assert!(leaf.max_row_group_uncompressed_bytes <= threshold);
    }
    // Row groups around the native one still go to leaves, in order.
    let placements: Vec<_> = plan_wide.tasks.iter().map(|t| t.placement).collect();
    assert_eq!(
        placements,
        [Placement::Leaf, Placement::Native, Placement::Leaf]
    );
    assert_contract_round_trip(&plan_wide);

    // Sizing is projection-aware: without the wide column nothing exceeds the floor.
    let mut narrow = request(&["id"]);
    narrow.limits.max_buffered_bytes = threshold;
    let narrow = plan(MULTI_RG, narrow).await;
    assert_eq!(narrow.stats.native_tasks, 0);
}

/// Plans `table` with recording stores under both the kernel engine and the footer reader.
async fn plan_recorded(
    table: &str,
    projection: &[&str],
    prefetch: u64,
) -> (ScanPlan, Arc<RecordingStore>, Arc<RecordingStore>) {
    let url = delta_kernel::try_parse_uri(table_path(table)).unwrap();
    let store = store_from_url(&url).unwrap();
    let engine_store = Arc::new(RecordingStore::new(store.clone()));
    let footer_store = Arc::new(RecordingStore::new(store));
    let engine = Arc::new(DefaultEngineBuilder::new(engine_store.clone()).build());
    let coordinator = ScanCoordinator::new(url.as_str(), engine, footer_store.clone())
        .with_footer_prefetch_bytes(prefetch);
    let plan = coordinator.plan_scan(request(projection)).await.unwrap();
    (plan, engine_store, footer_store)
}

/// Kernel I/O during planning: LIST of `_delta_log/` and GETs of log objects (commit JSON,
/// `_last_checkpoint`, checkpoint parts and sidecars). It never issues HEAD and never touches
/// data files; only the footer reader does, with bounded ranges.
fn assert_kernel_io(engine_store: &RecordingStore) -> Vec<RecordedGet> {
    let gets = engine_store.gets.lock().unwrap().clone();
    assert!(!gets.is_empty());
    for get in &gets {
        assert!(!get.head, "kernel issued HEAD: {get:?}");
        assert!(get.path.contains("/_delta_log/"), "kernel read {get:?}");
    }
    for prefix in engine_store.lists.lock().unwrap().iter() {
        assert!(prefix.contains("_delta_log"), "kernel listed {prefix}");
    }
    gets
}

#[tokio::test(flavor = "multi_thread")]
async fn planning_issues_no_head_and_footers_use_bounded_ranges_from_the_log_size() {
    let sizes: BTreeMap<String, u64> = replay_json_log(MULTI_RG, 1)
        .keys()
        .map(|p| {
            let len = std::fs::metadata(format!("{}/{p}", table_path(MULTI_RG)))
                .unwrap()
                .len();
            (p.clone(), len)
        })
        .collect();

    for (prefetch, requests_per_file) in [(64, 2), (1 << 20, 1)] {
        let (plan, engine_store, footer_store) = plan_recorded(MULTI_RG, &["id"], prefetch).await;
        assert_eq!(plan.stats.footer_requests, 2 * requests_per_file);
        assert_kernel_io(&engine_store);
        let gets = footer_store.gets.lock().unwrap().clone();
        assert!(footer_store.lists.lock().unwrap().is_empty());
        assert_eq!(gets.len() as u64, plan.stats.footer_requests);
        for get in &gets {
            assert!(!get.head, "HEAD request issued: {get:?}");
            let file = sizes
                .iter()
                .find(|(p, _)| get.path.ends_with(p.as_str()))
                .unwrap_or_else(|| panic!("unexpected read {get:?}"));
            match &get.range {
                Some(GetRange::Bounded(range)) => assert!(range.end <= *file.1),
                other => panic!("footer read must be a bounded range, got {other:?}"),
            }
        }
        // The first read of each file is the suffix ending at the logged size.
        for (path, size) in &sizes {
            let first = gets
                .iter()
                .find(|g| g.path.ends_with(path.as_str()))
                .unwrap();
            assert!(matches!(&first.range, Some(GetRange::Bounded(r)) if r.end == *size));
        }
    }

    // Checkpointed logs too: classic, multi-part and v2 with sidecars.
    for table in [
        "dv-with-columnmapping",
        "parquet_row_group_skipping",
        "v2-checkpoints-parquet-with-sidecars",
    ] {
        let (plan, engine_store, footer_store) = plan_recorded(table, &[], 64 * 1024).await;
        let kernel_gets = assert_kernel_io(&engine_store);
        assert!(
            kernel_gets.iter().any(|g| g.path.contains(".checkpoint.")),
            "{table}: planned through its checkpoint"
        );
        if table == "v2-checkpoints-parquet-with-sidecars" {
            assert!(kernel_gets
                .iter()
                .any(|g| g.path.contains("/_delta_log/_sidecars/")));
        }
        let footer_gets = footer_store.gets.lock().unwrap().clone();
        assert_eq!(footer_gets.len() as u64, plan.stats.footer_requests);
        assert!(footer_gets
            .iter()
            .all(|g| !g.head && matches!(g.range, Some(GetRange::Bounded(_)))));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn aggregate_and_limits_pass_through() {
    let mut req = request(&["id"]);
    req.aggregate = Some(PartialAggSpecV2::from(PartialAggSpecV1 {
        group_by: vec![],
        aggs: vec![
            AggSpecV1 {
                func: AggFuncV1::CountStar,
                column: None,
                alias: "n".into(),
            },
            AggSpecV1 {
                func: AggFuncV1::Sum,
                column: Some("id".into()),
                alias: "s".into(),
            },
        ],
    }));
    req.target_task_bytes = 1;
    let plan = plan(MULTI_RG, req.clone()).await;
    for t in &plan.tasks {
        assert_eq!(
            t.task.v1().aggregate,
            req.aggregate
                .clone()
                .map(|a| PartialAggSpecV1::try_from(a).unwrap())
        );
        assert_eq!(t.task.v1().limits, req.limits.to_v1());
        assert_eq!(t.task.v1().query_id, req.query_id);
    }
    assert_contract_round_trip(&plan);
}

#[tokio::test(flavor = "multi_thread")]
async fn plans_are_deterministic() {
    for table in SUPPORTED_TABLES {
        let columns = all_columns(table);
        let columns: Vec<&str> = columns.iter().map(String::as_str).collect();
        let mut req = request(&columns);
        req.target_task_bytes = 1;
        let a = plan(table, req.clone()).await;
        let b = plan(table, req).await;
        assert_eq!(a, b, "{table}");
        let ids: HashSet<_> = a.tasks.iter().map(|t| &t.task.v1().task_id).collect();
        assert_eq!(ids.len(), a.tasks.len(), "{table}: task ids are unique");
        let ordered: Vec<_> = a
            .tasks
            .iter()
            .map(|t| t.task.v1().task_id.clone())
            .collect();
        let mut sorted = ordered.clone();
        sorted.sort();
        assert_eq!(ordered, sorted, "{table}: task ids sort in plan order");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn every_task_of_every_supported_table_round_trips() {
    for table in SUPPORTED_TABLES {
        let columns = all_columns(table);
        let columns: Vec<&str> = columns.iter().map(String::as_str).collect();
        for (projection, target) in [(&columns[..], 1), (&columns[..], 1 << 30), (&[][..], 1)] {
            let mut req = request(projection);
            req.target_task_bytes = target;
            let plan = plan(table, req).await;
            assert!(!plan.tasks.is_empty(), "{table}");
            assert_eq!(plan.stats.tasks, plan.tasks.len() as u64);
            assert_eq!(
                plan.stats.leaf_tasks + plan.stats.native_tasks,
                plan.stats.tasks
            );
            assert_contract_round_trip(&plan);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn invalid_requests_are_rejected() {
    let table = table_path(MULTI_RG);
    let invalid = |r: Result<ScanPlan, PlanError>| {
        assert!(
            matches!(r, Err(PlanError::InvalidRequest(_))),
            "expected InvalidRequest, got {r:?}"
        )
    };
    invalid(plan_scan(&table, request(&["nope"])).await);
    invalid(plan_scan(&table, request(&["id", "id"])).await);
    let mut req = request(&["id"]);
    req.predicate = Some(Predicate::gt(
        Expression::column(["missing"]),
        Expression::literal(1i64),
    ));
    invalid(plan_scan(&table, req).await);
    let mut req = request(&["id"]);
    req.target_task_bytes = 0;
    invalid(plan_scan(&table, req).await);
    let mut req = request(&["id"]);
    req.limits.deadline_ms = 0;
    invalid(plan_scan(&table, req).await);
    let mut req = request(&["id"]);
    req.aggregate = Some(PartialAggSpecV2::from(PartialAggSpecV1 {
        group_by: vec!["value".into()],
        aggs: vec![],
    }));
    invalid(plan_scan(&table, req).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn unknown_reader_feature_in_the_log_is_rejected() {
    match plan_scan(&table_path("unknown-reader-feature"), request(&[])).await {
        Err(PlanError::UnsupportedFeature { feature, reason }) => {
            // Either the kernel or the allowlist may reject it first; both are typed.
            assert!(
                feature == "futureReaderFeature" || reason.contains("futureReaderFeature"),
                "{feature}: {reason}"
            );
        }
        other => panic!("expected UnsupportedFeature, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn percent_encoded_paths_and_timestamp_ntz_partitions() {
    let table = "data-reader-timestamp_ntz";
    let columns = all_columns(table);
    let columns: Vec<&str> = columns.iter().map(String::as_str).collect();
    let plan = plan(table, request(&columns)).await;
    assert_eq!(plan.reader_features, ["timestampNtz"]);
    let files: Vec<_> = plan.tasks.iter().flat_map(|t| &t.task.v1().files).collect();
    // add.path stays URL-encoded; the footer read decoded it to the on-disk name.
    assert!(files.iter().any(|f| f.path.contains("%253A")));
    assert!(files.iter().all(|f| !f.row_groups.is_empty()));
    let key = "tsNtzPartition";
    assert!(files
        .iter()
        .any(|f| f.partition_values[key].as_deref() == Some("2021-11-18 02:30:00.123456")));
    assert!(files.iter().any(|f| f.partition_values[key].is_none()));
    assert!(files.iter().all(|f| f.transform.is_some()));
    assert_contract_round_trip(&plan);
}

#[tokio::test(flavor = "multi_thread")]
async fn v2_checkpoint_with_sidecars_plans_exactly_the_live_files() {
    let table = "v2-checkpoints-parquet-with-sidecars";
    let plan = plan(table, request(&["id"])).await;
    assert_eq!(plan.snapshot_version, 6);
    assert_eq!(plan.reader_features, ["v2Checkpoint"]);
    // `add.path`s like `test%25file%25prefix-...` stay encoded in the task URL.
    let expected = resolve_keys(&plan, replay_json_log(table, 6));
    assert_eq!(expected.len(), 101);
    assert_eq!(plan_dvs(&plan), expected);
    assert_eq!(plan.stats.files, 101);
    assert_contract_round_trip(&plan);
}

/// Plans `dir` with recording stores; returns the result and every object path either store read.
async fn plan_dir_recorded(
    dir: &std::path::Path,
    request: axon_scan_coordinator::ScanRequest,
) -> (Result<ScanPlan, PlanError>, Vec<String>) {
    let url = delta_kernel::try_parse_uri(dir.to_str().unwrap()).unwrap();
    let store = store_from_url(&url).unwrap();
    let engine_store = Arc::new(RecordingStore::new(store.clone()));
    let footer_store = Arc::new(RecordingStore::new(store));
    let engine = Arc::new(DefaultEngineBuilder::new(engine_store.clone()).build());
    let result = ScanCoordinator::new(url.as_str(), engine, footer_store.clone())
        .plan_scan(request)
        .await;
    let mut reads: Vec<String> = Vec::new();
    for store in [&engine_store, &footer_store] {
        reads.extend(store.gets.lock().unwrap().iter().map(|g| g.path.clone()));
    }
    (result, reads)
}

#[tokio::test(flavor = "multi_thread")]
async fn cross_store_paths_are_rejected_without_reading_them() {
    let size = small_file_size();
    let cases = [
        // Same object path as the table's own copy, in another bucket / scheme.
        ("cross-scheme", "s3://other-bucket"),
        // Same scheme, another authority.
        ("cross-host", "file://otherhost"),
    ];
    for (name, other_store) in cases {
        let abs = temp_dir(name).join(SMALL_FILE);
        let foreign = format!("{other_store}{}", abs.to_str().unwrap());
        let mut actions = protocol_and_metadata(name);
        actions.push(add_action(&foreign, size, None, None));
        let dir = temp_table(name, &[SMALL_FILE], &actions);
        assert!(
            abs.exists(),
            "the table store holds an object at the same path"
        );
        let (result, reads) = plan_dir_recorded(&dir, request(&["id"])).await;
        match result {
            Err(PlanError::CrossStorePath { path, .. }) => assert_eq!(path, foreign),
            other => panic!("{name}: expected CrossStorePath, got {other:?}"),
        }
        assert!(
            reads.iter().all(|r| !r.ends_with(SMALL_FILE)),
            "{name}: the table-store object was read: {reads:?}"
        );
    }

    // A `p` deletion vector in another store fails closed as well.
    let name = "cross-store-dv";
    let mut actions = protocol_and_metadata(name);
    let dv = json!({"storageType": "p", "pathOrInlineDv": "s3://other-bucket/dv.bin",
        "offset": 1, "sizeInBytes": 34, "cardinality": 1});
    actions.push(add_action(SMALL_FILE, size, None, Some(dv)));
    let dir = temp_table(name, &[SMALL_FILE], &actions);
    let (result, _) = plan_dir_recorded(&dir, request(&["id"])).await;
    assert!(
        matches!(&result, Err(PlanError::CrossStorePath { path, .. }) if path == "s3://other-bucket/dv.bin"),
        "{result:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn task_paths_are_absolute_urls_in_the_table_store() {
    use object_store::signer::Url;
    let name = "same-store-absolute";
    let abs = temp_dir(name).join(MULTI_RG_FILE);
    let absolute = Url::from_file_path(&abs).unwrap().to_string();
    let multi_size = std::fs::metadata(format!("{}/{MULTI_RG_FILE}", table_path(MULTI_RG)))
        .unwrap()
        .len();
    let mut actions = protocol_and_metadata(name);
    actions.push(add_action(&absolute, multi_size, None, None));
    actions.push(add_action(SMALL_FILE, small_file_size(), None, None));
    let dir = temp_table(name, &[MULTI_RG_FILE, SMALL_FILE], &actions);
    let (result, reads) = plan_dir_recorded(&dir, request(&["id"])).await;
    let plan = result.unwrap();
    let paths: Vec<&str> = plan
        .tasks
        .iter()
        .flat_map(|t| &t.task.v1().files)
        .map(|f| f.path.as_str())
        .collect();
    let relative_url = resolve(&plan.table_root, SMALL_FILE);
    assert!(paths.contains(&absolute.as_str()));
    assert!(paths.contains(&relative_url.as_str()));
    assert!(paths.iter().all(|p| p.starts_with("file:///")));
    assert!(reads.iter().any(|r| r.ends_with(MULTI_RG_FILE)));
    assert_eq!(plan.stats.row_groups, 5);
    assert_contract_round_trip(&plan);
}

#[tokio::test(flavor = "multi_thread")]
async fn id_mode_sizes_physical_columns_by_parquet_field_id() {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    let table = "table-with-columnmapping-mode-id";
    let two = plan(table, request(&["IntegerType", "StringType"])).await;
    let task = two.tasks[0].task.v1();
    assert_eq!(task.table.column_mapping_mode, ColumnMappingModeV1::Id);
    assert_eq!(two.reader_features, ["columnMapping"]);
    for field in task.physical_schema["fields"].as_array().unwrap() {
        assert!(field["metadata"]["parquet.field.id"].is_i64(), "{field}");
    }
    // The data files carry field ids (Id mode never matches by name).
    let file = std::fs::File::open(format!(
        "{}/{}",
        table_path(table),
        relative(&two, &task.files[0].path)
    ))
    .unwrap();
    let reader = SerializedFileReader::new(file).unwrap();
    let schema = reader.metadata().file_metadata().schema_descr();
    assert!(schema
        .root_schema()
        .get_fields()
        .iter()
        .all(|f| f.get_basic_info().has_id()));
    assert!(two.stats.projected_compressed_bytes > 0);
    let columns = all_columns(table);
    let columns: Vec<&str> = columns.iter().map(String::as_str).collect();
    let all = plan(table, request(&columns)).await;
    assert!(all.stats.projected_compressed_bytes > two.stats.projected_compressed_bytes);
    assert_contract_round_trip(&two);
}

#[tokio::test(flavor = "multi_thread")]
async fn task_ids_are_scoped_to_table_root_and_request() {
    let file_actions = || {
        let mut actions = protocol_and_metadata("same-id");
        actions.push(add_action(
            SMALL_FILE,
            small_file_size(),
            Some(r#"{"numRecords":10}"#),
            None,
        ));
        actions
    };
    // Byte-identical logs and files under two roots.
    let a = temp_table("ids-a", &[SMALL_FILE], &file_actions());
    let b = temp_table("ids-b", &[SMALL_FILE], &file_actions());
    let plan_at = |dir: std::path::PathBuf, req: axon_scan_coordinator::ScanRequest| async move {
        plan_scan(dir.to_str().unwrap(), req).await.unwrap()
    };
    let id = |plan: &ScanPlan| {
        assert_eq!(plan.tasks.len(), 1);
        plan.tasks[0].task.v1().task_id.clone()
    };
    let base = request(&["id"]);
    let mut ids = HashSet::new();
    assert!(ids.insert(id(&plan_at(a.clone(), base.clone()).await)));
    assert!(ids.insert(id(&plan_at(b.clone(), base.clone()).await)));
    let mut variants = Vec::new();
    let mut r = base.clone();
    r.projection = vec!["value".into()];
    variants.push(r);
    let mut r = base.clone();
    r.predicate = Some(Predicate::gt(
        Expression::column(["id"]),
        Expression::literal(0i64),
    ));
    variants.push(r);
    let mut r = base.clone();
    r.limits.max_groups += 1;
    variants.push(r);
    let mut r = base.clone();
    r.target_task_bytes += 1;
    variants.push(r);
    let mut r = base.clone();
    r.query_id = "another-query".into();
    variants.push(r);
    let mut r = base.clone();
    r.aggregate = Some(PartialAggSpecV2::from(PartialAggSpecV1 {
        group_by: vec![],
        aggs: vec![AggSpecV1 {
            func: AggFuncV1::CountStar,
            column: None,
            alias: "n".into(),
        }],
    }));
    variants.push(r);
    for variant in variants {
        let plan = plan_at(a.clone(), variant.clone()).await;
        assert!(ids.insert(id(&plan)), "{variant:?} reused a task id");
    }
    // The same scan again is the same work with the same id.
    assert!(!ids.insert(id(&plan_at(a, base).await)));
}

#[tokio::test(flavor = "multi_thread")]
async fn absent_stats_fall_back_to_footer_sizing() {
    // Malformed stats are a corrupt log (`num_records_must_be_a_count_and_present_with_a_deletion_vector`).
    let cases = [
        ("stats-absent", None),
        (
            "stats-without-num-records",
            Some(r#"{"minValues":{"id":100}}"#),
        ),
    ];
    for (name, stats) in cases {
        let mut actions = protocol_and_metadata(name);
        actions.push(add_action(SMALL_FILE, small_file_size(), stats, None));
        let dir = temp_table(name, &[SMALL_FILE], &actions);
        let plan = plan_scan(dir.to_str().unwrap(), request(&["id"]))
            .await
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        let file = &plan.tasks[0].task.v1().files[0];
        assert_eq!(file.num_records, None, "{name}");
        assert_eq!(
            file.row_groups,
            [RowGroupRefV1 {
                index: 0,
                first_row_index: 0,
                num_rows: 10
            }],
            "{name}: row groups come from the footer"
        );
        assert!(plan.tasks[0].projected_compressed_bytes > 0, "{name}");
        assert_contract_round_trip(&plan);
    }

    // A file with a deletion vector must carry numRecords (Delta protocol), and then the DV is
    // bounded by the footer's rows.
    let name = "stats-dv";
    let dv = json!({"storageType": "i", "pathOrInlineDv": "wi5b=000010000siXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L",
        "sizeInBytes": 40, "cardinality": 3});
    let mut actions = protocol_and_metadata(name);
    actions.push(add_action(
        SMALL_FILE,
        small_file_size(),
        Some(r#"{"numRecords":10}"#),
        Some(dv),
    ));
    let dir = temp_table(name, &[SMALL_FILE], &actions);
    let plan = plan_scan(dir.to_str().unwrap(), request(&["id"]))
        .await
        .unwrap();
    assert_eq!(plan.stats.rows_deleted_by_dv, 3);
    let dv = plan.tasks[0].task.v1().files[0]
        .deletion_vector
        .as_ref()
        .unwrap();
    assert_eq!(dv.offset, None);
    assert_contract_round_trip(&plan);
}

#[tokio::test(flavor = "multi_thread")]
async fn stats_or_dv_contradicting_the_footer_fail_closed() {
    let wrong_count = {
        let mut actions = protocol_and_metadata("stats-wrong");
        actions.push(add_action(
            SMALL_FILE,
            small_file_size(),
            Some(r#"{"numRecords":999}"#),
            None,
        ));
        temp_table("stats-wrong", &[SMALL_FILE], &actions)
    };
    let too_many_deleted = {
        let dv = json!({"storageType": "i", "pathOrInlineDv": "wi5b=000010000siXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L",
            "sizeInBytes": 40, "cardinality": 11});
        let mut actions = protocol_and_metadata("dv-too-large");
        actions.push(add_action(
            SMALL_FILE,
            small_file_size(),
            Some(r#"{"numRecords":10}"#),
            Some(dv),
        ));
        temp_table("dv-too-large", &[SMALL_FILE], &actions)
    };
    for dir in [wrong_count, too_many_deleted] {
        let result = plan_scan(dir.to_str().unwrap(), request(&["id"])).await;
        assert!(
            matches!(result, Err(PlanError::FileMismatch { .. })),
            "{dir:?}: {result:?}"
        );
    }
}

/// `stats.numRecords` is read from the logged stats: kernel 0.30.1 parses it as `u64` and turns a
/// failure into "no stats", so a present but invalid count used to plan as if absent. A present
/// count that is negative, fractional or not a number, or stats that are not a well-formed JSON
/// object, are a corrupt log. An absent count is accepted with or without a deletion vector (a
/// checkpoint written without stats drops it), and only `numRecords` is read: unknown statistics
/// are skipped unconverted, so an extension field such as `1e400` does not fail the plan.
#[tokio::test(flavor = "multi_thread")]
async fn num_records_is_validated_when_present_and_optional_when_absent() {
    // SMALL_FILE holds 10 rows; an inline DV that the planner does not decode.
    let dv = || {
        json!({"storageType": "i", "pathOrInlineDv": "wi5b=000010000siXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L",
            "sizeInBytes": 40, "cardinality": 2})
    };
    /// `(name, stats, with a DV, the planned count or the InvalidLog reason)`.
    type Case<'a> = (&'a str, Option<&'a str>, bool, Result<Option<u64>, &'a str>);
    let cases: Vec<Case> = vec![
        (
            "count-ok",
            Some(r#"{"numRecords":10}"#),
            false,
            Ok(Some(10)),
        ),
        (
            "count-ok-dv",
            Some(r#"{"numRecords":10}"#),
            true,
            Ok(Some(10)),
        ),
        ("absent-no-dv", None, false, Ok(None)),
        (
            "no-count-no-dv",
            Some(r#"{"minValues":{}}"#),
            false,
            Ok(None),
        ),
        (
            "null-count-no-dv",
            Some(r#"{"numRecords":null}"#),
            false,
            Ok(None),
        ),
        // An absent count with a deletion vector falls back to the footer's rows.
        ("absent-dv", None, true, Ok(None)),
        ("no-count-dv", Some(r#"{"minValues":{}}"#), true, Ok(None)),
        (
            "null-count-dv",
            Some(r#"{"numRecords":null}"#),
            true,
            Ok(None),
        ),
        // Unknown statistics are never interpreted (kernel skips them the same way).
        (
            "extension-1e400",
            Some(r#"{"numRecords":10,"futureStat":1e400}"#),
            true,
            Ok(Some(10)),
        ),
        (
            "extension-nested",
            Some(r#"{"numRecords":10,"minValues":{"a":{"b":[1,{"c":-1e400}]}},"x":[2e-400]}"#),
            false,
            Ok(Some(10)),
        ),
        (
            "extension-huge-integer",
            Some(r#"{"maxValues":{"id":123456789012345678901234567890},"numRecords":10}"#),
            true,
            Ok(Some(10)),
        ),
        (
            "negative",
            Some(r#"{"numRecords":-1}"#),
            false,
            Err("not a non-negative integer"),
        ),
        (
            "negative-dv",
            Some(r#"{"numRecords":-1}"#),
            true,
            Err("not a non-negative integer"),
        ),
        (
            "fraction",
            Some(r#"{"numRecords":10.5}"#),
            false,
            Err("not a non-negative integer"),
        ),
        (
            "string",
            Some(r#"{"numRecords":"10"}"#),
            false,
            Err("is not a number"),
        ),
        (
            "not-json",
            Some("{numRecords"),
            false,
            Err("not a well-formed stats object"),
        ),
        ("array", Some("[10]"), true, Err("not a JSON object")),
    ];
    for (name, stats, with_dv, expected) in cases {
        let table = format!("num-records-{name}");
        let mut actions = protocol_and_metadata(&table);
        actions.push(add_action(
            SMALL_FILE,
            small_file_size(),
            stats,
            with_dv.then(dv),
        ));
        let dir = temp_table(&table, &[SMALL_FILE], &actions);
        let result = plan_scan(dir.to_str().unwrap(), request(&["id"])).await;
        match (expected, &result) {
            (Ok(count), Ok(plan)) => {
                let task = plan.tasks[0].task.v1();
                assert_eq!(task.files[0].num_records, count, "{name}");
                assert_eq!(task.files[0].deletion_vector.is_some(), with_dv, "{name}");
            }
            (Err(why), Err(PlanError::InvalidLog(message))) => {
                assert!(message.contains(why), "{name}: {message}")
            }
            (expected, _) => panic!("{name}: expected {expected:?}, got {result:?}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn same_store_paths_outside_the_root_are_rejected_before_any_read() {
    let size = small_file_size();
    // Shallow-clone style: an absolute URL to a sibling table in the same store.
    let source = temp_table(
        "clone-source",
        &[SMALL_FILE],
        &protocol_and_metadata("source"),
    );
    let sibling = object_store::signer::Url::from_file_path(source.join(SMALL_FILE))
        .unwrap()
        .to_string();
    let cases = [
        ("outside-sibling", sibling.clone()),
        // Dot segments are refused, never normalised, even when they land back inside the root.
        ("outside-dot-inside", format!("sub/../{SMALL_FILE}")),
        (
            "outside-dot-encoded",
            format!(
                "%2e%2e/outside-dot-encoded-{}/{SMALL_FILE}",
                std::process::id()
            ),
        ),
        ("outside-dot-current", format!("./{SMALL_FILE}")),
        ("outside-empty-segment", format!("sub//{SMALL_FILE}")),
        ("outside-backslash", format!("sub%5C{SMALL_FILE}")),
    ];
    for (name, path) in cases {
        let mut actions = protocol_and_metadata(name);
        actions.push(add_action(&path, size, None, None));
        let dir = temp_table(name, &[SMALL_FILE], &actions);
        let (result, reads) = plan_dir_recorded(&dir, request(&["id"])).await;
        match result {
            Err(PlanError::PathOutsideTableRoot { path: refused, .. }) => {
                assert_eq!(refused, path, "{name}")
            }
            other => panic!("{name}: expected PathOutsideTableRoot, got {other:?}"),
        }
        assert!(
            reads.iter().all(|r| !r.ends_with(SMALL_FILE)),
            "{name}: read before refusing: {reads:?}"
        );
    }

    // A `p` deletion vector in the same store but outside the root fails the same way.
    let name = "outside-dv";
    let dv_path = object_store::signer::Url::from_file_path(source.join("dv.bin"))
        .unwrap()
        .to_string();
    let dv = json!({"storageType": "p", "pathOrInlineDv": dv_path,
        "offset": 1, "sizeInBytes": 34, "cardinality": 1});
    let mut actions = protocol_and_metadata(name);
    actions.push(add_action(SMALL_FILE, size, None, Some(dv)));
    let dir = temp_table(name, &[SMALL_FILE], &actions);
    let (result, _) = plan_dir_recorded(&dir, request(&["id"])).await;
    assert!(
        matches!(&result, Err(PlanError::PathOutsideTableRoot { path, .. }) if *path == dv_path),
        "{result:?}"
    );
}

/// An Id-mode table over the `multi-rg-dv` files, which carry no Parquet field ids.
fn id_mode_table_without_file_ids(name: &str) -> std::path::PathBuf {
    let field = |name: &str, kind: &str, id: i64| {
        json!({"name": name, "type": kind, "nullable": true, "metadata": {
            "delta.columnMapping.id": id, "delta.columnMapping.physicalName": name}})
    };
    let schema = json!({"type": "struct",
        "fields": [field("id", "long", 1), field("value", "string", 2)]});
    let actions = [
        json!({"protocol": {"minReaderVersion": 2, "minWriterVersion": 5}}),
        json!({"metaData": {"id": name, "format": {"provider": "parquet", "options": {}},
            "schemaString": schema.to_string(), "partitionColumns": [],
            "configuration": {"delta.columnMapping.mode": "id",
                "delta.columnMapping.maxColumnId": "2"},
            "createdTime": 1_700_000_000_000i64}}),
        add_action(SMALL_FILE, small_file_size(), None, None),
    ];
    temp_table(name, &[SMALL_FILE], &actions)
}

#[tokio::test(flavor = "multi_thread")]
async fn id_mode_files_without_field_ids_fail_closed_at_plan_time() {
    let dir = id_mode_table_without_file_ids("id-mode-no-file-ids");
    let result = plan_scan(dir.to_str().unwrap(), request(&["value"])).await;
    match result {
        Err(PlanError::MissingFieldId { path, column }) => {
            assert!(path.ends_with(SMALL_FILE), "{path}");
            assert_eq!(column, "id", "the first file column without an id");
        }
        other => panic!("expected MissingFieldId, got {other:?}"),
    }
    // Every file is checked whatever the projection: COUNT(*) fails closed too.
    let (result, _) = plan_dir_recorded(&dir, request(&[])).await;
    assert!(
        matches!(&result, Err(PlanError::MissingFieldId { column, .. }) if column == "id"),
        "{result:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn id_mode_unprojected_nested_field_without_an_id_fails_closed() {
    use arrow_array::{Int64Array, RecordBatch, StringArray, StructArray};
    use arrow_schema::{DataType as ArrowType, Field, Fields, Schema};
    use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
    let with_id = |field: Field, id: Option<i32>| match id {
        Some(id) => field.with_metadata(std::collections::HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            id.to_string(),
        )])),
        None => field,
    };
    // `s.b` is the only column without a field id; the scan projects only `id` (or nothing).
    let children = Fields::from(vec![
        with_id(Field::new("a", ArrowType::Utf8, true), Some(3)),
        with_id(Field::new("b", ArrowType::Utf8, true), None),
    ]);
    let schema = Arc::new(Schema::new(vec![
        with_id(Field::new("id", ArrowType::Int64, true), Some(1)),
        with_id(
            Field::new("s", ArrowType::Struct(children.clone()), true),
            Some(2),
        ),
    ]));
    let s = StructArray::new(
        children,
        vec![
            Arc::new(StringArray::from(vec!["x", "y"])),
            Arc::new(StringArray::from(vec!["p", "q"])),
        ],
        None,
    );
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from(vec![1, 2])), Arc::new(s)],
    )
    .unwrap();
    let name = "id-mode-nested-missing";
    let file = "part-nested.parquet";
    let dir = temp_dir(name);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("_delta_log")).unwrap();
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(dir.join(file)).unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let size = std::fs::metadata(dir.join(file)).unwrap().len();
    let cm = |name: &str, id: i64| json!({"delta.columnMapping.id": id, "delta.columnMapping.physicalName": name});
    let schema = json!({"type": "struct", "fields": [
        {"name": "id", "type": "long", "nullable": true, "metadata": cm("id", 1)},
        {"name": "s", "type": {"type": "struct", "fields": [
            {"name": "a", "type": "string", "nullable": true, "metadata": cm("a", 3)},
            {"name": "b", "type": "string", "nullable": true, "metadata": cm("b", 4)},
        ]}, "nullable": true, "metadata": cm("s", 2)},
    ]});
    let actions = [
        json!({"protocol": {"minReaderVersion": 2, "minWriterVersion": 5}}),
        json!({"metaData": {"id": name, "format": {"provider": "parquet", "options": {}},
            "schemaString": schema.to_string(), "partitionColumns": [],
            "configuration": {"delta.columnMapping.mode": "id",
                "delta.columnMapping.maxColumnId": "4"},
            "createdTime": 1_700_000_000_000i64}}),
        add_action(file, size, None, None),
    ];
    let lines: Vec<String> = actions.iter().map(Value::to_string).collect();
    std::fs::write(
        dir.join("_delta_log/00000000000000000000.json"),
        lines.join("\n") + "\n",
    )
    .unwrap();
    for projection in [&["id"][..], &[][..]] {
        let result = plan_scan(dir.to_str().unwrap(), request(projection)).await;
        assert!(
            matches!(&result, Err(PlanError::MissingFieldId { column, .. }) if column == "s.b"),
            "{projection:?}: {result:?}"
        );
    }
}

/// Plans `table_uri` with recording stores built from a valid URL of the same table; returns
/// the result and every recorded read and listing.
async fn plan_uri_recorded(
    table_uri: &str,
    store_url: &str,
) -> (Result<ScanPlan, PlanError>, Vec<String>) {
    let url = object_store::signer::Url::parse(store_url).unwrap();
    let store = store_from_url(&url).unwrap();
    let engine_store = Arc::new(RecordingStore::new(store.clone()));
    let footer_store = Arc::new(RecordingStore::new(store));
    let engine = Arc::new(DefaultEngineBuilder::new(engine_store.clone()).build());
    let result = ScanCoordinator::new(table_uri, engine, footer_store.clone())
        .plan_scan(request(&["id"]))
        .await;
    let mut io = Vec::new();
    for store in [&engine_store, &footer_store] {
        io.extend(store.gets.lock().unwrap().iter().map(|g| g.path.clone()));
        io.extend(store.lists.lock().unwrap().iter().cloned());
    }
    (result, io)
}

#[tokio::test(flavor = "multi_thread")]
async fn table_roots_are_validated_on_their_original_spelling_before_any_io() {
    let real = table_path(MULTI_RG);
    let parent = std::path::Path::new(&real)
        .parent()
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let good_url = axon_scan_coordinator::table_root_uri(&real).unwrap();
    assert_eq!(good_url, format!("file://{real}/"));
    for bad in [
        // Dot segments that would normalise back to the real table.
        format!("{parent}/{MULTI_RG}/../{MULTI_RG}"),
        format!("{parent}/./{MULTI_RG}"),
        format!("file://{parent}/{MULTI_RG}/../{MULTI_RG}/"),
        format!("file://{parent}/%2e%2e/data/{MULTI_RG}/"),
        // Empty segments and more than one trailing slash.
        format!("{parent}//{MULTI_RG}"),
        format!("file://{real}//"),
        // An encoded separator.
        format!("file://{parent}%2F{MULTI_RG}/"),
    ] {
        let (result, io) = plan_uri_recorded(&bad, &good_url).await;
        assert!(
            matches!(result, Err(PlanError::InvalidRequest(_))),
            "{bad}: {result:?}"
        );
        assert!(
            io.is_empty(),
            "{bad}: I/O before rejecting the root: {io:?}"
        );
        assert!(
            matches!(
                plan_scan(&bad, request(&["id"])).await,
                Err(PlanError::InvalidRequest(_))
            ),
            "{bad}"
        );
    }
    // Local paths, relative ones included, become file:// roots without normalisation.
    let relative = plan_scan(&format!("tests/data/{MULTI_RG}"), request(&["id"]))
        .await
        .unwrap();
    assert_eq!(relative.table_root, good_url);
    assert_contract_round_trip(&relative);
}

#[tokio::test(flavor = "multi_thread")]
async fn relative_p_dvs_and_decoded_query_or_fragment_paths_are_rejected_before_any_read() {
    let size = small_file_size();
    // (b) A `p` deletion vector must be an absolute URL. Kernel's own descriptor validation
    // (`DeletionVectorDescriptor::try_new`) refuses it first, before Axon's location contract.
    let name = "relative-p-dv";
    let dv = json!({"storageType": "p", "pathOrInlineDv": "dv.bin",
        "offset": 1, "sizeInBytes": 34, "cardinality": 1});
    let mut actions = protocol_and_metadata(name);
    actions.push(add_action(SMALL_FILE, size, None, Some(dv)));
    let dir = temp_table(name, &[SMALL_FILE], &actions);
    let (result, reads) = plan_dir_recorded(&dir, request(&["id"])).await;
    assert!(
        matches!(&result, Err(PlanError::InvalidLog(m)) if m.contains("must parse as a URL")),
        "{result:?}"
    );
    assert!(reads.iter().all(|r| !r.ends_with(SMALL_FILE)), "{reads:?}");

    // (c) `?` and `#` are refused after the single decode, as are their raw forms.
    for (name, path) in [
        ("decoded-query", "a%3Fb.parquet"),
        ("decoded-fragment", "a%23b.parquet"),
        ("raw-query", "a?b.parquet"),
        ("raw-fragment", "a#b.parquet"),
    ] {
        let mut actions = protocol_and_metadata(name);
        actions.push(add_action(path, size, None, None));
        let dir = temp_table(name, &[SMALL_FILE], &actions);
        let (result, reads) = plan_dir_recorded(&dir, request(&["id"])).await;
        assert!(
            matches!(&result, Err(PlanError::PathOutsideTableRoot { path: p, .. }) if p == path),
            "{name}: {result:?}"
        );
        assert!(
            reads.iter().all(|r| !r.contains(".parquet")),
            "{name}: footer read before rejecting: {reads:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn local_root_trailing_slashes_are_judged_as_spelled() {
    let real = table_path(MULTI_RG);
    let expected = format!("file://{real}/");
    for ok in [real.clone(), format!("{real}/")] {
        assert_eq!(
            axon_scan_coordinator::table_root_uri(&ok).unwrap(),
            expected,
            "{ok}"
        );
        assert_eq!(
            plan_scan(&ok, request(&["id"])).await.unwrap().table_root,
            expected
        );
    }
    for bad in [format!("{real}//"), format!("{real}///")] {
        assert!(
            matches!(
                axon_scan_coordinator::table_root_uri(&bad),
                Err(PlanError::InvalidRequest(_))
            ),
            "{bad}"
        );
        let (result, io) = plan_uri_recorded(&bad, &expected).await;
        assert!(
            matches!(result, Err(PlanError::InvalidRequest(_))),
            "{bad}: {result:?}"
        );
        assert!(io.is_empty(), "{bad}: {io:?}");
    }
}

/// Plans `table_uri` with a recording engine store and a recording footer store whose first read
/// runs `hook`; returns the result and the paths each store read.
async fn plan_with_hook(
    table_uri: &str,
    projection: &[&str],
    hook: Option<Hook>,
) -> (Result<ScanPlan, PlanError>, Vec<String>, Vec<String>) {
    let url = object_store::signer::Url::parse("file:///").unwrap();
    let store = store_from_url(&url).unwrap();
    let engine_store = Arc::new(RecordingStore::new(store.clone()));
    let footer_store = Arc::new(RecordingStore::new(store));
    *footer_store.before_first_get.lock().unwrap() = hook;
    let engine = Arc::new(DefaultEngineBuilder::new(engine_store.clone()).build());
    let result = ScanCoordinator::new(table_uri, engine, footer_store.clone())
        .plan_scan(request(projection))
        .await;
    let paths = |store: &RecordingStore| -> Vec<String> {
        store
            .gets
            .lock()
            .unwrap()
            .iter()
            .map(|g| g.path.clone())
            .collect()
    };
    (result, paths(&engine_store), paths(&footer_store))
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn symlinked_root_binds_log_footers_and_tasks_to_one_target() {
    let base = temp_dir("symlink-root");
    let _ = std::fs::remove_dir_all(&base);
    let (a, b, link) = (base.join("a"), base.join("b"), base.join("link"));
    copy_table(MULTI_RG, &a);
    copy_table("table-without-dv-small", &b);
    std::os::unix::fs::symlink(&a, &link).unwrap();
    let a_str = a.to_str().unwrap().to_string();
    let link_str = link.to_str().unwrap().to_string();

    // The symlink resolves once, to its target's canonical root.
    let a_root = axon_scan_coordinator::table_root_uri(&a_str).unwrap();
    assert_eq!(
        axon_scan_coordinator::table_root_uri(&link_str).unwrap(),
        a_root
    );
    let direct = plan_scan(&a_str, request(&["id"])).await.unwrap();

    // Retarget the link to another table between log replay and the first footer read.
    let retarget: Hook = {
        let (link, b) = (link.clone(), b.clone());
        Box::new(move || {
            std::fs::remove_file(&link).unwrap();
            std::os::unix::fs::symlink(&b, &link).unwrap();
        })
    };
    let (result, kernel_reads, footer_reads) =
        plan_with_hook(&link_str, &["id"], Some(retarget)).await;
    let via_link = result.unwrap();
    // Log replay, footer reads and tasks all used the original target, never the link.
    assert_eq!(via_link, direct, "the plan is exactly the target's plan");
    assert_eq!(via_link.table_root, a_root);
    let a_key = a_str.trim_start_matches('/');
    for read in kernel_reads.iter().chain(&footer_reads) {
        assert!(read.starts_with(a_key), "read outside the target: {read}");
    }
    assert_eq!(footer_reads.len() as u64, via_link.stats.footer_requests);
    assert!(via_link
        .tasks
        .iter()
        .flat_map(|t| &t.task.v1().files)
        .all(|f| f.path.starts_with(&a_root)));
    assert_contract_round_trip(&via_link);

    // Planned again, the link now resolves to the other table.
    let retargeted = plan_scan(&link_str, request(&[])).await.unwrap();
    assert_eq!(
        retargeted.table_root,
        axon_scan_coordinator::table_root_uri(b.to_str().unwrap()).unwrap()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn root_with_space_percent_and_unicode_plans_end_to_end() {
    let dir = temp_dir("e2e").join("my table 100% ünïcödé");
    copy_table(MULTI_RG, &dir);
    let local = dir.to_str().unwrap().to_string();
    let (result, kernel_reads, footer_reads) = plan_with_hook(&local, &["id"], None).await;
    let plan = result.unwrap();
    // The emitted root is the canonical percent-encoded spelling of the same directory.
    assert!(
        plan.table_root
            .ends_with("/my%20table%20100%25%20%C3%BCn%C3%AFc%C3%B6d%C3%A9/"),
        "{}",
        plan.table_root
    );
    assert_eq!(
        axon_scan_coordinator::table_root_uri(&plan.table_root).unwrap(),
        plan.table_root
    );
    // Kernel log reads and footer reads name objects in that directory, decoded once.
    let key = local.trim_start_matches('/');
    assert!(kernel_reads.iter().any(|r| r.contains("/_delta_log/")));
    for read in kernel_reads.iter().chain(&footer_reads) {
        assert!(read.starts_with(key), "{read} is not under {key}");
    }
    assert_eq!(footer_reads.len(), 2);
    // Emitted file URLs resolve through the contract to the same object keys.
    let root = axon_scan_task::location::TableRoot::parse(&plan.table_root).unwrap();
    for file in plan.tasks.iter().flat_map(|t| &t.task.v1().files) {
        assert!(file.path.starts_with(&plan.table_root));
        let resolved = root.resolve_file(&file.path).unwrap();
        assert_eq!(resolved.url, file.path);
        assert!(footer_reads.contains(&resolved.object_key), "{resolved:?}");
    }
    assert_eq!(plan.stats.rows_deleted_by_dv, 5);
    assert_contract_round_trip(&plan);
}

#[tokio::test(flavor = "multi_thread")]
async fn file_uri_spellings_of_a_local_root_resolve_to_one_canonical_root() {
    let real = table_path(MULTI_RG);
    let canonical = format!("file://{real}/");
    for spelling in [
        real.clone(),
        format!("file://{real}"),
        format!("file://{real}/"),
        // RFC 3986 single-slash and localhost forms (contract d84a91b).
        format!("file:{real}"),
        format!("file://localhost{real}/"),
    ] {
        assert_eq!(
            axon_scan_coordinator::table_root_uri(&spelling).unwrap(),
            canonical,
            "{spelling}"
        );
        let plan = plan_scan(&spelling, request(&["id"])).await.unwrap();
        assert_eq!(plan.table_root, canonical, "{spelling}");
        assert_contract_round_trip(&plan);
    }
}

/// `temp_dir(name)/table` (fresh, with a one-commit log of `adds`) and `temp_dir(name)/outside`
/// holding real copies of the small data file and the `multi-rg-dv` deletion vector.
#[cfg(unix)]
fn local_symlink_layout(name: &str, adds: &[Value]) -> (std::path::PathBuf, std::path::PathBuf) {
    let base = temp_dir(name);
    let _ = std::fs::remove_dir_all(&base);
    let (table, outside) = (base.join("table"), base.join("outside"));
    std::fs::create_dir_all(table.join("_delta_log")).unwrap();
    std::fs::create_dir_all(&outside).unwrap();
    std::fs::copy(
        format!("{}/{SMALL_FILE}", table_path(MULTI_RG)),
        outside.join(SMALL_FILE),
    )
    .unwrap();
    std::fs::copy(
        format!("{}/{MULTI_RG_DV_FILE}", table_path(MULTI_RG)),
        outside.join(MULTI_RG_DV_FILE),
    )
    .unwrap();
    let mut actions = protocol_and_metadata(name);
    actions.extend(adds.iter().cloned());
    let lines: Vec<String> = actions.iter().map(Value::to_string).collect();
    std::fs::write(
        table.join("_delta_log/00000000000000000000.json"),
        lines.join("\n") + "\n",
    )
    .unwrap();
    (table, outside)
}

#[cfg(unix)]
const MULTI_RG_DV_FILE: &str = "deletion_vector_00010203-0405-0607-0809-0a0b0c0d0e0f.bin";

#[cfg(unix)]
fn assert_symlink_escape(result: &Result<ScanPlan, PlanError>, expected_path: &str) {
    match result {
        Err(PlanError::PathOutsideTableRoot { path, reason, .. }) => {
            assert!(path.ends_with(expected_path), "{path}");
            assert_eq!(reason, axon_scan_coordinator::LOCAL_SYMLINK_ESCAPE);
        }
        other => panic!("expected a local symlink escape, got {other:?}"),
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn local_data_file_symlinked_outside_the_root_is_rejected_before_its_footer_read() {
    let add = add_action(SMALL_FILE, small_file_size(), None, None);
    let (table, outside) = local_symlink_layout("symlink-file-escape", &[add]);
    std::os::unix::fs::symlink(outside.join(SMALL_FILE), table.join(SMALL_FILE)).unwrap();
    let (result, _, footer_reads) = plan_with_hook(table.to_str().unwrap(), &["id"], None).await;
    assert_symlink_escape(&result, SMALL_FILE);
    assert!(footer_reads.is_empty(), "footer read: {footer_reads:?}");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn local_symlinked_directory_pointing_outside_the_root_is_rejected() {
    let path = format!("sub/{SMALL_FILE}");
    let add = add_action(&path, small_file_size(), None, None);
    let (table, outside) = local_symlink_layout("symlink-dir-escape", &[add]);
    std::os::unix::fs::symlink(&outside, table.join("sub")).unwrap();
    let (result, _, footer_reads) = plan_with_hook(table.to_str().unwrap(), &["id"], None).await;
    assert_symlink_escape(&result, &path);
    assert!(footer_reads.is_empty(), "footer read: {footer_reads:?}");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn local_deletion_vector_symlinked_outside_the_root_is_rejected() {
    let dv = json!({"storageType": "u", "pathOrInlineDv": "009c61o!#m2NH?C3>iWS",
        "offset": 1, "sizeInBytes": 42, "cardinality": 5});
    let add = add_action(SMALL_FILE, small_file_size(), None, Some(dv));
    let (table, outside) = local_symlink_layout("symlink-dv-escape", &[add]);
    std::fs::copy(outside.join(SMALL_FILE), table.join(SMALL_FILE)).unwrap();
    std::os::unix::fs::symlink(outside.join(MULTI_RG_DV_FILE), table.join(MULTI_RG_DV_FILE))
        .unwrap();
    let (result, _, footer_reads) = plan_with_hook(table.to_str().unwrap(), &["id"], None).await;
    assert_symlink_escape(&result, "009c61o!#m2NH?C3>iWS");
    assert!(footer_reads.is_empty(), "footer read: {footer_reads:?}");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn local_symlinks_that_stay_inside_the_root_are_accepted() {
    let size = small_file_size();
    let adds = [
        add_action("link.parquet", size, None, None),
        add_action("alias/real.parquet", size, None, None),
    ];
    let (table, outside) = local_symlink_layout("symlink-inside", &adds);
    std::fs::create_dir_all(table.join("inner")).unwrap();
    std::fs::copy(outside.join(SMALL_FILE), table.join("inner/real.parquet")).unwrap();
    // A file symlink and a directory symlink, both resolving below the root.
    std::os::unix::fs::symlink(table.join("inner/real.parquet"), table.join("link.parquet"))
        .unwrap();
    std::os::unix::fs::symlink(table.join("inner"), table.join("alias")).unwrap();
    let (result, _, footer_reads) = plan_with_hook(table.to_str().unwrap(), &["id"], None).await;
    let plan = result.unwrap();
    assert_eq!(plan.stats.files, 2);
    assert_eq!(plan.stats.rows, 20);
    assert_eq!(footer_reads.len(), 2);
    assert_contract_round_trip(&plan);
}

/// Copies the `multi-rg-dv` data and DV files into `table` and writes a one-commit log.
#[cfg(unix)]
fn write_table(table: &std::path::Path, name: &str, adds: Vec<Value>) {
    std::fs::create_dir_all(table.join("_delta_log")).unwrap();
    for file in [MULTI_RG_FILE, SMALL_FILE, MULTI_RG_DV_FILE] {
        std::fs::copy(format!("{}/{file}", table_path(MULTI_RG)), table.join(file)).unwrap();
    }
    let mut actions = protocol_and_metadata(name);
    actions.extend(adds);
    let lines: Vec<String> = actions.iter().map(Value::to_string).collect();
    std::fs::write(
        table.join("_delta_log/00000000000000000000.json"),
        lines.join("\n") + "\n",
    )
    .unwrap();
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn local_root_through_a_symlinked_ancestor_rebases_absolute_log_paths() {
    use object_store::signer::Url;
    let base = temp_dir("symlinked-ancestor");
    let _ = std::fs::remove_dir_all(&base);
    let real = base.join("real");
    std::fs::create_dir_all(&real).unwrap();
    // `alias` is the spelling the caller and the log use; `other` is a third spelling.
    std::os::unix::fs::symlink(&real, base.join("alias")).unwrap();
    std::os::unix::fs::symlink(&real, base.join("other")).unwrap();
    let url = |dir: std::path::PathBuf, file: &str| {
        Url::from_file_path(dir.join(file)).unwrap().to_string()
    };
    let multi_size = std::fs::metadata(format!("{}/{MULTI_RG_FILE}", table_path(MULTI_RG)))
        .unwrap()
        .len();
    let p_dv = |path: String| {
        json!({"storageType": "p", "pathOrInlineDv": path,
            "offset": 1, "sizeInBytes": 42, "cardinality": 5})
    };

    // Absolute data files and a `p` DV spelled through the caller's (symlinked) spelling.
    let spelled = base.join("alias/t1");
    write_table(
        &real.join("t1"),
        "t1",
        vec![
            add_action(
                &url(spelled.clone(), MULTI_RG_FILE),
                multi_size,
                Some(r#"{"numRecords":100}"#),
                Some(p_dv(url(spelled.clone(), MULTI_RG_DV_FILE))),
            ),
            add_action(
                &url(spelled.clone(), SMALL_FILE),
                small_file_size(),
                None,
                None,
            ),
        ],
    );
    let canonical = real.join("t1");
    let root = axon_scan_coordinator::table_root_uri(canonical.to_str().unwrap()).unwrap();
    let (result, kernel_reads, footer_reads) =
        plan_with_hook(spelled.to_str().unwrap(), &["id"], None).await;
    let plan = result.unwrap();
    assert_eq!(plan.table_root, root);
    let files: Vec<_> = plan.tasks.iter().flat_map(|t| &t.task.v1().files).collect();
    let mut paths: Vec<&str> = files.iter().map(|f| f.path.as_str()).collect();
    paths.sort_unstable();
    paths.dedup();
    assert_eq!(
        paths,
        [
            format!("{root}{MULTI_RG_FILE}"),
            format!("{root}{SMALL_FILE}")
        ]
    );
    // The `p` DV is re-spelled onto the canonical root; the rest of its descriptor is exact.
    let dv = files
        .iter()
        .find_map(|f| f.deletion_vector.as_ref())
        .unwrap();
    assert_eq!(dv.path_or_inline_dv, format!("{root}{MULTI_RG_DV_FILE}"));
    assert_eq!(
        (dv.offset, dv.size_in_bytes, dv.cardinality),
        (Some(1), 42, 5)
    );
    let key = canonical.to_str().unwrap().trim_start_matches('/');
    for read in kernel_reads.iter().chain(&footer_reads) {
        assert!(read.starts_with(key), "{read} is not under {key}");
    }
    assert_eq!(footer_reads.len() as u64, plan.stats.footer_requests);
    assert_eq!(plan.stats.files, 2);
    assert_eq!(plan.stats.rows_deleted_by_dv, 5);
    assert_contract_round_trip(&plan);
    // The free function keeps the caller's spelling too.
    assert_eq!(
        plan_scan(spelled.to_str().unwrap(), request(&["id"]))
            .await
            .unwrap(),
        plan
    );

    // A spelling that is neither the caller's nor the canonical root keeps today's error, for a
    // data file and for a `p` DV, before any footer read.
    let other_file = url(base.join("other/t2"), SMALL_FILE);
    write_table(
        &real.join("t2"),
        "t2",
        vec![add_action(&other_file, small_file_size(), None, None)],
    );
    let other_dv = url(base.join("other/t3"), MULTI_RG_DV_FILE);
    write_table(
        &real.join("t3"),
        "t3",
        vec![add_action(
            MULTI_RG_FILE,
            multi_size,
            None,
            Some(p_dv(other_dv.clone())),
        )],
    );
    for (table, refused) in [("alias/t2", other_file), ("alias/t3", other_dv)] {
        let (result, _, footer_reads) =
            plan_with_hook(base.join(table).to_str().unwrap(), &["id"], None).await;
        assert!(
            matches!(&result, Err(PlanError::PathOutsideTableRoot { path, .. }) if *path == refused),
            "{table}: {result:?}"
        );
        assert!(footer_reads.is_empty(), "{table}: {footer_reads:?}");
    }
}

/// `real/<name>` (a table) reached as `alias/<name>`, with `alias -> real`; returns the base
/// directory and the alias spelling of the table as a `file:` directory URL ending in `/`.
#[cfg(unix)]
fn alias_layout(test: &str) -> std::path::PathBuf {
    let base = temp_dir(test);
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(base.join("real")).unwrap();
    std::os::unix::fs::symlink(base.join("real"), base.join("alias")).unwrap();
    base
}

#[cfg(unix)]
fn dir_url(dir: std::path::PathBuf) -> String {
    object_store::signer::Url::from_directory_path(dir)
        .unwrap()
        .to_string()
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn alias_rebasing_keeps_colons_in_first_segments() {
    let base = alias_layout("alias-colons");
    let canonical = base.join("real/t");
    let spelled = dir_url(base.join("alias/t"));
    let multi_size = std::fs::metadata(format!("{}/{MULTI_RG_FILE}", table_path(MULTI_RG)))
        .unwrap()
        .len();
    // Absolute data files and a `p` DV whose first segment below the root contains a colon,
    // spelled through the alias (`%3A` is ':').
    let dv = json!({"storageType": "p", "pathOrInlineDv": format!("{spelled}a%3Ab.bin"),
        "offset": 1, "sizeInBytes": 42, "cardinality": 5});
    write_table(
        &canonical,
        "t",
        vec![
            add_action(
                &format!("{spelled}a%3Ab.parquet"),
                multi_size,
                Some(r#"{"numRecords":100}"#),
                Some(dv),
            ),
            add_action(
                &format!("{spelled}x%3Ay/part.parquet"),
                small_file_size(),
                None,
                None,
            ),
        ],
    );
    std::fs::create_dir_all(canonical.join("x:y")).unwrap();
    std::fs::copy(canonical.join(MULTI_RG_FILE), canonical.join("a:b.parquet")).unwrap();
    std::fs::copy(
        canonical.join(SMALL_FILE),
        canonical.join("x:y/part.parquet"),
    )
    .unwrap();
    std::fs::copy(canonical.join(MULTI_RG_DV_FILE), canonical.join("a:b.bin")).unwrap();

    let (result, _, footer_reads) =
        plan_with_hook(base.join("alias/t").to_str().unwrap(), &["id"], None).await;
    let plan = result.unwrap();
    let root = axon_scan_coordinator::table_root_uri(canonical.to_str().unwrap()).unwrap();
    assert_eq!(plan.table_root, root);
    // The canonical URLs the shared contract gives the same objects below the canonical root.
    let contract = axon_scan_task::location::TableRoot::parse(&root).unwrap();
    let canonical_url = |rel: &str| contract.resolve_file(rel).unwrap().url;
    let files: Vec<_> = plan.tasks.iter().flat_map(|t| &t.task.v1().files).collect();
    let mut paths: Vec<&str> = files.iter().map(|f| f.path.as_str()).collect();
    paths.sort_unstable();
    paths.dedup();
    let mut expected = [
        canonical_url("a%3Ab.parquet"),
        canonical_url("x%3Ay/part.parquet"),
    ];
    expected.sort_unstable();
    assert_eq!(paths, expected);
    let dv = files
        .iter()
        .find_map(|f| f.deletion_vector.as_ref())
        .unwrap();
    assert_eq!(dv.path_or_inline_dv, canonical_url("a%3Ab.bin"));
    let key = canonical.to_str().unwrap().trim_start_matches('/');
    assert!(
        footer_reads.iter().all(|r| r.starts_with(key)),
        "{footer_reads:?}"
    );
    assert_eq!(plan.stats.rows_deleted_by_dv, 5);
    assert_contract_round_trip(&plan);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn alias_dot_segments_and_sibling_prefixes_are_rejected() {
    let base = alias_layout("alias-dots-siblings");
    // Real tables t1 (the root), t2 and t10 (a sibling sharing the root's prefix).
    for name in ["t2", "t10"] {
        write_table(&base.join("real").join(name), name, vec![]);
    }
    let t1 = dir_url(base.join("alias/t1"));
    let alias = dir_url(base.join("alias"));
    for (test, path) in [
        ("dot", format!("{t1}../t2/{SMALL_FILE}")),
        ("encoded-dot", format!("{t1}%2e%2e/t2/{SMALL_FILE}")),
        ("current-dot", format!("{t1}./{SMALL_FILE}")),
        ("sibling-prefix", format!("{alias}t10/{SMALL_FILE}")),
    ] {
        write_table(
            &base.join("real/t1"),
            "t1",
            vec![add_action(&path, small_file_size(), None, None)],
        );
        let (result, _, footer_reads) =
            plan_with_hook(base.join("alias/t1").to_str().unwrap(), &["id"], None).await;
        assert!(
            matches!(&result, Err(PlanError::PathOutsideTableRoot { path: p, .. }) if *p == path),
            "{test}: {result:?}"
        );
        assert!(footer_reads.is_empty(), "{test}: {footer_reads:?}");
    }
}

/// Plans `s3://bucket/t/` from an in-memory store holding a one-commit log of `adds` and a copy
/// of the small data file; returns the result and every object path either store read.
async fn plan_s3_recorded(adds: Vec<Value>) -> (Result<ScanPlan, PlanError>, Vec<String>) {
    use object_store::{memory::InMemory, path::Path, ObjectStoreExt};
    let store = Arc::new(InMemory::new());
    let mut actions = protocol_and_metadata("s3-spellings");
    actions.extend(adds);
    let log: Vec<String> = actions.iter().map(Value::to_string).collect();
    let data = std::fs::read(format!("{}/{SMALL_FILE}", table_path(MULTI_RG))).unwrap();
    for (key, bytes) in [
        ("t/_delta_log/00000000000000000000.json", lines_bytes(&log)),
        (&format!("t/{SMALL_FILE}")[..], data),
    ] {
        store.put(&Path::from(key), bytes.into()).await.unwrap();
    }
    let engine_store = Arc::new(RecordingStore::new(store.clone()));
    let footer_store = Arc::new(RecordingStore::new(store));
    let engine = Arc::new(DefaultEngineBuilder::new(engine_store.clone()).build());
    let result = ScanCoordinator::new("s3://bucket/t/", engine, footer_store.clone())
        .plan_scan(request(&["id"]))
        .await;
    let mut reads: Vec<String> = Vec::new();
    for store in [&engine_store, &footer_store] {
        reads.extend(store.gets.lock().unwrap().iter().map(|g| g.path.clone()));
    }
    (result, reads)
}

fn lines_bytes(lines: &[String]) -> Vec<u8> {
    (lines.join("\n") + "\n").into_bytes()
}

#[tokio::test(flavor = "multi_thread")]
async fn userinfo_port_host_case_and_dot_segments_are_refused_before_any_read() {
    let size = small_file_size();
    let dv = |path: &str| {
        json!({"storageType": "p", "pathOrInlineDv": path,
            "offset": 1, "sizeInBytes": 34, "cardinality": 1})
    };
    let cross_store = [
        // Bucket (host) names compare exactly; only the scheme is case-insensitive.
        format!("s3://BUCKET/t/{SMALL_FILE}"),
        format!("s3://user@bucket/t/{SMALL_FILE}"),
        format!("s3://user:secret@bucket/t/{SMALL_FILE}"),
        format!("s3://bucket:443/t/{SMALL_FILE}"),
    ];
    let outside = [
        // Dot segments are refused, never normalised, even when they land back inside the root.
        format!("s3://bucket/t/sub/../{SMALL_FILE}"),
        format!("s3://bucket/u/../t/{SMALL_FILE}"),
        format!("s3://bucket/t/%2e%2e/t/{SMALL_FILE}"),
        format!("s3://bucket/t/./{SMALL_FILE}"),
    ];
    for (path, cross) in cross_store
        .iter()
        .map(|p| (p, true))
        .chain(outside.iter().map(|p| (p, false)))
    {
        for as_dv in [false, true] {
            let add = if as_dv {
                add_action(SMALL_FILE, size, None, Some(dv(path)))
            } else {
                add_action(path, size, None, None)
            };
            let (result, reads) = plan_s3_recorded(vec![add]).await;
            let refused = match (&result, cross) {
                (Err(PlanError::CrossStorePath { path, .. }), true) => path,
                (Err(PlanError::PathOutsideTableRoot { path, .. }), false) => path,
                _ => panic!("{path} (dv: {as_dv}): unexpected {result:?}"),
            };
            assert_eq!(refused, path, "dv: {as_dv}");
            assert!(
                reads.iter().all(|r| !r.ends_with(SMALL_FILE)),
                "{path} (dv: {as_dv}): read before refusing: {reads:?}"
            );
        }
    }

    // An upper-case scheme is the same store and is emitted in canonical form.
    let (result, reads) = plan_s3_recorded(vec![add_action(
        &format!("S3://bucket/t/{SMALL_FILE}"),
        size,
        None,
        None,
    )])
    .await;
    let plan = result.unwrap();
    assert_eq!(
        plan.tasks[0].task.v1().files[0].path,
        format!("s3://bucket/t/{SMALL_FILE}")
    );
    assert!(reads.iter().any(|r| r == &format!("t/{SMALL_FILE}")));
    assert_contract_round_trip(&plan);
}

#[tokio::test(flavor = "multi_thread")]
async fn nested_columns_size_every_leaf_chunk_under_their_root() {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    for table in [
        "table-with-columnmapping-mode-name",
        "table-with-columnmapping-mode-id",
    ] {
        let plan = plan(table, request(&["nested_struct"])).await;
        let mut expected = 0u64;
        let mut leaves = 0usize;
        for task in all_tasks(&plan) {
            let physical = &task.physical_schema["fields"][0];
            assert_eq!(task.physical_schema["fields"].as_array().unwrap().len(), 1);
            for file in &task.files {
                let path = format!("{}/{}", table_path(table), relative(&plan, &file.path));
                let reader = SerializedFileReader::new(std::fs::File::open(path).unwrap()).unwrap();
                let schema = reader.metadata().file_metadata().schema_descr();
                // The struct's root, by physical name or by field id as the table's mode says.
                let root = schema
                    .root_schema()
                    .get_fields()
                    .iter()
                    .position(
                        |f| match physical["metadata"]["parquet.field.id"].as_i64() {
                            Some(id) => {
                                f.get_basic_info().has_id()
                                    && i64::from(f.get_basic_info().id()) == id
                            }
                            None => f.name() == physical["name"].as_str().unwrap(),
                        },
                    )
                    .unwrap();
                for rg in &file.row_groups {
                    let row_group = reader.metadata().row_group(rg.index as usize);
                    for (leaf, chunk) in row_group.columns().iter().enumerate() {
                        if schema.get_column_root_idx(leaf) == root {
                            expected += chunk.compressed_size() as u64;
                            leaves += 1;
                        }
                    }
                }
            }
        }
        assert!(leaves > 1, "{table}: the struct has several leaves");
        assert_eq!(plan.stats.projected_compressed_bytes, expected, "{table}");
        let scalar = plan_scan(&table_path(table), request(&["IntegerType"]))
            .await
            .unwrap();
        assert!(
            expected > scalar.stats.projected_compressed_bytes,
            "{table}: a struct is sized as all its leaves"
        );
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn local_p_deletion_vector_symlinked_outside_the_root_is_rejected() {
    let base = temp_dir("symlink-p-dv-escape");
    let table_url = |table: &std::path::Path| {
        object_store::signer::Url::from_file_path(table.join(MULTI_RG_DV_FILE))
            .unwrap()
            .to_string()
    };
    let dv_url = table_url(&base.join("table"));
    let dv = json!({"storageType": "p", "pathOrInlineDv": dv_url,
        "offset": 1, "sizeInBytes": 42, "cardinality": 5});
    let add = add_action(
        SMALL_FILE,
        small_file_size(),
        Some(r#"{"numRecords":10}"#),
        Some(dv),
    );
    let (table, outside) = local_symlink_layout("symlink-p-dv-escape", &[add]);
    std::fs::copy(outside.join(SMALL_FILE), table.join(SMALL_FILE)).unwrap();
    std::os::unix::fs::symlink(outside.join(MULTI_RG_DV_FILE), table.join(MULTI_RG_DV_FILE))
        .unwrap();
    let (result, _, footer_reads) = plan_with_hook(table.to_str().unwrap(), &["id"], None).await;
    assert_symlink_escape(&result, MULTI_RG_DV_FILE);
    assert!(footer_reads.is_empty(), "footer read: {footer_reads:?}");

    // The same `p` vector as a regular file inside the root plans.
    std::fs::remove_file(table.join(MULTI_RG_DV_FILE)).unwrap();
    std::fs::copy(outside.join(MULTI_RG_DV_FILE), table.join(MULTI_RG_DV_FILE)).unwrap();
    let (result, ..) = plan_with_hook(table.to_str().unwrap(), &["id"], None).await;
    let plan = result.unwrap();
    let file = &plan.tasks[0].task.v1().files[0];
    assert_eq!(
        file.deletion_vector.as_ref().unwrap().path_or_inline_dv,
        dv_url
    );
    assert_contract_round_trip(&plan);
}

/// The local containment check leaves a missing file to the read that follows: it is reported
/// as that read's failure, not as a symlink escape.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn local_missing_data_file_fails_at_its_read_not_as_an_escape() {
    let add = add_action(SMALL_FILE, small_file_size(), None, None);
    let (table, _) = local_symlink_layout("missing-local-file", &[add]);
    assert!(!table.join(SMALL_FILE).exists());
    let (result, _, footer_reads) = plan_with_hook(table.to_str().unwrap(), &["id"], None).await;
    match &result {
        Err(PlanError::ObjectStore { path, source }) => {
            assert!(path.ends_with(SMALL_FILE), "{path}");
            assert!(
                matches!(source, object_store::Error::NotFound { .. }),
                "{source:?}"
            );
        }
        other => panic!("expected the footer read to fail with NotFound, got {other:?}"),
    }
    assert_eq!(footer_reads.len(), 1, "{footer_reads:?}");

    // A dangling symlink (its target missing) is likewise the read's failure.
    let outside_missing = table.parent().unwrap().join("outside/gone.parquet");
    std::os::unix::fs::symlink(&outside_missing, table.join(SMALL_FILE)).unwrap();
    let (result, ..) = plan_with_hook(table.to_str().unwrap(), &["id"], None).await;
    assert!(
        matches!(
            &result,
            Err(PlanError::ObjectStore {
                source: object_store::Error::NotFound { .. },
                ..
            })
        ),
        "{result:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "exports read-only fixtures for the local workerd stream test"]
async fn export_workerd_stream_tasks() {
    let output = std::path::PathBuf::from(std::env::var_os("AXON_STREAM_FIXTURES").unwrap());
    let mut cases = BTreeMap::new();
    for (name, table, version, projection, row_groups) in [
        ("dv", MULTI_RG, 1, all_columns(MULTI_RG), 2),
        ("before_dv", MULTI_RG, 0, all_columns(MULTI_RG), 2),
        (
            "partitioned",
            "basic_partitioned",
            1,
            all_columns("basic_partitioned"),
            2,
        ),
        (
            "timestamp_ntz",
            "data-reader-timestamp_ntz",
            1,
            all_columns("data-reader-timestamp_ntz"),
            2,
        ),
        ("count", "basic_partitioned", 1, vec![], 2),
        (
            "generated",
            "generated",
            0,
            ["id", "event_ts", "amount", "payload"]
                .map(String::from)
                .into(),
            128,
        ),
        (
            "parallel-stop",
            "parallel-stop",
            0,
            vec!["id".into(), "payload".into()],
            1,
        ),
        ("slow", "slow", 0, vec!["payload".into()], 128),
        ("empty", MULTI_RG, 1, all_columns(MULTI_RG), 2),
    ] {
        let source = if matches!(table, "generated" | "slow" | "parallel-stop") {
            output.join(table).to_str().unwrap().to_owned()
        } else {
            table_path(table)
        };
        let columns: Vec<_> = projection.iter().map(String::as_str).collect();
        let mut req = request(&columns);
        req.snapshot_version = Some(version);
        req.limits.max_buffered_bytes = 16 << 20;
        req.limits.max_output_bytes = 64 << 20;
        let limits = req.limits.clone();
        let plan = ScanCoordinator::try_new(&source)
            .unwrap()
            .with_max_row_groups_per_task(row_groups)
            .plan_scan(req)
            .await
            .unwrap();
        assert!(
            plan.tasks.iter().all(|t| t.placement == Placement::Leaf),
            "{name}"
        );
        let tasks: Vec<_> = plan
            .tasks
            .iter()
            .map(|planned| {
                let mut v1 = planned.task.v1().clone();
                v1.table.root_uri = format!("s3://tables/fixtures/{table}/");
                for file in &mut v1.files {
                    file.path = relative(&plan, &file.path).into();
                }
                if name == "empty" {
                    v1.residual_filter =
                        Some(serde_json::to_value(Predicate::literal(false)).unwrap());
                }
                v1.validate().unwrap();
                let v2 = v1.clone().into_v2(limits.clone());
                v2.validate().unwrap();
                json!({"v1": v1, "v2": v2})
            })
            .collect();
        if name == "count" {
            assert!(tasks.len() > 1);
            assert_eq!(plan.stats.files, 6);
        }
        cases.insert(
            name,
            json!({"source": source, "table": table, "tasks": tasks}),
        );
    }
    std::fs::write(
        output.join("cases.json"),
        serde_json::to_vec(&cases).unwrap(),
    )
    .unwrap();
}
