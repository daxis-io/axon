mod common;

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use axon_scan_coordinator::{plan_scan, Placement, PlanError, ScanCoordinator, ScanPlan};
use axon_scan_task::{AggFuncV1, AggSpecV1, ColumnMappingModeV1, PartialAggSpecV1};
use common::*;
use delta_kernel::object_store::GetRange;
use delta_kernel::{Expression, Predicate, Snapshot};
use delta_kernel_default_engine::storage::store_from_url;
use delta_kernel_default_engine::DefaultEngineBuilder;
use serde_json::Value;

const MULTI_RG: &str = "multi-rg-dv";
const MULTI_RG_FILE: &str = "part-00000-multi-rg.snappy.parquet";

/// Every table the coordinator accepts.
const SUPPORTED_TABLES: &[&str] = &[
    "data-reader-timestamp_ntz",
    "basic_partitioned",
    "dv-with-columnmapping",
    "multi-rg-dv",
    "parquet_row_group_skipping",
    "table-with-columnmapping-mode-name",
    "table-with-dv-small",
    "table-without-dv-small",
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
            t.task.files.iter().flat_map(move |f| {
                f.row_groups
                    .iter()
                    .map(move |rg| (i, f.path.clone(), rg.index, rg.first_row_index, rg.num_rows))
            })
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn pinned_and_latest_versions() {
    let latest = plan("table-with-dv-small", request(&["value"])).await;
    assert_eq!(latest.snapshot_version, 1);
    assert_eq!(latest.reader_features, ["deletionVectors"]);
    let dv = latest.tasks[0].task.files[0].deletion_vector.as_ref();
    assert_eq!(dv.map(|d| d.cardinality), Some(2));
    assert_contract_round_trip(&latest);

    let mut pinned_request = request(&["value"]);
    pinned_request.snapshot_version = Some(0);
    let pinned = plan("table-with-dv-small", pinned_request).await;
    assert_eq!(pinned.snapshot_version, 0);
    assert!(pinned.tasks[0].task.files[0].deletion_vector.is_none());
    assert!(pinned
        .tasks
        .iter()
        .all(|t| t.task.table.snapshot_version == 0));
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
        let mut actual: BTreeMap<String, Value> = BTreeMap::new();
        for file in plan.tasks.iter().flat_map(|t| &t.task.files) {
            let dv = serde_json::to_value(&file.deletion_vector).unwrap();
            if let Some(previous) = actual.insert(file.path.clone(), dv.clone()) {
                assert_eq!(previous, dv, "{table}: split slices disagree on the DV");
            }
        }
        let expected = replay_json_log(table, version);
        assert_eq!(actual, expected, "{table}@{version}");
        with_dv += expected.values().filter(|v| !v.is_null()).count();
        assert_contract_round_trip(&plan);
    }
    assert!(with_dv >= 5, "the fixtures must exercise real DVs");
}

#[tokio::test(flavor = "multi_thread")]
async fn latest_dv_column_mapping_table_reads_through_a_checkpoint() {
    let plan = plan("dv-with-columnmapping", request(&[])).await;
    assert_eq!(plan.snapshot_version, 15);
    assert_eq!(plan.reader_features, ["columnMapping", "deletionVectors"]);
    let files: Vec<_> = plan.tasks.iter().flat_map(|t| &t.task.files).collect();
    let partition_key = "col-60c949ca-b8bc-4330-b931-b73fb4c60037";
    assert!(files
        .iter()
        .all(|f| f.partition_values.keys().eq([partition_key])));
    assert!(files.iter().any(|f| f.deletion_vector.is_some()));
    assert_contract_round_trip(&plan);
}

#[tokio::test(flavor = "multi_thread")]
async fn partition_values_and_transforms_are_shipped() {
    let plan = plan("basic_partitioned", request(&["letter", "number"])).await;
    let task = &plan.tasks[0].task;
    assert_eq!(field_names(&task.logical_schema), ["letter", "number"]);
    assert_eq!(field_names(&task.physical_schema), ["number"]);
    let files: Vec<_> = plan.tasks.iter().flat_map(|t| &t.task.files).collect();
    assert_eq!(files.len(), 6);
    for file in &files {
        let letter = file.partition_values.get("letter").expect("explicit key");
        let transform = file.transform.as_ref().expect("partition column projected");
        let decoded: Expression = serde_json::from_value(transform.clone()).unwrap();
        assert_eq!(&serde_json::to_value(&decoded).unwrap(), transform);
        let text = transform.to_string();
        match letter {
            Some(letter) => {
                assert!(file.path.starts_with(&format!("letter={letter}/")));
                assert!(text.contains(&format!("\"{letter}\"")), "{text}");
            }
            None => assert!(file.path.starts_with("letter=__HIVE_DEFAULT_PARTITION__/")),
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
    let files: Vec<_> = plan.tasks.iter().flat_map(|t| &t.task.files).collect();
    assert_eq!(files.len(), 2);
    assert!(files.iter().all(|f| f.path.starts_with("letter=a/")));
    let task = &plan.tasks[0].task;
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
    let task = &two.tasks[0].task;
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
        .flat_map(|t| &t.task.files)
        .filter(|f| f.path == MULTI_RG_FILE)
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
    let first: Vec<u32> = packed.tasks[0].task.files[0]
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
    let native_files = &native[0].task.files;
    assert_eq!(native_files.len(), 1);
    assert_eq!(native_files[0].path, MULTI_RG_FILE);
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

#[tokio::test(flavor = "multi_thread")]
async fn footers_use_bounded_ranges_from_the_log_size_and_no_head() {
    let url = delta_kernel::try_parse_uri(table_path(MULTI_RG)).unwrap();
    let store = store_from_url(&url).unwrap();
    let engine = Arc::new(DefaultEngineBuilder::new(store.clone()).build());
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
        let recording = Arc::new(RecordingStore::new(store.clone()));
        let coordinator = ScanCoordinator::new(url.as_str(), engine.clone(), recording.clone())
            .with_footer_prefetch_bytes(prefetch);
        let plan = coordinator.plan_scan(request(&["id"])).await.unwrap();
        assert_eq!(plan.stats.footer_requests, 2 * requests_per_file);
        let gets = recording.gets.lock().unwrap().clone();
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
}

#[tokio::test(flavor = "multi_thread")]
async fn aggregate_and_limits_pass_through() {
    let mut req = request(&["id"]);
    req.aggregate = Some(PartialAggSpecV1 {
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
    });
    req.target_task_bytes = 1;
    let plan = plan(MULTI_RG, req.clone()).await;
    for t in &plan.tasks {
        assert_eq!(t.task.aggregate, req.aggregate);
        assert_eq!(t.task.limits, req.limits);
        assert_eq!(t.task.query_id, req.query_id);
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
        let ids: HashSet<_> = a.tasks.iter().map(|t| &t.task.task_id).collect();
        assert_eq!(ids.len(), a.tasks.len(), "{table}: task ids are unique");
        let ordered: Vec<_> = a.tasks.iter().map(|t| t.task.task_id.clone()).collect();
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
    req.aggregate = Some(PartialAggSpecV1 {
        group_by: vec!["value".into()],
        aggs: vec![],
    });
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
    let files: Vec<_> = plan.tasks.iter().flat_map(|t| &t.task.files).collect();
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
