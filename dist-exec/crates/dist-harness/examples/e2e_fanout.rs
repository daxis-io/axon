//! Invoked by scripts/e2e-fanout.sh. Generate the same table as `qualify` (plus a high-entropy
//! table for export part memory), then run workloads 1–3 over HTTP and against the in-process
//! executor at the same pinned snapshot, workload 3R (the high-cardinality aggregate through
//! remote reducers: stage 1 partial states from both leaf Workers and the native executor,
//! stage 2 FinalAggregate reducers on the native executor, contract v3), workload 3J (a
//! distributed hash join: both inputs hash-exchanged as Arrow IPC parts by both leaf Workers and
//! the native executor, one DataFusion hash join per partition on the native executor, contract
//! v3), workloads 6S/6K/6W (ORDER BY with forced spill and a multi-pass merge, top-k and
//! ROW_NUMBER: sorts, merges and windows on the native executor, contract v3) and workload 4
//! (partitioned Parquet export, contract v3), all through ONE shared output
//! bucket, read back and compared with Delta Kernel `Scan::execute` + DataFusion SQL.
mod join_routes_support;
mod qualify_support;
mod sort_support;

use axon_dist_harness::{
    read_join, read_reduce, run_export, run_join, run_query_with_store, run_reduce, ExchangeFaults,
    Executor, ExportFaults, ExportOptions, HarnessOptions, JoinFaults, JoinInput, JoinOptions,
    ReduceFaults, ReduceOptions,
};
use axon_leaf_client::LeafClient;
use axon_object_commit::native::ObjectStoreCommitStore;
use axon_object_commit::CommitStore;
use axon_scan_coordinator::{ExportSpec, JoinSpec, ReduceSpec, ScanCoordinator, ScanRequest};
use axon_scan_task::v3::{OutputRootV3, PartitioningSpecV3};
use datafusion::{datasource::MemTable, prelude::SessionContext};
use delta_kernel::{engine::arrow_data::ArrowEngineData, Snapshot};
use delta_kernel_default_engine::DefaultEngineBuilder;
use object_store::{local::LocalFileSystem, ObjectStore};
use qualify_support::{
    export_line, export_partitioning, export_request, export_rows, grouped_or_wide,
    high_cardinality, rows, write_export_table, write_table, FILES, ROWS_PER_FILE, ROW_GROUP,
    WIDTH,
};
use std::{path::Path, sync::Arc, time::Instant};

const URI: &str = "s3://tables/qualify/";
const EXPORT_MEMORY_URI: &str = "s3://tables/export-mem/";
const OUTPUT_ROOT: &str = "s3://exports/e2e/";
/// Rows per file of the export part-memory table (two files of about 7 MiB each).
const EXPORT_MEMORY_ROWS: usize = 131_072;

/// The oracle: Delta Kernel `Scan::execute` at version 0, then DataFusion SQL.
async fn oracle(
    store: Arc<dyn ObjectStore>,
    uri: &str,
    sql: &str,
) -> Result<Vec<Vec<String>>, Box<dyn std::error::Error>> {
    let engine = Arc::new(DefaultEngineBuilder::new(store).build());
    let snapshot = Snapshot::builder_for(uri)
        .at_version(0)
        .build(engine.as_ref())?;
    let batches = snapshot
        .scan_builder()
        .build()?
        .execute(engine)?
        .map(|d| {
            Ok(arrow_array::RecordBatch::from(
                *ArrowEngineData::try_from_engine_data(d?)?,
            ))
        })
        .collect::<Result<Vec<_>, Box<dyn std::error::Error>>>()?;
    let context = SessionContext::new();
    context.register_table(
        "t",
        Arc::new(MemTable::try_new(batches[0].schema(), vec![batches])?),
    )?;
    Ok(rows(&context.sql(sql).await?.collect().await?))
}

/// The join oracle: Delta Kernel `Scan::execute` of both inputs at version 0 (tables `l` and
/// `r`), then DataFusion SQL. Returns the rows and the typed schema.
/// Every row as its typed `arrow-row` encoding (values and null-ness under `schema`'s types,
/// never display strings), sorted.
fn typed_rows(
    schema: &arrow_schema::Schema,
    batches: &[arrow_array::RecordBatch],
) -> Result<Vec<Vec<u8>>, Box<dyn std::error::Error>> {
    use datafusion::arrow::row::{RowConverter, SortField};
    let converter = RowConverter::new(
        schema
            .fields()
            .iter()
            .map(|f| SortField::new(f.data_type().clone()))
            .collect(),
    )?;
    let mut rows = Vec::new();
    for batch in batches {
        let converted = converter.convert_columns(batch.columns())?;
        rows.extend(converted.iter().map(|row| row.as_ref().to_vec()));
    }
    rows.sort();
    Ok(rows)
}

/// The join oracle: DataFusion 56 SQL over the kernel scans at version 0, as typed rows
/// ([`typed_rows`]) and the typed schema.
async fn oracle_join(
    store: Arc<dyn ObjectStore>,
    left: &str,
    right: &str,
    sql: &str,
) -> Result<(Vec<Vec<u8>>, Vec<(arrow_schema::DataType, bool)>), Box<dyn std::error::Error>> {
    let context = SessionContext::new();
    for (name, uri) in [("l", left), ("r", right)] {
        let engine = Arc::new(DefaultEngineBuilder::new(store.clone()).build());
        let snapshot = Snapshot::builder_for(uri)
            .at_version(0)
            .build(engine.as_ref())?;
        let batches = snapshot
            .scan_builder()
            .build()?
            .execute(engine)?
            .map(|d| {
                Ok(arrow_array::RecordBatch::from(
                    *ArrowEngineData::try_from_engine_data(d?)?,
                ))
            })
            .collect::<Result<Vec<_>, Box<dyn std::error::Error>>>()?;
        context.register_table(
            name,
            Arc::new(MemTable::try_new(batches[0].schema(), vec![batches])?),
        )?;
    }
    let frame = context.sql(sql).await?;
    let schema = frame.schema().as_arrow().clone();
    let types = schema
        .fields()
        .iter()
        .map(|f| (f.data_type().clone(), f.is_nullable()))
        .collect();
    Ok((typed_rows(&schema, &frame.collect().await?)?, types))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let (store_root, leaf_a, leaf_b, native, s3_endpoint) =
        match args.as_slice() {
            [mode, root] if mode == "generate" => {
                write_export_table(
                    &Path::new(root).join("export-mem"),
                    2,
                    EXPORT_MEMORY_ROWS,
                    8192,
                )?;
                join_routes_support::write_tables(Path::new(root))?;
                return write_table(
                    &Path::new(root).join("qualify"),
                    URI,
                    FILES,
                    ROWS_PER_FILE,
                    ROW_GROUP,
                    WIDTH,
                    FILES * ROWS_PER_FILE / 2,
                );
            }
            [mode, root, leaf_a, leaf_b, native, s3] if mode == "run" => {
                (root, leaf_a, leaf_b, native, s3)
            }
            _ => return Err(
                "expected generate STORE_ROOT or run STORE_ROOT LEAF_A LEAF_B NATIVE S3_ENDPOINT"
                    .into(),
            ),
        };
    let secret = std::env::var("LEAF_SHARED_SECRET")?;
    let leaf_pool = Arc::new(LeafClient::new(
        vec![leaf_a.clone(), leaf_b.clone()],
        secret.clone(),
        1,
    )?);
    let native_pool = Arc::new(LeafClient::new(vec![native.clone()], secret, 2)?);
    let pools = (leaf_pool.clone(), native_pool.clone());
    let options = HarnessOptions {
        executor: Executor::Http {
            leaf_pool,
            native_pool: Some(native_pool),
        },
        ..Default::default()
    };
    let store = Arc::new(LocalFileSystem::new_with_prefix(store_root)?);
    let mut wide = grouped_or_wide(false);
    // Wide projected row groups cross the leaf threshold; narrow projections stay on Workers.
    wide.limits.max_buffered_bytes = 20_000;
    for (name, mut request) in [
        ("grouped", grouped_or_wide(true)),
        ("wide", wide),
        ("high-cardinality", high_cardinality(8)),
    ] {
        request.snapshot_version = Some(0);
        let (expected, _) = run_query_with_store(
            URI,
            request.clone(),
            HarnessOptions::default(),
            store.clone(),
        )
        .await?;
        let start = Instant::now();
        let (actual, metrics) =
            run_query_with_store(URI, request, options.clone(), store.clone()).await?;
        let wall = start.elapsed();
        assert_eq!(actual.schema(), expected.schema());
        let row_count = actual.num_rows();
        assert_eq!(rows(&[actual]), rows(&[expected]), "{name}");
        assert_eq!(
            metrics.rows_after_dv,
            (FILES * ROWS_PER_FILE - FILES / 2 * 3) as u64
        );
        assert_eq!(metrics.tasks, (FILES * ROWS_PER_FILE / ROW_GROUP) as u64);
        if name == "wide" {
            assert_eq!(metrics.placement.native, metrics.tasks);
        } else {
            assert_eq!(metrics.placement.leaf, metrics.tasks);
            assert_eq!(
                metrics.partitions.len(),
                if name == "grouped" { 0 } else { 8 }
            );
        }
        println!(
            "workload={name} oracle=identical rows={row_count} version={} partitions={} tasks={} leaf={} native={} bytes_fetched={} peak_task_buffered={} peak_queued_bytes={} peak_partition_state_bytes={} retries={} wall_ms={}",
            metrics.contract_version,
            metrics.partitions.len(),
            metrics.tasks,
            metrics.placement.leaf,
            metrics.placement.native,
            metrics.bytes_fetched,
            metrics.peak_buffered_bytes,
            metrics.exchange.peak_queued_bytes,
            metrics.partitions.iter().map(|p| p.peak_state_bytes).max().unwrap_or(0),
            metrics.retries,
            wall.as_millis(),
        );
        for (label, url) in [("leaf-1", leaf_a), ("leaf-2", leaf_b), ("native", native)] {
            let stats = metrics
                .endpoints
                .get(&format!("{url}/scan"))
                .cloned()
                .unwrap_or_default();
            assert_eq!(
                stats.tasks_served > 0,
                (name == "wide") == (label == "native")
            );
            println!(
                "  endpoint={label} url={url} tasks={} retries={} bytes_fetched={} wall_ms={}",
                stats.tasks_served,
                stats.retries,
                stats.bytes_fetched,
                stats.wall.as_millis()
            );
        }
    }

    // Workload 4: partitioned Parquet export through both Workers and the native executor into
    // ONE shared output bucket (Miniflare's local R2 `exports`: the Workers write through their
    // R2 binding, the native executor and this coordinator through the same bucket's local S3
    // endpoint).
    let s3 = object_store::aws::AmazonS3Builder::new()
        .with_endpoint(s3_endpoint)
        .with_bucket_name("exports")
        .with_region("auto")
        .with_access_key_id(std::env::var("E2E_S3_ACCESS_KEY_ID")?)
        .with_secret_access_key(std::env::var("E2E_S3_SECRET_ACCESS_KEY")?)
        .with_allow_http(true)
        .build()?;
    let output: Arc<dyn CommitStore> = Arc::new(ObjectStoreCommitStore::new(Arc::new(s3)));
    // The coordinator CASes only with ETags the store issued. Miniflare's local S3 endpoint
    // refuses a syntactically invalid `If-Match` (the probe's synthetic wrong ETag) with a 500,
    // which fails closed; every check with an issued ETag (current, stale, missing, races) must
    // be honoured.
    use axon_object_commit::probe::Outcome;
    let probe = axon_object_commit::probe::probe(output.as_ref(), "probe/", 4).await;
    let mut violations = Vec::new();
    for check in &probe.checks {
        let ok = match (&check.outcome, check.name) {
            (Outcome::Honoured, _) => true,
            (Outcome::Error(e), "if_match_wrong_etag") => e.contains("Invalid ETag"),
            _ => false,
        };
        if !ok {
            violations.push(format!("{}: {:?}", check.name, check.outcome));
        }
    }
    println!(
        "shared-output probe backend={} create_only={} issued_etag_cas={} malformed_if_match={}",
        probe.backend,
        probe.create_only(),
        violations.is_empty(),
        probe
            .checks
            .iter()
            .find(|c| c.name == "if_match_wrong_etag")
            .map_or("absent", |c| if c.outcome == Outcome::Honoured {
                "precondition_failed"
            } else {
                "refused(500 Invalid ETag)"
            })
    );
    if !violations.is_empty() {
        return Err(
            format!("the shared output fails the conditional-write probe: {violations:?}").into(),
        );
    }
    let authorized = OutputRootV3::parse(OUTPUT_ROOT)?;
    let store: Arc<dyn ObjectStore> = store;
    let (leaf_pool, native_pool) = pools;
    let http = Executor::Http {
        leaf_pool,
        native_pool: Some(native_pool),
    };
    let mut request = export_request("e2e-export", &["id", "bucket", "payload", "key"], 1);
    request.snapshot_version = Some(0);
    let engine = Arc::new(DefaultEngineBuilder::new(store.clone()).build());
    let ids: Vec<String> = ScanCoordinator::new(URI, engine, store.clone())
        .plan_scan(request.clone())
        .await?
        .tasks
        .iter()
        .map(|t| t.task.task_id().to_string())
        .collect();
    let faults = ExportFaults {
        duplicate_invocation: [ids[1].clone(), ids[4].clone()].into(),
        duplicate_delivery: [ids[0].clone()].into(),
        lose_first_answer: [ids[2].clone()].into(),
    };
    let options = ExportOptions {
        executor: http.clone(),
        native_every: Some(3),
        faults,
        ..ExportOptions::default()
    };
    let start = Instant::now();
    let (sealed, summary) = run_export(
        URI,
        request,
        ExportSpec::new(
            format!("{OUTPUT_ROOT}partitioned/"),
            export_partitioning("bucket", None),
        ),
        options,
        store.clone(),
        output.clone(),
        authorized.clone(),
    )
    .await?;
    let wall = start.elapsed();
    let (actual, totals) = export_rows(output.as_ref(), &sealed, &authorized).await?;
    let expected = oracle(store.clone(), URI, "SELECT id, bucket, payload, key FROM t").await?;
    assert_eq!(actual, expected, "partitioned-export");
    assert_eq!((totals.parts, totals.rows), (summary.parts, summary.rows));
    assert_eq!(summary.accepted, summary.tasks);
    assert_eq!(
        (summary.refused, summary.dropped, summary.redelivered),
        (2, 1, 1)
    );
    assert!(summary.placement.leaf > 0 && summary.placement.native > 0);
    println!(
        "workload=partitioned-export oracle=identical partitioning=columns(bucket) {} total_wall_ms={}",
        export_line(&summary),
        wall.as_millis()
    );
    for (label, url) in [("leaf-1", leaf_a), ("leaf-2", leaf_b), ("native", native)] {
        let e = summary
            .endpoints
            .get(&format!("{url}/v3/tasks"))
            .cloned()
            .unwrap_or_default();
        assert!(e.receipts > 0, "{label} wrote to the shared output");
        println!(
            "  endpoint={label} receipts={} peak_sink_bytes={} max_part_bytes={} wasm_memory_bytes={} wall_ms={}",
            e.receipts,
            e.peak_sink_bytes,
            e.max_part_bytes,
            e.wasm_memory_bytes,
            e.wall.as_millis()
        );
    }

    // Workload 3R: the high-cardinality aggregate through remote reducers. Stage 1 writes
    // partial aggregate states from both Workers and the native executor into the shared bucket;
    // stage 2 runs one FinalAggregate reducer per partition on the native executor, reading only
    // its partition of stage 1's seal; the coordinator publishes stage 2 and this reads it back.
    let mut request = high_cardinality(8);
    request.query_id = "e2e-remote-reducers".into();
    request.snapshot_version = Some(0);
    let reduce_options = ReduceOptions {
        executor: http.clone(),
        native_every: Some(4),
        faults: ReduceFaults {
            lose_first_reducer_answer: [2].into(),
            duplicate_reducer_delivery: [5].into(),
            ..ReduceFaults::default()
        },
        ..ReduceOptions::default()
    };
    let start = Instant::now();
    let (sealed, summary) = run_reduce(
        URI,
        request,
        ReduceSpec::new(format!("{OUTPUT_ROOT}reduce/"), 8),
        reduce_options,
        store.clone(),
        output.clone(),
        authorized.clone(),
    )
    .await?;
    let wall = start.elapsed();
    let (batch, parts, totals) = read_reduce(output.as_ref(), &sealed, &authorized).await?;
    let expected = oracle(
        store.clone(),
        URI,
        "SELECT key, COUNT(*) AS n, COUNT(DISTINCT item) AS d, SUM(id) AS s FROM t GROUP BY key",
    )
    .await?;
    let row_count = batch.num_rows();
    assert_eq!(rows(&[batch]), expected, "remote-reducers");
    let (p1, p2) = (&summary.partial, &summary.final_stage);
    assert_eq!((p1.accepted, p2.accepted), (p1.tasks, 8));
    assert_eq!((totals.parts, totals.rows), (p2.parts, p2.rows));
    assert!(p1.placement.leaf > 0 && p1.placement.native > 0);
    assert_eq!(p1.attempts, p1.tasks, "stage 1 ran once per task");
    assert_eq!(summary.reducers[2].attempts, 2, "only partition 2 reran");
    assert!(parts
        .iter()
        .all(|p| summary.reducers[p.partition as usize].task_id == p.task_id));
    println!(
        "workload=3R-remote-reducers oracle=identical rows={row_count} partitions={} \
         total_wall_ms={}",
        sealed.num_partitions,
        wall.as_millis()
    );
    println!(
        "  stage=partial tasks={} leaf={} native={} attempts={} parts={} groups={} bytes={} \
         peak_sink_bytes={} max_part_bytes={} peak_task_buffered={} coordinator_payload_bytes={} \
         max_result_bytes={} wall_ms={}",
        p1.tasks,
        p1.placement.leaf,
        p1.placement.native,
        p1.attempts,
        p1.parts,
        p1.rows,
        p1.bytes,
        p1.peak_sink_bytes,
        p1.max_part_bytes,
        p1.peak_task_buffered,
        p1.coordinator_payload_bytes,
        p1.max_result_bytes,
        p1.wall.as_millis()
    );
    println!(
        "  stage=final reducers={} attempts={} dropped={} redelivered={} parts={} rows={} \
         bytes={} coordinator_payload_bytes={} max_result_bytes={} max_reducer_state_bytes={} \
         wall_ms={}",
        p2.tasks,
        p2.attempts,
        p2.dropped,
        p2.redelivered,
        p2.parts,
        p2.rows,
        p2.bytes,
        p2.coordinator_payload_bytes,
        p2.max_result_bytes,
        summary.max_reducer_state_bytes(),
        p2.wall.as_millis()
    );
    for r in &summary.reducers {
        let m = &r.metrics;
        assert_eq!(
            r.endpoint.as_deref(),
            Some(format!("{native}/v3/tasks").as_str()),
            "reducers run on the native executor"
        );
        println!(
            "  reducer partition={} fence={} attempts={} input_tasks={} input_parts={} \
             input_bytes={} input_groups={} peak_groups={} peak_distinct_values={} \
             peak_state_bytes={} peak_buffered_bytes={} output_rows={} output_bytes={}",
            r.partition,
            r.fence,
            r.attempts,
            m.input_tasks,
            m.input_parts,
            m.input_bytes,
            m.input_groups,
            m.peak_groups,
            m.peak_distinct_values,
            m.peak_state_bytes,
            m.peak_buffered_bytes,
            m.output_rows,
            m.output_bytes
        );
    }
    for (label, url) in [("leaf-1", leaf_a), ("leaf-2", leaf_b), ("native", native)] {
        let receipts = summary
            .endpoints
            .get(&format!("{url}/v3/tasks"))
            .copied()
            .unwrap_or(0);
        assert!(
            receipts > 0,
            "{label} wrote partial states to the shared output"
        );
        println!("  endpoint={label} stage=partial receipts={receipts}");
    }

    // Workload 3J: a distributed inner equijoin of the table with itself on its scattered key.
    // Both inputs are hash-exchanged by both Workers and the native executor into the shared
    // bucket as axon-row-exchange-v1 Arrow IPC parts (8 partitions); stage 2 runs one
    // DataFusion 56 hash join per partition on the native executor, reading only its partition
    // of both seals; the coordinator publishes it and this reads it back.
    let join_request = |projection: &[&str]| ScanRequest {
        query_id: "e2e-hash-join".into(),
        snapshot_version: Some(0),
        projection: projection.iter().map(|c| c.to_string()).collect(),
        predicate: None,
        aggregate: None,
        limits: axon_scan_task::TaskLimitsV2 {
            max_buffered_bytes: 64 << 20,
            max_groups: 1,
            max_output_bytes: 256 << 20,
            deadline_ms: 600_000,
            max_distinct_values: 1,
        },
        output_partitions: None,
        target_task_bytes: 1,
    };
    let mut spec = JoinSpec::new(format!("{OUTPUT_ROOT}join/"), 8, &["key"], &["key"]);
    // Workload 3J is the hash route (3B is the broadcast route, 3S the skewed hash route).
    spec.route = axon_scan_coordinator::JoinRoute::Hash;
    spec.output_names = Some(
        ["l_id", "l_key", "l_bucket", "r_key", "r_item", "r_payload"]
            .iter()
            .map(|s| s.to_string())
            .collect(),
    );
    let left_request = join_request(&["id", "key", "bucket"]);
    let right_request = join_request(&["key", "item", "payload"]);
    let engine = Arc::new(DefaultEngineBuilder::new(store.clone()).build());
    let coordinator = ScanCoordinator::new(URI, engine, store.clone());
    let planned = axon_scan_coordinator::plan_join(
        (&coordinator, left_request.clone()),
        (&coordinator, right_request.clone()),
        spec.clone(),
    )
    .await?;
    let exchange_ids = |side| -> Vec<String> {
        planned
            .stage(side)
            .tasks
            .iter()
            .map(|t| t.task_id().to_string())
            .collect()
    };
    let left_ids = exchange_ids(axon_scan_task::v3::JoinSideV3::Left);
    let right_ids = exchange_ids(axon_scan_task::v3::JoinSideV3::Right);
    // The first left task is leaf-planned (a Worker runs it); a second invocation of its attempt
    // runs on the native executor, and both invocations' parts must be byte-identical.
    let cross_task = left_ids[0].clone();
    assert_eq!(
        planned.stage(axon_scan_task::v3::JoinSideV3::Left).tasks[0].placement,
        axon_scan_coordinator::Placement::Leaf
    );
    let join_options = JoinOptions {
        executor: http.clone(),
        native_every: Some(4),
        faults: JoinFaults {
            left: ExchangeFaults {
                duplicate_invocation: [left_ids[1].clone()].into(),
                lose_first_answer: [left_ids[2].clone()].into(),
                cross_placement_invocation: [cross_task.clone()].into(),
                ..ExchangeFaults::default()
            },
            right: ExchangeFaults {
                duplicate_delivery: [right_ids[0].clone()].into(),
                ..ExchangeFaults::default()
            },
            lose_first_join_answer: [2].into(),
            duplicate_join_delivery: [5].into(),
            ..JoinFaults::default()
        },
        ..JoinOptions::default()
    };
    let input = |request: ScanRequest| JoinInput {
        table_uri: URI.into(),
        request,
        store: store.clone(),
    };
    let start = Instant::now();
    let (sealed, summary) = run_join(
        input(left_request),
        input(right_request),
        spec,
        join_options,
        output.clone(),
        authorized.clone(),
    )
    .await?;
    let wall = start.elapsed();
    let (batch, parts, totals) = read_join(output.as_ref(), &sealed, &authorized).await?;
    let (expected, expected_types) = oracle_join(
        store.clone(),
        URI,
        URI,
        "SELECT l.id AS l_id, l.key AS l_key, l.bucket AS l_bucket, r.key AS r_key, \
         r.item AS r_item, r.payload AS r_payload FROM l JOIN r ON l.key = r.key",
    )
    .await?;
    let got_types: Vec<_> = batch
        .schema()
        .fields()
        .iter()
        .map(|f| (f.data_type().clone(), f.is_nullable()))
        .collect();
    assert_eq!(got_types, expected_types, "hash-join typed schema");
    let row_count = batch.num_rows();
    assert!(
        typed_rows(&batch.schema(), &[batch])? == expected,
        "hash-join: typed rows differ"
    );
    // WASM vs native: the same exchange attempt's parts from a Worker and the native executor.
    let invocation_parts = |invocation: &str| {
        let identity = axon_scan_task::v3::TaskIdentityV3 {
            execution_id: sealed.execution_id.clone(),
            plan_digest: sealed.plan_digest.clone(),
            // The hash route's inputs are its left then right exchanges.
            stage_id: sealed.inputs[0].0.clone(),
            task_id: cross_task.clone(),
            fence: 1,
            invocation_id: invocation.into(),
        };
        let output = output.clone();
        let prefix: Result<String, Box<dyn std::error::Error>> =
            OutputRootV3::parse(&sealed.output_root)
                .map_err(Into::into)
                .and_then(|root| root.attempt_prefix(&identity).map_err(Into::into));
        async move {
            let prefix = prefix?;
            let mut parts = Vec::new();
            for object in output.list(&prefix).await? {
                if object.key.ends_with(".rows") {
                    let got = output.get(&object.key, 1 << 30).await?.ok_or("part gone")?;
                    parts.push((object.key[prefix.len()..].to_string(), got.bytes));
                }
            }
            parts.sort();
            Ok::<_, Box<dyn std::error::Error>>(parts)
        }
    };
    let (worker_parts, native_parts) = (
        invocation_parts("f1-i1").await?,
        invocation_parts("f1-i2").await?,
    );
    assert!(
        !worker_parts.is_empty(),
        "the Worker invocation wrote parts"
    );
    assert!(
        worker_parts == native_parts,
        "WASM and native exchange parts differ"
    );
    let cross_bytes: usize = worker_parts.iter().map(|(_, b)| b.len()).sum();
    let (l, r, j) = (&summary.left, &summary.right, &summary.join_stage);
    assert_eq!((l.accepted, r.accepted, j.accepted), (l.tasks, r.tasks, 8));
    assert_eq!((totals.parts, totals.rows), (j.parts, j.rows));
    assert!(l.placement.leaf > 0 && l.placement.native > 0);
    assert!(r.placement.leaf > 0 && r.placement.native > 0);
    assert_eq!(
        l.attempts,
        l.tasks + 1,
        "only the lost exchange answer reran"
    );
    assert_eq!(r.attempts, r.tasks);
    assert_eq!(summary.joins[2].attempts, 2, "only partition 2 reran");
    assert_eq!(j.redelivered, 1);
    assert!(parts
        .iter()
        .all(|p| summary.joins[p.partition as usize].task_id == p.task_id));
    println!(
        "workload=3J-hash-join oracle=identical rows={row_count} partitions={} build={:?} \
         keys=key total_wall_ms={}",
        sealed.num_partitions,
        summary.build_side.unwrap(),
        wall.as_millis()
    );
    println!(
        "  wasm-vs-native task={cross_task} parts={} bytes={cross_bytes} identical=true",
        worker_parts.len()
    );
    for (name, s) in [("left", l), ("right", r)] {
        println!(
            "  stage={name} tasks={} leaf={} native={} attempts={} refused={} dropped={} \
             redelivered={} parts={} rows={} bytes={} peak_sink_bytes={} max_part_bytes={} \
             peak_task_buffered={} coordinator_payload_bytes={} max_result_bytes={} wall_ms={}",
            s.tasks,
            s.placement.leaf,
            s.placement.native,
            s.attempts,
            s.refused,
            s.dropped,
            s.redelivered,
            s.parts,
            s.rows,
            s.bytes,
            s.peak_sink_bytes,
            s.max_part_bytes,
            s.peak_task_buffered,
            s.coordinator_payload_bytes,
            s.max_result_bytes,
            s.wall.as_millis()
        );
    }
    println!(
        "  stage=join joins={} attempts={} dropped={} redelivered={} parts={} rows={} bytes={} \
         coordinator_payload_bytes={} max_result_bytes={} max_pool_bytes={} wall_ms={}",
        j.tasks,
        j.attempts,
        j.dropped,
        j.redelivered,
        j.parts,
        j.rows,
        j.bytes,
        j.coordinator_payload_bytes,
        j.max_result_bytes,
        summary.max_pool_bytes(),
        j.wall.as_millis()
    );
    for t in &summary.joins {
        let m = &t.metrics;
        assert_eq!(
            t.endpoint.as_deref(),
            Some(format!("{native}/v3/tasks").as_str()),
            "joins run on the native executor"
        );
        println!(
            "  join partition={} fence={} attempts={} build_parts={} build_bytes={} \
             build_rows={} probe_parts={} probe_bytes={} probe_rows={} peak_pool_bytes={} \
             peak_buffered_bytes={} output_rows={} output_bytes={}",
            t.partition,
            t.fence,
            t.attempts,
            m.build_parts,
            m.build_bytes,
            m.build_rows,
            m.probe_parts,
            m.probe_bytes,
            m.probe_rows,
            m.peak_pool_bytes,
            m.peak_buffered_bytes,
            m.output_rows,
            m.output_bytes
        );
    }
    for (label, url) in [("leaf-1", leaf_a), ("leaf-2", leaf_b), ("native", native)] {
        let receipts = summary
            .endpoints
            .get(&format!("{url}/v3/tasks"))
            .copied()
            .unwrap_or(0);
        assert!(
            receipts > 0,
            "{label} wrote exchange parts to the shared output"
        );
        println!("  endpoint={label} stage=exchange receipts={receipts}");
    }

    // Workloads 3B (broadcast join) and 3S (skewed hash join with probe splitting).
    let routes = join_routes_support::Ctx {
        store: store.clone(),
        output: output.clone(),
        authorized: authorized.clone(),
        executor: http.clone(),
        output_root: OUTPUT_ROOT,
        qualify_uri: URI,
        endpoints: [("leaf-1", leaf_a), ("leaf-2", leaf_b), ("native", native)],
    };
    join_routes_support::broadcast_workload(&routes).await?;
    join_routes_support::skew_workload(&routes).await?;

    // Workloads 6S, 6K and 6W: ORDER BY (forced spill, multi-pass merge), top-k and
    // ROW_NUMBER through the same shared bucket.
    sort_support::run_workloads(
        URI,
        OUTPUT_ROOT,
        store.clone(),
        output.clone(),
        authorized.clone(),
        http.clone(),
        native,
    )
    .await?;

    // Part memory on the Workers: 4 MiB parts of a high-entropy table, one task per file.
    let mut request = export_request("e2e-export-memory", &["id", "payload"], 8 << 20);
    request.snapshot_version = Some(0);
    let options = ExportOptions {
        executor: http,
        ..ExportOptions::default()
    };
    let (sealed, summary) = run_export(
        EXPORT_MEMORY_URI,
        request,
        ExportSpec::new(
            format!("{OUTPUT_ROOT}memory/"),
            PartitioningSpecV3::single(),
        ),
        options,
        store.clone(),
        output.clone(),
        authorized.clone(),
    )
    .await?;
    let (actual, _) = export_rows(output.as_ref(), &sealed, &authorized).await?;
    let expected = oracle(
        store.clone(),
        EXPORT_MEMORY_URI,
        "SELECT id, payload FROM t",
    )
    .await?;
    assert_eq!(actual, expected, "export-part-memory");
    assert!(summary.max_part_bytes > 3 << 20 && summary.max_part_bytes <= (4 << 20) + (256 << 10));
    println!(
        "workload=export-part-memory oracle=identical part_target=4194304 {}",
        export_line(&summary)
    );
    for (label, url) in [("leaf-1", leaf_a), ("leaf-2", leaf_b)] {
        let e = summary
            .endpoints
            .get(&format!("{url}/v3/tasks"))
            .cloned()
            .unwrap_or_default();
        println!(
            "  endpoint={label} receipts={} peak_sink_bytes={} max_part_bytes={} wasm_memory_bytes={}",
            e.receipts, e.peak_sink_bytes, e.max_part_bytes, e.wasm_memory_bytes
        );
    }
    Ok(())
}
