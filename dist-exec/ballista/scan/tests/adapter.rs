mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::sync::Arc;

use arrow::array::Int64Array;
use arrow::datatypes::Schema;
use axon_ballista_scan::{
    AdmissionRegistry, ScanLogicalCodec, ScanPhysicalCodec, ScanSliceResolver,
};
use ballista_core::execution_plans::plan_algebra::PartitionSliceableResolver;
use ballista_core::serde::protobuf::{
    ExecuteQueryParams, KeyValuePair, execute_query_params::Query,
    scheduler_grpc_client::SchedulerGrpcClient,
};
use ballista_core::version::insert_version_header;
use ballista_scheduler::state::task_builder::restrict_plan_to_partitions;
use datafusion::common::stats::Precision;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::{ExecutionPlanProperties, Partitioning, displayable};
use datafusion::prelude::SessionContext;
use datafusion_proto::bytes::physical_plan_to_bytes;
use datafusion_proto::logical_plan::LogicalExtensionCodec;
use datafusion_proto::physical_plan::{DefaultPhysicalProtoConverter, PhysicalExtensionCodec};
use serde_json::{Value, json};
use tempfile::tempdir;
use url::Url;

use support::{
    Fault, LocalRunner, Loopback, admit, file_url, fixture, native, query, typed_multiset,
};

async fn parity(distributed: &SessionContext, local: &SessionContext, sql: &str) {
    let (actual_schema, actual) = query(distributed, sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let (expected_schema, expected) = query(local, sql).await.unwrap();
    assert_eq!(actual_schema, expected_schema, "{sql}");
    assert_eq!(
        typed_multiset(&actual, &actual_schema),
        typed_multiset(&expected, &expected_schema),
        "{sql}"
    );
}

fn i64_cell(batch: &arrow::array::RecordBatch, column: usize) -> i64 {
    batch
        .column(column)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn staged_sql_matches_kernel_with_both_assignment_widths() {
    let root = file_url(&fixture("multi-rg-dv"));
    let local = native(root.clone(), 1).await;
    let registry = Arc::new(AdmissionRegistry::default());
    let table = admit(&registry, "fact", &root, 1, 16 << 20).await;
    let runner = Arc::new(LocalRunner::default());
    let services = Loopback::start(registry.clone(), runner.clone()).await;
    for (adaptive, cap) in [(false, 1), (true, 0)] {
        let ctx = services.context(registry.clone(), adaptive, cap).await;
        ctx.register_table("fact", table.clone()).unwrap();

        runner.take_calls();
        parity(&ctx, &local, "SELECT id FROM fact").await;
        let calls = runner.take_calls();
        assert_eq!(calls.len(), 5, "{calls:?}");
        let mut attempts = BTreeMap::new();
        for call in &calls {
            assert_eq!(call.task_attempt, 0);
            attempts
                .entry((
                    &call.job,
                    call.stage,
                    call.stage_attempt,
                    call.task,
                    call.scan,
                ))
                .or_insert_with(Vec::new)
                .push(call.slice);
        }
        let slices: BTreeSet<_> = calls.iter().map(|call| call.slice).collect();
        assert_eq!(slices, (0..5).collect());
        if cap == 1 {
            assert_eq!(attempts.len(), 5, "{attempts:?}");
        } else {
            assert!(
                attempts.values().any(|slices| slices.len() > 1),
                "{attempts:?}"
            );
        }

        let (_, result) = query(&ctx, "SELECT COUNT(*) FROM fact").await.unwrap();
        assert_eq!(i64_cell(&result[0], 0), 105);
        assert!(
            !runner.take_calls().is_empty(),
            "COUNT(*) must execute the scan"
        );
        let (_, result) = query(&ctx, "SELECT COUNT(*), SUM(id) FROM fact")
            .await
            .unwrap();
        assert_eq!(
            (i64_cell(&result[0], 0), i64_cell(&result[0], 1)),
            (105, 5755)
        );

        for sql in [
            "SELECT id FROM fact WHERE value LIKE 'v%'",
            "SELECT a.id FROM fact AS a JOIN fact AS b ON a.id = b.id WHERE a.id < 80",
            "SELECT id FROM fact WHERE id < 50 UNION ALL SELECT id FROM fact WHERE id > 60",
            "SELECT id FROM fact WHERE id > (SELECT AVG(id) FROM fact)",
            "SELECT id % 7 AS grp, SUM(id), COUNT(*) FROM fact GROUP BY id % 7",
        ] {
            parity(&ctx, &local, sql).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admission_pins_before_new_commit_and_caches_projection() {
    let fixture = fixture("multi-rg-dv");
    let staged = tempdir().unwrap();
    fs::create_dir(staged.path().join("_delta_log")).unwrap();
    for entry in fs::read_dir(&fixture).unwrap().filter_map(Result::ok) {
        if entry.path().is_file() {
            fs::copy(entry.path(), staged.path().join(entry.file_name())).unwrap();
        }
    }
    let version0 = "_delta_log/00000000000000000000.json";
    let version1 = "_delta_log/00000000000000000001.json";
    fs::copy(fixture.join(version0), staged.path().join(version0)).unwrap();
    let root = file_url(staged.path());
    let registry = Arc::new(AdmissionRegistry::default());
    let table = admit(&registry, "fact", &root, 0, 16 << 20).await;
    assert_eq!(registry.plans_built(), 1);
    fs::copy(fixture.join(version1), staged.path().join(version1)).unwrap();

    let runner = Arc::new(LocalRunner::default());
    let services = Loopback::start(registry.clone(), runner.clone()).await;
    let ctx = services.context(registry.clone(), true, 1).await;
    ctx.register_table("fact", table).unwrap();
    for _ in 0..2 {
        let (_, result) = query(&ctx, "SELECT COUNT(*), SUM(id) FROM fact")
            .await
            .unwrap();
        assert_eq!(
            (i64_cell(&result[0], 0), i64_cell(&result[0], 1)),
            (110, 5995)
        );
        assert_eq!(registry.plans_built(), 2);
        assert!(!runner.take_calls().is_empty());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn staged_failures_retry_only_transient_io_and_discard_partial_rows() {
    let root = file_url(&fixture("multi-rg-dv"));
    let local = native(root.clone(), 1).await;
    let registry = Arc::new(AdmissionRegistry::default());
    let table = admit(&registry, "fact", &root, 1, 16 << 20).await;
    for fault in [Fault::Once, Fault::Terminal] {
        let runner = Arc::new(LocalRunner::with_fault(fault));
        let services = Loopback::start(registry.clone(), runner.clone()).await;
        let ctx = services.context(registry.clone(), false, 1).await;
        ctx.register_table("fact", table.clone()).unwrap();
        match fault {
            Fault::Once => parity(&ctx, &local, "SELECT id FROM fact").await,
            Fault::Terminal => assert!(
                query(&ctx, "SELECT id FROM fact")
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("terminal scan runner failure")
            ),
        }
        assert_eq!(runner.partial_batches(), 1);
        let attempts: Vec<_> = runner
            .take_calls()
            .into_iter()
            .filter(|call| call.slice == 0)
            .map(|call| call.task_attempt)
            .collect();
        match fault {
            Fault::Once => assert_eq!(attempts, [0, 1]),
            Fault::Terminal => assert_eq!(attempts, [0]),
        }
    }
}

fn with_changed_field(payload: &[u8], path: &[&str], value: Value) -> Vec<u8> {
    let split = payload.iter().position(|b| *b == b'{').unwrap();
    let mut parsed: Value = serde_json::from_slice(&payload[split..]).unwrap();
    let mut field = &mut parsed;
    for segment in path {
        field = &mut field[*segment];
    }
    *field = value;
    [
        payload[..split].to_vec(),
        serde_json::to_vec(&parsed).unwrap(),
    ]
    .concat()
}

#[tokio::test]
async fn codecs_check_pin_schema_and_slice_identity() {
    let registry = Arc::new(AdmissionRegistry::default());
    let table = admit(
        &registry,
        "fact",
        &file_url(&fixture("multi-rg-dv")),
        1,
        16 << 20,
    )
    .await;
    let native_only = admit(
        &registry,
        "oversize",
        &file_url(&fixture("multi-rg-dv")),
        1,
        1,
    )
    .await;
    let ctx = SessionContext::new();
    let state = ctx.state();
    let task = ctx.task_ctx();
    let name = "fact".into();
    let logical = ScanLogicalCodec::new(registry.clone());
    let physical = ScanPhysicalCodec::new(registry);
    let converter = DefaultPhysicalProtoConverter {};

    let mut provider_bytes = Vec::new();
    logical
        .try_encode_table_provider(&name, table.clone(), &mut provider_bytes)
        .unwrap();
    let decoded = logical
        .try_decode_table_provider(&provider_bytes, &name, table.schema(), &task)
        .unwrap();
    assert_eq!(decoded.schema(), table.schema());
    assert!(
        logical
            .try_decode_table_provider(&provider_bytes, &"other".into(), table.schema(), &task)
            .is_err()
    );
    assert!(
        logical
            .try_decode_table_provider(&provider_bytes, &name, Arc::new(Schema::empty()), &task)
            .is_err()
    );
    let bad_digest: Value = serde_json::to_value([0u8; 32]).unwrap();
    for (key, bad) in [
        ("version", json!(99)),
        ("name", json!("other")),
        ("admission_id", json!(999)),
        ("snapshot_version", json!(0)),
        ("root_digest", bad_digest.clone()),
        ("schema_digest", bad_digest.clone()),
        ("slices", json!([0])),
    ] {
        let bytes = with_changed_field(&provider_bytes, &[key], bad);
        assert!(
            logical
                .try_decode_table_provider(&bytes, &name, table.schema(), &task)
                .is_err(),
            "{key}"
        );
    }
    assert!(
        native_only
            .scan(&state, Some(&[0]), &[], None)
            .await
            .unwrap_err()
            .to_string()
            .contains("Worker placement")
    );

    let scan = decoded.scan(&state, Some(&[0]), &[], None).await.unwrap();
    assert!(matches!(
        scan.output_partitioning(),
        Partitioning::UnknownPartitioning(5)
    ));
    assert!(scan.output_ordering().is_none());
    assert_eq!(
        StatisticsContext::new()
            .compute(scan.as_ref(), &StatisticsArgs::new())
            .unwrap()
            .num_rows,
        Precision::Absent
    );
    let resolver = ScanSliceResolver;
    let collapse = Arc::new(CoalescePartitionsExec::new(scan.clone()));
    let restricted = restrict_plan_to_partitions(collapse, &[0], Some(&resolver)).unwrap();
    assert_eq!(
        restricted.children()[0]
            .output_partitioning()
            .partition_count(),
        5
    );

    for (parts, display) in [(&[4, 0][..], "[4, 0]"), (&[2][..], "[2]"), (&[][..], "[]")] {
        let sliced = resolver
            .restrict_to_partitions(&scan, Vec::new(), parts)
            .unwrap()
            .unwrap();
        let mut bytes = Vec::new();
        physical.try_encode(sliced, &mut bytes, &converter).unwrap();
        let plan = physical.try_decode(&bytes, &[], &task, &converter).unwrap();
        assert_eq!(plan.output_partitioning().partition_count(), parts.len());
        assert!(
            displayable(plan.as_ref())
                .one_line()
                .to_string()
                .contains(display)
        );
    }

    let mut scan_bytes = Vec::new();
    physical
        .try_encode(scan, &mut scan_bytes, &converter)
        .unwrap();
    for (path, bad) in [
        (&["version"][..], json!(99)),
        (&["scan_id"][..], json!(999)),
        (&["table", "name"][..], json!("other")),
        (&["table", "snapshot_version"][..], json!(0)),
        (&["table", "root_digest"][..], bad_digest.clone()),
        (&["schema_digest"][..], bad_digest),
        (&["slices"][..], json!([5])),
        (&["slices"][..], json!([1, 1])),
    ] {
        let bytes = with_changed_field(&scan_bytes, path, bad);
        assert!(
            physical.try_decode(&bytes, &[], &task, &converter).is_err(),
            "{path:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scheduler_refuses_client_physical_plans_and_sql_writes() {
    let registry = Arc::new(AdmissionRegistry::default());
    let table = admit(
        &registry,
        "fact",
        &file_url(&fixture("multi-rg-dv")),
        1,
        16 << 20,
    )
    .await;
    let services = Loopback::start(registry.clone(), Arc::new(LocalRunner::default())).await;
    let ctx = services.context(registry, false, 1).await;
    ctx.register_table("fact", table).unwrap();
    for sql in [
        "CREATE VIEW x AS SELECT 1",
        "CREATE EXTERNAL TABLE x STORED AS PARQUET LOCATION '/tmp/no-such-table'",
        "INSERT INTO fact VALUES (1, 'row')",
        "COPY (SELECT 1) TO '/tmp/axon-ballista-refused-copy' STORED AS CSV",
    ] {
        assert!(query(&ctx, sql).await.is_err(), "{sql}");
    }

    let local = SessionContext::new();
    let plan = local
        .sql("SELECT 1")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let mut request = tonic::Request::new(ExecuteQueryParams {
        session_id: "physical-refusal".into(),
        query: Some(Query::PhysicalPlan(
            physical_plan_to_bytes(plan).unwrap().to_vec(),
        )),
        ..ExecuteQueryParams::default()
    });
    insert_version_header(request.metadata_mut());
    let mut client = SchedulerGrpcClient::connect(format!("http://{}", services.address))
        .await
        .unwrap();
    let error = client.execute_query_push(request).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(
        error
            .message()
            .contains("client-supplied physical plans are disabled"),
        "{error}"
    );

    let logical = local
        .sql("SELECT 1")
        .await
        .unwrap()
        .into_optimized_plan()
        .unwrap();
    let bytes = datafusion_proto::bytes::logical_plan_to_bytes(&logical).unwrap();
    let mut request = tonic::Request::new(ExecuteQueryParams {
        session_id: "pipelined-refusal".into(),
        query: Some(Query::LogicalPlan(bytes.to_vec())),
        settings: vec![KeyValuePair {
            key: ballista_core::config::BALLISTA_EXECUTION_MODE.into(),
            value: Some("pipelined".into()),
        }],
        ..ExecuteQueryParams::default()
    });
    insert_version_header(request.metadata_mut());
    let error = client.execute_query_push(request).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(
        error
            .message()
            .contains("Delta scans require staged Ballista execution"),
        "{error}"
    );
}

fn empty_fixture(from: &Path, to: &Path) {
    let version0 = "_delta_log/00000000000000000000.json";
    fs::create_dir(to.join("_delta_log")).unwrap();
    let original = fs::read_to_string(from.join(version0)).unwrap();
    let empty: Vec<_> = original
        .lines()
        .filter(|line| {
            let action: Value = serde_json::from_str(line).unwrap();
            action.get("protocol").is_some() || action.get("metaData").is_some()
        })
        .collect();
    assert_eq!(empty.len(), 2);
    fs::write(to.join(version0), empty.join("\n") + "\n").unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admitted_types_and_empty_tables_match_kernel() {
    let generated = tempdir().unwrap();
    let config = axon_dist_datagen::Config {
        rows: Some(8),
        files: Some(2),
        target_bytes: None,
        row_group_rows: 2,
        delete_percent: 0,
        null_percent: 25,
        ..axon_dist_datagen::Config::default()
    };
    let generated_root = Url::from_directory_path(generated.path()).unwrap();
    let manifest = axon_dist_datagen::generate(&generated_root, &config)
        .await
        .unwrap();
    let empty = tempdir().unwrap();
    empty_fixture(&fixture("multi-rg-dv"), empty.path());
    let registry = Arc::new(AdmissionRegistry::default());
    let runner = Arc::new(LocalRunner::default());
    let services = Loopback::start(registry.clone(), runner.clone()).await;
    for (root, pin, sql) in [
        (
            file_url(&fixture("basic_partitioned")),
            1,
            "SELECT * FROM fact WHERE letter IS NULL",
        ),
        (
            file_url(&fixture("data-reader-timestamp_ntz")),
            1,
            "SELECT * FROM fact",
        ),
        (
            generated_root.to_string(),
            manifest.snapshot_version,
            "SELECT id, event_ts, amount, payload FROM fact",
        ),
        (file_url(empty.path()), 0, "SELECT * FROM fact"),
    ] {
        let local = native(root.clone(), pin).await;
        let table = admit(&registry, "fact", &root, pin, 16 << 20).await;
        let ctx = services.context(registry.clone(), false, 1).await;
        ctx.register_table("fact", table).unwrap();
        parity(&ctx, &local, sql).await;
    }
}

#[derive(Clone, Default)]
struct CapturedLogs(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for CapturedLogs {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admitted_root_and_runner_credential_stay_private() {
    use axon_ballista_scan::{ScanAttempt, ScanError, ScanRunner};
    use axon_scan_task::ScanTask;
    use futures::stream::BoxStream;

    struct RefusingRunner(String);

    #[async_trait::async_trait]
    impl ScanRunner for RefusingRunner {
        async fn scan(
            &self,
            _: ScanAttempt,
            _: ScanTask,
        ) -> Result<BoxStream<'static, Result<arrow::array::RecordBatch, ScanError>>, ScanError>
        {
            assert!(!self.0.is_empty());
            Err(ScanError::Terminal)
        }
    }

    // Kernel's snapshot tracing has a table-root field. Capture the Ballista
    // and adapter targets that are safe to expose in the hosted process.
    let logs = CapturedLogs::default();
    tracing_subscriber::fmt()
        .with_ansi(false)
        .with_env_filter("ballista_scheduler=info,ballista_executor=info,axon_ballista_scan=info")
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .try_init()
        .unwrap();

    let temp = tempfile::Builder::new()
        .prefix("axon-root-canary-")
        .tempdir()
        .unwrap();
    let fixture = fixture("multi-rg-dv");
    for entry in fs::read_dir(&fixture).unwrap().map(Result::unwrap) {
        if entry.path().is_file() {
            fs::copy(entry.path(), temp.path().join(entry.file_name())).unwrap();
        }
    }
    fs::create_dir(temp.path().join("_delta_log")).unwrap();
    let log = "_delta_log/00000000000000000000.json";
    fs::copy(fixture.join(log), temp.path().join(log)).unwrap();
    let root = file_url(temp.path());
    let secret = "runner-credential-canary";
    let registry = Arc::new(AdmissionRegistry::default());
    let table = admit(&registry, "fact", &root, 0, 16 << 20).await;
    let logical = ScanLogicalCodec::new(registry.clone());
    let physical = ScanPhysicalCodec::new(registry.clone());
    let client = SessionContext::new();
    client.register_table("fact", table.clone()).unwrap();
    let plan = client
        .sql("SELECT id FROM fact")
        .await
        .unwrap()
        .into_optimized_plan()
        .unwrap();
    let logical_wire =
        datafusion_proto::bytes::logical_plan_to_bytes_with_extension_codec(&plan, &logical)
            .unwrap();
    let scan = table
        .scan(&client.state(), Some(&[0]), &[], None)
        .await
        .unwrap();
    let physical_wire = datafusion_proto::bytes::physical_plan_to_bytes_with_extension_codec(
        scan.clone(),
        &physical,
    )
    .unwrap();
    let rendered = displayable(scan.as_ref()).indent(false).to_string();

    let services = Loopback::start(registry.clone(), Arc::new(RefusingRunner(secret.into()))).await;
    let ctx = services.context(registry, false, 1).await;
    ctx.register_table("fact", table).unwrap();
    let error = query(&ctx, "SELECT id FROM fact")
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("terminal scan runner failure"), "{error}");
    let logs = logs.0.lock().unwrap();
    let logs = String::from_utf8_lossy(&logs);
    assert!(
        logs.contains("AxonDeltaScan"),
        "no Ballista physical plan was captured"
    );
    for output in [
        String::from_utf8_lossy(&logical_wire),
        String::from_utf8_lossy(&physical_wire),
        rendered.as_str().into(),
        error.as_str().into(),
        logs,
    ] {
        assert!(!output.contains(&root));
        assert!(!output.contains("axon-root-canary-"));
        assert!(!output.contains(secret));
    }
}
