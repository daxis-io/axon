mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::sync::Arc;

use arrow::array::Int64Array;
use arrow::datatypes::Schema;
use axon_ballista_scan::{
    AdmissionRegistry, ScanLogicalCodec, ScanPhysicalCodec, ScanSliceResolver,
    read_only_sql_options,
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
use datafusion::prelude::{ParquetReadOptions, SessionContext};
use datafusion_proto::bytes::{
    logical_plan_from_bytes_with_extension_codec, logical_plan_to_bytes_with_extension_codec,
    physical_plan_to_bytes,
};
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
    for (adaptive, cap) in [(false, 1), (false, 0), (true, 1), (true, 0)] {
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

        parity(&ctx, &local, "SELECT id FROM fact").await;
        let repeated = runner.take_calls();
        assert_eq!(repeated.len(), calls.len());
        assert!(
            repeated
                .iter()
                .all(|attempt| attempt.job == repeated[0].job)
        );
        assert!(calls.iter().all(|attempt| attempt.job == calls[0].job));
        assert_ne!(calls[0].job, repeated[0].job);

        let (_, result) = query(&ctx, "SELECT COUNT(*) FROM fact").await.unwrap();
        assert_eq!(i64_cell(&result[0], 0), 105);
        runner.take_calls();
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

fn stage_version_zero(source: &Path, target: &Path) {
    for entry in fs::read_dir(source).unwrap().map(Result::unwrap) {
        if entry.path().is_file() {
            fs::copy(entry.path(), target.join(entry.file_name())).unwrap();
        }
    }
    fs::create_dir(target.join("_delta_log")).unwrap();
    let log = "_delta_log/00000000000000000000.json";
    fs::copy(source.join(log), target.join(log)).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admission_pins_before_new_commit_and_caches_projection() {
    let fixture = fixture("multi-rg-dv");
    let staged = tempdir().unwrap();
    stage_version_zero(&fixture, staged.path());
    let version1 = "_delta_log/00000000000000000001.json";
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
    for (fault, retry) in [(Fault::Once, true), (Fault::Terminal, false)] {
        let runner = Arc::new(LocalRunner::with_fault(fault));
        let services = Loopback::start(registry.clone(), runner.clone()).await;
        let ctx = services.context(registry.clone(), false, 1).await;
        ctx.register_table("fact", table.clone()).unwrap();
        if retry {
            parity(&ctx, &local, "SELECT id FROM fact").await;
        } else {
            assert!(
                query(&ctx, "SELECT id FROM fact")
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("terminal scan runner failure")
            );
        }
        assert_eq!(runner.partial_batches(), 1);
        let attempts: Vec<_> = runner
            .take_calls()
            .into_iter()
            .filter(|call| call.slice == 0)
            .map(|call| call.task_attempt)
            .collect();
        assert_eq!(attempts, if retry { &[0, 1][..] } else { &[0][..] });
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn projection_planning_recovers_after_missing_footer() {
    let staged = tempdir().unwrap();
    stage_version_zero(&fixture("multi-rg-dv"), staged.path());
    let root = file_url(staged.path());
    let registry = Arc::new(AdmissionRegistry::default());
    let table = admit(&registry, "fact", &root, 0, 16 << 20).await;
    let state = SessionContext::new().state();

    let file = staged.path().join("part-00000-multi-rg.snappy.parquet");
    let held = staged.path().join("held.parquet");
    fs::rename(&file, &held).unwrap();
    let error = table.scan(&state, Some(&[0]), &[], None).await.unwrap_err();
    assert!(
        error.to_string().contains("Delta planning failed"),
        "{error}"
    );
    assert_eq!(registry.plans_built(), 2);

    fs::rename(held, file).unwrap();
    for _ in 0..2 {
        let plan = table.scan(&state, Some(&[0]), &[], None).await.unwrap();
        assert!(matches!(
            plan.output_partitioning(),
            Partitioning::UnknownPartitioning(5)
        ));
        assert_eq!(registry.plans_built(), 3);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeated_transient_failures_exhaust_the_ballista_attempt_limit() {
    let root = file_url(&fixture("multi-rg-dv"));
    let registry = Arc::new(AdmissionRegistry::default());
    let table = admit(&registry, "fact", &root, 1, 16 << 20).await;
    let runner = Arc::new(LocalRunner::with_fault(Fault::AlwaysTransient));
    let services = Loopback::start(registry.clone(), runner.clone()).await;
    let ctx = services.context(registry, false, 1).await;
    ctx.register_table("fact", table).unwrap();

    let error = query(&ctx, "SELECT COUNT(*) FROM fact")
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("failed 4 times"), "{error}");
    let calls = runner.take_calls();
    assert!(calls.iter().all(|call| call.slice == 0));
    assert_eq!(
        calls
            .iter()
            .map(|call| call.task_attempt)
            .collect::<Vec<_>>(),
        [0, 1, 2, 3]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retrying_a_multi_slice_task_preserves_the_exact_rows() {
    let root = file_url(&fixture("multi-rg-dv"));
    let local = native(root.clone(), 1).await;
    let registry = Arc::new(AdmissionRegistry::default());
    let table = admit(&registry, "fact", &root, 1, 16 << 20).await;
    let runner = Arc::new(LocalRunner::with_fault(Fault::BundledOnce));
    let services = Loopback::start(registry.clone(), runner.clone()).await;
    let ctx = services.context(registry, false, 0).await;
    ctx.register_table("fact", table).unwrap();

    parity(&ctx, &local, "SELECT id FROM fact").await;
    assert_eq!(runner.partial_batches(), 1);
    let calls = runner.take_calls();
    assert!(
        calls.iter().any(|retry| {
            retry.task_attempt == 1
                && calls.iter().any(|first| {
                    first.task_attempt == 0
                        && first.job == retry.job
                        && first.stage == retry.stage
                        && first.stage_attempt == retry.stage_attempt
                        && first.scan == retry.scan
                        && first.slice == retry.slice
                        && calls.iter().any(|sibling| {
                            sibling.task_attempt == 0
                                && sibling.job == first.job
                                && sibling.stage == first.stage
                                && sibling.stage_attempt == first.stage_attempt
                                && sibling.scan == first.scan
                                && sibling.task == first.task
                                && sibling.slice != first.slice
                        })
                })
        }),
        "no retry for an observed bundled task: {calls:?}"
    );
}

#[tokio::test]
async fn dropping_a_scan_stream_releases_the_runner_permit() {
    runner_permit_wait(false).await;
}

#[tokio::test]
async fn scan_slices_batches_without_reordering_or_rescanning() {
    use std::num::NonZeroUsize;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow::array::RecordBatch;
    use arrow::compute::concat_batches;
    use arrow::datatypes::SchemaRef;
    use axon_ballista_scan::{ScanAttempt, ScanError, ScanRunner};
    use axon_scan_task::ScanTask;
    use datafusion::execution::TaskContext;
    use datafusion::prelude::SessionConfig;
    use futures::{
        TryStreamExt,
        stream::{self, BoxStream},
    };

    #[derive(Default)]
    struct FixedBatchRunner(AtomicUsize);

    #[async_trait::async_trait]
    impl ScanRunner for FixedBatchRunner {
        async fn scan(
            &self,
            _: ScanAttempt,
            _: ScanTask,
            schema: SchemaRef,
        ) -> Result<BoxStream<'static, Result<RecordBatch, ScanError>>, ScanError> {
            self.0.fetch_add(1, Ordering::Relaxed);
            let ids = Int64Array::from(vec![Some(7), None, Some(-3), Some(11), None]);
            let batch = RecordBatch::try_new(schema, vec![Arc::new(ids)]).unwrap();
            Ok(Box::pin(stream::iter([Ok(batch)])))
        }
    }

    let registry = Arc::new(AdmissionRegistry::default());
    let table = admit(
        &registry,
        "fact",
        &file_url(&fixture("multi-rg-dv")),
        1,
        16 << 20,
    )
    .await;
    let state = SessionContext::new().state();
    let plan = table.scan(&state, Some(&[0]), &[], None).await.unwrap();
    let runner = Arc::new(FixedBatchRunner::default());
    let codec = ScanPhysicalCodec::new(registry).with_runner(runner.clone(), NonZeroUsize::MIN);
    let converter = DefaultPhysicalProtoConverter {};
    let mut bytes = Vec::new();
    codec.try_encode(plan, &mut bytes, &converter).unwrap();

    let run = |batch_size| {
        let (codec, bytes, runner) = (&codec, &bytes, &runner);
        async move {
            let task = Arc::new(
                TaskContext::default()
                    .with_task_id("TID Job/1.0/1.0".into())
                    .with_session_config(SessionConfig::new().with_batch_size(batch_size)),
            );
            let scan = codec
                .try_decode(bytes, &[], &task, &DefaultPhysicalProtoConverter {})
                .unwrap();
            let batches: Vec<_> = scan.execute(0, task).unwrap().try_collect().await.unwrap();
            assert_eq!(runner.0.swap(0, Ordering::Relaxed), 1);
            batches
        }
    };
    let original = run(8192).await;
    assert_eq!(original.len(), 1);
    assert_eq!(original[0].column(0).null_count(), 2);
    let schema = original[0].schema();
    for (size, lengths) in [(1, &[1, 1, 1, 1, 1][..]), (2, &[2, 2, 1][..])] {
        let sliced = run(size).await;
        assert_eq!(
            sliced.iter().map(RecordBatch::num_rows).collect::<Vec<_>>(),
            lengths,
        );
        assert!(sliced.iter().all(|batch| batch.schema() == schema));
        assert_eq!(original[0], concat_batches(&schema, &sliced).unwrap());
    }
}

#[tokio::test]
async fn query_deadline_expires_while_waiting_for_the_runner_permit() {
    runner_permit_wait(true).await;
}

async fn runner_permit_wait(use_deadline: bool) {
    use std::num::NonZeroUsize;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use axon_ballista_scan::{ScanAttempt, ScanError, ScanRunner};
    use axon_scan_task::ScanTask;
    use datafusion::common::DataFusionError;
    use datafusion::execution::TaskContext;
    use futures::{
        FutureExt, StreamExt,
        stream::{self, BoxStream},
    };

    use tokio::time::Instant;

    #[derive(Default)]
    struct WaitingRunner {
        calls: AtomicUsize,
        deadline: Mutex<Option<Instant>>,
    }

    #[async_trait::async_trait]
    impl ScanRunner for WaitingRunner {
        fn deadline(&self) -> Option<Instant> {
            *self.deadline.lock().unwrap()
        }

        async fn scan(
            &self,
            _: ScanAttempt,
            _: ScanTask,
            _: arrow::datatypes::SchemaRef,
        ) -> Result<BoxStream<'static, Result<arrow::array::RecordBatch, ScanError>>, ScanError>
        {
            if self.calls.fetch_add(1, Ordering::Relaxed) == 0 {
                Ok(Box::pin(stream::pending()))
            } else {
                Ok(Box::pin(stream::empty()))
            }
        }
    }

    let registry = Arc::new(AdmissionRegistry::default());
    let table = admit(
        &registry,
        "fact",
        &file_url(&fixture("multi-rg-dv")),
        1,
        16 << 20,
    )
    .await;
    let state = SessionContext::new().state();
    let plan = table.scan(&state, Some(&[0]), &[], None).await.unwrap();
    let runner = Arc::new(WaitingRunner::default());
    let codec = ScanPhysicalCodec::new(registry).with_runner(runner.clone(), NonZeroUsize::MIN);
    let converter = DefaultPhysicalProtoConverter {};
    let mut bytes = Vec::new();
    codec.try_encode(plan, &mut bytes, &converter).unwrap();
    let task = Arc::new(TaskContext::default().with_task_id("TID Job/1.0/1.0".into()));
    let scan = codec.try_decode(&bytes, &[], &task, &converter).unwrap();

    let mut first = scan.execute(0, task.clone()).unwrap();
    let mut waiting = scan.execute(1, task).unwrap();
    assert!(first.next().now_or_never().is_none());
    if use_deadline {
        *runner.deadline.lock().unwrap() = Some(Instant::now() + Duration::from_millis(100));
        let result = tokio::time::timeout(Duration::from_secs(2), waiting.next())
            .await
            .unwrap();
        assert!(matches!(result, Some(Err(DataFusionError::Execution(_)))));
        assert_eq!(runner.calls.load(Ordering::Relaxed), 1);
        return;
    }
    assert!(waiting.next().now_or_never().is_none());
    assert_eq!(
        runner.calls.load(Ordering::Relaxed),
        1,
        "second scan entered before cancellation"
    );
    drop(first);
    assert!(
        tokio::time::timeout(Duration::from_secs(2), waiting.next())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(runner.calls.load(Ordering::Relaxed), 2);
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

async fn assert_push_refused(
    client: &mut SchedulerGrpcClient<tonic::transport::Channel>,
    query: Query,
    settings: Vec<KeyValuePair>,
    expected: &str,
) {
    let mut request = tonic::Request::new(ExecuteQueryParams {
        session_id: "guard-refusal".into(),
        query: Some(query),
        settings,
        ..ExecuteQueryParams::default()
    });
    insert_version_header(request.metadata_mut());
    let error = client
        .execute_query_push(request)
        .await
        .err()
        .unwrap_or_else(|| panic!("expected scheduler refusal {expected}, got acceptance"));
    assert!(
        error.code() == tonic::Code::InvalidArgument && error.message().contains(expected),
        "expected scheduler refusal {expected}, got {error}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scheduler_refuses_raw_writes_and_unadmitted_scans() {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::logical_expr::{JoinType, LogicalPlan};

    enum Case {
        Write,
        Direct,
        InExpression(fn(&LogicalPlan) -> bool),
        Decorrelate,
    }
    use Case::{Decorrelate, Direct, InExpression, Write};

    let fixture = fixture("multi-rg-dv");
    let registry = Arc::new(AdmissionRegistry::default());
    let table = admit(&registry, "fact", &file_url(&fixture), 1, 16 << 20).await;
    let runner = Arc::new(LocalRunner::default());
    let services = Loopback::start(registry.clone(), runner.clone()).await;
    let local = SessionContext::new();
    local.register_table("fact", table).unwrap();
    let parquet = fixture.join("part-00000-multi-rg.snappy.parquet");
    local
        .register_parquet(
            "listed",
            parquet.to_str().unwrap(),
            ParquetReadOptions::default(),
        )
        .await
        .unwrap();
    let scratch = tempdir().unwrap();
    let root = file_url(scratch.path());
    let codec = ScanLogicalCodec::new(registry);
    let mut client = SchedulerGrpcClient::connect(format!("http://{}", services.address))
        .await
        .unwrap();

    for (sql, case) in [
        (
            format!("COPY (SELECT id FROM fact) TO '{root}copy.csv' STORED AS CSV"),
            Write,
        ),
        ("INSERT INTO fact VALUES (1, 'row')".into(), Write),
        ("CREATE VIEW v AS SELECT id FROM fact".into(), Write),
        (
            format!("CREATE EXTERNAL TABLE ext (id BIGINT) STORED AS PARQUET LOCATION '{root}'"),
            Write,
        ),
        (
            "SELECT id FROM fact WHERE id > (SELECT MIN(id) FROM listed)".into(),
            InExpression(|node| matches!(node, LogicalPlan::Filter(_))),
        ),
        ("SELECT id FROM listed".into(), Direct),
        (
            "SELECT id + (SELECT MIN(id) FROM listed) FROM fact".into(),
            InExpression(|node| matches!(node, LogicalPlan::Projection(_))),
        ),
        (
            "SELECT a.id FROM fact a JOIN fact b ON a.id = b.id AND a.id > (SELECT MIN(id) FROM listed)".into(),
            InExpression(|node| matches!(node, LogicalPlan::Join(_))),
        ),
        (
            "SELECT SUM(id + (SELECT MIN(id) FROM listed)) FROM fact".into(),
            InExpression(|node| matches!(node, LogicalPlan::Aggregate(_))),
        ),
        (
            "SELECT id FROM fact WHERE id IN (SELECT id FROM listed)".into(),
            Decorrelate,
        ),
        (
            "SELECT id FROM fact WHERE EXISTS (SELECT 1 FROM listed WHERE listed.id = fact.id)".into(),
            Decorrelate,
        ),
    ] {
        let state = local.state();
        let plan = state
            .create_logical_plan(&sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        let plan = if matches!(case, Decorrelate) {
            // Raw IN (subquery) and EXISTS cannot arrive over gRPC. DataFusion 56
            // rejects both in datafusion-proto/src/logical_plan/to_proto.rs:453-459.
            let error = logical_plan_to_bytes_with_extension_codec(&plan, &codec).unwrap_err();
            assert!(error.to_string().contains("is not yet supported"), "{sql}: {error}");
            state.optimize(&plan).unwrap_or_else(|error| panic!("{sql}: {error}"))
        } else {
            plan
        };
        let bytes = logical_plan_to_bytes_with_extension_codec(&plan, &codec)
            .unwrap_or_else(|error| panic!("{sql} did not serialize: {error}"));
        // Verify the stock decode path accepts these bytes before testing the ingress.
        let stock = logical_plan_from_bytes_with_extension_codec(&bytes, &local.task_ctx(), &codec)
            .unwrap_or_else(|error| panic!("{sql} did not survive stock decoding: {error}"));
        let writes = matches!(case, Write);
        assert_eq!(
            read_only_sql_options().verify_plan(&stock).is_err(),
            writes,
            "{sql}"
        );
        let listing = |plan: &LogicalPlan| matches!(plan, LogicalPlan::TableScan(scan) if scan.table_name.table() == "listed");
        let mut top_level_listing = false;
        let mut semi_join = false;
        let mut listing_in_expression = false;
        stock
            .apply(|plan| {
                top_level_listing |= listing(plan);
                semi_join |= matches!(plan, LogicalPlan::Join(join) if join.join_type == JoinType::LeftSemi);
                if let InExpression(at) = case
                    && at(plan)
                {
                    plan.apply_subqueries(|subquery| subquery.apply_with_subqueries(|node| {
                        listing_in_expression |= listing(node);
                        Ok(TreeNodeRecursion::Continue)
                    }))?;
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
        assert_eq!(top_level_listing, matches!(case, Direct | Decorrelate), "{sql}");
        assert_eq!(listing_in_expression, matches!(case, InExpression(_)), "{sql}");
        assert_eq!(semi_join, matches!(case, Decorrelate), "{sql}");
        let expected = if writes {
            "client logical plan must be read-only"
        } else {
            "client logical plan reads an unadmitted table"
        };
        assert_push_refused(
            &mut client,
            Query::LogicalPlan(bytes.to_vec()),
            vec![],
            expected,
        )
        .await;
        assert!(runner.take_calls().is_empty(), "{sql} reached the runner");
    }
    assert!(fs::read_dir(scratch.path()).unwrap().next().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scheduler_refuses_client_physical_plans_and_pipelining() {
    let registry = Arc::new(AdmissionRegistry::default());
    let services = Loopback::start(registry, Arc::new(LocalRunner::default())).await;
    let mut client = SchedulerGrpcClient::connect(format!("http://{}", services.address))
        .await
        .unwrap();
    let local = SessionContext::new();
    let query = local.sql("SELECT 1").await.unwrap();
    let physical = query.create_physical_plan().await.unwrap();
    assert_push_refused(
        &mut client,
        Query::PhysicalPlan(physical_plan_to_bytes(physical).unwrap().to_vec()),
        vec![],
        "client-supplied physical plans are disabled",
    )
    .await;
    let logical = query.into_optimized_plan().unwrap();
    let bytes = datafusion_proto::bytes::logical_plan_to_bytes(&logical).unwrap();
    assert_push_refused(
        &mut client,
        Query::LogicalPlan(bytes.to_vec()),
        vec![KeyValuePair {
            key: ballista_core::config::BALLISTA_EXECUTION_MODE.into(),
            value: Some("pipelined".into()),
        }],
        "Delta scans require staged Ballista execution",
    )
    .await;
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
            _: arrow::datatypes::SchemaRef,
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
    stage_version_zero(&fixture("multi-rg-dv"), temp.path());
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
