// Offline synthetic comparator only. The worker deployment and task templates are
// prepared by the operator, not by a submitted plan. No custom stage scheduling.
use arrow::{
    array::{Array, Int64Array, StringArray},
    datatypes::{DataType, Field, Schema, SchemaRef},
    ipc::{reader::StreamReader, writer::StreamWriter},
    record_batch::RecordBatch,
};
use ballista::extension::SessionContextExt;
use ballista_core::{
    config::TaskSchedulingPolicy,
    execution_plans::plan_algebra::PartitionSliceableResolver,
    extension::SessionConfigExt,
    serde::{BallistaLogicalExtensionCodec, BallistaPhysicalExtensionCodec},
};
use ballista_executor::executor_process::{ExecutorProcessConfig, start_executor_process};
use ballista_scheduler::{
    cluster::BallistaCluster,
    config::{SchedulerConfig, TaskDistributionPolicy},
    scheduler_process::start_server,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use datafusion::{
    catalog::{Session, TableProvider},
    common::{DataFusionError, Result, TableReference, tree_node::TreeNodeRecursion},
    execution::{TaskContext, context::SessionContext, session_state::SessionStateBuilder},
    logical_expr::{Expr, Extension, LogicalPlan, TableType},
    physical_expr::{EquivalenceProperties, PhysicalExpr},
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
        SendableRecordBatchStream,
        execution_plan::{Boundedness, EmissionType},
        stream::RecordBatchStreamAdapter,
    },
    prelude::SessionConfig,
};
use datafusion_proto::{
    logical_plan::LogicalExtensionCodec,
    physical_plan::{PhysicalExtensionCodec, PhysicalProtoConverterExtension},
};
use futures::{StreamExt, TryStreamExt, stream};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fmt, fs,
    io::Cursor,
    net::Ipv4Addr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

const HOST: &str = "127.0.0.1";
const TOKEN: &[u8] = b"axon-paid-revenue-offline-v1";
const TABLE: &str = "pinned_paid_rows";
const SQL: &str = "SELECT region, SUM(amount_cents) AS revenue_cents, COUNT(*) AS row_count, COUNT(amount_cents) AS amount_count FROM pinned_paid_rows GROUP BY region ORDER BY region NULLS FIRST";

fn error(message: impl ToString) -> DataFusionError {
    DataFusionError::Execution(message.to_string())
}
fn sha(bytes: impl AsRef<[u8]>) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}
fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("region", DataType::Utf8, true),
        Field::new("amount_cents", DataType::Int64, true),
    ]))
}

#[derive(Debug)]
struct RowsProvider;
#[async_trait::async_trait]
impl TableProvider for RowsProvider {
    fn schema(&self) -> SchemaRef {
        schema()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    async fn scan(
        &self,
        _: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if projection.is_some_and(|p| p != [0, 1]) || !filters.is_empty() || limit.is_some() {
            return Err(error("non-pinned scan shape"));
        }
        Ok(Arc::new(Scan::new(vec![0, 1], None)?))
    }
}

#[derive(Debug, Default)]
struct Logical(BallistaLogicalExtensionCodec);
impl LogicalExtensionCodec for Logical {
    fn try_decode(&self, b: &[u8], inputs: &[LogicalPlan], ctx: &TaskContext) -> Result<Extension> {
        self.0.try_decode(b, inputs, ctx)
    }
    fn try_encode(&self, node: &Extension, b: &mut Vec<u8>) -> Result<()> {
        self.0.try_encode(node, b)
    }
    fn try_decode_table_provider(
        &self,
        b: &[u8],
        name: &TableReference,
        s: SchemaRef,
        ctx: &TaskContext,
    ) -> Result<Arc<dyn TableProvider>> {
        if b == TOKEN {
            if name.table() != TABLE || s != schema() {
                return Err(error("wrong provider identity"));
            }
            Ok(Arc::new(RowsProvider))
        } else {
            self.0.try_decode_table_provider(b, name, s, ctx)
        }
    }
    fn try_encode_table_provider(
        &self,
        name: &TableReference,
        node: Arc<dyn TableProvider>,
        b: &mut Vec<u8>,
    ) -> Result<()> {
        if node.is::<RowsProvider>() {
            if name.table() != TABLE {
                return Err(error("wrong provider name"));
            }
            b.extend_from_slice(TOKEN);
            Ok(())
        } else {
            self.0.try_encode_table_provider(name, node, b)
        }
    }
}

// Fixture-only truth, independently derived from the sealed reference Parquet.
// Match the typed multiset, not its SUM or the response's echoed task ID.
type Row = (Option<String>, Option<i64>);
fn expected_rows(part: u8) -> Result<Vec<Row>> {
    match part {
        0 => Ok(vec![
            (Some("north".into()), Some(12000)),
            (Some("west".into()), None),
        ]),
        1 => Ok(vec![(None, Some(1000)), (Some("north".into()), Some(8000))]),
        _ => Err(error("unknown fixture partition")),
    }
}

fn projected_rows(batches: &[RecordBatch]) -> Result<Vec<Row>> {
    let mut rows = Vec::new();
    for batch in batches {
        let a = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| error("wrong region type"))?;
        let b = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| error("wrong amount type"))?;
        for i in 0..batch.num_rows() {
            if rows.len() == 4 {
                return Err(error("wrong row count bound"));
            }
            rows.push((
                (!a.is_null(i)).then(|| a.value(i).to_owned()),
                (!b.is_null(i)).then(|| b.value(i)),
            ));
        }
    }
    rows.sort();
    Ok(rows)
}

struct VerifiedReply {
    batches: Vec<RecordBatch>,
    rows: Vec<Row>,
    ipc_sha256: String,
}

fn verify_reply(raw: &[u8], request: &Value, expected: &[Row]) -> Result<VerifiedReply> {
    const V1_METRICS: [&str; 6] = [
        "rows_read",
        "rows_after_dv",
        "rows_after_filter",
        "bytes_fetched",
        "row_groups_read",
        "peak_buffered_bytes",
    ];
    let reply: Value = serde_json::from_slice(raw).map_err(error)?;
    if reply.as_object().is_none_or(|o| o.len() != 6) {
        return Err(error("wrong V1 result envelope"));
    }
    // Echoes bind this HTTP reply to the requested IDs. Ballista, not this
    // check or the Worker, decides if the native attempt is still accepted.
    for key in ["contract_version", "query_id", "task_id", "attempt"] {
        let requested = request.get(key).filter(|v| !v.is_null());
        if requested.is_none() || requested != reply.get(key) {
            return Err(error(format!("reply identity mismatch: {key}")));
        }
    }
    let metrics = reply
        .get("metrics")
        .and_then(Value::as_object)
        .filter(|m| {
            m.len() == V1_METRICS.len()
                && V1_METRICS
                    .iter()
                    .all(|k| m.get(*k).and_then(Value::as_u64).is_some())
        })
        .ok_or_else(|| error("missing or invalid V1 metrics"))?;
    let outcome = reply
        .get("outcome")
        .and_then(Value::as_object)
        .filter(|o| o.len() == 1)
        .ok_or_else(|| error("invalid V1 outcome"))?;
    if let Some(err) = outcome.get("Err") {
        return Err(error(format!("Axon leaf error: {err}")));
    }
    let payload = outcome
        .get("Ok")
        .and_then(Value::as_object)
        .filter(|o| o.len() == 1)
        .and_then(|o| o.get("ArrowIpc"))
        .and_then(Value::as_object)
        .filter(|o| o.len() == 1)
        .ok_or_else(|| error("Axon returned no row IPC"))?;
    let encoded = payload
        .get("base64")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty() && s.len() <= 65_536)
        .ok_or_else(|| error("bad Axon IPC size"))?;
    let ipc = STANDARD.decode(encoded).map_err(error)?;
    let ipc_sha256 = sha(&ipc);
    let reader = StreamReader::try_new(Cursor::new(ipc), None).map_err(error)?;
    if reader.schema() != schema() {
        return Err(error("wrong Arrow schema"));
    }
    let batches = reader
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(error)?;
    let rows = projected_rows(&batches)?;
    if rows != expected || metrics["rows_after_filter"].as_u64() != Some(rows.len() as u64) {
        return Err(error(
            "wrong projected row multiset for assigned fixture partition",
        ));
    }
    Ok(VerifiedReply {
        batches,
        rows,
        ipc_sha256,
    })
}

fn trace(audit: &Value, event: &str, detail: Value) {
    eprintln!(
        "{}",
        json!({"event":event, "assignment":audit, "detail":detail})
    );
}

async fn wait_for_file(file: &Path) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(15), async {
        while !file.is_file() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .map_err(error)
}

// Opaque in the plan codec. Endpoint, templates and fault controls stay local.
struct Binding {
    endpoint: reqwest::Url,
    http: reqwest::Client,
    task: [Value; 2],
    exec: String,
    hold: Option<PathBuf>,
}
impl fmt::Debug for Binding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("offline leaf binding")
    }
}
impl Binding {
    async fn read(
        &self,
        part: u8,
        local: usize,
        identity: String,
    ) -> Result<(VerifiedReply, Value)> {
        let tid = identity
            .strip_prefix("TID ")
            .ok_or_else(|| error("missing executor TID"))?;
        let mut segments = tid.split('/');
        let job = segments.next().unwrap_or_default();
        let stage = segments.next().unwrap_or_default();
        let task = segments.next().unwrap_or_default();
        let (stage_id, stage_attempt) = stage
            .split_once('.')
            .ok_or_else(|| error("missing stage attempt"))?;
        let (task_id, task_attempt) = task
            .split_once('.')
            .ok_or_else(|| error("missing task attempt"))?;
        if segments.next().is_some()
            || job.len() > 32
            || job.is_empty()
            || !job.bytes().all(|b| b.is_ascii_alphanumeric())
            || [stage_id, stage_attempt, task_id, task_attempt]
                .iter()
                .any(|x| x.is_empty() || x.len() > 10 || !x.bytes().all(|b| b.is_ascii_digit()))
        {
            return Err(error("invalid executor TID"));
        }
        let task_attempt = task_attempt.parse::<u32>().map_err(error)?;
        let mut request = self.task[usize::from(part)].clone();
        request["query_id"] = json!(job);
        request["task_id"] = json!(format!("p{part}-s{stage_id}-{stage_attempt}-t{task_id}"));
        request["attempt"] = json!(task_attempt);
        let body = request.to_string();
        let audit = json!({
            "executor":self.exec, "tid":identity, "partition":part, "local_partition":local,
            "axon_task_id":request["task_id"], "axon_attempt":task_attempt,
            "request_sha256":sha(body.as_bytes())
        });
        trace(&audit, "leaf_requested", Value::Null);
        let mut response = self
            .http
            .post(self.endpoint.clone())
            .header("x-leaf-shared-secret", "offline-fixture")
            .header("content-type", "application/json")
            .body(body.clone())
            .send()
            .await
            .map_err(error)?;
        if !response.status().is_success() {
            return Err(error(format!("Axon HTTP {}", response.status())));
        }
        let mut raw = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(error)? {
            if raw.len().saturating_add(chunk.len()) > 72 * 1024 {
                return Err(error("Axon response exceeds cap"));
            }
            raw.extend_from_slice(&chunk);
        }
        let verified = verify_reply(&raw, &request, &expected_rows(part)?)?;
        trace(
            &audit,
            "wasm_reply_verified",
            json!({
                "input_ipc_sha256":verified.ipc_sha256, "rows":verified.rows
            }),
        );
        if let Some(dir) = &self.hold {
            wait_for_file(&dir.join("release")).await?;
        }
        Ok((verified, audit))
    }
}

#[derive(Debug)]
struct Scan {
    ids: Vec<u8>,
    binding: Option<Arc<Binding>>,
    props: Arc<PlanProperties>,
}
impl Scan {
    fn new(ids: Vec<u8>, binding: Option<Arc<Binding>>) -> Result<Self> {
        if ids.len() > 2 || ids.iter().any(|x| *x > 1) || (ids.len() == 2 && ids[0] == ids[1]) {
            return Err(error("invalid scan partition IDs"));
        }
        let props = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema()),
            Partitioning::UnknownPartitioning(ids.len()),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Ok(Self {
            ids,
            binding,
            props,
        })
    }
}
impl DisplayAs for Scan {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "AxonWasmScan {:?}", self.ids)
    }
}
impl ExecutionPlan for Scan {
    fn name(&self) -> &str {
        "AxonWasmScan"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.props
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }
    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(error("leaf cannot have children"));
        }
        Ok(self)
    }
    fn execute(&self, local: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let part = *self
            .ids
            .get(local)
            .ok_or_else(|| error("bad local partition"))?;
        let binding = self
            .binding
            .clone()
            .ok_or_else(|| error("cannot execute outside native executor"))?;
        let id = ctx.task_id().ok_or_else(|| error("missing task context"))?;
        let output = stream::once(async move {
            let (verified, audit) = binding.read(part, local, id).await?;
            let trace_audit = audit.clone();
            let rows = stream::iter(verified.batches.into_iter().enumerate().map(
                move |(i, batch)| {
                    // An iterator poll yields the batch to the native stream. It
                    // has not yet published or had its shuffle output accepted.
                    trace(
                        &trace_audit,
                        "native_stream_yield",
                        json!({"batch":i,"rows":batch.num_rows()}),
                    );
                    Ok(batch)
                },
            ));
            let eof = stream::once(async move {
                if let Some(dir) = &binding.hold {
                    if dir.join("hold_eof").is_file() {
                        trace(&audit, "native_stream_waiting_eof", Value::Null);
                        wait_for_file(&dir.join("release_eof")).await?;
                    }
                }
                Ok::<Option<RecordBatch>, DataFusionError>(None)
            })
            .try_filter_map(|batch| async move { Ok(batch) });
            Ok::<_, DataFusionError>(rows.chain(eof))
        })
        .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema(), output)))
    }
}

#[derive(Debug, Default)]
struct Physical(BallistaPhysicalExtensionCodec, Option<Arc<Binding>>);
impl PhysicalExtensionCodec for Physical {
    fn try_decode(
        &self,
        b: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        ctx: &TaskContext,
        converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if let Some(ids) = b.strip_prefix(TOKEN) {
            if !inputs.is_empty() {
                return Err(error("bad leaf inputs"));
            }
            Ok(Arc::new(Scan::new(ids.to_vec(), self.1.clone())?))
        } else {
            self.0.try_decode(b, inputs, ctx, converter)
        }
    }
    fn try_encode(
        &self,
        node: Arc<dyn ExecutionPlan>,
        b: &mut Vec<u8>,
        converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<()> {
        if let Some(scan) = node.downcast_ref::<Scan>() {
            b.extend_from_slice(TOKEN);
            b.extend_from_slice(&scan.ids);
            Ok(())
        } else {
            self.0.try_encode(node, b, converter)
        }
    }
}

#[derive(Debug)]
struct Slice;
impl PartitionSliceableResolver for Slice {
    fn restrict_to_partitions(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        partitions: &[usize],
    ) -> Option<Result<Arc<dyn ExecutionPlan>>> {
        let scan = plan.downcast_ref::<Scan>()?;
        Some((|| {
            if !children.is_empty() {
                return Err(error("bad sliced inputs"));
            }
            let ids = partitions
                .iter()
                .map(|i| {
                    scan.ids
                        .get(*i)
                        .copied()
                        .ok_or_else(|| error("invalid slice partition"))
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(Arc::new(Scan::new(ids, scan.binding.clone())?) as Arc<dyn ExecutionPlan>)
        })())
    }
}

#[tokio::main(worker_threads = 2)]
async fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    env_logger::init();
    let args: Vec<_> = std::env::args().collect();
    if args
        .as_slice()
        .get(1)
        .is_some_and(|role| role == "self-check")
        && args.len() == 2
    {
        self_check()?;
        return Ok(());
    }
    let port = args
        .get(2)
        .ok_or("missing scheduler port")?
        .parse::<u16>()?;
    match args.get(1).map(String::as_str) {
        Some("scheduler") if args.len() == 3 => {
            let config = SchedulerConfig {
                bind_host: HOST.into(),
                external_host: HOST.into(),
                bind_port: port,
                scheduling_policy: TaskSchedulingPolicy::PushStaged,
                task_distribution: TaskDistributionPolicy::RoundRobin,
                override_logical_codec: Some(Arc::new(Logical::default())),
                override_physical_codec: Some(Arc::new(Physical::default())),
                ..Default::default()
            }
            .with_partition_sliceable_resolver(Arc::new(Slice));
            let cluster = BallistaCluster::new_from_config(&config).await?;
            start_server(
                cluster,
                (Ipv4Addr::LOCALHOST, port).into(),
                Arc::new(config),
            )
            .await?;
        }
        Some("executor") if args.len() == 9 || args.len() == 10 => {
            let exec = args[3].clone();
            let leaf_port: u16 = args[6].parse()?;
            let work = args[7].clone();
            let packet: Value = serde_json::from_slice(&fs::read(&args[8])?)?;
            let task = [packet[0].clone(), packet[1].clone()];
            let task_hashes = [
                "7d68e4d487da411728a765c0518c99c86628da19f6d7dda0ba2ac3019dce3a10",
                "6a7f0f83f00fb5624dc67892b8c9c8957655bf4a086bcb0e154079dea92dcb89",
            ];
            for (i, t) in task.iter().enumerate() {
                // At runtime, only these exact local task templates are allowed.
                let got = sha(serde_json::to_vec(t)?);
                if got != task_hashes[i]
                    || t.get("aggregate") != Some(&Value::Null)
                    || t["projection"] != json!(["region", "amount_cents"])
                    || t["files"][0]["row_groups"][0]["index"] != json!(i)
                {
                    return Err("task pin mismatch".into());
                }
            }
            let binding = Arc::new(Binding {
                endpoint: format!("http://{HOST}:{leaf_port}/scan").parse()?,
                http: reqwest::Client::builder()
                    .no_proxy()
                    .redirect(reqwest::redirect::Policy::none())
                    .timeout(Duration::from_secs(11))
                    .build()?,
                task,
                exec: exec.clone(),
                hold: args.get(9).map(PathBuf::from),
            });
            let config = ExecutorProcessConfig {
                executor_id: exec,
                bind_host: HOST.into(),
                external_host: Some(HOST.into()),
                port: args[4].parse()?,
                grpc_port: args[5].parse()?,
                scheduler_host: HOST.into(),
                scheduler_port: port,
                work_dir: Some(work),
                vcores: 1,
                task_scheduling_policy: TaskSchedulingPolicy::PushStaged,
                override_physical_codec: Some(Arc::new(Physical(
                    Default::default(),
                    Some(binding),
                ))),
                ..Default::default()
            };
            start_executor_process(Arc::new(config)).await?;
        }
        Some("client") if args.len() == 3 => {
            let config = SessionConfig::new()
                .with_target_partitions(2)
                .with_ballista_logical_extension_codec(Arc::new(Logical::default()));
            let state = SessionStateBuilder::new()
                .with_config(config)
                .with_default_features()
                .build();
            let ctx =
                SessionContext::remote_with_state(&format!("df://{HOST}:{port}"), state).await?;
            ctx.register_table(TABLE, Arc::new(RowsProvider))?;
            ctx.sql("SET ballista.planner.adaptive.enabled = false")
                .await?
                .collect()
                .await?;
            let batches = ctx.sql(SQL).await?.collect().await?;
            let expected_schema = Schema::new(vec![
                Field::new("region", DataType::Utf8, true),
                Field::new("revenue_cents", DataType::Int64, true),
                Field::new("row_count", DataType::Int64, false),
                Field::new("amount_count", DataType::Int64, false),
            ]);
            let mut rows = Vec::new();
            for batch in batches {
                if batch.schema().as_ref() != &expected_schema {
                    return Err("bad final result schema".into());
                }
                let a = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or("region type")?;
                let b = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or("revenue type")?;
                let counts = batch
                    .column(2)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or("row count type")?;
                let amounts = batch
                    .column(3)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or("amount count type")?;
                if counts.null_count() != 0 || amounts.null_count() != 0 {
                    return Err("unexpected count NULL".into());
                }
                for i in 0..batch.num_rows() {
                    rows.push(json!([
                        (!a.is_null(i)).then(|| a.value(i)),
                        (!b.is_null(i)).then(|| b.value(i)),
                        counts.value(i),
                        amounts.value(i)
                    ]));
                }
            }
            if rows
                != vec![
                    json!([null, 1000, 1, 1]),
                    json!(["north", 20000, 2, 2]),
                    json!(["west", null, 1, 0]),
                ]
            {
                return Err(format!("result parity failed: {rows:?}").into());
            }
            println!(
                "{}",
                json!({"rows":rows,"schema": [["region","Utf8",true],["revenue_cents","Int64",true],["row_count","Int64",false],["amount_count","Int64",false]]})
            );
        }
        _ => return Err("invalid role/argument count".into()),
    }
    Ok(())
}

// Standalone deterministic negatives for the fixture, not a Worker or stock
// scheduler bypass. The run driver tests actual assignment and acceptance.
fn self_check() -> Result<()> {
    fn result(rows: &[Row]) -> Result<Value> {
        let batch = RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(StringArray::from_iter(rows.iter().map(|r| r.0.as_deref()))),
                Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.1))),
            ],
        )
        .map_err(error)?;
        let mut bytes = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut bytes, schema().as_ref()).map_err(error)?;
            writer.write(&batch).map_err(error)?;
            writer.finish().map_err(error)?;
        }
        Ok(
            json!({"contract_version":1,"query_id":"q1","task_id":"p0-s1-0-t0","attempt":0,
            "outcome":{"Ok":{"ArrowIpc":{"base64":STANDARD.encode(bytes)}}},
            "metrics":{"rows_read":4,"rows_after_dv":3,"rows_after_filter":rows.len(),
                       "bytes_fetched":0,"row_groups_read":1,"peak_buffered_bytes":0}}),
        )
    }
    fn require(ok: bool, label: &str) -> Result<()> {
        if ok {
            Ok(())
        } else {
            Err(error(format!("fixture negative failed: {label}")))
        }
    }
    let request = json!({"contract_version":1,"query_id":"q1","task_id":"p0-s1-0-t0","attempt":0});
    let p0 = expected_rows(0)?;
    let p1 = expected_rows(1)?;
    let parse = |value: &Value, expected: &[Row]| {
        verify_reply(value.to_string().as_bytes(), &request, expected)
    };
    let good = result(&p0)?;
    parse(&good, &p0)?;
    require(
        parse(&result(&p1)?, &p0).is_err(),
        "cross-partition valid echo",
    )?;
    require(
        parse(
            &result(&[p0[0].clone(), p0[1].clone(), p0[1].clone()])?,
            &p0,
        )
        .is_err(),
        "extra NULL",
    )?;
    require(
        parse(&result(&[p0[0].clone()])?, &p0).is_err(),
        "missing NULL",
    )?;
    let empty = result(&[])?;
    require(parse(&empty, &[])?.rows.is_empty(), "valid typed empty IPC")?;
    require(
        parse(&empty, &p0).is_err(),
        "empty substituted for nonempty",
    )?;
    let mut stale = good.clone();
    stale["task_id"] = json!("p0-s1-0-old");
    require(parse(&stale, &p0).is_err(), "stale echoed task ID")?;
    let mut future = good.clone();
    future["attempt"] = json!(1);
    require(parse(&future, &p0).is_err(), "wrong echoed attempt number")?;
    let mut bad_count = good.clone();
    bad_count["metrics"]["rows_after_filter"] = json!(0);
    require(parse(&bad_count, &p0).is_err(), "incorrect V1 metric count")?;
    for key in good.as_object().unwrap().keys() {
        let mut missing = good.clone();
        missing.as_object_mut().unwrap().remove(key);
        require(parse(&missing, &p0).is_err(), key)?;
    }
    for key in good["metrics"].as_object().unwrap().keys() {
        let mut missing = good.clone();
        missing["metrics"].as_object_mut().unwrap().remove(key);
        require(parse(&missing, &p0).is_err(), key)?;
    }
    let plan: Arc<dyn ExecutionPlan> = Arc::new(Scan::new(vec![0, 1], None)?);
    let one = Slice.restrict_to_partitions(&plan, vec![], &[1]).unwrap()?;
    require(
        one.downcast_ref::<Scan>().unwrap().ids == vec![1],
        "partition 1 mapped to local 0",
    )?;
    require(
        Slice
            .restrict_to_partitions(&one, vec![], &[0])
            .unwrap()?
            .downcast_ref::<Scan>()
            .unwrap()
            .ids
            == vec![1],
        "re-slice local 0 preserves global 1",
    )?;
    require(
        Slice
            .restrict_to_partitions(&one, vec![], &[1])
            .unwrap()
            .is_err(),
        "out-of-bounds local re-slice",
    )?;
    let empty = Slice.restrict_to_partitions(&plan, vec![], &[]).unwrap()?;
    require(
        empty.downcast_ref::<Scan>().unwrap().ids.is_empty(),
        "zero available partition IDs",
    )?;
    require(
        empty.properties().output_partitioning().partition_count() == 0,
        "zero partition plan",
    )?;
    require(
        empty.execute(0, Arc::new(TaskContext::default())).is_err(),
        "zero partitions never execute",
    )?;
    println!(
        "{}",
        json!({"status":"passed","negatives":["stale echo","wrong attempt","wrong partition with valid echo",
        "extra NULL","missing NULL","empty in place of rows","missing envelope fields","missing metrics",
        "inconsistent metric","invalid local index"],"positives":["typed empty IPC","partition 1 as local 0","zero-slice plan"]})
    );
    Ok(())
}
