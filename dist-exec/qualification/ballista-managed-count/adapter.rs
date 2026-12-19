// Offline fixture adapted from the custom plan and codecs in 77c18ec.
use arrow::{
    array::{Array, Int64Array},
    datatypes::{DataType, Field, Schema, SchemaRef},
    ipc::{reader::StreamReader, writer::StreamWriter},
    record_batch::RecordBatch,
};
use ballista::extension::SessionContextExt;
use ballista_core::{
    config::TaskSchedulingPolicy,
    extension::SessionConfigExt,
    serde::{BallistaLogicalExtensionCodec, BallistaPhysicalExtensionCodec},
};
use ballista_executor::executor_process::{ExecutorProcessConfig, start_executor_process};
use ballista_scheduler::{
    cluster::BallistaCluster,
    config::{SchedulerConfig, TaskDistributionPolicy},
    scheduler_process::start_server,
};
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
use futures::stream;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fmt, fs,
    io::Cursor,
    net::{Ipv4Addr, SocketAddrV4},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

const HOST: &str = "127.0.0.1";
const TOKEN: &[u8] = b"axon-managed-count-qualification-v1";
const TABLE: &str = "axon_managed_count";
const MAX_IPC: usize = 512;

fn error(message: impl ToString) -> DataFusionError {
    DataFusionError::Execution(message.to_string())
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "row_count",
        DataType::Int64,
        false,
    )]))
}

fn count(batch: &RecordBatch) -> Result<i64> {
    if batch.schema() != schema() || batch.num_rows() != 1 {
        return Err(error("expected one non-null Int64 row_count"));
    }
    batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .filter(|column| column.is_valid(0) && column.value(0) >= 0)
        .map(|column| column.value(0))
        .ok_or_else(|| error("invalid row_count"))
}

fn decode_count(raw: &[u8]) -> Result<RecordBatch> {
    if raw.len() > MAX_IPC || !raw.ends_with(&[255, 255, 255, 255, 0, 0, 0, 0]) {
        return Err(error("invalid Arrow IPC bounds or terminator"));
    }
    let mut reader = StreamReader::try_new(Cursor::new(raw), None).map_err(error)?;
    let batch = reader
        .next()
        .transpose()
        .map_err(error)?
        .ok_or_else(|| error("missing row_count"))?;
    count(&batch)?;
    if reader.next().is_some() || reader.get_ref().position() != raw.len() as u64 {
        return Err(error("unexpected Arrow IPC after count"));
    }
    Ok(batch)
}

#[derive(Debug)]
struct CountProvider;
#[async_trait::async_trait]
impl TableProvider for CountProvider {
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
        if projection.is_some_and(|p| p != [0]) || !filters.is_empty() || limit.is_some() {
            return Err(error("non-pinned scan shape"));
        }
        Ok(Arc::new(Count::new(None)))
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
            Ok(Arc::new(CountProvider))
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
        if node.is::<CountProvider>() {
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

struct Binding {
    endpoint: reqwest::Url,
    http: reqwest::Client,
    grant: String,
    request: Value,
    executor: String,
    output: PathBuf,
    sent: AtomicBool,
}

impl fmt::Debug for Binding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("executor-local Axon binding")
    }
}

impl Binding {
    async fn read(&self, tid: String) -> Result<RecordBatch> {
        if !tid.starts_with("TID ") || self.sent.swap(true, Ordering::AcqRel) {
            return Err(error(
                "expected one native assignment per authorized execution",
            ));
        }
        let identity = &self.request["binding"];
        let execution = identity["execution_id"]
            .as_str()
            .ok_or_else(|| error("missing execution ID"))?;
        let manifest = identity["manifest_sha256"]
            .as_str()
            .ok_or_else(|| error("missing manifest"))?;
        let scan_bytes = self.request["max_scan_bytes"]
            .as_u64()
            .ok_or_else(|| error("missing scan cap"))?
            .to_string();
        if identity["delta_version"] != 0 {
            return Err(error("expected exact snapshot v0"));
        }
        let mut response = self
            .http
            .post(self.endpoint.clone())
            .bearer_auth(&self.grant)
            .json(&self.request)
            .send()
            .await
            .map_err(|_| error("Axon call failed"))?;
        if response.status() != reqwest::StatusCode::OK {
            return Err(error(format!(
                "Axon rejected count with HTTP {}",
                response.status()
            )));
        }
        // The receiver only emits this success after the production sealed-reduce
        // verifier checks the published execution and reads its bounded typed part.
        for (header, value) in [
            ("content-type", "application/vnd.apache.arrow.stream"),
            ("cache-control", "no-store"),
            ("x-axon-execution-id", execution),
            ("x-axon-snapshot-manifest", manifest),
            ("x-axon-snapshot-version", "0"),
            ("x-axon-scan-bytes", &scan_bytes),
            ("x-axon-snapshot-files", "1"),
            ("x-axon-leaf-invocations", "1"),
            ("x-axon-native-invocations", "1"),
        ] {
            if response.headers().get(header).and_then(|v| v.to_str().ok()) != Some(value) {
                return Err(error(format!("unexpected Axon response header {header}")));
            }
        }
        let mut raw = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| error("Axon body failed"))?
        {
            if raw.len().saturating_add(chunk.len()) > MAX_IPC {
                return Err(error("Axon Arrow exceeds IPC cap"));
            }
            raw.extend_from_slice(&chunk);
        }
        let batch = decode_count(&raw)?;
        fs::write(&self.output, &raw).map_err(error)?;
        eprintln!(
            "{}",
            json!({
                "event": "verified_count", "executor": self.executor, "tid": tid,
                "execution": execution, "manifest": manifest, "snapshot_version": 0,
                "arrow_sha256": Sha256::digest(&raw).iter().map(|b| format!("{b:02x}")).collect::<String>(), "row_count": count(&batch)?
            })
        );
        Ok(batch)
    }
}

#[derive(Debug)]
struct Count {
    binding: Option<Arc<Binding>>,
    props: Arc<PlanProperties>,
}

impl Count {
    fn new(binding: Option<Arc<Binding>>) -> Self {
        Self {
            binding,
            props: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema()),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Final,
                Boundedness::Bounded,
            )),
        }
    }
}
impl DisplayAs for Count {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}
impl ExecutionPlan for Count {
    fn name(&self) -> &str {
        "AxonManagedCount"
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
    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(error("expected one count partition"));
        }
        let binding = self
            .binding
            .clone()
            .ok_or_else(|| error("executor-only binding"))?;
        let tid = ctx
            .task_id()
            .ok_or_else(|| error("missing executor task ID"))?;
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            schema(),
            stream::once(async move { binding.read(tid).await }),
        )))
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
        if b == TOKEN {
            if !inputs.is_empty() {
                return Err(error("bad leaf inputs"));
            }
            Ok(Arc::new(Count::new(self.1.clone())))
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
        if node.downcast_ref::<Count>().is_some() {
            b.extend_from_slice(TOKEN);
            Ok(())
        } else {
            self.0.try_encode(node, b, converter)
        }
    }
}

#[tokio::main(worker_threads = 2)]
async fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    env_logger::init();
    let args: Vec<_> = std::env::args().collect();
    if args.get(1).is_some_and(|role| role == "self-check") && args.len() == 2 {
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
            };
            let cluster = BallistaCluster::new_from_config(&config).await?;
            start_server(
                cluster,
                (Ipv4Addr::LOCALHOST, port).into(),
                Arc::new(config),
            )
            .await?;
        }
        Some("executor") if args.len() == 7 => {
            let executor = "axon-count-executor".to_owned();
            let local: Value = serde_json::from_slice(&fs::read(&args[6])?)?;
            let address: SocketAddrV4 = local["address"]
                .as_str()
                .ok_or("missing address")?
                .parse()?;
            if !address.ip().is_loopback() || address.port() == 0 {
                return Err("Axon address must be numeric loopback".into());
            }
            let grant = local["grant"]
                .as_str()
                .filter(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
                .ok_or("invalid local grant")?
                .to_owned();
            let work = Path::new(&args[5]);
            let binding = Arc::new(Binding {
                endpoint: format!("http://{address}/private/v1/authorized-count").parse()?,
                http: reqwest::Client::builder()
                    .no_proxy()
                    .redirect(reqwest::redirect::Policy::none())
                    .retry(reqwest::retry::never())
                    .timeout(Duration::from_secs(12))
                    .build()?,
                grant,
                request: local["request"].clone(),
                executor: executor.clone(),
                output: work.join("result.arrow"),
                sent: AtomicBool::new(false),
            });
            let config = ExecutorProcessConfig {
                executor_id: executor,
                bind_host: HOST.into(),
                external_host: Some(HOST.into()),
                port: args[3].parse()?,
                grpc_port: args[4].parse()?,
                scheduler_host: HOST.into(),
                scheduler_port: port,
                work_dir: Some(args[5].clone()),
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
                .with_target_partitions(1)
                .with_ballista_logical_extension_codec(Arc::new(Logical::default()));
            let state = SessionStateBuilder::new()
                .with_config(config)
                .with_default_features()
                .build();
            let ctx =
                SessionContext::remote_with_state(&format!("df://{HOST}:{port}"), state).await?;
            ctx.register_table(TABLE, Arc::new(CountProvider))?;
            ctx.sql("SET ballista.planner.adaptive.enabled = false")
                .await?
                .collect()
                .await?;
            let batches = ctx
                .sql("SELECT row_count FROM axon_managed_count")
                .await?
                .collect()
                .await?;
            let [batch] = batches.as_slice() else {
                return Err("expected one Ballista batch".into());
            };
            if count(batch)? != 10 {
                return Err("unexpected snapshot v0 count".into());
            }
            println!("{}", json!({"row_count":count(batch)?}));
        }
        _ => return Err("invalid role or argument count".into()),
    }
    Ok(())
}

fn self_check() -> Result<()> {
    let ipc = |value| -> Result<Vec<u8>> {
        let batch = RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(vec![value]))])?;
        let mut writer = StreamWriter::try_new(Vec::new(), &schema())?;
        writer.write(&batch)?;
        Ok(writer.into_inner()?)
    };
    let good = ipc(10)?;
    assert_eq!(count(&decode_count(&good)?)?, 10);
    assert!(decode_count(&ipc(-1)?).is_err());
    assert!(decode_count(&good[..good.len() - 8]).is_err());
    let mut trailing = good;
    trailing.extend_from_slice(&[255, 255, 255, 255, 0, 0, 0, 0]);
    assert!(decode_count(&trailing).is_err());
    assert!(decode_count(&[0; MAX_IPC + 1]).is_err());
    Ok(())
}
