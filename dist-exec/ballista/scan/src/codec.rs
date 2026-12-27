use std::{num::NonZeroUsize, sync::Arc};

use arrow::datatypes::SchemaRef;
use ballista_core::serde::{BallistaLogicalExtensionCodec, BallistaPhysicalExtensionCodec};
use datafusion::catalog::TableProvider;
use datafusion::common::{Result, TableReference};
use datafusion::datasource::file_format::FileFormatFactory;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Extension, LogicalPlan};
use datafusion::physical_plan::ExecutionPlan;
use datafusion_proto::logical_plan::LogicalExtensionCodec;
use datafusion_proto::physical_plan::{PhysicalExtensionCodec, PhysicalProtoConverterExtension};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::sync::Semaphore;

use crate::admission::{AdmissionRegistry, Provider, TablePin};
use crate::rejected;
use crate::scan::{Runner, Scan, ScanRunner};

const TABLE_TAG: &[u8] = b"axon-delta-table:";
const SCAN_TAG: &[u8] = b"axon-delta-scan:";
const MAX_PAYLOAD: usize = 64 * 1024;

fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    if bytes.len() > MAX_PAYLOAD {
        return Err(rejected("Delta codec payload is too large"));
    }
    serde_json::from_slice(bytes).map_err(|_| rejected("invalid Delta codec payload"))
}

fn encode(buf: &mut Vec<u8>, tag: &[u8], value: &impl Serialize) -> Result<()> {
    let payload = serde_json::to_vec(value).map_err(|_| rejected("cannot encode Delta plan"))?;
    if payload.len() > MAX_PAYLOAD {
        return Err(rejected("Delta codec payload is too large"));
    }
    buf.extend_from_slice(tag);
    buf.extend_from_slice(&payload);
    Ok(())
}

#[derive(Debug)]
pub struct ScanLogicalCodec {
    registry: Arc<AdmissionRegistry>,
    stock: BallistaLogicalExtensionCodec,
}

impl ScanLogicalCodec {
    pub fn new(registry: Arc<AdmissionRegistry>) -> Self {
        Self {
            registry,
            stock: BallistaLogicalExtensionCodec::default(),
        }
    }
}

impl LogicalExtensionCodec for ScanLogicalCodec {
    fn try_decode(
        &self,
        bytes: &[u8],
        inputs: &[LogicalPlan],
        ctx: &TaskContext,
    ) -> Result<Extension> {
        self.stock.try_decode(bytes, inputs, ctx)
    }

    fn try_encode(&self, node: &Extension, buf: &mut Vec<u8>) -> Result<()> {
        self.stock.try_encode(node, buf)
    }

    fn try_decode_file_format(
        &self,
        bytes: &[u8],
        ctx: &TaskContext,
    ) -> Result<Arc<dyn FileFormatFactory>> {
        self.stock.try_decode_file_format(bytes, ctx)
    }

    fn try_encode_file_format(
        &self,
        bytes: &mut Vec<u8>,
        format: Arc<dyn FileFormatFactory>,
    ) -> Result<()> {
        self.stock.try_encode_file_format(bytes, format)
    }

    fn try_decode_table_provider(
        &self,
        bytes: &[u8],
        name: &TableReference,
        schema: SchemaRef,
        ctx: &TaskContext,
    ) -> Result<Arc<dyn TableProvider>> {
        let Some(bytes) = bytes.strip_prefix(TABLE_TAG) else {
            return self
                .stock
                .try_decode_table_provider(bytes, name, schema, ctx);
        };
        let pin: TablePin = decode(bytes)?;
        let table = self.registry.table(&pin)?;
        if !pin.matches_name(name) || schema != table.schema {
            return Err(rejected(
                "Delta table name or schema does not match admission",
            ));
        }
        Ok(Arc::new(Provider {
            registry: self.registry.clone(),
            table,
        }))
    }

    fn try_encode_table_provider(
        &self,
        name: &TableReference,
        provider: Arc<dyn TableProvider>,
        buf: &mut Vec<u8>,
    ) -> Result<()> {
        let Some(provider_ref) = provider.downcast_ref::<Provider>() else {
            return self.stock.try_encode_table_provider(name, provider, buf);
        };
        let pin = &provider_ref.table.pin;
        if !pin.matches_name(name) || !Arc::ptr_eq(&provider_ref.table, &self.registry.table(pin)?)
        {
            return Err(rejected("Delta table provider does not match admission"));
        }
        encode(buf, TABLE_TAG, pin)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PhysicalRef {
    version: u8,
    table: TablePin,
    scan_id: u64,
    schema_digest: [u8; 32],
    slices: Vec<usize>,
}

pub struct ScanPhysicalCodec {
    registry: Arc<AdmissionRegistry>,
    stock: BallistaPhysicalExtensionCodec,
    runner: Option<Arc<Runner>>,
}

impl std::fmt::Debug for ScanPhysicalCodec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ScanPhysicalCodec")
    }
}

impl ScanPhysicalCodec {
    pub fn new(registry: Arc<AdmissionRegistry>) -> Self {
        Self {
            registry,
            stock: BallistaPhysicalExtensionCodec::default(),
            runner: None,
        }
    }

    /// Shares the same concurrency limit across this executor's decoded scans.
    pub fn with_runner(mut self, runner: Arc<dyn ScanRunner>, concurrency: NonZeroUsize) -> Self {
        self.runner = Some(Arc::new(Runner {
            inner: runner,
            slots: Arc::new(Semaphore::new(concurrency.get())),
        }));
        self
    }
}

impl PhysicalExtensionCodec for ScanPhysicalCodec {
    fn try_decode(
        &self,
        bytes: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        ctx: &TaskContext,
        converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let Some(bytes) = bytes.strip_prefix(SCAN_TAG) else {
            return self.stock.try_decode(bytes, inputs, ctx, converter);
        };
        let scan: PhysicalRef = decode(bytes)?;
        if scan.version != 1 || !inputs.is_empty() {
            return Err(rejected("invalid Delta scan version or children"));
        }
        let node = self.registry.node(scan.scan_id)?;
        self.registry.table(&scan.table)?;
        if node.table != scan.table || node.schema_digest != scan.schema_digest {
            return Err(rejected(
                "Delta scan pin or schema does not match admission",
            ));
        }
        Ok(Arc::new(Scan::new(node, scan.slices, self.runner.clone())?))
    }

    fn try_encode(
        &self,
        node: Arc<dyn ExecutionPlan>,
        buf: &mut Vec<u8>,
        converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<()> {
        let Some(scan) = node.downcast_ref::<Scan>() else {
            return self.stock.try_encode(node, buf, converter);
        };
        if !Arc::ptr_eq(&scan.node, &self.registry.node(scan.node.id)?) {
            return Err(rejected("Delta scan node does not match admission"));
        }
        self.registry.table(&scan.node.table)?;
        encode(
            buf,
            SCAN_TAG,
            &PhysicalRef {
                version: 1,
                table: scan.node.table.clone(),
                scan_id: scan.node.id,
                schema_digest: scan.node.schema_digest,
                slices: scan.slices.clone(),
            },
        )
    }
}
