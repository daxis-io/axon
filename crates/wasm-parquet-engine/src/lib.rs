//! Browser-side Parquet planning and scan primitives.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::error::Error as StdError;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::Decimal128Type;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Int16Array, Int32Array, Int64Array, Int8Array, RecordBatch,
    StringArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
use bytes::Bytes;
use futures_util::{
    future::BoxFuture,
    stream::{self, BoxStream},
    FutureExt, StreamExt, TryStreamExt,
};
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, RowSelection, RowSelector,
};
use parquet::arrow::async_reader::{AsyncFileReader, MetadataFetch};
use parquet::arrow::ParquetRecordBatchStreamBuilder;
use parquet::arrow::ProjectionMask;
use parquet::basic::{
    ColumnOrder, Compression as RawParquetCompression, ConvertedType as RawParquetConvertedType,
    EdgeInterpolationAlgorithm as RawParquetEdgeInterpolationAlgorithm,
    LogicalType as RawParquetLogicalType, Repetition as RawParquetRepetition, SortOrder,
    TimeUnit as RawParquetTimeUnit, Type as RawParquetPhysicalType,
};
use parquet::errors::ParquetError;
use parquet::file::reader::{FileReader as ParquetFileReader, SerializedFileReader};
use parquet::file::{
    metadata::{ColumnChunkMetaData, PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader},
    page_index::column_index::ColumnIndexMetaData,
    statistics::Statistics as ParquetStatistics,
};
use parquet::record::Field as ParquetField;
use query_contract::{
    ExecutionTarget, FallbackReason, PageIndexDecisionReason, PageIndexDecisionSummary,
    PageIndexMode, PageIndexModelVersion, PageIndexPlan, ParquetCompressionSummary,
    ParquetInspectionColumn, ParquetInspectionColumnChunk, ParquetInspectionRowGroup,
    ParquetInspectionSummary, PartitionColumnType, QueryError, QueryErrorCode,
};
#[cfg(target_arch = "wasm32")]
use wasm_bindgen::{JsCast, JsValue};
use wasm_http_object_store::{
    ByteExtent, HttpByteRange, HttpMetadataProbeRequirements, HttpRangeReadResult, HttpRangeReader,
    HttpRangeValidation, MemoryRangeCache, MemoryRangeCacheReservation, RangeCacheIdentity,
    RangeCacheLookup, RangeCacheStoreObservation, RangeCacheStoreOutcome,
};

pub const OWNER: &str = "Runtime / engine team";
pub const RESPONSIBILITY: &str = "Browser-side Parquet planning and scan primitives.";
pub const MAX_PARQUET_FOOTER_SIZE_BYTES: u64 = 16 * 1024 * 1024;
pub const PARQUET_TRAILER_SIZE_BYTES: u64 = 8;
pub const PARQUET_MAGIC: &[u8; 4] = b"PAR1";
pub const DEFAULT_STREAM_BATCH_SIZE: usize = 1024;
pub const ADAPTIVE_PAGE_INDEX_EWMA_NUMERATOR: u64 = 1;
pub const ADAPTIVE_PAGE_INDEX_EWMA_DENOMINATOR: u64 = 4;
pub const ADAPTIVE_PAGE_INDEX_MIN_RANGE_SAMPLES: u64 = 5;
pub const ADAPTIVE_PAGE_INDEX_MIN_DECODE_SAMPLES: u64 = 3;
const MAX_COALESCED_INDIVIDUAL_GAP_BYTES: u64 = 16 * 1024;
const MAX_COALESCED_CUMULATIVE_GAP_BYTES: u64 = 64 * 1024;
const MAX_COALESCED_GAP_AMPLIFICATION_NUMERATOR: u64 = 1;
const MAX_COALESCED_GAP_AMPLIFICATION_DENOMINATOR: u64 = 4;
const MAX_COALESCED_PHYSICAL_RANGE_BYTES: u64 = 512 * 1024;
const DEFAULT_PARQUET_RANGE_CACHE_ENTRIES: usize = 128;
const MAX_METADATA_CACHE_ENTRIES: usize = 128;
const MAX_METADATA_CACHE_BYTES: usize = MAX_PARQUET_FOOTER_SIZE_BYTES as usize;
// Reuse the published coalescing caps for speculative I/O: one request may add
// at most the 64 KiB cumulative gap allowance, while a query may add at most
// one 512 KiB physical request. The session byte cap preserves the existing
// 128-entry bound without allowing 128 independently oversized extents.
const MAX_PARQUET_READAHEAD_EXTRA_BYTES: u64 = MAX_COALESCED_CUMULATIVE_GAP_BYTES;
const MAX_PARQUET_READAHEAD_PER_QUERY_BYTES: u64 = MAX_COALESCED_PHYSICAL_RANGE_BYTES;
const DEFAULT_PARQUET_RANGE_CACHE_BYTES: u64 =
    DEFAULT_PARQUET_RANGE_CACHE_ENTRIES as u64 * MAX_COALESCED_PHYSICAL_RANGE_BYTES;

pub fn runtime_target() -> ExecutionTarget {
    ExecutionTarget::BrowserWasm
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ObjectSource {
    pub url: String,
}

impl ObjectSource {
    pub fn new(url: impl Into<String>) -> Self {
        Self { url: url.into() }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScanTarget {
    pub object_source: ObjectSource,
    pub object_etag: Option<String>,
    pub path: String,
    pub size_bytes: u64,
    pub partition_values: BTreeMap<String, Option<String>>,
}

impl ScanTarget {
    fn object_identity(&self) -> Option<ParquetObjectIdentity> {
        self.object_etag
            .as_deref()
            .and_then(strong_object_etag)
            .map(|etag| ParquetObjectIdentity::new(etag, self.size_bytes))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParquetFooter {
    object_size_bytes: u64,
    object_etag: Option<String>,
    footer_length_bytes: u32,
    footer_bytes: Bytes,
}

impl ParquetFooter {
    pub fn object_size_bytes(&self) -> u64 {
        self.object_size_bytes
    }

    pub fn object_etag(&self) -> Option<&str> {
        self.object_etag.as_deref()
    }

    pub fn footer_length_bytes(&self) -> u32 {
        self.footer_length_bytes
    }

    pub fn footer_bytes(&self) -> &[u8] {
        self.footer_bytes.as_ref()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ParquetPhysicalType {
    Boolean,
    Int32,
    Int64,
    Int96,
    Float,
    Double,
    ByteArray,
    FixedLenByteArray,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ParquetConvertedType {
    Utf8,
    Map,
    MapKeyValue,
    List,
    Enum,
    Decimal,
    Date,
    TimeMillis,
    TimeMicros,
    TimestampMillis,
    TimestampMicros,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Int8,
    Int16,
    Int32,
    Int64,
    Json,
    Bson,
    Interval,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ParquetTimeUnit {
    Millis,
    Micros,
    Nanos,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ParquetEdgeInterpolationAlgorithm {
    Spherical,
    Vincenty,
    Thomas,
    Andoyer,
    Karney,
    Unknown(i32),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ParquetLogicalType {
    String,
    Map,
    List,
    Enum,
    Decimal {
        scale: i32,
        precision: i32,
    },
    Date,
    Time {
        is_adjusted_to_utc: bool,
        unit: ParquetTimeUnit,
    },
    Timestamp {
        is_adjusted_to_utc: bool,
        unit: ParquetTimeUnit,
    },
    Integer {
        bit_width: i8,
        is_signed: bool,
    },
    Unknown,
    Json,
    Bson,
    Uuid,
    Float16,
    Variant {
        specification_version: Option<i8>,
    },
    Geometry {
        crs: Option<String>,
    },
    Geography {
        crs: Option<String>,
        algorithm: Option<ParquetEdgeInterpolationAlgorithm>,
    },
    Unrecognized {
        field_id: i16,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ParquetRepetition {
    Required,
    Optional,
    Repeated,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParquetColumnField {
    pub name: String,
    pub physical_type: ParquetPhysicalType,
    pub logical_type: Option<ParquetLogicalType>,
    pub converted_type: Option<ParquetConvertedType>,
    pub repetition: ParquetRepetition,
    pub nullable: bool,
    pub max_definition_level: i16,
    pub max_repetition_level: i16,
    pub type_length: Option<i32>,
    pub precision: Option<i32>,
    pub scale: Option<i32>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ParquetFieldStats {
    pub min_i64: Option<i64>,
    pub max_i64: Option<i64>,
    pub null_count: Option<u64>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParquetFileMetadata {
    pub object_size_bytes: u64,
    pub footer_length_bytes: u32,
    pub row_group_count: u64,
    pub row_count: u64,
    pub compression_codecs: Vec<String>,
    pub fields: Vec<ParquetColumnField>,
    pub field_stats: BTreeMap<String, ParquetFieldStats>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ParquetScalarValue {
    Null,
    Boolean(bool),
    Int64(i64),
    String(String),
}

pub type ParquetInputRow = BTreeMap<String, ParquetScalarValue>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ParquetIntegerComparison {
    Eq(i64),
    Gt(i64),
    Gte(i64),
    Lt(i64),
    Lte(i64),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParquetRowGroupPruningPredicate {
    pub column: String,
    pub comparison: ParquetIntegerComparison,
    pub page_index_supported: bool,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ParquetPageIndexPolicy {
    #[default]
    Skip,
    Predicate,
    Adaptive,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AdaptiveRangeSample {
    pub bytes: u64,
    pub effective_rtt_us: u64,
    pub queue_delay_us: u64,
    pub transfer_duration_us: u64,
    pub uncached: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AdaptiveDecodeSample {
    pub decoded_bytes: u64,
    pub duration_us: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AdaptivePageIndexDecisionInput {
    pub requested_mode: PageIndexMode,
    pub predicate_supported: bool,
    pub indexes_valid: bool,
    pub identity_safe: bool,
    pub memory_pressure: bool,
    pub full_data_bytes: u64,
    pub predicate_data_bytes: u64,
    pub full_data_requests: u64,
    pub predicate_data_requests: u64,
    pub index_bytes: u64,
    pub index_requests: u64,
    pub pages_selected: u64,
    pub pages_skipped: u64,
    pub pages_touched: u64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct AdaptivePageIndexStateSnapshot {
    pub effective_rtt_us: Option<u64>,
    pub throughput_bytes_per_second: Option<u64>,
    pub queue_delay_us: Option<u64>,
    pub decode_bytes_per_second: Option<u64>,
    pub range_sample_count: u64,
    pub decode_sample_count: u64,
    pub active_range_requests: u64,
    pub calibration_error_margin_us: Option<u64>,
}

#[derive(Clone, Debug)]
pub struct AdaptivePageIndexState {
    inner: Arc<Mutex<AdaptivePageIndexEstimates>>,
}

#[derive(Debug)]
struct AdaptivePageIndexEstimates {
    effective_rtt_us: Option<u64>,
    throughput_bytes_per_second: Option<u64>,
    queue_delay_us: Option<u64>,
    decode_bytes_per_second: Option<u64>,
    effective_rtt_deviation_us: Option<u64>,
    throughput_deviation_bytes_per_second: Option<u64>,
    queue_delay_deviation_us: Option<u64>,
    decode_deviation_bytes_per_second: Option<u64>,
    range_sample_count: u64,
    decode_sample_count: u64,
    active_range_requests: u64,
    max_parallel_requests: u64,
    calibration_error_margin_us: Option<u64>,
}

impl AdaptivePageIndexState {
    pub fn new(max_parallel_requests: usize, calibration_error_margin_us: Option<u64>) -> Self {
        Self {
            inner: Arc::new(Mutex::new(AdaptivePageIndexEstimates {
                effective_rtt_us: None,
                throughput_bytes_per_second: None,
                queue_delay_us: None,
                decode_bytes_per_second: None,
                effective_rtt_deviation_us: None,
                throughput_deviation_bytes_per_second: None,
                queue_delay_deviation_us: None,
                decode_deviation_bytes_per_second: None,
                range_sample_count: 0,
                decode_sample_count: 0,
                active_range_requests: 0,
                max_parallel_requests: u64::try_from(max_parallel_requests.max(1))
                    .unwrap_or(u64::MAX),
                calibration_error_margin_us,
            })),
        }
    }

    pub fn snapshot(&self) -> Result<AdaptivePageIndexStateSnapshot, QueryError> {
        let state = self
            .inner
            .lock()
            .map_err(|_| execution_runtime_error("adaptive page-index state was poisoned"))?;
        Ok(AdaptivePageIndexStateSnapshot {
            effective_rtt_us: state.effective_rtt_us,
            throughput_bytes_per_second: state.throughput_bytes_per_second,
            queue_delay_us: state.queue_delay_us,
            decode_bytes_per_second: state.decode_bytes_per_second,
            range_sample_count: state.range_sample_count,
            decode_sample_count: state.decode_sample_count,
            active_range_requests: state.active_range_requests,
            calibration_error_margin_us: state.calibration_error_margin_us,
        })
    }

    pub fn set_calibration_error_margin_us(
        &self,
        calibration_error_margin_us: Option<u64>,
    ) -> Result<Option<u64>, QueryError> {
        let mut state = self
            .inner
            .lock()
            .map_err(|_| execution_runtime_error("adaptive page-index state was poisoned"))?;
        Ok(std::mem::replace(
            &mut state.calibration_error_margin_us,
            calibration_error_margin_us,
        ))
    }

    pub fn record_range_sample(&self, sample: AdaptiveRangeSample) -> Result<(), QueryError> {
        if !sample.uncached {
            return Ok(());
        }
        if sample.bytes == 0 || sample.transfer_duration_us == 0 {
            return Err(execution_runtime_error(
                "adaptive page-index range samples require positive bytes and transfer duration",
            ));
        }
        let throughput = rate_per_second(sample.bytes, sample.transfer_duration_us)?;
        let mut state = self
            .inner
            .lock()
            .map_err(|_| execution_runtime_error("adaptive page-index state was poisoned"))?;
        let AdaptivePageIndexEstimates {
            effective_rtt_us,
            throughput_bytes_per_second,
            queue_delay_us,
            effective_rtt_deviation_us,
            throughput_deviation_bytes_per_second,
            queue_delay_deviation_us,
            ..
        } = &mut *state;
        update_ewma_with_deviation(
            effective_rtt_us,
            effective_rtt_deviation_us,
            sample.effective_rtt_us,
        );
        update_ewma_with_deviation(
            throughput_bytes_per_second,
            throughput_deviation_bytes_per_second,
            throughput,
        );
        update_ewma_with_deviation(
            queue_delay_us,
            queue_delay_deviation_us,
            sample.queue_delay_us,
        );
        state.range_sample_count = state.range_sample_count.saturating_add(1);
        Ok(())
    }

    pub fn record_decode_sample(&self, sample: AdaptiveDecodeSample) -> Result<(), QueryError> {
        if sample.decoded_bytes == 0 || sample.duration_us == 0 {
            return Err(execution_runtime_error(
                "adaptive page-index decode samples require positive bytes and duration",
            ));
        }
        let throughput = rate_per_second(sample.decoded_bytes, sample.duration_us)?;
        let mut state = self
            .inner
            .lock()
            .map_err(|_| execution_runtime_error("adaptive page-index state was poisoned"))?;
        let AdaptivePageIndexEstimates {
            decode_bytes_per_second,
            decode_deviation_bytes_per_second,
            ..
        } = &mut *state;
        update_ewma_with_deviation(
            decode_bytes_per_second,
            decode_deviation_bytes_per_second,
            throughput,
        );
        state.decode_sample_count = state.decode_sample_count.saturating_add(1);
        Ok(())
    }

    pub fn decide(
        &self,
        input: AdaptivePageIndexDecisionInput,
    ) -> Result<PageIndexDecisionSummary, QueryError> {
        self.decide_internal(input, false)
    }

    pub fn decide_realized(
        &self,
        input: AdaptivePageIndexDecisionInput,
    ) -> Result<PageIndexDecisionSummary, QueryError> {
        self.decide_internal(input, true)
    }

    fn begin_range_observation(
        &self,
        network_elapsed_us: Arc<Mutex<u64>>,
    ) -> Result<AdaptiveRangeObservation, QueryError> {
        let queue_delay_us = {
            let mut state = self
                .inner
                .lock()
                .map_err(|_| execution_runtime_error("adaptive page-index state was poisoned"))?;
            state.active_range_requests = state.active_range_requests.saturating_add(1);
            let queued_requests = state
                .active_range_requests
                .saturating_sub(state.max_parallel_requests);
            let queue_rounds = queued_requests
                .saturating_add(state.max_parallel_requests.saturating_sub(1))
                / state.max_parallel_requests;
            queue_rounds.saturating_mul(state.effective_rtt_us.unwrap_or_default())
        };
        Ok(AdaptiveRangeObservation {
            state: self.clone(),
            started_at: AdaptiveInstant::now(),
            queue_delay_us,
            network_elapsed_us,
            completed: false,
        })
    }

    fn decide_internal(
        &self,
        input: AdaptivePageIndexDecisionInput,
        realized: bool,
    ) -> Result<PageIndexDecisionSummary, QueryError> {
        let started_at = AdaptiveInstant::now();
        let state = self
            .inner
            .lock()
            .map_err(|_| execution_runtime_error("adaptive page-index state was poisoned"))?;
        let decision = (|| {
            let mut summary = empty_page_index_decision(&input, &state);

            if input.requested_mode == PageIndexMode::Skip {
                summary.decision_reason = PageIndexDecisionReason::RequestedSkip;
                return Ok(summary);
            }
            if !input.predicate_supported {
                summary.decision_reason = PageIndexDecisionReason::UnsupportedPredicate;
                return Ok(summary);
            }
            if !input.indexes_valid {
                summary.decision_reason = PageIndexDecisionReason::MissingOrInvalidIndexes;
                return Ok(summary);
            }
            if input.requested_mode == PageIndexMode::Predicate {
                summary.chosen_plan = PageIndexPlan::Predicate;
                summary.decision_reason = PageIndexDecisionReason::RequestedPredicate;
                charge_page_index_shape(&mut summary, &input);
                return Ok(summary);
            }
            if !input.identity_safe {
                summary.decision_reason = PageIndexDecisionReason::UnsafeObjectIdentity;
                return Ok(summary);
            }
            let Some(error_margin_us) = state.calibration_error_margin_us else {
                summary.decision_reason = PageIndexDecisionReason::UncalibratedModel;
                return Ok(summary);
            };
            if state.range_sample_count < ADAPTIVE_PAGE_INDEX_MIN_RANGE_SAMPLES {
                summary.decision_reason = PageIndexDecisionReason::InsufficientRangeSamples;
                return Ok(summary);
            }
            if state.decode_sample_count < ADAPTIVE_PAGE_INDEX_MIN_DECODE_SAMPLES {
                summary.decision_reason = PageIndexDecisionReason::InsufficientDecodeSamples;
                return Ok(summary);
            }
            if input.memory_pressure {
                summary.decision_reason = PageIndexDecisionReason::MemoryPressure;
                return Ok(summary);
            }
            if !realized
                && input.full_data_bytes
                    <= input.predicate_data_bytes.saturating_add(input.index_bytes)
            {
                summary.decision_reason = PageIndexDecisionReason::ScanTooSmall;
                return Ok(summary);
            }

            let skip_time = predicted_critical_path_us(
                input.full_data_requests,
                input.full_data_bytes,
                &state,
                PredictionBound::Lower,
            )?;
            let predicate_time = predicted_critical_path_us(
                input
                    .predicate_data_requests
                    .saturating_add(input.index_requests),
                input.predicate_data_bytes.saturating_add(input.index_bytes),
                &state,
                PredictionBound::Upper,
            )?
            .saturating_add(error_margin_us);
            summary.predicted_skip_time_us = Some(skip_time);
            summary.predicted_predicate_time_us = Some(predicate_time);
            summary.confidence_eligible = true;

            if predicate_time < skip_time {
                summary.chosen_plan = PageIndexPlan::Predicate;
                summary.decision_reason = PageIndexDecisionReason::PredictedPredicateFaster;
                charge_page_index_shape(&mut summary, &input);
            } else {
                summary.decision_reason = if realized {
                    PageIndexDecisionReason::RealizedPlanLost
                } else {
                    PageIndexDecisionReason::PredictedSkipFaster
                };
                if realized {
                    summary.index_bytes = input.index_bytes;
                    summary.index_requests = input.index_requests;
                }
            }
            Ok(summary)
        })();
        decision.map(|mut summary: PageIndexDecisionSummary| {
            summary.decision_duration_us = started_at.elapsed_us();
            summary
        })
    }
}

impl Default for AdaptivePageIndexState {
    fn default() -> Self {
        Self::new(1, None)
    }
}

struct AdaptiveRangeObservation {
    state: AdaptivePageIndexState,
    started_at: AdaptiveInstant,
    queue_delay_us: u64,
    network_elapsed_us: Arc<Mutex<u64>>,
    completed: bool,
}

impl AdaptiveRangeObservation {
    fn complete(mut self, bytes: u64) -> Result<(), QueryError> {
        let elapsed_us = self.started_at.elapsed_us().max(1);
        let prior_throughput = {
            let mut state =
                self.state.inner.lock().map_err(|_| {
                    execution_runtime_error("adaptive page-index state was poisoned")
                })?;
            state.active_range_requests = state.active_range_requests.saturating_sub(1);
            state.throughput_bytes_per_second
        };
        {
            let mut network_elapsed_us = self.network_elapsed_us.lock().map_err(|_| {
                execution_runtime_error("adaptive page-index read timing was poisoned")
            })?;
            *network_elapsed_us = network_elapsed_us.saturating_add(elapsed_us);
        }
        self.completed = true;
        let estimated_transfer_us = prior_throughput
            .filter(|throughput| *throughput > 0)
            .map(|throughput| bytes.saturating_mul(1_000_000) / throughput)
            .unwrap_or_else(|| elapsed_us / 2)
            .min(elapsed_us);
        let effective_rtt_us = elapsed_us
            .saturating_sub(self.queue_delay_us)
            .saturating_sub(estimated_transfer_us);
        self.state.record_range_sample(AdaptiveRangeSample {
            bytes,
            effective_rtt_us,
            queue_delay_us: self.queue_delay_us,
            transfer_duration_us: estimated_transfer_us.max(1),
            uncached: true,
        })
    }
}

impl Drop for AdaptiveRangeObservation {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        if let Ok(mut state) = self.state.inner.lock() {
            state.active_range_requests = state.active_range_requests.saturating_sub(1);
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct AdaptiveInstant {
    #[cfg(not(target_arch = "wasm32"))]
    inner: std::time::Instant,
    #[cfg(target_arch = "wasm32")]
    inner_us: f64,
}

impl AdaptiveInstant {
    fn now() -> Self {
        #[cfg(not(target_arch = "wasm32"))]
        {
            Self {
                inner: std::time::Instant::now(),
            }
        }
        #[cfg(target_arch = "wasm32")]
        {
            Self {
                inner_us: adaptive_monotonic_now_us(),
            }
        }
    }

    fn elapsed_us(self) -> u64 {
        #[cfg(not(target_arch = "wasm32"))]
        {
            u64::try_from(self.inner.elapsed().as_micros()).unwrap_or(u64::MAX)
        }
        #[cfg(target_arch = "wasm32")]
        {
            let elapsed = adaptive_monotonic_now_us() - self.inner_us;
            if !elapsed.is_finite() || elapsed <= 0.0 {
                0
            } else if elapsed >= u64::MAX as f64 {
                u64::MAX
            } else {
                elapsed as u64
            }
        }
    }
}

#[cfg(target_arch = "wasm32")]
fn adaptive_monotonic_now_us() -> f64 {
    let global = js_sys::global();
    let performance_key = JsValue::from_str("performance");
    let now_key = JsValue::from_str("now");
    if let Ok(performance) = js_sys::Reflect::get(&global, &performance_key) {
        if let Ok(now_value) = js_sys::Reflect::get(&performance, &now_key) {
            if let Some(now_function) = now_value.dyn_ref::<js_sys::Function>() {
                if let Ok(value) = now_function.call0(&performance) {
                    if let Some(now_ms) = value.as_f64() {
                        if now_ms.is_finite() {
                            return now_ms * 1_000.0;
                        }
                    }
                }
            }
        }
    }
    js_sys::Date::now() * 1_000.0
}

#[derive(Clone, Copy)]
enum PredictionBound {
    Lower,
    Upper,
}

fn empty_page_index_decision(
    input: &AdaptivePageIndexDecisionInput,
    state: &AdaptivePageIndexEstimates,
) -> PageIndexDecisionSummary {
    PageIndexDecisionSummary {
        requested_mode: input.requested_mode,
        chosen_plan: PageIndexPlan::Skip,
        decision_reason: PageIndexDecisionReason::RequestedSkip,
        model_version: PageIndexModelVersion::AdaptivePageIndexV1,
        decision_duration_us: 0,
        range_sample_count: state.range_sample_count,
        decode_sample_count: state.decode_sample_count,
        confidence_eligible: false,
        predicted_skip_time_us: None,
        predicted_predicate_time_us: None,
        index_bytes: 0,
        index_requests: 0,
        pages_selected: 0,
        pages_skipped: 0,
        pages_touched: 0,
    }
}

fn charge_page_index_shape(
    summary: &mut PageIndexDecisionSummary,
    input: &AdaptivePageIndexDecisionInput,
) {
    summary.index_bytes = input.index_bytes;
    summary.index_requests = input.index_requests;
    summary.pages_selected = input.pages_selected;
    summary.pages_skipped = input.pages_skipped;
    summary.pages_touched = input.pages_touched;
}

fn update_ewma_with_deviation(
    estimate: &mut Option<u64>,
    deviation: &mut Option<u64>,
    sample: u64,
) {
    let Some(previous) = *estimate else {
        *estimate = Some(sample);
        *deviation = Some(0);
        return;
    };
    let absolute_error = previous.abs_diff(sample);
    *estimate = Some(ewma(previous, sample));
    *deviation = Some(match *deviation {
        Some(previous_deviation) => ewma(previous_deviation, absolute_error),
        None => absolute_error,
    });
}

fn ewma(previous: u64, sample: u64) -> u64 {
    previous
        .saturating_mul(ADAPTIVE_PAGE_INDEX_EWMA_DENOMINATOR - ADAPTIVE_PAGE_INDEX_EWMA_NUMERATOR)
        .saturating_add(sample.saturating_mul(ADAPTIVE_PAGE_INDEX_EWMA_NUMERATOR))
        / ADAPTIVE_PAGE_INDEX_EWMA_DENOMINATOR
}

fn rate_per_second(bytes: u64, duration_us: u64) -> Result<u64, QueryError> {
    if duration_us == 0 {
        return Err(execution_runtime_error(
            "adaptive page-index sample duration must be positive",
        ));
    }
    Ok(bytes.saturating_mul(1_000_000) / duration_us)
}

fn bounded_estimate(
    estimate: Option<u64>,
    deviation: Option<u64>,
    bound: PredictionBound,
) -> Result<u64, QueryError> {
    let estimate = estimate.ok_or_else(|| {
        execution_runtime_error("adaptive page-index estimate was unavailable after warmup")
    })?;
    let deviation = deviation.unwrap_or_default();
    Ok(match bound {
        PredictionBound::Lower => estimate.saturating_sub(deviation).max(1),
        PredictionBound::Upper => estimate.saturating_add(deviation).max(1),
    })
}

fn predicted_critical_path_us(
    requests: u64,
    bytes: u64,
    state: &AdaptivePageIndexEstimates,
    bound: PredictionBound,
) -> Result<u64, QueryError> {
    let rtt_us = bounded_estimate(
        state.effective_rtt_us,
        state.effective_rtt_deviation_us,
        bound,
    )?;
    let queue_delay_us =
        bounded_estimate(state.queue_delay_us, state.queue_delay_deviation_us, bound)?;
    let transfer_throughput = bounded_estimate(
        state.throughput_bytes_per_second,
        state.throughput_deviation_bytes_per_second,
        match bound {
            PredictionBound::Lower => PredictionBound::Upper,
            PredictionBound::Upper => PredictionBound::Lower,
        },
    )?;
    let decode_throughput = bounded_estimate(
        state.decode_bytes_per_second,
        state.decode_deviation_bytes_per_second,
        match bound {
            PredictionBound::Lower => PredictionBound::Upper,
            PredictionBound::Upper => PredictionBound::Lower,
        },
    )?;
    let rounds = requests.saturating_add(state.max_parallel_requests.saturating_sub(1))
        / state.max_parallel_requests;
    let request_time = rounds.saturating_mul(rtt_us.saturating_add(queue_delay_us));
    let transfer_time = bytes.saturating_mul(1_000_000) / transfer_throughput;
    let decode_time = bytes.saturating_mul(1_000_000) / decode_throughput;
    Ok(request_time
        .saturating_add(transfer_time)
        .saturating_add(decode_time))
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ParquetRowGroupPlan {
    pub row_groups: Vec<usize>,
    pub row_groups_touched: u64,
    pub row_groups_skipped: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ScanTargetMetricsSnapshot {
    pub files_touched: u64,
    pub files_skipped: u64,
    pub row_groups_touched: u64,
    pub row_groups_skipped: u64,
    pub pages_selected: u64,
    pub pages_skipped: u64,
    pub pages_touched: u64,
    pub rows_emitted: u64,
    pub bytes_fetched: u64,
    pub footer_reads: u64,
    pub metadata_probe_round_trips: u64,
    pub range_read_metrics: ParquetRangeReadMetrics,
    pub page_index_decision: Option<PageIndexDecisionSummary>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ParquetRangeReadPhase {
    BootstrapFooter,
    ScanFooter,
    ScanData,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ParquetObjectIdentity {
    pub object_etag: String,
    pub size_bytes: u64,
}

impl ParquetObjectIdentity {
    pub fn new(object_etag: impl Into<String>, size_bytes: u64) -> Self {
        Self {
            object_etag: object_etag.into(),
            size_bytes,
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ParquetRangeCacheMetrics {
    pub range_cache_hits: u64,
    pub range_cache_misses: u64,
    pub range_cache_stores: u64,
    pub range_cache_degraded_identity_reads: u64,
    pub range_cache_identity_drift_misses: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ParquetReadaheadPolicy {
    max_extra_bytes: u64,
    max_query_bytes: u64,
    max_physical_range_bytes: u64,
}

impl ParquetReadaheadPolicy {
    const fn new(
        max_extra_bytes: u64,
        max_query_bytes: u64,
        max_physical_range_bytes: u64,
    ) -> Self {
        Self {
            max_extra_bytes,
            max_query_bytes,
            max_physical_range_bytes,
        }
    }

    fn expanded_range(
        self,
        range: &Range<u64>,
        object_size_bytes: u64,
    ) -> Option<(Range<u64>, u64)> {
        if range.start >= range.end || range.end > object_size_bytes {
            return None;
        }
        let extra_bytes = self
            .max_extra_bytes
            .min(object_size_bytes.checked_sub(range.end)?);
        if extra_bytes == 0 {
            return None;
        }
        let expanded_end = range.end.checked_add(extra_bytes)?;
        let expanded_length = expanded_end.checked_sub(range.start)?;
        if expanded_length > self.max_physical_range_bytes {
            return None;
        }
        Some((range.start..expanded_end, extra_bytes))
    }
}

impl Default for ParquetReadaheadPolicy {
    fn default() -> Self {
        Self::new(
            MAX_PARQUET_READAHEAD_EXTRA_BYTES,
            MAX_PARQUET_READAHEAD_PER_QUERY_BYTES,
            MAX_COALESCED_PHYSICAL_RANGE_BYTES,
        )
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct ParquetReadaheadIdentity {
    resource: String,
    object_identity: ParquetObjectIdentity,
}

#[derive(Debug, Default)]
struct ParquetRangeQueryState {
    reserved_bytes: u64,
    requests: u64,
    bytes_fetched: u64,
    bytes_used: u64,
    last_logical_ranges: BTreeMap<ParquetReadaheadIdentity, Range<u64>>,
    prefetched_tails: BTreeMap<ParquetReadaheadIdentity, Vec<Range<u64>>>,
    used_intervals: BTreeMap<ParquetReadaheadIdentity, Vec<Range<u64>>>,
    finalized: bool,
}

#[derive(Clone, Debug)]
pub struct ParquetRangeQueryContext {
    cache: ParquetRangeCache,
    policy: ParquetReadaheadPolicy,
    state: Arc<Mutex<ParquetRangeQueryState>>,
}

impl ParquetRangeQueryContext {
    fn new(cache: ParquetRangeCache, policy: ParquetReadaheadPolicy) -> Self {
        Self {
            cache,
            policy,
            state: Arc::new(Mutex::new(ParquetRangeQueryState::default())),
        }
    }

    fn try_plan(
        &self,
        target: &ScanTarget,
        phase: ParquetRangeReadPhase,
        range: &Range<u64>,
    ) -> Result<Option<ParquetReadaheadRequest>, QueryError> {
        let Some(identity) = readahead_observation_identity(target, phase, range) else {
            return Ok(None);
        };

        let mut state = self
            .state
            .lock()
            .map_err(|_| execution_runtime_error("parquet readahead query state was poisoned"))?;
        if state.finalized {
            return Ok(None);
        }
        let previous = state
            .last_logical_ranges
            .insert(identity.clone(), range.clone());
        let admitted = previous.is_some_and(|previous| {
            previous
                .end
                .checked_add(self.policy.max_extra_bytes)
                .is_some_and(|previous_tail_end| {
                    range.start >= previous.end && range.end <= previous_tail_end
                })
        });
        if !admitted {
            return Ok(None);
        }
        let Some((expanded_range, extra_bytes)) =
            self.policy.expanded_range(range, target.size_bytes)
        else {
            return Ok(None);
        };
        let expanded_length = range_len(&expanded_range)?;
        let projected = state
            .bytes_fetched
            .checked_add(state.reserved_bytes)
            .and_then(|bytes| bytes.checked_add(extra_bytes));
        if projected.is_none_or(|bytes| bytes > self.policy.max_query_bytes) {
            return Ok(None);
        }
        state.reserved_bytes = state.reserved_bytes.saturating_add(extra_bytes);
        drop(state);

        let Some(cache_reservation) = self.cache.extents.try_reserve(expanded_length) else {
            self.release_budget(extra_bytes)?;
            return Ok(None);
        };
        Ok(Some(ParquetReadaheadRequest {
            query: self.clone(),
            identity,
            expanded_range,
            prefetched_tail: range.end..range.end.saturating_add(extra_bytes),
            extra_bytes,
            cache_reservation: Some(cache_reservation),
            committed: false,
        }))
    }

    fn record_exact_miss(
        &self,
        target: &ScanTarget,
        phase: ParquetRangeReadPhase,
        range: &Range<u64>,
    ) -> Result<(), QueryError> {
        let Some(identity) = readahead_observation_identity(target, phase, range) else {
            return Ok(());
        };
        let mut state = self
            .state
            .lock()
            .map_err(|_| execution_runtime_error("parquet readahead query state was poisoned"))?;
        if !state.finalized {
            state.last_logical_ranges.insert(identity, range.clone());
        }
        Ok(())
    }

    fn record_cache_hit(
        &self,
        target: &ScanTarget,
        phase: ParquetRangeReadPhase,
        range: &Range<u64>,
        advance_history: bool,
    ) -> Result<(), QueryError> {
        let Some(identity) = readahead_observation_identity(target, phase, range) else {
            return Ok(());
        };
        let mut state = self
            .state
            .lock()
            .map_err(|_| execution_runtime_error("parquet readahead query state was poisoned"))?;
        if state.finalized {
            return Ok(());
        }
        if advance_history {
            state
                .last_logical_ranges
                .insert(identity.clone(), range.clone());
        }
        let intersections = state
            .prefetched_tails
            .get(&identity)
            .into_iter()
            .flatten()
            .filter_map(|tail| intersect_ranges(tail, range))
            .collect::<Vec<_>>();
        if intersections.is_empty() {
            return Ok(());
        }
        let used = state.used_intervals.entry(identity).or_default();
        let before = interval_bytes(used);
        used.extend(intersections);
        normalize_intervals(used);
        let newly_used = interval_bytes(used).saturating_sub(before);
        state.bytes_used = state.bytes_used.saturating_add(newly_used);
        Ok(())
    }

    fn release_budget(&self, bytes: u64) -> Result<(), QueryError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| execution_runtime_error("parquet readahead query state was poisoned"))?;
        state.reserved_bytes = state.reserved_bytes.saturating_sub(bytes);
        Ok(())
    }

    pub fn finalize(&self) -> Result<ParquetRangeReadMetrics, QueryError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| execution_runtime_error("parquet readahead query state was poisoned"))?;
        if state.finalized {
            return Ok(ParquetRangeReadMetrics::default());
        }
        state.finalized = true;
        Ok(ParquetRangeReadMetrics {
            range_readahead_requests: state.requests,
            range_readahead_bytes_fetched: state.bytes_fetched,
            range_readahead_bytes_used: state.bytes_used,
            range_readahead_wasted_bytes: state.bytes_fetched.saturating_sub(state.bytes_used),
            ..ParquetRangeReadMetrics::default()
        })
    }
}

#[derive(Debug)]
struct ParquetReadaheadRequest {
    query: ParquetRangeQueryContext,
    identity: ParquetReadaheadIdentity,
    expanded_range: Range<u64>,
    prefetched_tail: Range<u64>,
    extra_bytes: u64,
    cache_reservation: Option<MemoryRangeCacheReservation>,
    committed: bool,
}

impl ParquetReadaheadRequest {
    fn take_cache_reservation(&mut self) -> Result<MemoryRangeCacheReservation, QueryError> {
        self.cache_reservation.take().ok_or_else(|| {
            execution_runtime_error("parquet readahead cache reservation was already consumed")
        })
    }

    fn commit(mut self, cache_stored: bool) -> Result<(), QueryError> {
        let mut state =
            self.query.state.lock().map_err(|_| {
                execution_runtime_error("parquet readahead query state was poisoned")
            })?;
        state.reserved_bytes = state.reserved_bytes.saturating_sub(self.extra_bytes);
        state.requests = state.requests.saturating_add(1);
        state.bytes_fetched = state.bytes_fetched.saturating_add(self.extra_bytes);
        if cache_stored {
            state
                .prefetched_tails
                .entry(self.identity.clone())
                .or_default()
                .push(self.prefetched_tail.clone());
        }
        self.committed = true;
        Ok(())
    }
}

impl Drop for ParquetReadaheadRequest {
    fn drop(&mut self) {
        if !self.committed {
            let _ = self.query.release_budget(self.extra_bytes);
        }
    }
}

fn readahead_identity(target: &ScanTarget) -> Option<ParquetReadaheadIdentity> {
    Some(ParquetReadaheadIdentity {
        resource: canonical_parquet_cache_resource(target),
        object_identity: target.object_identity()?,
    })
}

fn readahead_observation_identity(
    target: &ScanTarget,
    phase: ParquetRangeReadPhase,
    range: &Range<u64>,
) -> Option<ParquetReadaheadIdentity> {
    if phase != ParquetRangeReadPhase::ScanData
        || range.start >= range.end
        || range.end > target.size_bytes
    {
        return None;
    }
    readahead_identity(target)
}

fn intersect_ranges(left: &Range<u64>, right: &Range<u64>) -> Option<Range<u64>> {
    let start = left.start.max(right.start);
    let end = left.end.min(right.end);
    (start < end).then_some(start..end)
}

fn normalize_intervals(intervals: &mut Vec<Range<u64>>) {
    intervals.sort_by_key(|range| (range.start, range.end));
    let mut merged: Vec<Range<u64>> = Vec::with_capacity(intervals.len());
    for range in intervals.drain(..) {
        if let Some(last) = merged.last_mut() {
            if range.start <= last.end {
                last.end = last.end.max(range.end);
                continue;
            }
        }
        merged.push(range);
    }
    *intervals = merged;
}

fn interval_bytes(intervals: &[Range<u64>]) -> u64 {
    intervals.iter().fold(0_u64, |total, range| {
        total.saturating_add(range.end.saturating_sub(range.start))
    })
}

#[derive(Clone, Debug)]
pub struct ParquetRangeCache {
    extents: Arc<MemoryRangeCache>,
    compatibility_metrics: Arc<Mutex<ParquetRangeCacheCompatibilityMetrics>>,
}

#[derive(Clone, Debug, Default)]
struct ParquetRangeCacheCompatibilityMetrics {
    stores: u64,
    degraded_identity_reads: u64,
}

impl Default for ParquetRangeCache {
    fn default() -> Self {
        Self::with_limits(
            DEFAULT_PARQUET_RANGE_CACHE_ENTRIES,
            DEFAULT_PARQUET_RANGE_CACHE_BYTES,
        )
    }
}

impl ParquetRangeCache {
    pub fn with_max_entries(max_entries: usize) -> Self {
        Self::with_limits(max_entries, DEFAULT_PARQUET_RANGE_CACHE_BYTES)
    }

    pub fn with_limits(max_entries: usize, max_retained_bytes: u64) -> Self {
        Self {
            extents: Arc::new(MemoryRangeCache::with_limits(
                max_entries,
                max_retained_bytes,
            )),
            compatibility_metrics: Arc::new(Mutex::new(
                ParquetRangeCacheCompatibilityMetrics::default(),
            )),
        }
    }

    pub fn begin_query(&self) -> ParquetRangeQueryContext {
        ParquetRangeQueryContext::new(self.clone(), ParquetReadaheadPolicy::default())
    }

    #[cfg(test)]
    fn begin_query_with_policy(&self, policy: ParquetReadaheadPolicy) -> ParquetRangeQueryContext {
        ParquetRangeQueryContext::new(self.clone(), policy)
    }

    pub fn snapshot(&self) -> ParquetRangeCacheMetrics {
        let shared_metrics = self.extents.metrics();
        let compatibility_metrics = self
            .compatibility_metrics
            .lock()
            .expect("parquet range cache metrics should not be poisoned")
            .clone();
        ParquetRangeCacheMetrics {
            range_cache_hits: shared_metrics.cache_hits,
            range_cache_misses: shared_metrics.cache_misses,
            range_cache_stores: compatibility_metrics.stores,
            range_cache_degraded_identity_reads: compatibility_metrics.degraded_identity_reads,
            range_cache_identity_drift_misses: shared_metrics.validation_misses,
        }
    }

    async fn load(
        &self,
        target: &ScanTarget,
        range: Range<u64>,
    ) -> Result<ParquetRangeCacheLoad, QueryError> {
        let Some((identity, extent)) = self.cache_identity_and_extent(target, &range)? else {
            self.record_degraded_identity_read()?;
            return Ok(ParquetRangeCacheLoad {
                bytes: None,
                eligible: false,
                bytes_reused: 0,
                validation_misses: 0,
            });
        };

        let observation = self.extents.load_observed(&identity, extent);
        match observation.lookup {
            RangeCacheLookup::Hit { bytes } => Ok(ParquetRangeCacheLoad {
                bytes: Some(bytes),
                eligible: true,
                bytes_reused: observation.bytes_reused,
                validation_misses: observation.validation_misses,
            }),
            RangeCacheLookup::Miss => Ok(ParquetRangeCacheLoad {
                bytes: None,
                eligible: true,
                bytes_reused: 0,
                validation_misses: observation.validation_misses,
            }),
        }
    }

    async fn store(
        &self,
        target: &ScanTarget,
        range: Range<u64>,
        bytes: Bytes,
    ) -> Result<Option<RangeCacheStoreObservation>, QueryError> {
        let Some((identity, extent)) = self.cache_identity_and_extent(target, &range)? else {
            return Ok(None);
        };
        let observation = self.extents.store_observed(&identity, extent, bytes);
        if observation.outcome == RangeCacheStoreOutcome::Stored {
            self.record_store()?;
        }
        Ok(Some(observation))
    }

    async fn store_reserved(
        &self,
        target: &ScanTarget,
        range: Range<u64>,
        bytes: Bytes,
        reservation: MemoryRangeCacheReservation,
    ) -> Result<Option<RangeCacheStoreObservation>, QueryError> {
        let Some((identity, extent)) = self.cache_identity_and_extent(target, &range)? else {
            return Ok(None);
        };
        let observation = self
            .extents
            .store_reserved(reservation, &identity, extent, bytes);
        if observation.outcome == RangeCacheStoreOutcome::Stored {
            self.record_store()?;
        }
        Ok(Some(observation))
    }

    fn cache_identity_and_extent(
        &self,
        target: &ScanTarget,
        range: &Range<u64>,
    ) -> Result<Option<(RangeCacheIdentity, ByteExtent)>, QueryError> {
        let length = range_len(range)?;
        if length == 0 {
            return Ok(None);
        }
        let Some(identity) = target.object_identity() else {
            return Ok(None);
        };
        let Some(identity) = RangeCacheIdentity::strong(
            canonical_parquet_cache_resource(target),
            identity.object_etag,
            identity.size_bytes,
        ) else {
            return Ok(None);
        };
        let extent = ByteExtent::new(range.start, length)?;
        Ok(Some((identity, extent)))
    }

    fn record_store(&self) -> Result<(), QueryError> {
        let mut metrics = self
            .compatibility_metrics
            .lock()
            .map_err(|_| execution_runtime_error("parquet range cache metrics were poisoned"))?;
        metrics.stores = metrics.stores.saturating_add(1);
        Ok(())
    }

    fn record_degraded_identity_read(&self) -> Result<(), QueryError> {
        let mut metrics = self
            .compatibility_metrics
            .lock()
            .map_err(|_| execution_runtime_error("parquet range cache metrics were poisoned"))?;
        metrics.degraded_identity_reads = metrics.degraded_identity_reads.saturating_add(1);
        Ok(())
    }
}

struct ParquetRangeCacheLoad {
    bytes: Option<Bytes>,
    eligible: bool,
    bytes_reused: u64,
    validation_misses: u64,
}

#[derive(Clone, Debug)]
pub struct ParquetRangeReadKey {
    pub resource: String,
    pub object_identity: Option<ParquetObjectIdentity>,
    pub offset: u64,
    pub length: u64,
}

impl ParquetRangeReadKey {
    pub fn new(resource: impl Into<String>, offset: u64, length: u64) -> Self {
        Self::new_with_identity(resource, None, offset, length)
    }

    pub fn new_with_identity(
        resource: impl Into<String>,
        object_identity: Option<ParquetObjectIdentity>,
        offset: u64,
        length: u64,
    ) -> Self {
        Self {
            resource: resource.into(),
            object_identity,
            offset,
            length,
        }
    }
}

// Duplicate range metrics are keyed by logical byte range. Object identity is
// reported as a separate dimension so preserving ETags cannot hide duplicate
// trailer/footer reads before a shared footer cache exists.
impl PartialEq for ParquetRangeReadKey {
    fn eq(&self, other: &Self) -> bool {
        self.resource == other.resource
            && self.offset == other.offset
            && self.length == other.length
    }
}

impl Eq for ParquetRangeReadKey {}

impl PartialOrd for ParquetRangeReadKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ParquetRangeReadKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.resource
            .cmp(&other.resource)
            .then_with(|| self.offset.cmp(&other.offset))
            .then_with(|| self.length.cmp(&other.length))
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ParquetRangeReadMetrics {
    pub bootstrap_footer_range_reads: u64,
    pub scan_footer_range_reads: u64,
    pub scan_data_range_reads: u64,
    pub duplicate_range_reads: u64,
    pub coalesced_range_reads: u64,
    pub coalesced_gap_bytes_fetched: u64,
    pub identity_present_range_reads: u64,
    pub identity_missing_range_reads: u64,
    pub footer_cache_hits: u64,
    pub footer_cache_misses: u64,
    pub footer_range_reads_avoided: u64,
    pub footer_cache_degraded_identity_reads: u64,
    pub range_cache_hits: u64,
    pub range_cache_misses: u64,
    pub range_cache_bytes_reused: u64,
    pub range_cache_bytes_stored: u64,
    pub range_cache_validation_misses: u64,
    pub range_cache_degraded_identity_reads: u64,
    pub range_readahead_requests: u64,
    pub range_readahead_bytes_fetched: u64,
    pub range_readahead_bytes_used: u64,
    pub range_readahead_wasted_bytes: u64,
    pub exact_range_read_keys: BTreeSet<ParquetRangeReadKey>,
}

impl ParquetRangeReadMetrics {
    /// Returns physical bytes fetched only for coalescing gaps or unused speculative readahead.
    pub fn scan_overfetch_bytes(&self) -> u64 {
        self.coalesced_gap_bytes_fetched
            .saturating_add(self.range_readahead_wasted_bytes)
    }

    pub fn record(&mut self, phase: ParquetRangeReadPhase, key: ParquetRangeReadKey) {
        if key.object_identity.is_some() {
            self.identity_present_range_reads = self.identity_present_range_reads.saturating_add(1);
        } else {
            self.identity_missing_range_reads = self.identity_missing_range_reads.saturating_add(1);
        }
        if !self.exact_range_read_keys.insert(key) {
            self.duplicate_range_reads = self.duplicate_range_reads.saturating_add(1);
        }
        match phase {
            ParquetRangeReadPhase::BootstrapFooter => {
                self.bootstrap_footer_range_reads =
                    self.bootstrap_footer_range_reads.saturating_add(1);
            }
            ParquetRangeReadPhase::ScanFooter => {
                self.scan_footer_range_reads = self.scan_footer_range_reads.saturating_add(1);
            }
            ParquetRangeReadPhase::ScanData => {
                self.scan_data_range_reads = self.scan_data_range_reads.saturating_add(1);
            }
        }
    }

    pub fn record_footer_cache_hit(&mut self, range_reads_avoided: u64) {
        self.footer_cache_hits = self.footer_cache_hits.saturating_add(1);
        self.footer_range_reads_avoided = self
            .footer_range_reads_avoided
            .saturating_add(range_reads_avoided);
    }

    pub fn record_footer_cache_miss(&mut self) {
        self.footer_cache_misses = self.footer_cache_misses.saturating_add(1);
    }

    pub fn record_footer_cache_degraded_identity_read(&mut self) {
        self.footer_cache_degraded_identity_reads =
            self.footer_cache_degraded_identity_reads.saturating_add(1);
    }

    pub fn record_coalesced_range_read(&mut self, gap_bytes_fetched: u64) {
        self.coalesced_range_reads = self.coalesced_range_reads.saturating_add(1);
        self.coalesced_gap_bytes_fetched = self
            .coalesced_gap_bytes_fetched
            .saturating_add(gap_bytes_fetched);
    }

    pub fn merge(&self, right: &Self) -> Self {
        merge_parquet_range_read_metrics(self, right)
    }
}

pub fn merge_parquet_range_read_metrics(
    left: &ParquetRangeReadMetrics,
    right: &ParquetRangeReadMetrics,
) -> ParquetRangeReadMetrics {
    let mut merged = ParquetRangeReadMetrics {
        bootstrap_footer_range_reads: left
            .bootstrap_footer_range_reads
            .saturating_add(right.bootstrap_footer_range_reads),
        scan_footer_range_reads: left
            .scan_footer_range_reads
            .saturating_add(right.scan_footer_range_reads),
        scan_data_range_reads: left
            .scan_data_range_reads
            .saturating_add(right.scan_data_range_reads),
        duplicate_range_reads: left
            .duplicate_range_reads
            .saturating_add(right.duplicate_range_reads),
        coalesced_range_reads: left
            .coalesced_range_reads
            .saturating_add(right.coalesced_range_reads),
        coalesced_gap_bytes_fetched: left
            .coalesced_gap_bytes_fetched
            .saturating_add(right.coalesced_gap_bytes_fetched),
        identity_present_range_reads: left
            .identity_present_range_reads
            .saturating_add(right.identity_present_range_reads),
        identity_missing_range_reads: left
            .identity_missing_range_reads
            .saturating_add(right.identity_missing_range_reads),
        footer_cache_hits: left
            .footer_cache_hits
            .saturating_add(right.footer_cache_hits),
        footer_cache_misses: left
            .footer_cache_misses
            .saturating_add(right.footer_cache_misses),
        footer_range_reads_avoided: left
            .footer_range_reads_avoided
            .saturating_add(right.footer_range_reads_avoided),
        footer_cache_degraded_identity_reads: left
            .footer_cache_degraded_identity_reads
            .saturating_add(right.footer_cache_degraded_identity_reads),
        range_cache_hits: left.range_cache_hits.saturating_add(right.range_cache_hits),
        range_cache_misses: left
            .range_cache_misses
            .saturating_add(right.range_cache_misses),
        range_cache_bytes_reused: left
            .range_cache_bytes_reused
            .saturating_add(right.range_cache_bytes_reused),
        range_cache_bytes_stored: left
            .range_cache_bytes_stored
            .saturating_add(right.range_cache_bytes_stored),
        range_cache_validation_misses: left
            .range_cache_validation_misses
            .saturating_add(right.range_cache_validation_misses),
        range_cache_degraded_identity_reads: left
            .range_cache_degraded_identity_reads
            .saturating_add(right.range_cache_degraded_identity_reads),
        range_readahead_requests: left
            .range_readahead_requests
            .saturating_add(right.range_readahead_requests),
        range_readahead_bytes_fetched: left
            .range_readahead_bytes_fetched
            .saturating_add(right.range_readahead_bytes_fetched),
        range_readahead_bytes_used: left
            .range_readahead_bytes_used
            .saturating_add(right.range_readahead_bytes_used),
        range_readahead_wasted_bytes: left
            .range_readahead_wasted_bytes
            .saturating_add(right.range_readahead_wasted_bytes),
        exact_range_read_keys: left.exact_range_read_keys.clone(),
    };
    for key in &right.exact_range_read_keys {
        if !merged.exact_range_read_keys.insert(key.clone()) {
            merged.duplicate_range_reads = merged.duplicate_range_reads.saturating_add(1);
        }
    }
    merged
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ParquetMetadataCacheMetrics {
    pub footer_cache_hits: u64,
    pub footer_cache_misses: u64,
    pub footer_range_reads_avoided: u64,
    pub footer_cache_degraded_identity_reads: u64,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ParquetMetadataCacheKey {
    pub resource: String,
    pub object_identity: ParquetObjectIdentity,
}

impl ParquetMetadataCacheKey {
    pub fn new(resource: impl Into<String>, object_identity: ParquetObjectIdentity) -> Self {
        Self {
            resource: resource.into(),
            object_identity,
        }
    }
}

#[derive(Clone, Debug)]
struct ParquetCachedMetadata {
    footer: ParquetFooter,
    metadata: Option<Arc<ParquetMetaData>>,
}

#[derive(Debug)]
struct MetadataCacheEntry {
    key: ParquetMetadataCacheKey,
    cached: ParquetCachedMetadata,
    estimated_bytes: usize,
}

#[derive(Clone, Debug, Default)]
pub struct ParquetMetadataCache {
    // Least recently used first. Bound retained payloads as well as entry count.
    entries: Arc<Mutex<VecDeque<MetadataCacheEntry>>>,
    metrics: Arc<Mutex<ParquetMetadataCacheMetrics>>,
}

impl ParquetMetadataCache {
    fn get(
        &self,
        key: &ParquetMetadataCacheKey,
    ) -> Result<Option<ParquetCachedMetadata>, QueryError> {
        let mut entries = self
            .entries
            .lock()
            .map_err(|_| execution_runtime_error("parquet metadata cache was poisoned"))?;
        let Some(index) = entries.iter().position(|entry| &entry.key == key) else {
            return Ok(None);
        };
        let entry = entries.remove(index).expect("entry was found under lock");
        let cached = entry.cached.clone();
        entries.push_back(entry);
        Ok(Some(cached))
    }

    fn insert(
        &self,
        key: ParquetMetadataCacheKey,
        cached: ParquetCachedMetadata,
    ) -> Result<(), QueryError> {
        // Arrow's estimate includes shared schema allocations, but excludes
        // allocator overhead. Compute it once outside the session lock.
        let estimated_bytes = std::mem::size_of::<MetadataCacheEntry>()
            .saturating_add(key.resource.capacity())
            .saturating_add(key.object_identity.object_etag.capacity())
            .saturating_add(
                cached
                    .footer
                    .object_etag
                    .as_ref()
                    .map_or(0, String::capacity),
            )
            .saturating_add(cached.footer.footer_bytes.len())
            .saturating_add(cached.metadata.as_ref().map_or(0, |m| m.memory_size()));
        if estimated_bytes > MAX_METADATA_CACHE_BYTES {
            return Ok(());
        }
        let mut entries = self
            .entries
            .lock()
            .map_err(|_| execution_runtime_error("parquet metadata cache was poisoned"))?;
        entries.retain(|entry| entry.key != key);
        let mut retained: usize = entries.iter().map(|entry| entry.estimated_bytes).sum();
        while entries.len() >= MAX_METADATA_CACHE_ENTRIES
            || retained > MAX_METADATA_CACHE_BYTES - estimated_bytes
        {
            retained -= entries
                .pop_front()
                .expect("cache exceeds capacity")
                .estimated_bytes;
        }
        entries.push_back(MetadataCacheEntry {
            key,
            cached,
            estimated_bytes,
        });
        Ok(())
    }

    fn record_hit(&self, range_reads_avoided: u64) -> Result<(), QueryError> {
        let mut metrics = self
            .metrics
            .lock()
            .map_err(|_| execution_runtime_error("parquet metadata cache metrics were poisoned"))?;
        metrics.footer_cache_hits = metrics.footer_cache_hits.saturating_add(1);
        metrics.footer_range_reads_avoided = metrics
            .footer_range_reads_avoided
            .saturating_add(range_reads_avoided);
        Ok(())
    }

    fn record_miss(&self) -> Result<(), QueryError> {
        let mut metrics = self
            .metrics
            .lock()
            .map_err(|_| execution_runtime_error("parquet metadata cache metrics were poisoned"))?;
        metrics.footer_cache_misses = metrics.footer_cache_misses.saturating_add(1);
        Ok(())
    }

    fn record_degraded_identity_read(&self) -> Result<(), QueryError> {
        let mut metrics = self
            .metrics
            .lock()
            .map_err(|_| execution_runtime_error("parquet metadata cache metrics were poisoned"))?;
        metrics.footer_cache_degraded_identity_reads = metrics
            .footer_cache_degraded_identity_reads
            .saturating_add(1);
        Ok(())
    }

    pub fn snapshot(&self) -> ParquetMetadataCacheMetrics {
        self.metrics
            .lock()
            .expect("parquet metadata cache metrics should not be poisoned")
            .clone()
    }
}

fn cache_key_for_target_identity(target: &ScanTarget) -> Option<ParquetMetadataCacheKey> {
    target.object_identity().map(|identity| {
        ParquetMetadataCacheKey::new(canonical_parquet_cache_resource(target), identity)
    })
}

fn cache_key_for_target_footer(
    target: &ScanTarget,
    footer: &ParquetFooter,
) -> Option<ParquetMetadataCacheKey> {
    if footer.object_size_bytes() != target.size_bytes {
        return None;
    }
    footer
        .object_etag()
        .and_then(strong_object_etag)
        .map(|etag| {
            ParquetMetadataCacheKey::new(
                canonical_parquet_cache_resource(target),
                ParquetObjectIdentity::new(etag, footer.object_size_bytes()),
            )
        })
}

fn canonical_parquet_cache_resource(target: &ScanTarget) -> String {
    let redacted_url_end = target
        .object_source
        .url
        .find(['?', '#'])
        .unwrap_or(target.object_source.url.len());
    format!(
        "{}|{}",
        &target.object_source.url[..redacted_url_end],
        target.path
    )
}

async fn validate_cached_metadata_identity(
    reader: &HttpRangeReader,
    target: &ScanTarget,
    request_timeout: Option<Duration>,
) -> Result<(), QueryError> {
    let expected = target.object_identity().ok_or_else(|| {
        parquet_protocol_error(format!(
            "cached parquet metadata for '{}' requires strong object identity",
            target.path
        ))
    })?;
    let observed = reader
        .probe_metadata_with_timeout(
            &target.object_source.url,
            HttpMetadataProbeRequirements {
                require_size: true,
                require_etag: true,
            },
            request_timeout,
        )
        .await?;
    let observed_size = observed.size_bytes.ok_or_else(|| {
        parquet_protocol_error(format!(
            "cached parquet metadata identity validation for '{}' required object size metadata",
            target.path
        ))
    })?;
    if observed_size != expected.size_bytes {
        return Err(parquet_protocol_error(format!(
            "cached parquet metadata identity validation for '{}' expected object size {} bytes, but the current object reported {} bytes",
            target.path, expected.size_bytes, observed_size
        )));
    }
    let observed_etag = observed.etag.as_deref().and_then(strong_object_etag).ok_or_else(|| {
        parquet_protocol_error(format!(
            "cached parquet metadata identity validation for '{}' required a strong ETag, but the current object did not expose one",
            target.path
        ))
    })?;
    if observed_etag != expected.object_etag {
        return Err(parquet_protocol_error(format!(
            "cached parquet metadata identity validation for '{}' expected ETag {}, but the current object reported {}",
            target.path, expected.object_etag, observed_etag
        )));
    }
    Ok(())
}

fn record_footer_cache_hit(
    cache: Option<&ParquetMetadataCache>,
    metrics: Option<&mut ParquetRangeReadMetrics>,
    range_reads_avoided: u64,
) -> Result<(), QueryError> {
    if let Some(cache) = cache {
        cache.record_hit(range_reads_avoided)?;
    }
    if let Some(metrics) = metrics {
        metrics.record_footer_cache_hit(range_reads_avoided);
    }
    Ok(())
}

fn record_footer_cache_miss(
    cache: Option<&ParquetMetadataCache>,
    metrics: Option<&mut ParquetRangeReadMetrics>,
) -> Result<(), QueryError> {
    if let Some(cache) = cache {
        cache.record_miss()?;
    }
    if let Some(metrics) = metrics {
        metrics.record_footer_cache_miss();
    }
    Ok(())
}

fn record_footer_cache_degraded_identity_read(
    cache: Option<&ParquetMetadataCache>,
    metrics: Option<&mut ParquetRangeReadMetrics>,
) -> Result<(), QueryError> {
    if let Some(cache) = cache {
        cache.record_degraded_identity_read()?;
    }
    if let Some(metrics) = metrics {
        metrics.record_footer_cache_degraded_identity_read();
    }
    Ok(())
}

pub fn bootstrap_footer_range_read_metrics_for_target(
    target: &ScanTarget,
    footer_length_bytes: u32,
) -> Result<ParquetRangeReadMetrics, QueryError> {
    let footer_length_bytes = u64::from(footer_length_bytes);
    let trailer_offset = target
        .size_bytes
        .checked_sub(PARQUET_TRAILER_SIZE_BYTES)
        .ok_or_else(|| {
            parquet_protocol_error(format!(
                "parquet footer bootstrap for file '{}' requires at least {} bytes, but the descriptor declared {} bytes",
                target.path, PARQUET_TRAILER_SIZE_BYTES, target.size_bytes
            ))
        })?;
    let footer_offset = trailer_offset
        .checked_sub(footer_length_bytes)
        .ok_or_else(|| {
            parquet_protocol_error(format!(
                "parquet footer bootstrap for file '{}' declared a footer length of {} bytes, which exceeds the object size of {} bytes",
                target.path, footer_length_bytes, target.size_bytes
            ))
        })?;
    let mut metrics = ParquetRangeReadMetrics::default();
    metrics.record(
        ParquetRangeReadPhase::BootstrapFooter,
        ParquetRangeReadKey::new_with_identity(
            target.path.clone(),
            target.object_identity(),
            trailer_offset,
            PARQUET_TRAILER_SIZE_BYTES,
        ),
    );
    metrics.record(
        ParquetRangeReadPhase::BootstrapFooter,
        ParquetRangeReadKey::new_with_identity(
            target.path.clone(),
            target.object_identity(),
            footer_offset,
            footer_length_bytes,
        ),
    );
    Ok(metrics)
}

pub trait ScanTargetMetricsHandle {
    fn snapshot(&self) -> ScanTargetMetricsSnapshot;
}

pub struct ScanTargetBatchStream<S> {
    pub batches: S,
    pub metrics: Arc<dyn ScanTargetMetricsHandle + Send + Sync>,
}

#[derive(Clone, Default)]
struct SharedScanTargetMetricsHandle {
    snapshot: Arc<Mutex<ScanTargetMetricsSnapshot>>,
}

impl SharedScanTargetMetricsHandle {
    fn new(snapshot: ScanTargetMetricsSnapshot) -> Self {
        Self {
            snapshot: Arc::new(Mutex::new(snapshot)),
        }
    }

    fn record_rows_emitted(&self, rows_emitted: u64) -> Result<(), QueryError> {
        let mut snapshot = self.snapshot.lock().map_err(|_| {
            execution_runtime_error("scan target metrics handle was poisoned during execution")
        })?;
        snapshot.rows_emitted = snapshot
            .rows_emitted
            .checked_add(rows_emitted)
            .ok_or_else(|| execution_runtime_error("scan target metrics row counts overflowed"))?;
        Ok(())
    }

    fn record_bytes_fetched(&self, bytes_fetched: u64) -> Result<(), QueryError> {
        let mut snapshot = self.snapshot.lock().map_err(|_| {
            execution_runtime_error("scan target metrics handle was poisoned during execution")
        })?;
        snapshot.bytes_fetched = snapshot
            .bytes_fetched
            .checked_add(bytes_fetched)
            .ok_or_else(|| execution_runtime_error("scan byte totals overflowed u64"))?;
        Ok(())
    }

    fn record_range_cache_lookup(
        &self,
        observation: &ParquetRangeCacheLoad,
    ) -> Result<(), QueryError> {
        let mut snapshot = self.snapshot.lock().map_err(|_| {
            execution_runtime_error("scan target metrics handle was poisoned during execution")
        })?;
        let metrics = &mut snapshot.range_read_metrics;
        metrics.range_cache_validation_misses = metrics
            .range_cache_validation_misses
            .saturating_add(observation.validation_misses);
        if !observation.eligible {
            metrics.range_cache_degraded_identity_reads = metrics
                .range_cache_degraded_identity_reads
                .saturating_add(1);
        } else if observation.bytes.is_some() {
            metrics.range_cache_hits = metrics.range_cache_hits.saturating_add(1);
            metrics.range_cache_bytes_reused = metrics
                .range_cache_bytes_reused
                .saturating_add(observation.bytes_reused);
        } else {
            metrics.range_cache_misses = metrics.range_cache_misses.saturating_add(1);
        }
        Ok(())
    }

    fn record_range_cache_store(
        &self,
        observation: &RangeCacheStoreObservation,
    ) -> Result<(), QueryError> {
        let mut snapshot = self.snapshot.lock().map_err(|_| {
            execution_runtime_error("scan target metrics handle was poisoned during execution")
        })?;
        let metrics = &mut snapshot.range_read_metrics;
        metrics.range_cache_bytes_stored = metrics
            .range_cache_bytes_stored
            .saturating_add(observation.bytes_stored);
        metrics.range_cache_validation_misses = metrics
            .range_cache_validation_misses
            .saturating_add(observation.validation_misses);
        Ok(())
    }

    fn set_metadata_probe_round_trips(&self, round_trips: u64) -> Result<(), QueryError> {
        let mut snapshot = self.snapshot.lock().map_err(|_| {
            execution_runtime_error("scan target metrics handle was poisoned during execution")
        })?;
        snapshot.metadata_probe_round_trips = round_trips;
        Ok(())
    }

    fn record_range_read(
        &self,
        phase: ParquetRangeReadPhase,
        resource: String,
        object_identity: Option<ParquetObjectIdentity>,
        offset: u64,
        length: u64,
    ) -> Result<(), QueryError> {
        let mut snapshot = self.snapshot.lock().map_err(|_| {
            execution_runtime_error("scan target metrics handle was poisoned during execution")
        })?;
        snapshot.range_read_metrics.record(
            phase,
            ParquetRangeReadKey::new_with_identity(resource, object_identity, offset, length),
        );
        Ok(())
    }

    fn record_footer_cache_hit(&self, range_reads_avoided: u64) -> Result<(), QueryError> {
        let mut snapshot = self.snapshot.lock().map_err(|_| {
            execution_runtime_error("scan target metrics handle was poisoned during execution")
        })?;
        snapshot
            .range_read_metrics
            .record_footer_cache_hit(range_reads_avoided);
        Ok(())
    }

    fn record_footer_cache_miss(&self) -> Result<(), QueryError> {
        let mut snapshot = self.snapshot.lock().map_err(|_| {
            execution_runtime_error("scan target metrics handle was poisoned during execution")
        })?;
        snapshot.range_read_metrics.record_footer_cache_miss();
        Ok(())
    }

    fn record_footer_cache_degraded_identity_read(&self) -> Result<(), QueryError> {
        let mut snapshot = self.snapshot.lock().map_err(|_| {
            execution_runtime_error("scan target metrics handle was poisoned during execution")
        })?;
        snapshot
            .range_read_metrics
            .record_footer_cache_degraded_identity_read();
        Ok(())
    }

    fn record_coalesced_range_read(&self, gap_bytes_fetched: u64) -> Result<(), QueryError> {
        let mut snapshot = self.snapshot.lock().map_err(|_| {
            execution_runtime_error("scan target metrics handle was poisoned during execution")
        })?;
        snapshot
            .range_read_metrics
            .record_coalesced_range_read(gap_bytes_fetched);
        Ok(())
    }
}

impl ScanTargetMetricsHandle for SharedScanTargetMetricsHandle {
    fn snapshot(&self) -> ScanTargetMetricsSnapshot {
        self.snapshot
            .lock()
            .expect("scan target metrics handle should not be poisoned")
            .clone()
    }
}

#[derive(Clone, Default)]
struct AggregateScanTargetMetricsHandle {
    children: Arc<Mutex<Vec<Arc<dyn ScanTargetMetricsHandle + Send + Sync>>>>,
}

impl AggregateScanTargetMetricsHandle {
    fn add_child(
        &self,
        child: Arc<dyn ScanTargetMetricsHandle + Send + Sync>,
    ) -> Result<(), QueryError> {
        self.children
            .lock()
            .map_err(|_| execution_runtime_error("aggregate scan metrics handle was poisoned"))?
            .push(child);
        Ok(())
    }
}

impl ScanTargetMetricsHandle for AggregateScanTargetMetricsHandle {
    fn snapshot(&self) -> ScanTargetMetricsSnapshot {
        self.children
            .lock()
            .expect("aggregate scan metrics handle should not be poisoned")
            .iter()
            .map(|child| child.snapshot())
            .fold(
                ScanTargetMetricsSnapshot::default(),
                |mut aggregate, snapshot| {
                    aggregate.files_touched = aggregate
                        .files_touched
                        .saturating_add(snapshot.files_touched);
                    aggregate.files_skipped = aggregate
                        .files_skipped
                        .saturating_add(snapshot.files_skipped);
                    aggregate.row_groups_touched = aggregate
                        .row_groups_touched
                        .saturating_add(snapshot.row_groups_touched);
                    aggregate.row_groups_skipped = aggregate
                        .row_groups_skipped
                        .saturating_add(snapshot.row_groups_skipped);
                    aggregate.pages_selected = aggregate
                        .pages_selected
                        .saturating_add(snapshot.pages_selected);
                    aggregate.pages_skipped = aggregate
                        .pages_skipped
                        .saturating_add(snapshot.pages_skipped);
                    aggregate.pages_touched = aggregate
                        .pages_touched
                        .saturating_add(snapshot.pages_touched);
                    aggregate.rows_emitted =
                        aggregate.rows_emitted.saturating_add(snapshot.rows_emitted);
                    aggregate.bytes_fetched = aggregate
                        .bytes_fetched
                        .saturating_add(snapshot.bytes_fetched);
                    aggregate.footer_reads =
                        aggregate.footer_reads.saturating_add(snapshot.footer_reads);
                    aggregate.metadata_probe_round_trips = aggregate
                        .metadata_probe_round_trips
                        .saturating_add(snapshot.metadata_probe_round_trips);
                    aggregate.range_read_metrics = merge_parquet_range_read_metrics(
                        &aggregate.range_read_metrics,
                        &snapshot.range_read_metrics,
                    );
                    aggregate.page_index_decision = merge_page_index_decision_summaries(
                        aggregate.page_index_decision,
                        snapshot.page_index_decision,
                    );
                    aggregate
                },
            )
    }
}

pub fn merge_page_index_decision_summaries(
    left: Option<PageIndexDecisionSummary>,
    right: Option<PageIndexDecisionSummary>,
) -> Option<PageIndexDecisionSummary> {
    match (left, right) {
        (None, summary) | (summary, None) => summary,
        (Some(left), Some(right)) => Some(PageIndexDecisionSummary {
            requested_mode: left.requested_mode,
            chosen_plan: if left.chosen_plan == right.chosen_plan {
                left.chosen_plan
            } else {
                PageIndexPlan::Mixed
            },
            decision_reason: if left.decision_reason == right.decision_reason {
                left.decision_reason
            } else {
                PageIndexDecisionReason::MixedObjectDecisions
            },
            model_version: left.model_version,
            decision_duration_us: left
                .decision_duration_us
                .saturating_add(right.decision_duration_us),
            range_sample_count: left.range_sample_count.max(right.range_sample_count),
            decode_sample_count: left.decode_sample_count.max(right.decode_sample_count),
            confidence_eligible: left.confidence_eligible && right.confidence_eligible,
            predicted_skip_time_us: merge_optional_page_index_metric(
                left.predicted_skip_time_us,
                right.predicted_skip_time_us,
            ),
            predicted_predicate_time_us: merge_optional_page_index_metric(
                left.predicted_predicate_time_us,
                right.predicted_predicate_time_us,
            ),
            index_bytes: left.index_bytes.saturating_add(right.index_bytes),
            index_requests: left.index_requests.saturating_add(right.index_requests),
            pages_selected: left.pages_selected.saturating_add(right.pages_selected),
            pages_skipped: left.pages_skipped.saturating_add(right.pages_skipped),
            pages_touched: left.pages_touched.saturating_add(right.pages_touched),
        }),
    }
}

fn merge_optional_page_index_metric(left: Option<u64>, right: Option<u64>) -> Option<u64> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left.saturating_add(right)),
        _ => None,
    }
}

#[derive(Debug)]
struct WrappedQueryError(QueryError);

impl std::fmt::Display for WrappedQueryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", self.0)
    }
}

impl StdError for WrappedQueryError {}

fn parquet_error_from_query_error(error: QueryError) -> ParquetError {
    ParquetError::External(Box::new(WrappedQueryError(error)))
}

fn query_error_from_parquet_error(
    error: ParquetError,
    context: impl FnOnce(&str) -> String,
) -> QueryError {
    match error {
        ParquetError::External(external) => match external.downcast::<WrappedQueryError>() {
            Ok(wrapped) => wrapped.0,
            Err(external) => execution_runtime_error(context(&external.to_string())),
        },
        other => execution_runtime_error(context(&other.to_string())),
    }
}

#[derive(Clone, Debug)]
struct PlannedLogicalRange {
    index: usize,
    range: Range<u64>,
}

impl PlannedLogicalRange {
    fn len(&self) -> Result<u64, QueryError> {
        range_len(&self.range)
    }
}

#[derive(Clone, Debug)]
struct PlannedUnionSpan {
    range: Range<u64>,
    logical_ranges: Vec<PlannedLogicalRange>,
}

impl PlannedUnionSpan {
    fn len(&self) -> Result<u64, QueryError> {
        range_len(&self.range)
    }
}

#[derive(Clone, Debug)]
struct PlannedRangeRead {
    physical_range: Range<u64>,
    logical_ranges: Vec<PlannedLogicalRange>,
    coalesced_gap_bytes: u64,
}

impl PlannedRangeRead {
    fn exact(logical: PlannedLogicalRange) -> Self {
        Self {
            physical_range: logical.range.clone(),
            logical_ranges: vec![logical],
            coalesced_gap_bytes: 0,
        }
    }

    fn is_coalesced(&self) -> bool {
        self.logical_ranges.len() > 1
    }
}

fn plan_range_reads(
    ranges: Vec<Range<u64>>,
    allow_coalescing: bool,
    object_size_bytes: u64,
) -> Result<Vec<PlannedRangeRead>, QueryError> {
    if ranges.len() < 2 || !allow_coalescing {
        return Ok(exact_range_read_plan(ranges));
    }

    let mut logical = Vec::with_capacity(ranges.len());
    for (index, range) in ranges.iter().cloned().enumerate() {
        let length = range_len(&range)?;
        if length == 0 || range.end > object_size_bytes {
            return Ok(exact_range_read_plan(ranges));
        }
        logical.push(PlannedLogicalRange { index, range });
    }

    logical.sort_by(|left, right| {
        left.range
            .start
            .cmp(&right.range.start)
            .then_with(|| left.range.end.cmp(&right.range.end))
            .then_with(|| left.index.cmp(&right.index))
    });

    let spans = merged_union_spans(logical)?;
    let grouped = coalesced_range_read_plan(spans)?;
    Ok(grouped)
}

fn exact_range_read_plan(ranges: Vec<Range<u64>>) -> Vec<PlannedRangeRead> {
    ranges
        .into_iter()
        .enumerate()
        .map(|(index, range)| PlannedRangeRead::exact(PlannedLogicalRange { index, range }))
        .collect()
}

fn merged_union_spans(
    logical_ranges: Vec<PlannedLogicalRange>,
) -> Result<Vec<PlannedUnionSpan>, QueryError> {
    let mut spans: Vec<PlannedUnionSpan> = Vec::new();
    for logical in logical_ranges {
        if let Some(current) = spans.last_mut() {
            // Keep overlaps in one union for gap accounting. A touching range
            // can start a new group without splitting a caller's requested slice.
            // Otherwise one long run falls back to all exact reads at finish().
            if logical.range.start < current.range.end
                || (logical.range.start == current.range.end
                    && logical.range.end - current.range.start
                        <= MAX_COALESCED_PHYSICAL_RANGE_BYTES)
            {
                current.range.end = current.range.end.max(logical.range.end);
                current.logical_ranges.push(logical);
                continue;
            }
        }
        spans.push(PlannedUnionSpan {
            range: logical.range.clone(),
            logical_ranges: vec![logical],
        });
    }
    Ok(spans)
}

fn coalesced_range_read_plan(
    spans: Vec<PlannedUnionSpan>,
) -> Result<Vec<PlannedRangeRead>, QueryError> {
    let mut plan = Vec::new();
    let mut current = PlannedCoalescingGroup::new();
    for span in spans {
        if current.is_empty() {
            current.push_first(span)?;
            continue;
        }
        if current.can_push(&span)? {
            current.push_next(span)?;
        } else {
            plan.extend(current.finish()?);
            current = PlannedCoalescingGroup::new();
            current.push_first(span)?;
        }
    }
    if !current.is_empty() {
        plan.extend(current.finish()?);
    }
    Ok(plan)
}

#[derive(Clone, Debug, Default)]
struct PlannedCoalescingGroup {
    spans: Vec<PlannedUnionSpan>,
    requested_union_bytes: u64,
    gap_bytes: u64,
}

impl PlannedCoalescingGroup {
    fn new() -> Self {
        Self::default()
    }

    fn is_empty(&self) -> bool {
        self.spans.is_empty()
    }

    fn push_first(&mut self, span: PlannedUnionSpan) -> Result<(), QueryError> {
        self.requested_union_bytes = span.len()?;
        self.spans.push(span);
        Ok(())
    }

    fn can_push(&self, span: &PlannedUnionSpan) -> Result<bool, QueryError> {
        let candidate = self.candidate_policy(span)?;
        Ok(
            candidate.individual_gap_bytes <= MAX_COALESCED_INDIVIDUAL_GAP_BYTES
                && candidate.gap_bytes <= MAX_COALESCED_CUMULATIVE_GAP_BYTES
                && candidate.physical_length <= MAX_COALESCED_PHYSICAL_RANGE_BYTES
                && candidate
                    .gap_bytes
                    .saturating_mul(MAX_COALESCED_GAP_AMPLIFICATION_DENOMINATOR)
                    <= candidate
                        .requested_union_bytes
                        .saturating_mul(MAX_COALESCED_GAP_AMPLIFICATION_NUMERATOR),
        )
    }

    fn push_next(&mut self, span: PlannedUnionSpan) -> Result<(), QueryError> {
        let candidate = self.candidate_policy(&span)?;
        self.requested_union_bytes = candidate.requested_union_bytes;
        self.gap_bytes = candidate.gap_bytes;
        self.spans.push(span);
        Ok(())
    }

    fn candidate_policy(
        &self,
        span: &PlannedUnionSpan,
    ) -> Result<CandidateCoalescingPolicy, QueryError> {
        let current_end = self.physical_end()?;
        let individual_gap_bytes = span
            .range
            .start
            .checked_sub(current_end)
            .ok_or_else(|| execution_runtime_error("coalesced range spans were not sorted"))?;
        let gap_bytes = self
            .gap_bytes
            .checked_add(individual_gap_bytes)
            .ok_or_else(|| execution_runtime_error("coalesced range gap bytes overflowed u64"))?;
        let requested_union_bytes = self
            .requested_union_bytes
            .checked_add(span.len()?)
            .ok_or_else(|| execution_runtime_error("coalesced requested bytes overflowed u64"))?;
        let physical_start = self.physical_start()?;
        let physical_length = span
            .range
            .end
            .checked_sub(physical_start)
            .ok_or_else(|| execution_runtime_error("coalesced range length underflowed u64"))?;
        Ok(CandidateCoalescingPolicy {
            individual_gap_bytes,
            gap_bytes,
            requested_union_bytes,
            physical_length,
        })
    }

    fn physical_start(&self) -> Result<u64, QueryError> {
        self.spans
            .first()
            .map(|span| span.range.start)
            .ok_or_else(|| execution_runtime_error("coalesced range group was empty"))
    }

    fn physical_end(&self) -> Result<u64, QueryError> {
        self.spans
            .last()
            .map(|span| span.range.end)
            .ok_or_else(|| execution_runtime_error("coalesced range group was empty"))
    }

    fn finish(self) -> Result<Vec<PlannedRangeRead>, QueryError> {
        let physical_range = self.physical_start()?..self.physical_end()?;
        let logical_ranges = self
            .spans
            .into_iter()
            .flat_map(|span| span.logical_ranges)
            .collect::<Vec<_>>();
        if logical_ranges.len() == 1 {
            let logical = logical_ranges
                .into_iter()
                .next()
                .expect("single logical range should exist");
            return Ok(vec![PlannedRangeRead::exact(logical)]);
        }
        if range_len(&physical_range)? > MAX_COALESCED_PHYSICAL_RANGE_BYTES {
            return Ok(logical_ranges
                .into_iter()
                .map(PlannedRangeRead::exact)
                .collect());
        }
        Ok(vec![PlannedRangeRead {
            physical_range,
            logical_ranges,
            coalesced_gap_bytes: self.gap_bytes,
        }])
    }
}

#[derive(Clone, Copy, Debug)]
struct CandidateCoalescingPolicy {
    individual_gap_bytes: u64,
    gap_bytes: u64,
    requested_union_bytes: u64,
    physical_length: u64,
}

fn range_len(range: &Range<u64>) -> Result<u64, QueryError> {
    range
        .end
        .checked_sub(range.start)
        .ok_or_else(|| execution_runtime_error("parquet byte range underflowed u64"))
}

#[derive(Clone)]
struct AdaptivePageIndexReadContext {
    state: AdaptivePageIndexState,
    network_elapsed_us: Arc<Mutex<u64>>,
}

impl AdaptivePageIndexReadContext {
    fn new(state: AdaptivePageIndexState) -> Self {
        Self {
            state,
            network_elapsed_us: Arc::new(Mutex::new(0)),
        }
    }

    fn network_elapsed_us(&self) -> Result<u64, QueryError> {
        self.network_elapsed_us
            .lock()
            .map(|elapsed| *elapsed)
            .map_err(|_| execution_runtime_error("adaptive page-index read timing was poisoned"))
    }
}

#[derive(Clone)]
struct HttpRangeAsyncFileReader {
    reader: HttpRangeReader,
    target: ScanTarget,
    request_timeout: Option<Duration>,
    metadata_cache: Option<ParquetMetadataCache>,
    range_cache: Option<ParquetRangeCache>,
    query_context: Option<ParquetRangeQueryContext>,
    adaptive_page_index_context: Option<AdaptivePageIndexReadContext>,
    metrics: SharedScanTargetMetricsHandle,
    count_metadata_fetches: bool,
    metadata_probe_round_trips: u64,
}

// Let Arrow parse and validate the trailer as usual. Retain only the exact
// footer payload for callers that also need the serialized metadata.
struct ScanFooterFetch<'a> {
    reader: &'a mut HttpRangeAsyncFileReader,
    payload: &'a mut Option<Bytes>,
}

impl MetadataFetch for ScanFooterFetch<'_> {
    fn fetch(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        if self
            .reader
            .target
            .size_bytes
            .checked_sub(PARQUET_TRAILER_SIZE_BYTES)
            != Some(range.end)
        {
            return self.reader.get_bytes(range);
        }
        if range.end.saturating_sub(range.start) > MAX_PARQUET_FOOTER_SIZE_BYTES {
            return async {
                Err(parquet_error_from_query_error(parquet_protocol_error(
                    "parquet scan footer exceeds the browser runtime cap",
                )))
            }
            .boxed();
        }
        let fetch = self.reader.get_bytes(range);
        let payload = &mut *self.payload;
        async move {
            let bytes = fetch.await?;
            *payload = Some(bytes.clone());
            Ok(bytes)
        }
        .boxed()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PhysicalRangeReadSource {
    Cache,
    Network,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct PhysicalRangeRead {
    bytes: Bytes,
    source: PhysicalRangeReadSource,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PhysicalRangeReadOrigin {
    Single,
    Batch,
    Coalesced,
}

impl PhysicalRangeReadOrigin {
    fn allows_readahead(self) -> bool {
        self == Self::Single
    }

    fn advances_readahead_history(self) -> bool {
        self == Self::Single
    }
}

impl HttpRangeAsyncFileReader {
    fn new(
        reader: HttpRangeReader,
        target: ScanTarget,
        request_timeout: Option<Duration>,
        metadata_cache: Option<ParquetMetadataCache>,
        range_cache: Option<ParquetRangeCache>,
        metrics: SharedScanTargetMetricsHandle,
    ) -> Self {
        Self {
            reader,
            target,
            request_timeout,
            metadata_cache,
            range_cache,
            query_context: None,
            adaptive_page_index_context: None,
            metrics,
            count_metadata_fetches: false,
            metadata_probe_round_trips: 0,
        }
    }

    fn with_query_context(mut self, query_context: ParquetRangeQueryContext) -> Self {
        self.query_context = Some(query_context);
        self
    }

    fn with_adaptive_page_index_state(
        mut self,
        adaptive_page_index_state: AdaptivePageIndexState,
    ) -> Self {
        self.adaptive_page_index_context =
            Some(AdaptivePageIndexReadContext::new(adaptive_page_index_state));
        self
    }

    fn validation(&self) -> Option<HttpRangeValidation> {
        self.target
            .object_etag
            .as_deref()
            .and_then(strong_object_etag)
            .map(HttpRangeValidation::if_range_etag)
    }

    #[allow(clippy::too_many_arguments)]
    async fn fetch_range_owned(
        reader: HttpRangeReader,
        target: ScanTarget,
        validation: Option<HttpRangeValidation>,
        request_timeout: Option<Duration>,
        metrics: SharedScanTargetMetricsHandle,
        range_cache: Option<ParquetRangeCache>,
        query_context: Option<ParquetRangeQueryContext>,
        adaptive_page_index_context: Option<AdaptivePageIndexReadContext>,
        phase: ParquetRangeReadPhase,
        range: Range<u64>,
        origin: PhysicalRangeReadOrigin,
    ) -> Result<PhysicalRangeRead, QueryError> {
        let length = range_len(&range)?;
        if length == 0 {
            return Ok(PhysicalRangeRead {
                bytes: Bytes::new(),
                source: PhysicalRangeReadSource::Network,
            });
        }
        let read = Self::fetch_physical_range_owned(
            reader,
            target.clone(),
            validation,
            request_timeout,
            metrics.clone(),
            range_cache,
            query_context.clone(),
            adaptive_page_index_context,
            phase,
            range.clone(),
            origin,
        )
        .await?;
        if read.source == PhysicalRangeReadSource::Cache {
            if let Some(query_context) = &query_context {
                query_context.record_cache_hit(
                    &target,
                    phase,
                    &range,
                    origin.advances_readahead_history(),
                )?;
            }
        }
        metrics.record_range_read(
            phase,
            target.path.clone(),
            target.object_identity(),
            range.start,
            length,
        )?;
        Ok(read)
    }

    #[allow(clippy::too_many_arguments)]
    async fn fetch_coalesced_range_owned(
        reader: HttpRangeReader,
        target: ScanTarget,
        validation: HttpRangeValidation,
        request_timeout: Option<Duration>,
        metrics: SharedScanTargetMetricsHandle,
        range_cache: Option<ParquetRangeCache>,
        query_context: Option<ParquetRangeQueryContext>,
        adaptive_page_index_context: Option<AdaptivePageIndexReadContext>,
        phase: ParquetRangeReadPhase,
        range: Range<u64>,
    ) -> Result<PhysicalRangeRead, QueryError> {
        Self::fetch_physical_range_owned(
            reader,
            target,
            Some(validation),
            request_timeout,
            metrics,
            range_cache,
            query_context,
            adaptive_page_index_context,
            phase,
            range,
            PhysicalRangeReadOrigin::Coalesced,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn fetch_physical_range_owned(
        reader: HttpRangeReader,
        target: ScanTarget,
        validation: Option<HttpRangeValidation>,
        request_timeout: Option<Duration>,
        metrics: SharedScanTargetMetricsHandle,
        range_cache: Option<ParquetRangeCache>,
        query_context: Option<ParquetRangeQueryContext>,
        adaptive_page_index_context: Option<AdaptivePageIndexReadContext>,
        phase: ParquetRangeReadPhase,
        range: Range<u64>,
        origin: PhysicalRangeReadOrigin,
    ) -> Result<PhysicalRangeRead, QueryError> {
        let length = range_len(&range)?;
        if length == 0 {
            return Ok(PhysicalRangeRead {
                bytes: Bytes::new(),
                source: PhysicalRangeReadSource::Network,
            });
        }

        let mut identity_drift_detected = false;
        if let Some(cache) = &range_cache {
            let observation = cache.load(&target, range.clone()).await?;
            metrics.record_range_cache_lookup(&observation)?;
            if let Some(bytes) = observation.bytes {
                return Ok(PhysicalRangeRead {
                    bytes,
                    source: PhysicalRangeReadSource::Cache,
                });
            }
            identity_drift_detected = observation.validation_misses > 0;
        }

        let mut readahead = if range_cache.is_some() && origin.allows_readahead() {
            match &query_context {
                Some(query_context) if identity_drift_detected => {
                    query_context.record_exact_miss(&target, phase, &range)?;
                    None
                }
                Some(query_context) => query_context.try_plan(&target, phase, &range)?,
                None => None,
            }
        } else {
            None
        };
        let physical_range = readahead
            .as_ref()
            .map(|request| request.expanded_range.clone())
            .unwrap_or_else(|| range.clone());
        let physical_length = range_len(&physical_range)?;
        let range_observation = adaptive_page_index_context
            .as_ref()
            .map(|context| {
                context
                    .state
                    .begin_range_observation(Arc::clone(&context.network_elapsed_us))
            })
            .transpose()?;
        let validated_footer = phase == ParquetRangeReadPhase::ScanFooter && validation.is_some();
        let read = reader
            .read_range_with_validation(
                &target.object_source.url,
                HttpByteRange::Bounded {
                    offset: physical_range.start,
                    length: physical_length,
                },
                validation,
                request_timeout,
            )
            .await?;
        if let Some(observation) = range_observation {
            observation.complete(
                u64::try_from(read.bytes.len())
                    .map_err(|_| execution_runtime_error("scan byte totals overflowed u64"))?,
            )?;
        }
        if validated_footer
            || origin == PhysicalRangeReadOrigin::Coalesced
            || identity_drift_detected
            || readahead.is_some()
        {
            let observed_object_size = read.metadata.size_bytes.ok_or_else(|| {
                parquet_protocol_error(
                    "validated parquet range response did not report object size metadata",
                )
            })?;
            if observed_object_size != target.size_bytes {
                return Err(parquet_protocol_error(format!(
                    "validated parquet range response expected object size {} bytes, but the response reported {observed_object_size} bytes",
                    target.size_bytes
                )));
            }
        }
        metrics.record_bytes_fetched(
            u64::try_from(read.bytes.len())
                .map_err(|_| execution_runtime_error("scan byte totals overflowed u64"))?,
        )?;
        let mut cache_stored = false;
        if let Some(cache) = &range_cache {
            let observation = if let Some(request) = &mut readahead {
                let reservation = request.take_cache_reservation()?;
                cache
                    .store_reserved(
                        &target,
                        physical_range.clone(),
                        read.bytes.clone(),
                        reservation,
                    )
                    .await?
            } else {
                cache
                    .store(&target, physical_range.clone(), read.bytes.clone())
                    .await?
            };
            if let Some(observation) = observation {
                cache_stored = observation.outcome == RangeCacheStoreOutcome::Stored;
                metrics.record_range_cache_store(&observation)?;
            }
        }
        if let Some(request) = readahead {
            request.commit(cache_stored)?;
        }
        let logical_end = usize::try_from(length).map_err(|_| {
            execution_runtime_error("parquet logical range length overflowed usize")
        })?;
        if logical_end > read.bytes.len() {
            return Err(parquet_protocol_error(
                "expanded parquet response did not cover its logical range",
            ));
        }
        Ok(PhysicalRangeRead {
            bytes: read.bytes.slice(0..logical_end),
            source: PhysicalRangeReadSource::Network,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn fetch_byte_ranges_owned(
        reader: HttpRangeReader,
        target: ScanTarget,
        validation: Option<HttpRangeValidation>,
        request_timeout: Option<Duration>,
        metrics: SharedScanTargetMetricsHandle,
        range_cache: Option<ParquetRangeCache>,
        query_context: Option<ParquetRangeQueryContext>,
        adaptive_page_index_context: Option<AdaptivePageIndexReadContext>,
        phase: ParquetRangeReadPhase,
        ranges: Vec<Range<u64>>,
    ) -> Result<Vec<Bytes>, QueryError> {
        let plan = plan_range_reads(ranges.clone(), validation.is_some(), target.size_bytes)?;
        let mut outputs = vec![None; ranges.len()];
        for planned in plan {
            if planned.is_coalesced() {
                let validation = validation.clone().ok_or_else(|| {
                    execution_runtime_error("coalesced parquet reads require an If-Range validator")
                })?;
                let physical_start = planned.physical_range.start;
                let read = Self::fetch_coalesced_range_owned(
                    reader.clone(),
                    target.clone(),
                    validation,
                    request_timeout,
                    metrics.clone(),
                    range_cache.clone(),
                    query_context.clone(),
                    adaptive_page_index_context.clone(),
                    phase,
                    planned.physical_range.clone(),
                )
                .await?;
                let bytes = read.bytes;

                if read.source == PhysicalRangeReadSource::Cache {
                    if let Some(query_context) = &query_context {
                        for logical in &planned.logical_ranges {
                            query_context.record_cache_hit(
                                &target,
                                phase,
                                &logical.range,
                                false,
                            )?;
                        }
                    }
                }

                let mut slices = Vec::with_capacity(planned.logical_ranges.len());
                for logical in &planned.logical_ranges {
                    let slice_start =
                        logical
                            .range
                            .start
                            .checked_sub(physical_start)
                            .ok_or_else(|| {
                                execution_runtime_error(
                                    "coalesced logical range started before physical range",
                                )
                            })?;
                    let slice_end =
                        logical
                            .range
                            .end
                            .checked_sub(physical_start)
                            .ok_or_else(|| {
                                execution_runtime_error(
                                    "coalesced logical range ended before physical range",
                                )
                            })?;
                    let slice_start = usize::try_from(slice_start).map_err(|_| {
                        execution_runtime_error("coalesced slice start overflowed usize")
                    })?;
                    let slice_end = usize::try_from(slice_end).map_err(|_| {
                        execution_runtime_error("coalesced slice end overflowed usize")
                    })?;
                    if slice_end > bytes.len() || slice_start > slice_end {
                        return Err(execution_runtime_error(
                            "coalesced response bytes did not cover a logical range",
                        ));
                    }
                    slices.push((logical.index, bytes.slice(slice_start..slice_end)));
                }

                if read.source == PhysicalRangeReadSource::Network {
                    metrics.record_coalesced_range_read(planned.coalesced_gap_bytes)?;
                }
                for logical in &planned.logical_ranges {
                    metrics.record_range_read(
                        phase,
                        target.path.clone(),
                        target.object_identity(),
                        logical.range.start,
                        logical.len()?,
                    )?;
                }
                for (index, slice) in slices {
                    outputs[index] = Some(slice);
                }
            } else {
                let logical = planned
                    .logical_ranges
                    .into_iter()
                    .next()
                    .ok_or_else(|| execution_runtime_error("range read plan was empty"))?;
                let read = Self::fetch_range_owned(
                    reader.clone(),
                    target.clone(),
                    validation.clone(),
                    request_timeout,
                    metrics.clone(),
                    range_cache.clone(),
                    query_context.clone(),
                    adaptive_page_index_context.clone(),
                    phase,
                    logical.range,
                    PhysicalRangeReadOrigin::Batch,
                )
                .await?;
                outputs[logical.index] = Some(read.bytes);
            }
        }

        outputs
            .into_iter()
            .enumerate()
            .map(|(index, bytes)| {
                bytes.ok_or_else(|| {
                    execution_runtime_error(format!(
                        "parquet byte range {index} did not produce output bytes"
                    ))
                })
            })
            .collect()
    }

    fn planned_physical_request_count(
        ranges: Vec<Range<u64>>,
        allow_coalescing: bool,
        object_size_bytes: u64,
    ) -> usize {
        plan_range_reads(ranges.clone(), allow_coalescing, object_size_bytes)
            .map(|plan| plan.len())
            .unwrap_or(ranges.len())
    }

    async fn fetch_and_cache_scan_metadata(
        &self,
        cache: &ParquetMetadataCache,
        key: ParquetMetadataCacheKey,
    ) -> parquet::errors::Result<Arc<ParquetMetaData>> {
        // A range cache hit cannot authorize this URL. On a cold metadata
        // miss require fresh If-Range responses for both trailer and payload.
        let mut reader = self.clone();
        reader.range_cache = None;
        reader.count_metadata_fetches = true;
        reader.metadata_probe_round_trips = 0;
        let mut payload = None;
        let fetch = ScanFooterFetch {
            reader: &mut reader,
            payload: &mut payload,
        };
        let metadata = Arc::new(
            ParquetMetaDataReader::new()
                .load_and_finish(fetch, self.target.size_bytes)
                .await?,
        );
        self.metrics
            .set_metadata_probe_round_trips(reader.metadata_probe_round_trips)
            .map_err(parquet_error_from_query_error)?;
        if let Some(footer_bytes) = payload {
            let footer = ParquetFooter {
                object_size_bytes: self.target.size_bytes,
                object_etag: Some(key.object_identity.object_etag.clone()),
                footer_length_bytes: u32::try_from(footer_bytes.len())
                    .expect("footer size was capped"),
                footer_bytes,
            };
            cache
                .insert(
                    key,
                    ParquetCachedMetadata {
                        footer,
                        metadata: Some(Arc::clone(&metadata)),
                    },
                )
                .map_err(parquet_error_from_query_error)?;
        }
        Ok(metadata)
    }

    async fn load_metadata(
        &mut self,
        options: Option<&ArrowReaderOptions>,
    ) -> parquet::errors::Result<Arc<ParquetMetaData>> {
        // Only the default decode is interchangeable with inspection metadata.
        // Explicit options may request page indexes, limits or different stats.
        if let Some(cache) = self.metadata_cache.as_ref().filter(|_| options.is_none()) {
            match cache_key_for_target_identity(&self.target) {
                Some(key) => {
                    if let Some(cached) = cache.get(&key).map_err(parquet_error_from_query_error)? {
                        validate_cached_metadata_identity(
                            &self.reader,
                            &self.target,
                            self.request_timeout,
                        )
                        .await
                        .map_err(parquet_error_from_query_error)?;
                        cache
                            .record_hit(2)
                            .map_err(parquet_error_from_query_error)?;
                        self.metrics
                            .record_footer_cache_hit(2)
                            .map_err(parquet_error_from_query_error)?;
                        self.metrics
                            .set_metadata_probe_round_trips(1)
                            .map_err(parquet_error_from_query_error)?;
                        let metadata = match cached.metadata {
                            Some(metadata) => metadata,
                            None => {
                                let metadata = Arc::new(
                                    decode_parquet_metadata(
                                        &self.target,
                                        &cached.footer,
                                        "parquet metadata decode",
                                    )
                                    .map_err(parquet_error_from_query_error)?,
                                );
                                cache
                                    .insert(
                                        key,
                                        ParquetCachedMetadata {
                                            footer: cached.footer,
                                            metadata: Some(Arc::clone(&metadata)),
                                        },
                                    )
                                    .map_err(parquet_error_from_query_error)?;
                                metadata
                            }
                        };
                        return Ok(metadata);
                    }
                    cache
                        .record_miss()
                        .map_err(parquet_error_from_query_error)?;
                    self.metrics
                        .record_footer_cache_miss()
                        .map_err(parquet_error_from_query_error)?;
                    return self.fetch_and_cache_scan_metadata(cache, key).await;
                }
                None => {
                    cache
                        .record_miss()
                        .map_err(parquet_error_from_query_error)?;
                    cache
                        .record_degraded_identity_read()
                        .map_err(parquet_error_from_query_error)?;
                    self.metrics
                        .record_footer_cache_miss()
                        .map_err(parquet_error_from_query_error)?;
                    self.metrics
                        .record_footer_cache_degraded_identity_read()
                        .map_err(parquet_error_from_query_error)?;
                }
            }
        }
        self.count_metadata_fetches = true;
        self.metadata_probe_round_trips = 0;
        let file_size = self.target.size_bytes;
        let metadata_options = options.map(|option| option.metadata_options().clone());
        let (column_index_policy, offset_index_policy) = page_index_policies(options);
        let metadata = ParquetMetaDataReader::new()
            .with_column_index_policy(column_index_policy)
            .with_offset_index_policy(offset_index_policy)
            .with_metadata_options(metadata_options)
            .load_and_finish(&mut *self, file_size)
            .await;
        self.count_metadata_fetches = false;
        let metadata = metadata?;
        self.metrics
            .set_metadata_probe_round_trips(self.metadata_probe_round_trips)
            .map_err(parquet_error_from_query_error)?;
        Ok(Arc::new(metadata))
    }
}

fn page_index_policies(options: Option<&ArrowReaderOptions>) -> (PageIndexPolicy, PageIndexPolicy) {
    options.map_or((PageIndexPolicy::Skip, PageIndexPolicy::Skip), |option| {
        (option.column_index_policy(), option.offset_index_policy())
    })
}

impl AsyncFileReader for HttpRangeAsyncFileReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        #[cfg(target_arch = "wasm32")]
        {
            if self.count_metadata_fetches {
                self.metadata_probe_round_trips = self
                    .metadata_probe_round_trips
                    .checked_add(1)
                    .expect("metadata probe round trips should not overflow");
            }
            let reader = self.reader.clone();
            let target = self.target.clone();
            let validation = self.validation();
            let request_timeout = self.request_timeout;
            let metrics = self.metrics.clone();
            let range_cache = self.range_cache.clone();
            let query_context = self.query_context.clone();
            let adaptive_page_index_context = self.adaptive_page_index_context.clone();
            let phase = if self.count_metadata_fetches {
                ParquetRangeReadPhase::ScanFooter
            } else {
                ParquetRangeReadPhase::ScanData
            };
            let (future, handle) = async move {
                Self::fetch_range_owned(
                    reader,
                    target,
                    validation,
                    request_timeout,
                    metrics,
                    range_cache,
                    query_context,
                    adaptive_page_index_context,
                    phase,
                    range,
                    PhysicalRangeReadOrigin::Single,
                )
                .await
                .map(|read| read.bytes)
                .map_err(parquet_error_from_query_error)
            }
            .remote_handle();
            wasm_bindgen_futures::spawn_local(future);
            return async move { handle.await }.boxed();
        }

        #[cfg(not(target_arch = "wasm32"))]
        async move {
            if self.count_metadata_fetches {
                self.metadata_probe_round_trips = self
                    .metadata_probe_round_trips
                    .checked_add(1)
                    .expect("metadata probe round trips should not overflow");
            }
            let phase = if self.count_metadata_fetches {
                ParquetRangeReadPhase::ScanFooter
            } else {
                ParquetRangeReadPhase::ScanData
            };
            Self::fetch_range_owned(
                self.reader.clone(),
                self.target.clone(),
                self.validation(),
                self.request_timeout,
                self.metrics.clone(),
                self.range_cache.clone(),
                self.query_context.clone(),
                self.adaptive_page_index_context.clone(),
                phase,
                range,
                PhysicalRangeReadOrigin::Single,
            )
            .await
            .map(|read| read.bytes)
            .map_err(parquet_error_from_query_error)
        }
        .boxed()
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>> {
        let validation = self.validation();
        if self.count_metadata_fetches {
            let request_count = Self::planned_physical_request_count(
                ranges.clone(),
                validation.is_some(),
                self.target.size_bytes,
            );
            self.metadata_probe_round_trips = self
                .metadata_probe_round_trips
                .checked_add(
                    u64::try_from(request_count)
                        .expect("metadata request counts should fit in u64"),
                )
                .expect("metadata probe round trips should not overflow");
        }
        let phase = if self.count_metadata_fetches {
            ParquetRangeReadPhase::ScanFooter
        } else {
            ParquetRangeReadPhase::ScanData
        };

        #[cfg(target_arch = "wasm32")]
        {
            let reader = self.reader.clone();
            let target = self.target.clone();
            let request_timeout = self.request_timeout;
            let metrics = self.metrics.clone();
            let range_cache = self.range_cache.clone();
            let query_context = self.query_context.clone();
            let adaptive_page_index_context = self.adaptive_page_index_context.clone();
            let (future, handle) = async move {
                Self::fetch_byte_ranges_owned(
                    reader,
                    target,
                    validation,
                    request_timeout,
                    metrics,
                    range_cache,
                    query_context,
                    adaptive_page_index_context,
                    phase,
                    ranges,
                )
                .await
                .map_err(parquet_error_from_query_error)
            }
            .remote_handle();
            wasm_bindgen_futures::spawn_local(future);
            return async move { handle.await }.boxed();
        }

        #[cfg(not(target_arch = "wasm32"))]
        async move {
            Self::fetch_byte_ranges_owned(
                self.reader.clone(),
                self.target.clone(),
                validation,
                self.request_timeout,
                self.metrics.clone(),
                self.range_cache.clone(),
                self.query_context.clone(),
                self.adaptive_page_index_context.clone(),
                phase,
                ranges,
            )
            .await
            .map_err(parquet_error_from_query_error)
        }
        .boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        #[cfg(target_arch = "wasm32")]
        {
            let mut reader = self.clone();
            let options = options.cloned();
            let (future, handle) =
                async move { reader.load_metadata(options.as_ref()).await }.remote_handle();
            wasm_bindgen_futures::spawn_local(future);
            return async move { handle.await }.boxed();
        }

        #[cfg(not(target_arch = "wasm32"))]
        async move { self.load_metadata(options).await }.boxed()
    }
}

pub async fn read_parquet_footer(
    reader: &HttpRangeReader,
    source: &ObjectSource,
    request_timeout: Option<Duration>,
) -> Result<ParquetFooter, QueryError> {
    let trailer = reader
        .read_range_with_timeout(
            &source.url,
            HttpByteRange::Suffix {
                length: PARQUET_TRAILER_SIZE_BYTES,
            },
            request_timeout,
        )
        .await?;
    let (object_size_bytes, footer_length_bytes) =
        parse_parquet_footer_trailer(&trailer, None, &source.url)?;

    read_footer_payload(
        reader,
        source,
        request_timeout,
        trailer,
        object_size_bytes,
        footer_length_bytes,
    )
    .await
}

pub async fn read_parquet_footer_for_target(
    reader: &HttpRangeReader,
    target: &ScanTarget,
    request_timeout: Option<Duration>,
) -> Result<ParquetFooter, QueryError> {
    if target.size_bytes < PARQUET_TRAILER_SIZE_BYTES {
        return Err(parquet_protocol_error(format!(
            "parquet footer bootstrap for file '{}' requires at least {} bytes, but the descriptor declared {} bytes",
            target.path,
            PARQUET_TRAILER_SIZE_BYTES,
            target.size_bytes,
        )));
    }

    let trailer_offset = target
        .size_bytes
        .checked_sub(PARQUET_TRAILER_SIZE_BYTES)
        .expect("target sizes smaller than trailer bytes should already be rejected");
    let trailer = reader
        .read_range_with_timeout(
            &target.object_source.url,
            HttpByteRange::Bounded {
                offset: trailer_offset,
                length: PARQUET_TRAILER_SIZE_BYTES,
            },
            request_timeout,
        )
        .await?;
    let (_, footer_length_bytes) =
        parse_parquet_footer_trailer(&trailer, Some(target.size_bytes), &target.path)?;

    read_footer_payload(
        reader,
        &target.object_source,
        request_timeout,
        trailer,
        target.size_bytes,
        footer_length_bytes,
    )
    .await
}

pub async fn read_parquet_footer_for_target_with_cache(
    reader: &HttpRangeReader,
    target: &ScanTarget,
    request_timeout: Option<Duration>,
    cache: Option<&ParquetMetadataCache>,
    metrics: Option<&mut ParquetRangeReadMetrics>,
) -> Result<ParquetFooter, QueryError> {
    read_parquet_cached_footer_for_target(reader, target, request_timeout, cache, metrics).await
}

pub async fn read_parquet_metadata_for_target(
    reader: &HttpRangeReader,
    target: &ScanTarget,
    request_timeout: Option<Duration>,
) -> Result<ParquetFileMetadata, QueryError> {
    read_parquet_metadata_for_target_with_cache(reader, target, request_timeout, None, None).await
}

pub async fn read_parquet_metadata_for_target_with_cache(
    reader: &HttpRangeReader,
    target: &ScanTarget,
    request_timeout: Option<Duration>,
    cache: Option<&ParquetMetadataCache>,
    metrics: Option<&mut ParquetRangeReadMetrics>,
) -> Result<ParquetFileMetadata, QueryError> {
    let cached =
        read_parquet_cached_metadata_for_target(reader, target, request_timeout, cache, metrics)
            .await?;
    let metadata = cached
        .metadata
        .as_ref()
        .expect("metadata cache helper should return decoded parquet metadata");
    parquet_file_metadata_from_decoded(target, &cached.footer, metadata.as_ref())
}

pub async fn inspect_parquet_target(
    reader: &HttpRangeReader,
    target: &ScanTarget,
    request_timeout: Option<Duration>,
) -> Result<ParquetInspectionSummary, QueryError> {
    inspect_parquet_target_with_cache(reader, target, request_timeout, None, None).await
}

pub async fn inspect_parquet_target_with_cache(
    reader: &HttpRangeReader,
    target: &ScanTarget,
    request_timeout: Option<Duration>,
    cache: Option<&ParquetMetadataCache>,
    metrics: Option<&mut ParquetRangeReadMetrics>,
) -> Result<ParquetInspectionSummary, QueryError> {
    let cached =
        read_parquet_cached_metadata_for_target(reader, target, request_timeout, cache, metrics)
            .await?;
    let metadata = cached
        .metadata
        .as_ref()
        .expect("metadata cache helper should return decoded parquet metadata");
    parquet_inspection_from_metadata(target, &cached.footer, metadata.as_ref())
}

pub async fn stream_scan_target_batches(
    reader: &HttpRangeReader,
    target: &ScanTarget,
    required_columns: &[String],
    partition_column_types: &BTreeMap<String, PartitionColumnType>,
    request_timeout: Option<Duration>,
) -> Result<ScanTargetBatchStream<BoxStream<'static, Result<RecordBatch, QueryError>>>, QueryError>
{
    stream_scan_target_batches_with_row_group_pruning(
        reader,
        target,
        required_columns,
        partition_column_types,
        request_timeout,
        None,
    )
    .await
}

pub async fn stream_scan_target_batches_with_row_group_pruning(
    reader: &HttpRangeReader,
    target: &ScanTarget,
    required_columns: &[String],
    partition_column_types: &BTreeMap<String, PartitionColumnType>,
    request_timeout: Option<Duration>,
    row_group_predicate: Option<&ParquetRowGroupPruningPredicate>,
) -> Result<ScanTargetBatchStream<BoxStream<'static, Result<RecordBatch, QueryError>>>, QueryError>
{
    stream_scan_target_batches_with_row_group_pruning_and_caches(
        reader,
        target,
        required_columns,
        partition_column_types,
        request_timeout,
        row_group_predicate,
        None,
        None,
    )
    .await
}

pub async fn stream_scan_target_batches_with_page_index_policy(
    reader: &HttpRangeReader,
    target: &ScanTarget,
    required_columns: &[String],
    partition_column_types: &BTreeMap<String, PartitionColumnType>,
    request_timeout: Option<Duration>,
    row_group_predicate: Option<&ParquetRowGroupPruningPredicate>,
    page_index_policy: ParquetPageIndexPolicy,
) -> Result<ScanTargetBatchStream<BoxStream<'static, Result<RecordBatch, QueryError>>>, QueryError>
{
    stream_scan_target_batches_with_row_group_pruning_caches_query_and_page_index_policy(
        reader,
        target,
        required_columns,
        partition_column_types,
        request_timeout,
        row_group_predicate,
        None,
        None,
        None,
        page_index_policy,
    )
    .await
}

pub async fn stream_scan_target_batches_with_row_group_pruning_and_cache(
    reader: &HttpRangeReader,
    target: &ScanTarget,
    required_columns: &[String],
    partition_column_types: &BTreeMap<String, PartitionColumnType>,
    request_timeout: Option<Duration>,
    row_group_predicate: Option<&ParquetRowGroupPruningPredicate>,
    cache: Option<&ParquetMetadataCache>,
) -> Result<ScanTargetBatchStream<BoxStream<'static, Result<RecordBatch, QueryError>>>, QueryError>
{
    stream_scan_target_batches_with_row_group_pruning_and_caches(
        reader,
        target,
        required_columns,
        partition_column_types,
        request_timeout,
        row_group_predicate,
        cache,
        None,
    )
    .await
}

pub async fn stream_scan_target_batches_with_row_group_pruning_and_caches(
    reader: &HttpRangeReader,
    target: &ScanTarget,
    required_columns: &[String],
    partition_column_types: &BTreeMap<String, PartitionColumnType>,
    request_timeout: Option<Duration>,
    row_group_predicate: Option<&ParquetRowGroupPruningPredicate>,
    metadata_cache: Option<&ParquetMetadataCache>,
    range_cache: Option<&ParquetRangeCache>,
) -> Result<ScanTargetBatchStream<BoxStream<'static, Result<RecordBatch, QueryError>>>, QueryError>
{
    stream_scan_target_batches_with_row_group_pruning_caches_and_query(
        reader,
        target,
        required_columns,
        partition_column_types,
        request_timeout,
        row_group_predicate,
        metadata_cache,
        range_cache,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn stream_scan_target_batches_with_row_group_pruning_caches_and_query(
    reader: &HttpRangeReader,
    target: &ScanTarget,
    required_columns: &[String],
    partition_column_types: &BTreeMap<String, PartitionColumnType>,
    request_timeout: Option<Duration>,
    row_group_predicate: Option<&ParquetRowGroupPruningPredicate>,
    metadata_cache: Option<&ParquetMetadataCache>,
    range_cache: Option<&ParquetRangeCache>,
    query_context: Option<&ParquetRangeQueryContext>,
) -> Result<ScanTargetBatchStream<BoxStream<'static, Result<RecordBatch, QueryError>>>, QueryError>
{
    stream_scan_target_batches_with_row_group_pruning_caches_query_and_page_index_policy(
        reader,
        target,
        required_columns,
        partition_column_types,
        request_timeout,
        row_group_predicate,
        metadata_cache,
        range_cache,
        query_context,
        ParquetPageIndexPolicy::Skip,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn stream_scan_target_batches_with_row_group_pruning_caches_query_and_page_index_policy(
    reader: &HttpRangeReader,
    target: &ScanTarget,
    required_columns: &[String],
    partition_column_types: &BTreeMap<String, PartitionColumnType>,
    request_timeout: Option<Duration>,
    row_group_predicate: Option<&ParquetRowGroupPruningPredicate>,
    metadata_cache: Option<&ParquetMetadataCache>,
    range_cache: Option<&ParquetRangeCache>,
    query_context: Option<&ParquetRangeQueryContext>,
    page_index_policy: ParquetPageIndexPolicy,
) -> Result<ScanTargetBatchStream<BoxStream<'static, Result<RecordBatch, QueryError>>>, QueryError>
{
    stream_scan_target_batches_with_adaptive_page_index_policy(
        reader,
        target,
        required_columns,
        partition_column_types,
        request_timeout,
        row_group_predicate,
        metadata_cache,
        range_cache,
        query_context,
        page_index_policy,
        None,
        false,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn stream_scan_target_batches_with_adaptive_page_index_policy(
    reader: &HttpRangeReader,
    target: &ScanTarget,
    required_columns: &[String],
    partition_column_types: &BTreeMap<String, PartitionColumnType>,
    request_timeout: Option<Duration>,
    row_group_predicate: Option<&ParquetRowGroupPruningPredicate>,
    metadata_cache: Option<&ParquetMetadataCache>,
    range_cache: Option<&ParquetRangeCache>,
    query_context: Option<&ParquetRangeQueryContext>,
    page_index_policy: ParquetPageIndexPolicy,
    adaptive_page_index_state: Option<&AdaptivePageIndexState>,
    memory_pressure: bool,
) -> Result<ScanTargetBatchStream<BoxStream<'static, Result<RecordBatch, QueryError>>>, QueryError>
{
    stream_scan_target_batches_with_conjunctive_row_group_pruning(
        reader,
        target,
        required_columns,
        partition_column_types,
        request_timeout,
        row_group_predicate
            .map(std::slice::from_ref)
            .unwrap_or_default(),
        None,
        metadata_cache,
        range_cache,
        query_context,
        page_index_policy,
        adaptive_page_index_state,
        memory_pressure,
    )
    .await
}

/// Streams groups that could match every supported conjunct. Page selection still uses at most
/// one predicate, and the caller owns residual filtering.
#[allow(clippy::too_many_arguments)]
pub async fn stream_scan_target_batches_with_conjunctive_row_group_pruning(
    reader: &HttpRangeReader,
    target: &ScanTarget,
    required_columns: &[String],
    partition_column_types: &BTreeMap<String, PartitionColumnType>,
    request_timeout: Option<Duration>,
    row_group_predicates: &[ParquetRowGroupPruningPredicate],
    expected_schema: Option<&ArrowSchema>,
    metadata_cache: Option<&ParquetMetadataCache>,
    range_cache: Option<&ParquetRangeCache>,
    query_context: Option<&ParquetRangeQueryContext>,
    page_index_policy: ParquetPageIndexPolicy,
    adaptive_page_index_state: Option<&AdaptivePageIndexState>,
    memory_pressure: bool,
) -> Result<ScanTargetBatchStream<BoxStream<'static, Result<RecordBatch, QueryError>>>, QueryError>
{
    let metrics_handle = SharedScanTargetMetricsHandle::new(ScanTargetMetricsSnapshot {
        files_touched: 1,
        files_skipped: 0,
        row_groups_touched: 0,
        row_groups_skipped: 0,
        pages_selected: 0,
        pages_skipped: 0,
        pages_touched: 0,
        rows_emitted: 0,
        bytes_fetched: 0,
        footer_reads: 1,
        metadata_probe_round_trips: 0,
        range_read_metrics: ParquetRangeReadMetrics::default(),
        page_index_decision: None,
    });
    let metrics: Arc<dyn ScanTargetMetricsHandle + Send + Sync> = Arc::new(metrics_handle.clone());
    let mut async_reader = HttpRangeAsyncFileReader::new(
        reader.clone(),
        target.clone(),
        request_timeout,
        metadata_cache.cloned(),
        range_cache.cloned(),
        metrics_handle.clone(),
    );
    if let Some(query_context) = query_context {
        async_reader = async_reader.with_query_context(query_context.clone());
    }
    if let Some(adaptive_page_index_state) = adaptive_page_index_state {
        async_reader =
            async_reader.with_adaptive_page_index_state(adaptive_page_index_state.clone());
    }
    let decode_context = async_reader.adaptive_page_index_context.clone();
    let fallback_reader = async_reader.clone();
    let mut reader_options = ArrowReaderOptions::new();
    let open_error = |error| {
        query_error_from_parquet_error(error, |message| {
            format!(
                "browser runtime could not open parquet file '{}' for batch decoding: {message}",
                target.path
            )
        })
    };
    // Fetch the default footer before deciding whether to load page indexes.
    let metadata = async_reader.get_metadata(None).await.map_err(open_error)?;
    let mut arrow_metadata =
        ArrowReaderMetadata::try_new(metadata, reader_options.clone()).map_err(open_error)?;
    let expected_decimals = expected_schema.filter(|schema| {
        schema
            .fields()
            .iter()
            .any(|field| matches!(field.data_type(), ArrowDataType::Decimal128(..)))
    });
    let (projection, projected_names) = projection_mask_for_required_columns(
        arrow_metadata.parquet_schema(),
        target,
        required_columns,
    )?;
    let scan_schema = match expected_schema {
        Some(expected) => decimal_scan_schema(
            arrow_metadata.schema(),
            expected,
            arrow_metadata.parquet_schema(),
            required_columns,
            &projection,
            &target.path,
        )?,
        None => None,
    };
    if let Some(schema) = scan_schema {
        reader_options = reader_options.with_schema(schema);
        arrow_metadata = ArrowReaderMetadata::try_new(
            Arc::clone(arrow_metadata.metadata()),
            reader_options.clone(),
        )
        .map_err(open_error)?;
    }
    let mut builder =
        ParquetRecordBatchStreamBuilder::new_with_metadata(async_reader, arrow_metadata);
    let (row_group_predicate, row_group_plan) = {
        let compatible = |predicate: &&ParquetRowGroupPruningPredicate| {
            let name = &predicate.column;
            if target
                .partition_values
                .keys()
                .any(|key| key.eq_ignore_ascii_case(name))
            {
                return false;
            }
            let Some((_, width)) = signed_integer_stats_column(builder.metadata(), name) else {
                return false;
            };
            signed_arrow_width(builder.schema(), name) == Some(width)
                && expected_schema
                    .is_none_or(|schema| signed_arrow_width(schema, name) == Some(width))
        };
        let row_group_predicate = row_group_predicates.iter().find(compatible);
        let row_group_plan = plan_parquet_row_group_conjuncts(
            builder.metadata(),
            row_group_predicates
                .iter()
                .filter(compatible)
                .filter(|_| target.object_identity().is_some()),
        )?;
        (row_group_predicate, row_group_plan)
    };
    {
        let mut snapshot = metrics_handle.snapshot.lock().map_err(|_| {
            execution_runtime_error("scan target metrics handle was poisoned during planning")
        })?;
        snapshot.row_groups_touched = row_group_plan.row_groups_touched;
        snapshot.row_groups_skipped = row_group_plan.row_groups_skipped;
    }
    if row_group_plan.row_groups.is_empty() {
        let decision_state = adaptive_page_index_state
            .cloned()
            .unwrap_or_else(AdaptivePageIndexState::default);
        let decision_started_at = AdaptiveInstant::now();
        let mut input = page_index_decision_input_for_metadata(
            page_index_mode(page_index_policy),
            builder.metadata(),
            &row_group_plan.row_groups,
            required_columns,
            row_group_predicate,
            target,
            memory_pressure,
            None,
        )?;
        input.full_data_bytes = 0;
        input.predicate_data_bytes = 0;
        let mut decision = decision_state.decide(input)?;
        decision.decision_duration_us = decision_started_at.elapsed_us();
        if decision.requested_mode != PageIndexMode::Skip {
            decision.decision_reason = PageIndexDecisionReason::ScanTooSmall;
        }
        metrics_handle
            .snapshot
            .lock()
            .map_err(|_| {
                execution_runtime_error(
                    "scan target metrics handle was poisoned during page-index planning",
                )
            })?
            .page_index_decision = Some(decision);
        return Ok(ScanTargetBatchStream {
            batches: stream::empty().boxed(),
            metrics,
        });
    }
    let decision_state = adaptive_page_index_state
        .cloned()
        .unwrap_or_else(AdaptivePageIndexState::default);
    let requested_mode = page_index_mode(page_index_policy);
    let initial_decision_started_at = AdaptiveInstant::now();
    let initial_input = page_index_decision_input_for_metadata(
        requested_mode,
        builder.metadata(),
        &row_group_plan.row_groups,
        required_columns,
        row_group_predicate,
        target,
        memory_pressure,
        None,
    )?;
    let mut decision = decision_state.decide(initial_input)?;
    decision.decision_duration_us = initial_decision_started_at.elapsed_us();
    let mut page_selection = None;
    if decision.chosen_plan == PageIndexPlan::Predicate {
        let reader_options = reader_options
            .with_column_index_policy(PageIndexPolicy::Optional)
            .with_offset_index_policy(PageIndexPolicy::Optional);
        let mut page_index_reader = fallback_reader;
        page_index_reader.count_metadata_fetches = true;
        let mut metadata_reader =
            ParquetMetaDataReader::new_with_metadata(builder.metadata().as_ref().clone())
                .with_column_index_policy(PageIndexPolicy::Optional)
                .with_offset_index_policy(PageIndexPolicy::Optional);
        let loaded = metadata_reader
            .load_page_index(&mut page_index_reader)
            .await;
        let metadata = match loaded {
            Ok(()) => metadata_reader.finish(),
            Err(error) if page_index_error_can_fail_open(&error) => {
                decision.chosen_plan = PageIndexPlan::Skip;
                decision.decision_reason = PageIndexDecisionReason::IndexLoadFailedOpen;
                decision.index_bytes = initial_input.index_bytes;
                decision.index_requests = initial_input.index_requests;
                metrics_handle
                    .snapshot
                    .lock()
                    .map_err(|_| {
                        execution_runtime_error(
                            "scan target metrics handle was poisoned during page-index fail-open",
                        )
                    })?
                    .page_index_decision = Some(decision);
                metadata_reader.finish()
            }
            Err(error) => Err(error),
        };
        if decision.chosen_plan == PageIndexPlan::Predicate {
            let metadata = metadata.map_err(|error| {
                query_error_from_parquet_error(error, |message| {
                    format!(
                        "browser runtime could not load parquet page indexes for '{}': {message}",
                        target.path
                    )
                })
            })?;
            let arrow_metadata = ArrowReaderMetadata::try_new(
                Arc::new(metadata),
                reader_options,
            )
            .map_err(|error| {
                query_error_from_parquet_error(error, |message| {
                    format!(
                        "browser runtime could not construct indexed parquet metadata for '{}': {message}",
                        target.path
                    )
                })
            })?;
            let indexed_builder = ParquetRecordBatchStreamBuilder::new_with_metadata(
                page_index_reader,
                arrow_metadata,
            );
            let realized_decision_started_at = AdaptiveInstant::now();
            let initial_decision_duration_us = decision.decision_duration_us;
            let actual_selection = match row_group_predicate {
                Some(predicate) => plan_parquet_pages(
                    indexed_builder.metadata(),
                    &row_group_plan.row_groups,
                    predicate,
                )?,
                None => None,
            };
            if let Some(actual_selection) = actual_selection {
                if requested_mode == PageIndexMode::Adaptive {
                    let realized_input = page_index_decision_input_for_metadata(
                        requested_mode,
                        indexed_builder.metadata(),
                        &row_group_plan.row_groups,
                        required_columns,
                        row_group_predicate,
                        target,
                        memory_pressure,
                        Some(&actual_selection),
                    )?;
                    decision = decision_state.decide_realized(realized_input)?;
                } else {
                    decision.pages_selected = actual_selection.pages_selected;
                    decision.pages_skipped = actual_selection.pages_skipped;
                    decision.pages_touched = actual_selection.pages_touched;
                }
                if decision.chosen_plan == PageIndexPlan::Predicate {
                    builder = indexed_builder;
                    page_selection = Some(actual_selection);
                }
            } else {
                decision.chosen_plan = PageIndexPlan::Skip;
                decision.decision_reason = PageIndexDecisionReason::MissingOrInvalidIndexes;
                decision.index_bytes = initial_input.index_bytes;
                decision.index_requests = initial_input.index_requests;
            }
            decision.decision_duration_us = initial_decision_duration_us
                .saturating_add(realized_decision_started_at.elapsed_us());
        }
    }
    metrics_handle
        .snapshot
        .lock()
        .map_err(|_| {
            execution_runtime_error(
                "scan target metrics handle was poisoned during page-index decision",
            )
        })?
        .page_index_decision = Some(decision);
    let validate_decimals = expected_decimals.is_some();
    if let Some(page_selection) = &page_selection {
        let mut snapshot = metrics_handle.snapshot.lock().map_err(|_| {
            execution_runtime_error("scan target metrics handle was poisoned during page planning")
        })?;
        snapshot.pages_selected = page_selection.pages_selected;
        snapshot.pages_skipped = page_selection.pages_skipped;
        snapshot.pages_touched = page_selection.pages_touched;
    }
    let target_for_stream = target.clone();
    let preserve_parquet_names = expected_schema.is_some();
    let partition_column_types = partition_column_types.clone();
    let mut builder = builder
        .with_row_groups(row_group_plan.row_groups)
        .with_projection(projection)
        .with_batch_size(DEFAULT_STREAM_BATCH_SIZE);
    if let Some(page_selection) = page_selection {
        builder = builder.with_row_selection(page_selection.selection);
    }
    let raw_batches = builder.build().map_err(|error| {
        query_error_from_parquet_error(error, |message| {
            format!(
                "browser runtime could not build a parquet batch reader for file '{}': {message}",
                target.path
            )
        })
    })?;
    let measured_batches = stream::unfold(raw_batches, move |mut raw_batches| {
        let decode_context = decode_context.clone();
        async move {
            let started_at = AdaptiveInstant::now();
            let network_before = decode_context
                .as_ref()
                .and_then(|context| context.network_elapsed_us().ok())
                .unwrap_or_default();
            let item = raw_batches.next().await?;
            let elapsed_us = started_at.elapsed_us();
            let network_after = decode_context
                .as_ref()
                .and_then(|context| context.network_elapsed_us().ok())
                .unwrap_or(network_before);
            let item = match (item, decode_context.as_ref()) {
                (Ok(batch), Some(context)) => {
                    let decoded_bytes =
                        u64::try_from(batch.get_array_memory_size()).unwrap_or(u64::MAX);
                    let decode_duration_us = elapsed_us
                        .saturating_sub(network_after.saturating_sub(network_before))
                        .max(1);
                    match context.state.record_decode_sample(AdaptiveDecodeSample {
                        decoded_bytes: decoded_bytes.max(1),
                        duration_us: decode_duration_us,
                    }) {
                        Ok(()) => Ok(batch),
                        Err(error) => Err(parquet_error_from_query_error(error)),
                    }
                }
                (item, _) => item,
            };
            Some((item, raw_batches))
        }
    });
    let batches = measured_batches
        .map(move |result| {
            let batch = result.map_err(|error| {
                query_error_from_parquet_error(error, |message| {
                    format!(
                        "browser runtime could not decode a parquet record batch for file '{}': {message}",
                        target_for_stream.path
                    )
                })
            })?;
            if validate_decimals {
                validate_decimal_batch(&batch, &target_for_stream.path)?;
            }
            let rows_emitted = u64::try_from(batch.num_rows())
                .map_err(|_| execution_runtime_error("record batch row counts overflowed u64"))?;
            metrics_handle.record_rows_emitted(rows_emitted)?;
            merge_partition_columns_into_batch(
                batch,
                &target_for_stream,
                &partition_column_types,
                &projected_names,
                preserve_parquet_names,
            )
        })
        .boxed();

    Ok(ScanTargetBatchStream { batches, metrics })
}

struct MultiScanState {
    reader: HttpRangeReader,
    targets: Vec<ScanTarget>,
    next_target_index: usize,
    current: Option<BoxStream<'static, Result<RecordBatch, QueryError>>>,
    required_columns: Vec<String>,
    partition_column_types: BTreeMap<String, PartitionColumnType>,
    request_timeout: Option<Duration>,
    aggregate_metrics: AggregateScanTargetMetricsHandle,
    metadata_cache: Option<ParquetMetadataCache>,
    range_cache: Option<ParquetRangeCache>,
}

/// Streams record batches across multiple scan targets in target order.
///
/// The returned stream opens each file lazily as the previous file is drained, and its metrics
/// handle aggregates the per-file snapshots for all files opened so far. This is the planned
/// multi-file primitive for runtime scan orchestration.
pub async fn stream_scan_targets(
    reader: &HttpRangeReader,
    targets: &[ScanTarget],
    required_columns: &[String],
    partition_column_types: &BTreeMap<String, PartitionColumnType>,
    request_timeout: Option<Duration>,
) -> Result<ScanTargetBatchStream<BoxStream<'static, Result<RecordBatch, QueryError>>>, QueryError>
{
    stream_scan_targets_with_caches(
        reader,
        targets,
        required_columns,
        partition_column_types,
        request_timeout,
        None,
        None,
    )
    .await
}

pub async fn stream_scan_targets_with_caches(
    reader: &HttpRangeReader,
    targets: &[ScanTarget],
    required_columns: &[String],
    partition_column_types: &BTreeMap<String, PartitionColumnType>,
    request_timeout: Option<Duration>,
    metadata_cache: Option<&ParquetMetadataCache>,
    range_cache: Option<&ParquetRangeCache>,
) -> Result<ScanTargetBatchStream<BoxStream<'static, Result<RecordBatch, QueryError>>>, QueryError>
{
    let aggregate_handle = AggregateScanTargetMetricsHandle::default();
    let metrics: Arc<dyn ScanTargetMetricsHandle + Send + Sync> =
        Arc::new(aggregate_handle.clone());
    let state = MultiScanState {
        reader: reader.clone(),
        targets: targets.to_vec(),
        next_target_index: 0,
        current: None,
        required_columns: required_columns.to_vec(),
        partition_column_types: partition_column_types.clone(),
        request_timeout,
        aggregate_metrics: aggregate_handle,
        metadata_cache: metadata_cache.cloned(),
        range_cache: range_cache.cloned(),
    };
    let batches = stream::try_unfold(state, |mut state| async move {
        loop {
            if let Some(current) = &mut state.current {
                match current.next().await {
                    Some(batch) => return batch.map(|batch| Some((batch, state))),
                    None => state.current = None,
                }
            }

            let Some(target) = state.targets.get(state.next_target_index).cloned() else {
                return Ok(None);
            };
            state.next_target_index += 1;

            let stream = stream_scan_target_batches_with_row_group_pruning_and_caches(
                &state.reader,
                &target,
                &state.required_columns,
                &state.partition_column_types,
                state.request_timeout,
                None,
                state.metadata_cache.as_ref(),
                state.range_cache.as_ref(),
            )
            .await?;
            state
                .aggregate_metrics
                .add_child(Arc::clone(&stream.metrics))?;
            state.current = Some(stream.batches.boxed());
        }
    })
    .boxed();

    Ok(ScanTargetBatchStream { batches, metrics })
}

pub async fn scan_target_input_rows(
    reader: &HttpRangeReader,
    target: &ScanTarget,
    required_columns: &[String],
    partition_column_types: &BTreeMap<String, PartitionColumnType>,
    request_timeout: Option<Duration>,
) -> Result<Vec<ParquetInputRow>, QueryError> {
    scan_target_input_rows_with_cache(
        reader,
        target,
        required_columns,
        partition_column_types,
        request_timeout,
        None,
    )
    .await
}

pub async fn scan_target_input_rows_with_cache(
    reader: &HttpRangeReader,
    target: &ScanTarget,
    required_columns: &[String],
    partition_column_types: &BTreeMap<String, PartitionColumnType>,
    request_timeout: Option<Duration>,
    cache: Option<&ParquetMetadataCache>,
) -> Result<Vec<ParquetInputRow>, QueryError> {
    scan_target_input_rows_with_caches(
        reader,
        target,
        required_columns,
        partition_column_types,
        request_timeout,
        cache,
        None,
    )
    .await
}

pub async fn scan_target_input_rows_with_caches(
    reader: &HttpRangeReader,
    target: &ScanTarget,
    required_columns: &[String],
    partition_column_types: &BTreeMap<String, PartitionColumnType>,
    request_timeout: Option<Duration>,
    metadata_cache: Option<&ParquetMetadataCache>,
    range_cache: Option<&ParquetRangeCache>,
) -> Result<Vec<ParquetInputRow>, QueryError> {
    let stream = stream_scan_target_batches_with_row_group_pruning_and_caches(
        reader,
        target,
        required_columns,
        partition_column_types,
        request_timeout,
        None,
        metadata_cache,
        range_cache,
    )
    .await?;
    stream
        .batches
        .try_fold(Vec::new(), |mut rows, batch| async move {
            rows.extend(record_batch_to_input_rows(target, &batch)?);
            Ok(rows)
        })
        .await
}

pub fn plan_parquet_row_groups(
    metadata: &ParquetMetaData,
    predicate: Option<&ParquetRowGroupPruningPredicate>,
) -> Result<ParquetRowGroupPlan, QueryError> {
    plan_parquet_row_group_conjuncts(metadata, predicate)
}

fn plan_parquet_row_group_conjuncts<'a>(
    metadata: &ParquetMetaData,
    predicates: impl IntoIterator<Item = &'a ParquetRowGroupPruningPredicate>,
) -> Result<ParquetRowGroupPlan, QueryError> {
    let predicates = predicates
        .into_iter()
        .filter_map(|predicate| {
            let (column, width) = signed_integer_stats_column(metadata, &predicate.column)?;
            Some((column, width, &predicate.comparison))
        })
        .collect::<Vec<_>>();
    let row_groups = metadata
        .row_groups()
        .iter()
        .enumerate()
        .filter_map(|(index, group)| {
            predicates
                .iter()
                .all(|&(column, width, comparison)| {
                    ordered_integer_stats(group, column, width)
                        .is_none_or(|(min, max)| integer_min_max_matches(min, max, comparison))
                })
                .then_some(index)
        })
        .collect::<Vec<_>>();

    Ok(ParquetRowGroupPlan {
        row_groups_touched: u64::try_from(row_groups.len())
            .map_err(|_| execution_runtime_error("parquet row-group counts overflowed u64"))?,
        row_groups_skipped: u64::try_from(metadata.num_row_groups() - row_groups.len()).map_err(
            |_| execution_runtime_error("parquet row-group skipped counts overflowed u64"),
        )?,
        row_groups,
    })
}

fn page_index_mode(policy: ParquetPageIndexPolicy) -> PageIndexMode {
    match policy {
        ParquetPageIndexPolicy::Skip => PageIndexMode::Skip,
        ParquetPageIndexPolicy::Predicate => PageIndexMode::Predicate,
        ParquetPageIndexPolicy::Adaptive => PageIndexMode::Adaptive,
    }
}

#[allow(clippy::too_many_arguments)]
fn page_index_decision_input_for_metadata(
    requested_mode: PageIndexMode,
    metadata: &ParquetMetaData,
    row_groups: &[usize],
    required_columns: &[String],
    predicate: Option<&ParquetRowGroupPruningPredicate>,
    target: &ScanTarget,
    memory_pressure: bool,
    realized_selection: Option<&ParquetPageSelectionPlan>,
) -> Result<AdaptivePageIndexDecisionInput, QueryError> {
    let (full_data_bytes, full_data_requests) =
        projected_data_shape(metadata, row_groups, required_columns, target)?;
    let (indexes_valid, index_bytes, index_requests) =
        page_index_extent_shape(metadata, row_groups, predicate, target)?;
    let (
        predicate_data_bytes,
        predicate_data_requests,
        pages_selected,
        pages_skipped,
        pages_touched,
    ) = match realized_selection {
        Some(selection) => {
            let (data_bytes, data_requests) = projected_page_data_shape(
                metadata,
                row_groups,
                required_columns,
                target,
                selection,
            )?;
            (
                data_bytes,
                data_requests,
                selection.pages_selected,
                selection.pages_skipped,
                selection.pages_touched,
            )
        }
        None => {
            let selectivity_ppm =
                estimated_predicate_selectivity_ppm(metadata, row_groups, predicate);
            (
                proportional_shape(full_data_bytes, selectivity_ppm, 1_000_000),
                proportional_shape(full_data_requests, selectivity_ppm, 1_000_000),
                0,
                0,
                0,
            )
        }
    };
    Ok(AdaptivePageIndexDecisionInput {
        requested_mode,
        predicate_supported: predicate.is_some_and(|predicate| predicate.page_index_supported),
        indexes_valid,
        identity_safe: target
            .object_etag
            .as_deref()
            .and_then(strong_object_etag)
            .is_some()
            && target.size_bytes > 0,
        memory_pressure,
        full_data_bytes,
        predicate_data_bytes,
        full_data_requests,
        predicate_data_requests,
        index_bytes,
        index_requests,
        pages_selected,
        pages_skipped,
        pages_touched,
    })
}

fn projected_data_shape(
    metadata: &ParquetMetaData,
    row_groups: &[usize],
    required_columns: &[String],
    target: &ScanTarget,
) -> Result<(u64, u64), QueryError> {
    let required = required_columns
        .iter()
        .map(|column| normalize_name(column))
        .collect::<BTreeSet<_>>();
    let column_indices = metadata
        .file_metadata()
        .schema_descr()
        .columns()
        .iter()
        .enumerate()
        .filter(|(_, column)| required.contains(&normalize_name(&column.path().string())))
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    let mut ranges = Vec::new();
    for &row_group_index in row_groups {
        let row_group = metadata.row_group(row_group_index);
        for &column_index in &column_indices {
            let (offset, length) = row_group.column(column_index).byte_range();
            let end = offset.checked_add(length).ok_or_else(|| {
                execution_runtime_error("parquet column chunk byte range overflowed u64")
            })?;
            if offset < end && end <= target.size_bytes {
                ranges.push(offset..end);
            }
        }
    }
    let plan = plan_range_reads(
        ranges,
        target
            .object_etag
            .as_deref()
            .and_then(strong_object_etag)
            .is_some(),
        target.size_bytes,
    )?;
    let bytes = plan.iter().try_fold(0_u64, |total, read| {
        total
            .checked_add(range_len(&read.physical_range)?)
            .ok_or_else(|| execution_runtime_error("parquet projected bytes overflowed u64"))
    })?;
    Ok((bytes, u64::try_from(plan.len()).unwrap_or(u64::MAX)))
}

fn page_index_extent_shape(
    metadata: &ParquetMetaData,
    row_groups: &[usize],
    predicate: Option<&ParquetRowGroupPruningPredicate>,
    target: &ScanTarget,
) -> Result<(bool, u64, u64), QueryError> {
    let Some(predicate) = predicate else {
        return Ok((false, 0, 0));
    };
    let Some(predicate_column) = parquet_column_index_for_name(metadata, &predicate.column) else {
        return Ok((false, 0, 0));
    };
    let mut ranges = Vec::new();
    let mut predicate_indexes_valid = true;
    for &row_group_index in row_groups {
        let row_group = metadata.row_group(row_group_index);
        for (column_index, column) in row_group.columns().iter().enumerate() {
            let column_extent = parquet_index_extent(
                column.column_index_offset(),
                column.column_index_length(),
                target.size_bytes,
            );
            let offset_extent = parquet_index_extent(
                column.offset_index_offset(),
                column.offset_index_length(),
                target.size_bytes,
            );
            if column_index == predicate_column
                && (column_extent.is_none() || offset_extent.is_none())
            {
                predicate_indexes_valid = false;
            }
            ranges.extend(column_extent);
            ranges.extend(offset_extent);
        }
    }
    if !predicate_indexes_valid || ranges.is_empty() {
        return Ok((false, 0, 0));
    }
    let plan = plan_range_reads(
        ranges,
        target
            .object_etag
            .as_deref()
            .and_then(strong_object_etag)
            .is_some(),
        target.size_bytes,
    )?;
    let bytes = plan.iter().try_fold(0_u64, |total, read| {
        total
            .checked_add(range_len(&read.physical_range)?)
            .ok_or_else(|| execution_runtime_error("parquet page-index bytes overflowed u64"))
    })?;
    Ok((true, bytes, u64::try_from(plan.len()).unwrap_or(u64::MAX)))
}

fn parquet_index_extent(
    offset: Option<i64>,
    length: Option<i32>,
    object_size: u64,
) -> Option<Range<u64>> {
    let start = u64::try_from(offset?).ok()?;
    let length = u64::try_from(length?).ok()?;
    let end = start.checked_add(length)?;
    (length > 0 && end <= object_size).then_some(start..end)
}

fn estimated_predicate_selectivity_ppm(
    metadata: &ParquetMetaData,
    row_groups: &[usize],
    predicate: Option<&ParquetRowGroupPruningPredicate>,
) -> u64 {
    let Some(predicate) = predicate else {
        return 1_000_000;
    };
    let Some(column_index) = parquet_column_index_for_name(metadata, &predicate.column) else {
        return 1_000_000;
    };
    let mut weighted_ppm = 0_u128;
    let mut total_rows = 0_u128;
    for &row_group_index in row_groups {
        let row_group = metadata.row_group(row_group_index);
        let rows = u128::try_from(row_group.num_rows()).unwrap_or(u128::MAX);
        let ppm = row_group
            .column(column_index)
            .statistics()
            .and_then(parquet_integer_min_max)
            .and_then(|(min, max)| Some(selectivity_ppm(min?, max?, &predicate.comparison)))
            .unwrap_or(1_000_000);
        weighted_ppm = weighted_ppm.saturating_add(rows.saturating_mul(u128::from(ppm)));
        total_rows = total_rows.saturating_add(rows);
    }
    u64::try_from(
        weighted_ppm
            .checked_div(total_rows)
            .unwrap_or(u128::from(1_000_000_u64)),
    )
    .unwrap_or(1_000_000)
    .min(1_000_000)
}

fn selectivity_ppm(min: i64, max: i64, comparison: &ParquetIntegerComparison) -> u64 {
    if min > max {
        return 1_000_000;
    }
    let width = i128::from(max)
        .saturating_sub(i128::from(min))
        .saturating_add(1);
    let selected = match comparison {
        ParquetIntegerComparison::Eq(value) => {
            if *value >= min && *value <= max {
                1
            } else {
                0
            }
        }
        ParquetIntegerComparison::Gt(value) => i128::from(max)
            .saturating_sub(i128::from(*value))
            .clamp(0, width),
        ParquetIntegerComparison::Gte(value) => i128::from(max)
            .saturating_sub(i128::from(*value))
            .saturating_add(1)
            .clamp(0, width),
        ParquetIntegerComparison::Lt(value) => i128::from(*value)
            .saturating_sub(i128::from(min))
            .clamp(0, width),
        ParquetIntegerComparison::Lte(value) => i128::from(*value)
            .saturating_sub(i128::from(min))
            .saturating_add(1)
            .clamp(0, width),
    };
    u64::try_from(selected.saturating_mul(1_000_000) / width)
        .unwrap_or(1_000_000)
        .min(1_000_000)
}

fn proportional_shape(total: u64, numerator: u64, denominator: u64) -> u64 {
    if total == 0 || numerator == 0 || denominator == 0 {
        return 0;
    }
    total
        .saturating_mul(numerator)
        .saturating_add(denominator.saturating_sub(1))
        / denominator
}

struct ParquetPageSelectionPlan {
    selection: RowSelection,
    pages_selected: u64,
    pages_skipped: u64,
    pages_touched: u64,
    selected_rows_by_row_group: BTreeMap<usize, Vec<Range<usize>>>,
}

fn plan_parquet_pages(
    metadata: &ParquetMetaData,
    row_groups: &[usize],
    predicate: &ParquetRowGroupPruningPredicate,
) -> Result<Option<ParquetPageSelectionPlan>, QueryError> {
    let Some(column_index_position) = parquet_column_index_for_name(metadata, &predicate.column)
    else {
        return Ok(None);
    };
    let (Some(column_indexes), Some(offset_indexes)) =
        (metadata.column_index(), metadata.offset_index())
    else {
        return Ok(None);
    };

    let mut selectors = Vec::new();
    let mut pages_selected = 0_u64;
    let mut pages_skipped = 0_u64;
    let mut selected_rows_by_row_group = BTreeMap::new();
    for &row_group_index in row_groups {
        let Some(row_group_column_indexes) = column_indexes.get(row_group_index) else {
            return Ok(None);
        };
        let Some(row_group_offset_indexes) = offset_indexes.get(row_group_index) else {
            return Ok(None);
        };
        let Some(column_index) = row_group_column_indexes.get(column_index_position) else {
            return Ok(None);
        };
        let Some(offset_index) = row_group_offset_indexes.get(column_index_position) else {
            return Ok(None);
        };
        let page_locations = offset_index.page_locations();
        let page_count = usize::try_from(column_index.num_pages())
            .map_err(|_| execution_runtime_error("parquet page counts overflowed usize"))?;
        if page_count == 0 || page_count != page_locations.len() {
            return Ok(None);
        }
        let row_group_rows = usize::try_from(metadata.row_group(row_group_index).num_rows())
            .map_err(|_| execution_runtime_error("parquet row-group rows overflowed usize"))?;
        let page_starts = page_locations
            .iter()
            .map(|location| location.first_row_index)
            .collect::<Vec<_>>();
        let Some(page_row_counts) = validated_page_row_counts(&page_starts, row_group_rows) else {
            return Ok(None);
        };

        let mut row_offset = 0_usize;
        let mut selected_rows = Vec::new();
        for (page_index, row_count) in page_row_counts.into_iter().enumerate() {
            let row_end = row_offset.checked_add(row_count).ok_or_else(|| {
                execution_runtime_error("parquet selected-page row ranges overflowed usize")
            })?;
            let matches =
                page_integer_index_matches(column_index, page_index, &predicate.comparison);
            selectors.push(if matches {
                pages_selected = pages_selected.checked_add(1).ok_or_else(|| {
                    execution_runtime_error("parquet selected-page counts overflowed u64")
                })?;
                selected_rows.push(row_offset..row_end);
                RowSelector::select(row_count)
            } else {
                pages_skipped = pages_skipped.checked_add(1).ok_or_else(|| {
                    execution_runtime_error("parquet skipped-page counts overflowed u64")
                })?;
                RowSelector::skip(row_count)
            });
            row_offset = row_end;
        }
        selected_rows_by_row_group.insert(row_group_index, selected_rows);
    }

    let pages_touched = pages_selected;
    Ok(Some(ParquetPageSelectionPlan {
        selection: RowSelection::from(selectors),
        pages_selected,
        pages_skipped,
        pages_touched,
        selected_rows_by_row_group,
    }))
}

fn projected_page_data_shape(
    metadata: &ParquetMetaData,
    row_groups: &[usize],
    required_columns: &[String],
    target: &ScanTarget,
    selection: &ParquetPageSelectionPlan,
) -> Result<(u64, u64), QueryError> {
    let required = required_columns
        .iter()
        .map(|column| normalize_name(column))
        .collect::<BTreeSet<_>>();
    let column_indices = metadata
        .file_metadata()
        .schema_descr()
        .columns()
        .iter()
        .enumerate()
        .filter(|(_, column)| required.contains(&normalize_name(&column.path().string())))
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    let offset_indexes = metadata.offset_index();
    let mut ranges = Vec::new();

    for &row_group_index in row_groups {
        let row_group = metadata.row_group(row_group_index);
        let selected_rows = selection
            .selected_rows_by_row_group
            .get(&row_group_index)
            .map(Vec::as_slice)
            .unwrap_or_default();
        if selected_rows.is_empty() {
            continue;
        }
        let row_group_rows = usize::try_from(row_group.num_rows())
            .map_err(|_| execution_runtime_error("parquet row-group rows overflowed usize"))?;

        for &column_index in &column_indices {
            let column = row_group.column(column_index);
            let full_range = parquet_column_chunk_range(column, target.size_bytes)?;
            let Some(page_locations) = offset_indexes
                .and_then(|indexes| indexes.get(row_group_index))
                .and_then(|indexes| indexes.get(column_index))
                .map(|index| index.page_locations())
            else {
                ranges.push(full_range);
                continue;
            };
            let page_starts = page_locations
                .iter()
                .map(|location| location.first_row_index)
                .collect::<Vec<_>>();
            let Some(page_row_counts) = validated_page_row_counts(&page_starts, row_group_rows)
            else {
                ranges.push(full_range);
                continue;
            };
            let first_data_page_start = page_locations
                .first()
                .and_then(|location| u64::try_from(location.offset).ok())
                .filter(|offset| *offset >= full_range.start && *offset < full_range.end);
            let Some(first_data_page_start) = first_data_page_start else {
                ranges.push(full_range);
                continue;
            };

            let mut selected_column_ranges = Vec::new();
            for (page_index, (location, row_count)) in
                page_locations.iter().zip(page_row_counts).enumerate()
            {
                let page_start = usize::try_from(location.first_row_index).map_err(|_| {
                    execution_runtime_error("parquet page first-row index overflowed usize")
                })?;
                let page_end = page_start.checked_add(row_count).ok_or_else(|| {
                    execution_runtime_error("parquet projected page row range overflowed usize")
                })?;
                if !selected_rows
                    .iter()
                    .any(|selected| selected.start < page_end && page_start < selected.end)
                {
                    continue;
                }
                let page_start = u64::try_from(location.offset).map_err(|_| {
                    execution_runtime_error(format!(
                        "parquet projected page {page_index} has a negative byte offset"
                    ))
                })?;
                let page_length = u64::try_from(location.compressed_page_size).map_err(|_| {
                    execution_runtime_error(format!(
                        "parquet projected page {page_index} has a negative compressed size"
                    ))
                })?;
                let page_end = page_start.checked_add(page_length).ok_or_else(|| {
                    execution_runtime_error("parquet projected page byte range overflowed u64")
                })?;
                if page_length == 0 || page_start < full_range.start || page_end > full_range.end {
                    selected_column_ranges.clear();
                    selected_column_ranges.push(full_range.clone());
                    break;
                }
                selected_column_ranges.push(page_start..page_end);
            }

            if selected_column_ranges.is_empty() {
                ranges.push(full_range);
                continue;
            }
            if first_data_page_start > full_range.start {
                ranges.push(full_range.start..first_data_page_start);
            }
            ranges.extend(selected_column_ranges);
        }
    }

    let plan = plan_range_reads(
        ranges,
        target
            .object_etag
            .as_deref()
            .and_then(strong_object_etag)
            .is_some(),
        target.size_bytes,
    )?;
    let bytes = plan.iter().try_fold(0_u64, |total, read| {
        total
            .checked_add(range_len(&read.physical_range)?)
            .ok_or_else(|| execution_runtime_error("parquet projected page bytes overflowed u64"))
    })?;
    Ok((bytes, u64::try_from(plan.len()).unwrap_or(u64::MAX)))
}

fn parquet_column_chunk_range(
    column: &ColumnChunkMetaData,
    object_size: u64,
) -> Result<Range<u64>, QueryError> {
    let (start, length) = column.byte_range();
    let end = start
        .checked_add(length)
        .ok_or_else(|| execution_runtime_error("parquet column chunk byte range overflowed u64"))?;
    if start >= end || end > object_size {
        return Err(execution_runtime_error(
            "parquet column chunk byte range exceeded object bounds",
        ));
    }
    Ok(start..end)
}

fn validated_page_row_counts(page_starts: &[i64], row_group_rows: usize) -> Option<Vec<usize>> {
    if page_starts.is_empty() || page_starts.first().copied() != Some(0) {
        return None;
    }
    let starts = page_starts
        .iter()
        .map(|start| usize::try_from(*start).ok())
        .collect::<Option<Vec<_>>>()?;
    let mut row_counts = Vec::with_capacity(starts.len());
    for (index, start) in starts.iter().copied().enumerate() {
        let end = starts.get(index + 1).copied().unwrap_or(row_group_rows);
        let row_count = end.checked_sub(start)?;
        if row_count == 0 || end > row_group_rows {
            return None;
        }
        row_counts.push(row_count);
    }
    Some(row_counts)
}

fn page_index_error_can_fail_open(error: &ParquetError) -> bool {
    !matches!(error, ParquetError::External(_))
}

fn page_integer_index_matches(
    column_index: &ColumnIndexMetaData,
    page_index: usize,
    comparison: &ParquetIntegerComparison,
) -> bool {
    let bounds = match column_index {
        ColumnIndexMetaData::INT32(index) => index
            .min_values_iter()
            .zip(index.max_values_iter())
            .nth(page_index)
            .and_then(|(min, max)| Some((i64::from(*min?), i64::from(*max?)))),
        ColumnIndexMetaData::INT64(index) => index
            .min_values_iter()
            .zip(index.max_values_iter())
            .nth(page_index)
            .and_then(|(min, max)| Some((*min?, *max?))),
        _ => None,
    };
    let Some((min_i64, max_i64)) = bounds else {
        return true;
    };
    integer_min_max_matches(min_i64, max_i64, comparison)
}

pub fn decode_parquet_input_rows(
    target: &ScanTarget,
    bytes: Bytes,
    required_columns: &[String],
) -> Result<Vec<ParquetInputRow>, QueryError> {
    let reader = SerializedFileReader::new(bytes).map_err(|error| {
        execution_runtime_error(format!(
            "browser runtime could not open parquet file '{}': {error}",
            target.path
        ))
    })?;
    let row_iter = reader.get_row_iter(None).map_err(|error| {
        execution_runtime_error(format!(
            "browser runtime could not iterate parquet rows for file '{}': {error}",
            target.path
        ))
    })?;
    let mut rows = Vec::new();

    for row in row_iter {
        let row = row.map_err(|error| {
            execution_runtime_error(format!(
                "browser runtime could not decode a parquet row for file '{}': {error}",
                target.path
            ))
        })?;
        rows.push(parquet_row_to_input_row(target, &row, required_columns)?);
    }

    Ok(rows)
}

pub fn parquet_row_to_input_row(
    target: &ScanTarget,
    row: &parquet::record::Row,
    required_columns: &[String],
) -> Result<ParquetInputRow, QueryError> {
    if required_columns.is_empty() {
        return Ok(BTreeMap::new());
    }

    let required_columns = required_columns
        .iter()
        .map(|column| normalize_name(column))
        .collect::<BTreeSet<_>>();
    let mut values = BTreeMap::new();

    for (column_name, field) in row.get_column_iter() {
        let normalized_name = normalize_name(column_name);
        if !required_columns.contains(&normalized_name) {
            continue;
        }

        values.insert(
            normalized_name,
            parquet_field_to_scalar(&target.path, column_name, field)?,
        );
    }

    Ok(values)
}

fn projection_mask_for_required_columns(
    schema: &parquet::schema::types::SchemaDescriptor,
    target: &ScanTarget,
    required_columns: &[String],
) -> Result<(ProjectionMask, BTreeMap<String, String>), QueryError> {
    if required_columns.is_empty() {
        return Ok((ProjectionMask::none(schema.num_columns()), BTreeMap::new()));
    }
    let mut names = target
        .partition_values
        .keys()
        .cloned()
        .collect::<BTreeSet<_>>();
    names.extend(schema.columns().iter().map(|column| column.path().string()));
    // Resolve against both namespaces before a partition can hide a physical field.
    let mut projected = BTreeMap::new();
    for required in required_columns {
        if names.contains(required) {
            projected.insert(required.clone(), required.clone());
        } else {
            let fields = names.iter().map(String::as_str).enumerate();
            if let Some(index) = resolve_projected_field(required, fields)? {
                let name = names.iter().nth(index).expect("resolved field index");
                projected.insert(name.clone(), normalize_name(required));
            }
        }
    }
    let columns = projected
        .keys()
        .filter(|name| !target.partition_values.contains_key(*name));
    let mask = ProjectionMask::columns(schema, columns.map(String::as_str));
    Ok((mask, projected))
}

fn merge_partition_columns_into_batch(
    batch: RecordBatch,
    target: &ScanTarget,
    partition_column_types: &BTreeMap<String, PartitionColumnType>,
    projected_names: &BTreeMap<String, String>,
    preserve_parquet_names: bool,
) -> Result<RecordBatch, QueryError> {
    let mut fields = batch
        .schema()
        .fields()
        .iter()
        .map(|field| {
            if preserve_parquet_names {
                // DataFusion resolves these names before attaching the registered output schema.
                Arc::clone(field)
            } else {
                Arc::new(ArrowField::new(
                    projected_names
                        .get(field.name())
                        .cloned()
                        .unwrap_or_else(|| normalize_name(field.name())),
                    field.data_type().clone(),
                    field.is_nullable(),
                ))
            }
        })
        .collect::<Vec<_>>();
    let mut columns = batch.columns().to_vec();

    for (column, value) in &target.partition_values {
        let Some(output_name) = projected_names.get(column) else {
            continue;
        };

        let partition_type = partition_column_type_for_name(partition_column_types, column)
            .ok_or_else(|| missing_partition_column_type_error(column))?;
        columns.push(partition_value_to_array(
            column,
            value,
            partition_type,
            batch.num_rows(),
        )?);
        fields.push(Arc::new(ArrowField::new(
            output_name.clone(),
            columns
                .last()
                .expect("pushed partition array should exist")
                .data_type()
                .clone(),
            true,
        )));
    }

    let schema = Arc::new(ArrowSchema::new(fields));
    if columns.is_empty() {
        return Ok(batch);
    }

    RecordBatch::try_new(schema, columns).map_err(|error| {
        execution_runtime_error(format!(
            "browser runtime could not assemble a projected record batch for file '{}': {error}",
            target.path
        ))
    })
}

fn partition_value_to_array(
    column: &str,
    value: &Option<String>,
    partition_type: PartitionColumnType,
    row_count: usize,
) -> Result<ArrayRef, QueryError> {
    match partition_type {
        PartitionColumnType::String => Ok(Arc::new(StringArray::from(
            std::iter::repeat(value.as_deref())
                .take(row_count)
                .collect::<Vec<_>>(),
        ))),
        PartitionColumnType::Boolean => match value {
            Some(value) => parse_canonical_partition_bool(value)
                .map(|value| {
                    Arc::new(BooleanArray::from(
                        std::iter::repeat(Some(value))
                            .take(row_count)
                            .collect::<Vec<_>>(),
                    )) as ArrayRef
                })
                .ok_or_else(|| invalid_partition_value_error(column, value, partition_type)),
            None => Ok(Arc::new(BooleanArray::from(
                std::iter::repeat(None::<bool>)
                    .take(row_count)
                    .collect::<Vec<_>>(),
            ))),
        },
        PartitionColumnType::Int64 => match value {
            Some(value) => parse_canonical_partition_i64(value)
                .map(|value| {
                    Arc::new(Int64Array::from(
                        std::iter::repeat(Some(value))
                            .take(row_count)
                            .collect::<Vec<_>>(),
                    )) as ArrayRef
                })
                .ok_or_else(|| invalid_partition_value_error(column, value, partition_type)),
            None => Ok(Arc::new(Int64Array::from(
                std::iter::repeat(None::<i64>)
                    .take(row_count)
                    .collect::<Vec<_>>(),
            ))),
        },
        PartitionColumnType::Unsupported => Err(unsupported_partition_type_error(column)),
    }
}

fn record_batch_to_input_rows(
    target: &ScanTarget,
    batch: &RecordBatch,
) -> Result<Vec<ParquetInputRow>, QueryError> {
    let mut rows = (0..batch.num_rows())
        .map(|_| BTreeMap::new())
        .collect::<Vec<ParquetInputRow>>();

    for (field, column) in batch.schema().fields().iter().zip(batch.columns().iter()) {
        let normalized_name = normalize_name(field.name());
        for (row_index, row) in rows.iter_mut().enumerate() {
            row.insert(
                normalized_name.clone(),
                arrow_array_value_to_scalar(
                    &target.path,
                    field.name(),
                    column.as_ref(),
                    row_index,
                )?,
            );
        }
    }

    Ok(rows)
}

fn arrow_array_value_to_scalar(
    file_path: &str,
    column_name: &str,
    column: &dyn Array,
    row_index: usize,
) -> Result<ParquetScalarValue, QueryError> {
    if matches!(column.data_type(), ArrowDataType::Null) || column.is_null(row_index) {
        return Ok(ParquetScalarValue::Null);
    }

    match column.data_type() {
        ArrowDataType::Boolean => column
            .as_any()
            .downcast_ref::<BooleanArray>()
            .map(|column| ParquetScalarValue::Boolean(column.value(row_index)))
            .ok_or_else(|| unsupported_execution_array(file_path, column_name, column.data_type())),
        ArrowDataType::Int8 => column
            .as_any()
            .downcast_ref::<Int8Array>()
            .map(|column| ParquetScalarValue::Int64(i64::from(column.value(row_index))))
            .ok_or_else(|| unsupported_execution_array(file_path, column_name, column.data_type())),
        ArrowDataType::Int16 => column
            .as_any()
            .downcast_ref::<Int16Array>()
            .map(|column| ParquetScalarValue::Int64(i64::from(column.value(row_index))))
            .ok_or_else(|| unsupported_execution_array(file_path, column_name, column.data_type())),
        ArrowDataType::Int32 => column
            .as_any()
            .downcast_ref::<Int32Array>()
            .map(|column| ParquetScalarValue::Int64(i64::from(column.value(row_index))))
            .ok_or_else(|| unsupported_execution_array(file_path, column_name, column.data_type())),
        ArrowDataType::Int64 => column
            .as_any()
            .downcast_ref::<Int64Array>()
            .map(|column| ParquetScalarValue::Int64(column.value(row_index)))
            .ok_or_else(|| unsupported_execution_array(file_path, column_name, column.data_type())),
        ArrowDataType::UInt8 => column
            .as_any()
            .downcast_ref::<UInt8Array>()
            .map(|column| ParquetScalarValue::Int64(i64::from(column.value(row_index))))
            .ok_or_else(|| unsupported_execution_array(file_path, column_name, column.data_type())),
        ArrowDataType::UInt16 => column
            .as_any()
            .downcast_ref::<UInt16Array>()
            .map(|column| ParquetScalarValue::Int64(i64::from(column.value(row_index))))
            .ok_or_else(|| unsupported_execution_array(file_path, column_name, column.data_type())),
        ArrowDataType::UInt32 => column
            .as_any()
            .downcast_ref::<UInt32Array>()
            .map(|column| ParquetScalarValue::Int64(i64::from(column.value(row_index))))
            .ok_or_else(|| unsupported_execution_array(file_path, column_name, column.data_type())),
        ArrowDataType::UInt64 => column
            .as_any()
            .downcast_ref::<UInt64Array>()
            .and_then(|column| i64::try_from(column.value(row_index)).ok())
            .map(ParquetScalarValue::Int64)
            .ok_or_else(|| unsupported_execution_array(file_path, column_name, column.data_type())),
        ArrowDataType::Utf8 => column
            .as_any()
            .downcast_ref::<StringArray>()
            .map(|column| ParquetScalarValue::String(column.value(row_index).to_string()))
            .ok_or_else(|| unsupported_execution_array(file_path, column_name, column.data_type())),
        _ => Err(unsupported_execution_array(
            file_path,
            column_name,
            column.data_type(),
        )),
    }
}

pub fn parse_parquet_metadata(
    target: &ScanTarget,
    footer: &ParquetFooter,
) -> Result<ParquetFileMetadata, QueryError> {
    let metadata = decode_parquet_metadata(target, footer, "parquet metadata decode")?;
    parquet_file_metadata_from_decoded(target, footer, &metadata)
}

type FooterIntegerBounds = BTreeMap<String, (i64, i64)>;

/// Returns complete signed-integer bounds from an identity-validated footer.
pub fn parse_parquet_metadata_with_pruning_bounds(
    target: &ScanTarget,
    footer: &ParquetFooter,
) -> Result<(ParquetFileMetadata, FooterIntegerBounds), QueryError> {
    let metadata = decode_parquet_metadata(target, footer, "parquet metadata decode")?;
    let metadata = Arc::new(metadata);
    let summary = parquet_file_metadata_from_decoded(target, footer, &metadata)?;
    if footer.object_etag().and_then(strong_object_etag).is_none() {
        return Ok((summary, BTreeMap::new()));
    }
    let Ok(arrow) = ArrowReaderMetadata::try_new(Arc::clone(&metadata), ArrowReaderOptions::new())
    else {
        return Ok((summary, BTreeMap::new()));
    };
    let bounds = summary
        .fields
        .iter()
        .filter_map(|field| {
            let (index, width) = signed_integer_stats_column(&metadata, &field.name)?;
            if signed_arrow_width(arrow.schema(), &field.name) != Some(width) {
                return None;
            }
            let bounds = metadata
                .row_groups()
                .iter()
                .map(|group| ordered_integer_stats(group, index, width))
                .try_fold((i64::MAX, i64::MIN), |(min, max), bounds| {
                    let (group_min, group_max) = bounds?;
                    Some((min.min(group_min), max.max(group_max)))
                })?;
            (bounds.0 <= bounds.1).then(|| (field.name.clone(), bounds))
        })
        .collect();
    Ok((summary, bounds))
}

fn decode_parquet_metadata(
    target: &ScanTarget,
    footer: &ParquetFooter,
    context: &str,
) -> Result<ParquetMetaData, QueryError> {
    ParquetMetaDataReader::decode_metadata(footer.footer_bytes()).map_err(|error| {
        parquet_protocol_error(format!(
            "{context} for file '{}' failed: {error}",
            target.path
        ))
    })
}

fn parquet_file_metadata_from_decoded(
    target: &ScanTarget,
    footer: &ParquetFooter,
    metadata: &ParquetMetaData,
) -> Result<ParquetFileMetadata, QueryError> {
    let file_metadata = metadata.file_metadata();
    let row_count = u64::try_from(file_metadata.num_rows()).map_err(|_| {
        parquet_protocol_error(format!(
            "parquet metadata for file '{}' reported a negative row count",
            target.path
        ))
    })?;
    let row_group_count = u64::try_from(metadata.num_row_groups()).map_err(|_| {
        parquet_protocol_error(format!(
            "parquet metadata for file '{}' reported too many row groups to fit in u64",
            target.path
        ))
    })?;
    let fields = file_metadata
        .schema_descr()
        .columns()
        .iter()
        .map(|column| parquet_field_from_descriptor(column.as_ref()))
        .collect::<Vec<_>>();
    let compression_codecs = parquet_compression_codecs(&metadata);
    let field_stats = parquet_field_stats_from_metadata(&metadata);

    Ok(ParquetFileMetadata {
        object_size_bytes: footer.object_size_bytes(),
        footer_length_bytes: footer.footer_length_bytes(),
        row_group_count,
        row_count,
        compression_codecs,
        fields,
        field_stats,
    })
}

pub fn inspect_parquet_footer(
    target: &ScanTarget,
    footer: &ParquetFooter,
) -> Result<ParquetInspectionSummary, QueryError> {
    let metadata = decode_parquet_metadata(target, footer, "parquet inspection metadata decode")?;
    parquet_inspection_from_metadata(target, footer, &metadata)
}

fn parquet_inspection_from_metadata(
    target: &ScanTarget,
    footer: &ParquetFooter,
    metadata: &ParquetMetaData,
) -> Result<ParquetInspectionSummary, QueryError> {
    let file_metadata = metadata.file_metadata();
    let row_count = non_negative_i64_to_u64(file_metadata.num_rows(), || {
        format!(
            "parquet inspection for file '{}' reported a negative row count",
            target.path
        )
    })?;
    let row_group_count = usize_to_u64(metadata.num_row_groups(), "row group count", &target.path)?;
    let column_count = usize_to_u64(
        file_metadata.schema_descr().columns().len(),
        "column count",
        &target.path,
    )?;
    let row_groups = parquet_inspection_row_groups(target, metadata)?;
    let compressed_size_bytes = row_groups.iter().try_fold(0_u64, |total, row_group| {
        total
            .checked_add(row_group.compressed_size_bytes)
            .ok_or_else(|| {
                parquet_protocol_error(format!(
                    "parquet inspection for file '{}' overflowed compressed byte totals",
                    target.path
                ))
            })
    })?;
    let uncompressed_size_bytes = row_groups.iter().try_fold(0_u64, |total, row_group| {
        total
            .checked_add(row_group.uncompressed_size_bytes)
            .ok_or_else(|| {
                parquet_protocol_error(format!(
                    "parquet inspection for file '{}' overflowed uncompressed byte totals",
                    target.path
                ))
            })
    })?;
    let metadata_memory_size_bytes =
        usize_to_u64(metadata.memory_size(), "metadata memory size", &target.path)?;

    Ok(ParquetInspectionSummary {
        path: target.path.clone(),
        object_size_bytes: footer.object_size_bytes(),
        footer_length_bytes: footer.footer_length_bytes(),
        metadata_memory_size_bytes,
        created_by: file_metadata.created_by().map(str::to_string),
        file_version: file_metadata.version(),
        row_group_count,
        row_count,
        column_count,
        compression: compression_summary(compressed_size_bytes, uncompressed_size_bytes),
        columns: parquet_inspection_columns(target, metadata)?,
        row_groups,
    })
}

fn parquet_inspection_row_groups(
    target: &ScanTarget,
    metadata: &ParquetMetaData,
) -> Result<Vec<ParquetInspectionRowGroup>, QueryError> {
    metadata
        .row_groups()
        .iter()
        .enumerate()
        .map(|(index, row_group)| {
            let row_count = non_negative_i64_to_u64(row_group.num_rows(), || {
                format!(
                    "parquet inspection for file '{}' row group {} reported a negative row count",
                    target.path, index
                )
            })?;
            let uncompressed_size_bytes = non_negative_i64_to_u64(row_group.total_byte_size(), || {
                format!(
                    "parquet inspection for file '{}' row group {} reported a negative uncompressed byte size",
                    target.path, index
                )
            })?;
            let compressed_size_bytes = non_negative_i64_to_u64(row_group.compressed_size(), || {
                format!(
                    "parquet inspection for file '{}' row group {} reported a negative compressed byte size",
                    target.path, index
                )
            })?;
            let index = usize_to_u64(index, "row group index", &target.path)?;
            let columns = row_group
                .columns()
                .iter()
                .map(|column| parquet_inspection_column_chunk(target, column))
                .collect::<Result<Vec<_>, _>>()?;

            Ok(ParquetInspectionRowGroup {
                index,
                row_count,
                compressed_size_bytes,
                uncompressed_size_bytes,
                columns,
            })
        })
        .collect()
}

fn parquet_inspection_columns(
    target: &ScanTarget,
    metadata: &ParquetMetaData,
) -> Result<Vec<ParquetInspectionColumn>, QueryError> {
    metadata
        .file_metadata()
        .schema_descr()
        .columns()
        .iter()
        .enumerate()
        .map(|(column_index, descriptor)| {
            let field = parquet_field_from_descriptor(descriptor.as_ref());
            let mut compressed_size_bytes = 0_u64;
            let mut uncompressed_size_bytes = 0_u64;
            let mut null_count = Some(0_u64);
            let mut encodings = BTreeSet::new();
            let mut compressions = BTreeSet::new();
            let mut has_statistics = false;
            let mut has_column_index = false;
            let mut has_offset_index = false;
            let mut has_bloom_filter = false;

            for row_group in metadata.row_groups() {
                let chunk = row_group.column(column_index);
                let chunk_summary = parquet_inspection_column_chunk(target, chunk)?;
                compressed_size_bytes = compressed_size_bytes
                    .checked_add(chunk_summary.compressed_size_bytes)
                    .ok_or_else(|| {
                        parquet_protocol_error(format!(
                            "parquet inspection for file '{}' column '{}' overflowed compressed byte totals",
                            target.path, field.name
                        ))
                    })?;
                uncompressed_size_bytes = uncompressed_size_bytes
                    .checked_add(chunk_summary.uncompressed_size_bytes)
                    .ok_or_else(|| {
                        parquet_protocol_error(format!(
                            "parquet inspection for file '{}' column '{}' overflowed uncompressed byte totals",
                            target.path, field.name
                        ))
                    })?;
                null_count = match (null_count, chunk_summary.null_count) {
                    (Some(total), Some(count)) => Some(total.checked_add(count).ok_or_else(|| {
                        parquet_protocol_error(format!(
                            "parquet inspection for file '{}' column '{}' overflowed null counts",
                            target.path, field.name
                        ))
                    })?),
                    _ => None,
                };
                encodings.extend(chunk_summary.encodings);
                compressions.insert(chunk_summary.compression);
                has_statistics |= chunk_summary.has_statistics;
                has_column_index |= chunk_summary.has_column_index;
                has_offset_index |= chunk_summary.has_offset_index;
                has_bloom_filter |= chunk_summary.has_bloom_filter;
            }

            Ok(ParquetInspectionColumn {
                name: field.name,
                physical_type: format!("{:?}", field.physical_type),
                logical_type: field.logical_type.map(|value| format!("{value:?}")),
                converted_type: field.converted_type.map(|value| format!("{value:?}")),
                repetition: format!("{:?}", field.repetition),
                nullable: field.nullable,
                compressed_size_bytes,
                uncompressed_size_bytes,
                null_count,
                encodings: encodings.into_iter().collect(),
                compressions: compressions.into_iter().collect(),
                has_statistics,
                has_column_index,
                has_offset_index,
                has_bloom_filter,
            })
        })
        .collect()
}

fn parquet_inspection_column_chunk(
    target: &ScanTarget,
    column: &parquet::file::metadata::ColumnChunkMetaData,
) -> Result<ParquetInspectionColumnChunk, QueryError> {
    let column_name = column.column_path().string();
    let compressed_size_bytes = non_negative_i64_to_u64(column.compressed_size(), || {
        format!(
            "parquet inspection for file '{}' column '{}' reported a negative compressed byte size",
            target.path, column_name
        )
    })?;
    let uncompressed_size_bytes = non_negative_i64_to_u64(column.uncompressed_size(), || {
        format!(
            "parquet inspection for file '{}' column '{}' reported a negative uncompressed byte size",
            target.path, column_name
        )
    })?;
    let has_statistics = column.statistics().is_some();
    let null_count = column.statistics().and_then(|stats| stats.null_count_opt());

    Ok(ParquetInspectionColumnChunk {
        column_name,
        compression: format!("{:?}", column.compression()),
        encodings: column
            .encodings()
            .map(|encoding| format!("{encoding:?}"))
            .collect(),
        compressed_size_bytes,
        uncompressed_size_bytes,
        null_count,
        has_statistics,
        has_column_index: column.column_index_offset().is_some()
            || column.column_index_length().is_some(),
        has_offset_index: column.offset_index_offset().is_some()
            || column.offset_index_length().is_some(),
        has_bloom_filter: column.bloom_filter_offset().is_some()
            || column.bloom_filter_length().is_some(),
    })
}

fn parquet_compression_codecs(metadata: &ParquetMetaData) -> Vec<String> {
    metadata
        .row_groups()
        .iter()
        .flat_map(|row_group| row_group.columns())
        .map(|column| parquet_compression_codec_name(column.compression()))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

fn parquet_compression_codec_name(compression: RawParquetCompression) -> String {
    format!("{compression:?}")
        .split('(')
        .next()
        .unwrap_or("UNKNOWN")
        .to_string()
}

fn compression_summary(
    compressed_size_bytes: u64,
    uncompressed_size_bytes: u64,
) -> ParquetCompressionSummary {
    let ratio_basis_points = if uncompressed_size_bytes == 0 {
        0
    } else {
        ((u128::from(compressed_size_bytes) * 10_000) / u128::from(uncompressed_size_bytes))
            .min(u128::from(u64::MAX)) as u64
    };

    ParquetCompressionSummary {
        compressed_size_bytes,
        uncompressed_size_bytes,
        ratio_basis_points,
    }
}

fn non_negative_i64_to_u64(
    value: i64,
    context: impl FnOnce() -> String,
) -> Result<u64, QueryError> {
    u64::try_from(value).map_err(|_| parquet_protocol_error(context()))
}

fn usize_to_u64(value: usize, label: &str, path: &str) -> Result<u64, QueryError> {
    u64::try_from(value).map_err(|_| {
        parquet_protocol_error(format!(
            "parquet inspection for file '{path}' reported a {label} too large to fit in u64"
        ))
    })
}

async fn read_footer_payload(
    reader: &HttpRangeReader,
    source: &ObjectSource,
    request_timeout: Option<Duration>,
    trailer: HttpRangeReadResult,
    object_size_bytes: u64,
    footer_length_bytes: u32,
) -> Result<ParquetFooter, QueryError> {
    let footer_length_bytes_u64 = u64::from(footer_length_bytes);
    if footer_length_bytes_u64 > MAX_PARQUET_FOOTER_SIZE_BYTES {
        return Err(parquet_protocol_error(format!(
            "parquet footer bootstrap for '{}' declared a footer length of {} bytes, which exceeds the browser runtime cap of {} bytes",
            trailer.metadata.url,
            footer_length_bytes,
            MAX_PARQUET_FOOTER_SIZE_BYTES,
        )));
    }
    let footer_offset = object_size_bytes
        .checked_sub(PARQUET_TRAILER_SIZE_BYTES)
        .and_then(|offset| offset.checked_sub(footer_length_bytes_u64))
        .ok_or_else(|| {
            parquet_protocol_error(format!(
                "parquet footer bootstrap for '{}' declared a footer length of {} bytes, which exceeds the object size of {} bytes",
                trailer.metadata.url, footer_length_bytes, object_size_bytes,
            ))
        })?;
    let footer = reader
        .read_range_with_timeout(
            &source.url,
            HttpByteRange::Bounded {
                offset: footer_offset,
                length: footer_length_bytes_u64,
            },
            request_timeout,
        )
        .await?;
    validate_parquet_footer_read_consistency(&trailer, &footer, object_size_bytes)?;

    Ok(ParquetFooter {
        object_size_bytes,
        object_etag: trailer.metadata.etag.clone(),
        footer_length_bytes,
        footer_bytes: footer.bytes,
    })
}

async fn read_parquet_cached_footer_for_target(
    reader: &HttpRangeReader,
    target: &ScanTarget,
    request_timeout: Option<Duration>,
    cache: Option<&ParquetMetadataCache>,
    metrics: Option<&mut ParquetRangeReadMetrics>,
) -> Result<ParquetFooter, QueryError> {
    let mut metrics = metrics;
    if let Some(cache) = cache {
        match cache_key_for_target_identity(target) {
            Some(key) => {
                if let Some(cached) = cache.get(&key)? {
                    validate_cached_metadata_identity(reader, target, request_timeout).await?;
                    record_footer_cache_hit(Some(cache), metrics.as_deref_mut(), 2)?;
                    return Ok(cached.footer);
                }
                record_footer_cache_miss(Some(cache), metrics.as_deref_mut())?;
            }
            None => {
                record_footer_cache_miss(Some(cache), metrics.as_deref_mut())?;
                record_footer_cache_degraded_identity_read(Some(cache), metrics.as_deref_mut())?;
            }
        }
    }

    let footer = read_parquet_footer_for_target(reader, target, request_timeout).await?;
    if let Some(cache) = cache {
        if let Some(key) = cache_key_for_target_footer(target, &footer) {
            cache.insert(
                key,
                ParquetCachedMetadata {
                    footer: footer.clone(),
                    metadata: None,
                },
            )?;
        }
    }

    Ok(footer)
}

async fn read_parquet_cached_metadata_for_target(
    reader: &HttpRangeReader,
    target: &ScanTarget,
    request_timeout: Option<Duration>,
    cache: Option<&ParquetMetadataCache>,
    metrics: Option<&mut ParquetRangeReadMetrics>,
) -> Result<ParquetCachedMetadata, QueryError> {
    let mut metrics = metrics;
    if let Some(cache) = cache {
        match cache_key_for_target_identity(target) {
            Some(key) => {
                if let Some(cached) = cache.get(&key)? {
                    validate_cached_metadata_identity(reader, target, request_timeout).await?;
                    let cached = match cached.metadata {
                        Some(_) => cached,
                        None => {
                            let metadata = Arc::new(decode_parquet_metadata(
                                target,
                                &cached.footer,
                                "parquet metadata decode",
                            )?);
                            let cached = ParquetCachedMetadata {
                                footer: cached.footer,
                                metadata: Some(metadata),
                            };
                            cache.insert(key, cached.clone())?;
                            cached
                        }
                    };
                    record_footer_cache_hit(Some(cache), metrics.as_deref_mut(), 2)?;
                    return Ok(cached);
                }
                record_footer_cache_miss(Some(cache), metrics.as_deref_mut())?;
            }
            None => {
                record_footer_cache_miss(Some(cache), metrics.as_deref_mut())?;
                record_footer_cache_degraded_identity_read(Some(cache), metrics.as_deref_mut())?;
            }
        }
    }

    let footer = read_parquet_footer_for_target(reader, target, request_timeout).await?;
    let metadata = Arc::new(decode_parquet_metadata(
        target,
        &footer,
        "parquet metadata decode",
    )?);
    let cached = ParquetCachedMetadata {
        footer,
        metadata: Some(metadata),
    };

    if let Some(cache) = cache {
        if let Some(key) = cache_key_for_target_footer(target, &cached.footer) {
            cache.insert(key, cached.clone())?;
        }
    }

    Ok(cached)
}

fn parse_parquet_footer_trailer(
    trailer: &HttpRangeReadResult,
    known_object_size_bytes: Option<u64>,
    scan_path: &str,
) -> Result<(u64, u32), QueryError> {
    let object_size_bytes = match known_object_size_bytes {
        Some(known_size_bytes) => {
            if let Some(observed_size_bytes) = trailer.metadata.size_bytes {
                if observed_size_bytes != known_size_bytes {
                    return Err(parquet_protocol_error(format!(
                        "parquet footer bootstrap for file '{}' observed object size {} bytes on the trailer read, but the descriptor declared {} bytes",
                        scan_path, observed_size_bytes, known_size_bytes,
                    )));
                }
            }
            known_size_bytes
        }
        None => trailer.metadata.size_bytes.ok_or_else(|| {
            parquet_protocol_error(format!(
                "parquet footer bootstrap for '{}' did not return object size metadata",
                trailer.metadata.url,
            ))
        })?,
    };

    if object_size_bytes < PARQUET_TRAILER_SIZE_BYTES {
        return Err(parquet_protocol_error(format!(
            "parquet footer bootstrap for '{}' requires at least {} bytes, but the object size was {} bytes",
            trailer.metadata.url, PARQUET_TRAILER_SIZE_BYTES, object_size_bytes,
        )));
    }

    if trailer.bytes.len() != PARQUET_TRAILER_SIZE_BYTES as usize {
        return Err(parquet_protocol_error(format!(
            "parquet footer bootstrap for '{}' expected {} trailer bytes, but received {} bytes",
            trailer.metadata.url,
            PARQUET_TRAILER_SIZE_BYTES,
            trailer.bytes.len(),
        )));
    }

    if &trailer.bytes[4..8] != PARQUET_MAGIC {
        return Err(parquet_protocol_error(format!(
            "parquet footer bootstrap for '{}' did not find trailing PAR1 magic",
            trailer.metadata.url,
        )));
    }

    let footer_length_bytes = u32::from_le_bytes(
        trailer.bytes[..4]
            .try_into()
            .expect("footer trailer length"),
    );
    if footer_length_bytes == 0 {
        return Err(parquet_protocol_error(format!(
            "parquet footer bootstrap for '{}' requires a non-zero footer length",
            trailer.metadata.url,
        )));
    }

    let max_footer_length = object_size_bytes
        .checked_sub(PARQUET_TRAILER_SIZE_BYTES)
        .expect("objects smaller than the parquet trailer should already be rejected");
    if u64::from(footer_length_bytes) > max_footer_length {
        return Err(parquet_protocol_error(format!(
            "parquet footer bootstrap for '{}' declared a footer length of {} bytes, which exceeds the available {} bytes before the trailer",
            trailer.metadata.url, footer_length_bytes, max_footer_length,
        )));
    }

    Ok((object_size_bytes, footer_length_bytes))
}

fn validate_parquet_footer_read_consistency(
    trailer: &HttpRangeReadResult,
    footer: &HttpRangeReadResult,
    expected_object_size_bytes: u64,
) -> Result<(), QueryError> {
    if let Some(footer_object_size_bytes) = footer.metadata.size_bytes {
        if footer_object_size_bytes != expected_object_size_bytes {
            return Err(parquet_protocol_error(format!(
                "parquet footer bootstrap for '{}' observed object size {} bytes on the trailer read but {} bytes on the footer read",
                trailer.metadata.url, expected_object_size_bytes, footer_object_size_bytes,
            )));
        }
    }

    match (&trailer.metadata.etag, &footer.metadata.etag) {
        (Some(trailer_etag), Some(footer_etag)) if trailer_etag != footer_etag => {
            Err(parquet_protocol_error(format!(
                "parquet footer bootstrap for '{}' observed entity tag {} on the trailer read but {} on the footer read",
                trailer.metadata.url, trailer_etag, footer_etag,
            )))
        }
        (Some(_), None) | (None, Some(_)) => Err(parquet_protocol_error(format!(
            "parquet footer bootstrap for '{}' observed entity-tag metadata on only one of the two footer bootstrap reads",
            trailer.metadata.url,
        ))),
        _ => Ok(()),
    }
}

fn partition_column_type_for_name(
    partition_column_types: &BTreeMap<String, PartitionColumnType>,
    column: &str,
) -> Option<PartitionColumnType> {
    let normalized_column = normalize_name(column);
    partition_column_types
        .iter()
        .find_map(|(name, partition_type)| {
            (normalize_name(name) == normalized_column).then_some(*partition_type)
        })
}

fn missing_partition_column_type_error(column: &str) -> QueryError {
    QueryError::new(
        QueryErrorCode::FallbackRequired,
        format!(
            "browser execution requires explicit partition type metadata for column '{}'",
            column
        ),
        runtime_target(),
    )
    .with_fallback_reason(FallbackReason::NativeRequired)
}

fn unsupported_partition_type_error(column: &str) -> QueryError {
    QueryError::new(
        QueryErrorCode::FallbackRequired,
        format!(
            "browser execution requires native fallback for unsupported partition column '{}'",
            column
        ),
        runtime_target(),
    )
    .with_fallback_reason(FallbackReason::NativeRequired)
}

fn invalid_partition_value_error(
    column: &str,
    value: &str,
    partition_type: PartitionColumnType,
) -> QueryError {
    QueryError::new(
        QueryErrorCode::FallbackRequired,
        format!(
            "browser execution could not coerce partition value '{}' for column '{}' as {:?}",
            value, column, partition_type
        ),
        runtime_target(),
    )
    .with_fallback_reason(FallbackReason::NativeRequired)
}

fn parse_canonical_partition_bool(value: &str) -> Option<bool> {
    match value {
        "true" => Some(true),
        "false" => Some(false),
        _ => None,
    }
}

fn parse_canonical_partition_i64(value: &str) -> Option<i64> {
    let parsed = value.parse::<i64>().ok()?;
    (parsed.to_string() == value).then_some(parsed)
}

fn parquet_field_to_scalar(
    file_path: &str,
    column_name: &str,
    field: &ParquetField,
) -> Result<ParquetScalarValue, QueryError> {
    match field {
        ParquetField::Null => Ok(ParquetScalarValue::Null),
        ParquetField::Bool(value) => Ok(ParquetScalarValue::Boolean(*value)),
        ParquetField::Byte(value) => Ok(ParquetScalarValue::Int64(i64::from(*value))),
        ParquetField::Short(value) => Ok(ParquetScalarValue::Int64(i64::from(*value))),
        ParquetField::Int(value) => Ok(ParquetScalarValue::Int64(i64::from(*value))),
        ParquetField::Long(value) => Ok(ParquetScalarValue::Int64(*value)),
        ParquetField::UByte(value) => Ok(ParquetScalarValue::Int64(i64::from(*value))),
        ParquetField::UShort(value) => Ok(ParquetScalarValue::Int64(i64::from(*value))),
        ParquetField::UInt(value) => Ok(ParquetScalarValue::Int64(i64::from(*value))),
        ParquetField::ULong(value) => i64::try_from(*value)
            .map(ParquetScalarValue::Int64)
            .map_err(|_| unsupported_execution_scalar(file_path, column_name, field)),
        ParquetField::Str(value) => Ok(ParquetScalarValue::String(value.clone())),
        _ => Err(unsupported_execution_scalar(file_path, column_name, field)),
    }
}

fn unsupported_execution_scalar(
    file_path: &str,
    column_name: &str,
    field: &ParquetField,
) -> QueryError {
    QueryError::new(
        QueryErrorCode::FallbackRequired,
        format!(
            "browser runtime cannot execute parquet field '{}' in file '{}' with value kind '{field:?}'",
            column_name, file_path
        ),
        runtime_target(),
    )
    .with_fallback_reason(FallbackReason::NativeRequired)
}

fn unsupported_execution_array(
    file_path: &str,
    column_name: &str,
    data_type: &ArrowDataType,
) -> QueryError {
    QueryError::new(
        QueryErrorCode::FallbackRequired,
        format!(
            "browser runtime cannot execute arrow field '{}' in file '{}' with data type '{data_type:?}'",
            column_name, file_path
        ),
        runtime_target(),
    )
    .with_fallback_reason(FallbackReason::NativeRequired)
}

fn parquet_field_stats_from_metadata(
    metadata: &parquet::file::metadata::ParquetMetaData,
) -> BTreeMap<String, ParquetFieldStats> {
    metadata
        .file_metadata()
        .schema_descr()
        .columns()
        .iter()
        .enumerate()
        .filter_map(|(column_index, column)| {
            let field_stats =
                parquet_integer_field_stats(column.as_ref(), metadata.row_groups(), column_index)?;
            Some((column.path().string(), field_stats))
        })
        .collect()
}

fn parquet_integer_field_stats(
    column: &parquet::schema::types::ColumnDescriptor,
    row_groups: &[parquet::file::metadata::RowGroupMetaData],
    column_index: usize,
) -> Option<ParquetFieldStats> {
    if !matches!(
        column.physical_type(),
        RawParquetPhysicalType::INT32 | RawParquetPhysicalType::INT64
    ) {
        return None;
    }
    if column.converted_type() == RawParquetConvertedType::DECIMAL
        || matches!(
            column.logical_type_ref(),
            Some(RawParquetLogicalType::Decimal { .. })
        )
    {
        return None;
    }

    let mut min_i64 = None;
    let mut max_i64 = None;
    let mut min_complete = true;
    let mut max_complete = true;
    let mut null_count = Some(0_u64);
    let mut saw_statistics = false;

    for row_group in row_groups {
        let stats = row_group.column(column_index).statistics()?;
        saw_statistics = true;
        let (row_group_min, row_group_max) = parquet_integer_min_max(stats)?;

        match row_group_min {
            Some(value) => {
                min_i64 = Some(min_i64.map_or(value, |current: i64| current.min(value)));
            }
            None => {
                min_complete = false;
            }
        }

        match row_group_max {
            Some(value) => {
                max_i64 = Some(max_i64.map_or(value, |current: i64| current.max(value)));
            }
            None => {
                max_complete = false;
            }
        }

        null_count = match (null_count, stats.null_count_opt()) {
            (Some(total), Some(count)) => total.checked_add(count),
            _ => None,
        };
    }

    if !saw_statistics {
        return None;
    }

    let field_stats = ParquetFieldStats {
        min_i64: min_complete.then_some(min_i64).flatten(),
        max_i64: max_complete.then_some(max_i64).flatten(),
        null_count,
    };

    (field_stats.min_i64.is_some()
        || field_stats.max_i64.is_some()
        || field_stats.null_count.is_some())
    .then_some(field_stats)
}

fn parquet_integer_min_max(stats: &ParquetStatistics) -> Option<(Option<i64>, Option<i64>)> {
    match stats {
        ParquetStatistics::Int32(stats) => Some((
            stats.min_opt().copied().map(i64::from),
            stats.max_opt().copied().map(i64::from),
        )),
        ParquetStatistics::Int64(stats) => {
            Some((stats.min_opt().copied(), stats.max_opt().copied()))
        }
        _ => None,
    }
}

fn parquet_column_index_for_name(metadata: &ParquetMetaData, column_name: &str) -> Option<usize> {
    let normalized_column = normalize_name(column_name);
    metadata
        .file_metadata()
        .schema_descr()
        .columns()
        .iter()
        .position(|column| normalize_name(&column.path().string()) == normalized_column)
}

/// Resolves a projected field by exact name, falling back to a unique ASCII case-insensitive match.
pub fn resolve_projected_field<'a>(
    name: &str,
    fields: impl Iterator<Item = (usize, &'a str)>,
) -> Result<Option<usize>, QueryError> {
    let mut case_match = None;
    let mut ambiguous = false;
    for (index, field) in fields {
        if field == name {
            return Ok(Some(index));
        }
        if field.eq_ignore_ascii_case(name) && case_match.replace(index).is_some() {
            ambiguous = true;
        }
    }
    if ambiguous {
        return Err(execution_runtime_error(format!(
            "AxonParquetScanExec decoded batch has multiple columns matching projected schema column '{name}' after name normalization"
        )));
    }
    Ok(case_match)
}

fn decimal_scan_schema(
    inferred: &ArrowSchema,
    expected: &ArrowSchema,
    parquet_schema: &parquet::schema::types::SchemaDescriptor,
    required_columns: &[String],
    projection: &ProjectionMask,
    path: &str,
) -> Result<Option<Arc<ArrowSchema>>, QueryError> {
    let mut projected_decimal = false;
    for (index, column) in parquet_schema.columns().iter().enumerate() {
        if column.converted_type() != RawParquetConvertedType::DECIMAL
            && !matches!(
                column.logical_type_ref(),
                Some(RawParquetLogicalType::Decimal { .. })
            )
        {
            continue;
        }
        if column.physical_type() == RawParquetPhysicalType::BYTE_ARRAY {
            return Err(QueryError::new(
                QueryErrorCode::UnsupportedFeature,
                format!(
                    "Parquet file '{path}' has unsupported BYTE_ARRAY DECIMAL field '{}'",
                    column.path().string()
                ),
                runtime_target(),
            ));
        }
        projected_decimal |= projection.leaf_included(index);
    }
    if !projected_decimal
        && !expected
            .fields()
            .iter()
            .any(|field| field.data_type().is_decimal())
    {
        return Ok(None);
    }
    let projected_roots = (0..parquet_schema.num_columns())
        .filter(|&leaf| projection.leaf_included(leaf))
        .map(|leaf| parquet_schema.get_column_root_idx(leaf))
        .collect::<BTreeSet<_>>();
    let mut fields = None;
    for required in required_columns {
        let Ok(expected) = expected.field_with_name(required) else {
            continue;
        };
        let data_type = expected.data_type();
        let projected_fields = projected_roots
            .iter()
            .map(|&index| (index, inferred.field(index).name().as_str()));
        let Some(index) = resolve_projected_field(required, projected_fields)? else {
            continue;
        };
        let field = &inferred.fields()[index];
        let mut columns = parquet_schema
            .columns()
            .iter()
            .enumerate()
            .filter(|(leaf, column)| {
                projection.leaf_included(*leaf)
                    && parquet_schema.get_column_root_idx(*leaf) == index
                    && matches!(column.path().parts(), [name] if name == field.name())
            })
            .map(|(_, column)| column);
        let column = columns.next();
        let ArrowDataType::Decimal128(precision, scale) = data_type else {
            if let Some(column) = column.filter(|column| {
                !data_type.is_decimal()
                    && (column.converted_type() == RawParquetConvertedType::DECIMAL
                        || matches!(
                            column.logical_type_ref(),
                            Some(RawParquetLogicalType::Decimal { .. })
                        ))
            }) {
                return Err(execution_runtime_error(format!(
                    "Parquet file '{path}' field '{}' declares DECIMAL({},{}) but the scan expects {data_type}",
                    field.name(),
                    column.type_precision(),
                    column.type_scale(),
                )));
            }
            continue;
        };
        // On a degraded identity read, the scan footer may differ from the bootstrap footer.
        let mismatch = || {
            execution_runtime_error(format!(
                "Parquet file '{path}' field '{}' has a declaration that does not match expected DECIMAL({precision},{scale})",
                field.name()
            ))
        };
        let Some(column) = column else {
            return Err(mismatch());
        };
        if columns.next().is_some()
            || !matches!(
                column.physical_type(),
                RawParquetPhysicalType::INT32
                    | RawParquetPhysicalType::INT64
                    | RawParquetPhysicalType::FIXED_LEN_BYTE_ARRAY
            )
            || (column.physical_type() == RawParquetPhysicalType::FIXED_LEN_BYTE_ARRAY
                && !(1..=16).contains(&column.type_length()))
            || column.type_precision() != i32::from(*precision)
            || column.type_scale() != i32::from(*scale)
            || !match (column.logical_type_ref(), column.converted_type()) {
                (Some(RawParquetLogicalType::Decimal(decimal)), _) => {
                    decimal.precision == i32::from(*precision) && decimal.scale == i32::from(*scale)
                }
                (None, RawParquetConvertedType::DECIMAL) => true,
                _ => false,
            }
        {
            return Err(mismatch());
        }
        if data_type == field.data_type() {
            continue;
        }
        let fields =
            fields.get_or_insert_with(|| inferred.fields().iter().cloned().collect::<Vec<_>>());
        fields[index] = Arc::new(field.as_ref().clone().with_data_type(data_type.clone()));
    }
    Ok(fields.map(|fields| {
        Arc::new(ArrowSchema::new_with_metadata(
            fields,
            inferred.metadata().clone(),
        ))
    }))
}

fn validate_decimal_batch(batch: &RecordBatch, path: &str) -> Result<(), QueryError> {
    for (field, values) in batch.schema_ref().fields().iter().zip(batch.columns()) {
        if let ArrowDataType::Decimal128(precision, scale) = field.data_type() {
            // Parquet's Arrow decoder checks the type parameters when attaching them, not the values.
            values.as_primitive::<Decimal128Type>().validate_decimal_precision(*precision)
                .map_err(|error| execution_runtime_error(format!(
                    "Parquet file '{path}' field '{}' has a value outside DECIMAL({precision},{scale}): {error}",
                    field.name()
                )))?;
        }
    }
    Ok(())
}

fn signed_arrow_width(schema: &ArrowSchema, name: &str) -> Option<i8> {
    let mut fields = schema
        .fields()
        .iter()
        .filter(|field| field.name().eq_ignore_ascii_case(name));
    let field = fields.next()?;
    if fields.next().is_some() {
        return None;
    }
    match field.data_type() {
        ArrowDataType::Int8 => Some(8),
        ArrowDataType::Int16 => Some(16),
        ArrowDataType::Int32 => Some(32),
        ArrowDataType::Int64 => Some(64),
        _ => None,
    }
}

fn signed_integer_stats_column(metadata: &ParquetMetaData, name: &str) -> Option<(usize, i8)> {
    use RawParquetConvertedType as Converted;
    use RawParquetPhysicalType as Physical;

    let file = metadata.file_metadata();
    let mut columns = file
        .schema_descr()
        .columns()
        .iter()
        .enumerate()
        .filter(|(_, column)| {
            column
                .path()
                .parts()
                .first()
                .is_some_and(|part| part.eq_ignore_ascii_case(name))
                || column.path().string().eq_ignore_ascii_case(name)
        });
    let (index, column) = columns.next()?;
    if columns.next().is_some()
        || column.path().parts().len() != 1
        || column.max_rep_level() != 0
        || !matches!(
            file.column_order(index),
            ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::SIGNED) | ColumnOrder::UNDEFINED
        )
    {
        return None;
    }
    let width = match (column.physical_type(), column.converted_type()) {
        (Physical::INT32, Converted::INT_8) => 8,
        (Physical::INT32, Converted::INT_16) => 16,
        (Physical::INT32, Converted::INT_32) => 32,
        (Physical::INT64, Converted::INT_64) => 64,
        (Physical::INT32 | Physical::INT64, Converted::NONE) => match column.logical_type_ref() {
            Some(RawParquetLogicalType::Integer(integer))
                if integer.is_signed
                    && column.physical_type() == Physical::INT32
                    && matches!(integer.bit_width, 8 | 16 | 32) =>
            {
                integer.bit_width
            }
            None if column.physical_type() == Physical::INT32 => 32,
            _ => 64,
        },
        _ => return None,
    };
    if column.logical_type_ref().is_some()
        && !matches!(column.logical_type_ref(),
            Some(RawParquetLogicalType::Integer(integer)) if integer.is_signed && integer.bit_width == width)
    {
        return None;
    }
    Some((index, width))
}

fn ordered_integer_stats(
    row_group: &parquet::file::metadata::RowGroupMetaData,
    column_index: usize,
    width: i8,
) -> Option<(i64, i64)> {
    let column = row_group.column(column_index);
    if column.file_path().is_some() {
        return None;
    }
    let rows = u64::try_from(row_group.num_rows()).ok()?;
    let stats = column.statistics()?;
    if !stats.min_is_exact()
        || !stats.max_is_exact()
        || stats.null_count_opt().is_some_and(|nulls| nulls >= rows)
    {
        return None;
    }
    let (Some(min), Some(max)) = parquet_integer_min_max(stats)? else {
        return None;
    };
    let max_value = i64::MAX >> (64 - width);
    (min <= max && min >= !max_value && max <= max_value).then_some((min, max))
}

fn integer_min_max_matches(
    min_i64: i64,
    max_i64: i64,
    comparison: &ParquetIntegerComparison,
) -> bool {
    match comparison {
        ParquetIntegerComparison::Eq(value) => min_i64 <= *value && max_i64 >= *value,
        ParquetIntegerComparison::Gt(value) => max_i64 > *value,
        ParquetIntegerComparison::Gte(value) => max_i64 >= *value,
        ParquetIntegerComparison::Lt(value) => min_i64 < *value,
        ParquetIntegerComparison::Lte(value) => min_i64 <= *value,
    }
}

fn parquet_field_from_descriptor(
    column: &parquet::schema::types::ColumnDescriptor,
) -> ParquetColumnField {
    let repetition = column.self_type().get_basic_info().repetition();
    let converted_type = parquet_converted_type(column.converted_type());
    let logical_type = column.logical_type_ref().map(parquet_logical_type);
    let type_length = matches!(
        column.physical_type(),
        RawParquetPhysicalType::FIXED_LEN_BYTE_ARRAY
    )
    .then(|| column.type_length());
    let has_decimal_annotation = column.converted_type() == RawParquetConvertedType::DECIMAL
        || matches!(
            column.logical_type_ref(),
            Some(RawParquetLogicalType::Decimal { .. })
        );
    let precision = has_decimal_annotation.then(|| column.type_precision());
    let scale = has_decimal_annotation.then(|| column.type_scale());

    ParquetColumnField {
        name: column.path().string(),
        physical_type: parquet_physical_type(column.physical_type()),
        logical_type,
        converted_type,
        repetition: parquet_repetition(repetition),
        nullable: column.self_type().is_optional(),
        max_definition_level: column.max_def_level(),
        max_repetition_level: column.max_rep_level(),
        type_length,
        precision,
        scale,
    }
}

fn parquet_physical_type(physical_type: RawParquetPhysicalType) -> ParquetPhysicalType {
    match physical_type {
        RawParquetPhysicalType::BOOLEAN => ParquetPhysicalType::Boolean,
        RawParquetPhysicalType::INT32 => ParquetPhysicalType::Int32,
        RawParquetPhysicalType::INT64 => ParquetPhysicalType::Int64,
        RawParquetPhysicalType::INT96 => ParquetPhysicalType::Int96,
        RawParquetPhysicalType::FLOAT => ParquetPhysicalType::Float,
        RawParquetPhysicalType::DOUBLE => ParquetPhysicalType::Double,
        RawParquetPhysicalType::BYTE_ARRAY => ParquetPhysicalType::ByteArray,
        RawParquetPhysicalType::FIXED_LEN_BYTE_ARRAY => ParquetPhysicalType::FixedLenByteArray,
    }
}

fn parquet_repetition(repetition: RawParquetRepetition) -> ParquetRepetition {
    match repetition {
        RawParquetRepetition::REQUIRED => ParquetRepetition::Required,
        RawParquetRepetition::OPTIONAL => ParquetRepetition::Optional,
        RawParquetRepetition::REPEATED => ParquetRepetition::Repeated,
    }
}

fn parquet_converted_type(converted_type: RawParquetConvertedType) -> Option<ParquetConvertedType> {
    Some(match converted_type {
        RawParquetConvertedType::NONE => return None,
        RawParquetConvertedType::UTF8 => ParquetConvertedType::Utf8,
        RawParquetConvertedType::MAP => ParquetConvertedType::Map,
        RawParquetConvertedType::MAP_KEY_VALUE => ParquetConvertedType::MapKeyValue,
        RawParquetConvertedType::LIST => ParquetConvertedType::List,
        RawParquetConvertedType::ENUM => ParquetConvertedType::Enum,
        RawParquetConvertedType::DECIMAL => ParquetConvertedType::Decimal,
        RawParquetConvertedType::DATE => ParquetConvertedType::Date,
        RawParquetConvertedType::TIME_MILLIS => ParquetConvertedType::TimeMillis,
        RawParquetConvertedType::TIME_MICROS => ParquetConvertedType::TimeMicros,
        RawParquetConvertedType::TIMESTAMP_MILLIS => ParquetConvertedType::TimestampMillis,
        RawParquetConvertedType::TIMESTAMP_MICROS => ParquetConvertedType::TimestampMicros,
        RawParquetConvertedType::UINT_8 => ParquetConvertedType::UInt8,
        RawParquetConvertedType::UINT_16 => ParquetConvertedType::UInt16,
        RawParquetConvertedType::UINT_32 => ParquetConvertedType::UInt32,
        RawParquetConvertedType::UINT_64 => ParquetConvertedType::UInt64,
        RawParquetConvertedType::INT_8 => ParquetConvertedType::Int8,
        RawParquetConvertedType::INT_16 => ParquetConvertedType::Int16,
        RawParquetConvertedType::INT_32 => ParquetConvertedType::Int32,
        RawParquetConvertedType::INT_64 => ParquetConvertedType::Int64,
        RawParquetConvertedType::JSON => ParquetConvertedType::Json,
        RawParquetConvertedType::BSON => ParquetConvertedType::Bson,
        RawParquetConvertedType::INTERVAL => ParquetConvertedType::Interval,
    })
}

fn parquet_logical_type(logical_type: &RawParquetLogicalType) -> ParquetLogicalType {
    match logical_type {
        RawParquetLogicalType::String => ParquetLogicalType::String,
        RawParquetLogicalType::Map => ParquetLogicalType::Map,
        RawParquetLogicalType::List => ParquetLogicalType::List,
        RawParquetLogicalType::Enum => ParquetLogicalType::Enum,
        RawParquetLogicalType::Decimal(value) => ParquetLogicalType::Decimal {
            scale: value.scale,
            precision: value.precision,
        },
        RawParquetLogicalType::Date => ParquetLogicalType::Date,
        RawParquetLogicalType::Time(value) => ParquetLogicalType::Time {
            is_adjusted_to_utc: value.is_adjusted_to_u_t_c,
            unit: parquet_time_unit(&value.unit),
        },
        RawParquetLogicalType::Timestamp(value) => ParquetLogicalType::Timestamp {
            is_adjusted_to_utc: value.is_adjusted_to_u_t_c,
            unit: parquet_time_unit(&value.unit),
        },
        RawParquetLogicalType::Integer(value) => ParquetLogicalType::Integer {
            bit_width: value.bit_width,
            is_signed: value.is_signed,
        },
        RawParquetLogicalType::Unknown => ParquetLogicalType::Unknown,
        RawParquetLogicalType::Json => ParquetLogicalType::Json,
        RawParquetLogicalType::Bson => ParquetLogicalType::Bson,
        RawParquetLogicalType::Uuid => ParquetLogicalType::Uuid,
        RawParquetLogicalType::Float16 => ParquetLogicalType::Float16,
        RawParquetLogicalType::Variant(value) => ParquetLogicalType::Variant {
            specification_version: value.specification_version,
        },
        RawParquetLogicalType::Geometry(value) => ParquetLogicalType::Geometry {
            crs: value.crs.clone(),
        },
        RawParquetLogicalType::Geography(value) => ParquetLogicalType::Geography {
            crs: value.crs.clone(),
            algorithm: value
                .algorithm
                .as_ref()
                .map(parquet_edge_interpolation_algorithm),
        },
        RawParquetLogicalType::_Unknown { field_id } => ParquetLogicalType::Unrecognized {
            field_id: *field_id,
        },
    }
}

fn parquet_time_unit(unit: &RawParquetTimeUnit) -> ParquetTimeUnit {
    match unit {
        RawParquetTimeUnit::MILLIS => ParquetTimeUnit::Millis,
        RawParquetTimeUnit::MICROS => ParquetTimeUnit::Micros,
        RawParquetTimeUnit::NANOS => ParquetTimeUnit::Nanos,
    }
}

fn parquet_edge_interpolation_algorithm(
    algorithm: &RawParquetEdgeInterpolationAlgorithm,
) -> ParquetEdgeInterpolationAlgorithm {
    match algorithm {
        RawParquetEdgeInterpolationAlgorithm::SPHERICAL => {
            ParquetEdgeInterpolationAlgorithm::Spherical
        }
        RawParquetEdgeInterpolationAlgorithm::VINCENTY => {
            ParquetEdgeInterpolationAlgorithm::Vincenty
        }
        RawParquetEdgeInterpolationAlgorithm::THOMAS => ParquetEdgeInterpolationAlgorithm::Thomas,
        RawParquetEdgeInterpolationAlgorithm::ANDOYER => ParquetEdgeInterpolationAlgorithm::Andoyer,
        RawParquetEdgeInterpolationAlgorithm::KARNEY => ParquetEdgeInterpolationAlgorithm::Karney,
        RawParquetEdgeInterpolationAlgorithm::_Unknown(code) => {
            ParquetEdgeInterpolationAlgorithm::Unknown(*code)
        }
    }
}

fn normalize_name(name: &str) -> String {
    name.to_ascii_lowercase()
}

fn strong_object_etag(etag: &str) -> Option<String> {
    let etag = etag.trim();
    if etag.len() <= 2 || etag.starts_with("W/") || etag.starts_with("w/") {
        return None;
    }
    if !(etag.starts_with('"') && etag.ends_with('"')) {
        return None;
    }
    Some(etag.to_string())
}

fn parquet_protocol_error(message: impl Into<String>) -> QueryError {
    QueryError::new(
        QueryErrorCode::ObjectStoreProtocol,
        message,
        runtime_target(),
    )
}

fn execution_runtime_error(message: impl Into<String>) -> QueryError {
    QueryError::new(QueryErrorCode::ExecutionFailed, message, runtime_target())
}

#[cfg(test)]
mod tests {
    #[test]
    fn decimal_scan_refuses_decimal_drift_for_selected_int64_field() {
        use super::{decimal_scan_schema, ArrowDataType, ArrowField, ArrowSchema, ProjectionMask};
        use parquet::{
            arrow::parquet_to_arrow_schema,
            schema::{parser::parse_message_type, types::SchemaDescriptor},
        };
        use query_contract::QueryErrorCode;
        use std::sync::Arc;

        let parquet = SchemaDescriptor::new(Arc::new(
            parse_message_type(
                "message schema { OPTIONAL INT32 Amount (DECIMAL(9,2)); REQUIRED INT64 id; }",
            )
            .unwrap(),
        ));
        let inferred = parquet_to_arrow_schema(&parquet, None).unwrap();
        for name in ["Amount", "amount"] {
            let expected = ArrowSchema::new(vec![
                ArrowField::new(name, ArrowDataType::Int64, true),
                ArrowField::new("id", ArrowDataType::Int64, false),
                ArrowField::new("missing", ArrowDataType::Int64, true),
            ]);
            let error = decimal_scan_schema(
                &inferred,
                &expected,
                &parquet,
                &[name.to_string()],
                &ProjectionMask::leaves(&parquet, [0]),
                "part.parquet",
            )
            .unwrap_err();
            assert_eq!(error.code, QueryErrorCode::ExecutionFailed);
            assert_eq!(
                error.message,
                "Parquet file 'part.parquet' field 'Amount' declares DECIMAL(9,2) but the scan expects Int64"
            );
            assert!(decimal_scan_schema(
                &inferred,
                &expected,
                &parquet,
                &["id".to_string(), "missing".to_string()],
                &ProjectionMask::leaves(&parquet, [1]),
                "part.parquet",
            )
            .unwrap()
            .is_none());
        }
    }

    #[test]
    fn decimal_scan_override_requires_matching_parquet_annotation_and_name() {
        use super::{decimal_scan_schema, ArrowDataType, ArrowField, ArrowSchema, ProjectionMask};
        use parquet::schema::{parser::parse_message_type, types::SchemaDescriptor};
        use query_contract::QueryErrorCode;
        use std::sync::Arc;

        let parquet = SchemaDescriptor::new(Arc::new(
            parse_message_type(
                "message schema { OPTIONAL INT32 Amount (DECIMAL(9,2)); REQUIRED INT32 id; }",
            )
            .unwrap(),
        ));
        let inferred = ArrowSchema::new(vec![
            ArrowField::new("Amount", ArrowDataType::Decimal32(9, 3), true),
            ArrowField::new("id", ArrowDataType::Int32, false),
        ]);
        let expected = |name, precision, scale| {
            ArrowSchema::new(vec![ArrowField::new(
                name,
                ArrowDataType::Decimal128(precision, scale),
                true,
            )])
        };
        for (name, precision, scale) in [
            ("Amount", 8, 2),
            ("amount", 8, 2),
            ("amount", 9, 3),
            ("id", 9, 2),
        ] {
            let error = decimal_scan_schema(
                &inferred,
                &expected(name, precision, scale),
                &parquet,
                &[name.to_string()],
                &ProjectionMask::all(),
                "part.parquet",
            )
            .unwrap_err();
            assert_eq!(error.code, QueryErrorCode::ExecutionFailed);
            assert!(error.message.contains("does not match expected DECIMAL"));
        }
        assert!(decimal_scan_schema(
            &inferred,
            &expected("missing", 9, 2),
            &parquet,
            &["missing".to_string()],
            &ProjectionMask::all(),
            "part.parquet"
        )
        .unwrap()
        .is_none());
        let result = decimal_scan_schema(
            &inferred,
            &expected("amount", 9, 2),
            &parquet,
            &["amount".to_string()],
            &ProjectionMask::all(),
            "part.parquet",
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            result.field(0).data_type(),
            &ArrowDataType::Decimal128(9, 2)
        );
        assert_eq!(result.field(0).name(), "Amount");
        assert!(result.field(0).is_nullable());
        assert_eq!(result.field(1), inferred.field(1));

        let byte_array = SchemaDescriptor::new(Arc::new(
            parse_message_type("message schema { OPTIONAL BYTE_ARRAY Amount (DECIMAL(9,2)); }")
                .unwrap(),
        ));
        let error = decimal_scan_schema(
            &inferred,
            &inferred,
            &byte_array,
            &[],
            &ProjectionMask::all(),
            "part.parquet",
        )
        .unwrap_err();
        assert_eq!(error.code, QueryErrorCode::UnsupportedFeature);
        assert!(error.message.contains("BYTE_ARRAY DECIMAL"));
    }

    #[test]
    fn decimal_scan_resolves_only_projected_leaves_and_prefers_exact_names() {
        use super::{decimal_scan_schema, ArrowDataType, ArrowField, ArrowSchema, ProjectionMask};
        use parquet::{
            arrow::parquet_to_arrow_schema,
            schema::{parser::parse_message_type, types::SchemaDescriptor},
        };

        let parquet = SchemaDescriptor::new(Arc::new(
            parse_message_type(
                "message schema {
                    OPTIONAL INT64 Amount (DECIMAL(10,2));
                    OPTIONAL INT64 amount (DECIMAL(9,2));
                    OPTIONAL INT64 AMOUNT (DECIMAL(10,2));
                }",
            )
            .unwrap(),
        ));
        let inferred = parquet_to_arrow_schema(&parquet, None).unwrap();
        let expected = ArrowSchema::new(vec![ArrowField::new(
            "amount",
            ArrowDataType::Decimal128(9, 2),
            true,
        )]);
        let required = ["amount".to_string()];
        let scan = |projection| {
            decimal_scan_schema(
                &inferred,
                &expected,
                &parquet,
                &required,
                &projection,
                "part.parquet",
            )
        };
        assert!(scan(ProjectionMask::all()).unwrap().is_none());
        let error = scan(ProjectionMask::leaves(&parquet, [0])).unwrap_err();
        assert!(error.message.contains("field 'Amount'"));
        assert!(error.message.contains("expected DECIMAL(9,2)"));
        let error = scan(ProjectionMask::leaves(&parquet, [0, 2])).unwrap_err();
        assert!(error.message.contains("multiple columns matching"));
        assert!(scan(ProjectionMask::none(3)).unwrap().is_none());
    }

    use super::{
        merge_parquet_range_read_metrics, page_index_policies, validated_page_row_counts,
        AdaptiveDecodeSample, AdaptivePageIndexDecisionInput, AdaptivePageIndexState,
        AdaptiveRangeSample, HttpRangeAsyncFileReader, ObjectSource, ParquetObjectIdentity,
        ParquetRangeCache, ParquetRangeQueryContext, ParquetRangeReadKey, ParquetRangeReadMetrics,
        ParquetRangeReadPhase, ParquetReadaheadPolicy, ScanTarget, SharedScanTargetMetricsHandle,
    };
    use crate::{ScanTargetMetricsHandle, ScanTargetMetricsSnapshot};
    use parquet::arrow::arrow_reader::ArrowReaderOptions;
    use parquet::arrow::async_reader::AsyncFileReader;
    use parquet::file::metadata::PageIndexPolicy;
    use query_contract::{PageIndexDecisionReason, PageIndexMode, PageIndexPlan};
    use std::collections::BTreeMap;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::ops::Range;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::thread::{self, JoinHandle};
    use wasm_http_object_store::HttpRangeReader;

    #[test]
    fn row_group_pruning_keeps_uncertain_integer_statistics() {
        use super::{
            plan_parquet_row_groups, ColumnOrder, ParquetIntegerComparison, ParquetMetaData,
            ParquetRowGroupPruningPredicate, ParquetStatistics, SortOrder,
        };
        use parquet::file::metadata::{ColumnChunkMetaData, FileMetaData, RowGroupMetaData};
        use parquet::schema::{parser::parse_message_type, types::SchemaDescriptor};

        let schema = Arc::new(SchemaDescriptor::new(Arc::new(
            parse_message_type("message fixture { OPTIONAL INT64 id; }").unwrap(),
        )));
        let stats =
            |min, max, nulls| Some(ParquetStatistics::int64(min, max, None, Some(nulls), false));
        let groups = [
            None,
            stats(Some(1), None, 0),
            stats(None, Some(7), 0),
            stats(Some(7), Some(1), 0),
            stats(None, None, 3),
            stats(Some(1), Some(7), 3),
            stats(Some(1), Some(7), 1),
            stats(Some(7), Some(10), 1),
        ]
        .into_iter()
        .map(|stats| {
            let column = ColumnChunkMetaData::builder(schema.column(0));
            let column = match stats {
                Some(stats) => column.set_statistics(stats),
                None => column,
            };
            RowGroupMetaData::builder(Arc::clone(&schema))
                .set_num_rows(3)
                .add_column_metadata(column.build().unwrap())
                .build()
                .unwrap()
        })
        .collect::<Vec<_>>();

        let predicate = ParquetRowGroupPruningPredicate {
            column: "id".into(),
            comparison: ParquetIntegerComparison::Gte(10),
            page_index_supported: false,
        };
        for order in [
            ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::SIGNED),
            ColumnOrder::UNKNOWN,
        ] {
            let metadata = ParquetMetaData::new(
                FileMetaData::new(2, 24, None, None, Arc::clone(&schema), Some(vec![order])),
                groups.clone(),
            );
            let plan = plan_parquet_row_groups(&metadata, Some(&predicate)).unwrap();
            let expected = if order == ColumnOrder::UNKNOWN {
                vec![0, 1, 2, 3, 4, 5, 6, 7]
            } else {
                vec![0, 1, 2, 3, 4, 5, 7]
            };
            assert_eq!(plan.row_groups, expected);
        }
    }

    #[test]
    fn signed_integer_statistics_require_an_unambiguous_flat_compatible_field() {
        use super::{signed_integer_stats_column, ParquetMetaData};
        use parquet::file::metadata::FileMetaData;
        use parquet::schema::{parser::parse_message_type, types::SchemaDescriptor};

        for (declaration, accepted) in [
            ("REQUIRED INT32 id;", true),
            ("OPTIONAL INT64 id (INT_64);", true),
            ("REQUIRED INT32 id (UINT_32);", false),
            ("REQUIRED INT32 id (DATE);", false),
            ("REQUIRED INT64 id (TIMESTAMP_MILLIS);", false),
            ("OPTIONAL BINARY id (UTF8);", false),
            ("OPTIONAL GROUP id { REQUIRED INT64 nested; }", false),
            ("REPEATED INT64 id;", false),
            ("REQUIRED INT64 id; REQUIRED INT64 ID;", false),
        ] {
            let schema = Arc::new(SchemaDescriptor::new(Arc::new(
                parse_message_type(&format!("message fixture {{ {declaration} }}")).unwrap(),
            )));
            let metadata =
                ParquetMetaData::new(FileMetaData::new(2, 0, None, None, schema, None), vec![]);
            assert_eq!(
                signed_integer_stats_column(&metadata, "id").is_some(),
                accepted,
                "{declaration}"
            );
        }
    }

    fn eligible_adaptive_input() -> AdaptivePageIndexDecisionInput {
        AdaptivePageIndexDecisionInput {
            requested_mode: PageIndexMode::Adaptive,
            predicate_supported: true,
            indexes_valid: true,
            identity_safe: true,
            memory_pressure: false,
            full_data_bytes: 8 * 1024 * 1024,
            predicate_data_bytes: 512 * 1024,
            full_data_requests: 16,
            predicate_data_requests: 2,
            index_bytes: 32 * 1024,
            index_requests: 1,
            pages_selected: 4,
            pages_skipped: 60,
            pages_touched: 4,
        }
    }

    fn warm_adaptive_state() -> AdaptivePageIndexState {
        let state = AdaptivePageIndexState::new(4, Some(5_000));
        for _ in 0..5 {
            state
                .record_range_sample(AdaptiveRangeSample {
                    bytes: 1024 * 1024,
                    effective_rtt_us: 20_000,
                    queue_delay_us: 1_000,
                    transfer_duration_us: 80_000,
                    uncached: true,
                })
                .expect("range samples should be accepted");
        }
        for _ in 0..3 {
            state
                .record_decode_sample(AdaptiveDecodeSample {
                    decoded_bytes: 4 * 1024 * 1024,
                    duration_us: 20_000,
                })
                .expect("decode samples should be accepted");
        }
        state
    }

    #[test]
    fn adaptive_page_index_state_uses_frozen_ewma_and_cold_start_gate() {
        let state = AdaptivePageIndexState::new(4, Some(5_000));
        state
            .record_range_sample(AdaptiveRangeSample {
                bytes: 1_000_000,
                effective_rtt_us: 1,
                queue_delay_us: 0,
                transfer_duration_us: 1,
                uncached: false,
            })
            .expect("cache-hit observations should be ignored");
        state
            .record_range_sample(AdaptiveRangeSample {
                bytes: 1_000_000,
                effective_rtt_us: 10_000,
                queue_delay_us: 2_000,
                transfer_duration_us: 100_000,
                uncached: true,
            })
            .expect("first range sample should be accepted");
        state
            .record_range_sample(AdaptiveRangeSample {
                bytes: 1_000_000,
                effective_rtt_us: 30_000,
                queue_delay_us: 6_000,
                transfer_duration_us: 50_000,
                uncached: true,
            })
            .expect("second range sample should be accepted");

        let snapshot = state.snapshot().expect("adaptive state should snapshot");
        assert_eq!(snapshot.range_sample_count, 2);
        assert_eq!(snapshot.effective_rtt_us, Some(15_000));
        assert_eq!(snapshot.queue_delay_us, Some(3_000));
        assert_eq!(snapshot.throughput_bytes_per_second, Some(12_500_000));

        let decision = state
            .decide(eligible_adaptive_input())
            .expect("cold-start decision should succeed");
        assert_eq!(decision.chosen_plan, PageIndexPlan::Skip);
        assert_eq!(
            decision.decision_reason,
            PageIndexDecisionReason::InsufficientRangeSamples
        );
        assert_eq!(decision.index_bytes, 0);
        assert_eq!(decision.index_requests, 0);
    }

    #[test]
    fn adaptive_page_index_state_requires_three_decode_samples_after_range_warmup() {
        let state = AdaptivePageIndexState::new(4, Some(5_000));
        for _ in 0..5 {
            state
                .record_range_sample(AdaptiveRangeSample {
                    bytes: 1_000_000,
                    effective_rtt_us: 20_000,
                    queue_delay_us: 0,
                    transfer_duration_us: 80_000,
                    uncached: true,
                })
                .expect("range sample should be accepted");
        }

        let decision = state
            .decide(eligible_adaptive_input())
            .expect("decode cold-start decision should succeed");
        assert_eq!(decision.chosen_plan, PageIndexPlan::Skip);
        assert_eq!(
            decision.decision_reason,
            PageIndexDecisionReason::InsufficientDecodeSamples
        );
    }

    #[test]
    fn adaptive_page_index_state_chooses_selective_plan_and_rejects_small_scans() {
        let state = warm_adaptive_state();
        let predicate = state
            .decide(eligible_adaptive_input())
            .expect("eligible adaptive decision should succeed");
        assert_eq!(predicate.chosen_plan, PageIndexPlan::Predicate);
        assert_eq!(
            predicate.decision_reason,
            PageIndexDecisionReason::PredictedPredicateFaster
        );
        assert!(predicate.predicted_predicate_time_us < predicate.predicted_skip_time_us);

        let mut too_small = eligible_adaptive_input();
        too_small.full_data_bytes = too_small
            .predicate_data_bytes
            .saturating_add(too_small.index_bytes);
        let skip = state
            .decide(too_small)
            .expect("small-scan adaptive decision should succeed");
        assert_eq!(skip.chosen_plan, PageIndexPlan::Skip);
        assert_eq!(skip.decision_reason, PageIndexDecisionReason::ScanTooSmall);
        assert_eq!(skip.index_bytes, 0);
    }

    #[test]
    fn adaptive_realized_plan_charges_spent_indexes_when_fragmentation_loses() {
        let state = warm_adaptive_state();
        let initial = state
            .decide(eligible_adaptive_input())
            .expect("initial adaptive decision should succeed");
        assert_eq!(initial.chosen_plan, PageIndexPlan::Predicate);

        let mut fragmented = eligible_adaptive_input();
        fragmented.predicate_data_bytes = fragmented.full_data_bytes;
        fragmented.predicate_data_requests = fragmented.full_data_requests.saturating_mul(4);
        fragmented.pages_selected = 64;
        fragmented.pages_skipped = 0;
        fragmented.pages_touched = 64;
        let realized = state
            .decide_realized(fragmented)
            .expect("realized adaptive decision should succeed");
        assert_eq!(realized.chosen_plan, PageIndexPlan::Skip);
        assert_eq!(
            realized.decision_reason,
            PageIndexDecisionReason::RealizedPlanLost
        );
        assert_eq!(realized.index_bytes, 32 * 1024);
        assert_eq!(realized.index_requests, 1);
    }

    #[test]
    fn page_row_counts_reject_inconsistent_offset_indexes() {
        assert_eq!(
            validated_page_row_counts(&[0, 1_024, 2_048], 3_072),
            Some(vec![1_024, 1_024, 1_024])
        );
        for invalid in [
            vec![],
            vec![-1, 1_024],
            vec![1, 1_024],
            vec![0, 0],
            vec![0, 2_048, 1_024],
            vec![0, 4_096],
        ] {
            assert_eq!(
                validated_page_row_counts(&invalid, 3_072),
                None,
                "offset-index starts {invalid:?} should fail open"
            );
        }
    }

    #[test]
    fn metadata_cache_bounds_estimated_bytes_and_evicts_least_recently_used_entries() {
        use super::{
            ParquetCachedMetadata, ParquetFooter, ParquetMetadataCache, ParquetMetadataCacheKey,
            MAX_METADATA_CACHE_BYTES, MAX_METADATA_CACHE_ENTRIES,
        };
        let cache = ParquetMetadataCache::default();
        let key = |i: usize| {
            ParquetMetadataCacheKey::new(
                format!("resource-{i}"),
                ParquetObjectIdentity::new("\"v1\"", 42),
            )
        };
        let entry = |size: usize| ParquetCachedMetadata {
            footer: ParquetFooter {
                object_size_bytes: 42,
                object_etag: Some("\"v1\"".into()),
                footer_length_bytes: size as u32,
                footer_bytes: vec![0; size].into(),
            },
            metadata: None,
        };
        for index in 0..MAX_METADATA_CACHE_ENTRIES {
            cache.insert(key(index), entry(1)).unwrap();
        }
        assert!(cache.get(&key(0)).unwrap().is_some());
        cache
            .insert(key(MAX_METADATA_CACHE_ENTRIES), entry(1))
            .unwrap();
        assert!(cache.get(&key(0)).unwrap().is_some());
        assert!(cache.get(&key(1)).unwrap().is_none());

        let large = entry(MAX_METADATA_CACHE_BYTES / 2);
        cache.insert(key(0), large.clone()).unwrap();
        cache.insert(key(1), large).unwrap();
        assert!(cache.get(&key(0)).unwrap().is_none());
        assert!(cache.get(&key(1)).unwrap().is_some());
        cache
            .insert(key(2), entry(MAX_METADATA_CACHE_BYTES))
            .unwrap();
        assert!(cache.get(&key(2)).unwrap().is_none());
        assert!(cache.get(&key(1)).unwrap().is_some());
    }

    #[test]
    fn metadata_page_index_policies_preserve_independent_reader_options() {
        assert_eq!(
            page_index_policies(None),
            (PageIndexPolicy::Skip, PageIndexPolicy::Skip)
        );

        let column_only = ArrowReaderOptions::new()
            .with_column_index_policy(PageIndexPolicy::Optional)
            .with_offset_index_policy(PageIndexPolicy::Skip);
        assert_eq!(
            page_index_policies(Some(&column_only)),
            (PageIndexPolicy::Optional, PageIndexPolicy::Skip)
        );

        let offset_required = ArrowReaderOptions::new()
            .with_column_index_policy(PageIndexPolicy::Skip)
            .with_offset_index_policy(PageIndexPolicy::Required);
        assert_eq!(
            page_index_policies(Some(&offset_required)),
            (PageIndexPolicy::Skip, PageIndexPolicy::Required)
        );
    }

    #[test]
    fn range_read_metrics_store_compact_keys_without_signed_url_material() {
        let mut metrics = ParquetRangeReadMetrics::default();

        metrics.record(
            ParquetRangeReadPhase::BootstrapFooter,
            ParquetRangeReadKey::new("part-000.parquet", 96, 8),
        );
        metrics.record(
            ParquetRangeReadPhase::ScanFooter,
            ParquetRangeReadKey::new("part-000.parquet", 96, 8),
        );

        assert_eq!(metrics.bootstrap_footer_range_reads, 1);
        assert_eq!(metrics.scan_footer_range_reads, 1);
        assert_eq!(metrics.duplicate_range_reads, 1);
        assert_eq!(metrics.exact_range_read_keys.len(), 1);
        assert!(metrics
            .exact_range_read_keys
            .iter()
            .all(|key| !key.resource.contains("X-Goog-Signature")));
    }

    #[test]
    fn range_read_metric_merge_counts_cross_snapshot_duplicates_once() {
        let mut left = ParquetRangeReadMetrics::default();
        left.record(
            ParquetRangeReadPhase::BootstrapFooter,
            ParquetRangeReadKey::new("part-000.parquet", 96, 8),
        );
        let mut right = ParquetRangeReadMetrics::default();
        right.record(
            ParquetRangeReadPhase::ScanFooter,
            ParquetRangeReadKey::new("part-000.parquet", 96, 8),
        );

        let merged = merge_parquet_range_read_metrics(&left, &right);

        assert_eq!(merged.bootstrap_footer_range_reads, 1);
        assert_eq!(merged.scan_footer_range_reads, 1);
        assert_eq!(merged.duplicate_range_reads, 1);
        assert_eq!(merged.exact_range_read_keys.len(), 1);
    }

    #[test]
    fn range_read_metrics_distinguish_identity_present_and_missing_reads() {
        let mut metrics = ParquetRangeReadMetrics::default();

        metrics.record(
            ParquetRangeReadPhase::ScanData,
            ParquetRangeReadKey::new_with_identity(
                "part-000.parquet",
                Some(ParquetObjectIdentity::new("\"etag-v1\"", 128)),
                32,
                16,
            ),
        );
        metrics.record(
            ParquetRangeReadPhase::ScanData,
            ParquetRangeReadKey::new_with_identity("part-001.parquet", None, 48, 16),
        );

        assert_eq!(metrics.identity_present_range_reads, 1);
        assert_eq!(metrics.identity_missing_range_reads, 1);
        assert!(metrics.exact_range_read_keys.iter().all(|key| {
            !key.resource.contains("X-Goog-Signature")
                && key.object_identity.as_ref().map_or(true, |identity| {
                    !identity.object_etag.contains("X-Goog-Signature")
                })
        }));
    }

    #[test]
    fn range_read_metrics_count_duplicates_across_identity_dimensions() {
        let mut metrics = ParquetRangeReadMetrics::default();

        metrics.record(
            ParquetRangeReadPhase::BootstrapFooter,
            ParquetRangeReadKey::new("part-000.parquet", 96, 8),
        );
        metrics.record(
            ParquetRangeReadPhase::ScanFooter,
            ParquetRangeReadKey::new_with_identity(
                "part-000.parquet",
                Some(ParquetObjectIdentity::new("\"etag-v1\"", 128)),
                96,
                8,
            ),
        );

        assert_eq!(metrics.bootstrap_footer_range_reads, 1);
        assert_eq!(metrics.scan_footer_range_reads, 1);
        assert_eq!(metrics.identity_present_range_reads, 1);
        assert_eq!(metrics.identity_missing_range_reads, 1);
        assert_eq!(metrics.duplicate_range_reads, 1);
        assert_eq!(metrics.exact_range_read_keys.len(), 1);
    }

    #[test]
    fn range_read_metric_merge_sums_coalesced_physical_counters() {
        let mut left = ParquetRangeReadMetrics::default();
        left.record_coalesced_range_read(32);
        left.range_cache_hits = 1;
        left.range_cache_bytes_reused = 800;
        left.range_readahead_requests = 2;
        let mut right = ParquetRangeReadMetrics::default();
        right.record_coalesced_range_read(48);
        right.range_cache_misses = 1;
        right.range_cache_bytes_stored = 2_560;
        right.range_readahead_wasted_bytes = 64;

        let merged = merge_parquet_range_read_metrics(&left, &right);

        assert_eq!(merged.coalesced_range_reads, 2);
        assert_eq!(merged.coalesced_gap_bytes_fetched, 80);
        assert_eq!(merged.range_cache_hits, 1);
        assert_eq!(merged.range_cache_misses, 1);
        assert_eq!(merged.range_cache_bytes_reused, 800);
        assert_eq!(merged.range_cache_bytes_stored, 2_560);
        assert_eq!(merged.range_readahead_requests, 2);
        assert_eq!(merged.range_readahead_wasted_bytes, 64);
    }

    #[test]
    fn scan_overfetch_counts_only_coalescing_gaps_and_unused_readahead() {
        let metrics = ParquetRangeReadMetrics {
            coalesced_gap_bytes_fetched: 12_288,
            range_cache_bytes_reused: 800,
            range_readahead_bytes_fetched: 4_096,
            range_readahead_bytes_used: 3_072,
            range_readahead_wasted_bytes: 1_024,
            ..ParquetRangeReadMetrics::default()
        };

        assert_eq!(metrics.scan_overfetch_bytes(), 13_312);
    }

    #[test]
    fn scan_overfetch_saturates_if_metric_inputs_overflow() {
        let metrics = ParquetRangeReadMetrics {
            coalesced_gap_bytes_fetched: u64::MAX,
            range_readahead_wasted_bytes: 1,
            ..ParquetRangeReadMetrics::default()
        };

        assert_eq!(metrics.scan_overfetch_bytes(), u64::MAX);
    }

    #[tokio::test]
    async fn readahead_cold_first_miss_stays_exact() {
        let body = test_body(128);
        let server = RangeCoalescingServer::new(body.clone(), Some("\"object-v1\"".to_string()));
        let cache = ParquetRangeCache::with_limits(128, 128);
        let query = cache.begin_query_with_policy(test_readahead_policy());
        let mut reader = test_async_reader_with_query(
            &server,
            body.len(),
            Some("\"object-v1\""),
            cache,
            query.clone(),
        );

        let bytes = reader
            .get_bytes(0..16)
            .await
            .expect("cold first range should read");

        assert_eq!(bytes, bytes::Bytes::copy_from_slice(&body[0..16]));
        let requests = server.recorded_requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0].headers.get("range"),
            Some(&"bytes=0-15".to_string())
        );
        assert_eq!(reader.metrics.snapshot().bytes_fetched, 16);
        let readahead = query.finalize().expect("query metrics should finalize");
        assert_eq!(readahead.range_readahead_requests, 0);
        assert_eq!(readahead.range_readahead_bytes_fetched, 0);
        assert_eq!(readahead.range_readahead_bytes_used, 0);
        assert_eq!(readahead.range_readahead_wasted_bytes, 0);
    }

    #[tokio::test]
    async fn readahead_exact_cache_hits_advance_history_without_double_counting_use() {
        let body = test_body(128);
        let server = RangeCoalescingServer::new(body.clone(), Some("\"object-v1\"".to_string()));
        let cache = ParquetRangeCache::with_limits(128, 128);
        let query = cache.begin_query_with_policy(test_readahead_policy());
        let mut reader = test_async_reader_with_query(
            &server,
            body.len(),
            Some("\"object-v1\""),
            cache,
            query.clone(),
        );

        reader.get_bytes(0..8).await.expect("cold seed range");
        reader.get_bytes(8..16).await.expect("first admitted range");
        reader
            .get_bytes(16..24)
            .await
            .expect("prefetched exact cache hit");
        reader
            .get_bytes(16..24)
            .await
            .expect("repeated prefetched exact cache hit");
        reader
            .get_bytes(32..40)
            .await
            .expect("cache-hit history should admit the next miss");

        let requests = server.recorded_requests();
        assert_eq!(requests.len(), 3);
        assert_eq!(
            requests
                .iter()
                .map(|request| request.headers["range"].as_str())
                .collect::<Vec<_>>(),
            ["bytes=0-7", "bytes=8-31", "bytes=32-55"]
        );
        let readahead = query.finalize().expect("query metrics should finalize");
        assert_eq!(readahead.range_readahead_requests, 2);
        assert_eq!(readahead.range_readahead_bytes_fetched, 32);
        assert_eq!(readahead.range_readahead_bytes_used, 8);
        assert_eq!(readahead.range_readahead_wasted_bytes, 24);
    }

    #[tokio::test]
    async fn readahead_second_forward_range_expands_and_following_range_reuses_tail() {
        let body = test_body(128);
        let server = RangeCoalescingServer::new(body.clone(), Some("\"object-v1\"".to_string()));
        let cache = ParquetRangeCache::with_limits(128, 128);
        let query = cache.begin_query_with_policy(test_readahead_policy());
        let mut reader = test_async_reader_with_query(
            &server,
            body.len(),
            Some("\"object-v1\""),
            cache,
            query.clone(),
        );

        let first = reader
            .get_bytes(0..16)
            .await
            .expect("first range should read");
        let second = reader
            .get_bytes(20..28)
            .await
            .expect("second range should be the first admitted expansion");
        let third = reader
            .get_bytes(28..36)
            .await
            .expect("following range should reuse the admitted tail");

        assert_eq!(first, bytes::Bytes::copy_from_slice(&body[0..16]));
        assert_eq!(second, bytes::Bytes::copy_from_slice(&body[20..28]));
        assert_eq!(third, bytes::Bytes::copy_from_slice(&body[28..36]));
        let requests = server.recorded_requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(
            requests[0].headers.get("range"),
            Some(&"bytes=0-15".to_string())
        );
        assert_eq!(
            requests[1].headers.get("range"),
            Some(&"bytes=20-43".to_string())
        );
        assert_eq!(
            requests[1].headers.get("if-range"),
            Some(&"\"object-v1\"".to_string())
        );
        let operation = reader.metrics.snapshot();
        assert_eq!(operation.bytes_fetched, 40);
        assert_eq!(operation.range_read_metrics.range_cache_bytes_stored, 40);
        assert_eq!(operation.range_read_metrics.range_cache_bytes_reused, 8);
        let readahead = query.finalize().expect("query metrics should finalize");
        assert_eq!(readahead.range_readahead_requests, 1);
        assert_eq!(readahead.range_readahead_bytes_fetched, 16);
        assert_eq!(readahead.range_readahead_bytes_used, 8);
        assert_eq!(readahead.range_readahead_wasted_bytes, 8);
        assert_eq!(
            readahead.range_readahead_bytes_fetched,
            readahead.range_readahead_bytes_used + readahead.range_readahead_wasted_bytes
        );
        assert_eq!(
            query
                .finalize()
                .expect("a second finalization should be harmless"),
            ParquetRangeReadMetrics::default()
        );
    }

    #[tokio::test]
    async fn readahead_clamps_only_at_eof_and_never_reads_past_object_size() {
        let body = test_body(24);
        let server = RangeCoalescingServer::new(body.clone(), Some("\"object-v1\"".to_string()));
        let cache = ParquetRangeCache::with_limits(128, 128);
        let query = cache.begin_query_with_policy(test_readahead_policy());
        let mut reader = test_async_reader_with_query(
            &server,
            body.len(),
            Some("\"object-v1\""),
            cache,
            query.clone(),
        );

        reader
            .get_bytes(8..12)
            .await
            .expect("cold seed range should read exactly");
        let bytes = reader
            .get_bytes(16..20)
            .await
            .expect("EOF-clamped range should read");

        assert_eq!(bytes, bytes::Bytes::copy_from_slice(&body[16..20]));
        let requests = server.recorded_requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(
            requests[0].headers.get("range"),
            Some(&"bytes=8-11".to_string())
        );
        assert_eq!(
            requests[1].headers.get("range"),
            Some(&"bytes=16-23".to_string())
        );
        let readahead = query.finalize().expect("query metrics should finalize");
        assert_eq!(readahead.range_readahead_bytes_fetched, 4);
        assert_eq!(readahead.range_readahead_wasted_bytes, 4);
    }

    #[tokio::test]
    async fn readahead_requires_a_strong_identity_and_nonempty_scan_data_range() {
        for object_etag in [None, Some("W/\"object-v1\""), Some("\"\"")] {
            let body = test_body(64);
            let server = RangeCoalescingServer::new(body.clone(), object_etag.map(str::to_string));
            let cache = ParquetRangeCache::with_limits(128, 128);
            let query = cache.begin_query_with_policy(test_readahead_policy());
            let mut reader = test_async_reader_with_query(
                &server,
                body.len(),
                object_etag,
                cache,
                query.clone(),
            );

            assert!(reader
                .get_bytes(0..0)
                .await
                .expect("empty range")
                .is_empty());
            assert!(server.recorded_requests().is_empty());
            let bytes = reader
                .get_bytes(0..16)
                .await
                .expect("exact range should read");
            assert_eq!(bytes, bytes::Bytes::copy_from_slice(&body[0..16]));
            let requests = server.recorded_requests();
            assert_eq!(requests.len(), 1);
            assert_eq!(
                requests[0].headers.get("range"),
                Some(&"bytes=0-15".to_string())
            );
            assert!(!requests[0].headers.contains_key("if-range"));
            let readahead = query.finalize().expect("query metrics should finalize");
            assert_eq!(readahead.range_readahead_requests, 0);
            assert_eq!(readahead.range_readahead_bytes_fetched, 0);
        }
    }

    #[tokio::test]
    async fn readahead_does_not_expand_coalesced_misses() {
        let body = test_body(128);
        let server = RangeCoalescingServer::new(body.clone(), Some("\"object-v1\"".to_string()));
        let cache = ParquetRangeCache::with_limits(128, 128);
        let query = cache.begin_query_with_policy(test_readahead_policy());
        let mut reader = test_async_reader_with_query(
            &server,
            body.len(),
            Some("\"object-v1\""),
            cache,
            query.clone(),
        );
        let ranges = vec![0_u64..16, 20..36];

        let chunks = reader
            .get_byte_ranges(ranges.clone())
            .await
            .expect("coalesced ranges should read");
        reader
            .get_bytes(36..44)
            .await
            .expect("first exact read after a coalesced miss should stay cold");

        assert_eq!(chunks, expected_chunks(&body, &ranges));
        let requests = server.recorded_requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(
            requests[0].headers.get("range"),
            Some(&"bytes=0-35".to_string())
        );
        assert_eq!(
            requests[1].headers.get("range"),
            Some(&"bytes=36-43".to_string())
        );
        assert_eq!(reader.metrics.snapshot().bytes_fetched, 44);
        let readahead = query.finalize().expect("query metrics should finalize");
        assert_eq!(readahead.range_readahead_requests, 0);
        assert_eq!(readahead.range_readahead_bytes_fetched, 0);
    }

    #[tokio::test]
    async fn readahead_large_gap_batch_does_not_seed_single_read_history() {
        let body = test_body(128);
        let server = RangeCoalescingServer::new(body.clone(), Some("\"object-v1\"".to_string()));
        let cache = ParquetRangeCache::with_limits(128, 128);
        let query = cache.begin_query_with_policy(test_readahead_policy());
        let mut reader = test_async_reader_with_query(
            &server,
            body.len(),
            Some("\"object-v1\""),
            cache,
            query.clone(),
        );
        let ranges = vec![0_u64..8, 64..72];

        let chunks = reader
            .get_byte_ranges(ranges.clone())
            .await
            .expect("large-gap batch should read as exact singleton requests");
        let following = reader
            .get_bytes(72..80)
            .await
            .expect("first eligible single read after a batch should stay cold");

        assert_eq!(chunks, expected_chunks(&body, &ranges));
        assert_eq!(following, bytes::Bytes::copy_from_slice(&body[72..80]));
        let requests = server.recorded_requests();
        assert_eq!(requests.len(), 3);
        assert_eq!(
            requests
                .iter()
                .map(|request| request.headers["range"].as_str())
                .collect::<Vec<_>>(),
            ["bytes=0-7", "bytes=64-71", "bytes=72-79"]
        );
        let readahead = query.finalize().expect("query metrics should finalize");
        assert_eq!(readahead.range_readahead_requests, 0);
        assert_eq!(readahead.range_readahead_bytes_fetched, 0);
    }

    #[tokio::test]
    async fn readahead_batch_cache_hit_does_not_advance_single_read_history() {
        let body = test_body(128);
        let server = RangeCoalescingServer::new(body.clone(), Some("\"object-v1\"".to_string()));
        let cache = ParquetRangeCache::with_limits(128, 128);
        let mut seeding_reader = test_async_reader_with_range_cache(
            &server,
            body.len(),
            Some("\"object-v1\""),
            cache.clone(),
        );
        seeding_reader
            .get_bytes(64..72)
            .await
            .expect("seed range should populate the shared cache");

        let query = cache.begin_query_with_policy(test_readahead_policy());
        let mut reader = test_async_reader_with_query(
            &server,
            body.len(),
            Some("\"object-v1\""),
            cache,
            query.clone(),
        );
        let chunks = reader
            .get_byte_ranges(vec![64..72])
            .await
            .expect("batch singleton should hit the shared cache");
        let following = reader
            .get_bytes(72..80)
            .await
            .expect("first eligible single read after a batch hit should stay cold");

        assert_eq!(chunks, vec![bytes::Bytes::copy_from_slice(&body[64..72])]);
        assert_eq!(following, bytes::Bytes::copy_from_slice(&body[72..80]));
        let requests = server.recorded_requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(
            requests
                .iter()
                .map(|request| request.headers["range"].as_str())
                .collect::<Vec<_>>(),
            ["bytes=64-71", "bytes=72-79"]
        );
        let readahead = query.finalize().expect("query metrics should finalize");
        assert_eq!(readahead.range_readahead_requests, 0);
        assert_eq!(readahead.range_readahead_bytes_fetched, 0);
        assert_eq!(readahead.range_readahead_bytes_used, 0);
    }

    #[tokio::test]
    async fn readahead_coalesced_cache_hit_attributes_only_logical_ranges() {
        let body = test_body(128);
        let server = RangeCoalescingServer::new(body.clone(), Some("\"object-v1\"".to_string()));
        let cache = ParquetRangeCache::with_limits(128, 128);
        let query = cache.begin_query_with_policy(test_readahead_policy());
        let mut reader = test_async_reader_with_query(
            &server,
            body.len(),
            Some("\"object-v1\""),
            cache,
            query.clone(),
        );
        reader
            .get_bytes(0..8)
            .await
            .expect("cold seed range should read exactly");
        reader
            .get_bytes(8..16)
            .await
            .expect("second range should read with readahead");
        let ranges = vec![16_u64..22, 24..32];

        let chunks = reader
            .get_byte_ranges(ranges.clone())
            .await
            .expect("coalesced logical ranges should reuse the prefetched tail");

        assert_eq!(chunks, expected_chunks(&body, &ranges));
        assert_eq!(server.recorded_requests().len(), 2);
        assert_eq!(
            reader
                .metrics
                .snapshot()
                .range_read_metrics
                .range_cache_bytes_reused,
            16
        );
        let readahead = query.finalize().expect("query metrics should finalize");
        assert_eq!(readahead.range_readahead_bytes_fetched, 16);
        assert_eq!(readahead.range_readahead_bytes_used, 14);
        assert_eq!(readahead.range_readahead_wasted_bytes, 2);
        assert_eq!(
            readahead.range_readahead_bytes_fetched,
            readahead.range_readahead_bytes_used + readahead.range_readahead_wasted_bytes
        );
    }

    #[test]
    fn readahead_nonsequential_ranges_stay_exact_and_reseed_history() {
        let target = test_scan_target(
            "https://example.test/part-000.parquet",
            "\"object-v1\"",
            160,
        );
        for (first, rejected, following) in [
            (0..8, 32..40, 40..48),
            (32..40, 36..44, 44..52),
            (32..40, 16..24, 24..32),
            (0..8, 8..28, 28..36),
        ] {
            let cache = ParquetRangeCache::with_limits(128, 160);
            let query = cache.begin_query_with_policy(test_readahead_policy());
            assert!(query
                .try_plan(&target, ParquetRangeReadPhase::ScanData, &first)
                .expect("first range should plan")
                .is_none());
            assert!(query
                .try_plan(&target, ParquetRangeReadPhase::ScanData, &rejected)
                .expect("nonsequential range should plan")
                .is_none());
            assert!(query
                .try_plan(&target, ParquetRangeReadPhase::ScanData, &following)
                .expect("range after reseed should plan")
                .is_some());
        }
    }

    #[test]
    fn readahead_histories_are_isolated_by_resource_etag_and_size() {
        let cache = ParquetRangeCache::with_limits(128, 160);
        let query = cache.begin_query_with_policy(test_readahead_policy());
        let target_a_v1 = test_scan_target("https://example.test/a.parquet", "\"object-v1\"", 160);
        let target_b_v1 = test_scan_target("https://example.test/b.parquet", "\"object-v1\"", 160);
        let target_a_v2 = test_scan_target("https://example.test/a.parquet", "\"object-v2\"", 160);
        let target_a_resized =
            test_scan_target("https://example.test/a.parquet", "\"object-v1\"", 161);

        assert!(query
            .try_plan(&target_a_v1, ParquetRangeReadPhase::ScanData, &(0..8))
            .expect("first A v1 range should plan")
            .is_none());
        for target in [&target_b_v1, &target_a_v2, &target_a_resized] {
            assert!(query
                .try_plan(target, ParquetRangeReadPhase::ScanData, &(8..16))
                .expect("first distinct-identity range should plan")
                .is_none());
        }
        assert!(query
            .try_plan(&target_a_v1, ParquetRangeReadPhase::ScanData, &(8..16))
            .expect("second A v1 range should plan")
            .is_some());
    }

    #[test]
    fn readahead_empty_footer_and_finalized_reads_do_not_qualify_or_seed_history() {
        let target = test_scan_target(
            "https://example.test/part-000.parquet",
            "\"object-v1\"",
            160,
        );

        let empty_cache = ParquetRangeCache::with_limits(128, 160);
        let empty_query = empty_cache.begin_query_with_policy(test_readahead_policy());
        assert!(empty_query
            .try_plan(&target, ParquetRangeReadPhase::ScanData, &(0..0))
            .expect("empty range should plan")
            .is_none());
        assert!(empty_query
            .try_plan(&target, ParquetRangeReadPhase::ScanData, &(0..8))
            .expect("first nonempty range should plan")
            .is_none());

        let footer_cache = ParquetRangeCache::with_limits(128, 160);
        let footer_query = footer_cache.begin_query_with_policy(test_readahead_policy());
        assert!(footer_query
            .try_plan(&target, ParquetRangeReadPhase::ScanFooter, &(0..8))
            .expect("footer range should plan")
            .is_none());
        assert!(footer_query
            .try_plan(&target, ParquetRangeReadPhase::ScanData, &(8..16))
            .expect("first data range after footer should plan")
            .is_none());

        let finalized_cache = ParquetRangeCache::with_limits(128, 160);
        let finalized_query = finalized_cache.begin_query_with_policy(test_readahead_policy());
        assert!(finalized_query
            .try_plan(&target, ParquetRangeReadPhase::ScanData, &(0..8))
            .expect("finalized-query seed should plan")
            .is_none());
        finalized_query
            .finalize()
            .expect("query metrics should finalize");
        assert!(finalized_query
            .try_plan(&target, ParquetRangeReadPhase::ScanData, &(8..16))
            .expect("post-finalize range should plan")
            .is_none());
    }

    #[test]
    fn readahead_safety_rejections_reseed_history_and_release_budget() {
        let target = test_scan_target(
            "https://example.test/part-000.parquet",
            "\"object-v1\"",
            160,
        );

        let physical_cache = ParquetRangeCache::with_limits(128, 160);
        let physical_query =
            physical_cache.begin_query_with_policy(ParquetReadaheadPolicy::new(16, 64, 20));
        assert!(physical_query
            .try_plan(&target, ParquetRangeReadPhase::ScanData, &(0..8))
            .expect("physical seed should plan")
            .is_none());
        assert!(physical_query
            .try_plan(&target, ParquetRangeReadPhase::ScanData, &(8..16))
            .expect("oversized physical range should plan")
            .is_none());
        assert!(physical_query
            .try_plan(&target, ParquetRangeReadPhase::ScanData, &(16..20))
            .expect("smaller range after physical rejection should plan")
            .is_some());

        let budget_cache = ParquetRangeCache::with_limits(128, 160);
        let budget_query =
            budget_cache.begin_query_with_policy(ParquetReadaheadPolicy::new(16, 16, 64));
        assert!(budget_query
            .try_plan(&target, ParquetRangeReadPhase::ScanData, &(0..8))
            .expect("budget seed should plan")
            .is_none());
        let reserved = budget_query
            .try_plan(&target, ParquetRangeReadPhase::ScanData, &(8..16))
            .expect("first admitted range should plan")
            .expect("first admitted range should reserve the budget");
        assert!(budget_query
            .try_plan(&target, ParquetRangeReadPhase::ScanData, &(16..24))
            .expect("budget-rejected range should plan")
            .is_none());
        drop(reserved);
        assert!(budget_query
            .try_plan(&target, ParquetRangeReadPhase::ScanData, &(24..32))
            .expect("range after budget rejection should plan")
            .is_some());

        let capacity_cache = ParquetRangeCache::with_limits(128, 20);
        let capacity_query = capacity_cache.begin_query_with_policy(test_readahead_policy());
        assert!(capacity_query
            .try_plan(&target, ParquetRangeReadPhase::ScanData, &(0..8))
            .expect("capacity seed should plan")
            .is_none());
        assert!(capacity_query
            .try_plan(&target, ParquetRangeReadPhase::ScanData, &(8..16))
            .expect("capacity-rejected range should plan")
            .is_none());
        assert!(capacity_query
            .try_plan(&target, ParquetRangeReadPhase::ScanData, &(16..20))
            .expect("smaller range after capacity rejection should plan")
            .is_some());
    }

    #[tokio::test]
    async fn readahead_cache_capacity_rejection_keeps_network_read_exact() {
        let body = test_body(160);
        for (cap, expected_range) in [(32_u64, "bytes=8-31"), (31, "bytes=8-15")] {
            let server =
                RangeCoalescingServer::new(body.clone(), Some("\"object-v1\"".to_string()));
            let cache = ParquetRangeCache::with_limits(128, cap);
            let query = cache.begin_query_with_policy(test_readahead_policy());
            let mut reader = test_async_reader_with_query(
                &server,
                body.len(),
                Some("\"object-v1\""),
                cache,
                query,
            );
            reader
                .get_bytes(0..8)
                .await
                .expect("cold cache-boundary seed should read");
            reader
                .get_bytes(8..16)
                .await
                .expect("cache-boundary range should read");
            assert_eq!(
                server.recorded_requests()[1].headers.get("range"),
                Some(&expected_range.to_string())
            );
        }
    }

    #[tokio::test]
    async fn readahead_used_intervals_are_unique_and_prior_query_hits_are_unattributed() {
        let body = test_body(64);
        let server = RangeCoalescingServer::new(body, Some("\"object-v1\"".to_string()));
        let cache = ParquetRangeCache::with_limits(128, 64);
        let first_query = cache.begin_query_with_policy(test_readahead_policy());
        let mut first_reader = test_async_reader_with_query(
            &server,
            64,
            Some("\"object-v1\""),
            cache.clone(),
            first_query.clone(),
        );
        first_reader.get_bytes(0..8).await.expect("cold seed range");
        first_reader
            .get_bytes(8..16)
            .await
            .expect("admitted seed range");
        first_reader.get_bytes(16..24).await.expect("first overlap");
        first_reader
            .get_bytes(20..28)
            .await
            .expect("second overlap");
        first_reader
            .get_bytes(16..28)
            .await
            .expect("repeated overlap");
        let first_metrics = first_query.finalize().expect("first query should finalize");
        assert_eq!(first_metrics.range_readahead_bytes_used, 12);
        assert_eq!(first_metrics.range_readahead_wasted_bytes, 4);

        let second_query = cache.begin_query_with_policy(test_readahead_policy());
        let mut second_reader = test_async_reader_with_query(
            &server,
            64,
            Some("\"object-v1\""),
            cache,
            second_query.clone(),
        );
        second_reader
            .get_bytes(16..24)
            .await
            .expect("prior-query cache hit should read");
        assert_eq!(server.recorded_requests().len(), 2);
        assert_eq!(
            second_reader
                .metrics
                .snapshot()
                .range_read_metrics
                .range_cache_bytes_reused,
            8
        );
        assert_eq!(
            second_query
                .finalize()
                .expect("second query should finalize")
                .range_readahead_bytes_used,
            0
        );
    }

    #[tokio::test]
    async fn readahead_identity_drift_is_exact_then_later_misses_may_expand() {
        let body = test_body(64);
        let server = RangeCoalescingServer::new(body.clone(), Some("\"object-v1\"".to_string()));
        let cache = ParquetRangeCache::with_limits(128, 128);
        let query = cache.begin_query_with_policy(test_readahead_policy());
        let mut first_reader = test_async_reader_with_query(
            &server,
            body.len(),
            Some("\"object-v1\""),
            cache.clone(),
            query.clone(),
        );
        first_reader.get_bytes(0..16).await.expect("v1 range");

        server.set_etag(Some("\"object-v2\"".to_string()));
        let mut second_reader = test_async_reader_with_query(
            &server,
            body.len(),
            Some("\"object-v2\""),
            cache,
            query.clone(),
        );
        let bytes = second_reader
            .get_bytes(16..24)
            .await
            .expect("v2 range should refetch");
        let later = second_reader
            .get_bytes(32..40)
            .await
            .expect("later v2 miss should readahead");

        assert_eq!(bytes, bytes::Bytes::copy_from_slice(&body[16..24]));
        assert_eq!(later, bytes::Bytes::copy_from_slice(&body[32..40]));
        let requests = server.recorded_requests();
        assert_eq!(requests.len(), 3);
        assert_eq!(
            requests[1].headers.get("range"),
            Some(&"bytes=16-23".to_string())
        );
        assert_eq!(
            requests[1].headers.get("if-range"),
            Some(&"\"object-v2\"".to_string())
        );
        assert_eq!(
            requests[2].headers.get("range"),
            Some(&"bytes=32-55".to_string())
        );
        assert_eq!(
            second_reader
                .metrics
                .snapshot()
                .range_read_metrics
                .range_cache_validation_misses,
            1
        );
        let readahead = query.finalize().expect("query metrics should finalize");
        assert_eq!(readahead.range_readahead_requests, 1);
        assert_eq!(readahead.range_readahead_bytes_used, 0);
        assert_eq!(readahead.range_readahead_wasted_bytes, 16);
    }

    #[tokio::test]
    async fn readahead_size_drift_is_exact_rejected_as_a_new_identity() {
        let body = test_body(64);
        let server = RangeCoalescingServer::new(body, Some("\"object-v1\"".to_string()));
        let cache = ParquetRangeCache::with_limits(128, 128);
        let query = cache.begin_query_with_policy(test_readahead_policy());
        let mut first_reader = test_async_reader_with_query(
            &server,
            64,
            Some("\"object-v1\""),
            cache.clone(),
            query.clone(),
        );
        first_reader.get_bytes(0..16).await.expect("size-64 range");

        let mut drifted_reader = test_async_reader_with_query(
            &server,
            65,
            Some("\"object-v1\""),
            cache.clone(),
            query.clone(),
        );
        let error = drifted_reader
            .get_bytes(16..24)
            .await
            .expect_err("declared size drift must fail expanded response validation");

        assert!(error.to_string().contains("object size"));
        let requests = server.recorded_requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(
            requests[1].headers.get("range"),
            Some(&"bytes=16-23".to_string())
        );
        assert_eq!(
            requests[1].headers.get("if-range"),
            Some(&"\"object-v1\"".to_string())
        );
        assert_eq!(cache.snapshot().range_cache_stores, 1);
        assert_eq!(
            drifted_reader
                .metrics
                .snapshot()
                .range_read_metrics
                .range_cache_validation_misses,
            1
        );
        let readahead = query.finalize().expect("query metrics should finalize");
        assert_eq!(readahead.range_readahead_requests, 0);
        assert_eq!(readahead.range_readahead_bytes_used, 0);
        assert_eq!(readahead.range_readahead_wasted_bytes, 0);
    }

    #[tokio::test]
    async fn a_cached_range_cannot_authorize_a_cold_scan_footer() {
        let server = RangeCoalescingServer::new(test_body(64), Some("\"object-v1\"".into()));
        let mut reader = test_async_reader_with_range_cache(
            &server,
            64,
            Some("\"object-v1\""),
            ParquetRangeCache::default(),
        );
        reader.get_bytes(56..64).await.unwrap();
        server.set_etag(Some("\"object-v2\"".into()));
        reader.metadata_cache = Some(super::ParquetMetadataCache::default());
        let error = reader.get_metadata(None).await.unwrap_err();
        assert!(error.to_string().contains("expected ETag"));
        let requests = server.recorded_requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[1].headers["range"], "bytes=56-63");
        assert_eq!(requests[1].headers["if-range"], "\"object-v1\"");
    }

    #[tokio::test]
    async fn adjacent_run_above_cap_keeps_bounded_reads_in_logical_order() {
        let half = super::MAX_COALESCED_PHYSICAL_RANGE_BYTES / 2;
        let body = test_body((4 * half) as usize);
        let server = RangeCoalescingServer::new(body.clone(), Some("\"object-v1\"".to_string()));
        let mut reader = test_async_reader(&server, body.len(), Some("\"object-v1\""));
        let ranges = vec![
            3 * half..4 * half,
            0..half,
            2 * half..3 * half,
            half..2 * half,
        ];
        let chunks = reader.get_byte_ranges(ranges.clone()).await.unwrap();
        assert_eq!(chunks, expected_chunks(&body, &ranges));
        let requests = server.recorded_requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].headers["range"], "bytes=0-524287");
        assert_eq!(requests[1].headers["range"], "bytes=524288-1048575");
        assert!(requests
            .iter()
            .all(|request| request.headers["if-range"] == "\"object-v1\""));
        let metrics = reader.metrics.snapshot();
        assert_eq!(metrics.range_read_metrics.scan_data_range_reads, 4);
        assert_eq!(metrics.range_read_metrics.coalesced_range_reads, 2);
        assert_eq!(metrics.range_read_metrics.coalesced_gap_bytes_fetched, 0);
        assert_eq!(metrics.bytes_fetched, body.len() as u64);
    }

    #[tokio::test]
    async fn nearby_small_gap_byte_ranges_coalesce_into_one_if_range_request() {
        let body = test_body(128 * 1024);
        let server = RangeCoalescingServer::new(body.clone(), Some("\"object-v1\"".to_string()));
        let mut reader = test_async_reader(&server, body.len(), Some("\"object-v1\""));

        let ranges = vec![1_024..33_792, 37_888..70_656];
        let chunks = reader
            .get_byte_ranges(ranges.clone())
            .await
            .expect("coalesced ranges should read");

        assert_eq!(chunks, expected_chunks(&body, &ranges));
        let requests = server.recorded_requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0].headers.get("range"),
            Some(&"bytes=1024-70655".to_string())
        );
        assert_eq!(
            requests[0].headers.get("if-range"),
            Some(&"\"object-v1\"".to_string())
        );
        let metrics = reader.metrics.snapshot();
        assert_eq!(metrics.range_read_metrics.scan_data_range_reads, 2);
        assert_eq!(metrics.range_read_metrics.coalesced_range_reads, 1);
        assert_eq!(
            metrics.range_read_metrics.coalesced_gap_bytes_fetched,
            4_096
        );
        assert_eq!(metrics.bytes_fetched, 69_632);
    }

    #[tokio::test]
    async fn uncached_overlapping_read_fetches_the_coalesced_extent_and_overlap() {
        let body = test_body(16 * 1024);
        let server = RangeCoalescingServer::new(body.clone(), Some("\"object-v1\"".to_string()));
        let mut reader = test_async_reader(&server, body.len(), Some("\"object-v1\""));

        let first_ranges = vec![1_024..2_048, 2_560..3_584];
        let chunks = reader
            .get_byte_ranges(first_ranges.clone())
            .await
            .expect("coalesced ranges should read");
        let overlapping = reader
            .get_bytes(2_000..2_800)
            .await
            .expect("uncached overlapping logical read should refetch");

        assert_eq!(chunks, expected_chunks(&body, &first_ranges));
        assert_eq!(
            overlapping,
            bytes::Bytes::copy_from_slice(&body[2_000..2_800])
        );
        assert_eq!(server.recorded_requests().len(), 2);
        let metrics = reader.metrics.snapshot();
        assert_eq!(metrics.bytes_fetched, 3_360);
        assert_eq!(metrics.range_read_metrics.scan_data_range_reads, 3);
        assert_eq!(metrics.range_read_metrics.coalesced_range_reads, 1);
        assert_eq!(metrics.range_read_metrics.coalesced_gap_bytes_fetched, 512);
    }

    #[tokio::test]
    async fn coalesced_physical_read_satisfies_later_overlapping_get_bytes_from_range_cache() {
        let body = test_body(16 * 1024);
        let server = RangeCoalescingServer::new(body.clone(), Some("\"object-v1\"".to_string()));
        let cache = ParquetRangeCache::default();
        let mut reader =
            test_async_reader_with_range_cache(&server, body.len(), Some("\"object-v1\""), cache);

        let first_ranges = vec![1_024..2_048, 2_560..3_584];
        let chunks = reader
            .get_byte_ranges(first_ranges.clone())
            .await
            .expect("coalesced ranges should read");
        assert_eq!(chunks, expected_chunks(&body, &first_ranges));

        let overlapping = reader
            .get_bytes(2_000..2_800)
            .await
            .expect("overlapping logical read should reuse cached physical bytes");

        assert_eq!(
            overlapping,
            bytes::Bytes::copy_from_slice(&body[2_000..2_800])
        );
        assert_eq!(server.recorded_requests().len(), 1);
        let metrics = reader.metrics.snapshot();
        assert_eq!(metrics.bytes_fetched, 2_560);
        assert_eq!(metrics.range_read_metrics.scan_data_range_reads, 3);
        assert_eq!(metrics.range_read_metrics.coalesced_range_reads, 1);
        assert_eq!(metrics.range_read_metrics.coalesced_gap_bytes_fetched, 512);
        assert_eq!(metrics.range_read_metrics.range_cache_hits, 1);
        assert_eq!(metrics.range_read_metrics.range_cache_misses, 1);
        assert_eq!(metrics.range_read_metrics.range_cache_bytes_reused, 800);
        assert_eq!(metrics.range_read_metrics.range_cache_bytes_stored, 2_560);
        assert_eq!(metrics.range_read_metrics.range_cache_validation_misses, 0);
        assert_eq!(
            metrics
                .range_read_metrics
                .range_cache_degraded_identity_reads,
            0
        );
        assert_eq!(metrics.range_read_metrics.range_readahead_requests, 0);
        assert_eq!(metrics.range_read_metrics.range_readahead_bytes_fetched, 0);
        assert_eq!(metrics.range_read_metrics.range_readahead_bytes_used, 0);
        assert_eq!(metrics.range_read_metrics.range_readahead_wasted_bytes, 0);
        let cache_metrics = reader
            .range_cache
            .as_ref()
            .expect("test reader should have a range cache")
            .snapshot();
        assert_eq!(cache_metrics.range_cache_hits, 1);
        assert_eq!(cache_metrics.range_cache_misses, 1);
        assert_eq!(cache_metrics.range_cache_stores, 1);
    }

    #[tokio::test]
    async fn changed_strong_identity_refetches_overlapping_range_without_stale_cache_reuse() {
        let body = test_body(16 * 1024);
        let server = RangeCoalescingServer::new(body.clone(), Some("\"object-v1\"".to_string()));
        let cache = ParquetRangeCache::default();
        let mut first_reader = test_async_reader_with_range_cache(
            &server,
            body.len(),
            Some("\"object-v1\""),
            cache.clone(),
        );
        first_reader
            .get_bytes(1_024..2_048)
            .await
            .expect("first strong-identity range should read");

        server.set_etag(Some("\"object-v2\"".to_string()));
        let mut second_reader = test_async_reader_with_range_cache(
            &server,
            body.len(),
            Some("\"object-v2\""),
            cache.clone(),
        );
        let overlapping = second_reader
            .get_bytes(1_536..1_792)
            .await
            .expect("changed identity must refetch overlapping bytes");

        assert_eq!(
            overlapping,
            bytes::Bytes::copy_from_slice(&body[1_536..1_792])
        );
        assert_eq!(server.recorded_requests().len(), 2);
        let cache_metrics = cache.snapshot();
        assert_eq!(cache_metrics.range_cache_hits, 0);
        assert_eq!(cache_metrics.range_cache_misses, 2);
        assert_eq!(cache_metrics.range_cache_identity_drift_misses, 1);
        let operation_metrics = second_reader.metrics.snapshot().range_read_metrics;
        assert_eq!(operation_metrics.range_cache_misses, 1);
        assert_eq!(operation_metrics.range_cache_validation_misses, 1);
    }

    #[tokio::test]
    async fn store_time_identity_rejection_is_attributed_to_operation_metrics() {
        let cache = ParquetRangeCache::default();
        let metrics = SharedScanTargetMetricsHandle::default();
        let target = |object_etag: &str| ScanTarget {
            object_source: ObjectSource::new("https://example.test/data"),
            object_etag: Some(object_etag.to_string()),
            path: "part-000.parquet".to_string(),
            size_bytes: 4,
            partition_values: BTreeMap::new(),
        };
        let current_target = target("\"v2\"");
        let stale_target = target("\"v1\"");

        let lookup = cache
            .load(&current_target, 0..4)
            .await
            .expect("current identity lookup should succeed");
        metrics
            .record_range_cache_lookup(&lookup)
            .expect("lookup metrics should record");
        cache
            .store(&stale_target, 0..4, bytes::Bytes::from_static(b"old!"))
            .await
            .expect("stale identity should seed the cache")
            .expect("strong identity should be cache eligible");

        let store = cache
            .store(&current_target, 0..4, bytes::Bytes::from_static(b"new!"))
            .await
            .expect("current identity store should succeed")
            .expect("strong identity should be cache eligible");
        metrics
            .record_range_cache_store(&store)
            .expect("store metrics should record");

        assert_eq!(store.validation_misses, 1);
        let operation_metrics = metrics.snapshot().range_read_metrics;
        assert_eq!(operation_metrics.range_cache_misses, 1);
        assert_eq!(operation_metrics.range_cache_bytes_stored, 4);
        assert_eq!(operation_metrics.range_cache_validation_misses, 1);
    }

    #[tokio::test]
    async fn changed_size_identity_refetches_and_rejects_mismatched_response() {
        let body = test_body(16 * 1024);
        let server = RangeCoalescingServer::new(body.clone(), Some("\"object-v1\"".to_string()));
        let cache = ParquetRangeCache::default();
        let mut first_reader = test_async_reader_with_range_cache(
            &server,
            body.len(),
            Some("\"object-v1\""),
            cache.clone(),
        );
        first_reader
            .get_bytes(1_024..2_048)
            .await
            .expect("first strong-identity range should read");

        let mut second_reader = test_async_reader_with_range_cache(
            &server,
            body.len() + 1,
            Some("\"object-v1\""),
            cache.clone(),
        );
        let error = second_reader
            .get_bytes(1_536..1_792)
            .await
            .expect_err("changed size identity must reject mismatched response metadata");

        assert!(error.to_string().contains("object size"));
        assert_eq!(server.recorded_requests().len(), 2);
        let cache_metrics = cache.snapshot();
        assert_eq!(cache_metrics.range_cache_hits, 0);
        assert_eq!(cache_metrics.range_cache_misses, 2);
        assert_eq!(cache_metrics.range_cache_identity_drift_misses, 1);
    }

    #[tokio::test]
    async fn weak_identity_skips_range_cache_lookup_and_store() {
        let body = test_body(16 * 1024);
        let server = RangeCoalescingServer::new(body.clone(), Some("W/\"object-v1\"".to_string()));
        let cache = ParquetRangeCache::default();
        let mut reader = test_async_reader_with_range_cache(
            &server,
            body.len(),
            Some("W/\"object-v1\""),
            cache.clone(),
        );

        let first = reader
            .get_bytes(1_024..2_048)
            .await
            .expect("weak identity range should read");
        let second = reader
            .get_bytes(1_536..1_792)
            .await
            .expect("weak identity overlap should refetch");

        assert_eq!(first, bytes::Bytes::copy_from_slice(&body[1_024..2_048]));
        assert_eq!(second, bytes::Bytes::copy_from_slice(&body[1_536..1_792]));
        assert_eq!(server.recorded_requests().len(), 2);
        let cache_metrics = cache.snapshot();
        assert_eq!(cache_metrics.range_cache_hits, 0);
        assert_eq!(cache_metrics.range_cache_misses, 0);
        assert_eq!(cache_metrics.range_cache_stores, 0);
        assert_eq!(cache_metrics.range_cache_degraded_identity_reads, 2);
        let operation_metrics = reader.metrics.snapshot().range_read_metrics;
        assert_eq!(operation_metrics.range_cache_degraded_identity_reads, 2);
        assert_eq!(operation_metrics.range_cache_misses, 0);
    }

    #[tokio::test]
    async fn quoted_empty_identity_skips_range_cache_lookup_and_store() {
        let body = test_body(16 * 1024);
        let server = RangeCoalescingServer::new(body.clone(), Some("\"\"".to_string()));
        let cache = ParquetRangeCache::default();
        let mut reader =
            test_async_reader_with_range_cache(&server, body.len(), Some("\"\""), cache.clone());

        let first = reader
            .get_bytes(1_024..2_048)
            .await
            .expect("quoted-empty identity range should read");
        let second = reader
            .get_bytes(1_536..1_792)
            .await
            .expect("quoted-empty identity overlap should refetch");

        assert_eq!(first, bytes::Bytes::copy_from_slice(&body[1_024..2_048]));
        assert_eq!(second, bytes::Bytes::copy_from_slice(&body[1_536..1_792]));
        assert_eq!(server.recorded_requests().len(), 2);
        let cache_metrics = cache.snapshot();
        assert_eq!(cache_metrics.range_cache_hits, 0);
        assert_eq!(cache_metrics.range_cache_misses, 0);
        assert_eq!(cache_metrics.range_cache_stores, 0);
        assert_eq!(cache_metrics.range_cache_degraded_identity_reads, 2);
    }

    #[tokio::test]
    async fn missing_identity_skips_range_cache_lookup_and_store() {
        let body = test_body(16 * 1024);
        let server = RangeCoalescingServer::new(body.clone(), Some("\"object-v1\"".to_string()));
        let cache = ParquetRangeCache::default();
        let mut reader =
            test_async_reader_with_range_cache(&server, body.len(), None, cache.clone());

        let first = reader
            .get_bytes(1_024..2_048)
            .await
            .expect("missing identity range should read");
        let second = reader
            .get_bytes(1_536..1_792)
            .await
            .expect("missing identity overlap should refetch");

        assert_eq!(first, bytes::Bytes::copy_from_slice(&body[1_024..2_048]));
        assert_eq!(second, bytes::Bytes::copy_from_slice(&body[1_536..1_792]));
        assert_eq!(server.recorded_requests().len(), 2);
        let cache_metrics = cache.snapshot();
        assert_eq!(cache_metrics.range_cache_hits, 0);
        assert_eq!(cache_metrics.range_cache_misses, 0);
        assert_eq!(cache_metrics.range_cache_stores, 0);
        assert_eq!(cache_metrics.range_cache_degraded_identity_reads, 2);
    }

    #[tokio::test]
    async fn large_gap_byte_ranges_do_not_coalesce() {
        let body = test_body(128 * 1024);
        let server = RangeCoalescingServer::new(body.clone(), Some("\"object-v1\"".to_string()));
        let mut reader = test_async_reader(&server, body.len(), Some("\"object-v1\""));

        let ranges = vec![1_024..33_792, 50_177..82_945];
        let chunks = reader
            .get_byte_ranges(ranges.clone())
            .await
            .expect("exact ranges should read");

        assert_eq!(chunks, expected_chunks(&body, &ranges));
        let requests = server.recorded_requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(
            requests[0].headers.get("range"),
            Some(&"bytes=1024-33791".to_string())
        );
        assert_eq!(
            requests[1].headers.get("range"),
            Some(&"bytes=50177-82944".to_string())
        );
        let metrics = reader.metrics.snapshot();
        assert_eq!(metrics.range_read_metrics.scan_data_range_reads, 2);
        assert_eq!(metrics.range_read_metrics.coalesced_range_reads, 0);
        assert_eq!(metrics.range_read_metrics.coalesced_gap_bytes_fetched, 0);
    }

    #[tokio::test]
    async fn missing_and_weak_etags_decline_coalescing() {
        for etag in [None, Some("W/\"object-v1\"")] {
            let body = test_body(64 * 1024);
            let server = RangeCoalescingServer::new(body.clone(), etag.map(str::to_string));
            let mut reader = test_async_reader(&server, body.len(), etag);
            let ranges = vec![256..512, 768..1_024];

            let chunks = reader
                .get_byte_ranges(ranges.clone())
                .await
                .expect("exact ranges should read without strong identity");

            assert_eq!(chunks, expected_chunks(&body, &ranges));
            let requests = server.recorded_requests();
            assert_eq!(requests.len(), 2);
            assert!(requests
                .iter()
                .all(|request| !request.headers.contains_key("if-range")));
            assert_eq!(
                reader
                    .metrics
                    .snapshot()
                    .range_read_metrics
                    .coalesced_range_reads,
                0
            );
        }
    }

    #[tokio::test]
    async fn coalesced_reads_fail_closed_on_non_partial_or_malformed_responses() {
        for behavior in [
            RangeResponseBehavior::FullObject200,
            RangeResponseBehavior::WrongContentRange,
            RangeResponseBehavior::ShortBody,
        ] {
            let body = test_body(64 * 1024);
            let server = RangeCoalescingServer::new_with_behavior(
                body,
                Some("\"object-v1\"".to_string()),
                behavior,
            );
            let mut reader = test_async_reader(&server, 64 * 1024, Some("\"object-v1\""));

            let error = reader
                .get_byte_ranges(vec![1_024..2_048, 3_072..4_096])
                .await
                .expect_err("invalid coalesced responses must fail closed");

            assert!(
                error.to_string().contains("Partial Content")
                    || error.to_string().contains("Content-Range")
                    || error.to_string().contains("returned"),
                "unexpected error: {error}"
            );
            assert_eq!(server.recorded_requests().len(), 1);
            assert_eq!(
                reader
                    .metrics
                    .snapshot()
                    .range_read_metrics
                    .coalesced_range_reads,
                0
            );
            assert_eq!(
                reader
                    .metrics
                    .snapshot()
                    .range_read_metrics
                    .scan_data_range_reads,
                0
            );
        }
    }

    #[tokio::test]
    async fn unsorted_overlapping_and_duplicate_inputs_preserve_outputs_and_gap_accounting() {
        let body = test_body(128 * 1024);
        let server = RangeCoalescingServer::new(body.clone(), Some("\"object-v1\"".to_string()));
        let mut reader = test_async_reader(&server, body.len(), Some("\"object-v1\""));

        let ranges = vec![36_000..76_000, 1_000..21_000, 20_000..25_000, 1_000..21_000];
        let chunks = reader
            .get_byte_ranges(ranges.clone())
            .await
            .expect("overlapping ranges should slice out of coalesced data");

        assert_eq!(chunks, expected_chunks(&body, &ranges));
        let requests = server.recorded_requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0].headers.get("range"),
            Some(&"bytes=1000-75999".to_string())
        );
        let metrics = reader.metrics.snapshot();
        assert_eq!(metrics.range_read_metrics.scan_data_range_reads, 4);
        assert_eq!(metrics.range_read_metrics.duplicate_range_reads, 1);
        assert_eq!(metrics.range_read_metrics.coalesced_range_reads, 1);
        assert_eq!(
            metrics.range_read_metrics.coalesced_gap_bytes_fetched,
            11_000
        );
    }

    #[tokio::test]
    async fn coalescing_policy_boundaries_are_enforced() {
        let body = test_body(1024 * 1024);
        for (gap, expected_requests) in [(16 * 1024, 1), (16 * 1024 + 1, 2)] {
            let server =
                RangeCoalescingServer::new(body.clone(), Some("\"object-v1\"".to_string()));
            let mut reader = test_async_reader(&server, body.len(), Some("\"object-v1\""));
            reader
                .get_byte_ranges(vec![0..65_536, 65_536 + gap..65_536 + gap + 65_536])
                .await
                .expect("boundary ranges should read");
            assert_eq!(server.recorded_requests().len(), expected_requests);
        }

        let exact_cumulative_gap = vec![
            0..65_536,
            81_920..147_456,
            163_840..229_376,
            245_760..311_296,
            327_680..393_216,
        ];
        let just_over_cumulative_gap = vec![
            0..65_536,
            81_920..147_456,
            163_840..229_376,
            245_760..311_296,
            327_680..393_216,
            393_217..458_753,
        ];
        for (ranges, expected_requests) in
            [(exact_cumulative_gap, 1), (just_over_cumulative_gap, 2)]
        {
            let server =
                RangeCoalescingServer::new(body.clone(), Some("\"object-v1\"".to_string()));
            let mut reader = test_async_reader(&server, body.len(), Some("\"object-v1\""));
            reader
                .get_byte_ranges(ranges)
                .await
                .expect("cumulative gap boundary ranges should read");
            assert_eq!(server.recorded_requests().len(), expected_requests);
        }

        for (gap, expected_requests) in [(512, 1), (513, 2)] {
            let server =
                RangeCoalescingServer::new(body.clone(), Some("\"object-v1\"".to_string()));
            let mut reader = test_async_reader(&server, body.len(), Some("\"object-v1\""));
            reader
                .get_byte_ranges(vec![0..1_024, 1_024 + gap..2_048 + gap])
                .await
                .expect("amplification boundary ranges should read");
            assert_eq!(server.recorded_requests().len(), expected_requests);
        }

        for (second_end, expected_requests) in [(524_288, 1), (524_289, 2)] {
            let server =
                RangeCoalescingServer::new(body.clone(), Some("\"object-v1\"".to_string()));
            let mut reader = test_async_reader(&server, body.len(), Some("\"object-v1\""));
            reader
                .get_byte_ranges(vec![0..262_144, 262_144..second_end])
                .await
                .expect("physical size boundary ranges should read");
            assert_eq!(server.recorded_requests().len(), expected_requests);
        }
    }

    #[test]
    fn small_gap_coalescing_threshold_sweep_records_request_and_amplification_tradeoffs() {
        assert_eq!(super::MAX_COALESCED_INDIVIDUAL_GAP_BYTES, 16 * 1024);
        assert_eq!(super::MAX_COALESCED_CUMULATIVE_GAP_BYTES, 64 * 1024);
        assert_eq!(super::MAX_COALESCED_GAP_AMPLIFICATION_NUMERATOR, 1);
        assert_eq!(super::MAX_COALESCED_GAP_AMPLIFICATION_DENOMINATOR, 4);
        assert_eq!(super::MAX_COALESCED_PHYSICAL_RANGE_BYTES, 512 * 1024);

        let observations = range_coalescing_threshold_sweep();

        assert_eq!(
            observations,
            vec![
                ThresholdSweepObservation {
                    label: "nearby_page_ranges",
                    logical_range_count: 2,
                    exact_request_count: 2,
                    physical_request_count: 1,
                    logical_bytes: 65_536,
                    planned_physical_bytes: 69_632,
                    candidate_gap_bytes: 4_096,
                    fetched_gap_bytes: 4_096,
                    candidate_gap_amplification_basis_points: 625,
                },
                ThresholdSweepObservation {
                    label: "cumulative_gap_at_limit",
                    logical_range_count: 5,
                    exact_request_count: 5,
                    physical_request_count: 1,
                    logical_bytes: 327_680,
                    planned_physical_bytes: 393_216,
                    candidate_gap_bytes: 65_536,
                    fetched_gap_bytes: 65_536,
                    candidate_gap_amplification_basis_points: 2_000,
                },
                ThresholdSweepObservation {
                    label: "amplification_at_limit",
                    logical_range_count: 2,
                    exact_request_count: 2,
                    physical_request_count: 1,
                    logical_bytes: 2_048,
                    planned_physical_bytes: 2_560,
                    candidate_gap_bytes: 512,
                    fetched_gap_bytes: 512,
                    candidate_gap_amplification_basis_points: 2_500,
                },
                ThresholdSweepObservation {
                    label: "individual_gap_just_over_limit",
                    logical_range_count: 2,
                    exact_request_count: 2,
                    physical_request_count: 2,
                    logical_bytes: 131_072,
                    planned_physical_bytes: 131_072,
                    candidate_gap_bytes: 16_385,
                    fetched_gap_bytes: 0,
                    candidate_gap_amplification_basis_points: 1_250,
                },
                ThresholdSweepObservation {
                    label: "cumulative_gap_just_over_limit",
                    logical_range_count: 6,
                    exact_request_count: 6,
                    physical_request_count: 2,
                    logical_bytes: 393_216,
                    planned_physical_bytes: 458_752,
                    candidate_gap_bytes: 65_537,
                    fetched_gap_bytes: 65_536,
                    candidate_gap_amplification_basis_points: 1_666,
                },
                ThresholdSweepObservation {
                    label: "amplification_just_over_limit",
                    logical_range_count: 2,
                    exact_request_count: 2,
                    physical_request_count: 2,
                    logical_bytes: 2_048,
                    planned_physical_bytes: 2_048,
                    candidate_gap_bytes: 513,
                    fetched_gap_bytes: 0,
                    candidate_gap_amplification_basis_points: 2_504,
                },
                ThresholdSweepObservation {
                    label: "physical_range_just_over_limit",
                    logical_range_count: 2,
                    exact_request_count: 2,
                    physical_request_count: 2,
                    logical_bytes: 524_289,
                    planned_physical_bytes: 524_289,
                    candidate_gap_bytes: 0,
                    fetched_gap_bytes: 0,
                    candidate_gap_amplification_basis_points: 0,
                },
            ]
        );
    }

    #[derive(Debug, Eq, PartialEq)]
    struct ThresholdSweepObservation {
        label: &'static str,
        logical_range_count: usize,
        exact_request_count: usize,
        physical_request_count: usize,
        logical_bytes: u64,
        planned_physical_bytes: u64,
        candidate_gap_bytes: u64,
        fetched_gap_bytes: u64,
        candidate_gap_amplification_basis_points: u64,
    }

    fn range_coalescing_threshold_sweep() -> Vec<ThresholdSweepObservation> {
        [
            ("nearby_page_ranges", vec![1_024..33_792, 37_888..70_656]),
            (
                "cumulative_gap_at_limit",
                vec![
                    0..65_536,
                    81_920..147_456,
                    163_840..229_376,
                    245_760..311_296,
                    327_680..393_216,
                ],
            ),
            ("amplification_at_limit", vec![0..1_024, 1_536..2_560]),
            (
                "individual_gap_just_over_limit",
                vec![0..65_536, 81_921..147_457],
            ),
            (
                "cumulative_gap_just_over_limit",
                vec![
                    0..65_536,
                    81_920..147_456,
                    163_840..229_376,
                    245_760..311_296,
                    327_680..393_216,
                    393_217..458_753,
                ],
            ),
            (
                "amplification_just_over_limit",
                vec![0..1_024, 1_537..2_561],
            ),
            (
                "physical_range_just_over_limit",
                vec![0..262_144, 262_144..524_289],
            ),
        ]
        .into_iter()
        .map(|(label, ranges)| observe_threshold_case(label, ranges))
        .collect()
    }

    fn observe_threshold_case(
        label: &'static str,
        ranges: Vec<Range<u64>>,
    ) -> ThresholdSweepObservation {
        let object_size_bytes = ranges
            .iter()
            .map(|range| range.end)
            .max()
            .expect("sweep cases should include ranges");
        let plan = super::plan_range_reads(ranges.clone(), true, object_size_bytes)
            .expect("sweep ranges should plan successfully");
        let logical_bytes = ranges.iter().map(test_range_len).sum::<u64>();
        let planned_physical_bytes = plan
            .iter()
            .map(|read| test_range_len(&read.physical_range))
            .sum::<u64>();
        let candidate_gap_bytes = candidate_gap_bytes(&ranges);

        ThresholdSweepObservation {
            label,
            logical_range_count: ranges.len(),
            exact_request_count: ranges.len(),
            physical_request_count: plan.len(),
            logical_bytes,
            planned_physical_bytes,
            candidate_gap_bytes,
            fetched_gap_bytes: plan.iter().map(|read| read.coalesced_gap_bytes).sum(),
            candidate_gap_amplification_basis_points: candidate_gap_bytes.saturating_mul(10_000)
                / logical_bytes,
        }
    }

    fn candidate_gap_bytes(ranges: &[Range<u64>]) -> u64 {
        let mut merged = Vec::<Range<u64>>::new();
        let mut sorted = ranges.to_vec();
        sorted.sort_by(|left, right| {
            left.start
                .cmp(&right.start)
                .then_with(|| left.end.cmp(&right.end))
        });

        for range in sorted {
            if let Some(current) = merged.last_mut() {
                if range.start <= current.end {
                    current.end = current.end.max(range.end);
                    continue;
                }
            }
            merged.push(range);
        }

        let physical_start = merged
            .first()
            .expect("sweep cases should include ranges")
            .start;
        let physical_end = merged
            .last()
            .expect("sweep cases should include ranges")
            .end;
        let requested_union_bytes = merged.iter().map(test_range_len).sum::<u64>();

        physical_end
            .saturating_sub(physical_start)
            .saturating_sub(requested_union_bytes)
    }

    fn test_range_len(range: &Range<u64>) -> u64 {
        range
            .end
            .checked_sub(range.start)
            .expect("test range should be ascending")
    }

    fn test_async_reader(
        server: &RangeCoalescingServer,
        object_len: usize,
        object_etag: Option<&str>,
    ) -> HttpRangeAsyncFileReader {
        test_async_reader_with_optional_range_cache(server, object_len, object_etag, None)
    }

    fn test_async_reader_with_range_cache(
        server: &RangeCoalescingServer,
        object_len: usize,
        object_etag: Option<&str>,
        range_cache: ParquetRangeCache,
    ) -> HttpRangeAsyncFileReader {
        test_async_reader_with_optional_range_cache(
            server,
            object_len,
            object_etag,
            Some(range_cache),
        )
    }

    fn test_readahead_policy() -> ParquetReadaheadPolicy {
        ParquetReadaheadPolicy::new(16, 32, 64)
    }

    fn test_scan_target(resource: &str, object_etag: &str, size_bytes: u64) -> ScanTarget {
        ScanTarget {
            object_source: ObjectSource::new(resource),
            object_etag: Some(object_etag.to_string()),
            path: "part-000.parquet".to_string(),
            size_bytes,
            partition_values: BTreeMap::new(),
        }
    }

    fn test_async_reader_with_query(
        server: &RangeCoalescingServer,
        object_len: usize,
        object_etag: Option<&str>,
        range_cache: ParquetRangeCache,
        query: ParquetRangeQueryContext,
    ) -> HttpRangeAsyncFileReader {
        test_async_reader_with_optional_range_cache(
            server,
            object_len,
            object_etag,
            Some(range_cache),
        )
        .with_query_context(query)
    }

    fn test_async_reader_with_optional_range_cache(
        server: &RangeCoalescingServer,
        object_len: usize,
        object_etag: Option<&str>,
        range_cache: Option<ParquetRangeCache>,
    ) -> HttpRangeAsyncFileReader {
        HttpRangeAsyncFileReader::new(
            HttpRangeReader::new(),
            ScanTarget {
                object_source: ObjectSource::new(server.url()),
                object_etag: object_etag.map(str::to_string),
                path: "part-000.parquet".to_string(),
                size_bytes: u64::try_from(object_len).expect("test body length should fit in u64"),
                partition_values: BTreeMap::new(),
            },
            None,
            None,
            range_cache,
            SharedScanTargetMetricsHandle::new(ScanTargetMetricsSnapshot::default()),
        )
    }

    fn test_body(len: usize) -> Vec<u8> {
        (0..len)
            .map(|index| u8::try_from(index % 251).expect("modulo should fit in u8"))
            .collect()
    }

    fn expected_chunks(body: &[u8], ranges: &[std::ops::Range<u64>]) -> Vec<bytes::Bytes> {
        ranges
            .iter()
            .map(|range| {
                let start = usize::try_from(range.start).expect("test range start should fit");
                let end = usize::try_from(range.end).expect("test range end should fit");
                bytes::Bytes::copy_from_slice(&body[start..end])
            })
            .collect()
    }

    #[derive(Clone, Debug)]
    struct CapturedRequest {
        headers: BTreeMap<String, String>,
    }

    #[derive(Clone, Copy, Debug)]
    enum RangeResponseBehavior {
        Normal,
        FullObject200,
        WrongContentRange,
        ShortBody,
    }

    struct TestResponse {
        status_line: &'static str,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
    }

    struct RangeCoalescingServer {
        address: std::net::SocketAddr,
        stop: Arc<AtomicBool>,
        requests: Arc<Mutex<Vec<CapturedRequest>>>,
        etag: Arc<Mutex<Option<String>>>,
        thread: Option<JoinHandle<()>>,
    }

    impl RangeCoalescingServer {
        fn new(body: Vec<u8>, etag: Option<String>) -> Self {
            Self::new_with_behavior(body, etag, RangeResponseBehavior::Normal)
        }

        fn new_with_behavior(
            body: Vec<u8>,
            etag: Option<String>,
            behavior: RangeResponseBehavior,
        ) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").expect("ephemeral port should bind");
            listener
                .set_nonblocking(true)
                .expect("listener should allow nonblocking accept");
            let address = listener.local_addr().expect("listener addr should resolve");
            let stop = Arc::new(AtomicBool::new(false));
            let stop_for_thread = Arc::clone(&stop);
            let requests = Arc::new(Mutex::new(Vec::new()));
            let requests_for_thread = Arc::clone(&requests);
            let etag = Arc::new(Mutex::new(etag));
            let etag_for_thread = Arc::clone(&etag);

            let thread = thread::spawn(move || {
                while !stop_for_thread.load(Ordering::SeqCst) {
                    match listener.accept() {
                        Ok((mut stream, _)) => {
                            if stop_for_thread.load(Ordering::SeqCst) {
                                break;
                            }
                            stream
                                .set_nonblocking(false)
                                .expect("accepted streams should allow blocking reads");
                            let request = read_request(&mut stream);
                            requests_for_thread
                                .lock()
                                .expect("recorded requests should be writable")
                                .push(request.clone());
                            let etag = etag_for_thread
                                .lock()
                                .expect("test server ETag should be readable")
                                .clone();
                            write_response(
                                &mut stream,
                                ranged_response(&request, &body, etag.as_deref(), behavior),
                            );
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            thread::sleep(std::time::Duration::from_millis(5));
                        }
                        Err(error) => panic!("test server accept should succeed: {error}"),
                    }
                }
            });

            Self {
                address,
                stop,
                requests,
                etag,
                thread: Some(thread),
            }
        }

        fn url(&self) -> String {
            format!("http://{}/object", self.address)
        }

        fn recorded_requests(&self) -> Vec<CapturedRequest> {
            self.requests
                .lock()
                .expect("recorded requests should be readable")
                .clone()
        }

        fn set_etag(&self, etag: Option<String>) {
            *self
                .etag
                .lock()
                .expect("test server ETag should be writable") = etag;
        }
    }

    impl Drop for RangeCoalescingServer {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::SeqCst);
            let _ = std::net::TcpStream::connect(self.address);
            if let Some(thread) = self.thread.take() {
                let _ = thread.join();
            }
        }
    }

    fn read_request(stream: &mut std::net::TcpStream) -> CapturedRequest {
        let mut buffer = Vec::new();
        let mut chunk = [0_u8; 512];
        loop {
            let read = stream
                .read(&mut chunk)
                .expect("test server should read request bytes");
            if read == 0 {
                break;
            }
            buffer.extend_from_slice(&chunk[..read]);
            if buffer.windows(4).any(|window| window == b"\r\n\r\n") {
                break;
            }
        }

        let request = String::from_utf8_lossy(&buffer);
        let headers = request
            .lines()
            .skip(1)
            .take_while(|line| !line.is_empty())
            .filter_map(|line| {
                let (name, value) = line.split_once(':')?;
                Some((name.trim().to_ascii_lowercase(), value.trim().to_string()))
            })
            .collect();

        CapturedRequest { headers }
    }

    fn write_response(stream: &mut std::net::TcpStream, response: TestResponse) {
        write!(
            stream,
            "HTTP/1.1 {}\r\nConnection: close\r\n",
            response.status_line
        )
        .expect("status line should write");
        for (header, value) in response.headers {
            write!(stream, "{header}: {value}\r\n").expect("header should write");
        }
        write!(stream, "\r\n").expect("header terminator should write");
        stream
            .write_all(&response.body)
            .expect("response body should write");
        stream.flush().expect("response should flush");
    }

    fn ranged_response(
        request: &CapturedRequest,
        body: &[u8],
        etag: Option<&str>,
        behavior: RangeResponseBehavior,
    ) -> TestResponse {
        let mut response = match request.headers.get("range") {
            Some(range_header) => {
                let (start, end) = resolve_range(range_header, body.len());
                let bounded = body[start..=end].to_vec();
                match behavior {
                    RangeResponseBehavior::Normal => TestResponse {
                        status_line: "206 Partial Content",
                        headers: vec![
                            ("Content-Length".to_string(), bounded.len().to_string()),
                            (
                                "Content-Range".to_string(),
                                format!("bytes {start}-{end}/{}", body.len()),
                            ),
                        ],
                        body: bounded,
                    },
                    RangeResponseBehavior::FullObject200 => TestResponse {
                        status_line: "200 OK",
                        headers: vec![("Content-Length".to_string(), body.len().to_string())],
                        body: body.to_vec(),
                    },
                    RangeResponseBehavior::WrongContentRange => TestResponse {
                        status_line: "206 Partial Content",
                        headers: vec![
                            ("Content-Length".to_string(), bounded.len().to_string()),
                            (
                                "Content-Range".to_string(),
                                format!("bytes {}-{}/{}", start + 1, end + 1, body.len()),
                            ),
                        ],
                        body: bounded,
                    },
                    RangeResponseBehavior::ShortBody => TestResponse {
                        status_line: "206 Partial Content",
                        headers: vec![
                            (
                                "Content-Length".to_string(),
                                bounded.len().saturating_sub(1).to_string(),
                            ),
                            (
                                "Content-Range".to_string(),
                                format!("bytes {start}-{end}/{}", body.len()),
                            ),
                        ],
                        body: bounded[..bounded.len().saturating_sub(1)].to_vec(),
                    },
                }
            }
            None => TestResponse {
                status_line: "200 OK",
                headers: vec![("Content-Length".to_string(), body.len().to_string())],
                body: body.to_vec(),
            },
        };
        if let Some(etag) = etag {
            response
                .headers
                .push(("ETag".to_string(), etag.to_string()));
        }
        response
    }

    fn resolve_range(range_header: &str, object_len: usize) -> (usize, usize) {
        let range = range_header
            .strip_prefix("bytes=")
            .expect("test server expects byte ranges");
        let (start, end) = range
            .split_once('-')
            .expect("range should include '-' separator");
        let start = start.parse::<usize>().expect("range start should parse");
        let end = end.parse::<usize>().expect("range end should parse");
        assert!(start <= end, "test range should be ascending");
        assert!(end < object_len, "test range should fit in object");
        (start, end)
    }
}
