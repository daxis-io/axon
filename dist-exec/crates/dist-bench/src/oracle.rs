//! The DataFusion oracle and result digests.
//!
//! The oracle reads `fact` and `dim` with Delta Kernel `Scan::execute` at their pinned
//! versions (deletion vectors applied) and runs each workload's SQL in DataFusion 56. A result,
//! read back from its published manifest (every receipt, page and part verified by the
//! `axon-dist-harness` readers), is compared with it through a digest of its **typed** rows:
//! each row in Arrow's row format (a type-aware, length-delimited encoding with explicit null
//! markers, so no value of one type or a null can collide with another), hashed with SHA-256, and
//! combined as a multiset (row count plus order-free sums) or, for a total order, as a sequence.
//! Column types are compared too: only representation-only differences are normalized (string,
//! binary, view and dictionary encodings of the same values); a numeric type differs.
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{DataType, SchemaRef};
use axon_front_door::ManifestRefV1;
use axon_object_commit::CommitStore;
use axon_scan_task::v3::OutputRootV3;
use datafusion::catalog::streaming::StreamingTable;
use datafusion::error::DataFusionError;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::stream::RecordBatchReceiverStreamBuilder;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::prelude::{SessionConfig, SessionContext};
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::Engine;
use delta_kernel::Snapshot;
use delta_kernel_default_engine::DefaultEngineBuilder;
use futures::TryStreamExt;
use object_store::ObjectStore;
use sha2::{Digest as _, Sha256};
use std::path::Path;
use std::time::{Duration, Instant};

use crate::fixtures::Error;
use crate::workloads::Compare;

/// An order-free (multiset) or ordered (sequence) digest of a result, with its column types.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct Digest {
    pub rows: u64,
    pub value: String,
    /// The (normalized) column types; empty when no batch was seen.
    pub types: Vec<String>,
}

/// How a result compares with the oracle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// The same typed rows and the same column types.
    Identical,
    Mismatch,
    /// The rows agree but the result's column types could not be verified (an empty export
    /// with no part to read them from): never certified identical.
    Unverified,
}

impl Verdict {
    pub fn as_str(&self) -> &'static str {
        match self {
            Verdict::Identical => "identical",
            Verdict::Mismatch => "mismatch",
            Verdict::Unverified => "unverified",
        }
    }
}

/// Compares a result's digest with the oracle's (whose types always come from its schema).
pub fn compare(actual: &Digest, expected: &Digest) -> Verdict {
    if actual.rows != expected.rows || actual.value != expected.value {
        return Verdict::Mismatch;
    }
    if actual.types.is_empty() {
        return Verdict::Unverified;
    }
    if actual.types == expected.types {
        Verdict::Identical
    } else {
        Verdict::Mismatch
    }
}

/// A type with representation-only variants folded together (the same values, another layout).
fn canonical(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Utf8View | DataType::LargeUtf8 => DataType::Utf8,
        DataType::BinaryView | DataType::LargeBinary => DataType::Binary,
        DataType::Dictionary(_, value) => canonical(value),
        other => other.clone(),
    }
}

fn normalized(column: &ArrayRef) -> Result<ArrayRef, Error> {
    let target = canonical(column.data_type());
    if &target == column.data_type() {
        return Ok(column.clone());
    }
    Ok(arrow_cast::cast(column.as_ref(), &target)?)
}

#[derive(Default)]
struct Accumulator {
    rows: u64,
    a: u64,
    b: u64,
    x: u64,
    sequence: Sha256,
    types: Option<Vec<DataType>>,
}

impl Accumulator {
    fn add(&mut self, batch: &RecordBatch) -> Result<(), Error> {
        let columns = batch
            .columns()
            .iter()
            .map(normalized)
            .collect::<Result<Vec<_>, _>>()?;
        let types: Vec<DataType> = columns.iter().map(|c| c.data_type().clone()).collect();
        match &self.types {
            None => self.types = Some(types.clone()),
            Some(seen) if seen != &types => {
                return Err(
                    format!("result batches disagree on types: {seen:?} vs {types:?}").into(),
                )
            }
            Some(_) => {}
        }
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let converter = RowConverter::new(types.into_iter().map(SortField::new).collect())?;
        let rows = converter.convert_columns(&columns)?;
        for row in rows.iter() {
            let hash = Sha256::digest(row.as_ref());
            let word = |i: usize| u64::from_le_bytes(hash[i..i + 8].try_into().unwrap());
            self.a = self.a.wrapping_add(word(0));
            self.b = self.b.wrapping_add(word(8));
            self.x ^= word(16);
            self.sequence.update(hash);
            self.rows += 1;
        }
        Ok(())
    }

    fn finish(self, compare: Compare) -> Digest {
        let value = match compare {
            Compare::Multiset => format!("multiset:{:016x}{:016x}{:016x}", self.a, self.b, self.x),
            Compare::Sequence => format!(
                "sequence:{}",
                self.sequence
                    .finalize()
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect::<String>()
            ),
        };
        Digest {
            rows: self.rows,
            value,
            types: self
                .types
                .unwrap_or_default()
                .iter()
                .map(|t| t.to_string())
                .collect(),
        }
    }
}

pub fn digest(batches: &[RecordBatch], compare: Compare) -> Result<Digest, Error> {
    let mut acc = Accumulator::default();
    for batch in batches {
        acc.add(batch)?;
    }
    Ok(acc.finish(compare))
}

/// A bounded, replayable Delta scan. No MemTable, eager collect or unbounded bridge.
struct DeltaPartition {
    schema: SchemaRef,
    snapshot: delta_kernel::SnapshotRef,
    engine: Arc<dyn Engine>,
}

impl std::fmt::Debug for DeltaPartition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("DeltaPartition")
            .field(&self.snapshot.version())
            .finish()
    }
}

impl PartitionStream for DeltaPartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let snapshot = self.snapshot.clone();
        let engine = self.engine.clone();
        let declared = self.schema.clone();
        let mut stream = RecordBatchReceiverStreamBuilder::new(self.schema.clone(), 1);
        let tx = stream.tx();
        stream.spawn_blocking(move || {
            // The public scan API returns Error, while the Arrow adapter returns KernelError.
            fn external(e: impl std::error::Error + Send + Sync + 'static) -> DataFusionError {
                DataFusionError::External(Box::new(e))
            }
            let scan = snapshot.scan_builder().build().map_err(external)?;
            for data in scan.execute(engine).map_err(external)? {
                let batch = RecordBatch::from(
                    *ArrowEngineData::try_from_engine_data(data.map_err(external)?)
                        .map_err(external)?,
                );
                if batch.schema() != declared {
                    return Err(DataFusionError::Execution(
                        "Delta batch differs from its declared schema".into(),
                    ));
                }
                if batch.get_array_memory_size() > 16 << 20 {
                    return Err(DataFusionError::ResourcesExhausted(
                        "Delta scan batch exceeds 16 MiB".into(),
                    ));
                }
                if tx.blocking_send(Ok(batch)).is_err() {
                    break;
                }
            }
            Ok(())
        });
        stream.build()
    }
}

pub const DEFAULT_MEMORY_BYTES: usize = 512 << 20;
pub const DEFAULT_SPILL_BYTES: u64 = 4 << 30;

#[derive(Clone)]
pub struct Oracle {
    context: SessionContext,
}

pub struct SqlResult {
    pub digest: Digest,
    pub query_time: Duration,
    pub digest_time: Duration,
    pub stream_wall: Duration,
}

impl Oracle {
    pub async fn new(
        store: Arc<dyn ObjectStore>,
        tables: &crate::fixtures::Pins,
        scratch: &Path,
        memory_bytes: usize,
        spill_bytes: u64,
    ) -> Result<Self, Error> {
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(FairSpillPool::new(memory_bytes)))
            .with_disk_manager_builder(
                DiskManagerBuilder::default()
                    .with_mode(DiskManagerMode::Directories(vec![scratch.to_owned()]))
                    .with_max_temp_directory_size(spill_bytes)
                    .with_max_spill_merge_fan_in(4),
            )
            .build_arc()?;
        let config = SessionConfig::new()
            .with_target_partitions(1)
            .with_batch_size(1024)
            .with_sort_spill_reservation_bytes((memory_bytes / 32).min(8 << 20));
        let context = SessionContext::new_with_config_rt(config, runtime);
        let tables = tables.clone();
        let partitions = tokio::task::spawn_blocking(move || -> Result<_, Error> {
            let engine = Arc::new(
                DefaultEngineBuilder::new(store)
                    .with_buffer_size(1.try_into().unwrap())
                    .with_batch_size(1024.try_into().unwrap())
                    .build(),
            );
            tables
                .into_iter()
                .map(|(name, uri, version)| {
                    let snapshot = Snapshot::builder_for(&uri)
                        .at_version(version)
                        .build(engine.as_ref())?;
                    if snapshot.version() != version || snapshot.table_root().as_str() != uri {
                        return Err(format!("wrong snapshot or table root for {name}").into());
                    }
                    let schema = Arc::new(snapshot.schema().as_ref().try_into_arrow()?);
                    Ok((
                        name,
                        Arc::new(DeltaPartition {
                            schema,
                            snapshot,
                            engine: engine.clone(),
                        }),
                    ))
                })
                .collect::<Result<Vec<_>, Error>>()
        })
        .await??;
        for (name, partition) in partitions {
            context.register_table(
                name,
                Arc::new(StreamingTable::try_new(
                    partition.schema.clone(),
                    vec![partition],
                )?),
            )?;
        }
        Ok(Self { context })
    }

    pub async fn execute(&self, sql: &str, compare: Compare) -> Result<SqlResult, Error> {
        let started = Instant::now();
        let mut stream = self.context.sql(sql).await?.execute_stream().await?;
        let mut query_time = started.elapsed();
        let digest_started = Instant::now();
        let mut acc = Accumulator::default();
        let declared = stream.schema();
        acc.add(&RecordBatch::new_empty(declared.clone()))?;
        let mut digest_time = digest_started.elapsed();
        loop {
            let pulling = Instant::now();
            let batch = stream.try_next().await?;
            query_time += pulling.elapsed();
            let Some(batch) = batch else { break };
            let digest_started = Instant::now();
            if batch.schema() != declared {
                return Err("SQL batch differs from its declared schema".into());
            }
            if batch.get_array_memory_size() > 16 << 20 {
                return Err("SQL result batch exceeds 16 MiB".into());
            }
            acc.add(&batch)?;
            digest_time += digest_started.elapsed();
        }
        let digest_started = Instant::now();
        let digest = acc.finish(compare);
        digest_time += digest_started.elapsed();
        Ok(SqlResult {
            digest,
            query_time,
            digest_time,
            stream_wall: started.elapsed(),
        })
    }
}

/// Reads the published result behind `manifest` (verifying every receipt, page and part) and
/// digests it.
pub async fn actual(
    store: &dyn CommitStore,
    manifest: &ManifestRefV1,
    authorized: &OutputRootV3,
    compare: Compare,
) -> Result<Digest, Error> {
    let batch = match manifest {
        ManifestRefV1::Export(sealed) => {
            let mut acc = Accumulator::default();
            let mut failure = None;
            axon_dist_harness::read_export(store, sealed, authorized, |part| {
                match axon_scan_leaf::export::decode_part(part.bytes, None) {
                    Ok((_, batches)) => {
                        for b in &batches {
                            if let Err(e) = acc.add(b) {
                                failure = Some(e.to_string());
                            }
                        }
                        Ok(())
                    }
                    Err(e) => Err(e.to_string()),
                }
            })
            .await?;
            if let Some(e) = failure {
                return Err(e.into());
            }
            return Ok(acc.finish(compare));
        }
        ManifestRefV1::Reduce(sealed) => {
            axon_dist_harness::read_reduce(store, sealed, authorized)
                .await?
                .0
        }
        ManifestRefV1::Join(sealed) => {
            axon_dist_harness::read_join(store, sealed, authorized)
                .await
                .map_err(|e| e.to_string())?
                .0
        }
        ManifestRefV1::OrderBy(sealed) => {
            axon_dist_harness::read_sorted(store, sealed, authorized)
                .await
                .map_err(|e| e.to_string())?
                .0
        }
        ManifestRefV1::RowNumber(sealed) => {
            axon_dist_harness::read_row_number(store, sealed, authorized)
                .await
                .map_err(|e| e.to_string())?
                .0
        }
    };
    digest(&[batch], compare)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Float64Array, Int64Array};
    use arrow_schema::{DataType, Field, Schema};

    #[tokio::test]
    async fn streamed_matrix_matches_independent_eager_delta_reference() {
        use datafusion::datasource::MemTable;

        let work = tempfile::tempdir().unwrap();
        crate::fixtures::write_fact(&work.path().join("fact"), 4_000, 2)
            .await
            .unwrap();
        crate::fixtures::write_dim(&work.path().join("dim")).unwrap();
        let store =
            Arc::new(object_store::local::LocalFileSystem::new_with_prefix(work.path()).unwrap());
        let pins = ["fact", "dim"]
            .into_iter()
            .map(|name| (name, format!("s3://tables/{name}/"), 0))
            .collect();
        let oracle = Oracle::new(
            store.clone(),
            &pins,
            work.path(),
            DEFAULT_MEMORY_BYTES,
            DEFAULT_SPILL_BYTES,
        )
        .await
        .unwrap();
        let eager = tokio::task::spawn_blocking(move || {
            let eager = SessionContext::new();
            let engine = Arc::new(DefaultEngineBuilder::new(store).build());
            for (name, uri, version) in pins {
                let snapshot = Snapshot::builder_for(&uri)
                    .at_version(version)
                    .build(engine.as_ref())
                    .unwrap();
                let batches: Vec<RecordBatch> = snapshot
                    .scan_builder()
                    .build()
                    .unwrap()
                    .execute(engine.clone())
                    .unwrap()
                    .map(|data| {
                        RecordBatch::from(
                            *ArrowEngineData::try_from_engine_data(data.unwrap()).unwrap(),
                        )
                    })
                    .collect();
                let table = MemTable::try_new(batches[0].schema(), vec![batches]).unwrap();
                eager.register_table(name, Arc::new(table)).unwrap();
            }
            eager
        })
        .await
        .unwrap();
        for w in crate::workloads::matrix() {
            let expected = eager.sql(w.sql).await.unwrap().collect().await.unwrap();
            let actual = oracle
                .execute(w.sql, w.compare)
                .await
                .unwrap_or_else(|e| panic!("{}: {e}", w.id));
            assert_eq!(
                actual.digest,
                digest(&expected, w.compare).unwrap(),
                "{}",
                w.id
            );
        }
    }

    fn batch(ids: &[i64], values: &[Option<f64>]) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("v", DataType::Float64, true),
            ])),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(Float64Array::from(values.to_vec())),
            ],
        )
        .unwrap()
    }

    #[test]
    fn multisets_ignore_order_and_sequences_do_not() {
        let a = batch(&[1, 2, 3], &[Some(1.0), None, Some(f64::NAN)]);
        let b = batch(&[3, 1, 2], &[Some(f64::NAN), Some(1.0), None]);
        let split = [
            batch(&[3], &[Some(f64::NAN)]),
            batch(&[1, 2], &[Some(1.0), None]),
        ];
        let m = |batches: &[RecordBatch]| digest(batches, Compare::Multiset).unwrap();
        let s = |batches: &[RecordBatch]| digest(batches, Compare::Sequence).unwrap();
        assert_eq!(m(std::slice::from_ref(&a)), m(std::slice::from_ref(&b)));
        assert_eq!(m(std::slice::from_ref(&b)), m(&split));
        assert_eq!(s(std::slice::from_ref(&b)), s(&split));
        assert_ne!(s(std::slice::from_ref(&a)), s(&[b]));
        // A changed value, a lost or a duplicated row all differ.
        assert_ne!(
            m(std::slice::from_ref(&a)),
            m(&[batch(&[1, 2, 3], &[Some(1.0), None, Some(2.0)])])
        );
        assert_ne!(
            m(std::slice::from_ref(&a)),
            m(&[batch(&[1, 2], &[Some(1.0), None])])
        );
        assert_ne!(
            m(&[a]),
            m(&[batch(
                &[1, 2, 3, 3],
                &[Some(1.0), None, Some(f64::NAN), Some(f64::NAN)]
            )])
        );
        assert_eq!(m(&[]).rows, 0);
    }

    fn one_column(column: ArrayRef) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "c",
                column.data_type().clone(),
                true,
            )])),
            vec![column],
        )
        .unwrap()
    }

    #[test]
    fn values_of_other_types_or_nulls_never_collide() {
        use arrow_array::{DictionaryArray, StringArray, StringViewArray};
        for how in [Compare::Multiset, Compare::Sequence] {
            let d = |b: RecordBatch| digest(&[b], how).unwrap();
            // An integer and the string of its digits.
            let int = d(one_column(Arc::new(Int64Array::from(vec![1, 22]))));
            let text = d(one_column(Arc::new(StringArray::from(vec!["1", "22"]))));
            assert_eq!(compare(&int, &text), Verdict::Mismatch, "{int:?} {text:?}");
            // A null and a string that reads like a null marker.
            let null = d(one_column(Arc::new(StringArray::from(vec![None::<&str>]))));
            for marker in ["\u{0}NULL", "NULL", ""] {
                let value = d(one_column(Arc::new(StringArray::from(vec![Some(marker)]))));
                assert_eq!(compare(&null, &value), Verdict::Mismatch, "{marker:?}");
            }
            // A field separator inside a value cannot shift a column boundary.
            let two = |a: &str, b: &str| {
                d(RecordBatch::try_new(
                    Arc::new(Schema::new(vec![
                        Field::new("a", DataType::Utf8, false),
                        Field::new("b", DataType::Utf8, false),
                    ])),
                    vec![
                        Arc::new(StringArray::from(vec![a])),
                        Arc::new(StringArray::from(vec![b])),
                    ],
                )
                .unwrap())
            };
            assert_eq!(
                compare(&two("a\u{1f}b", "c"), &two("a", "b\u{1f}c")),
                Verdict::Mismatch
            );
            // Representation-only differences are the same values.
            let view = d(one_column(Arc::new(StringViewArray::from(vec!["1", "22"]))));
            let dict = d(one_column(Arc::new(
                vec!["1", "22"]
                    .into_iter()
                    .collect::<DictionaryArray<arrow_array::types::Int32Type>>(),
            )));
            assert_eq!(compare(&view, &text), Verdict::Identical);
            assert_eq!(compare(&dict, &text), Verdict::Identical);
            // A numeric type is a type: Int64 and UInt64 holding the same numbers differ.
            let unsigned = d(one_column(Arc::new(arrow_array::UInt64Array::from(vec![
                1, 22,
            ]))));
            assert_eq!(compare(&unsigned, &int), Verdict::Mismatch);
        }
    }

    #[test]
    fn an_empty_result_without_types_is_unverified_never_identical() {
        // The oracle's empty result still has its schema's types.
        let expected = digest(
            &[RecordBatch::new_empty(Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
            ])))],
            Compare::Multiset,
        )
        .unwrap();
        assert_eq!(expected.types, vec!["Int64".to_string()]);
        // An empty export: no part, so no batch and no types to check.
        let empty_export = digest(&[], Compare::Multiset).unwrap();
        assert_eq!(compare(&empty_export, &expected), Verdict::Unverified);
        assert_eq!(Verdict::Unverified.as_str(), "unverified");
        // An empty result whose types were read and agree is identical; other types are not.
        assert_eq!(compare(&expected, &expected), Verdict::Identical);
        let other = digest(
            &[RecordBatch::new_empty(Arc::new(Schema::new(vec![
                Field::new("id", DataType::Utf8, false),
            ])))],
            Compare::Multiset,
        )
        .unwrap();
        assert_eq!(compare(&other, &expected), Verdict::Mismatch);
    }
}
