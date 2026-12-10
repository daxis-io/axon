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
use arrow_schema::DataType;
use axon_front_door::ManifestRefV1;
use axon_object_commit::CommitStore;
use axon_scan_task::v3::OutputRootV3;
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::Snapshot;
use delta_kernel_default_engine::DefaultEngineBuilder;
use object_store::ObjectStore;
use sha2::{Digest as _, Sha256};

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

/// `fact` and `dim` registered for the oracle's SQL.
pub struct Oracle {
    context: SessionContext,
}

async fn scan(
    store: Arc<dyn ObjectStore>,
    uri: &str,
    version: u64,
) -> Result<Vec<RecordBatch>, Error> {
    let engine = Arc::new(DefaultEngineBuilder::new(store).build());
    let snapshot = Snapshot::builder_for(uri)
        .at_version(version)
        .build(engine.as_ref())?;
    let batches = snapshot
        .scan_builder()
        .build()?
        .execute(engine)?
        .map(|d| -> Result<RecordBatch, Error> {
            Ok(RecordBatch::from(*ArrowEngineData::try_from_engine_data(
                d?,
            )?))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(batches)
}

impl Oracle {
    pub async fn new(
        store: Arc<dyn ObjectStore>,
        tables: &[(&str, &str, u64)],
    ) -> Result<Self, Error> {
        let context = SessionContext::new();
        for (name, uri, version) in tables {
            let batches = scan(store.clone(), uri, *version).await?;
            let schema = batches.first().ok_or("an empty table")?.schema();
            context.register_table(*name, Arc::new(MemTable::try_new(schema, vec![batches])?))?;
        }
        Ok(Self { context })
    }

    pub async fn expected(&self, sql: &str, compare: Compare) -> Result<Digest, Error> {
        let frame = self.context.sql(sql).await?;
        let schema = frame.schema().as_arrow().clone();
        let mut batches = frame.collect().await?;
        if batches.is_empty() {
            // No rows: the result's types still come from its schema.
            batches.push(RecordBatch::new_empty(Arc::new(schema)));
        }
        digest(&batches, compare)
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
