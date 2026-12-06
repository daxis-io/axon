//! The DataFusion oracle and result digests.
//!
//! The oracle reads `fact` and `dim` with Delta Kernel `Scan::execute` at their pinned
//! versions (deletion vectors applied) and runs each workload's SQL in DataFusion 56. A result,
//! read back from its published manifest (every receipt, page and part verified by the
//! `axon-dist-harness` readers), is compared with it through a digest of its rows rendered as
//! Arrow display strings: a multiset digest (row count plus order-free sums of each row's
//! SHA-256) or, for a total order, a sequence digest (SHA-256 over the rows in order).
use std::sync::Arc;

use arrow_array::RecordBatch;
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

/// An order-free (multiset) or ordered (sequence) digest of a result.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct Digest {
    pub rows: u64,
    pub value: String,
}

#[derive(Default)]
struct Accumulator {
    rows: u64,
    a: u64,
    b: u64,
    x: u64,
    sequence: Sha256,
}

impl Accumulator {
    fn add(&mut self, batch: &RecordBatch) -> Result<(), Error> {
        let options = arrow_cast::display::FormatOptions::default().with_null("\u{0}NULL");
        let formatters = batch
            .columns()
            .iter()
            .map(|c| arrow_cast::display::ArrayFormatter::try_new(c.as_ref(), &options))
            .collect::<Result<Vec<_>, _>>()?;
        let mut line = String::new();
        for row in 0..batch.num_rows() {
            line.clear();
            for (i, f) in formatters.iter().enumerate() {
                if i > 0 {
                    line.push('\u{1f}');
                }
                line.push_str(&f.value(row).to_string());
            }
            let hash = Sha256::digest(line.as_bytes());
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
        let batches = self.context.sql(sql).await?.collect().await?;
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
}
