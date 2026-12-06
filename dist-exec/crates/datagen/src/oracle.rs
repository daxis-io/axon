use std::collections::BTreeMap;

use arrow_array::{Array, Decimal128Array, Float64Array, Int64Array, RecordBatch, StringArray};
use roaring::RoaringTreemap;
use serde::{Deserialize, Serialize};

use crate::{rows::DECIMAL_SCALE, Config};

pub const MANIFEST_NAME: &str = "datagen-manifest.json";

#[derive(Debug, Serialize, Deserialize)]
pub struct Manifest {
    pub format_version: u32,
    pub seed: u64,
    pub config: Config,
    pub snapshot_version: u64,
    pub physical_rows: u64,
    pub live_rows: u64,
    pub parquet_bytes: u64,
    pub files: Vec<DataFile>,
    pub removed_files: Vec<DataFile>,
    pub columns: BTreeMap<String, Column>,
    pub group_by_bucket: BTreeMap<i64, Group>,
    pub group_by_key: BTreeMap<i64, Group>,
    pub group_by_region: BTreeMap<String, Group>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DataFile {
    pub path: String,
    pub parquet_bytes: u64,
    pub rows: u64,
    pub deleted_rows: u64,
    pub dv_storage: Option<char>,
    pub dv_path: Option<String>,
    pub partition_values: BTreeMap<String, String>,
}

#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Group {
    pub count: u64,
    pub sum_id: i64,
}

#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Column {
    pub count: u64,
    pub null_count: u64,
    pub sum: Option<String>,
    pub min: Option<String>,
    pub max: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nan_count: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub negative_zero_count: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finite_sum: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finite_min: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finite_max: Option<String>,
}

#[derive(Default)]
struct Range<T> {
    min: Option<T>,
    max: Option<T>,
    sum: T,
}

impl<T: Copy + std::ops::AddAssign> Range<T> {
    fn add(&mut self, value: T, cmp: impl Fn(&T, &T) -> std::cmp::Ordering) {
        self.sum += value;
        if self.min.is_none_or(|min| cmp(&value, &min).is_lt()) {
            self.min = Some(value);
        }
        if self.max.is_none_or(|max| cmp(&value, &max).is_gt()) {
            self.max = Some(value);
        }
    }

    fn finish(self, column: &mut Column, format: impl Fn(T) -> String) {
        column.sum = self.min.map(|_| format(self.sum));
        column.min = self.min.map(&format);
        column.max = self.max.map(format);
    }
}

#[derive(Default)]
struct Accumulator {
    column: Column,
    exact: Range<i128>,
    float: Range<f64>,
    finite: Range<f64>,
}

#[derive(Default)]
pub(crate) struct Oracle {
    columns: BTreeMap<String, Accumulator>,
    pub(crate) buckets: BTreeMap<i64, Group>,
    pub(crate) keys: BTreeMap<i64, Group>,
    pub(crate) regions: BTreeMap<String, Group>,
    pub(crate) live_rows: u64,
}

fn group(group: &mut Group, id: i64) {
    group.count += 1;
    group.sum_id += id;
}

impl Oracle {
    pub(crate) fn add(
        &mut self,
        logical: &arrow_schema::Schema,
        batch: &RecordBatch,
        offset: u64,
        dv: &RoaringTreemap,
    ) {
        let live: Vec<_> = (0..batch.num_rows())
            .filter(|&pos| !dv.contains(offset + pos as u64))
            .collect();
        self.live_rows += live.len() as u64;
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id is int64");
        let buckets = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("bucket is int64");
        let regions = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("region is utf8");
        let keys = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("key is int64");
        for &pos in &live {
            let id = ids.value(pos);
            group(self.buckets.entry(buckets.value(pos)).or_default(), id);
            group(self.keys.entry(keys.value(pos)).or_default(), id);
            let entry = match self.regions.get_mut(regions.value(pos)) {
                Some(entry) => entry,
                None => self
                    .regions
                    .entry(regions.value(pos).to_owned())
                    .or_default(),
            };
            group(entry, id);
        }

        for (field, array) in logical.fields().iter().zip(batch.columns()) {
            let acc = self.columns.entry(field.name().clone()).or_default();
            let nulls = if array.null_count() == 0 {
                0
            } else {
                live.iter().filter(|&&pos| array.is_null(pos)).count() as u64
            };
            acc.column.count += live.len() as u64 - nulls;
            acc.column.null_count += nulls;
            if let Some(ints) = array.as_any().downcast_ref::<Int64Array>() {
                for &pos in live.iter().filter(|&&pos| ints.is_valid(pos)) {
                    acc.exact.add(i128::from(ints.value(pos)), i128::cmp);
                }
            } else if let Some(decimals) = array.as_any().downcast_ref::<Decimal128Array>() {
                for &pos in live.iter().filter(|&&pos| decimals.is_valid(pos)) {
                    acc.exact.add(decimals.value(pos), i128::cmp);
                }
            } else if let Some(floats) = array.as_any().downcast_ref::<Float64Array>() {
                let nans = acc.column.nan_count.get_or_insert(0);
                let negative_zeros = acc.column.negative_zero_count.get_or_insert(0);
                for &pos in live.iter().filter(|&&pos| floats.is_valid(pos)) {
                    let value = floats.value(pos);
                    *nans += u64::from(value.is_nan());
                    *negative_zeros += u64::from(value.to_bits() == (-0_f64).to_bits());
                    acc.float.add(value, f64::total_cmp);
                    if value.is_finite() {
                        acc.finite.add(value, f64::total_cmp);
                    }
                }
            }
        }
    }

    pub(crate) fn columns(&mut self) -> BTreeMap<String, Column> {
        std::mem::take(&mut self.columns)
            .into_iter()
            .map(|(name, mut acc)| {
                if acc.column.nan_count.is_some() {
                    acc.column.finite_sum = acc.finite.min.map(|_| acc.finite.sum.to_string());
                    acc.column.finite_min = acc.finite.min.map(|x| x.to_string());
                    acc.column.finite_max = acc.finite.max.map(|x| x.to_string());
                    acc.float.finish(&mut acc.column, |value| value.to_string());
                } else if name == "amount" {
                    acc.exact.finish(&mut acc.column, |value| {
                        let divisor = 10_u128.pow(DECIMAL_SCALE as u32);
                        let magnitude = value.unsigned_abs();
                        let sign = if value < 0 { "-" } else { "" };
                        format!(
                            "{sign}{}.{:0width$}",
                            magnitude / divisor,
                            magnitude % divisor,
                            width = DECIMAL_SCALE as usize
                        )
                    });
                } else {
                    acc.exact.finish(&mut acc.column, |value| value.to_string());
                }
                (name, acc.column)
            })
            .collect()
    }
}
