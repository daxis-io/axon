use std::sync::Arc;

use arrow_array::{
    builder::{BinaryBuilder, Int32Builder, ListBuilder, MapBuilder, StringBuilder},
    ArrayRef, Decimal128Array, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
    StructArray, TimestampMicrosecondArray,
};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field, FieldRef, Schema, TimeUnit};
use delta_kernel::{engine::arrow_conversion::TryIntoKernel, schema::StructType};
use parquet::{arrow::PARQUET_FIELD_ID_META_KEY, file::properties::WriterProperties};
use serde_json::{json, Value};

use crate::{Config, Encoding, Mapping, Partition, Result, Shape, Skew};

const WIDE_COLUMNS: usize = 96;
pub(crate) const DECIMAL_SCALE: i8 = 4;
const DECIMAL_PRECISION: u8 = 28;
const DECIMAL_BASE: i128 = 10_i128.pow(25);
const LABELS: [&str; 4] = ["idle", "active", "complete", "retry"];
const REGIONS: [&str; 4] = ["north", "south", "east", "west"];

pub(crate) fn mix(mut n: u64) -> u64 {
    n = (n ^ (n >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    n = (n ^ (n >> 27)).wrapping_mul(0x94d049bb133111eb);
    n ^ (n >> 31)
}

pub(crate) struct Layout {
    pub(crate) logical: Arc<Schema>,
    pub(crate) physical: Arc<Schema>,
    pub(crate) delta: Value,
    pub(crate) max_field_id: u64,
    pub(crate) data_columns: Vec<usize>,
}

impl Layout {
    pub(crate) fn new(config: &Config) -> Result<Self> {
        use DataType::*;
        let mut fields = vec![
            Field::new("id", Int64, false),
            Field::new("bucket", Int64, false),
            Field::new("region", Utf8, false),
            Field::new("key", Int64, false),
            Field::new("item", Int64, true),
            Field::new(
                "event_ts",
                Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
            Field::new("reading", Float64, true),
            Field::new("amount", Decimal128(DECIMAL_PRECISION, DECIMAL_SCALE), true),
            Field::new("label", Utf8, true),
            Field::new("payload", Binary, false),
        ];
        match config.shape {
            Shape::Narrow => {}
            Shape::Wide => fields.extend(
                (0..WIDE_COLUMNS).map(|i| Field::new(format!("feature_{i:03}"), Int64, true)),
            ),
            Shape::Nested => {
                fields.extend([
                    Field::new(
                        "detail",
                        Struct(
                            vec![
                                Field::new("score", Int32, true),
                                Field::new("label", Utf8, true),
                            ]
                            .into(),
                        ),
                        true,
                    ),
                    Field::new_list("samples", Field::new("item", Int32, true), true),
                    Field::new(
                        "attributes",
                        Map(
                            Arc::new(Field::new(
                                "entries",
                                Struct(
                                    vec![
                                        Field::new(Field::MAP_KEY_FIELD_DEFAULT_NAME, Utf8, false),
                                        Field::new(
                                            Field::MAP_VALUE_FIELD_DEFAULT_NAME,
                                            Int32,
                                            true,
                                        ),
                                    ]
                                    .into(),
                                ),
                                false,
                            )),
                            false,
                        ),
                        true,
                    ),
                ]);
            }
        }
        let logical = Arc::new(Schema::new(fields));
        let schema: StructType = logical.as_ref().try_into_kernel()?;
        let mut delta = serde_json::to_value(schema)?;
        let mut max_field_id = 0;
        let physical = if config.mapping == Mapping::None {
            logical.clone()
        } else {
            let fields = logical
                .fields()
                .iter()
                .zip(
                    delta["fields"]
                        .as_array_mut()
                        .expect("kernel serializes a struct's fields"),
                )
                .map(|(field, delta)| map_field(field, delta, &mut max_field_id))
                .collect::<Vec<_>>();
            Arc::new(Schema::new(fields))
        };
        let data_columns = logical
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, field)| {
                !config
                    .partition_by
                    .iter()
                    .any(|p| p.column() == field.name())
            })
            .map(|(i, _)| i)
            .collect();
        Ok(Self {
            logical,
            physical,
            delta,
            max_field_id,
            data_columns,
        })
    }

    pub(crate) fn partitions(&self, config: &Config, file: u64) -> (String, Value) {
        let mut path = String::new();
        let mut values = serde_json::Map::new();
        for partition in &config.partition_by {
            let idx = self
                .logical
                .index_of(partition.column())
                .expect("supported partition column");
            let physical = self.physical.field(idx).name();
            let value = match partition {
                Partition::Bucket => (file % 16).to_string(),
                Partition::Region => REGIONS[(file
                    / if config.partition_by.contains(&Partition::Bucket) {
                        16
                    } else {
                        1
                    }) as usize
                    % REGIONS.len()]
                .to_string(),
            };
            path.push_str(&format!("{physical}={value}/"));
            values.insert(physical.clone(), json!(value));
        }
        (path, Value::Object(values))
    }

    pub(crate) fn parquet_schema(&self) -> Result<Arc<Schema>> {
        Ok(Arc::new(self.physical.project(&self.data_columns)?))
    }
}

fn map_field(field: &FieldRef, delta: &mut Value, id: &mut u64) -> FieldRef {
    *id += 1;
    let col_id = *id;
    let name = format!("col-{col_id:03}");
    delta["metadata"] =
        json!({"delta.columnMapping.id": col_id, "delta.columnMapping.physicalName": name});
    let data_type = match field.data_type() {
        DataType::Struct(fields) => {
            let nested = delta["type"]["fields"]
                .as_array_mut()
                .expect("kernel serializes a nested struct's fields");
            DataType::Struct(
                fields
                    .iter()
                    .zip(nested)
                    .map(|(field, value)| map_field(field, value, id))
                    .collect(),
            )
        }
        data_type => data_type.clone(),
    };
    Arc::new(
        field
            .as_ref()
            .clone()
            .with_name(name)
            .with_data_type(data_type)
            .with_metadata([(PARQUET_FIELD_ID_META_KEY.to_string(), col_id.to_string())]),
    )
}

pub(crate) fn parquet_properties(config: &Config) -> WriterProperties {
    WriterProperties::builder()
        .set_created_by("axon-dist-datagen".into())
        .set_max_row_group_row_count(Some(config.row_group_rows))
        .set_compression(match config.encoding {
            Encoding::Uncompressed => parquet::basic::Compression::UNCOMPRESSED,
            Encoding::Snappy => parquet::basic::Compression::SNAPPY,
        })
        .set_dictionary_enabled(config.encoding == Encoding::Snappy)
        .set_key_value_metadata(None)
        .build()
}

fn sampled(value: u64, percent: u8) -> bool {
    value % 100 < u64::from(percent)
}

pub(crate) struct Rows<'a> {
    pub(crate) config: &'a Config,
    pub(crate) layout: &'a Layout,
    pub(crate) zipf_cdf: Vec<u64>,
}

impl<'a> Rows<'a> {
    pub(crate) fn new(config: &'a Config, layout: &'a Layout) -> Self {
        // An integer CDF for 256 keys with weights proportional to 1/rank.
        let zipf_cdf = (1..=256)
            .scan(0, |sum, rank| {
                *sum += 1_000_000 / rank;
                Some(*sum)
            })
            .collect();
        Self {
            config,
            layout,
            zipf_cdf,
        }
    }

    pub(crate) fn batch(&self, first: u64, len: usize, partitions: &Value) -> Result<RecordBatch> {
        let config = self.config;
        let random: Vec<u64> = (first..first + len as u64)
            .map(|id| mix(id ^ config.seed ^ 0x9e3779b97f4a7c15))
            .collect();
        let keep = |domain| {
            random
                .iter()
                .map(move |&r| !sampled(mix(r ^ domain), config.null_percent))
        };
        let partition = |i| {
            partitions
                .get(self.layout.physical.field(i).name())
                .and_then(Value::as_str)
        };
        let bucket = partition(1).map(str::parse::<i64>).transpose()?;
        let region = partition(2);
        let ids = Int64Array::from_iter_values((first..first + len as u64).map(|id| id as i64));
        let buckets =
            Int64Array::from_iter_values(random.iter().map(|r| bucket.unwrap_or((r % 16) as i64)));
        let regions = StringArray::from_iter_values(
            random
                .iter()
                .map(|r| region.unwrap_or(REGIONS[((r >> 5) as usize) % REGIONS.len()])),
        );
        let keys = Int64Array::from_iter_values(random.iter().map(|&r| {
            let r = mix(r ^ 64);
            match config.skew {
                Skew::Uniform => (r % 256) as i64,
                Skew::Zipf => {
                    let rank = r % self.zipf_cdf[255];
                    self.zipf_cdf.partition_point(|&end| end <= rank) as i64
                }
            }
        }));
        let item = Int64Array::from_iter(
            random
                .iter()
                .zip(keep(1))
                .map(|(r, ok)| ok.then_some((r % 97) as i64)),
        );
        let ts =
            TimestampMicrosecondArray::from_iter(random.iter().zip(keep(2)).map(|(r, ok)| {
                ok.then_some(1_704_067_200_000_000 + (r % 31_536_000_000_000) as i64)
            }))
            .with_timezone("UTC");
        let reading = Float64Array::from_iter(random.iter().zip(keep(3)).map(|(&r, ok)| {
            ok.then(|| match (config.float_edges, r % 101) {
                (true, 0) => f64::NAN,
                (true, 1) => -0.0,
                _ => ((r % 201) as i64 - 100) as f64,
            })
        }));
        let amount = Decimal128Array::from_iter(
            random
                .iter()
                .zip(keep(4))
                .map(|(r, ok)| ok.then_some(DECIMAL_BASE + i128::from(*r % 100_000) - 50_000)),
        )
        .with_precision_and_scale(DECIMAL_PRECISION, DECIMAL_SCALE)?;
        let label = StringArray::from_iter(
            random
                .iter()
                .zip(keep(5))
                .map(|(r, ok)| ok.then_some(LABELS[(r >> 9) as usize % LABELS.len()])),
        );
        let mut payload = BinaryBuilder::with_capacity(len, len * config.payload_bytes);
        let mut bytes = vec![0; config.payload_bytes];
        for &r in &random {
            for (lane, chunk) in bytes.chunks_mut(8).enumerate() {
                chunk.copy_from_slice(
                    &mix(r.wrapping_add((lane as u64).wrapping_mul(0x9e3779b97f4a7c15)))
                        .to_le_bytes()[..chunk.len()],
                );
            }
            payload.append_value(&bytes);
        }
        let mut cols: Vec<ArrayRef> = vec![
            Arc::new(ids),
            Arc::new(buckets),
            Arc::new(regions),
            Arc::new(keys),
            Arc::new(item),
            Arc::new(ts),
            Arc::new(reading),
            Arc::new(amount),
            Arc::new(label),
            Arc::new(payload.finish()),
        ];
        match config.shape {
            Shape::Narrow => {}
            Shape::Wide => cols.extend((0..WIDE_COLUMNS as u64).map(|i| {
                Arc::new(Int64Array::from_iter(random.iter().zip(keep(i + 100)).map(
                    |(&r, ok)| ok.then(|| (mix(r ^ i) % 2_000_001) as i64 - 1_000_000),
                ))) as ArrayRef
            })),
            Shape::Nested => {
                let DataType::Struct(fields) = self.layout.physical.field(10).data_type() else {
                    unreachable!("detail is a struct")
                };
                cols.push(Arc::new(StructArray::try_new(
                    fields.clone(),
                    vec![
                        Arc::new(Int32Array::from_iter(
                            random
                                .iter()
                                .zip(keep(6))
                                .map(|(r, ok)| ok.then_some((r % 101) as i32)),
                        )),
                        Arc::new(StringArray::from_iter(random.iter().zip(keep(7)).map(
                            |(r, ok)| ok.then_some(LABELS[(r >> 9) as usize % LABELS.len()]),
                        ))),
                    ],
                    Some(NullBuffer::from_iter(keep(8))),
                )?));
                let mut list = ListBuilder::new(Int32Builder::new());
                let mut map = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
                for ((&r, list_ok), map_ok) in random.iter().zip(keep(9)).zip(keep(10)) {
                    if list_ok {
                        for i in 0..r % 4 {
                            list.values().append_value(((r >> i) % 101) as i32);
                        }
                    }
                    list.append(list_ok);
                    if map_ok {
                        map.keys().append_value("score");
                        map.values().append_value((r % 101) as i32);
                        if r & 1 == 0 {
                            map.keys().append_value("bonus");
                            map.values().append_null();
                        }
                    }
                    map.append(map_ok)?;
                }
                cols.extend([Arc::new(list.finish()) as ArrayRef, Arc::new(map.finish())]);
            }
        }
        Ok(RecordBatch::try_new(self.layout.physical.clone(), cols)?)
    }
}
