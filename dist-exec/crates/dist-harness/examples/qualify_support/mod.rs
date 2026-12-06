use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use axon_scan_coordinator::ScanRequest;
use axon_scan_task::{AggFuncV2, AggSpecV2, PartialAggSpecV2, TaskLimitsV2};
use delta_kernel::actions::deletion_vector_writer::{
    KernelDeletionVector, StreamingDeletionVectorWriter,
};
use parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
use serde_json::json;
use std::{fs, path::Path, sync::Arc};

pub const FILES: usize = 4;
pub const ROWS_PER_FILE: usize = 1000;
pub const ROW_GROUP: usize = 250;
pub const WIDTH: usize = 128;

pub fn rows(batches: &[RecordBatch]) -> Vec<Vec<String>> {
    let mut out = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            out.push(
                batch
                    .columns()
                    .iter()
                    .map(|col| {
                        arrow_cast::display::array_value_to_string(col.as_ref(), row).unwrap()
                    })
                    .collect(),
            );
        }
    }
    out.sort();
    out
}
pub fn write_table(
    dir: &Path,
    uri: &str,
    files: usize,
    rows_per_file: usize,
    row_group: usize,
    width: usize,
    keys: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    fs::create_dir_all(dir.join("_delta_log"))?;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("bucket", DataType::Int64, true),
        Field::new("payload", DataType::Utf8, true),
        Field::new("key", DataType::Int64, true),
        Field::new("item", DataType::Int64, true),
    ]));
    let mut bytes = Vec::new();
    let mut writer = StreamingDeletionVectorWriter::new(&mut bytes);
    let mut dv = KernelDeletionVector::new();
    dv.add_deleted_row_indexes([0u64, row_group as u64, (rows_per_file - 1) as u64]);
    let desc = writer.write_deletion_vector(dv)?;
    writer.finalize()?;
    fs::write(dir.join("dv.bin"), bytes)?;
    let dv = json!({"storageType":"p", "pathOrInlineDv":format!("{uri}dv.bin"), "offset":desc.offset, "sizeInBytes":desc.size_in_bytes, "cardinality":desc.cardinality});
    let schema_json = json!({"type":"struct","fields":[{"name":"id","type":"long","nullable":true,"metadata":{}},{"name":"bucket","type":"long","nullable":true,"metadata":{}},{"name":"payload","type":"string","nullable":true,"metadata":{}},{"name":"key","type":"long","nullable":true,"metadata":{}},{"name":"item","type":"long","nullable":true,"metadata":{}}]}).to_string();
    let mut actions = vec![
        json!({"protocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["deletionVectors"],"writerFeatures":["deletionVectors"]}}),
        json!({"metaData":{"id":"qualify","format":{"provider":"parquet","options":{}},"schemaString":schema_json,"partitionColumns":[],"configuration":{"delta.enableDeletionVectors":"true"}}}),
    ];
    for file in 0..files {
        let path = format!("part-{file:05}.parquet");
        let ids: Vec<i64> = (0..rows_per_file)
            .map(|row| (file * rows_per_file + row) as i64)
            .collect();
        let buckets: Vec<i64> = ids.iter().map(|id| id % 16).collect();
        let text = "x".repeat(width);
        let values: Vec<String> = ids.iter().map(|id| format!("{id}-{text}")).collect();
        // A scattered key so each key's rows land in different tasks, and a small item domain.
        let key: Vec<i64> = ids
            .iter()
            .map(|id| id.wrapping_mul(7_919) % keys as i64)
            .collect();
        let item: Vec<Option<i64>> = ids
            .iter()
            .map(|id| (id % 11 != 0).then_some(id % 97))
            .collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(Int64Array::from(buckets)),
                Arc::new(StringArray::from(values)),
                Arc::new(Int64Array::from(key)),
                Arc::new(Int64Array::from(item)),
            ],
        )?;
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(row_group))
            .build();
        let mut writer = ArrowWriter::try_new(
            fs::File::create(dir.join(&path))?,
            schema.clone(),
            Some(props),
        )?;
        writer.write(&batch)?;
        writer.close()?;
        let mut add = json!({"path":path,"partitionValues":{},"size":fs::metadata(dir.join(&path))?.len(),"modificationTime":0,"dataChange":true,"stats":json!({"numRecords":rows_per_file}).to_string()});
        if file % 2 == 0 {
            add["deletionVector"] = dv.clone();
        }
        actions.push(json!({"add":add}));
    }
    fs::write(
        dir.join("_delta_log/00000000000000000000.json"),
        actions
            .iter()
            .map(|a| a.to_string())
            .collect::<Vec<_>>()
            .join("\n")
            + "\n",
    )?;
    Ok(())
}

pub fn grouped_or_wide(grouped: bool) -> ScanRequest {
    let aggregate = grouped.then(|| PartialAggSpecV2 {
        group_by: vec!["bucket".into()],
        aggs: vec![
            AggSpecV2 {
                func: AggFuncV2::CountStar,
                column: None,
                alias: "n".into(),
            },
            AggSpecV2 {
                func: AggFuncV2::Sum,
                column: Some("id".into()),
                alias: "s".into(),
            },
        ],
    });
    ScanRequest {
        query_id: format!("qualify-{grouped}"),
        snapshot_version: None,
        projection: if grouped {
            vec!["id".into(), "bucket".into()]
        } else {
            vec!["id".into(), "bucket".into(), "payload".into()]
        },
        predicate: None,
        aggregate,
        limits: TaskLimitsV2 {
            max_buffered_bytes: 64 << 20,
            max_groups: 10_000,
            max_output_bytes: 256 << 20,
            deadline_ms: 60_000,
            max_distinct_values: 1 << 20,
        },
        output_partitions: None,
        target_task_bytes: 1,
    }
}

pub fn high_cardinality(p: u32) -> ScanRequest {
    let aggregate = PartialAggSpecV2 {
        group_by: vec!["key".into()],
        aggs: [
            (AggFuncV2::CountStar, None, "n"),
            (AggFuncV2::CountDistinct, Some("item"), "d"),
            (AggFuncV2::Sum, Some("id"), "s"),
        ]
        .into_iter()
        .map(|(func, column, alias)| AggSpecV2 {
            func,
            column: column.map(str::to_string),
            alias: alias.into(),
        })
        .collect(),
    };
    ScanRequest {
        query_id: format!("qualify-high-cardinality-{p}"),
        snapshot_version: None,
        projection: vec!["id".into(), "key".into(), "item".into()],
        predicate: None,
        aggregate: Some(aggregate),
        limits: TaskLimitsV2 {
            max_buffered_bytes: 64 << 20,
            max_groups: 1 << 24,
            max_output_bytes: 1 << 30,
            deadline_ms: 600_000,
            max_distinct_values: 1 << 26,
        },
        output_partitions: Some(p),
        target_task_bytes: 1,
    }
}

/// A deletion-vector-free table for export memory measurements: `id`, `bucket` (`id % 16`) and
/// a 48-character hexadecimal `payload` derived from `id` with SplitMix64, so it neither
/// compresses away nor dictionary-encodes and parts reach their byte target.
pub fn write_export_table(
    dir: &Path,
    files: usize,
    rows_per_file: usize,
    row_group: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    fn splitmix(mut x: u64) -> u64 {
        x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        x ^ (x >> 31)
    }
    fs::create_dir_all(dir.join("_delta_log"))?;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("bucket", DataType::Int64, true),
        Field::new("payload", DataType::Utf8, true),
    ]));
    let schema_json = json!({"type":"struct","fields":[{"name":"id","type":"long","nullable":true,"metadata":{}},{"name":"bucket","type":"long","nullable":true,"metadata":{}},{"name":"payload","type":"string","nullable":true,"metadata":{}}]}).to_string();
    let mut actions = vec![
        json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}),
        json!({"metaData":{"id":"export","format":{"provider":"parquet","options":{}},"schemaString":schema_json,"partitionColumns":[],"configuration":{}}}),
    ];
    for file in 0..files {
        let path = format!("part-{file:05}.parquet");
        let ids: Vec<i64> = (0..rows_per_file)
            .map(|row| (file * rows_per_file + row) as i64)
            .collect();
        let payload: Vec<String> = ids
            .iter()
            .map(|id| {
                let a = splitmix(*id as u64);
                let b = splitmix(a);
                let c = splitmix(b);
                format!("{a:016x}{b:016x}{c:016x}")
            })
            .collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(ids.clone())),
                Arc::new(Int64Array::from_iter_values(ids.iter().map(|id| id % 16))),
                Arc::new(StringArray::from(payload)),
            ],
        )?;
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(row_group))
            .build();
        let mut writer = ArrowWriter::try_new(
            fs::File::create(dir.join(&path))?,
            schema.clone(),
            Some(props),
        )?;
        writer.write(&batch)?;
        writer.close()?;
        actions.push(json!({"add":{"path":path,"partitionValues":{},"size":fs::metadata(dir.join(&path))?.len(),"modificationTime":0,"dataChange":true,"stats":json!({"numRecords":rows_per_file}).to_string()}}));
    }
    fs::write(
        dir.join("_delta_log/00000000000000000000.json"),
        actions
            .iter()
            .map(|a| a.to_string())
            .collect::<Vec<_>>()
            .join("\n")
            + "\n",
    )?;
    Ok(())
}

/// Workload 4: a row scan of `projection` for export (no aggregate).
pub fn export_request(query_id: &str, projection: &[&str], target_task_bytes: u64) -> ScanRequest {
    ScanRequest {
        query_id: query_id.into(),
        snapshot_version: None,
        projection: projection.iter().map(|c| c.to_string()).collect(),
        predicate: None,
        aggregate: None,
        limits: TaskLimitsV2 {
            max_buffered_bytes: 64 << 20,
            max_groups: 1,
            max_output_bytes: 1,
            deadline_ms: 600_000,
            max_distinct_values: 1,
        },
        output_partitions: None,
        target_task_bytes,
    }
}

/// Column partitioning by `column`, or `axon-key-hash-v1` partitioning into `n` partitions.
pub fn export_partitioning(
    column: &str,
    hash_partitions: Option<u32>,
) -> axon_scan_task::v3::PartitioningSpecV3 {
    use axon_scan_task::v3::{PartitionSchemeV3, PartitioningSpecV3, PARTITIONING_VERSION_V3};
    PartitioningSpecV3 {
        version: PARTITIONING_VERSION_V3,
        scheme: match hash_partitions {
            None => PartitionSchemeV3::Columns {
                columns: vec![column.into()],
            },
            Some(n) => PartitionSchemeV3::Hash {
                hash: axon_scan_task::KeyHashV2::AxonKeyHashV1,
                columns: vec![column.into()],
                num_partitions: n,
            },
        },
    }
}

/// Reads a published export back (every part verified) and renders its rows like [`rows`].
pub async fn export_rows(
    store: &dyn axon_object_commit::CommitStore,
    sealed: &axon_dist_harness::SealedExport,
    authorized: &axon_scan_task::v3::OutputRootV3,
) -> Result<(Vec<Vec<String>>, axon_dist_harness::export::ReadbackTotals), Box<dyn std::error::Error>>
{
    let mut batches = Vec::new();
    let totals = axon_dist_harness::read_export(store, sealed, authorized, |part| {
        let (_, decoded) =
            axon_scan_leaf::export::decode_part(part.bytes, part.entry.partition_values.as_deref())
                .map_err(|e| e.to_string())?;
        batches.extend(decoded);
        Ok(())
    })
    .await?;
    Ok((rows(&batches), totals))
}

/// One line of workload 4 counters.
pub fn export_line(s: &axon_dist_harness::ExportSummary) -> String {
    format!(
        "tasks={} leaf={} native={} parts={} rows={} bytes={} peak_sink_bytes={} max_part_bytes={} \
         peak_task_buffered={} coordinator_payload_bytes={} max_result_bytes={} attempts={} \
         invocations={} accepted={} refused={} dropped={} redelivered={} wall_ms={}",
        s.tasks,
        s.placement.leaf,
        s.placement.native,
        s.parts,
        s.rows,
        s.bytes,
        s.peak_sink_bytes,
        s.max_part_bytes,
        s.peak_task_buffered,
        s.coordinator_payload_bytes,
        s.max_result_bytes,
        s.attempts,
        s.invocations,
        s.accepted,
        s.refused,
        s.dropped,
        s.redelivered,
        s.wall.as_millis()
    )
}
