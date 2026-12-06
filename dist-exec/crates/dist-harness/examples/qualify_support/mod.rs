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
