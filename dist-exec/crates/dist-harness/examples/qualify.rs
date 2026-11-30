//! Synthetic local scan qualification. Flags: --files N --rows N --row-group N --width N.
use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use axon_dist_harness::{run_query, HarnessOptions};
use axon_scan_coordinator::ScanRequest;
use axon_scan_task::{AggFuncV1, AggSpecV1, PartialAggSpecV1, TaskLimitsV1};
use datafusion::{datasource::MemTable, prelude::SessionContext};
use delta_kernel::{
    actions::deletion_vector_writer::{KernelDeletionVector, StreamingDeletionVectorWriter},
    engine::arrow_data::ArrowEngineData,
    Snapshot,
};
use delta_kernel_default_engine::{storage::store_from_url, DefaultEngineBuilder};
use parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
use serde_json::json;
use std::{fs, sync::Arc, time::Instant};

fn option(name: &str, default: usize) -> usize {
    let args: Vec<_> = std::env::args().collect();
    args.iter()
        .position(|arg| arg == name)
        .map(|i| {
            args.get(i + 1)
                .expect("flag needs a value")
                .parse()
                .expect("numeric flag")
        })
        .unwrap_or(default)
}
fn rows(batches: &[RecordBatch]) -> Vec<Vec<String>> {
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
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let files = option("--files", 4);
    let rows_per_file = option("--rows", 1000);
    let row_group = option("--row-group", 250);
    let width = option("--width", 128);
    assert!(files > 0 && rows_per_file > 1 && row_group > 0 && row_group < rows_per_file);
    let dir = tempfile::tempdir()?;
    fs::create_dir(dir.path().join("_delta_log"))?;
    let uri = format!("file://{}/", dir.path().canonicalize()?.display());
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("bucket", DataType::Int64, true),
        Field::new("payload", DataType::Utf8, true),
    ]));
    let mut bytes = Vec::new();
    let mut writer = StreamingDeletionVectorWriter::new(&mut bytes);
    let mut dv = KernelDeletionVector::new();
    dv.add_deleted_row_indexes([0u64, row_group as u64, (rows_per_file - 1) as u64]);
    let desc = writer.write_deletion_vector(dv)?;
    writer.finalize()?;
    fs::write(dir.path().join("dv.bin"), bytes)?;
    let dv = json!({"storageType":"p", "pathOrInlineDv":format!("{uri}dv.bin"), "offset":desc.offset, "sizeInBytes":desc.size_in_bytes, "cardinality":desc.cardinality});
    let schema_json = json!({"type":"struct","fields":[{"name":"id","type":"long","nullable":true,"metadata":{}},{"name":"bucket","type":"long","nullable":true,"metadata":{}},{"name":"payload","type":"string","nullable":true,"metadata":{}}]}).to_string();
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
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(Int64Array::from(buckets)),
                Arc::new(StringArray::from(values)),
            ],
        )?;
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(row_group))
            .build();
        let mut writer = ArrowWriter::try_new(
            fs::File::create(dir.path().join(&path))?,
            schema.clone(),
            Some(props),
        )?;
        writer.write(&batch)?;
        writer.close()?;
        let mut add = json!({"path":path,"partitionValues":{},"size":fs::metadata(dir.path().join(&path))?.len(),"modificationTime":0,"dataChange":true,"stats":json!({"numRecords":rows_per_file}).to_string()});
        if file % 2 == 0 {
            add["deletionVector"] = dv.clone();
        }
        actions.push(json!({"add":add}));
    }
    fs::write(
        dir.path().join("_delta_log/00000000000000000000.json"),
        actions
            .iter()
            .map(|a| a.to_string())
            .collect::<Vec<_>>()
            .join("\n")
            + "\n",
    )?;
    let url = delta_kernel::try_parse_uri(&uri)?;
    let engine = Arc::new(DefaultEngineBuilder::new(store_from_url(&url)?).build());
    let snapshot = Snapshot::builder_for(&uri).build(engine.as_ref())?;
    let scan = snapshot.scan_builder().build()?;
    let batches: Vec<RecordBatch> = scan
        .execute(engine)?
        .map(|data| {
            ArrowEngineData::try_from_engine_data(data?).map(|data| RecordBatch::from(*data))
        })
        .collect::<Result<_, _>>()?;
    let context = SessionContext::new();
    context.register_table(
        "t",
        Arc::new(MemTable::try_new(batches[0].schema(), vec![batches])?),
    )?;
    for grouped in [true, false] {
        let sql = if grouped {
            "SELECT bucket, COUNT(*) AS n, SUM(id) AS s FROM t GROUP BY bucket"
        } else {
            "SELECT id, bucket, payload FROM t"
        };
        let expected = context.sql(sql).await?.collect().await?;
        let aggregate = grouped.then(|| PartialAggSpecV1 {
            group_by: vec!["bucket".into()],
            aggs: vec![
                AggSpecV1 {
                    func: AggFuncV1::CountStar,
                    column: None,
                    alias: "n".into(),
                },
                AggSpecV1 {
                    func: AggFuncV1::Sum,
                    column: Some("id".into()),
                    alias: "s".into(),
                },
            ],
        });
        let request = ScanRequest {
            query_id: format!("qualify-{grouped}"),
            snapshot_version: None,
            projection: if grouped {
                vec!["id".into(), "bucket".into()]
            } else {
                vec!["id".into(), "bucket".into(), "payload".into()]
            },
            predicate: None,
            aggregate,
            limits: TaskLimitsV1 {
                max_buffered_bytes: 64 << 20,
                max_groups: 10_000,
                max_output_bytes: 256 << 20,
                deadline_ms: 60_000,
            },
            target_task_bytes: 1,
        };
        let plan = axon_scan_coordinator::plan_scan(&uri, request.clone()).await?;
        assert!(plan.stats.split_files > 0, "the DV must span tasks");
        let start = Instant::now();
        let (actual, metrics) = run_query(&uri, request, HarnessOptions::default()).await?;
        let elapsed = start.elapsed();
        assert_eq!(rows(&[actual]), rows(&expected));
        println!(
            "workload={} tasks={} bytes_fetched={} peak_task_buffered={} wall_ms={}",
            if grouped { "grouped" } else { "wide" },
            metrics.tasks,
            metrics.bytes_fetched,
            metrics.peak_buffered_bytes,
            elapsed.as_millis()
        );
    }
    Ok(())
}
