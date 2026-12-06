//! Synthetic local scan qualification. Flags: --files N --rows N --row-group N --width N
//! --keys N --partitions N.
//!
//! Workloads: 1 `grouped` (16 buckets, contract v1), 2 `wide` (rows, v1), 3 `high-cardinality`
//! (GROUP BY `key` with `--keys` distinct values, COUNT(*), COUNT(DISTINCT item), SUM(id); contract
//! v2 hash-partitioned into `--partitions` reducers, plus the same query with one partition),
//! printing every partition's peak groups and distinct values.
use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use axon_dist_harness::{run_query, HarnessOptions};
use axon_scan_coordinator::ScanRequest;
use axon_scan_task::{
    AggFuncV1, AggFuncV2, AggSpecV1, AggSpecV2, PartialAggSpecV1, PartialAggSpecV2, TaskLimitsV2,
};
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
    let keys = option("--keys", (files * rows_per_file / 2).max(1));
    let partitions = option("--partitions", 8);
    assert!(files > 0 && rows_per_file > 1 && row_group > 0 && row_group < rows_per_file);
    assert!(keys > 0 && (1..=4096).contains(&partitions));
    let dir = tempfile::tempdir()?;
    fs::create_dir(dir.path().join("_delta_log"))?;
    let uri = format!("file://{}/", dir.path().canonicalize()?.display());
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
    fs::write(dir.path().join("dv.bin"), bytes)?;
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
        let aggregate = grouped.then(|| -> axon_scan_task::PartialAggSpecV2 {
            PartialAggSpecV1 {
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
            }
            .into()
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
            limits: TaskLimitsV2 {
                max_buffered_bytes: 64 << 20,
                max_groups: 10_000,
                max_output_bytes: 256 << 20,
                deadline_ms: 60_000,
                max_distinct_values: 1 << 20,
            },
            output_partitions: None,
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

    // Workload 3: high-cardinality aggregate, hash-partitioned final aggregation (contract v2).
    let sql =
        "SELECT key, COUNT(*) AS n, COUNT(DISTINCT item) AS d, SUM(id) AS s FROM t GROUP BY key";
    let expected = context.sql(sql).await?.collect().await?;
    let groups: usize = expected.iter().map(RecordBatch::num_rows).sum();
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
    for p in [1, partitions as u32] {
        let request = ScanRequest {
            query_id: format!("qualify-high-cardinality-{p}"),
            snapshot_version: None,
            projection: vec!["id".into(), "key".into(), "item".into()],
            predicate: None,
            aggregate: Some(aggregate.clone()),
            limits: TaskLimitsV2 {
                max_buffered_bytes: 64 << 20,
                max_groups: 1 << 24,
                max_output_bytes: 1 << 30,
                deadline_ms: 600_000,
                max_distinct_values: 1 << 26,
            },
            output_partitions: Some(p),
            target_task_bytes: 1,
        };
        let start = Instant::now();
        let (actual, metrics) = run_query(&uri, request, HarnessOptions::default()).await?;
        let elapsed = start.elapsed();
        assert_eq!(rows(&[actual]), rows(&expected));
        let peak_groups: Vec<u64> = metrics.partitions.iter().map(|m| m.peak_groups).collect();
        let peak_distinct: Vec<u64> = metrics
            .partitions
            .iter()
            .map(|m| m.peak_distinct_values)
            .collect();
        println!(
            "workload=high-cardinality partitions={p} groups={groups} tasks={} bytes_fetched={} \
             peak_task_buffered={} max_partition_groups={} min_partition_groups={} \
             ideal_partition_groups={:.0} max_partition_distinct_values={} wall_ms={}",
            metrics.tasks,
            metrics.bytes_fetched,
            metrics.peak_buffered_bytes,
            peak_groups.iter().max().copied().unwrap_or(0),
            peak_groups.iter().min().copied().unwrap_or(0),
            groups as f64 / f64::from(p),
            metrics.max_partition_distinct_values(),
            elapsed.as_millis()
        );
        println!(
            "  exchange slices={} bytes={} peak_queued_slices={} peak_queued_bytes={}",
            metrics.exchange.slices,
            metrics.exchange.bytes,
            metrics.exchange.peak_queued_slices,
            metrics.exchange.peak_queued_bytes
        );
        println!("  partition_peak_groups={peak_groups:?}");
        println!("  partition_peak_distinct_values={peak_distinct:?}");
    }
    Ok(())
}
