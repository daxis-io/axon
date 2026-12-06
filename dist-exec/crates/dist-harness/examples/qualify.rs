//! Synthetic local scan qualification. Flags: --files N --rows N --row-group N --width N
//! --keys N --partitions N.
//!
//! Workloads: 1 `grouped` (16 buckets, contract v1), 2 `wide` (rows, v1), 3 `high-cardinality`
//! (GROUP BY `key` with `--keys` distinct values, COUNT(*), COUNT(DISTINCT item), SUM(id); contract
//! v2 hash-partitioned into `--partitions` reducers, plus the same query with one partition),
//! printing every partition's peak groups and distinct values.
mod qualify_support;

use arrow_array::RecordBatch;
use axon_dist_harness::{run_query, HarnessOptions};
use datafusion::{datasource::MemTable, prelude::SessionContext};
use delta_kernel::{engine::arrow_data::ArrowEngineData, Snapshot};
use delta_kernel_default_engine::{storage::store_from_url, DefaultEngineBuilder};
use qualify_support::{
    grouped_or_wide, high_cardinality, rows, write_table, FILES, ROWS_PER_FILE, ROW_GROUP, WIDTH,
};
use std::{sync::Arc, time::Instant};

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
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let files = option("--files", FILES);
    let rows_per_file = option("--rows", ROWS_PER_FILE);
    let row_group = option("--row-group", ROW_GROUP);
    let width = option("--width", WIDTH);
    let keys = option("--keys", (files * rows_per_file / 2).max(1));
    let partitions = option("--partitions", 8);
    assert!(files > 0 && rows_per_file > 1 && row_group > 0 && row_group < rows_per_file);
    assert!(keys > 0 && (1..=4096).contains(&partitions));
    let dir = tempfile::tempdir()?;
    let uri = format!("file://{}/", dir.path().canonicalize()?.display());
    write_table(
        dir.path(),
        &uri,
        files,
        rows_per_file,
        row_group,
        width,
        keys,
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
        let request = grouped_or_wide(grouped);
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
    for p in [1, partitions as u32] {
        let request = high_cardinality(p);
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
