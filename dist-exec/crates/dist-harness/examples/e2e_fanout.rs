//! Invoked by scripts/e2e-fanout.sh. Generate the same table as `qualify`, then run its
//! workloads over HTTP and against the in-process executor at the same pinned snapshot.
mod qualify_support;

use axon_dist_harness::{run_query_with_store, Executor, HarnessOptions};
use axon_leaf_client::LeafClient;
use object_store::local::LocalFileSystem;
use qualify_support::{
    grouped_or_wide, high_cardinality, rows, write_table, FILES, ROWS_PER_FILE, ROW_GROUP, WIDTH,
};
use std::{path::Path, sync::Arc, time::Instant};

const URI: &str = "s3://tables/qualify/";

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let (store_root, leaf_a, leaf_b, native) = match args.as_slice() {
        [mode, root] if mode == "generate" => {
            return write_table(
                &Path::new(root).join("qualify"),
                URI,
                FILES,
                ROWS_PER_FILE,
                ROW_GROUP,
                WIDTH,
                FILES * ROWS_PER_FILE / 2,
            );
        }
        [mode, root, leaf_a, leaf_b, native] if mode == "run" => (root, leaf_a, leaf_b, native),
        _ => {
            return Err(
                "expected generate STORE_ROOT or run STORE_ROOT LEAF_A LEAF_B NATIVE".into(),
            )
        }
    };
    let secret = std::env::var("LEAF_SHARED_SECRET")?;
    let leaf_pool = Arc::new(LeafClient::new(
        vec![leaf_a.clone(), leaf_b.clone()],
        secret.clone(),
        1,
    )?);
    let native_pool = Arc::new(LeafClient::new(vec![native.clone()], secret, 2)?);
    let options = HarnessOptions {
        executor: Executor::Http {
            leaf_pool,
            native_pool: Some(native_pool),
        },
        ..Default::default()
    };
    let store = Arc::new(LocalFileSystem::new_with_prefix(store_root)?);
    let mut wide = grouped_or_wide(false);
    // Wide projected row groups cross the leaf threshold; narrow projections stay on Workers.
    wide.limits.max_buffered_bytes = 20_000;
    for (name, mut request) in [
        ("grouped", grouped_or_wide(true)),
        ("wide", wide),
        ("high-cardinality", high_cardinality(8)),
    ] {
        request.snapshot_version = Some(0);
        let (expected, _) = run_query_with_store(
            URI,
            request.clone(),
            HarnessOptions::default(),
            store.clone(),
        )
        .await?;
        let start = Instant::now();
        let (actual, metrics) =
            run_query_with_store(URI, request, options.clone(), store.clone()).await?;
        let wall = start.elapsed();
        assert_eq!(actual.schema(), expected.schema());
        let row_count = actual.num_rows();
        assert_eq!(rows(&[actual]), rows(&[expected]), "{name}");
        assert_eq!(
            metrics.rows_after_dv,
            (FILES * ROWS_PER_FILE - FILES / 2 * 3) as u64
        );
        assert_eq!(metrics.tasks, (FILES * ROWS_PER_FILE / ROW_GROUP) as u64);
        if name == "wide" {
            assert_eq!(metrics.placement.native, metrics.tasks);
        } else {
            assert_eq!(metrics.placement.leaf, metrics.tasks);
            assert_eq!(
                metrics.partitions.len(),
                if name == "grouped" { 0 } else { 8 }
            );
        }
        println!(
            "workload={name} oracle=identical rows={row_count} version={} partitions={} tasks={} leaf={} native={} bytes_fetched={} peak_task_buffered={} peak_queued_bytes={} peak_partition_state_bytes={} retries={} wall_ms={}",
            metrics.contract_version,
            metrics.partitions.len(),
            metrics.tasks,
            metrics.placement.leaf,
            metrics.placement.native,
            metrics.bytes_fetched,
            metrics.peak_buffered_bytes,
            metrics.exchange.peak_queued_bytes,
            metrics.partitions.iter().map(|p| p.peak_state_bytes).max().unwrap_or(0),
            metrics.retries,
            wall.as_millis(),
        );
        for (label, url) in [("leaf-1", leaf_a), ("leaf-2", leaf_b), ("native", native)] {
            let stats = metrics
                .endpoints
                .get(&format!("{url}/scan"))
                .cloned()
                .unwrap_or_default();
            assert_eq!(
                stats.tasks_served > 0,
                (name == "wide") == (label == "native")
            );
            println!(
                "  endpoint={label} url={url} tasks={} retries={} bytes_fetched={} wall_ms={}",
                stats.tasks_served,
                stats.retries,
                stats.bytes_fetched,
                stats.wall.as_millis()
            );
        }
    }
    Ok(())
}
