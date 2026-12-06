//! Workloads 6S (`ORDER BY` with forced spill and a multi-pass merge), 6K (top-k with an offset)
//! and 6W (`ROW_NUMBER()` with a spilling hot partition) for `e2e_fanout`: the exchange on both
//! leaf Workers and the native executor, every sort, merge and window on the native executor,
//! all through the shared local R2 bucket, compared with Kernel + DataFusion as typed rows (in
//! sequence for a total order).
use std::sync::Arc;
use std::time::Instant;

use arrow_array::RecordBatch;
use axon_dist_harness::{
    read_row_number, read_sorted, run_order_by, run_row_number, ExchangeFaults, Executor,
    SortFaults, SortInput, SortRunOptions, SortSummary,
};
use axon_object_commit::CommitStore;
use axon_scan_coordinator::{OrderBySpec, RowNumberSpec, ScanCoordinator, ScanRequest};
use axon_scan_task::v3::{OutputRootV3, SortKeyV3, SortLimitsV3};
use datafusion::{datasource::MemTable, prelude::SessionContext};
use delta_kernel::{engine::arrow_data::ArrowEngineData, Snapshot};
use delta_kernel_default_engine::DefaultEngineBuilder;
use object_store::ObjectStore;

type Error = Box<dyn std::error::Error>;
/// Typed rows and the typed schema (name, type, nullability per column).
type Typed = (Vec<Vec<u8>>, Vec<(String, arrow_schema::DataType, bool)>);

/// Typed rows (`arrow-row` encodings) in sequence, and the typed schema.
fn typed(batches: &[RecordBatch]) -> Result<Typed, Error> {
    use datafusion::arrow::row::{RowConverter, SortField};
    let schema = batches.first().ok_or("no batch")?.schema();
    let converter = RowConverter::new(
        schema
            .fields()
            .iter()
            .map(|f| SortField::new(f.data_type().clone()))
            .collect(),
    )?;
    let mut rows = Vec::new();
    for batch in batches {
        rows.extend(
            converter
                .convert_columns(batch.columns())?
                .iter()
                .map(|r| r.as_ref().to_vec()),
        );
    }
    let types = schema
        .fields()
        .iter()
        .map(|f| (f.name().clone(), f.data_type().clone(), f.is_nullable()))
        .collect();
    Ok((rows, types))
}

/// DataFusion 56 SQL over the Kernel scan of `uri` at version 0.
async fn oracle(
    store: Arc<dyn ObjectStore>,
    uri: &str,
    sql: &str,
) -> Result<Vec<RecordBatch>, Error> {
    let engine = Arc::new(DefaultEngineBuilder::new(store).build());
    let snapshot = Snapshot::builder_for(uri)
        .at_version(0)
        .build(engine.as_ref())?;
    let batches = snapshot
        .scan_builder()
        .build()?
        .execute(engine)?
        .map(|d| {
            Ok(RecordBatch::from(*ArrowEngineData::try_from_engine_data(
                d?,
            )?))
        })
        .collect::<Result<Vec<_>, Error>>()?;
    let context = SessionContext::new();
    context.register_table(
        "t",
        Arc::new(MemTable::try_new(batches[0].schema(), vec![batches])?),
    )?;
    Ok(context.sql(sql).await?.collect().await?)
}

fn request(query_id: &str, projection: &[&str]) -> ScanRequest {
    ScanRequest {
        query_id: query_id.into(),
        snapshot_version: Some(0),
        projection: projection.iter().map(|c| c.to_string()).collect(),
        predicate: None,
        aggregate: None,
        limits: axon_scan_task::TaskLimitsV2 {
            max_buffered_bytes: 64 << 20,
            max_groups: 1,
            max_output_bytes: 256 << 20,
            deadline_ms: 600_000,
            max_distinct_values: 1,
        },
        output_partitions: None,
        target_task_bytes: 1,
    }
}

fn key(column: &str, descending: bool, nulls_first: bool) -> SortKeyV3 {
    SortKeyV3 {
        column: column.into(),
        descending,
        nulls_first,
    }
}

fn sql_order(order: &[SortKeyV3]) -> String {
    order
        .iter()
        .map(|k| {
            format!(
                "{} {} NULLS {}",
                k.column,
                if k.descending { "DESC" } else { "ASC" },
                if k.nulls_first { "FIRST" } else { "LAST" }
            )
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// A small pool (forced spill) and generous scratch.
fn limits(pool: u64) -> SortLimitsV3 {
    SortLimitsV3 {
        max_part_bytes: 64 << 20,
        max_pool_bytes: pool,
        max_scratch_bytes: 1 << 30,
        batch_rows: 8192,
        max_buffered_bytes: 32 << 20,
    }
}

fn print_stages(summary: &SortSummary, native: &str) -> Result<(), Error> {
    let e = &summary.exchange;
    println!(
        "  stage=exchange tasks={} leaf={} native={} attempts={} dropped={} redelivered={} \
         parts={} rows={} bytes={} wall_ms={}",
        e.tasks,
        e.placement.leaf,
        e.placement.native,
        e.attempts,
        e.dropped,
        e.redelivered,
        e.parts,
        e.rows,
        e.bytes,
        e.wall.as_millis()
    );
    for (stage, s) in &summary.stages {
        let tasks: Vec<_> = summary.tasks_of(stage).collect();
        println!(
            "  stage={stage} tasks={} attempts={} dropped={} redelivered={} parts={} rows={} \
             bytes={} spill_count={} spilled_bytes={} max_pool_bytes={} wall_ms={}",
            s.tasks,
            s.attempts,
            s.dropped,
            s.redelivered,
            s.parts,
            s.rows,
            s.bytes,
            tasks.iter().map(|t| t.metrics.spill_count).sum::<u64>(),
            tasks.iter().map(|t| t.metrics.spilled_bytes).sum::<u64>(),
            tasks
                .iter()
                .map(|t| t.metrics.peak_pool_bytes)
                .max()
                .unwrap_or(0),
            s.wall.as_millis()
        );
    }
    if summary
        .tasks
        .iter()
        .any(|t| t.endpoint.as_deref() != Some(&format!("{native}/v3/tasks")))
    {
        return Err("a sort, merge or window ran off the native executor".into());
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub async fn run_workloads(
    uri: &str,
    output_root: &str,
    store: Arc<dyn ObjectStore>,
    output: Arc<dyn CommitStore>,
    authorized: OutputRootV3,
    http: Executor,
    native: &str,
) -> Result<(), Error> {
    let input = |request: ScanRequest| SortInput {
        table_uri: uri.into(),
        request,
        store: store.clone(),
    };
    let columns = ["id", "bucket", "payload", "key", "item"];
    let exchange_ids = |spec: OrderBySpec, request: ScanRequest| {
        let store = store.clone();
        async move {
            let engine = Arc::new(DefaultEngineBuilder::new(store.clone()).build());
            let coordinator = ScanCoordinator::new(uri, engine, store);
            let plan = axon_scan_coordinator::plan_order_by(&coordinator, request, spec).await?;
            Ok::<_, Error>(
                plan.exchange
                    .tasks
                    .iter()
                    .map(|t| t.task_id().to_string())
                    .collect::<Vec<_>>(),
            )
        }
    };

    // 6S: ORDER BY item DESC NULLS FIRST, payload, id (a total order) under a 64 KiB pool:
    // every sort spills; 6 runs at fan-in 2 merge in three passes (6 -> 3 -> 2 -> 1).
    let order = vec![
        key("item", true, true),
        key("payload", false, false),
        key("id", false, false),
    ];
    let mut spec = OrderBySpec::new(format!("{output_root}order-by/"), order.clone(), 6);
    spec.fan_in = 2;
    spec.sort = Some(limits(64 << 10));
    let ids = exchange_ids(spec.clone(), request("e2e-order-by", &columns)).await?;
    let options = SortRunOptions {
        executor: http.clone(),
        native_every: Some(4),
        faults: SortFaults {
            exchange: ExchangeFaults {
                lose_first_answer: [ids[1].clone()].into(),
                duplicate_delivery: [ids[2].clone()].into(),
                ..ExchangeFaults::default()
            },
            lose_first_answer: ["merge-1-00001".to_string()].into(),
            duplicate_delivery: ["sort-00003".to_string()].into(),
            ..SortFaults::default()
        },
        ..SortRunOptions::default()
    };
    let start = Instant::now();
    let (sealed, summary) = run_order_by(
        input(request("e2e-order-by", &columns)),
        spec,
        options,
        output.clone(),
        authorized.clone(),
    )
    .await?;
    let wall = start.elapsed();
    let (got, parts, totals) = read_sorted(output.as_ref(), &sealed, &authorized).await?;
    let expected = oracle(
        store.clone(),
        uri,
        &format!(
            "SELECT {} FROM t ORDER BY {}",
            columns.join(", "),
            sql_order(&order)
        ),
    )
    .await?;
    let (got_rows, got_types) = typed(std::slice::from_ref(&got))?;
    let (want_rows, want_types) = typed(&expected)?;
    assert_eq!(got_types, want_types, "6S typed schema");
    assert!(got_rows == want_rows, "6S: the typed row sequence differs");
    assert!(summary.spill_count() > 0, "6S: the sorts spilled");
    assert_eq!((summary.runs, summary.merge_passes), (6, 3));
    assert!(summary.exchange.placement.leaf > 0 && summary.exchange.placement.native > 0);
    assert_eq!(totals.rows, got.num_rows() as u64);
    println!(
        "workload=6S-order-by oracle=identical rows={} order=item_desc_nulls_first,payload,id \
         runs={} merge_passes={} fan_in=2 spill_count={} spilled_bytes={} result_parts={} \
         total_wall_ms={}",
        got.num_rows(),
        summary.runs,
        summary.merge_passes,
        summary.spill_count(),
        summary.spilled_bytes(),
        parts.len(),
        wall.as_millis()
    );
    print_stages(&summary, native)?;

    // 6K: ORDER BY payload DESC, id LIMIT 25 OFFSET 10: every sort and merge keeps 35 rows.
    let order = vec![key("payload", true, false), key("id", false, false)];
    let mut spec = OrderBySpec::new(format!("{output_root}top-k/"), order.clone(), 4);
    spec.fan_in = 2;
    spec.offset = 10;
    spec.limit = Some(25);
    spec.sort = Some(limits(256 << 10));
    let options = SortRunOptions {
        executor: http.clone(),
        native_every: Some(3),
        ..SortRunOptions::default()
    };
    let start = Instant::now();
    let (sealed, summary) = run_order_by(
        input(request("e2e-top-k", &columns)),
        spec,
        options,
        output.clone(),
        authorized.clone(),
    )
    .await?;
    let wall = start.elapsed();
    let (got, _, _) = read_sorted(output.as_ref(), &sealed, &authorized).await?;
    let expected = oracle(
        store.clone(),
        uri,
        &format!(
            "SELECT {} FROM t ORDER BY {} LIMIT 25 OFFSET 10",
            columns.join(", "),
            sql_order(&order)
        ),
    )
    .await?;
    let (got_rows, got_types) = typed(std::slice::from_ref(&got))?;
    let (want_rows, want_types) = typed(&expected)?;
    assert_eq!(got_types, want_types, "6K typed schema");
    assert!(got_rows == want_rows, "6K: the typed row sequence differs");
    let kept = summary
        .tasks_of("sort")
        .map(|t| t.metrics.output_rows)
        .max()
        .unwrap_or(0);
    assert!(kept <= 35, "6K: a run kept {kept} rows");
    println!(
        "workload=6K-top-k oracle=identical rows={} offset=10 k=25 runs={} merge_passes={} \
         max_rows_per_run={kept} total_wall_ms={}",
        got.num_rows(),
        summary.runs,
        summary.merge_passes,
        wall.as_millis()
    );
    print_stages(&summary, native)?;

    // 6W: ROW_NUMBER() OVER (PARTITION BY bucket ORDER BY item DESC NULLS LAST, id) over P = 8
    // under a 64 KiB pool (each window spills), with a lost window answer.
    let order = vec![key("item", true, false)];
    let mut spec = RowNumberSpec::new(
        format!("{output_root}row-number/"),
        8,
        &["bucket"],
        order.clone(),
        vec![key("id", false, false)],
    );
    spec.window = Some(limits(64 << 10));
    let options = SortRunOptions {
        executor: http,
        native_every: Some(2),
        faults: SortFaults {
            lose_first_answer: ["window-00003".to_string()].into(),
            ..SortFaults::default()
        },
        ..SortRunOptions::default()
    };
    let start = Instant::now();
    let (sealed, summary) = run_row_number(
        input(request("e2e-row-number", &columns)),
        spec,
        options,
        output.clone(),
        authorized.clone(),
    )
    .await?;
    let wall = start.elapsed();
    let (got, _, _) = read_row_number(output.as_ref(), &sealed, &authorized).await?;
    let expected = oracle(
        store.clone(),
        uri,
        &format!(
            "SELECT {}, ROW_NUMBER() OVER (PARTITION BY bucket ORDER BY item DESC NULLS LAST, \
             id ASC NULLS LAST) AS row_number FROM t",
            columns.join(", ")
        ),
    )
    .await?;
    let (mut got_rows, got_types) = typed(std::slice::from_ref(&got))?;
    let (mut want_rows, want_types) = typed(&expected)?;
    got_rows.sort();
    want_rows.sort();
    assert_eq!(got_types, want_types, "6W typed schema");
    assert!(got_rows == want_rows, "6W: typed rows differ");
    assert!(summary.spill_count() > 0, "6W: the windows spilled");
    let window = summary.stage("window").ok_or("no window stage")?;
    assert_eq!(
        window.attempts,
        window.tasks + 1,
        "6W: only the lost window reran"
    );
    println!(
        "workload=6W-row-number oracle=identical rows={} partitions=8 partition_by=bucket \
         spill_count={} spilled_bytes={} total_wall_ms={}",
        got.num_rows(),
        summary.spill_count(),
        summary.spilled_bytes(),
        wall.as_millis()
    );
    print_stages(&summary, native)?;
    if let Some(dir) = std::env::var_os("E2E_SCRATCH_DIR") {
        let left: Vec<_> = std::fs::read_dir(&dir)
            .map(|d| d.filter_map(Result::ok).map(|e| e.path()).collect())
            .unwrap_or_default();
        if !left.is_empty() {
            return Err(format!("the native executor left scratch behind: {left:?}").into());
        }
        println!("  native scratch: every per-task directory removed");
    }
    Ok(())
}
