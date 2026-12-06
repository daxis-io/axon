//! e2e workloads **3B** (a broadcast join the planner chooses) and **3S** (a skewed hash join
//! whose hot partition is split into probe sub-tasks), through the shared local R2 bucket.
//!
//! - 3B joins the qualify table (the fact side: DVs on split row groups) with a small dimension
//!   (`broadcast-dim`): the planner broadcasts the dimension (its build tasks on both Workers and
//!   the native executor), and the native executor runs one fused probe scan + join per fact scan
//!   task. A lost build answer and a lost join answer rerun alone.
//! - 3S joins a fact table whose key 42 holds 60% of its rows (`skew-fact`) with the same
//!   dimension on the hash route: the sealed exchanges' histogram finds the hot partition before
//!   any join starts and splits its probe side into fenced sub-tasks, each reading the whole build
//!   partition. A lost sub-task answer reruns alone.
//!
//! Both read the published result back and compare it with Delta Kernel `Scan::execute` +
//! DataFusion SQL (`oracle=identical`), printing per-stage and per-task lines.
use std::{fs, path::Path, sync::Arc, time::Instant};

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use axon_dist_harness::{
    read_join, run_join, ExchangeFaults, Executor, JoinFaults, JoinInput, JoinOptions, JoinSummary,
};
use axon_object_commit::CommitStore;
use axon_scan_coordinator::{
    plan_equijoin, JoinPlan, JoinRoute, JoinSpec, RoutedPlan, ScanCoordinator, ScanRequest,
};
use axon_scan_task::v3::OutputRootV3;
use axon_scan_task::{partition_of, ScalarV1};
use datafusion::{datasource::MemTable, prelude::SessionContext};
use delta_kernel::{engine::arrow_data::ArrowEngineData, Snapshot};
use delta_kernel_default_engine::DefaultEngineBuilder;
use object_store::ObjectStore;
use parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
use serde_json::json;

type Error = Box<dyn std::error::Error>;

pub const DIM_URI: &str = "s3://tables/broadcast-dim/";
pub const SKEW_URI: &str = "s3://tables/skew-fact/";
pub const HOT_KEY: i64 = 42;

/// One Delta table of `int64` and `string` columns, one Parquet file per batch.
fn write_delta(
    dir: &Path,
    id: &str,
    columns: &[(&str, &str)],
    batches: &[RecordBatch],
    row_group: usize,
) -> Result<(), Error> {
    fs::create_dir_all(dir.join("_delta_log"))?;
    let schema = json!({"type":"struct","fields": columns.iter().map(|(c, t)| json!({"name":c,"type":t,"nullable":true,"metadata":{}})).collect::<Vec<_>>()}).to_string();
    let mut actions = vec![
        json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}),
        json!({"metaData":{"id":id,"format":{"provider":"parquet","options":{}},"schemaString":schema,"partitionColumns":[],"configuration":{}}}),
    ];
    for (i, batch) in batches.iter().enumerate() {
        let path = format!("part-{i:05}.parquet");
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(row_group))
            .build();
        let mut writer = ArrowWriter::try_new(
            fs::File::create(dir.join(&path))?,
            batch.schema(),
            Some(props),
        )?;
        writer.write(batch)?;
        writer.close()?;
        actions.push(json!({"add":{"path":path,"partitionValues":{},"size":fs::metadata(dir.join(&path))?.len(),"modificationTime":0,"dataChange":true,"stats":json!({"numRecords":batch.num_rows()}).to_string()}}));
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

/// The dimension (`key bigint`, `label string`): keys `3 i` for 600 rows (matching a third of
/// the qualify table's 2,000 scattered keys), the hot key 42 three times and two NULL keys; row
/// groups of 200 (three build tasks). The skew fact table (`fk bigint`, `amount bigint`, `pad
/// string`): 4 files of 2,000 rows in row groups of 500 (16 tasks), key 42 on 60% of the rows,
/// a NULL key on every 41st other row, the rest scattered over 2,000 keys.
pub fn write_tables(root: &Path) -> Result<(), Error> {
    let dim = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, true),
        Field::new("label", DataType::Utf8, true),
    ]));
    let keys: Vec<Option<i64>> = (0..600)
        .map(|i| Some(i * 3))
        .chain([Some(HOT_KEY), Some(HOT_KEY), None, None])
        .collect();
    let labels: Vec<String> = (0..keys.len()).map(|i| format!("label-{i}")).collect();
    write_delta(
        &root.join("broadcast-dim"),
        "broadcast-dim",
        &[("key", "long"), ("label", "string")],
        &[RecordBatch::try_new(
            dim,
            vec![
                Arc::new(Int64Array::from(keys)),
                Arc::new(StringArray::from(labels)),
            ],
        )?],
        200,
    )?;
    let fact = Arc::new(Schema::new(vec![
        Field::new("fk", DataType::Int64, true),
        Field::new("amount", DataType::Int64, true),
        Field::new("pad", DataType::Utf8, true),
    ]));
    let batches = (0..4usize)
        .map(|f| {
            let ids: Vec<i64> = (0..2000).map(|r| (f * 2000 + r) as i64).collect();
            let fk: Vec<Option<i64>> = ids
                .iter()
                .map(|i| {
                    if i % 10 < 6 {
                        Some(HOT_KEY)
                    } else if i % 41 == 0 {
                        None
                    } else {
                        Some((i * 7919) % 2000)
                    }
                })
                .collect();
            let pad: Vec<String> = ids.iter().map(|i| format!("{i:0>64}")).collect();
            RecordBatch::try_new(
                fact.clone(),
                vec![
                    Arc::new(Int64Array::from(fk)),
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(StringArray::from(pad)),
                ],
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    write_delta(
        &root.join("skew-fact"),
        "skew-fact",
        &[("fk", "long"), ("amount", "long"), ("pad", "string")],
        &batches,
        500,
    )
}

/// The oracle: Delta Kernel `Scan::execute` of both tables at version 0, then DataFusion SQL,
/// as typed rows (`super::typed_rows`: the `arrow-row` encoding, never display strings) and the
/// typed schema.
async fn oracle(
    store: Arc<dyn ObjectStore>,
    (left, right): (&str, &str),
    sql: &str,
) -> Result<(Vec<Vec<u8>>, Vec<(DataType, bool)>), Error> {
    let context = SessionContext::new();
    for (name, uri) in [("l", left), ("r", right)] {
        let engine = Arc::new(DefaultEngineBuilder::new(store.clone()).build());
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
        context.register_table(
            name,
            Arc::new(MemTable::try_new(batches[0].schema(), vec![batches])?),
        )?;
    }
    let frame = context.sql(sql).await?;
    let schema = frame.schema().as_arrow().clone();
    let types = schema
        .fields()
        .iter()
        .map(|f| (f.data_type().clone(), f.is_nullable()))
        .collect();
    Ok((super::typed_rows(&schema, &frame.collect().await?)?, types))
}

/// What both workloads share.
pub struct Ctx<'a> {
    pub store: Arc<dyn ObjectStore>,
    pub output: Arc<dyn CommitStore>,
    pub authorized: OutputRootV3,
    pub executor: Executor,
    pub output_root: &'a str,
    pub qualify_uri: &'a str,
    /// `(label, base URL)` of both Workers and the native executor.
    pub endpoints: [(&'a str, &'a str); 3],
}

fn request(query: &str, projection: &[&str]) -> ScanRequest {
    ScanRequest {
        query_id: query.into(),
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

fn input(ctx: &Ctx<'_>, uri: &str, request: ScanRequest) -> JoinInput {
    JoinInput {
        table_uri: uri.into(),
        request,
        store: ctx.store.clone(),
    }
}

fn stage_line(name: &str, s: &axon_dist_harness::StageSummary) {
    println!(
        "  stage={name} tasks={} leaf={} native={} attempts={} refused={} dropped={} \
         redelivered={} parts={} rows={} bytes={} max_result_bytes={} wall_ms={}",
        s.tasks,
        s.placement.leaf,
        s.placement.native,
        s.attempts,
        s.refused,
        s.dropped,
        s.redelivered,
        s.parts,
        s.rows,
        s.bytes,
        s.max_result_bytes,
        s.wall.as_millis()
    );
}

fn join_lines(ctx: &Ctx<'_>, summary: &JoinSummary) -> Result<(), Error> {
    let native = format!("{}/v3/tasks", ctx.endpoints[2].1);
    for t in &summary.joins {
        let m = &t.metrics;
        if t.endpoint.as_deref() != Some(native.as_str()) {
            return Err(format!(
                "join {} ran on {:?}, not the native executor",
                t.task_id, t.endpoint
            )
            .into());
        }
        println!(
            "  join task={} partition={} split={} fence={} attempts={} build_parts={} \
             build_rows={} build_decoded_bytes={} probe_parts={} probe_rows={} \
             probe_rows_read={} probe_peak_buffered_bytes={} peak_pool_bytes={} \
             peak_buffered_bytes={} output_rows={} output_bytes={}",
            t.task_id,
            t.partition,
            t.split
                .map(|s| format!("{}/{}", s.index, s.count))
                .unwrap_or_else(|| "-".into()),
            t.fence,
            t.attempts,
            m.build_parts,
            m.build_rows,
            m.build_decoded_bytes,
            m.probe_parts,
            m.probe_rows,
            m.probe_rows_read,
            m.probe_peak_buffered_bytes,
            m.peak_pool_bytes,
            m.peak_buffered_bytes,
            m.output_rows,
            m.output_bytes
        );
    }
    for (label, url) in ctx.endpoints {
        let receipts = summary
            .endpoints
            .get(&format!("{url}/v3/tasks"))
            .copied()
            .unwrap_or(0);
        println!("  endpoint={label} stage=exchange receipts={receipts}");
    }
    Ok(())
}

async fn check(
    ctx: &Ctx<'_>,
    sealed: &axon_dist_harness::SealedJoin,
    tables: (&str, &str),
    sql: &str,
    label: &str,
) -> Result<usize, Error> {
    let (batch, _, totals) = read_join(ctx.output.as_ref(), sealed, &ctx.authorized).await?;
    let (expected, expected_types) = oracle(ctx.store.clone(), tables, sql).await?;
    let got_types: Vec<_> = batch
        .schema()
        .fields()
        .iter()
        .map(|f| (f.data_type().clone(), f.is_nullable()))
        .collect();
    if got_types != expected_types {
        return Err(format!("{label}: typed schema {got_types:?} != {expected_types:?}").into());
    }
    let rows = batch.num_rows();
    if super::typed_rows(&batch.schema(), &[batch])? != expected {
        return Err(format!("{label}: typed rows differ from the oracle").into());
    }
    if totals.rows != rows as u64 {
        return Err(format!("{label}: readback totals").into());
    }
    Ok(rows)
}

/// Workload 3B: the planner broadcasts the dimension (see the module docs).
pub async fn broadcast_workload(ctx: &Ctx<'_>) -> Result<(), Error> {
    let query = "e2e-broadcast-join";
    let mut spec = JoinSpec::new(
        format!("{}broadcast/", ctx.output_root),
        8,
        &["key"],
        &["key"],
    );
    spec.output_names = Some(
        ["l_id", "l_key", "l_bucket", "r_key", "r_label"]
            .iter()
            .map(|s| s.to_string())
            .collect(),
    );
    let requests = || {
        (
            request(query, &["id", "key", "bucket"]),
            request(query, &["key", "label"]),
        )
    };
    let engine = |_: ()| Arc::new(DefaultEngineBuilder::new(ctx.store.clone()).build());
    let (fact, dim) = (
        ScanCoordinator::new(ctx.qualify_uri, engine(()), ctx.store.clone()),
        ScanCoordinator::new(DIM_URI, engine(()), ctx.store.clone()),
    );
    let (l, r) = requests();
    let planned = plan_equijoin((&fact, l), (&dim, r), spec.clone()).await?;
    let RoutedPlan::Broadcast(plan) = &planned.plan else {
        return Err(format!("the planner chose {:?}", planned.choice).into());
    };
    let builds: Vec<String> = plan
        .build
        .tasks
        .iter()
        .map(|t| t.task_id().to_string())
        .collect();
    let probes = plan.join_task_ids();
    let options = JoinOptions {
        executor: ctx.executor.clone(),
        native_every: Some(2),
        faults: JoinFaults {
            broadcast: ExchangeFaults {
                lose_first_answer: [builds[0].clone()].into(),
                ..ExchangeFaults::default()
            },
            lose_first_task_answer: [probes[2].clone()].into(),
            ..JoinFaults::default()
        },
        ..JoinOptions::default()
    };
    let start = Instant::now();
    let (l, r) = requests();
    let (sealed, summary) = run_join(
        input(ctx, ctx.qualify_uri, l),
        input(ctx, DIM_URI, r),
        spec,
        options,
        ctx.output.clone(),
        ctx.authorized.clone(),
    )
    .await?;
    let wall = start.elapsed();
    let rows = check(
        ctx,
        &sealed,
        (ctx.qualify_uri, DIM_URI),
        "SELECT l.id AS l_id, l.key AS l_key, l.bucket AS l_bucket, r.key AS r_key, r.label AS \
         r_label FROM l JOIN r ON l.key = r.key",
        "3B",
    )
    .await?;
    let choice = summary.choice.clone().ok_or("no route choice")?;
    let (b, j) = (&summary.broadcast_stage, &summary.join_stage);
    assert_eq!(sealed.route, JoinRoute::Broadcast);
    assert!(!choice.forced, "the planner chose the route");
    assert_eq!((b.accepted, j.accepted), (b.tasks, j.tasks));
    assert!(b.placement.leaf > 0 && b.placement.native > 0);
    assert_eq!(b.attempts, b.tasks + 1, "only the lost build answer reran");
    assert_eq!(j.attempts, j.tasks + 1, "only the lost join answer reran");
    assert_eq!(summary.joins[2].attempts, 2);
    println!(
        "workload=3B-broadcast-join oracle=identical rows={rows} route={:?} forced={} \
         dimension={:?} estimated_build_bytes={} probe_tasks={} build_bytes={} \
         replicated_bytes={} total_wall_ms={}",
        choice.route,
        choice.forced,
        choice.dimension,
        choice.estimated_build_bytes,
        choice.probe_tasks,
        summary.broadcast_build_bytes,
        summary.broadcast_replicated_bytes,
        wall.as_millis()
    );
    stage_line("broadcast", b);
    stage_line("join", j);
    join_lines(ctx, &summary)
}

/// Workload 3S: a skewed hash join whose hot partition is split (see the module docs).
pub async fn skew_workload(ctx: &Ctx<'_>) -> Result<(), Error> {
    let query = "e2e-skew-join";
    let partitions = 8;
    let hot = partition_of(&[ScalarV1::Int64(HOT_KEY)], partitions);
    let mut spec = JoinSpec::new(
        format!("{}skew/", ctx.output_root),
        partitions,
        &["fk"],
        &["key"],
    );
    spec.output_names = Some(
        ["l_fk", "l_amount", "l_pad", "r_key", "r_label"]
            .iter()
            .map(|s| s.to_string())
            .collect(),
    );
    spec.route = JoinRoute::Hash;
    // The hot partition holds about 60% of the fact side's exchange bytes (about 400 KB); every
    // other partition about 50 KB. A 128 KiB probe target splits only the hot one.
    spec.skew.max_probe_bytes = 128 << 10;
    spec.skew.max_splits = 8;
    let lost = JoinPlan::split_task_id(hot, 1);
    let options = JoinOptions {
        executor: ctx.executor.clone(),
        native_every: Some(4),
        faults: JoinFaults {
            lose_first_task_answer: [lost.clone()].into(),
            ..JoinFaults::default()
        },
        ..JoinOptions::default()
    };
    let start = Instant::now();
    let (sealed, summary) = run_join(
        input(ctx, SKEW_URI, request(query, &["fk", "amount", "pad"])),
        input(ctx, DIM_URI, request(query, &["key", "label"])),
        spec,
        options,
        ctx.output.clone(),
        ctx.authorized.clone(),
    )
    .await?;
    let wall = start.elapsed();
    let rows = check(
        ctx,
        &sealed,
        (SKEW_URI, DIM_URI),
        "SELECT l.fk AS l_fk, l.amount AS l_amount, l.pad AS l_pad, r.key AS r_key, r.label AS \
         r_label FROM l JOIN r ON l.fk = r.key",
        "3S",
    )
    .await?;
    let (l, r, j) = (&summary.left, &summary.right, &summary.join_stage);
    assert_eq!(sealed.route, JoinRoute::Hash);
    assert_eq!(
        (l.accepted, r.accepted, j.accepted),
        (l.tasks, r.tasks, j.tasks)
    );
    assert_eq!(
        summary.hot_probe,
        vec![hot],
        "only the hot key's partition is hot"
    );
    let count = *summary
        .probe_splits
        .get(&hot)
        .ok_or("the hot partition was not split")?;
    assert!(count >= 2 && summary.probe_splits.len() == 1);
    assert_eq!(j.tasks, u64::from(partitions + count - 1));
    for t in &summary.joins {
        let expected = if t.task_id == lost { 2 } else { 1 };
        assert_eq!(t.attempts, expected, "{} reran alone", t.task_id);
    }
    let probe = summary.probe_loads[hot as usize];
    let total_probe: u64 = summary.probe_loads.iter().map(|p| p.rows).sum();
    println!(
        "workload=3S-skew-hash-join oracle=identical rows={rows} partitions={partitions} \
         build={:?} hot_partition={hot} hot_probe_rows={} of {total_probe} probe_splits={:?} \
         max_probe_bytes={} total_wall_ms={}",
        summary.build_side.ok_or("no build side")?,
        probe.rows,
        summary.probe_splits,
        128 << 10,
        wall.as_millis()
    );
    stage_line("left", l);
    stage_line("right", r);
    stage_line("join", j);
    for (p, (build, probe)) in summary
        .build_loads
        .iter()
        .zip(&summary.probe_loads)
        .enumerate()
    {
        println!(
            "  partition={p} build_bytes={} build_rows={} probe_bytes={} probe_rows={} \
             probe_parts={} split={}",
            build.bytes,
            build.rows,
            probe.bytes,
            probe.rows,
            probe.parts,
            summary.probe_splits.get(&(p as u32)).copied().unwrap_or(1)
        );
    }
    join_lines(ctx, &summary)
}
