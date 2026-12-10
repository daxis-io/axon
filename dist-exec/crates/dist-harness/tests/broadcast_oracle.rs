//! Broadcast joins and skew controls (Milestone 3 PR 5) against DataFusion 56 SQL over the Delta
//! Kernel's own `Scan::execute` of both pinned snapshots: the same inner-equijoin request runs on
//! the hash route and on the broadcast route (forced, and as the planner chooses) and both give
//! the oracle's typed schema and duplicate-preserving row multiset; many-to-many keys, NULL keys
//! on either side, deletion vectors on split row groups, column mapping, an empty build, an empty
//! probe and an empty result, integer, string and multi-column keys; a hot probe key handled by
//! probe splitting; an oversized dimension (falls back, or is denied before any probe task); a
//! hot build partition over budget (typed, before any join); output caps on every route; faults
//! that rerun only the failed broadcast join or probe sub-task; both routes over HTTP executors.
mod join_support;

use std::future::IntoFuture;
use std::sync::Arc;

use arrow_array::{Array, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use axon_dist_harness::{
    read_join, run_join, ExchangeFaults, Executor, JoinFaults, JoinOptions, JoinRunError,
    JoinSummary, JoinedPart, SealedJoin,
};
use axon_leaf_client::LeafClient;
use axon_object_commit::CommitStore;
use axon_scan_coordinator::{
    plan_equijoin, BroadcastJoinPlan, JoinPlan, JoinRoute, JoinSpec, PlanError, RoutedPlan,
    ScanCoordinator, ScanRequest, EMPTY_TASK_ID,
};
use axon_scan_task::v3::{
    BroadcastJoinLimitsV3, ChecksumV3, HashJoinLimitsV3, JoinSideV3, ObjectRefV3, OutputRootV3,
    TaskFenceRecordV3,
};
use axon_scan_task::{partition_of, LeafErrorKindV1, ScalarV1};
use delta_kernel_default_engine::DefaultEngineBuilder;
use join_support::*;

struct Routed {
    sealed: SealedJoin,
    summary: JoinSummary,
    batch: RecordBatch,
    parts: Vec<JoinedPart>,
}

/// Runs a join on `spec.route` and reads the published result back, verified; checks that every
/// stage of the route accepted exactly one receipt per planned task, that results carried only
/// receipt references, and that every output part was written by a join task of the stage (on
/// the hash route, in its partition, every row's left key hashing there).
async fn run_route(
    left: axon_dist_harness::JoinInput,
    right: axon_dist_harness::JoinInput,
    spec: JoinSpec,
    options: JoinOptions,
    out: &(Arc<dyn CommitStore>, OutputRootV3),
) -> Result<Routed, JoinRunError> {
    let (sealed, summary) =
        run_join(left, right, spec, options, out.0.clone(), out.1.clone()).await?;
    let (batch, parts, totals) = read_join(out.0.as_ref(), &sealed, &out.1)
        .await
        .expect("verified readback");
    let j = &summary.join_stage;
    assert_eq!(
        (totals.tasks, totals.parts, totals.rows, totals.bytes),
        (j.tasks, j.parts, j.rows, j.bytes),
        "readback totals are the join seal's"
    );
    let stages = match sealed.route {
        JoinRoute::Broadcast => vec![&summary.broadcast_stage, j],
        _ => vec![&summary.left, &summary.right, j],
    };
    for stage in stages {
        assert_eq!(stage.accepted, stage.tasks, "{stage:?}");
        assert!(stage.max_result_bytes < 2048, "{stage:?}");
    }
    let key_columns: Vec<usize> = sealed
        .spec
        .output_key_columns()
        .iter()
        .map(|name| batch.schema().index_of(name).unwrap())
        .collect();
    for part in &parts {
        let task = summary.joins.iter().find(|j| j.task_id == part.task_id);
        assert!(
            task.is_some() || part.task_id == EMPTY_TASK_ID,
            "{}",
            part.task_id
        );
        if sealed.route == JoinRoute::Hash {
            assert_eq!(task.unwrap().partition, part.partition);
            for b in &part.batches {
                for row in 0..b.num_rows() {
                    assert_eq!(
                        partition_of(&key(b, &key_columns, row), sealed.num_partitions),
                        part.partition
                    );
                }
            }
        } else {
            assert_eq!(part.partition, 0, "a broadcast join's output is single");
        }
    }
    Ok(Routed {
        sealed,
        summary,
        batch,
        parts,
    })
}

fn print_route(label: &str, s: &JoinSummary) {
    let choice = s.choice.as_ref().unwrap();
    eprintln!(
        "{label}: route={:?} forced={} dimension={:?} estimated_build_bytes={} probe_tasks={} | \
         broadcast tasks={} attempts={} parts={} rows={} bytes={} replicated={} | left tasks={} \
         rows={} | right tasks={} rows={} | join tasks={} attempts={} parts={} rows={} \
         probe_splits={:?} hot_probe={:?} max_pool_bytes={} wall_ms={}",
        choice.route,
        choice.forced,
        choice.dimension,
        choice.estimated_build_bytes,
        choice.probe_tasks,
        s.broadcast_stage.tasks,
        s.broadcast_stage.attempts,
        s.broadcast_stage.parts,
        s.broadcast_stage.rows,
        s.broadcast_stage.bytes,
        s.broadcast_replicated_bytes,
        s.left.tasks,
        s.left.rows,
        s.right.tasks,
        s.right.rows,
        s.join_stage.tasks,
        s.join_stage.attempts,
        s.join_stage.parts,
        s.join_stage.rows,
        s.probe_splits,
        s.hot_probe,
        s.max_pool_bytes(),
        s.wall.as_millis()
    );
}

fn spec_for(root: &str, partitions: u32, lk: &[&str], rk: &[&str], names: &[&str]) -> JoinSpec {
    let mut spec = JoinSpec::new(format!("{AUTHORIZED}{root}/"), partitions, lk, rk);
    spec.output_names = Some(names.iter().map(|s| s.to_string()).collect());
    spec
}

/// Runs the same request on both routes (forced) and checks each against the oracle.
async fn both_routes(
    label: &str,
    (left, right): (&str, &str),
    requests: impl Fn(&str) -> (ScanRequest, ScanRequest),
    spec: &JoinSpec,
    expected: &[RecordBatch],
) -> [Routed; 2] {
    let mut results = Vec::new();
    for route in [JoinRoute::Hash, JoinRoute::Broadcast] {
        let id = format!("{label}-{route:?}").to_lowercase();
        let mut spec = spec.clone();
        spec.route = route;
        spec.output_root = format!("{AUTHORIZED}{id}/");
        let (l, r) = requests(&id);
        let out = output();
        let got = run_route(
            input(left, l),
            input(right, r),
            spec,
            JoinOptions::default(),
            &out,
        )
        .await
        .unwrap_or_else(|e| panic!("{label} {route:?}: {e}"));
        print_route(&format!("{label} {route:?}"), &got.summary);
        assert_eq!(got.sealed.route, route);
        assert_identical(&format!("{label} {route:?}"), &got.batch, expected);
        results.push(got);
    }
    let broadcast = results.pop().unwrap();
    let hash = results.pop().unwrap();
    [hash, broadcast]
}

fn coordinator(uri: &str) -> ScanCoordinator {
    let engine = Arc::new(DefaultEngineBuilder::new(table_store(uri)).build());
    ScanCoordinator::new(uri, engine, table_store(uri))
}

async fn broadcast_plan(
    left: &str,
    right: &str,
    requests: (ScanRequest, ScanRequest),
    mut spec: JoinSpec,
) -> BroadcastJoinPlan {
    spec.route = JoinRoute::Broadcast;
    let (lc, rc) = (coordinator(left), coordinator(right));
    match plan_equijoin((&lc, requests.0), (&rc, requests.1), spec)
        .await
        .unwrap()
        .plan
    {
        RoutedPlan::Broadcast(plan) => *plan,
        RoutedPlan::Hash(_) => panic!("forced broadcast"),
    }
}

async fn hash_plan(
    left: &str,
    right: &str,
    requests: (ScanRequest, ScanRequest),
    mut spec: JoinSpec,
) -> JoinPlan {
    spec.route = JoinRoute::Hash;
    let (lc, rc) = (coordinator(left), coordinator(right));
    match plan_equijoin((&lc, requests.0), (&rc, requests.1), spec)
        .await
        .unwrap()
        .plan
    {
        RoutedPlan::Hash(plan) => *plan,
        RoutedPlan::Broadcast(_) => panic!("forced hash"),
    }
}

fn many_requests(id: &str) -> (ScanRequest, ScanRequest) {
    (request(id, &["k", "a"]), request(id, &["k", "b"]))
}

const MANY_NAMES: [&str; 4] = ["lk", "la", "rk", "rb"];

/// The join stage's fence record of `task`: its fence is 0 exactly when no attempt was ever
/// granted.
async fn join_fence(
    out: &(Arc<dyn CommitStore>, OutputRootV3),
    root: &str,
    execution: &str,
    task: &str,
) -> TaskFenceRecordV3 {
    let key = OutputRootV3::parse(root)
        .unwrap()
        .task_fence(execution, "join", task)
        .unwrap()
        .object_key;
    let stored = out.0.get(&key, 1 << 20).await.unwrap().expect("registered");
    TaskFenceRecordV3::from_json(std::str::from_utf8(&stored.bytes).unwrap()).unwrap()
}

/// The join stage was never registered (nothing of it can have started).
async fn assert_join_stage_absent(
    out: &(Arc<dyn CommitStore>, OutputRootV3),
    root: &str,
    execution: &str,
) {
    let key = OutputRootV3::parse(root)
        .unwrap()
        .stage_plan(execution, "join")
        .unwrap()
        .object_key;
    assert!(out.0.get(&key, 1 << 20).await.unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn both_routes_match_datafusion_on_many_to_many_null_keys_and_split_dv_row_groups() {
    let ((_l, left), (_r, right)) = many_to_many_tables();
    let expected = oracle(&left, &right, MANY_SQL).await;
    let expected_rows: usize = expected.iter().map(RecordBatch::num_rows).sum();
    assert!(expected_rows > 40_000, "{expected_rows}");
    let spec = spec_for("many", 8, &["k"], &["k"], &MANY_NAMES);
    let [hash, broadcast] =
        both_routes("many", (&left, &right), many_requests, &spec, &expected).await;
    // The hash route exchanged both sides; the broadcast route exchanged only the dimension
    // (the smaller right side), once, and ran one fused probe scan + join per left scan task.
    let (h, b) = (&hash.summary, &broadcast.summary);
    assert_eq!(h.left.rows, (LEFT_FILES * LEFT_ROWS) as u64 - 333);
    assert_eq!((b.left.tasks, b.right.tasks), (0, 0));
    assert_eq!(b.build_side, Some(JoinSideV3::Right));
    assert_eq!(b.broadcast_stage.rows, (RIGHT_FILES * RIGHT_ROWS) as u64);
    assert_eq!(b.broadcast_stage.tasks, h.right.tasks);
    assert_eq!(
        b.joins.len() as u64,
        h.left.tasks,
        "one join per probe task"
    );
    for j in &b.joins {
        assert_eq!(j.metrics.broadcast, 1);
        // The output batch size is derived from the widest joined row before DataFusion runs.
        assert!(j.metrics.output_batch_rows > 0);
        // Every join read the whole broadcast build and no exchanged probe part.
        assert_eq!(j.metrics.build_rows, b.broadcast_stage.rows);
        assert_eq!(j.metrics.probe_parts, 0);
        assert!(j.metrics.build_decoded_bytes > 0);
        assert!(j.metrics.build_decoded_bytes <= j.metrics.build_bytes);
        assert!(j.metrics.probe_peak_buffered_bytes > 0);
    }
    // Deletion vectors on split row groups were applied by the fused probe scans.
    assert_eq!(
        b.joins.iter().map(|j| j.metrics.probe_rows).sum::<u64>(),
        h.left.rows
    );
    assert_eq!(
        b.joins.iter().map(|j| j.metrics.output_rows).sum::<u64>(),
        expected_rows as u64
    );
    assert_eq!(broadcast.sealed.num_partitions, 1);
    assert_eq!(broadcast.sealed.inputs.len(), 1);
    assert!(broadcast.parts.iter().all(|p| p.partition == 0));
    // The planner alone chooses the broadcast route for this small dimension.
    let out = output();
    let mut auto = spec_for("many-auto", 8, &["k"], &["k"], &MANY_NAMES);
    auto.route = JoinRoute::Auto;
    let got = run_route(
        input(&left, request("many-auto", &["k", "a"])),
        input(&right, request("many-auto", &["k", "b"])),
        auto,
        JoinOptions::default(),
        &out,
    )
    .await
    .unwrap();
    print_route("many auto", &got.summary);
    let choice = got.summary.choice.as_ref().unwrap();
    assert_eq!((choice.route, choice.forced), (JoinRoute::Broadcast, false));
    assert_eq!(choice.dimension, JoinSideV3::Right);
    assert_identical("many auto", &got.batch, &expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn both_routes_match_on_string_multi_column_keys_dv_and_column_mapping_fixtures() {
    let ((_l, left), (_r, right)) = multi_key_tables();
    // A single string key and a (string, bigint ⋈ int) key, NULLs in either key column.
    let expected = oracle(
        &left,
        &right,
        "SELECT l.s AS ls, l.g AS lg, l.x AS lx, r.s AS rs, r.g AS rg, r.y AS ry FROM l JOIN r \
         ON l.s = r.s",
    )
    .await;
    let names = ["ls", "lg", "lx", "rs", "rg", "ry"];
    let requests = |id: &str| (request(id, &["s", "g", "x"]), request(id, &["s", "g", "y"]));
    both_routes(
        "string",
        (&left, &right),
        requests,
        &spec_for("string", 8, &["s"], &["s"], &names),
        &expected,
    )
    .await;
    let expected = oracle(
        &left,
        &right,
        "SELECT l.s AS ls, l.g AS lg, l.x AS lx, r.s AS rs, r.g AS rg, r.y AS ry FROM l JOIN r \
         ON l.s = r.s AND l.g = r.g",
    )
    .await;
    let mut spec = spec_for("multi", 8, &["s", "g"], &["s", "g"], &names);
    // The left side (the larger one) is the broadcast build here: the build side is honoured.
    spec.build_side = Some(JoinSideV3::Left);
    let [_, broadcast] = both_routes("multi", (&left, &right), requests, &spec, &expected).await;
    assert_eq!(broadcast.summary.build_side, Some(JoinSideV3::Left));
    // Split row groups with a deletion vector on both sides of a self join.
    let multi = fixture("multi-rg-dv");
    let expected = oracle(
        &multi,
        &multi,
        "SELECT l.id AS lid, l.value AS lv, r.id AS rid FROM l JOIN r ON l.id = r.id",
    )
    .await;
    assert_eq!(
        expected.iter().map(RecordBatch::num_rows).sum::<usize>(),
        105
    );
    let [hash, broadcast] = both_routes(
        "mrg",
        (&multi, &multi),
        |id| (request(id, &["id", "value"]), request(id, &["id"])),
        &spec_for("mrg", 4, &["id"], &["id"], &["lid", "lv", "rid"]),
        &expected,
    )
    .await;
    assert!(hash.summary.left.tasks > 2, "row groups split across tasks");
    assert!(broadcast.summary.joins.len() > 2);
    // Column mapping (name mode) with deletion vectors and a partition column, and name ⋈ id
    // mode on integer keys of different widths.
    let dv_cm = fixture("dv-with-columnmapping");
    let named = fixture("table-with-columnmapping-mode-name");
    let by_id = fixture("table-with-columnmapping-mode-id");
    for (label, left, right, lk, rk, lp, rp, sql) in [
        (
            "dvcm",
            &dv_cm,
            &dv_cm,
            "col2",
            "col2",
            vec!["part", "col1", "col2"],
            vec!["col1", "col2"],
            "SELECT l.part AS lp, l.col1 AS l1, l.col2 AS l2, r.col1 AS r1, r.col2 AS r2 FROM l \
             JOIN r ON l.col2 = r.col2",
        ),
        (
            "nameid",
            &named,
            &by_id,
            "IntegerType",
            "IntegerType",
            vec!["IntegerType", "StringType", "LongType"],
            vec!["IntegerType", "ShortType", "DateType"],
            "SELECT l.\"IntegerType\" AS li, l.\"StringType\" AS ls, l.\"LongType\" AS ll, \
             r.\"IntegerType\" AS ri, r.\"ShortType\" AS rs, r.\"DateType\" AS rd FROM l JOIN r \
             ON l.\"IntegerType\" = r.\"IntegerType\"",
        ),
        (
            "shortlong",
            &named,
            &by_id,
            "ShortType",
            "LongType",
            vec!["ShortType", "BooleanType"],
            vec!["LongType", "decimal"],
            "SELECT l.\"ShortType\" AS ls, l.\"BooleanType\" AS lb, r.\"LongType\" AS rl, \
             r.decimal AS rdec FROM l JOIN r ON l.\"ShortType\" = r.\"LongType\"",
        ),
    ] {
        let expected = oracle(left, right, sql).await;
        let names: Vec<String> = expected[0]
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        both_routes(
            label,
            (left, right),
            |id| (request(id, &lp), request(id, &rp)),
            &spec_for(label, 4, &[lk], &[rk], &names),
            &expected,
        )
        .await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn both_routes_handle_an_empty_build_an_empty_probe_and_an_empty_result() {
    use delta_kernel::expressions::{Expression, Scalar};
    let ((_l, left), (_r, right)) = many_to_many_tables();
    let small = fixture("table-with-dv-small");
    let pruned = |id: &str| {
        let mut r = request(id, &["value"]);
        r.predicate = Some(delta_kernel::Predicate::gt(
            Expression::column(["value"]),
            Expression::Literal(Scalar::Integer(1_000_000)),
        ));
        r
    };
    let expected = oracle(
        &left,
        &small,
        "SELECT l.k AS lk, l.a AS la, r.value AS rv FROM l JOIN r ON l.k = r.value WHERE \
         r.value > 1000000",
    )
    .await;
    // An empty build: the broadcast side is pruned by its statistics (one known-empty task
    // completed by the coordinator); every probe task still scans and joins with nothing.
    let mut spec = spec_for("emptybuild", 4, &["k"], &["value"], &["lk", "la", "rv"]);
    spec.build_side = Some(JoinSideV3::Right);
    let [_, broadcast] = both_routes(
        "emptybuild",
        (&left, &small),
        |id| (request(id, &["k", "a"]), pruned(id)),
        &spec,
        &expected,
    )
    .await;
    let b = &broadcast.summary;
    assert_eq!((b.broadcast_stage.tasks, b.broadcast_stage.parts), (1, 0));
    assert!(b.joins.len() > 1);
    assert!(b.joins.iter().all(|j| j.metrics.build_rows == 0));
    assert!(b.joins.iter().map(|j| j.metrics.probe_rows).sum::<u64>() > 0);
    // An empty probe: the probe side is pruned, so the join stage is one known-empty task.
    let mut spec = spec_for("emptyprobe", 4, &["k"], &["value"], &["lk", "la", "rv"]);
    spec.build_side = Some(JoinSideV3::Left);
    let [_, broadcast] = both_routes(
        "emptyprobe",
        (&left, &small),
        |id| (request(id, &["k", "a"]), pruned(id)),
        &spec,
        &expected,
    )
    .await;
    let b = &broadcast.summary;
    assert_eq!((b.join_stage.tasks, b.joins.len()), (1, 0));
    assert!(b.broadcast_stage.rows > 0);
    // Every row of one side filtered at the leaves (no statistics prune it), and an empty
    // result of two non-empty sides.
    let filtered = |id: &str| {
        let mut r = request(id, &["k", "b"]);
        r.predicate = Some(delta_kernel::Predicate::gt(
            Expression::column(["k"]),
            Expression::Literal(Scalar::Integer(1_000_000)),
        ));
        (request(id, &["k", "a"]), r)
    };
    let expected = oracle(
        &left,
        &right,
        "SELECT l.k AS lk, l.a AS la, r.k AS rk, r.b AS rb FROM l JOIN r ON l.k = r.k WHERE r.k \
         > 1000000",
    )
    .await;
    both_routes(
        "filtered",
        (&left, &right),
        filtered,
        &spec_for("filtered", 4, &["k"], &["k"], &MANY_NAMES),
        &expected,
    )
    .await;
    let disjoint = |id: &str| {
        let mut l = request(id, &["k", "a"]);
        l.predicate = Some(delta_kernel::Predicate::gt(
            Expression::column(["a"]),
            Expression::Literal(Scalar::Long(8_990)),
        ));
        let mut r = request(id, &["k", "b"]);
        r.predicate = Some(delta_kernel::Predicate::lt(
            Expression::column(["k"]),
            Expression::Literal(Scalar::Integer(3)),
        ));
        (l, r)
    };
    let expected = oracle(
        &left,
        &right,
        "SELECT l.k AS lk, l.a AS la, r.k AS rk, r.b AS rb FROM l JOIN r ON l.k = r.k WHERE l.a \
         > 8990 AND r.k < 3",
    )
    .await;
    assert_eq!(expected.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
    both_routes(
        "disjoint",
        (&left, &right),
        disjoint,
        &spec_for("disjoint", 4, &["k"], &["k"], &MANY_NAMES),
        &expected,
    )
    .await;
}

const HOT_KEY: i64 = 42;
const FACT_FILES: usize = 4;
const FACT_ROWS: usize = 4000;

/// A fact table (`fk bigint`, `amount bigint`; 4 files of 4,000 rows in row groups of 500, so
/// 32 scan tasks) where key 42 holds 60% of the rows and every 53rd other row has a NULL key,
/// and a dimension (`id int`, `name string`) of ids 0..5000 where 42 appears three times
/// (so the hot key joins many-to-many) and three ids are NULL.
fn hot_key_tables() -> ((tempfile::TempDir, String), (tempfile::TempDir, String)) {
    let fact = Arc::new(Schema::new(vec![
        Field::new("fk", DataType::Int64, true),
        Field::new("amount", DataType::Int64, true),
    ]));
    let batches: Vec<RecordBatch> = (0..FACT_FILES)
        .map(|f| {
            let ids: Vec<i64> = (0..FACT_ROWS).map(|r| (f * FACT_ROWS + r) as i64).collect();
            let fk: Vec<Option<i64>> = ids
                .iter()
                .map(|i| {
                    if i % 10 < 6 {
                        Some(HOT_KEY)
                    } else if i % 53 == 0 {
                        None
                    } else {
                        Some((i * 7919) % 5000)
                    }
                })
                .collect();
            RecordBatch::try_new(
                fact.clone(),
                vec![
                    Arc::new(Int64Array::from(fk)),
                    Arc::new(Int64Array::from(ids)),
                ],
            )
            .unwrap()
        })
        .collect();
    let f = write_table(
        &batches,
        delta_schema(&[("fk", "long"), ("amount", "long")]),
        500,
        None,
    );
    let dim = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, true),
        Field::new("name", DataType::Utf8, true),
    ]));
    let ids: Vec<Option<i32>> = (0..5000)
        .map(Some)
        .chain([Some(HOT_KEY as i32), Some(HOT_KEY as i32), None, None, None])
        .collect();
    let names: Vec<String> = (0..ids.len()).map(|i| format!("customer-{i}")).collect();
    let d = write_table(
        &[RecordBatch::try_new(
            dim,
            vec![
                Arc::new(Int32Array::from(ids)),
                Arc::new(StringArray::from(names)),
            ],
        )
        .unwrap()],
        delta_schema(&[("id", "integer"), ("name", "string")]),
        1000,
        None,
    );
    (f, d)
}

const HOT_SQL: &str = "SELECT l.fk AS fk, l.amount AS amount, r.id AS id, r.name AS name FROM l \
                       JOIN r ON l.fk = r.id";

fn hot_spec(root: &str, partitions: u32) -> JoinSpec {
    spec_for(
        root,
        partitions,
        &["fk"],
        &["id"],
        &["fk", "amount", "id", "name"],
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hot_probe_key_is_split_into_fenced_sub_tasks_and_matches_datafusion() {
    let ((_f, fact), (_d, dim)) = hot_key_tables();
    let expected = oracle(&fact, &dim, HOT_SQL).await;
    let expected_rows: usize = expected.iter().map(RecordBatch::num_rows).sum();
    let hot_rows = (FACT_FILES * FACT_ROWS * 6 / 10) as u64;
    assert!(expected_rows as u64 > 3 * hot_rows);
    // More partitions spread colliding keys, never one hot key: at P = 4 and P = 16 the hot
    // key's partition holds all of its 60% of the probe side.
    for p in [4u32, 16] {
        let hot = partition_of(&[ScalarV1::Int64(HOT_KEY)], p);
        // Unsplit (the default skew target is far above this table): one join reads the whole
        // hot partition.
        let label = format!("hot-{p}");
        let mut spec = hot_spec(&label, p);
        spec.route = JoinRoute::Hash;
        let out = output();
        let got = run_route(
            input(&fact, request(&label, &["fk", "amount"])),
            input(&dim, request(&label, &["id", "name"])),
            spec,
            JoinOptions::default(),
            &out,
        )
        .await
        .unwrap();
        print_route(&format!("hot key P={p} unsplit"), &got.summary);
        assert_identical(&format!("hot key P={p} unsplit"), &got.batch, &expected);
        let s = &got.summary;
        assert!(s.probe_splits.is_empty() && s.hot_probe.is_empty());
        let probe = s.probe_loads[hot as usize];
        assert!(
            probe.rows >= hot_rows && probe.rows * 2 >= s.left.rows,
            "the hot partition holds at least half the probe side at P={p}"
        );
        assert_eq!(
            s.joins[hot as usize].metrics.probe_rows, probe.rows,
            "one join probes the whole hot partition"
        );
        // A skew target just above every other partition's probe side: only the hot partition
        // is over it, and it is split into fenced sub-tasks (at most 8).
        let target = s
            .probe_loads
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != hot as usize)
            .map(|(_, l)| l.bytes)
            .max()
            .unwrap_or(0)
            + 1;
        let label = format!("hot-split-{p}");
        let mut spec = hot_spec(&label, p);
        spec.route = JoinRoute::Hash;
        spec.skew.max_probe_bytes = target;
        spec.skew.max_splits = 8;
        let out = output();
        let got = run_route(
            input(&fact, request(&label, &["fk", "amount"])),
            input(&dim, request(&label, &["id", "name"])),
            spec,
            JoinOptions::default(),
            &out,
        )
        .await
        .unwrap();
        print_route(&format!("hot key P={p} split"), &got.summary);
        assert_identical(&format!("hot key P={p} split"), &got.batch, &expected);
        let s = &got.summary;
        assert_eq!(s.hot_probe, vec![hot]);
        let probe = s.probe_loads[hot as usize];
        // The hot partition is split; the sub-task count follows from its sealed bytes.
        let count = *s
            .probe_splits
            .get(&hot)
            .expect("the hot partition is split");
        assert_eq!(s.probe_splits.len(), 1);
        let wanted = probe.bytes.div_ceil(target).min(probe.parts).min(8);
        assert_eq!(u64::from(count), wanted);
        assert!(count >= 2);
        assert_eq!(s.join_stage.tasks, u64::from(p + count - 1));
        let subs: Vec<_> = s.joins.iter().filter(|j| j.partition == hot).collect();
        assert_eq!(subs.len(), count as usize);
        for (i, sub) in subs.iter().enumerate() {
            let split = sub.split.expect("a split sub-task");
            assert_eq!((split.index as usize, split.count), (i, count));
            assert_eq!(sub.task_id, JoinPlan::split_task_id(hot, i as u32));
            assert_eq!(
                (sub.metrics.split_index, sub.metrics.split_count),
                (i as u64, u64::from(count))
            );
            // Every sub-task read the whole build partition and only its probe share, and sized
            // its output batches from its own widest rows.
            assert_eq!(sub.metrics.build_rows, s.build_loads[hot as usize].rows);
            assert!(sub.metrics.output_batch_rows > 0);
            assert!(sub.metrics.probe_rows < probe.rows);
        }
        // Together they read every probe part of the partition exactly once.
        assert_eq!(
            subs.iter().map(|j| j.metrics.probe_rows).sum::<u64>(),
            probe.rows
        );
        assert_eq!(
            subs.iter().map(|j| j.metrics.probe_parts).sum::<u64>(),
            probe.parts
        );
        // The broadcast route gives the same rows.
        let mut spec = hot_spec(&format!("hot-b-{p}"), p);
        spec.route = JoinRoute::Broadcast;
        let out = output();
        let got = run_route(
            input(&fact, request(&format!("hot-b-{p}"), &["fk", "amount"])),
            input(&dim, request(&format!("hot-b-{p}"), &["id", "name"])),
            spec,
            JoinOptions::default(),
            &out,
        )
        .await
        .unwrap();
        print_route(&format!("hot key broadcast P={p}"), &got.summary);
        assert_identical(&format!("hot key broadcast P={p}"), &got.batch, &expected);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lost_or_killed_probe_sub_task_reruns_alone() {
    let ((_f, fact), (_d, dim)) = hot_key_tables();
    let expected = oracle(&fact, &dim, HOT_SQL).await;
    let hot = partition_of(&[ScalarV1::Int64(HOT_KEY)], 4);
    let mut spec = hot_spec("hot-faults", 4);
    spec.route = JoinRoute::Hash;
    spec.skew.max_probe_bytes = 32 << 10;
    spec.skew.max_splits = 4;
    // Small output parts, so the killed sub-task leaves a part behind.
    spec.part_target_bytes = Some(16 << 10);
    let lost = JoinPlan::split_task_id(hot, 1);
    let killed = JoinPlan::split_task_id(hot, 2);
    let options = JoinOptions {
        faults: JoinFaults {
            lose_first_task_answer: [lost.clone()].into(),
            kill_task: [killed.clone()].into(),
            ..JoinFaults::default()
        },
        ..JoinOptions::default()
    };
    let out = output();
    let got = run_route(
        input(&fact, request("hot-faults", &["fk", "amount"])),
        input(&dim, request("hot-faults", &["id", "name"])),
        spec,
        options,
        &out,
    )
    .await
    .unwrap();
    print_route("hot key faults", &got.summary);
    assert_identical("hot key faults", &got.batch, &expected);
    let s = &got.summary;
    assert_eq!(s.probe_splits.get(&hot), Some(&4));
    for j in &s.joins {
        let rerun = j.task_id == lost || j.task_id == killed;
        assert_eq!(
            (j.attempts, j.fence),
            if rerun { (2, 2) } else { (1, 1) },
            "{}",
            j.task_id
        );
    }
    // The exchanges never reran.
    assert_eq!(s.left.attempts, s.left.tasks);
    assert_eq!(s.right.attempts, s.right.tasks);
    assert_eq!(s.join_stage.attempts, s.join_stage.tasks + 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hot_build_partition_over_budget_fails_typed_before_any_join() {
    let ((_l, left), (_r, right)) = skewed_tables();
    let names = ["lk", "lv", "rk", "rv"];
    let requests = |id: &str| (request(id, &["k", "v"]), request(id, &["k", "v"]));
    // First learn the hot partition's build bytes.
    let mut spec = spec_for("hot-build-probe", 8, &["k"], &["k"], &names);
    spec.route = JoinRoute::Hash;
    let out = output();
    let (l, r) = requests("hot-build-probe");
    let got = run_route(
        input(&left, l),
        input(&right, r),
        spec,
        JoinOptions::default(),
        &out,
    )
    .await
    .unwrap();
    let s = &got.summary;
    assert_eq!(s.build_side, Some(JoinSideV3::Right));
    let hot = partition_of(&[ScalarV1::Int64(7)], 8);
    let hot_bytes = s.build_loads[hot as usize].bytes;
    let total: u64 = s.build_loads.iter().map(|l| l.bytes).sum();
    assert_eq!(total, s.right.bytes);
    // A budget just under the hot partition: the stage-wide admission (P x budget) passes, the
    // histogram finds the hot partition, and the run fails typed before any join starts.
    let budget = hot_bytes - 1;
    assert!(8 * budget >= total);
    let mut spec = spec_for("hot-build", 8, &["k"], &["k"], &names);
    spec.route = JoinRoute::Hash;
    spec.join = Some(HashJoinLimitsV3 {
        max_build_bytes: budget,
        ..JoinSpec::default_join_limits()
    });
    let out = output();
    let (l, r) = requests("hot-build");
    let err = run_route(
        input(&left, l),
        input(&right, r),
        spec,
        JoinOptions::default(),
        &out,
    )
    .await
    .err()
    .expect("over budget");
    eprintln!("hot build partition: {err}");
    match &err {
        JoinRunError::Task {
            stage,
            task_id,
            kind,
            message,
        } => {
            assert_eq!(kind, &LeafErrorKindV1::LimitExceeded);
            assert_eq!(stage, "join");
            assert_eq!(task_id, &format!("join-{hot:05}"));
            assert!(message.contains("before any join started"), "{message}");
        }
        other => panic!("{other}"),
    }
    let root = format!("{AUTHORIZED}hot-build/");
    assert_not_published(&out, &root, "hot-build").await;
    assert_join_stage_absent(&out, &root, "hot-build").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_oversized_dimension_falls_back_to_hash_or_is_denied_before_any_probe_task() {
    let ((_l, left), (_r, right)) = many_to_many_tables();
    let expected = oracle(&left, &right, MANY_SQL).await;
    // Auto: a dimension estimated over the broadcast cap falls back to the hash route.
    let mut spec = spec_for("fallback", 8, &["k"], &["k"], &MANY_NAMES);
    spec.broadcast.max_build_bytes = 1024;
    let out = output();
    let got = run_route(
        input(&left, request("fallback", &["k", "a"])),
        input(&right, request("fallback", &["k", "b"])),
        spec,
        JoinOptions::default(),
        &out,
    )
    .await
    .unwrap();
    print_route("fallback", &got.summary);
    let choice = got.summary.choice.clone().unwrap();
    assert_eq!((choice.route, choice.forced), (JoinRoute::Hash, false));
    assert!(choice.reason.contains("falls back"), "{}", choice.reason);
    assert_identical("fallback", &got.batch, &expected);
    // Auto: a dimension that fits but whose replication to every probe task does not.
    let mut spec = spec_for("fallback-rep", 8, &["k"], &["k"], &MANY_NAMES);
    spec.broadcast.max_replicated_bytes = choice.estimated_build_bytes;
    let out = output();
    let got = run_route(
        input(&left, request("fallback-rep", &["k", "a"])),
        input(&right, request("fallback-rep", &["k", "b"])),
        spec,
        JoinOptions::default(),
        &out,
    )
    .await
    .unwrap();
    assert_eq!(got.summary.choice.unwrap().route, JoinRoute::Hash);
    assert_identical("fallback replication", &got.batch, &expected);
    // Forced broadcast of the same dimension: the sealed build is measured and denied before
    // any probe task starts (typed), nothing is published and no join fence was ever granted.
    for (label, build, replicated) in [
        ("denied", 1024, u64::MAX),
        ("denied-rep", u64::MAX / 2, 4096),
    ] {
        let mut spec = spec_for(label, 8, &["k"], &["k"], &MANY_NAMES);
        spec.route = JoinRoute::Broadcast;
        spec.broadcast.max_build_bytes = build;
        spec.broadcast.max_replicated_bytes = replicated;
        let out = output();
        let err = run_route(
            input(&left, request(label, &["k", "a"])),
            input(&right, request(label, &["k", "b"])),
            spec,
            JoinOptions::default(),
            &out,
        )
        .await
        .err()
        .expect("denied");
        eprintln!("{label}: {err}");
        assert_eq!(err.task_kind(), Some(&LeafErrorKindV1::LimitExceeded));
        assert!(err.to_string().contains("before any probe task started"));
        let root = format!("{AUTHORIZED}{label}/");
        assert_not_published(&out, &root, label).await;
        // Task ids are per execution: the plan of this request names its join tasks.
        let probes = broadcast_plan(
            &left,
            &right,
            many_requests(label),
            spec_for(label, 8, &["k"], &["k"], &MANY_NAMES),
        )
        .await
        .join_task_ids();
        assert!(probes.len() > 1);
        for task in &probes {
            let fence = join_fence(&out, &root, label, task).await;
            assert_eq!(fence.fence, 0, "{task} never started");
            assert!(fence.winner.is_none());
        }
    }
    // A join task's own decoded cap below the build: the run admits the sealed build against
    // the lower of the route's cap and the tasks' own, so it is declined before any probe task
    // (no join is fenced only to decline), typed; nothing is published.
    let mut spec = spec_for("task-cap", 8, &["k"], &["k"], &MANY_NAMES);
    spec.route = JoinRoute::Broadcast;
    let defaults = JoinSpec::default_join_limits();
    spec.broadcast.limits = Some(BroadcastJoinLimitsV3 {
        max_part_bytes: defaults.max_part_bytes,
        max_build_bytes: 4096,
        max_pool_bytes: defaults.max_pool_bytes,
        batch_rows: defaults.batch_rows,
        max_output_rows: defaults.max_output_rows,
        max_output_bytes: defaults.max_output_bytes,
        max_buffered_bytes: defaults.max_buffered_bytes,
    });
    let out = output();
    let err = run_route(
        input(&left, request("task-cap", &["k", "a"])),
        input(&right, request("task-cap", &["k", "b"])),
        spec,
        JoinOptions::default(),
        &out,
    )
    .await
    .err()
    .expect("declined before any join");
    eprintln!("task cap: {err}");
    match &err {
        JoinRunError::Task {
            kind,
            message,
            task_id,
            ..
        } => {
            assert_eq!(kind, &LeafErrorKindV1::LimitExceeded);
            assert_eq!(task_id, "*");
            assert!(
                message.contains("before any probe task started"),
                "{message}"
            );
            assert!(message.contains("max_build_bytes 4096"), "{message}");
        }
        other => panic!("{other}"),
    }
    let root = format!("{AUTHORIZED}task-cap/");
    assert_not_published(&out, &root, "task-cap").await;
    let probes = broadcast_plan(
        &left,
        &right,
        many_requests("task-cap"),
        spec_for("task-cap", 8, &["k"], &["k"], &MANY_NAMES),
    )
    .await
    .join_task_ids();
    for task in &probes {
        assert_eq!(join_fence(&out, &root, "task-cap", task).await.fence, 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn output_caps_hold_on_the_broadcast_and_the_split_routes() {
    let ((_l, left), (_r, right)) = many_to_many_tables();
    let defaults = JoinSpec::default_join_limits();
    for (label, rows, bytes) in [("cap-rows", 500, u64::MAX), ("cap-bytes", u64::MAX, 4096)] {
        let mut spec = spec_for(label, 8, &["k"], &["k"], &MANY_NAMES);
        spec.route = JoinRoute::Broadcast;
        spec.broadcast.limits = Some(BroadcastJoinLimitsV3 {
            max_part_bytes: defaults.max_part_bytes,
            max_build_bytes: spec.broadcast.max_build_bytes,
            max_pool_bytes: defaults.max_pool_bytes,
            batch_rows: defaults.batch_rows,
            max_output_rows: rows,
            max_output_bytes: bytes,
            max_buffered_bytes: defaults.max_buffered_bytes,
        });
        let out = output();
        let err = run_route(
            input(&left, request(label, &["k", "a"])),
            input(&right, request(label, &["k", "b"])),
            spec,
            JoinOptions::default(),
            &out,
        )
        .await
        .err()
        .expect("a many-to-many blow-up over the cap");
        eprintln!("{label}: {err}");
        assert_eq!(err.task_kind(), Some(&LeafErrorKindV1::LimitExceeded));
        assert!(err.to_string().contains("max_output_"), "{err}");
        assert_not_published(&out, &format!("{AUTHORIZED}{label}/"), label).await;
    }
    // A probe sub-task enforces the cap on its own share.
    let ((_f, fact), (_d, dim)) = hot_key_tables();
    let mut spec = hot_spec("cap-split", 4);
    spec.route = JoinRoute::Hash;
    spec.skew.max_probe_bytes = 32 << 10;
    spec.join = Some(HashJoinLimitsV3 {
        max_output_rows: 4000,
        ..defaults
    });
    let out = output();
    let err = run_route(
        input(&fact, request("cap-split", &["fk", "amount"])),
        input(&dim, request("cap-split", &["id", "name"])),
        spec,
        JoinOptions::default(),
        &out,
    )
    .await
    .err()
    .expect("the hot sub-tasks blow up");
    eprintln!("cap split: {err}");
    match &err {
        JoinRunError::Task { kind, task_id, .. } => {
            assert_eq!(kind, &LeafErrorKindV1::LimitExceeded);
            assert!(task_id.contains("-s"), "a probe sub-task: {task_id}");
        }
        other => panic!("{other}"),
    }
    assert_not_published(&out, &format!("{AUTHORIZED}cap-split/"), "cap-split").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_killed_or_lost_broadcast_join_task_reruns_alone() {
    let ((_l, left), (_r, right)) = many_to_many_tables();
    let expected = oracle(&left, &right, MANY_SQL).await;
    let mut spec = spec_for("bfaults", 8, &["k"], &["k"], &MANY_NAMES);
    spec.route = JoinRoute::Broadcast;
    // Small output parts, so the killed join leaves a part behind.
    spec.part_target_bytes = Some(16 << 10);
    let plan = broadcast_plan(&left, &right, many_requests("bfaults"), spec.clone()).await;
    let builds: Vec<String> = plan
        .build
        .tasks
        .iter()
        .map(|t| t.task_id().to_string())
        .collect();
    let probes = plan.join_task_ids();
    let (killed, lost) = (probes[3].clone(), probes[5].clone());
    let options = JoinOptions {
        faults: JoinFaults {
            broadcast: ExchangeFaults {
                lose_first_answer: [builds[0].clone()].into(),
                duplicate_invocation: [builds[1].clone()].into(),
                duplicate_delivery: [builds[2].clone()].into(),
                // A second invocation of the attempt on the other placement: both write the
                // same parts under their own prefixes, one is accepted.
                cross_placement_invocation: [builds[3].clone()].into(),
            },
            kill_task: [killed.clone()].into(),
            lose_first_task_answer: [lost.clone()].into(),
            ..JoinFaults::default()
        },
        ..JoinOptions::default()
    };
    let out = output();
    let got = run_route(
        input(&left, request("bfaults", &["k", "a"])),
        input(&right, request("bfaults", &["k", "b"])),
        spec,
        options,
        &out,
    )
    .await
    .unwrap();
    print_route("broadcast faults", &got.summary);
    assert_identical("broadcast faults", &got.batch, &expected);
    let s = &got.summary;
    for j in &s.joins {
        let rerun = j.task_id == killed || j.task_id == lost;
        assert_eq!(
            (j.attempts, j.fence),
            if rerun { (2, 2) } else { (1, 1) },
            "{}",
            j.task_id
        );
    }
    // Only the lost build answer reran in the build stage; the broadcast was sealed once.
    assert_eq!(s.broadcast_stage.attempts, s.broadcast_stage.tasks + 1);
    assert_eq!(
        s.broadcast_stage.refused, 2,
        "the duplicate and the cross-placement invocations lost"
    );
    assert_eq!(s.broadcast_stage.redelivered, 1);
    assert_eq!(s.join_stage.attempts, s.join_stage.tasks + 2);
}

#[tokio::test]
async fn a_worker_refuses_a_broadcast_join_and_a_join_without_a_table_reader_refuses_it() {
    let ((_l, left), (_r, right)) = many_to_many_tables();
    let plan = broadcast_plan(
        &left,
        &right,
        many_requests("refuse"),
        spec_for("refuse", 4, &["k"], &["k"], &MANY_NAMES),
    )
    .await;
    let seal = ObjectRefV3 {
        key: OutputRootV3::parse(&plan.output_root)
            .unwrap()
            .stage_seal(&plan.execution_id, &plan.build.stage_id)
            .unwrap()
            .object_key,
        bytes: 1,
        checksum: ChecksumV3::sha256("0".repeat(64)),
    };
    let envelope = plan
        .join_envelope(0, 1, "inv", u64::MAX / 2, &seal)
        .unwrap();
    let out = output();
    // The leaf executor (what a Worker runs) answers a BroadcastJoin with a typed error.
    let outcome = axon_scan_leaf::execute_scan_to_objects(
        &envelope,
        &axon_scan_leaf::MemoryRangeReader::default(),
        out.0.as_ref(),
        &out.1,
        &axon_scan_leaf::ManualClock::new(1),
        axon_scan_leaf::ExportOptions::default(),
    )
    .await
    .unwrap();
    let error = outcome.result.outcome.unwrap_err();
    assert_eq!(error.kind, LeafErrorKindV1::UnsupportedFeature);
    assert!(error.message.contains("BroadcastJoin"), "{}", error.message);
    // A join executor without a table reader cannot fuse the probe scan.
    let outcome = axon_join_task::execute_run_partition(
        &envelope,
        out.0.as_ref(),
        &out.1,
        &axon_scan_leaf::ManualClock::new(1),
        axon_join_task::JoinOptions::default(),
    )
    .await
    .unwrap();
    let error = outcome.result.outcome.unwrap_err();
    assert_eq!(error.kind, LeafErrorKindV1::UnsupportedFeature);
    assert!(error.message.contains("table reader"), "{}", error.message);
    // A reducer refuses it too.
    let outcome = axon_reduce_task::execute_run_partition(
        &envelope,
        out.0.as_ref(),
        &out.1,
        &axon_scan_leaf::ManualClock::new(1),
        axon_reduce_task::ReduceOptions::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        outcome.result.outcome.unwrap_err().kind,
        LeafErrorKindV1::UnsupportedFeature
    );
    // Key types are refused before either route is chosen.
    let (lc, rc) = (coordinator(&left), coordinator(&right));
    let mut spec = spec_for("mismatch", 4, &["k"], &["b"], &MANY_NAMES);
    spec.route = JoinRoute::Broadcast;
    let err = plan_equijoin(
        (&lc, request("mismatch", &["k", "a"])),
        (&rc, request("mismatch", &["k", "b"])),
        spec,
    )
    .await
    .err()
    .unwrap();
    assert!(matches!(err, PlanError::JoinKeyMismatch { .. }), "{err}");
    // The hash plan of the same request is unchanged by the skew controls until run time.
    let plan = hash_plan(
        &left,
        &right,
        many_requests("hash"),
        spec_for("hash", 4, &["k"], &["k"], &MANY_NAMES),
    )
    .await;
    assert_eq!(plan.join_stage_plan().tasks.len(), 4);
}

#[tokio::test(flavor = "multi_thread")]
async fn both_routes_run_over_http_executors_into_one_store() {
    use axon_native_executor::{app, Config, OutputConfig};
    let ((_l, left), (_r, right)) = many_to_many_tables();
    let expected = oracle(&left, &right, MANY_SQL).await;
    let (store, authorized) = output();
    let parent = |uri: &str| {
        let path = uri.trim_end_matches('/');
        format!("{}/", &path[..path.rfind('/').unwrap()])
    };
    assert_eq!(parent(&left), parent(&right));
    let prefix = parent(&left);
    let mut servers = Vec::new();
    for _ in 0..3 {
        let mut config = Config::new(
            SECRET.into(),
            axon_scan_leaf::ObjectStoreRangeReader::local(),
            prefix.clone(),
        );
        config.set_concurrency(2);
        config.output = Some(OutputConfig {
            root: authorized.clone(),
            store: store.clone(),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(axum::serve(listener, app(Arc::new(config))).into_future());
        servers.push(url);
    }
    let leaf_pool = Arc::new(LeafClient::new(servers[..2].to_vec(), SECRET.into(), 1).unwrap());
    let native_pool =
        Arc::new(LeafClient::new(vec![servers[2].clone()], SECRET.into(), 2).unwrap());
    let out = (store, authorized);
    let native = format!("{}/v3/tasks", servers[2]);
    for route in [JoinRoute::Broadcast, JoinRoute::Hash] {
        let label = format!("http-{route:?}").to_lowercase();
        let mut spec = spec_for(&label, 8, &["k"], &["k"], &MANY_NAMES);
        spec.route = route;
        // The hash route's hot partitions (none is hot here at the default) would be split;
        // force splits so probe sub-tasks also run over HTTP.
        spec.skew.max_probe_bytes = 16 << 10;
        spec.skew.max_splits = 2;
        let probes = broadcast_plan(&left, &right, many_requests(&label), spec.clone())
            .await
            .join_task_ids();
        let options = JoinOptions {
            executor: Executor::Http {
                leaf_pool: leaf_pool.clone(),
                native_pool: Some(native_pool.clone()),
            },
            native_every: Some(3),
            faults: JoinFaults {
                lose_first_task_answer: [probes[1].clone(), JoinPlan::split_task_id(2, 1)].into(),
                ..JoinFaults::default()
            },
            ..JoinOptions::default()
        };
        let got = run_route(
            input(&left, request(&label, &["k", "a"])),
            input(&right, request(&label, &["k", "b"])),
            spec,
            options,
            &out,
        )
        .await
        .unwrap();
        print_route(&label, &got.summary);
        assert_identical(&label, &got.batch, &expected);
        let s = &got.summary;
        // Every join ran on the native pool.
        assert!(s
            .joins
            .iter()
            .all(|j| j.endpoint.as_deref() == Some(native.as_str())));
        if route == JoinRoute::Broadcast {
            assert!(s.broadcast_stage.placement.leaf > 0 && s.broadcast_stage.placement.native > 0);
            assert_eq!(s.joins[1].attempts, 2);
        } else {
            assert!(!s.probe_splits.is_empty());
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_corrupt_or_oversized_broadcast_part_fails_closed() {
    let ((_l, left), (_r, right)) = many_to_many_tables();
    // A broadcast part changed after sealing: every join refuses it (typed Corrupt), nothing
    // is published.
    let mut spec = spec_for("bcorrupt", 8, &["k"], &["k"], &MANY_NAMES);
    spec.route = JoinRoute::Broadcast;
    let options = JoinOptions {
        faults: JoinFaults {
            corrupt_build_part: true,
            ..JoinFaults::default()
        },
        ..JoinOptions::default()
    };
    let out = output();
    let err = run_route(
        input(&left, request("bcorrupt", &["k", "a"])),
        input(&right, request("bcorrupt", &["k", "b"])),
        spec,
        options,
        &out,
    )
    .await
    .err()
    .expect("corrupt");
    eprintln!("corrupt broadcast part: {err}");
    assert_eq!(err.task_kind(), Some(&LeafErrorKindV1::Corrupt));
    assert_not_published(&out, &format!("{AUTHORIZED}bcorrupt/"), "bcorrupt").await;
    // A broadcast part over the join's read budget is a typed cap, refused before it is read.
    let mut spec = spec_for("bpartcap", 8, &["k"], &["k"], &MANY_NAMES);
    spec.route = JoinRoute::Broadcast;
    let defaults = JoinSpec::default_join_limits();
    spec.broadcast.limits = Some(BroadcastJoinLimitsV3 {
        max_part_bytes: 1024,
        max_build_bytes: spec.broadcast.max_build_bytes,
        max_pool_bytes: defaults.max_pool_bytes,
        batch_rows: defaults.batch_rows,
        max_output_rows: defaults.max_output_rows,
        max_output_bytes: defaults.max_output_bytes,
        max_buffered_bytes: defaults.max_buffered_bytes,
    });
    let out = output();
    let err = run_route(
        input(&left, request("bpartcap", &["k", "a"])),
        input(&right, request("bpartcap", &["k", "b"])),
        spec,
        JoinOptions::default(),
        &out,
    )
    .await
    .err()
    .expect("over the part budget");
    eprintln!("broadcast part cap: {err}");
    assert_eq!(err.task_kind(), Some(&LeafErrorKindV1::LimitExceeded));
    assert!(err.to_string().contains("max_part_bytes"), "{err}");
    assert_not_published(&out, &format!("{AUTHORIZED}bpartcap/"), "bpartcap").await;
}

/// NULL and "" are distinct values on both routes, as keys (a "" key matches "", a NULL key
/// never matches) and as payloads; the typed (`arrow-row`) comparison tells them apart.
#[tokio::test(flavor = "multi_thread")]
async fn null_and_empty_strings_stay_distinct_on_both_routes() {
    let text = |values: Vec<Option<String>>| Arc::new(StringArray::from(values));
    let table = |name: &str,
                 rows: usize,
                 keys: fn(usize) -> Option<String>,
                 payload: fn(usize) -> Option<String>| {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("s", DataType::Utf8, true),
                Field::new(name, DataType::Utf8, true),
            ])),
            vec![
                text((0..rows).map(keys).collect()),
                text((0..rows).map(payload).collect()),
            ],
        )
        .unwrap();
        write_table(
            &[batch],
            delta_schema(&[("s", "string"), (name, "string")]),
            16,
            None,
        )
    };
    let (_l, left) = table(
        "p",
        40,
        |i| match i % 4 {
            0 => Some(String::new()),
            1 => None,
            2 => Some("a".into()),
            _ => Some("b".into()),
        },
        |i| match i % 3 {
            0 => None,
            1 => Some(String::new()),
            _ => Some(format!("x{i}")),
        },
    );
    let (_r, right) = table(
        "q",
        30,
        |i| match i % 3 {
            0 => Some(String::new()),
            1 => Some("a".into()),
            _ => None,
        },
        |i| (i % 2 == 1).then(String::new),
    );
    let expected = oracle(
        &left,
        &right,
        "SELECT l.s AS ls, l.p AS lp, r.s AS rs, r.q AS rq FROM l JOIN r ON l.s = r.s",
    )
    .await;
    let results = both_routes(
        "nullempty",
        (&left, &right),
        |id| (request(id, &["s", "p"]), request(id, &["s", "q"])),
        &spec_for("nullempty", 4, &["s"], &["s"], &["ls", "lp", "rs", "rq"]),
        &expected,
    )
    .await;
    for got in &results {
        let column = |name: &str| {
            got.batch
                .column(got.batch.schema().index_of(name).unwrap())
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .clone()
        };
        let (ls, lp, rq) = (column("ls"), column("lp"), column("rq"));
        assert!((0..ls.len()).any(|i| ls.is_valid(i) && ls.value(i).is_empty()));
        assert_eq!(ls.null_count(), 0, "a NULL key never matches");
        for payload in [&lp, &rq] {
            assert!(payload.null_count() > 0);
            assert!((0..payload.len()).any(|i| payload.is_valid(i) && payload.value(i).is_empty()));
        }
    }
}

/// Time travel on the broadcast route: each side is a two-version table (version 1 replaces
/// version 0's rows); the dimension and the fused probe scans are pinned to historical
/// versions and join exactly those snapshots, against the oracle at the same versions.
#[tokio::test(flavor = "multi_thread")]
async fn time_travel_pins_both_sides_of_a_broadcast_join() {
    let table = |keys: &[i64], tag: &str| {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("k", DataType::Int64, true),
                Field::new("p", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int64Array::from(keys.to_vec())),
                Arc::new(StringArray::from(
                    keys.iter()
                        .map(|k| format!("{tag}-{k}"))
                        .collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    };
    let schema = delta_schema(&[("k", "long"), ("p", "string")]);
    let l0: Vec<i64> = (0..300).collect();
    let l1: Vec<i64> = (150..450).collect();
    let r0: Vec<i64> = (0..300).step_by(2).collect();
    let r1: Vec<i64> = (0..600).step_by(3).collect();
    let (left_dir, left) = write_table(&[table(&l0, "l0")], schema.clone(), 64, None);
    append_version(
        left_dir.path(),
        1,
        &table(&l1, "l1"),
        &["part-00000.parquet"],
    );
    let (right_dir, right) = write_table(&[table(&r0, "r0")], schema, 64, None);
    append_version(
        right_dir.path(),
        1,
        &table(&r1, "r1"),
        &["part-00000.parquet"],
    );
    let sql = "SELECT l.k AS lk, l.p AS lp, r.k AS rk, r.p AS rp FROM l JOIN r ON l.k = r.k";
    let latest = oracle(&left, &right, sql).await;
    for (lv, rv) in [(0u64, 0u64), (0, 1), (1, 0)] {
        let expected = oracle_at((&left, Some(lv)), (&right, Some(rv)), sql).await;
        assert!(
            typed_rows(&expected[0].schema(), &expected)
                != typed_rows(&expected[0].schema(), &latest),
            "versions {lv}/{rv} differ from the latest"
        );
        let label = format!("btt-{lv}-{rv}");
        let pinned = |version: u64, projection: &[&str]| ScanRequest {
            snapshot_version: Some(version),
            ..request(&label, projection)
        };
        let mut spec = spec_for(&label, 4, &["k"], &["k"], &["lk", "lp", "rk", "rp"]);
        spec.route = JoinRoute::Broadcast;
        spec.build_side = Some(JoinSideV3::Right);
        let out = output();
        let got = run_route(
            input(&left, pinned(lv, &["k", "p"])),
            input(&right, pinned(rv, &["k", "p"])),
            spec,
            JoinOptions::default(),
            &out,
        )
        .await
        .unwrap();
        print_route(&label, &got.summary);
        assert_eq!(got.sealed.route, JoinRoute::Broadcast);
        assert_identical(&label, &got.batch, &expected);
    }
}

/// The output batch size is derived from the widest joined row on every route: a joined row
/// that cannot fit the output allowance alone is a typed `LimitExceeded` before DataFusion runs,
/// for a broadcast join and for a probe sub-task alike; nothing is published.
#[tokio::test(flavor = "multi_thread")]
async fn a_joined_row_too_wide_for_the_output_allowance_fails_typed_on_every_route() {
    let ((_l, left), (_r, right)) = many_to_many_tables();
    let defaults = JoinSpec::default_join_limits();
    let mut spec = spec_for("bwide", 8, &["k"], &["k"], &MANY_NAMES);
    spec.route = JoinRoute::Broadcast;
    spec.broadcast.limits = Some(BroadcastJoinLimitsV3 {
        max_part_bytes: defaults.max_part_bytes,
        max_build_bytes: spec.broadcast.max_build_bytes,
        max_pool_bytes: defaults.max_pool_bytes,
        batch_rows: defaults.batch_rows,
        max_output_rows: defaults.max_output_rows,
        max_output_bytes: 16,
        max_buffered_bytes: defaults.max_buffered_bytes,
    });
    let out = output();
    let err = run_route(
        input(&left, request("bwide", &["k", "a"])),
        input(&right, request("bwide", &["k", "b"])),
        spec,
        JoinOptions::default(),
        &out,
    )
    .await
    .err()
    .expect("too wide");
    eprintln!("broadcast too wide: {err}");
    assert_eq!(err.task_kind(), Some(&LeafErrorKindV1::LimitExceeded));
    assert!(err.to_string().contains("output allowance"), "{err}");
    assert_not_published(&out, &format!("{AUTHORIZED}bwide/"), "bwide").await;
    let ((_f, fact), (_d, dim)) = hot_key_tables();
    let mut spec = hot_spec("swide", 4);
    spec.route = JoinRoute::Hash;
    spec.skew.max_probe_bytes = 32 << 10;
    spec.join = Some(HashJoinLimitsV3 {
        max_output_bytes: 16,
        ..defaults
    });
    let out = output();
    let err = run_route(
        input(&fact, request("swide", &["fk", "amount"])),
        input(&dim, request("swide", &["id", "name"])),
        spec,
        JoinOptions::default(),
        &out,
    )
    .await
    .err()
    .expect("too wide");
    eprintln!("split too wide: {err}");
    assert_eq!(err.task_kind(), Some(&LeafErrorKindV1::LimitExceeded));
    assert!(err.to_string().contains("output allowance"), "{err}");
    assert_not_published(&out, &format!("{AUTHORIZED}swide/"), "swide").await;
}

/// An empty side means an empty result, so the output admission is skipped (both sides are
/// still read and verified, and the empty result is published) on the broadcast route too: an
/// empty broadcast build, and an empty probe whose fixed width the admission would refuse (a
/// measuring pass of the probe scan finds it empty), under an allowance no joined row fits.
#[tokio::test(flavor = "multi_thread")]
async fn an_empty_side_skips_the_output_admission_on_the_broadcast_route() {
    use delta_kernel::expressions::{Expression, Scalar};
    let ((_l, left), (_r, right)) = many_to_many_tables();
    let small = fixture("table-with-dv-small");
    let defaults = JoinSpec::default_join_limits();
    let zero_capacity = |spec: &mut JoinSpec| {
        spec.route = JoinRoute::Broadcast;
        spec.broadcast.limits = Some(BroadcastJoinLimitsV3 {
            max_part_bytes: defaults.max_part_bytes,
            max_build_bytes: spec.broadcast.max_build_bytes,
            max_pool_bytes: defaults.max_pool_bytes,
            batch_rows: defaults.batch_rows,
            max_output_rows: defaults.max_output_rows,
            max_output_bytes: 16,
            max_buffered_bytes: defaults.max_buffered_bytes,
        });
    };
    // The broadcast build is pruned by its statistics: one known-empty build task.
    let mut pruned = request("zempty-build", &["value"]);
    pruned.predicate = Some(delta_kernel::Predicate::gt(
        Expression::column(["value"]),
        Expression::Literal(Scalar::Integer(1_000_000)),
    ));
    let mut spec = spec_for("zempty-build", 4, &["k"], &["value"], &["lk", "la", "rv"]);
    spec.build_side = Some(JoinSideV3::Right);
    zero_capacity(&mut spec);
    let out = output();
    let got = run_route(
        input(&left, request("zempty-build", &["k", "a"])),
        input(&small, pruned),
        spec,
        JoinOptions::default(),
        &out,
    )
    .await
    .unwrap();
    print_route("zero capacity, empty build", &got.summary);
    assert_eq!(got.batch.num_rows(), 0);
    assert!(got.summary.joins.len() > 1);
    assert!(got.summary.joins.iter().all(|j| j.metrics.probe_rows > 0));
    // The probe (fixed-width `k`, `a`) filters every row at the leaves: the measuring pass
    // finds it empty and the admission is skipped.
    let mut filtered = request("zempty-probe", &["k", "a"]);
    filtered.predicate = Some(delta_kernel::Predicate::gt(
        Expression::column(["a"]),
        Expression::Literal(Scalar::Long(1_000_000_000)),
    ));
    let mut spec = spec_for("zempty-probe", 4, &["k"], &["k"], &MANY_NAMES);
    spec.build_side = Some(JoinSideV3::Right);
    zero_capacity(&mut spec);
    let out = output();
    let got = run_route(
        input(&left, filtered),
        input(&right, request("zempty-probe", &["k", "b"])),
        spec,
        JoinOptions::default(),
        &out,
    )
    .await
    .unwrap();
    print_route("zero capacity, empty probe", &got.summary);
    assert_eq!(got.batch.num_rows(), 0);
    assert!(got.summary.broadcast_stage.rows > 0);
    assert!(got
        .summary
        .joins
        .iter()
        .all(|j| j.metrics.probe_rows == 0 && j.metrics.build_rows > 0));
}

/// B1: a fully pruned probe side (no probe task) skips the join, never the verification of the
/// sealed build: the coordinator reads every broadcast part itself before the empty result, so
/// a build corrupted after sealing fails closed (typed `Corrupt`) and nothing is published.
#[tokio::test(flavor = "multi_thread")]
async fn a_fully_pruned_probe_still_verifies_the_sealed_build() {
    use delta_kernel::expressions::{Expression, Scalar};
    let ((_l, _left), (_r, right)) = many_to_many_tables();
    let small = fixture("table-with-dv-small");
    let pruned = |id: &str| {
        let mut r = request(id, &["value"]);
        r.predicate = Some(delta_kernel::Predicate::gt(
            Expression::column(["value"]),
            Expression::Literal(Scalar::Integer(1_000_000)),
        ));
        r
    };
    for (label, corrupt) in [("pruned-ok", false), ("pruned-corrupt", true)] {
        let mut spec = spec_for(label, 4, &["value"], &["k"], &["lv", "rk", "rb"]);
        spec.route = JoinRoute::Broadcast;
        spec.build_side = Some(JoinSideV3::Right);
        let options = JoinOptions {
            faults: JoinFaults {
                corrupt_build_part: corrupt,
                ..JoinFaults::default()
            },
            ..JoinOptions::default()
        };
        let out = output();
        let result = run_route(
            input(&small, pruned(label)),
            input(&right, request(label, &["k", "b"])),
            spec,
            options,
            &out,
        )
        .await;
        if !corrupt {
            let got = result.unwrap();
            print_route(label, &got.summary);
            assert_eq!(got.summary.joins.len(), 0, "no probe task");
            assert!(got.summary.broadcast_stage.parts > 1);
            assert_eq!(got.batch.num_rows(), 0);
            continue;
        }
        let err = result.err().expect("the corrupt build fails closed");
        eprintln!("{label}: {err}");
        assert_eq!(err.task_kind(), Some(&LeafErrorKindV1::Corrupt), "{err}");
        assert!(err
            .to_string()
            .contains("verifying the sealed broadcast build"));
        assert_not_published(&out, &format!("{AUTHORIZED}{label}/"), label).await;
    }
}

/// B4: no probe task replicates nothing. A forced broadcast of an 8 KiB build against a fully
/// pruned probe side passes a 4 KiB replication cap (the build cap still applies, and the build
/// is still verified) and publishes the empty result.
#[tokio::test(flavor = "multi_thread")]
async fn zero_probe_tasks_replicate_zero_bytes() {
    use delta_kernel::expressions::{Expression, Scalar};
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("b", DataType::Utf8, true),
    ]));
    let ids: Vec<i64> = (0..400).collect();
    let (_d, dim) = write_table(
        &[RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids.clone())),
                Arc::new(StringArray::from(
                    ids.iter()
                        .map(|i| format!("dim-{i:08}"))
                        .collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()],
        delta_schema(&[("k", "long"), ("b", "string")]),
        400,
        None,
    );
    let small = fixture("table-with-dv-small");
    let mut pruned = request("zero-rep", &["value"]);
    pruned.predicate = Some(delta_kernel::Predicate::gt(
        Expression::column(["value"]),
        Expression::Literal(Scalar::Integer(1_000_000)),
    ));
    let mut spec = spec_for("zero-rep", 4, &["value"], &["k"], &["lv", "rk", "rb"]);
    spec.route = JoinRoute::Broadcast;
    spec.build_side = Some(JoinSideV3::Right);
    spec.broadcast.max_replicated_bytes = 4096;
    let out = output();
    let got = run_route(
        input(&small, pruned),
        input(&dim, request("zero-rep", &["k", "b"])),
        spec.clone(),
        JoinOptions::default(),
        &out,
    )
    .await
    .unwrap();
    print_route("zero probe tasks", &got.summary);
    let s = &got.summary;
    assert!(
        s.broadcast_build_bytes > 4096 && s.broadcast_build_bytes < 16 << 10,
        "an 8 KiB build: {}",
        s.broadcast_build_bytes
    );
    assert_eq!(s.broadcast_replicated_bytes, 0);
    assert_eq!((s.joins.len(), s.join_stage.tasks), (0, 1));
    assert_eq!(got.batch.num_rows(), 0);
    // The build cap still applies.
    let mut capped = spec;
    capped.output_root = format!("{AUTHORIZED}zero-rep-capped/");
    capped.broadcast.max_build_bytes = 4096;
    let mut pruned = request("zero-rep-capped", &["value"]);
    pruned.predicate = Some(delta_kernel::Predicate::gt(
        Expression::column(["value"]),
        Expression::Literal(Scalar::Integer(1_000_000)),
    ));
    let out = output();
    let err = run_route(
        input(&small, pruned),
        input(&dim, request("zero-rep-capped", &["k", "b"])),
        capped,
        JoinOptions::default(),
        &out,
    )
    .await
    .err()
    .expect("over the build cap");
    assert_eq!(err.task_kind(), Some(&LeafErrorKindV1::LimitExceeded));
    assert!(err.to_string().contains("max_build_bytes 4096"), "{err}");
}

/// B5: the planner's own choice broadcasts the smaller side that fits both caps, whatever
/// `build_side` says (it steers the hash route and a forced route): a 32 MiB left and a 1 MiB
/// right with `build_side = Left` broadcast the right side, and the choice says so.
#[tokio::test(flavor = "multi_thread")]
async fn auto_broadcasts_the_smaller_eligible_side_whatever_build_side_says() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("p", DataType::Utf8, true),
    ]));
    let table = |rows: usize| {
        let ids: Vec<i64> = (0..rows as i64).collect();
        write_table(
            &[RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(ids.clone())),
                    Arc::new(StringArray::from(
                        ids.iter()
                            .map(|i| format!("{i:0>1024}"))
                            .collect::<Vec<_>>(),
                    )),
                ],
            )
            .unwrap()],
            delta_schema(&[("k", "long"), ("p", "string")]),
            4096,
            None,
        )
    };
    let (_l, left) = table(32 << 10);
    let (_r, right) = table(1 << 10);
    let (lc, rc) = (coordinator(&left), coordinator(&right));
    let names = ["lk", "lp", "rk", "rp"];
    let plan = |route: JoinRoute| {
        let mut spec = spec_for("smaller", 4, &["k"], &["k"], &names);
        spec.route = route;
        spec.build_side = Some(JoinSideV3::Left);
        plan_equijoin(
            (&lc, request("smaller", &["k", "p"])),
            (&rc, request("smaller", &["k", "p"])),
            spec,
        )
    };
    let auto = plan(JoinRoute::Auto).await.unwrap();
    eprintln!("auto: {:?}", auto.choice);
    assert_eq!(
        (auto.choice.route, auto.choice.forced, auto.choice.dimension),
        (JoinRoute::Broadcast, false, JoinSideV3::Right)
    );
    assert!(
        auto.choice.estimated_build_bytes < 4 << 20,
        "{:?}",
        auto.choice
    );
    assert!(
        auto.choice.reason.contains("smaller eligible"),
        "{}",
        auto.choice.reason
    );
    let RoutedPlan::Broadcast(broadcast) = &auto.plan else {
        panic!("auto broadcasts")
    };
    assert_eq!(broadcast.spec.build_side, JoinSideV3::Right);
    // `build_side` still steers a forced broadcast and the hash route.
    let forced = plan(JoinRoute::Broadcast).await.unwrap();
    assert_eq!(forced.choice.dimension, JoinSideV3::Left);
    let RoutedPlan::Broadcast(forced) = &forced.plan else {
        panic!("forced broadcast")
    };
    assert_eq!(forced.spec.build_side, JoinSideV3::Left);
    let hash = plan(JoinRoute::Hash).await.unwrap();
    let RoutedPlan::Hash(hash) = &hash.plan else {
        panic!("forced hash")
    };
    assert_eq!(hash.spec.build_side, JoinSideV3::Left);
}

/// B6: a corrupt sealed exchange document met by the skew histogram (a receipt changed after
/// sealing) is the same typed `Corrupt` a join's read of it would be, before any join starts;
/// nothing is published.
#[tokio::test(flavor = "multi_thread")]
async fn a_corrupt_manifest_in_the_skew_histogram_fails_typed() {
    let ((_l, left), (_r, right)) = many_to_many_tables();
    let mut spec = spec_for("hist-corrupt", 8, &["k"], &["k"], &MANY_NAMES);
    spec.route = JoinRoute::Hash;
    let options = JoinOptions {
        faults: JoinFaults {
            corrupt_left_receipt: true,
            ..JoinFaults::default()
        },
        ..JoinOptions::default()
    };
    let out = output();
    let err = run_route(
        input(&left, request("hist-corrupt", &["k", "a"])),
        input(&right, request("hist-corrupt", &["k", "b"])),
        spec,
        options,
        &out,
    )
    .await
    .err()
    .expect("corrupt");
    eprintln!("histogram: {err}");
    assert_eq!(err.task_kind(), Some(&LeafErrorKindV1::Corrupt), "{err}");
    assert!(err.to_string().contains("skew histogram"), "{err}");
    let root = format!("{AUTHORIZED}hist-corrupt/");
    assert_not_published(&out, &root, "hist-corrupt").await;
    assert_join_stage_absent(&out, &root, "hist-corrupt").await;
}

/// C2: a stage's seal is read back right after it is persisted (its totals, before anything
/// reads the stage); a seal that fails its checksum there, or one a byte longer than its
/// reference (which the store refuses before delivering its body), is the typed `Corrupt` a
/// consumer's read of it would be, on the broadcast route's build and on the hash route's
/// exchanges and join stage alike, and nothing is published.
#[tokio::test(flavor = "multi_thread")]
async fn a_corrupt_seal_on_its_first_read_is_typed_corrupt() {
    let ((_l, left), (_r, right)) = many_to_many_tables();
    for (label, route, stage, append) in [
        ("seal-broadcast", JoinRoute::Broadcast, "broadcast", false),
        ("seal-left", JoinRoute::Hash, "left", false),
        ("seal-join", JoinRoute::Hash, "join", false),
        (
            "seal-broadcast-longer",
            JoinRoute::Broadcast,
            "broadcast",
            true,
        ),
        ("seal-left-longer", JoinRoute::Hash, "left", true),
        ("seal-right-longer", JoinRoute::Hash, "right", true),
        ("seal-join-longer", JoinRoute::Hash, "join", true),
    ] {
        let mut spec = spec_for(label, 8, &["k"], &["k"], &MANY_NAMES);
        spec.route = route;
        let faults = if append {
            JoinFaults {
                append_to_seal: Some(stage.into()),
                ..JoinFaults::default()
            }
        } else {
            JoinFaults {
                corrupt_seal: Some(stage.into()),
                ..JoinFaults::default()
            }
        };
        let options = JoinOptions {
            faults,
            ..JoinOptions::default()
        };
        let out = output();
        let err = run_route(
            input(&left, request(label, &["k", "a"])),
            input(&right, request(label, &["k", "b"])),
            spec,
            options,
            &out,
        )
        .await
        .err()
        .expect("the corrupt seal fails closed");
        eprintln!("{label}: {err}");
        assert_eq!(err.task_kind(), Some(&LeafErrorKindV1::Corrupt), "{err}");
        match &err {
            JoinRunError::Task { stage: s, .. } => assert_eq!(s, stage),
            other => panic!("{other}"),
        }
        let expected = if append { "its reference" } else { "SHA-256" };
        assert!(err.to_string().contains(expected), "{err}");
        assert_not_published(&out, &format!("{AUTHORIZED}{label}/"), label).await;
    }
}
