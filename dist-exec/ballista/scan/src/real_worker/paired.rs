//! Small paired local trials. Keep correctness checks outside both timing windows.
use super::{
    DEADLINE, Identity, RecordBatch, Rig, SchemaRef, SessionContext, TrustedQuery, canonical,
    collect, oracle,
};
use crate::admission::PlanningBudget;
use crate::scan::{Runner, Scan};
use crate::{AdmissionRegistry, HostQuery, HttpScanRunner, read_only_sql_options};
use axon_scan_task::stream::Metrics;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::execution::TaskContext;
use datafusion::physical_plan::{ExecutionPlan, collect as collect_plan};
use datafusion::prelude::SessionConfig;
use serde_json::{Value, json};
use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const TABLE: &str = "multi-rg-dv";
const PIN: u64 = 1;

struct Sample {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    elapsed: Duration,
}

#[derive(Clone, Copy)]
struct Scale {
    table: &'static str,
    files: usize,
    rows_per_file: u64,
    join: bool,
}

impl Scale {
    fn check_files(self, requests: &[super::Request]) {
        let mut expected: Vec<_> = (0..self.files)
            .map(|index| {
                (
                    format!(
                        "s3://tables/fixtures/{}/part-{index:03}.parquet",
                        self.table
                    ),
                    self.rows_per_file,
                )
            })
            .collect();
        if self.join {
            expected.push((
                "s3://tables/fixtures/paired-dim/dim.parquet".to_owned(),
                256,
            ));
        }
        let mut actual: Vec<_> = requests
            .iter()
            .flat_map(|r| r.inputs.iter().cloned())
            .collect();
        actual.sort();
        expected.sort();
        assert_eq!(actual, expected, "scheduled file and row-group coverage");
    }

    fn check_groups(self, batches: &[RecordBatch]) {
        let groups: i64 = if self.join { 16 } else { 256 };
        let rows = (self.files as i64 * self.rows_per_file as i64) / groups;
        let mut seen = HashSet::new();
        for batch in batches {
            let column = |i| {
                batch
                    .column(i)
                    .as_any()
                    .downcast_ref::<super::Int64Array>()
                    .unwrap()
            };
            for i in 0..batch.num_rows() {
                let key = column(0).value(i);
                assert!((0..groups).contains(&key) && seen.insert(key));
                assert_eq!(column(1).value(i), rows);
                assert_eq!(
                    column(2).value(i),
                    rows * key + groups * rows * (rows - 1) / 2
                );
            }
        }
        assert_eq!(seen.len(), groups as usize);
    }
}

async fn native(rig: &Rig, sql: &str, scale: Option<Scale>) -> Sample {
    // The parity suite caches this table. Open and decode it inside every measured sample.
    let start = Instant::now();
    let (name, pin) = scale.map_or((TABLE, PIN), |s| (s.table, 0));
    let (_, table) = oracle(&rig.fixtures.join(name), pin);
    let ctx = if scale.is_some() {
        SessionContext::new_with_config(SessionConfig::new().with_target_partitions(super::SLOTS))
    } else {
        SessionContext::new()
    };
    ctx.register_table("fact", table).unwrap();
    if scale.is_some_and(|s| s.join) {
        let (_, dimension) = oracle(&rig.fixtures.join("paired-dim"), 0);
        ctx.register_table("dim", dimension).unwrap();
    }
    let frame = ctx.sql(sql).await.unwrap();
    let schema = frame.schema().inner().clone();
    let batches = frame.collect().await.unwrap();
    Sample {
        schema,
        batches,
        elapsed: start.elapsed(),
    }
}

// A successful stream alone cannot distinguish retries from a clean trial.
// Match every physical request to exactly one final receipt, in any arrival order.
fn clean_scan(requests: &[Identity], receipts: &[(Identity, u64)], gets: u64) -> bool {
    let Some(first) = requests.first() else {
        return false;
    };
    let mut slices = HashSet::new();
    gets > 0
        && requests.len() == receipts.len()
        && requests.iter().all(|id| {
            id.job == first.job
                && id.stage_attempt == 0
                && id.task_attempt == 0
                && slices.insert((id.stage, id.scan, id.slice))
                && receipts.iter().any(|(received, _)| received == id)
        })
        && receipts
            .iter()
            .try_fold(0u64, |sum, (_, n)| sum.checked_add(*n))
            == Some(gets)
}

#[derive(Clone, Copy)]
enum Engine {
    Direct,
    Ballista,
}

// Test-only control. Use the same admitted physical scans and private Worker
// transport, attaching the runner directly in place of scheduler deserialization.
// Every job is new, and each (scan, slice) is a distinct physical attempt.
async fn direct(
    query: HostQuery,
    record: impl Fn(&Identity, Metrics) + Send + Sync + 'static,
) -> (SchemaRef, Vec<RecordBatch>) {
    let budget = PlanningBudget::new(query.deadline);
    let registry = Arc::new(AdmissionRegistry::for_host(budget.clone()));
    let runner = Arc::new(Runner {
        inner: Arc::new(
            HttpScanRunner::new(query.worker, &query.leaf_secret, query.deadline, record).unwrap(),
        ),
        slots: Arc::new(tokio::sync::Semaphore::new(
            query.max_concurrent_scans.get(),
        )),
    });
    let result = tokio::time::timeout_at(query.deadline, async {
        let ctx = SessionContext::new_with_config(
            SessionConfig::new().with_target_partitions(super::SLOTS),
        );
        for spec in query.tables {
            let name = spec.name.clone();
            let table = registry.admit(spec).await.unwrap();
            ctx.register_table(name.as_str(), table).unwrap();
        }
        let logical = ctx
            .sql_with_options(&query.sql, read_only_sql_options())
            .await
            .unwrap()
            .into_optimized_plan()
            .unwrap();
        let plan = ctx.state().create_physical_plan(&logical).await.unwrap();
        let plan = plan
            .transform_up(|node| {
                let Some(scan) = node.downcast_ref::<Scan>() else {
                    return Ok(Transformed::no(node));
                };
                let bound =
                    Scan::new(scan.node.clone(), scan.slices.clone(), Some(runner.clone()))?;
                Ok(Transformed::yes(Arc::new(bound) as Arc<dyn ExecutionPlan>))
            })
            .unwrap()
            .data;
        let job = uuid::Uuid::new_v4().simple();
        let task = TaskContext::from(&ctx.state()).with_task_id(format!("TID {job}/0.0/0.0"));
        let schema = plan.schema();
        let rows = collect_plan(plan, Arc::new(task)).await.unwrap();
        (schema, rows)
    })
    .await;
    budget.stop();
    budget.drain().await;
    result.expect("direct Worker SQL deadline")
}

async fn worker(
    rig: &Rig,
    sql: &str,
    jobs: &mut HashSet<String>,
    scale: Option<Scale>,
    slots: usize,
    engine: Engine,
) -> (Sample, Value) {
    rig.reset(if scale.is_some() { "paired" } else { "normal" })
        .await;
    let before = rig.gets().await;
    let receipts = Arc::new(Mutex::new(Vec::new()));
    let observed = receipts.clone();

    let start = Instant::now();
    let fact = scale.map_or_else(
        || rig.spec(TABLE, PIN),
        |s| rig.spec_with_columns(s.table, 0, vec!["id".into(), "grp".into()]),
    );
    let mut options = rig.options(fact, sql);
    if scale.is_some_and(|s| s.join) {
        let mut dim = rig.spec_with_columns("paired-dim", 0, vec!["grp".into(), "region".into()]);
        dim.name = "dim".into();
        options.tables.push(dim);
    }
    options.max_concurrent_scans = NonZeroUsize::new(slots).unwrap();
    options.one_slice_per_task = true;
    let bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let read = bytes.clone();
    let record = move |id: &Identity, metrics: Metrics| {
        read.fetch_add(metrics.bytes_fetched, std::sync::atomic::Ordering::Relaxed);
        observed
            .lock()
            .unwrap()
            .push((id.clone(), metrics.table_gets));
    };
    let (schema, batches) = match engine {
        Engine::Direct => direct(options, record).await,
        Engine::Ballista => {
            let query = TrustedQuery::start(options, record).unwrap();
            collect(query).await.unwrap()
        }
    };
    let elapsed = start.elapsed();

    let gets = rig.gets().await.checked_sub(before).unwrap();
    let state = rig.state().await;
    assert_eq!(state.busy, 0);
    if let Some(s) = scale {
        s.check_files(&state.requests);
        assert!(state.peak_concurrent > 0);
    }
    let requests: Vec<_> = state.requests.into_iter().map(|r| r.identity).collect();
    assert!(clean_scan(&requests, &receipts.lock().unwrap(), gets));
    assert!(jobs.insert(requests[0].job.clone()));
    (
        Sample {
            schema,
            batches,
            elapsed,
        },
        json!({
            "worker_scans": requests.len(), "worker_table_gets": gets,
            "worker_bytes": bytes.load(std::sync::atomic::Ordering::Relaxed),
            "proxy_peak": state.peak_concurrent,
        }),
    )
}

async fn pairs(
    rig: &Rig,
    jobs: &mut HashSet<String>,
    sql: &str,
    scale: Option<Scale>,
) -> Vec<Value> {
    let mut samples = Vec::new();
    let mut reference = None;
    let schedule: &[(usize, bool)] = if scale.is_some() {
        &[(1, true), (3, false), (3, true), (1, false)]
    } else {
        &[(1, true), (1, false)]
    };
    for &(slots, native_first) in schedule {
        let (local, (remote, metrics)) = if native_first {
            (
                native(rig, sql, scale).await,
                worker(rig, sql, jobs, scale, slots, Engine::Ballista).await,
            )
        } else {
            let result = worker(rig, sql, jobs, scale, slots, Engine::Ballista).await;
            (native(rig, sql, scale).await, result)
        };
        for elapsed in [local.elapsed, remote.elapsed] {
            assert!(!elapsed.is_zero() && elapsed <= DEADLINE);
        }
        assert_eq!(local.schema, remote.schema, "{sql}");
        let rows = canonical(&local.batches, &local.schema);
        assert!(!rows.is_empty());
        assert_eq!(rows, canonical(&remote.batches, &remote.schema), "{sql}");
        let count = rows.len();
        let current = (local.schema, rows);
        assert_eq!(reference.get_or_insert_with(|| current.clone()), &current);
        let mut sample = json!({
            "sql": sql, "native_first": native_first, "rows": count,
            "native_us": local.elapsed.as_micros(), "ballista_us": remote.elapsed.as_micros(),
            "worker_scans": metrics["worker_scans"], "worker_table_gets": metrics["worker_table_gets"]
        });
        if let Some(s) = scale {
            s.check_groups(&remote.batches);
            sample["scan_slots"] = json!(slots);
            sample["worker_bytes"] = metrics["worker_bytes"].clone();
            sample["proxy_peak"] = metrics["proxy_peak"].clone();
        }
        samples.push(sample);
    }
    samples
}

pub(super) async fn measure(rig: &Rig) {
    let mut jobs = HashSet::new();
    let mut samples = Vec::new();
    for sql in [
        "SELECT id, value IS NULL AS missing FROM fact",
        "SELECT id % 7 AS grp, SUM(id), COUNT(value) FROM fact GROUP BY id % 7",
    ] {
        samples.extend(pairs(rig, &mut jobs, sql, None).await);
    }
    let report = json!({
        "schema": "axon-local-sql-pairs-v1", "table": TABLE, "snapshot": PIN,
        "scope": "fresh_query_to_collected_rows", "cache_state": "unverified",
        "adaptive": false, "one_slice_per_task": true, "scan_slots": 1, "samples": samples
    });
    println!("local_sql_pairs {report}");
}

const QUERIES: [(bool, &str); 2] = [
    (
        false,
        "SELECT grp, COUNT(*) AS n, SUM(id) AS total FROM fact GROUP BY grp",
    ),
    (
        true,
        "SELECT d.region, COUNT(*) AS n, SUM(f.id) AS total FROM fact f JOIN dim d ON f.grp = d.grp GROUP BY d.region",
    ),
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the three-slot local Worker rig"]
async fn scaled() {
    let rig = Rig::open();
    rig.command("resume").await;
    let mut jobs = HashSet::new();
    for (table, files, rows_per_file) in [("paired-8", 8, 4096), ("paired-32", 32, 32768)] {
        for (join, sql) in QUERIES {
            let scale = Scale {
                table,
                files,
                rows_per_file,
                join,
            };
            let samples = pairs(&rig, &mut jobs, sql, Some(scale)).await;
            let report = json!({
                "schema": "axon-local-scaled-sql-v1", "table": table, "snapshot": 0,
                "fact_files": files, "fact_rows": files as u64 * rows_per_file, "join": join,
                "scope":"fresh_query_to_collected_rows", "cache_state":"unverified",
                "adaptive":false, "one_slice_per_task":true, "samples": samples
            });
            println!("scaled_sql_pairs {report}");
        }
    }
}

fn same_reads(a: &Value, b: &Value) -> bool {
    ["worker_scans", "worker_bytes", "worker_table_gets"]
        .iter()
        .all(|&key| {
            a[key]
                .as_u64()
                .is_some_and(|count| count > 0 && b[key].as_u64() == Some(count))
        })
}

async fn matched_pairs(
    rig: &Rig,
    jobs: &mut HashSet<String>,
    sql: &str,
    scale: Scale,
) -> Vec<Value> {
    // Balance both execution order and slot count. These are individual
    // end-to-end observations, never a percentile or pass/fail speed gate.
    let mut samples = Vec::new();
    let oracle = native(rig, sql, Some(scale)).await;
    let expected = canonical(&oracle.batches, &oracle.schema);
    scale.check_groups(&oracle.batches);
    for (i, slots) in [1, 3, 3, 1, 3, 1, 1, 3].into_iter().enumerate() {
        let direct_first = i % 2 == 0;
        let order = if direct_first {
            [Engine::Direct, Engine::Ballista]
        } else {
            [Engine::Ballista, Engine::Direct]
        };
        let mut first = worker(rig, sql, jobs, Some(scale), slots, order[0]).await;
        let mut second = worker(rig, sql, jobs, Some(scale), slots, order[1]).await;
        if !direct_first {
            std::mem::swap(&mut first, &mut second);
        }
        let (local, local_io) = first;
        let (distributed, distributed_io) = second;
        assert!(
            same_reads(&local_io, &distributed_io),
            "storage work changed: {local_io} {distributed_io}"
        );
        for sample in [&local, &distributed] {
            assert!(!sample.elapsed.is_zero() && sample.elapsed <= DEADLINE);
            assert_eq!(sample.schema, oracle.schema, "{sql}");
            assert_eq!(
                canonical(&sample.batches, &sample.schema),
                expected,
                "{sql}"
            );
            scale.check_groups(&sample.batches);
        }
        samples.push(json!({
            "scan_slots": slots, "direct_first": direct_first,
            "direct_us": local.elapsed.as_micros(),
            "ballista_us": distributed.elapsed.as_micros(),
            "direct": local_io, "ballista": distributed_io,
        }));
    }
    samples
}

#[tokio::test]
#[ignore = "requires the three-slot local Worker rig"]
async fn matched() {
    let rig = Rig::open();
    rig.command("resume").await;
    let mut jobs = HashSet::new();
    for (table, files, rows_per_file) in [("paired-8", 8, 4096), ("paired-32", 32, 32768)] {
        for (join, sql) in QUERIES {
            let scale = Scale {
                table,
                files,
                rows_per_file,
                join,
            };
            let samples = matched_pairs(&rig, &mut jobs, sql, scale).await;
            let report = json!({
                "schema":"axon-shared-worker-sql-v1", "table":table, "snapshot":0,
                "sql":sql, "join":join, "fact_rows":files as u64 * rows_per_file,
                "scope":"fresh_query_to_collected_rows", "cache_state":"unverified",
                "storage":"stage_c_miniflare_tables", "samples":samples,
            });
            println!("shared_worker_pairs {report}");
        }
    }
    assert_eq!(jobs.len(), 64);
}

#[test]
fn matched_storage_needs_positive_counts_and_ignores_overlap() {
    let a = json!({"worker_scans":8, "worker_bytes":123, "worker_table_gets":16, "proxy_peak":1});
    let mut b = a.clone();
    b["proxy_peak"] = json!(3);
    assert!(same_reads(&a, &b));
    for key in ["worker_scans", "worker_bytes", "worker_table_gets"] {
        let mut changed = b.clone();
        changed[key] = json!(9);
        assert!(!same_reads(&a, &changed));
        changed[key] = json!(0);
        assert!(!same_reads(&changed, &changed));
        changed.as_object_mut().unwrap().remove(key);
        assert!(!same_reads(&changed, &changed));
    }
}

#[test]
fn match_physical_scans_once_and_reject_retry_or_unaccounted_reads() {
    let a = Identity {
        job: "j".into(),
        stage: 1,
        stage_attempt: 0,
        task: 2,
        task_attempt: 0,
        scan: 3,
        slice: 0,
    };
    let b = Identity {
        task: 3,
        slice: 1,
        ..a.clone()
    };
    let receipts = [(b.clone(), 2), (a.clone(), 1)];
    let other = Identity {
        scan: 4,
        ..a.clone()
    };
    assert!(clean_scan(
        &[a.clone(), other.clone()],
        &[(a.clone(), 1), (other, 3)],
        4
    ));
    let mut requests = [a.clone(), b.clone()];
    assert!(clean_scan(&requests, &receipts, 3));
    assert!(!clean_scan(&[], &[], 0));
    assert!(!clean_scan(&requests, &receipts, 2));
    assert!(!clean_scan(&requests, &receipts[..1], 2));
    assert!(!clean_scan(&requests, &[(a.clone(), 1), (a.clone(), 2)], 3));
    requests[1] = a.clone();
    assert!(!clean_scan(&requests, &receipts, 3));
    for bad in [
        Identity {
            job: "other".into(),
            ..b.clone()
        },
        Identity {
            task_attempt: 1,
            ..b.clone()
        },
        Identity {
            stage_attempt: 1,
            ..b.clone()
        },
        Identity {
            slice: 0,
            ..b.clone()
        },
    ] {
        requests[1] = bad.clone();
        assert!(!clean_scan(&requests, &[(a.clone(), 1), (bad, 2)], 3));
    }
}
