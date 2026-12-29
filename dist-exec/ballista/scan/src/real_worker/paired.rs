//! Small paired local trials. Keep correctness checks outside both timing windows.
use super::{
    DEADLINE, Identity, RecordBatch, Rig, SchemaRef, SessionContext, TrustedQuery, canonical,
    collect, oracle,
};
use serde_json::json;
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const TABLE: &str = "multi-rg-dv";
const PIN: u64 = 1;

struct Sample {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    elapsed: Duration,
}

async fn native(rig: &Rig, sql: &str) -> Sample {
    // The parity suite caches this table. Open and decode it inside every measured sample.
    let start = Instant::now();
    let (_, table) = oracle(&rig.fixtures.join(TABLE), PIN);
    let ctx = SessionContext::new();
    ctx.register_table("fact", table).unwrap();
    let frame = ctx.sql(sql).await.unwrap();
    let schema = frame.schema().inner().clone();
    let batches = frame.collect().await.unwrap();
    Sample {
        schema,
        batches,
        elapsed: start.elapsed(),
    }
}

// A successful stream alone cannot distinguish retries from a clean single-scan trial.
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
                && id.scan == first.scan
                && id.stage == first.stage
                && id.stage_attempt == 0
                && id.task_attempt == 0
                && slices.insert(id.slice)
                && receipts.iter().any(|(received, _)| received == id)
        })
        && receipts
            .iter()
            .try_fold(0u64, |sum, (_, n)| sum.checked_add(*n))
            == Some(gets)
}

async fn worker(rig: &Rig, sql: &str, jobs: &mut HashSet<String>) -> (Sample, usize, u64) {
    rig.reset("normal").await;
    let before = rig.gets().await;
    let receipts = Arc::new(Mutex::new(Vec::new()));
    let observed = receipts.clone();

    let start = Instant::now();
    let mut options = rig.options(rig.spec(TABLE, PIN), sql);
    options.one_slice_per_task = true;
    let query = TrustedQuery::start(options, move |id, metrics| {
        observed
            .lock()
            .unwrap()
            .push((id.clone(), metrics.table_gets));
    })
    .unwrap();
    let (schema, batches) = collect(query).await.unwrap();
    let elapsed = start.elapsed();

    let gets = rig.gets().await.checked_sub(before).unwrap();
    let state = rig.state().await;
    assert_eq!(state.busy, 0);
    let requests: Vec<_> = state.requests.into_iter().map(|r| r.identity).collect();
    assert!(clean_scan(&requests, &receipts.lock().unwrap(), gets));
    assert!(jobs.insert(requests[0].job.clone()));
    (
        Sample {
            schema,
            batches,
            elapsed,
        },
        requests.len(),
        gets,
    )
}

pub(super) async fn measure(rig: &Rig) {
    let mut jobs = HashSet::new();
    let mut samples = Vec::new();
    // Both queries reference the two columns decoded by the native oracle.
    for sql in [
        "SELECT id, value IS NULL AS missing FROM fact",
        "SELECT id % 7 AS grp, SUM(id), COUNT(value) FROM fact GROUP BY id % 7",
    ] {
        let mut reference = None;
        for native_first in [true, false] {
            let (local, (remote, scans, gets)) = if native_first {
                (native(rig, sql).await, worker(rig, sql, &mut jobs).await)
            } else {
                let result = worker(rig, sql, &mut jobs).await;
                (native(rig, sql).await, result)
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
            samples.push(json!({
                "sql": sql, "native_first": native_first, "rows": count,
                "native_us": local.elapsed.as_micros(), "ballista_us": remote.elapsed.as_micros(),
                "worker_scans": scans, "worker_table_gets": gets
            }));
        }
    }
    let report = json!({
        "schema": "axon-local-sql-pairs-v1", "table": TABLE, "snapshot": PIN,
        "scope": "fresh_query_to_collected_rows", "cache_state": "unverified",
        "adaptive": false, "one_slice_per_task": true, "scan_slots": 1, "samples": samples
    });
    println!("local_sql_pairs {report}");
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
