//! Local, finite backlog. A slot is released when the Door response body
//! finishes, including on refusal. Ownership checks and readback follow drain.
use futures::{stream, StreamExt};
use serde_json::{json, Value};
use std::future::Future;
use std::time::{Duration, Instant};

pub struct Timing {
    start: Duration,
    finish: Duration,
}

pub struct Window {
    elapsed: Duration,
    times: Vec<Timing>,
}

pub async fn run<T, F, Fut>(
    refill: bool,
    attempts: usize,
    width: usize,
    submit: F,
) -> (Vec<T>, Window)
where
    F: Fn(usize) -> Fut,
    Fut: Future<Output = T>,
{
    assert!((1..=attempts).contains(&width));
    let origin = Instant::now();
    let request = |index| {
        let submit = &submit;
        async move {
            let start = origin.elapsed();
            let answer = submit(index).await;
            let finish = origin.elapsed();
            (index, answer, Timing { start, finish })
        }
    };
    let mut completed = Vec::with_capacity(attempts);
    // Both arms use the same HTTP path and one estimate. Only the barrier differs.
    let stride = if refill { attempts } else { width };
    for first in (0..attempts).step_by(stride) {
        let range = first..(first + stride).min(attempts);
        let mut jobs = stream::iter(range).map(request).buffer_unordered(width);
        while let Some(item) = jobs.next().await {
            completed.push(item);
        }
    }
    let elapsed = origin.elapsed();
    // The caller checks IDs and ownership in submission order, never completion order.
    completed.sort_unstable_by_key(|(index, _, _)| *index);
    let (answers, times) = completed.into_iter().map(|(_, a, t)| (a, t)).unzip();
    (answers, Window { elapsed, times })
}

pub struct Outcome<'a> {
    pub execution_id: &'a str,
    pub status: u16,
    pub identical: bool,
    pub arrival_to_slot_ms: Option<u64>,
}

fn distribution(mut values: Vec<u64>) -> Value {
    if values.is_empty() {
        return Value::Null;
    }
    values.sort_unstable();
    let rank = |p: usize| values[(values.len() * p).div_ceil(100) - 1];
    json!({"n":values.len(),"p50":rank(50),"p95":rank(95),"p99":rank(99),"max":rank(100)})
}

impl Window {
    pub fn report(&self, outcomes: &[Outcome<'_>]) -> Value {
        assert_eq!(self.times.len(), outcomes.len());
        let mut starts = vec![];
        let mut finishes = vec![];
        let mut active = vec![];
        let mut verified = vec![];
        let mut server = vec![];
        let mut samples = vec![];
        let mut total_active = Duration::ZERO;
        for (time, answer) in self.times.iter().zip(outcomes) {
            let start = time.start.as_micros() as u64;
            let end = time.finish.as_micros() as u64;
            total_active += time.finish - time.start;
            starts.push(start);
            finishes.push(end);
            active.push(end - start);
            if answer.status == 200 && answer.identical {
                verified.push(end - start);
            }
            if let Some(ms) = answer.arrival_to_slot_ms {
                server.push(ms);
            }
            samples.push(json!({"execution_id":answer.execution_id,
                "client_wait_us":start, "active_us":end-start, "completion_us":end}));
        }
        let n = outcomes.len();
        let count = |s| outcomes.iter().filter(|o| o.status == s).count();
        let seconds = self.elapsed.as_secs_f64();
        let rate = |num: f64| (seconds > 0.0).then(|| num / seconds);
        json!({
            "elapsed_s":seconds, "attempts":n, "verified":verified.len(),
            "verified_publications_per_second":rate(verified.len() as f64),
            "attempts_per_second":rate(n as f64),
            "mean_in_flight":rate(total_active.as_secs_f64()),
            "http_200":count(200), "unverified_200":count(200) - verified.len(),
            "http_503":count(503), "http_503_fraction":count(503) as f64 / n as f64,
            "transport_unknown":count(0), "other_http":n-count(200)-count(503)-count(0),
            "client_wait_us":distribution(starts), "completion_us":distribution(finishes),
            "active_us":distribution(active), "verified_active_us":distribution(verified),
            "arrival_to_slot_ms":distribution(server), "samples":samples,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::{channel::oneshot, executor::block_on, poll};
    use std::cell::{Cell, RefCell};

    #[test]
    fn only_refill_starts_a_replacement_while_the_straggler_is_pending() {
        for refill in [false, true] {
            let (release, gate) = oneshot::channel();
            let gate = RefCell::new(Some(gate));
            let started = Cell::new(0);
            block_on(async {
                let started = &started;
                let gate = &gate;
                let submit = |index| async move {
                    started.set(started.get() + 1);
                    if index == 0 {
                        let blocker = gate.take().unwrap();
                        blocker.await.unwrap();
                    }
                    100 + index
                };
                let mut jobs = Box::pin(run(refill, 5, 2, submit));
                assert!(poll!(&mut jobs).is_pending());
                assert_eq!(started.get(), if refill { 5 } else { 2 });
                release.send(()).unwrap();
                assert_eq!(jobs.await.0, vec![100, 101, 102, 103, 104]);
            });
        }
    }

    #[test]
    fn no_permit_leak_or_oversubscription() {
        let (open, gate) = oneshot::channel();
        let started = Cell::new(0);
        let gate = futures::FutureExt::shared(gate);
        block_on(async {
            let mut jobs = Box::pin(run(true, 1024, 128, |_| {
                started.set(started.get() + 1);
                gate.clone()
            }));
            assert!(poll!(&mut jobs).is_pending());
            assert_eq!(started.get(), 128);
            open.send(()).unwrap();
            assert_eq!(jobs.await.0.len(), 1024);
            assert_eq!(started.get(), 1024);
        });
    }

    #[test]
    fn a_refusal_transport_loss_or_failed_oracle_never_counts_as_success() {
        let outcomes: Vec<_> = [
            (200, true),
            (503, false),
            (0, false),
            (200, false),
            (409, false),
        ]
        .into_iter()
        .map(|(status, identical)| Outcome {
            execution_id: "id",
            status,
            identical,
            arrival_to_slot_ms: None,
        })
        .collect();
        let report = Window {
            elapsed: Duration::from_secs(2),
            times: (0..5)
                .map(|i| Timing {
                    start: Duration::from_millis(i * 100),
                    finish: Duration::from_millis(i * 100 + 300),
                })
                .collect(),
        }
        .report(&outcomes);
        assert_eq!(report["verified_publications_per_second"], 0.5);
        assert_eq!(report["http_503_fraction"], 0.2);
        assert_eq!(report["transport_unknown"], 1);
        assert_eq!(report["unverified_200"], 1);
        assert_eq!(report["other_http"], 1);
        assert_eq!(report["active_us"]["p95"], 300000);
        assert_eq!(report["client_wait_us"]["p95"], 400000);
        assert_eq!(report["completion_us"]["p95"], 700000);
        assert!(report["arrival_to_slot_ms"].is_null());
    }
}
