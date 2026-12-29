//! Bounded admission of executions: at most `max_running` run at once, at most `max_queued` wait
//! (each at most `queue_wait` counted from its arrival, and never past its own deadline), and
//! anything beyond is `503 busy` with `Retry-After`. The bound on outstanding requests
//! (`max_running + max_queued`, planning included) is taken at arrival, before the request gets
//! an actor of its own ([`Admission::arrive`]).
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axon_scan_task::location::TableRoot;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::api::QuerySpecV1;
use crate::plan::Catalog;

/// The coordinator authenticates one deployment credential. Limit work on
/// catalog roots rather than trusting a caller-provided identity or alias.
#[derive(Default)]
pub(crate) struct TableAdmission {
    by_uri: BTreeMap<String, Arc<Semaphore>>,
    pub refused: AtomicU64,
}

impl TableAdmission {
    pub fn new(catalog: &Catalog) -> Self {
        let mut admission = Self::default();
        let Some(limit) = catalog.max_outstanding_per_table else {
            return admission;
        };
        let mut roots = Vec::<(TableRoot, Arc<Semaphore>)>::new();
        for uri in catalog.uris() {
            let root = TableRoot::parse(uri).expect("catalog validated the table root");
            let permits = match roots.iter().find(|(other, _)| {
                root.physically_overlaps(other) && root.object_prefix() == other.object_prefix()
            }) {
                Some((_, permits)) => permits.clone(),
                None => {
                    let permits = Arc::new(Semaphore::new(limit));
                    roots.push((root, permits.clone()));
                    permits
                }
            };
            admission.by_uri.insert(uri.to_owned(), permits);
        }
        admission
    }

    /// Acquire every known input once, without waiting. On contention the
    /// partially acquired permits are dropped. Unknown names are left to the
    /// planner, which returns its normal unknown_table error.
    pub fn acquire(
        &self,
        catalog: &Catalog,
        query: &QuerySpecV1,
    ) -> Option<Vec<OwnedSemaphorePermit>> {
        let mut permits = Vec::<OwnedSemaphorePermit>::new();
        if !self.by_uri.is_empty() {
            for input in query.inputs() {
                let Some(uri) = catalog.uri(&input.table) else {
                    continue;
                };
                let pool = &self.by_uri[uri];
                if permits.iter().any(|p| Arc::ptr_eq(pool, p.semaphore())) {
                    continue;
                }
                let Ok(permit) = pool.clone().try_acquire_owned() else {
                    self.refused.fetch_add(1, Ordering::Relaxed);
                    return None;
                };
                permits.push(permit);
            }
        }
        Some(permits)
    }
}

pub struct Admission {
    outstanding: Arc<Semaphore>,
    slots: Arc<Semaphore>,
    max_running: usize,
    max_queued: usize,
    queue_wait: Duration,
    queued: AtomicUsize,
    pub admitted: AtomicU64,
    pub admitted_after_queueing: AtomicU64,
    pub refused_busy: AtomicU64,
}

/// An outstanding request's place (released when dropped) and its arrival.
pub struct Ticket {
    _permit: OwnedSemaphorePermit,
    pub(crate) tenant: Option<crate::tenant::RequestShare>,
    pub(crate) tables: Vec<OwnedSemaphorePermit>,
    arrived: Instant,
    queue_wait: Duration,
}

impl Ticket {
    pub fn arrived(&self) -> Instant {
        self.arrived
    }

    /// What is left of the queue wait counted from arrival, and never past `deadline_left_ms`.
    pub fn wait_left(&self, deadline_left_ms: u64) -> Duration {
        self.queue_wait
            .saturating_sub(self.arrived.elapsed())
            .min(Duration::from_millis(deadline_left_ms))
    }
}

/// Counts one waiter while it waits; released however the wait ends (also when the waiting
/// future is dropped).
struct Waiting<'a>(&'a AtomicUsize);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Why admission refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refused {
    /// Every slot is taken and the queue is full, or the wait ran out.
    Busy,
}

impl Admission {
    pub fn new(max_running: usize, max_queued: usize, queue_wait: Duration) -> Self {
        Self {
            outstanding: Arc::new(Semaphore::new(max_running.saturating_add(max_queued))),
            slots: Arc::new(Semaphore::new(max_running)),
            max_running,
            max_queued,
            queue_wait,
            queued: AtomicUsize::new(0),
            admitted: AtomicU64::new(0),
            admitted_after_queueing: AtomicU64::new(0),
            refused_busy: AtomicU64::new(0),
        }
    }

    pub fn running(&self) -> usize {
        self.max_running
            .saturating_sub(self.slots.available_permits())
    }

    pub fn queued(&self) -> usize {
        self.queued.load(Ordering::SeqCst)
    }

    pub fn max_running(&self) -> usize {
        self.max_running
    }

    pub fn max_queued(&self) -> usize {
        self.max_queued
    }

    /// The bound on outstanding requests (planning, queued and running).
    pub fn max_outstanding(&self) -> usize {
        self.max_running.saturating_add(self.max_queued)
    }

    pub fn outstanding(&self) -> usize {
        self.max_outstanding()
            .saturating_sub(self.outstanding.available_permits())
    }

    /// A place for a request that arrived at `arrived`, or `None` (busy) when the bound on
    /// outstanding requests is reached: taken before the request is given an actor.
    pub fn arrive(&self, arrived: Instant) -> Option<Ticket> {
        match self.outstanding.clone().try_acquire_owned() {
            Ok(permit) => Some(Ticket {
                _permit: permit,
                tenant: None,
                tables: Vec::new(),
                arrived,
                queue_wait: self.queue_wait,
            }),
            Err(_) => {
                self.refused_busy.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }

    /// A slot, waiting at most `min(queue_wait, budget)` when the queue has room.
    pub async fn admit(&self, budget: Duration) -> Result<OwnedSemaphorePermit, Refused> {
        if let Ok(permit) = self.slots.clone().try_acquire_owned() {
            self.admitted.fetch_add(1, Ordering::Relaxed);
            return Ok(permit);
        }
        let waiting = self.queued.fetch_add(1, Ordering::SeqCst);
        let guard = Waiting(&self.queued);
        let permit = if waiting < self.max_queued {
            tokio::time::timeout(
                self.queue_wait.min(budget),
                self.slots.clone().acquire_owned(),
            )
            .await
            .ok()
            .and_then(Result::ok)
        } else {
            None
        };
        drop(guard);
        match permit {
            Some(permit) => {
                self.admitted.fetch_add(1, Ordering::Relaxed);
                self.admitted_after_queueing.fetch_add(1, Ordering::Relaxed);
                Ok(permit)
            }
            None => {
                self.refused_busy.fetch_add(1, Ordering::Relaxed);
                Err(Refused::Busy)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn slots_then_a_bounded_queue_then_busy() {
        let admission = Arc::new(Admission::new(1, 1, Duration::from_secs(5)));
        let first = admission.admit(Duration::from_secs(5)).await.unwrap();
        let queued = {
            let admission = admission.clone();
            tokio::spawn(async move { admission.admit(Duration::from_secs(5)).await.is_ok() })
        };
        while admission.queued() == 0 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            admission.admit(Duration::from_secs(5)).await.unwrap_err(),
            Refused::Busy
        );
        drop(first);
        assert!(queued.await.unwrap());
        assert_eq!(admission.admitted_after_queueing.load(Ordering::Relaxed), 1);
        assert_eq!(admission.refused_busy.load(Ordering::Relaxed), 1);
        assert_eq!(admission.running(), 0);
    }

    #[tokio::test]
    async fn outstanding_requests_are_bounded_at_arrival_and_waits_count_from_arrival() {
        let admission = Admission::new(1, 1, Duration::from_millis(400));
        let arrived = Instant::now();
        let first = admission.arrive(arrived).unwrap();
        let _second = admission.arrive(arrived).unwrap();
        assert!(
            admission.arrive(arrived).is_none(),
            "the bound is running + queued"
        );
        assert_eq!(admission.outstanding(), 2);
        assert_eq!(admission.refused_busy.load(Ordering::Relaxed), 1);
        drop(first);
        let third = admission
            .arrive(Instant::now() - Duration::from_millis(300))
            .unwrap();
        // 300 ms of the 400 ms queue wait are gone already; the deadline bounds it too.
        assert!(third.wait_left(u64::MAX) <= Duration::from_millis(100));
        assert_eq!(third.wait_left(5), Duration::from_millis(5));
        let late = admission.arrive(Instant::now() - Duration::from_secs(1));
        assert!(late.is_none(), "still full");
        drop(third);
        let late = admission
            .arrive(Instant::now() - Duration::from_secs(1))
            .unwrap();
        assert_eq!(late.wait_left(u64::MAX), Duration::ZERO);
    }

    #[tokio::test]
    async fn a_dropped_waiter_releases_its_queue_place() {
        let admission = Arc::new(Admission::new(1, 1, Duration::from_secs(60)));
        let _held = admission.admit(Duration::from_secs(1)).await.unwrap();
        let waiter = {
            let admission = admission.clone();
            tokio::spawn(async move { admission.admit(Duration::from_secs(60)).await.is_ok() })
        };
        while admission.queued() == 0 {
            tokio::task::yield_now().await;
        }
        waiter.abort();
        let _ = waiter.await;
        assert_eq!(
            admission.queued(),
            0,
            "the aborted waiter's place is released"
        );
    }

    #[tokio::test]
    async fn the_wait_is_bounded_by_the_request_budget() {
        let admission = Admission::new(1, 8, Duration::from_secs(60));
        let _held = admission.admit(Duration::from_secs(1)).await.unwrap();
        let started = std::time::Instant::now();
        assert!(admission.admit(Duration::from_millis(50)).await.is_err());
        assert!(started.elapsed() < Duration::from_secs(5));
    }
}
