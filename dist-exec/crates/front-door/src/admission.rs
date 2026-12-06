//! Bounded admission of executions: at most `max_running` run at once, at most `max_queued` wait
//! (each at most `queue_wait`, and never past its own deadline), and anything beyond is
//! `503 busy` with `Retry-After`.
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub struct Admission {
    slots: Arc<Semaphore>,
    max_running: usize,
    max_queued: usize,
    queue_wait: Duration,
    queued: AtomicUsize,
    pub admitted: AtomicU64,
    pub admitted_after_queueing: AtomicU64,
    pub refused_busy: AtomicU64,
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

    /// A slot, waiting at most `min(queue_wait, budget)` when the queue has room.
    pub async fn admit(&self, budget: Duration) -> Result<OwnedSemaphorePermit, Refused> {
        if let Ok(permit) = self.slots.clone().try_acquire_owned() {
            self.admitted.fetch_add(1, Ordering::Relaxed);
            return Ok(permit);
        }
        let waiting = self.queued.fetch_add(1, Ordering::SeqCst);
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
        self.queued.fetch_sub(1, Ordering::SeqCst);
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
    async fn the_wait_is_bounded_by_the_request_budget() {
        let admission = Admission::new(1, 8, Duration::from_secs(60));
        let _held = admission.admit(Duration::from_secs(1)).await.unwrap();
        let started = std::time::Instant::now();
        assert!(admission.admit(Duration::from_millis(50)).await.is_err());
        assert!(started.elapsed() < Duration::from_secs(5));
    }
}
