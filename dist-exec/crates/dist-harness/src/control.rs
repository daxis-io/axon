//! External control of a running execution: cancellation (an operator's STOP, a client's
//! cancel, a budget overrun) and the execution's absolute deadline.
//!
//! Every driver ([`crate::run_export`], [`crate::run_reduce`], [`crate::run_join`],
//! [`crate::run_order_by`], [`crate::run_row_number`]) races its pre-publication work (fence
//! grants, dispatches, acceptance, seals) against both. When either fires first, the work is
//! dropped (in-flight HTTP calls are abandoned; whatever an executor still writes can never be
//! accepted) and the execution is closed **through the commit adapter**: `Cancelled` for a
//! cancellation, `DeadlineExceeded` for the deadline (the protocol's `expire_deadline`, falling
//! back to a cancellation if the store's record says the deadline is not reached yet). Once the
//! closure returns nothing of the execution can be published, and the driver returns a typed
//! error (`Cancelled` or `DeadlineExceeded`). A cancellation observed after sealing but before
//! publication cancels too; one that arrives after the publication decision cannot unpublish it.
use std::fmt;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Notify;

/// A cancellation handle shared by whoever may stop an execution and the driver running it.
/// Cloning shares the handle. The default handle is never cancelled unless [`Self::cancel`] is
/// called on it (or a clone).
#[derive(Clone, Default)]
pub struct RunControl {
    inner: Arc<Inner>,
}

#[derive(Default)]
struct Inner {
    reason: Mutex<Option<String>>,
    notify: Notify,
}

impl fmt::Debug for RunControl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RunControl")
            .field("cancelled", &self.reason())
            .finish()
    }
}

impl RunControl {
    pub fn new() -> Self {
        Self::default()
    }

    /// Requests cancellation. Idempotent: the first reason is kept.
    pub fn cancel(&self, reason: impl Into<String>) {
        {
            let mut current = self.inner.reason.lock().unwrap_or_else(|e| e.into_inner());
            if current.is_none() {
                *current = Some(reason.into());
            }
        }
        self.inner.notify.notify_waiters();
    }

    /// The cancellation reason, once cancelled.
    pub fn reason(&self) -> Option<String> {
        self.inner
            .reason
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn is_cancelled(&self) -> bool {
        self.reason().is_some()
    }

    /// Resolves with the reason once cancelled (at once if it already is).
    pub async fn cancelled(&self) -> String {
        loop {
            let notified = self.inner.notify.notified();
            tokio::pin!(notified);
            // Register before checking, so a cancellation between the check and the wait is
            // never missed.
            notified.as_mut().enable();
            if let Some(reason) = self.reason() {
                return reason;
            }
            notified.await;
        }
    }
}

/// Why a driver's work stopped before it finished.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Interrupt {
    Cancelled(String),
    DeadlineExceeded { deadline_at_ms: u64 },
}

/// Resolves once the wall clock (the commit protocol's clock) reaches `deadline_at_ms`.
pub(crate) async fn deadline_reached(deadline_at_ms: u64) {
    loop {
        let now = crate::export::commit::now_ms();
        if now >= deadline_at_ms {
            return;
        }
        // Sleep in bounded steps: the monotonic timer and the wall clock may drift apart.
        tokio::time::sleep(Duration::from_millis((deadline_at_ms - now).min(1_000))).await;
    }
}

/// The commit protocol's clock-skew allowance (the adapter's coordinator options): a commit
/// fails closed once `now + skew >= deadline`, so an execution can make no progress in the last
/// `skew` milliseconds before its deadline.
pub fn commit_skew_ms() -> u64 {
    axon_object_commit::CoordinatorOptions::new(String::new()).clock_skew_ms
}

/// Runs `work` unless `control` is cancelled or the deadline comes first. The deadline fires
/// when nothing can commit any more (`deadline - skew`); a failure of `work` from then on is the
/// deadline's too (the protocol refused a commit for it). The execution is then closed by
/// [`crate::export::commit::Commit::close_interrupted`], which waits for the deadline itself
/// before recording `DeadlineExceeded`.
pub(crate) async fn guard<T, E>(
    control: &RunControl,
    deadline_at_ms: u64,
    work: impl Future<Output = Result<T, E>>,
) -> Result<Result<T, E>, Interrupt> {
    let skew = commit_skew_ms();
    let outcome = tokio::select! {
        biased;
        reason = control.cancelled() => Err(Interrupt::Cancelled(reason)),
        () = deadline_reached(deadline_at_ms.saturating_sub(skew)) => {
            Err(Interrupt::DeadlineExceeded { deadline_at_ms })
        }
        value = work => Ok(value),
    };
    match outcome {
        Ok(Err(_)) if crate::export::commit::now_ms().saturating_add(skew) >= deadline_at_ms => {
            Err(Interrupt::DeadlineExceeded { deadline_at_ms })
        }
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_cancellation_wins_over_unfinished_work() {
        let control = RunControl::new();
        let canceller = control.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            canceller.cancel("stopped by ops");
            canceller.cancel("a second reason is ignored");
        });
        let far = crate::export::commit::now_ms() + 60_000;
        let outcome = guard(&control, far, std::future::pending::<Result<(), ()>>()).await;
        assert_eq!(outcome, Err(Interrupt::Cancelled("stopped by ops".into())));
        assert_eq!(control.reason().as_deref(), Some("stopped by ops"));
        // Already cancelled: resolves at once.
        assert_eq!(control.cancelled().await, "stopped by ops");
    }

    #[tokio::test]
    async fn the_deadline_interrupts_and_finished_work_passes() {
        let control = RunControl::new();
        let skew = commit_skew_ms();
        // The deadline fires `skew` before the instant: nothing can commit after that.
        let at = crate::export::commit::now_ms() + skew + 30;
        let outcome = guard(&control, at, std::future::pending::<Result<(), ()>>()).await;
        assert_eq!(
            outcome,
            Err(Interrupt::DeadlineExceeded { deadline_at_ms: at })
        );
        let now = crate::export::commit::now_ms();
        assert!(now + skew >= at && now < at, "fires at deadline - skew");
        // A failure once nothing can commit is the deadline's.
        let at = crate::export::commit::now_ms() + skew / 2;
        let outcome = guard(&RunControl::new(), at, async { Err::<(), _>("refused") }).await;
        assert_eq!(
            outcome,
            Err(Interrupt::DeadlineExceeded { deadline_at_ms: at })
        );
        let far = crate::export::commit::now_ms() + 60_000;
        assert_eq!(
            guard(&control, far, async { Ok::<_, ()>(7) }).await,
            Ok(Ok(7))
        );
        assert_eq!(
            guard(&control, far, async { Err::<(), _>("a failure") }).await,
            Ok(Err("a failure"))
        );
    }
}
