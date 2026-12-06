//! Injectable time source.
//!
//! `std::time::Instant` and `SystemTime` panic on wasm32-unknown-unknown, so nothing reachable on
//! wasm may call them. The Worker shim supplies a `Date.now()`-backed clock; native callers can
//! use `SystemClock` (feature `native`); tests use [`ManualClock`].
use std::sync::atomic::{AtomicU64, Ordering};

use crate::error::{LeafError, Result};
use crate::io::MaybeSendSync;

/// A millisecond clock. Only differences between readings are used, so the epoch is arbitrary,
/// but readings must not go backwards.
pub trait Clock: MaybeSendSync {
    fn now_ms(&self) -> u64;
}

/// A deterministic clock. Each reading returns the current time and then advances it by `step_ms`.
#[derive(Debug, Default)]
pub struct ManualClock {
    now: AtomicU64,
    step: u64,
}

impl ManualClock {
    /// A clock frozen at `start_ms` until [`advance`](Self::advance) is called.
    pub fn new(start_ms: u64) -> Self {
        Self::ticking(start_ms, 0)
    }

    /// A clock that advances by `step_ms` after every reading.
    pub fn ticking(start_ms: u64, step_ms: u64) -> Self {
        Self {
            now: AtomicU64::new(start_ms),
            step: step_ms,
        }
    }

    pub fn advance(&self, ms: u64) {
        self.now.fetch_add(ms, Ordering::SeqCst);
    }
}

impl Clock for ManualClock {
    fn now_ms(&self) -> u64 {
        self.now.fetch_add(self.step, Ordering::SeqCst)
    }
}

/// `deadline_ms` is a budget measured from the start of `execute_task`.
#[derive(Clone, Copy)]
pub(crate) struct Deadline {
    start: u64,
    budget: u64,
}

impl Deadline {
    pub(crate) fn start(clock: &dyn Clock, budget_ms: u64) -> Self {
        Self {
            start: clock.now_ms(),
            budget: budget_ms,
        }
    }

    pub(crate) fn check(&self, clock: &dyn Clock) -> Result<()> {
        let elapsed = clock.now_ms().saturating_sub(self.start);
        if elapsed >= self.budget {
            return Err(LeafError::limit(format!(
                "deadline exceeded: {elapsed} ms elapsed, deadline_ms {}",
                self.budget
            )));
        }
        Ok(())
    }
}
