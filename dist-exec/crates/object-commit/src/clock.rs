//! Injectable time source.
//!
//! `std::time::{Instant, SystemTime}` panic on wasm32-unknown-unknown, so the protocol core never
//! reads time directly. A Worker passes a `Date.now()` clock, native callers [`SystemClock`]
//! (feature `native`) and tests [`ManualClock`]. Readings are milliseconds since the Unix epoch:
//! leases and deadlines are absolute, and garbage collection compares them with store
//! modification times.
use std::sync::atomic::{AtomicU64, Ordering};

use crate::store::MaybeSendSync;

pub trait Clock: MaybeSendSync {
    fn now_ms(&self) -> u64;
}

/// A deterministic clock that only moves when told to.
#[derive(Debug, Default)]
pub struct ManualClock {
    now: AtomicU64,
}

impl ManualClock {
    pub fn new(now_ms: u64) -> Self {
        Self {
            now: AtomicU64::new(now_ms),
        }
    }

    pub fn advance(&self, ms: u64) {
        self.now.fetch_add(ms, Ordering::SeqCst);
    }

    pub fn set(&self, now_ms: u64) {
        self.now.store(now_ms, Ordering::SeqCst);
    }
}

impl Clock for ManualClock {
    fn now_ms(&self) -> u64 {
        self.now.load(Ordering::SeqCst)
    }
}

/// The system wall clock (milliseconds since the Unix epoch). Native only.
#[cfg(feature = "native")]
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

#[cfg(feature = "native")]
impl Clock for SystemClock {
    fn now_ms(&self) -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
    }
}
