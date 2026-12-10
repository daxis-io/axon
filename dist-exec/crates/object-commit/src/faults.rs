//! Fault injection for any [`CommitStore`].
//!
//! [`FaultyStore`] wraps a store and, per operation, can fail before the inner call (nothing
//! happened), fail after it (the write happened but its acknowledgement is lost) or add latency.
//! Latency is a number of cooperative yield points, so a deterministic executor that picks which
//! future to poll next explores interleavings at store-operation granularity; under Tokio the
//! same yields simply reschedule.
use std::future::Future;
use std::pin::Pin;
use std::sync::{Mutex, MutexGuard};
use std::task::{Context, Poll};

use bytes::Bytes;

use crate::store::{
    CommitStore, ETag, ListedObject, MaybeSendSync, PutIfAbsent, PutIfMatch, StoreError,
    StoreFuture, StoredObject,
};

/// A store operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Op {
    PutIfAbsent,
    Get,
    PutIfMatch,
    Delete,
    List,
}

impl Op {
    pub fn name(self) -> &'static str {
        match self {
            Op::PutIfAbsent => "put_if_absent",
            Op::Get => "get",
            Op::PutIfMatch => "put_if_match",
            Op::Delete => "delete",
            Op::List => "list",
        }
    }
}

/// What to do to one operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /// Fail with [`StoreError::Ambiguous`] without calling the inner store.
    FailBefore,
    /// Call the inner store, discard its result and fail with [`StoreError::Ambiguous`]: a write
    /// that succeeded but whose acknowledgement was lost.
    FailAfter,
    /// Yield this many extra times before the call.
    Delay(u32),
}

/// A rule: the `skip`-th and following matching calls (counting from 0) fire `fault`, at most
/// `times` times.
#[derive(Debug, Clone)]
pub struct FaultRule {
    pub op: Op,
    /// The rule matches keys containing this text (empty matches every key).
    pub key_contains: String,
    pub skip: u32,
    pub times: u32,
    pub fault: Fault,
    seen: u32,
    fired: u32,
}

impl FaultRule {
    pub fn new(op: Op, key_contains: impl Into<String>, fault: Fault) -> Self {
        Self {
            op,
            key_contains: key_contains.into(),
            skip: 0,
            times: 1,
            fault,
            seen: 0,
            fired: 0,
        }
    }

    pub fn skip(mut self, skip: u32) -> Self {
        self.skip = skip;
        self
    }

    pub fn times(mut self, times: u32) -> Self {
        self.times = times;
        self
    }
}

/// A dynamic fault source, consulted for every operation after the rules.
pub type Injector = Box<dyn FnMut(Op, &str) -> Option<Fault> + Send>;

/// One operation as the fault layer saw it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpRecord {
    pub op: Op,
    pub key: String,
    pub fault: Option<Fault>,
}

/// A [`CommitStore`] decorator that injects faults and latency.
pub struct FaultyStore<S> {
    inner: S,
    yields_per_op: u32,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    rules: Vec<FaultRule>,
    injector: Option<Injector>,
    log: Vec<OpRecord>,
}

/// A future that is pending once, waking itself, then ready.
struct YieldNow(bool);

impl Future for YieldNow {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            Poll::Ready(())
        } else {
            self.0 = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

/// Yields to the executor once.
pub async fn yield_now() {
    YieldNow(false).await
}

impl<S: CommitStore> FaultyStore<S> {
    pub fn new(inner: S) -> Self {
        Self {
            inner,
            yields_per_op: 0,
            state: Mutex::new(State::default()),
        }
    }

    /// Yields this many times before every operation.
    pub fn with_yields(mut self, yields_per_op: u32) -> Self {
        self.yields_per_op = yields_per_op;
        self
    }

    pub fn with_rule(self, rule: FaultRule) -> Self {
        self.lock().rules.push(rule);
        self
    }

    pub fn with_injector(self, injector: Injector) -> Self {
        self.lock().injector = Some(injector);
        self
    }

    pub fn add_rule(&self, rule: FaultRule) {
        self.lock().rules.push(rule);
    }

    pub fn clear_rules(&self) {
        let mut state = self.lock();
        state.rules.clear();
        state.injector = None;
    }

    pub fn inner(&self) -> &S {
        &self.inner
    }

    /// Every operation so far.
    pub fn log(&self) -> Vec<OpRecord> {
        self.lock().log.clone()
    }

    /// How many injected faults have fired.
    pub fn faults_fired(&self) -> usize {
        self.lock()
            .log
            .iter()
            .filter(|r| matches!(r.fault, Some(Fault::FailBefore | Fault::FailAfter)))
            .count()
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn decide(&self, op: Op, key: &str) -> (Option<Fault>, u32) {
        let mut state = self.lock();
        let mut fault = None;
        for rule in &mut state.rules {
            if rule.op != op || !key.contains(&rule.key_contains) {
                continue;
            }
            let seen = rule.seen;
            rule.seen += 1;
            if fault.is_none() && seen >= rule.skip && rule.fired < rule.times {
                rule.fired += 1;
                fault = Some(rule.fault);
            }
        }
        if fault.is_none() {
            if let Some(injector) = state.injector.as_mut() {
                fault = injector(op, key);
            }
        }
        state.log.push(OpRecord {
            op,
            key: key.into(),
            fault,
        });
        let delay = match fault {
            Some(Fault::Delay(n)) => n,
            _ => 0,
        };
        (fault, self.yields_per_op + delay)
    }

    async fn run<'a, T>(
        &'a self,
        op: Op,
        key: &'a str,
        call: impl FnOnce() -> StoreFuture<'a, T>,
    ) -> Result<T, StoreError> {
        let (fault, yields) = self.decide(op, key);
        for _ in 0..yields {
            yield_now().await;
        }
        let ambiguous = |message: &str| StoreError::Ambiguous {
            op: op.name(),
            key: key.into(),
            message: message.into(),
        };
        match fault {
            Some(Fault::FailBefore) => Err(ambiguous("injected failure before the request")),
            Some(Fault::FailAfter) => {
                let _ = call().await;
                Err(ambiguous("injected lost acknowledgement"))
            }
            _ => call().await,
        }
    }
}

impl<S: CommitStore + MaybeSendSync> CommitStore for FaultyStore<S> {
    fn put_if_absent<'a>(&'a self, key: &'a str, bytes: Bytes) -> StoreFuture<'a, PutIfAbsent> {
        Box::pin(self.run(Op::PutIfAbsent, key, move || {
            self.inner.put_if_absent(key, bytes)
        }))
    }

    fn get<'a>(&'a self, key: &'a str, max_bytes: u64) -> StoreFuture<'a, Option<StoredObject>> {
        Box::pin(self.run(Op::Get, key, move || self.inner.get(key, max_bytes)))
    }

    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
        etag: &'a ETag,
    ) -> StoreFuture<'a, PutIfMatch> {
        Box::pin(self.run(Op::PutIfMatch, key, move || {
            self.inner.put_if_match(key, bytes, etag)
        }))
    }

    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, ()> {
        Box::pin(self.run(Op::Delete, key, move || self.inner.delete(key)))
    }

    fn list<'a>(&'a self, prefix: &'a str) -> StoreFuture<'a, Vec<ListedObject>> {
        Box::pin(self.run(Op::List, prefix, move || self.inner.list(prefix)))
    }

    fn backend(&self) -> String {
        format!("faulty({})", self.inner.backend())
    }
}
