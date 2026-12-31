#[cfg(test)]
mod tests {
    use super::*;
    fn key(prefix: &str, location: &str) -> Option<String> {
        Prefix::parse(prefix)?.key(location).ok()
    }
    #[test]
    fn locations_are_scoped_and_decoded() {
        assert_eq!(
            key("s3://bucket/", "s3://bucket/table/a%20b.parquet"),
            Some("table/a b.parquet".into())
        );
        assert_eq!(key("s3://bucket/", "s3://bucket2/file"), None);
        assert_eq!(
            key("s3://bucket/table/", "s3://bucket/table/%2e%2e/secret"),
            None
        );
        assert_eq!(key("s3://bucket/", "s3://bucket/bad%zz"), None);
    }
    #[test]
    fn canonical_partition_paths_decode_once_and_stay_under_prefix() {
        assert_eq!(
            key(
                "s3://bucket/table%3A2026/",
                "s3://bucket/table:2026/part%20one/data.parquet"
            ),
            Some("table:2026/part one/data.parquet".into())
        );
        assert_eq!(
            key(
                "s3://bucket/table%3A2026/",
                "s3://bucket/table:2026-evil/file"
            ),
            None
        );
        assert_eq!(
            key("s3://bucket/", "s3://bucket/part%2520one/file"),
            Some("part%20one/file".into())
        );
    }
    #[test]
    fn secrets_body_limits_and_gate() {
        assert!(secret_eq(b"secret", b"secret"));
        assert!(!secret_eq(b"secret", b"secreT"));
        assert!(!secret_eq(b"secret", b"secret!"));
        assert!(body_chunk_ok(2, 3, 5));
        assert!(!body_chunk_ok(3, 3, 5));
        assert_eq!(clamp(10, 5), 5);
        assert_eq!(clamp(3, 5), 3);
        let gate = Rc::new(Gate::default());
        let permit = gate.acquire(1, 0, 100).unwrap();
        assert!(gate.acquire(1, 0, 100).is_none());
        drop(permit);
        assert!(gate.acquire(1, 0, 100).is_some());
    }
}

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use axon_scan_task::location::{LocationError, TableRoot};
use axon_scan_task::v3::OutputRootV3;

/// The request header carrying `LEAF_SHARED_SECRET`.
pub const SECRET_HEADER: &str = "x-leaf-shared-secret";

/// `TABLE_URI_PREFIX`, validated and parsed once: an absolute lower-case `s3://bucket/...` or
/// `r2://bucket/...` URL ending in `/`, whose authority is a bare bucket (no userinfo, port or
/// escapes).
pub struct Prefix {
    root: TableRoot,
}
impl Prefix {
    pub fn parse(prefix: &str) -> Option<Self> {
        let rest = prefix
            .strip_prefix("s3://")
            .or_else(|| prefix.strip_prefix("r2://"))?;
        let authority = rest.split('/').next().unwrap_or_default();
        if !prefix.ends_with('/') || authority.is_empty() || authority.contains(['@', ':', '%']) {
            return None;
        }
        TableRoot::parse(prefix).ok().map(|root| Self { root })
    }

    /// The once-decoded R2 key of `location`, a canonical `s3://` or `r2://` URL strictly below
    /// the prefix (the leaf passes `ResolvedLocation::url`s). Another scheme or bucket is
    /// `CrossStore`; anything not below the prefix is `OutsideRoot` or `Invalid`.
    pub fn key(&self, location: &str) -> Result<String, LocationError> {
        if !(location.starts_with("s3://") || location.starts_with("r2://")) {
            return Err(LocationError::Invalid(
                "expected an absolute lower-case s3:// or r2:// URL".into(),
            ));
        }
        self.root
            .resolve_file(location)
            .map(|location| location.object_key)
    }

    pub fn contains(&self, root: &TableRoot) -> bool {
        self.root.contains_root(root)
    }
}

/// `OUTPUT_URI_PREFIX`, the authorized output root of `POST /v3/tasks`. The STOP
/// service uses the same bare bucket syntax and bounds the decoded STOP key.
pub fn output_root(output: &str, table: &Prefix) -> Option<OutputRootV3> {
    let prefix = Prefix::parse(output)?;
    let (scheme, rest) = output.split_once("://")?;
    let bucket = rest.split('/').next()?;
    let alphanumeric = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    let bytes = bucket.as_bytes();
    if !(3..=63).contains(&bytes.len())
        || !alphanumeric(bytes[0])
        || !alphanumeric(bytes[bytes.len() - 1])
        || !bytes
            .iter()
            .copied()
            .all(|b| alphanumeric(b) || b == b'-' || (scheme == "s3" && b == b'.'))
        || bucket.contains("..")
    {
        return None;
    }
    // s3:// and r2:// can name the same bucket: compare physical stores, not spellings.
    if prefix.root.physically_overlaps(&table.root) {
        return None;
    }
    let root = OutputRootV3::parse(output).ok()?;
    (axon_object_commit::stop_record_key(&root).len() <= axon_scan_task::v3::MAX_KEY_BYTES_V3)
        .then_some(root)
}

/// A refused request exactly as the Worker answers it: the HTTP status, the
/// `{"error": code}` JSON body and any headers beyond `Content-Type: application/json`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Rejection {
    pub status: u16,
    pub code: &'static str,
}
impl Rejection {
    pub const fn new(status: u16, code: &'static str) -> Self {
        Self { status, code }
    }

    /// The JSON body. Codes are fixed snake_case identifiers, so nothing needs escaping.
    pub fn body(&self) -> String {
        format!("{{\"error\":\"{}\"}}", self.code)
    }

    /// `Retry-After: 1` when the client should retry later: every slot is taken (`busy`), or the
    /// request's lease ran out (`lease_expired`), before execution began or while it ran.
    pub fn headers(&self) -> &'static [(&'static str, &'static str)] {
        match self.code {
            "busy" | "lease_expired" => &[("Retry-After", "1")],
            // The STOP record is set (or cannot be read): an operator decision, so retry later.
            "stopped" | "stop_unknown" => &[("Retry-After", "5")],
            _ => &[],
        }
    }
}

/// Where this Worker reads the STOP record, from its settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StopSource {
    /// `SCAN_ONLY = "1"` and no `OUTPUT_URI_PREFIX`: an intentionally scan-only leaf (no record
    /// to read; the coordinator's own STOP check and cancellation still apply).
    ScanOnly,
    /// The record under this root, through the configured STOP authority.
    Record(OutputRootV3),
    /// An output prefix is configured but no OUTPUT binding holds the output: `503
    /// output_not_configured` on every task route (a CONTROL binding alone never stands in).
    OutputUnbound,
    /// A configuration that should hold a STOP record but cannot be read: every task is refused
    /// (`503 stop_unknown`). Never mistaken for scan-only.
    Unusable(&'static str),
}

/// Classifies the STOP settings: `OUTPUT_URI_PREFIX`, `SCAN_ONLY`, and whether the OUTPUT
/// binding (validated on its own, independently of CONTROL) is bound.
pub fn stop_source(
    output: Option<&str>,
    scan_only: Option<&str>,
    table: &Prefix,
    output_bound: bool,
) -> StopSource {
    let scan_only = scan_only == Some("1");
    match output {
        None | Some("") if scan_only => StopSource::ScanOnly,
        None | Some("") => StopSource::Unusable("no OUTPUT_URI_PREFIX, and SCAN_ONLY is not \"1\""),
        Some(_) if scan_only => {
            StopSource::Unusable("SCAN_ONLY and OUTPUT_URI_PREFIX are mutually exclusive")
        }
        Some(output) => match output_root(output, table) {
            None => StopSource::Unusable("OUTPUT_URI_PREFIX is not a usable output root"),
            Some(_) if !output_bound => StopSource::OutputUnbound,
            Some(root) => StopSource::Record(root),
        },
    }
}

#[cfg(any(test, not(feature = "local-stop")))]
pub const STOP_STATUS_WAIT_MS: u64 = 1000;

/// Only a timely reply from the named service for this configured root proves a status.
#[cfg(any(test, not(feature = "local-stop")))]
pub async fn stop_service_reply(
    receive: impl std::future::Future<Output = Option<(u16, String)>>,
    timeout: impl std::future::Future<Output = ()>,
    root: &OutputRootV3,
    elapsed_ms: impl FnOnce() -> Option<u64>,
) -> Option<bool> {
    use futures::future::{select, Either};
    let Either::Right((Some((status, reported_root)), _)) =
        select(std::pin::pin!(timeout), std::pin::pin!(receive)).await
    else {
        return None;
    };
    if elapsed_ms()? >= STOP_STATUS_WAIT_MS || reported_root != root.url() {
        return None;
    }
    match status {
        204 => Some(false),
        423 => Some(true),
        _ => None,
    }
}

/// `GET /v1/metrics`'s body: a flat JSON object of counters (names are fixed identifiers).
pub fn metrics_json(fields: &[(&str, u64)]) -> String {
    let body: Vec<String> = fields.iter().map(|(k, v)| format!("\"{k}\":{v}")).collect();
    format!("{{{}}}", body.join(","))
}

/// A request header's value, or the rejection when it cannot be read: the credential header is
/// an authentication failure like a missing one (401); any other header is a bad request (400).
pub fn read_header<E>(
    name: &str,
    read: Result<Option<String>, E>,
) -> Result<Option<String>, Rejection> {
    read.map_err(|_| {
        if name.eq_ignore_ascii_case(SECRET_HEADER) {
            Rejection::new(401, "unauthorized")
        } else {
            Rejection::new(400, "invalid_task_json")
        }
    })
}

/// The scan budget left at `now` in an admission lease that ends at `expires_at`, or
/// `lease_expired` (503, retry later) once it has run out.
pub fn lease_remaining(expires_at: u64, now: u64) -> Result<u64, Rejection> {
    match expires_at.saturating_sub(now) {
        0 => Err(Rejection::new(503, "lease_expired")),
        remaining => Ok(remaining),
    }
}

pub fn secret_eq(expected: &[u8], actual: &[u8]) -> bool {
    use subtle::ConstantTimeEq;
    expected.ct_eq(actual).into()
}
pub fn clamp(requested: u64, ceiling: u64) -> u64 {
    requested.min(ceiling)
}

pub fn body_length_ok(length: Option<&str>, max: usize) -> bool {
    length.is_none_or(|s| s.parse::<usize>().is_ok_and(|n| n <= max))
}
pub fn body_chunk_ok(current: usize, added: usize, max: usize) -> bool {
    current.checked_add(added).is_some_and(|n| n <= max)
}
pub struct Config {
    pub prefix: Prefix,
    pub concurrency: usize,
    pub ceiling: u64,
    pub lease_ms: u64,
}
impl Config {
    pub fn parse(
        prefix: Option<&str>,
        concurrency: Option<&str>,
        ceiling: Option<&str>,
        lease: Option<&str>,
    ) -> Option<Self> {
        fn positive<T: std::str::FromStr + PartialOrd + Default>(
            s: Option<&str>,
            default: T,
        ) -> Option<T> {
            match s {
                Some(s) => s.parse::<T>().ok().filter(|v| *v > T::default()),
                None => Some(default),
            }
        }
        let prefix = Prefix::parse(prefix?)?;
        let concurrency = positive(concurrency, 1usize)?;
        let ceiling = positive(ceiling, 16 * 1024 * 1024u64)?;
        let lease_ms = positive(lease, 120_000u64)?;
        if ceiling < concurrency as u64 || lease_ms < 1000 {
            return None;
        }
        Some(Self {
            prefix,
            concurrency,
            ceiling,
            lease_ms,
        })
    }
}
/// This isolate's scan slots. Time alone never frees one: an expired lease is reclaimed only by
/// first dropping the work bound to it, so a replacement never runs beside the scan it replaces.
#[derive(Default)]
pub struct Gate {
    leases: RefCell<Vec<Lease>>,
    next_id: Cell<u64>,
    reclaimed: Cell<u64>,
}
struct Lease {
    id: u64,
    expires_at: u64,
    /// The suspended work, once `Permit::hold` binds it. Without it the slot is not reclaimable.
    work: Option<Rc<dyn Stop>>,
}
/// An occupied slot, released on drop.
pub struct Permit {
    gate: Rc<Gate>,
    id: u64,
}
impl Gate {
    pub fn acquire(self: &Rc<Self>, max: usize, now: u64, ttl: u64) -> Option<Permit> {
        self.reclaim(now);
        let mut leases = self.leases.borrow_mut();
        if leases.len() >= max {
            return None;
        }
        let id = self.next_id.get();
        self.next_id.set(id.checked_add(1)?);
        leases.push(Lease {
            id,
            expires_at: now.saturating_add(ttl),
            work: None,
        });
        Some(Permit {
            gate: self.clone(),
            id,
        })
    }

    /// The runtime can leave a disconnected request suspended for good, neither polled nor
    /// dropped. Its own code can then never release the slot, so the next arrival does.
    fn reclaim(&self, now: u64) {
        let expired: Vec<_> = self
            .leases
            .borrow()
            .iter()
            .filter(|lease| lease.expires_at <= now)
            .filter_map(|lease| Some((lease.id, lease.work.clone()?)))
            .collect();
        // Dropping work runs its destructors: no borrow of `leases` may be live here.
        for (id, work) in expired {
            // A destructor may already have reclaimed a later one through a nested `acquire`.
            if work.stop() && self.release(id) {
                self.reclaimed.set(self.reclaimed.get() + 1);
            }
        }
    }

    /// How many expired slots `acquire` has taken back from abandoned work.
    pub fn reclaimed(&self) -> u64 {
        self.reclaimed.get()
    }

    /// Idempotent: IDs are never reused, so a reclaimed scan's late release changes nothing.
    /// True if this call freed the slot.
    fn release(&self, id: u64) -> bool {
        let mut leases = self.leases.borrow_mut();
        let before = leases.len();
        leases.retain(|lease| lease.id != id);
        leases.len() < before
    }
}
impl Permit {
    /// Moves the lease's end, unless it has already passed.
    pub fn set_expiry(&self, now: u64, expires_at: u64) -> bool {
        let mut leases = self.gate.leases.borrow_mut();
        let Some(lease) = leases
            .iter_mut()
            .find(|lease| lease.id == self.id && lease.expires_at > now)
        else {
            return false;
        };
        lease.expires_at = expires_at;
        true
    }

    /// Binds `work` to this slot. `timer` finishes when the work's time is up; it is polled first,
    /// so work is never resumed after that.
    pub fn hold<F, T>(self, work: F, timer: T) -> Scan<F, T>
    where
        F: Future + 'static,
        T: Future<Output = ()>,
    {
        let work = Rc::new(Work(RefCell::new(Some(Box::pin(work)))));
        self.bind(Some(work.clone()));
        Scan {
            work,
            permit: Some(self),
            timer: Box::pin(timer),
        }
    }

    fn bind(&self, work: Option<Rc<dyn Stop>>) {
        let mut leases = self.gate.leases.borrow_mut();
        if let Some(lease) = leases.iter_mut().find(|lease| lease.id == self.id) {
            lease.work = work;
        }
    }
}
impl Drop for Permit {
    fn drop(&mut self) {
        self.gate.release(self.id);
    }
}

/// Finishes once `now` reaches `at_ms`. Every poll reads the clock, so a late or early `sleep`
/// (milliseconds) cannot move the deadline. worker's `Delay` wakes only the task that polled it
/// first, and each pull of a response body is a new task, so a new task starts a new sleep.
pub fn deadline<S: Future<Output = ()>>(
    at_ms: u64,
    now: impl Fn() -> u64,
    sleep: impl Fn(i32) -> S,
) -> impl Future<Output = ()> {
    let mut sleeping: Option<(Waker, Pin<Box<S>>)> = None;
    std::future::poll_fn(move |cx| loop {
        let left = at_ms.saturating_sub(now());
        if left == 0 {
            return Poll::Ready(());
        }
        // `setTimeout` takes a signed 32-bit delay, so a longer wait sleeps again.
        let ms = i32::try_from(left).unwrap_or(i32::MAX);
        sleeping = sleeping
            .take()
            .filter(|(task, _)| task.will_wake(cx.waker()));
        let (_, nap) = sleeping.get_or_insert_with(|| (cx.waker().clone(), Box::pin(sleep(ms))));
        std::task::ready!(nap.as_mut().poll(cx));
        sleeping = None;
    })
}

trait Stop {
    /// Drops the work. False if it is being polled or dropped right now, and so still exists.
    fn stop(&self) -> bool;
}
struct Work<F>(RefCell<Option<Pin<Box<F>>>>);
impl<F: Future> Stop for Work<F> {
    fn stop(&self) -> bool {
        let Ok(mut work) = self.0.try_borrow_mut() else {
            return false;
        };
        // Borrowed until the destructors return: one that re-enters the gate sees running work.
        *work = None;
        true
    }
}

/// Work occupying a slot. Every way it can end drops the work before the slot is released.
///
/// Finishes with the output and the still-occupied `Permit`, or with `None` if the work was
/// stopped: its timer finished, or `Gate::acquire` reclaimed the expired lease.
pub struct Scan<F: Future, T> {
    work: Rc<Work<F>>,
    permit: Option<Permit>,
    timer: Pin<Box<T>>,
}
impl<F: Future, T: Future<Output = ()>> Future for Scan<F, T> {
    type Output = Option<(F::Output, Permit)>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        if this.timer.as_mut().poll(cx).is_ready() {
            this.work.stop();
            this.permit = None;
            return Poll::Ready(None);
        }
        let output = match this.work.0.borrow_mut().as_mut() {
            Some(work) => work.as_mut().poll(cx),
            None => return Poll::Ready(None),
        };
        if let Poll::Ready(output) = output {
            this.work.stop();
            return Poll::Ready(this.permit.take().map(|permit| {
                permit.bind(None);
                (output, permit)
            }));
        }
        Poll::Pending
    }
}
impl<F: Future, T> Drop for Scan<F, T> {
    fn drop(&mut self) {
        // `permit` drops after this.
        self.work.stop();
    }
}

#[cfg(test)]
mod review_tests {
    use super::*;
    use futures::FutureExt;
    #[test]
    fn stop_refusals_ask_to_retry_later_and_need_an_output_root() {
        for code in ["stopped", "stop_unknown"] {
            assert_eq!(Rejection::new(503, code).headers(), &[("Retry-After", "5")]);
        }
    }

    #[test]
    fn a_configured_but_unreadable_stop_record_is_never_scan_only() {
        let tables = Prefix::parse("s3://tables/").unwrap();
        assert_eq!(
            stop_source(None, Some("1"), &tables, false),
            StopSource::ScanOnly
        );
        assert_eq!(
            stop_source(Some(""), Some("1"), &tables, true),
            StopSource::ScanOnly
        );
        // No output and no explicit scan-only: refused, not silently unchecked.
        assert!(matches!(
            stop_source(None, None, &tables, true),
            StopSource::Unusable(_)
        ));
        // An output root but no OUTPUT binding (a CONTROL binding alone never stands in for
        // it): output_not_configured.
        assert_eq!(
            stop_source(Some("s3://exports/e2e/"), None, &tables, false),
            StopSource::OutputUnbound
        );
        // An invalid (table-overlapping) output root.
        assert!(matches!(
            stop_source(Some("r2://tables/x/"), None, &tables, true),
            StopSource::Unusable(_)
        ));
        assert!(matches!(
            stop_source(Some("s3://exports/e2e/"), Some("1"), &tables, true),
            StopSource::Unusable(_)
        ));
        match stop_source(Some("s3://exports/e2e/"), None, &tables, true) {
            StopSource::Record(root) => assert_eq!(root.object_prefix(), "e2e/"),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn metrics_document_reports_counters() {
        assert_eq!(
            metrics_json(&[("admitted", 2), ("refused_stopped", 0)]),
            "{\"admitted\":2,\"refused_stopped\":0}"
        );
    }
    #[test]
    fn an_expired_permit_stays_charged_until_it_is_dropped() {
        let gate = Rc::new(Gate::default());
        let running = gate.acquire(1, 100, 10).unwrap();
        assert!(gate.acquire(1, 109, 10).is_none());
        assert!(gate.acquire(1, 110, 10).is_none());
        assert!(gate.acquire(1, u64::MAX, 10).is_none());
        drop(running);
        assert!(gate.acquire(1, 111, 10).is_some());
    }

    #[test]
    fn a_stream_permit_stays_charged_past_its_scan_deadline() {
        let gate = Rc::new(Gate::default());
        let stream = gate.acquire(1, 100, 1000).unwrap();
        assert!(stream.set_expiry(200, 500));
        assert!(gate.acquire(1, 500, 1000).is_none());
        assert!(!stream.set_expiry(500, 2000));
        drop(stream);
        assert!(gate.acquire(1, 501, 1000).is_some());
    }

    /// Marks when work is dropped, and records whether its slot was still occupied then.
    struct Buffers {
        gate: Rc<Gate>,
        freed: Rc<Cell<Option<bool>>>,
    }
    impl Drop for Buffers {
        fn drop(&mut self) {
            let charged = !self.gate.leases.borrow().is_empty();
            self.freed.set(Some(charged));
        }
    }
    type Input = futures::channel::oneshot::Sender<Result<u8, ()>>;
    type Freed = Rc<Cell<Option<bool>>>;
    type Held<T> = Scan<Pin<Box<dyn Future<Output = Result<u8, ()>>>>, T>;

    fn scan_of(gate: &Rc<Gate>, max: usize) -> (Held<std::future::Pending<()>>, Input, Freed) {
        scan_in(gate, max, std::future::pending())
    }
    /// A scan that owns buffers and waits for one input, in the only slot until t = 200.
    fn scan<T: Future<Output = ()>>(gate: &Rc<Gate>, timer: T) -> (Held<T>, Input, Freed) {
        scan_in(gate, 1, timer)
    }
    fn scan_in<T: Future<Output = ()>>(
        gate: &Rc<Gate>,
        max: usize,
        timer: T,
    ) -> (Held<T>, Input, Freed) {
        let (input, wait) = futures::channel::oneshot::channel();
        let freed = Rc::new(Cell::new(None));
        let buffers = Buffers {
            gate: gate.clone(),
            freed: freed.clone(),
        };
        let work: Pin<Box<dyn Future<Output = _>>> = Box::pin(async move {
            let _buffers = buffers;
            wait.await.unwrap()
        });
        let permit = gate.acquire(max, 100, 100).unwrap();
        (permit.hold(work, timer), input, freed)
    }
    fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
        Pin::new(future).poll(&mut Context::from_waker(futures::task::noop_waker_ref()))
    }

    #[test]
    fn finished_or_failed_work_is_dropped_before_its_slot_is_handed_back() {
        for outcome in [Ok(7), Err(())] {
            let gate = Rc::new(Gate::default());
            let (mut scan, input, freed) = scan(&gate, std::future::pending());
            assert!(poll_once(&mut scan).is_pending());
            assert!(gate.acquire(1, 199, 100).is_none());
            input.send(outcome).unwrap();
            let Poll::Ready(Some((output, permit))) = poll_once(&mut scan) else {
                panic!("the work finished");
            };
            assert_eq!(output, outcome);
            assert_eq!(freed.get(), Some(true));
            // The permit outlives the work (a stream's reply is built with it), even if expired.
            assert!(gate.acquire(1, 300, 100).is_none());
            drop(permit);
            assert!(gate.acquire(1, 300, 100).is_some());
        }
    }

    #[test]
    fn cancelled_work_is_dropped_before_its_slot_is_released() {
        for polled in [false, true] {
            let gate = Rc::new(Gate::default());
            let (mut scan, _input, freed) = scan(&gate, std::future::pending());
            if polled {
                assert!(poll_once(&mut scan).is_pending());
            }
            assert!(gate.acquire(1, 199, 100).is_none());
            drop(scan);
            assert_eq!(freed.get(), Some(true));
            assert!(gate.acquire(1, 199, 100).is_some());
        }
    }

    #[test]
    fn a_stalled_await_is_stopped_by_its_timer_and_releases_its_slot() {
        let gate = Rc::new(Gate::default());
        let (expire, timer) = futures::channel::oneshot::channel::<()>();
        let (mut scan, _input, freed) = scan(&gate, async { timer.await.unwrap() });
        assert!(poll_once(&mut scan).is_pending());
        assert_eq!(freed.get(), None);
        expire.send(()).unwrap();
        assert!(matches!(poll_once(&mut scan), Poll::Ready(None)));
        assert_eq!(freed.get(), Some(true));
        assert_eq!(gate.reclaimed(), 0);
        // Released already, though `scan` is alive and its lease has time left.
        assert!(gate.acquire(1, 199, 100).is_some());
    }

    #[test]
    fn an_abandoned_scan_is_stopped_before_its_expired_slot_is_reused() {
        let gate = Rc::new(Gate::default());
        let (mut scan, _input, freed) = scan(&gate, std::future::pending());
        assert!(poll_once(&mut scan).is_pending());
        // The client is gone: the runtime neither polls nor drops the scan again.
        assert!(gate.acquire(1, 199, 100).is_none());
        assert_eq!(freed.get(), None);
        let replacement = gate.acquire(1, 200, 100).unwrap();
        assert_eq!(freed.get(), Some(true));
        assert_eq!(gate.reclaimed(), 1);
        // If the runtime does come back, the old scan cannot run or free the new slot.
        assert!(matches!(poll_once(&mut scan), Poll::Ready(None)));
        drop(scan);
        assert!(gate.acquire(1, 201, 100).is_none());
        drop(replacement);
        assert!(gate.acquire(1, 201, 100).is_some());
    }

    /// Tries to take a slot from inside a destructor, as if a new request arrived there.
    struct Reenter {
        gate: Rc<Gate>,
        max: usize,
        entered: Rc<Cell<Option<bool>>>,
    }
    impl Drop for Reenter {
        fn drop(&mut self) {
            self.entered
                .set(Some(self.gate.acquire(self.max, 1_000, 100).is_some()));
        }
    }

    #[test]
    fn a_slot_is_not_free_while_its_works_destructors_run() {
        for (max, ending) in [1, 2]
            .into_iter()
            .flat_map(|max| ["reclaim", "timer", "drop", "finish"].map(|ending| (max, ending)))
        {
            let gate = Rc::new(Gate::default());
            // With two slots, the other one is taken for the whole test.
            let other = (max == 2).then(|| gate.acquire(max, 100, u64::MAX).unwrap());
            let (entered, freed) = (Rc::new(Cell::new(None)), Rc::new(Cell::new(None)));
            let buffers = Buffers {
                gate: gate.clone(),
                freed: freed.clone(),
            };
            let reenter = Reenter {
                gate: gate.clone(),
                max,
                entered: entered.clone(),
            };
            let (input, wait) = futures::channel::oneshot::channel::<()>();
            let (expire, timer) = futures::channel::oneshot::channel::<()>();
            // Locals drop in reverse: `_reenter` runs while `_buffers` is still alive.
            let work = async move {
                let _buffers = buffers;
                let _reenter = reenter;
                let _ = wait.await;
            };
            let mut scan = gate.acquire(max, 100, 100).unwrap().hold(work, async {
                timer.await.unwrap();
            });
            assert!(poll_once(&mut scan).is_pending());
            let mut reused = None;
            let mut waiting = None;
            match ending {
                "reclaim" => reused = gate.acquire(max, 1_000, 100),
                "timer" => {
                    expire.send(()).unwrap();
                    assert!(matches!(poll_once(&mut scan), Poll::Ready(None)));
                }
                "drop" => drop(scan),
                _ => {
                    input.send(()).unwrap();
                    let Poll::Ready(Some(((), permit))) = poll_once(&mut scan) else {
                        panic!("the work finished");
                    };
                    waiting = Some(permit);
                }
            }
            assert_eq!(freed.get(), Some(true), "{ending} {max}");
            assert_eq!(entered.get(), Some(false), "{ending} {max}");
            drop(waiting);
            let reused = reused.or_else(|| gate.acquire(max, 1_000, 100));
            assert!(reused.is_some(), "{ending} {max}");
            assert!(gate.acquire(max, 1_000, 100).is_none(), "{ending} {max}");
            drop((reused, other));
            assert!(gate.leases.borrow().is_empty());
        }
    }

    #[test]
    fn expired_work_is_not_polled_again_even_if_its_input_is_ready() {
        let gate = Rc::new(Gate::default());
        let polls = Rc::new(Cell::new(0));
        let counted = polls.clone();
        let (input, mut wait) = futures::channel::oneshot::channel::<()>();
        let work = std::future::poll_fn(move |cx| {
            counted.set(counted.get() + 1);
            wait.poll_unpin(cx)
        });
        let (expire, timer) = futures::channel::oneshot::channel::<()>();
        let mut scan = gate.acquire(1, 100, 100).unwrap().hold(work, async {
            timer.await.unwrap();
        });
        assert!(poll_once(&mut scan).is_pending());
        assert_eq!(polls.get(), 1);
        input.send(()).unwrap();
        expire.send(()).unwrap();
        assert!(matches!(poll_once(&mut scan), Poll::Ready(None)));
        assert_eq!(polls.get(), 1);
        assert!(gate.acquire(1, 101, 100).is_some());
    }

    #[test]
    fn a_scan_being_polled_is_never_reclaimed() {
        let gate = Rc::new(Gate::default());
        let inner = gate.clone();
        let mut scan = gate.acquire(1, 100, 100).unwrap().hold(
            std::future::ready(()).map(move |()| inner.acquire(1, u64::MAX, 100).is_none()),
            std::future::pending(),
        );
        assert!(matches!(poll_once(&mut scan), Poll::Ready(Some((true, _)))));
    }

    #[test]
    fn one_scan_changes_the_capacity_once_however_often_it_is_released() {
        for reclaimed in [false, true] {
            let gate = Rc::new(Gate::default());
            let occupied = || gate.leases.borrow().len();
            let other = gate.acquire(3, 0, u64::MAX).unwrap();
            let (mut scan, _input, _freed) = scan_of(&gate, 3);
            assert!(poll_once(&mut scan).is_pending());
            assert_eq!(occupied(), 2);
            if reclaimed {
                gate.reclaim(200);
                assert_eq!(occupied(), 1);
                gate.reclaim(200);
                assert!(matches!(poll_once(&mut scan), Poll::Ready(None)));
                assert_eq!(occupied(), 1);
            }
            drop(scan);
            assert_eq!(occupied(), 1);
            drop(other);
            assert_eq!(occupied(), 0);
        }
    }

    #[test]
    fn a_deadline_follows_the_clock_however_long_or_short_its_sleeps_are() {
        let max = i32::MAX as u64;
        // (deadline, clock at each poll, sleeps started): each sleep has ended by the next poll.
        for (at_ms, clock, sleeps) in [
            (100, vec![100], vec![]),
            (100, vec![40, 99, 100], vec![60, 1]),
            (100, vec![40, 5_000], vec![60]),
            (
                2 * max + 5,
                vec![0, max, 2 * max, 2 * max + 5],
                vec![i32::MAX, i32::MAX, 5],
            ),
        ] {
            let now = Rc::new(Cell::new(0));
            let started = Rc::new(RefCell::new(Vec::new()));
            let (time, starts) = (now.clone(), started.clone());
            let mut timer = Box::pin(deadline(
                at_ms,
                move || time.get(),
                move |ms| {
                    starts.borrow_mut().push(ms);
                    let mut polled = false;
                    std::future::poll_fn(move |_| {
                        let ended = std::mem::replace(&mut polled, true);
                        if ended {
                            Poll::Ready(())
                        } else {
                            Poll::Pending
                        }
                    })
                },
            ));
            for at in &clock {
                now.set(*at);
                assert_eq!(poll_once(&mut timer).is_ready(), *at >= at_ms, "{at}");
            }
            assert_eq!(*started.borrow(), sleeps);
        }
    }

    #[test]
    fn a_deadline_wakes_the_task_that_polled_last() {
        use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
        use std::sync::Arc;
        use std::task::Wake;
        #[derive(Default)]
        struct Task(AtomicBool);
        impl Wake for Task {
            fn wake(self: Arc<Self>) {
                self.0.store(true, Relaxed);
            }
        }
        // As worker's `Delay`: it wakes only the task that polled it first.
        struct Sleep(Rc<RefCell<Vec<Option<Waker>>>>, Option<usize>);
        impl Future for Sleep {
            type Output = ();
            fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
                if self.1.is_none() {
                    let index = self.0.borrow().len();
                    self.0.borrow_mut().push(Some(cx.waker().clone()));
                    self.1 = Some(index);
                }
                Poll::Pending
            }
        }
        impl Drop for Sleep {
            fn drop(&mut self) {
                if let Some(index) = self.1 {
                    self.0.borrow_mut()[index] = None;
                }
            }
        }

        let gate = Rc::new(Gate::default());
        let now = Rc::new(Cell::new(100));
        let armed = Rc::new(RefCell::new(Vec::new()));
        let (time, sleeps) = (now.clone(), armed.clone());
        let timer = deadline(
            200,
            move || time.get(),
            move |_| Sleep(sleeps.clone(), None),
        );
        let mut scan = gate
            .acquire(1, 100, 100)
            .unwrap()
            .hold(std::future::pending::<()>(), timer);
        // Two body pulls: the first arms the timer, then finishes with a frame.
        let (first, second) = (Arc::new(Task::default()), Arc::new(Task::default()));
        for (at, pull) in [(100, &first), (150, &second), (160, &second)] {
            now.set(at);
            let waker = Waker::from(pull.clone());
            let mut cx = Context::from_waker(&waker);
            assert!(Pin::new(&mut scan).poll(&mut cx).is_pending());
        }
        assert_eq!(armed.borrow().iter().flatten().count(), 1);
        now.set(200);
        for waker in armed.borrow().iter().flatten() {
            waker.wake_by_ref();
        }
        assert!(second.0.load(Relaxed), "the pending pull was not woken");
        assert!(!first.0.load(Relaxed));
        // One sleep per task, not one per poll.
        assert_eq!(armed.borrow().len(), 2);
        assert!(matches!(poll_once(&mut scan), Poll::Ready(None)));
    }

    #[test]
    fn a_nested_reclaim_counts_each_slot_once() {
        let gate = Rc::new(Gate::default());
        let entered = Rc::new(Cell::new(None));
        let reenter = Reenter {
            gate: gate.clone(),
            max: 2,
            entered: entered.clone(),
        };
        let first = gate.acquire(2, 100, 100).unwrap().hold(
            async move {
                let _reenter = reenter;
                std::future::pending::<()>().await
            },
            std::future::pending(),
        );
        let second = gate
            .acquire(2, 100, 100)
            .unwrap()
            .hold(std::future::pending::<()>(), std::future::pending());
        // Dropping the first scan's work reclaims the second slot from inside its destructor.
        let replacement = gate.acquire(2, 1_000, 100).unwrap();
        assert_eq!(entered.get(), Some(true));
        assert_eq!(gate.reclaimed(), 2);
        assert_eq!(gate.leases.borrow().len(), 1);
        drop((first, second, replacement));
        assert!(gate.leases.borrow().is_empty());
    }

    #[test]
    fn every_ending_returns_exactly_one_slot() {
        let gate = Rc::new(Gate::default());
        let hold = |now| {
            Some(
                gate.acquire(2, now, 100)?
                    .hold(std::future::pending::<()>(), std::future::pending()),
            )
        };
        let first = hold(0).unwrap();
        let second = hold(50).unwrap();
        assert!(hold(99).is_none());
        // Only the first has expired, so only one replacement fits.
        let third = hold(100).unwrap();
        assert!(hold(100).is_none());
        drop(first);
        assert!(hold(100).is_none());
        drop(second);
        let fourth = hold(100).unwrap();
        assert!(hold(100).is_none());
        drop((third, fourth));
        assert!(gate.leases.borrow().is_empty());
    }

    #[test]
    fn request_limits_and_config_are_checked() {
        assert!(body_length_ok(Some("5"), 5));
        assert!(!body_length_ok(Some("6"), 5));
        assert!(!body_length_ok(Some("x"), 5));
        assert!(!body_chunk_ok(usize::MAX, 1, 5));
        assert!(Config::parse(Some("s3://tables/"), Some("2"), Some("10"), Some("1000")).is_some());
        assert!(Config::parse(Some("s3://tables"), None, None, None).is_none());
        assert!(Config::parse(Some("s3://tables/"), Some("0"), None, None).is_none());
    }
    fn key(prefix: &str, location: &str) -> Option<String> {
        Prefix::parse(prefix)?.key(location).ok()
    }
    #[test]
    fn unsafe_locations_are_rejected() {
        for path in [
            "../x",
            "%2E/x",
            "..%2F../x",
            "a//b",
            "%00",
            "%ff",
            "a?x",
            "a#x",
        ] {
            assert_eq!(
                key("s3://tables/", &format!("s3://tables/{path}")),
                None,
                "{path}"
            );
        }
        assert_eq!(key("s3://tables/", "s3://tables/%252e"), Some("%2e".into()));
        assert_eq!(key("s3://tables/", "s3://tables-evil/x"), None);
        assert!(key("s3:///", "s3:///x").is_none());
    }
    #[test]
    fn encoded_separators_are_rejected_in_locations_and_prefixes() {
        let prefix = Prefix::parse("s3://tables/t/").unwrap();
        for path in ["a%2Fb", "a%2fb", "%2F", "t%2F..%2Fu/x"] {
            assert!(
                matches!(
                    prefix.key(&format!("s3://tables/t/{path}")),
                    Err(LocationError::Invalid(_))
                ),
                "{path}"
            );
        }
        // `t%2Fu` is one segment: never the directory `t/u`.
        assert!(prefix.key("s3://tables/t%2Fu/x").is_err());
        assert!(Prefix::parse("s3://tables/t%2F/").is_none());
        assert!(Prefix::parse("s3://tables/a%2Fb/").is_none());
    }
    #[test]
    fn schemes_userinfo_ports_and_case_are_checked() {
        let s3 = Prefix::parse("s3://tables/").unwrap();
        let r2 = Prefix::parse("r2://tables/").unwrap();
        assert_eq!(s3.key("s3://tables/x").unwrap(), "x");
        assert_eq!(r2.key("r2://tables/x").unwrap(), "x");
        // The same bucket under the other scheme is another store.
        assert_eq!(s3.key("r2://tables/x"), Err(LocationError::CrossStore));
        assert_eq!(r2.key("s3://tables/x"), Err(LocationError::CrossStore));
        for location in [
            "s3://user@tables/x",
            "s3://user:secret@tables/x",
            "s3://tables:443/x",
            "s3://TABLES/x",
        ] {
            assert_eq!(
                s3.key(location),
                Err(LocationError::CrossStore),
                "{location}"
            );
        }
        // Locations are the leaf's canonical URLs: a non-canonical upper-case scheme, a relative
        // path or another scheme is refused before resolution.
        for location in [
            "S3://tables/x",
            "x",
            "tables/x",
            "gs://tables/x",
            "file:///x",
        ] {
            assert!(
                matches!(s3.key(location), Err(LocationError::Invalid(_))),
                "{location}"
            );
        }
        for prefix in [
            "S3://tables/",
            "R2://tables/",
            "gs://tables/",
            "s3://user@tables/",
            "s3://user:pw@tables/",
            "s3://tables:443/",
            "s3://tab%6Ces/",
            "s3://tables",
            "s3://tables/t",
            "s3://tables//",
        ] {
            assert!(Prefix::parse(prefix).is_none(), "{prefix}");
        }
    }
    #[test]
    fn location_errors_keep_their_kind_in_the_message() {
        let s3 = Prefix::parse("s3://tables/t/").unwrap();
        assert_eq!(s3.key("s3://other/t/x"), Err(LocationError::CrossStore));
        assert_eq!(s3.key("s3://tables/u/x"), Err(LocationError::OutsideRoot));
        let message = s3.key("s3://tables/t/%zz").unwrap_err().to_string();
        assert!(message.contains("invalid percent escape"), "{message}");
    }
    #[test]
    fn stop_service_requires_timely_typed_status_for_the_configured_root() {
        use futures::{
            executor::block_on,
            future::{pending, ready},
        };
        let root = OutputRootV3::parse("r2://exchange/bench/").unwrap();
        for (status, scope, elapsed, expected) in [
            (204, root.url(), 1, Some(false)),
            (423, root.url(), 1, Some(true)),
            (503, root.url(), 1, None),
            (404, root.url(), 1, None),
            (200, root.url(), 1, None),
            (204, "r2://exchange/bench/x/execution/".into(), 1, None),
            (204, root.url(), STOP_STATUS_WAIT_MS, None),
        ] {
            assert_eq!(
                block_on(stop_service_reply(
                    ready(Some((status, scope))),
                    pending(),
                    &root,
                    || Some(elapsed)
                )),
                expected
            );
        }
        assert_eq!(
            block_on(stop_service_reply(ready(None), pending(), &root, || Some(
                1
            ))),
            None
        );
        assert_eq!(
            block_on(stop_service_reply(pending(), ready(()), &root, || Some(1))),
            None
        );
    }

    #[test]
    fn stop_root_contract_matches_the_shared_golden() {
        use futures::{
            executor::block_on,
            future::{pending, ready},
        };
        let tables = Prefix::parse("s3://tables/").unwrap();
        for row in include_str!("../tests/stop-roots.tsv").lines() {
            if row.starts_with('#') {
                continue;
            }
            let fields: Vec<_> = row.split('\t').collect();
            let source = stop_source(Some(fields[0]), None, &tables, true);
            match fields.as_slice() {
                [input, key, canonical] => {
                    let StopSource::Record(root) = source else {
                        panic!("{input}: {source:?}");
                    };
                    assert_eq!(axon_object_commit::stop_record_key(&root), *key, "{input}");
                    assert_eq!(root.url(), *canonical, "{input}");
                    for (status, stopped) in [(204, false), (423, true)] {
                        assert_eq!(
                            block_on(stop_service_reply(
                                ready(Some((status, canonical.to_string()))),
                                pending(),
                                &root,
                                || Some(0)
                            )),
                            Some(stopped),
                            "{input}"
                        );
                    }
                }
                [input] => assert!(matches!(source, StopSource::Unusable(_)), "{input}"),
                _ => panic!("invalid fixture row {row:?}"),
            }
        }
    }

    #[test]
    fn output_roots_are_bucket_prefixes_outside_the_tables() {
        let tables = Prefix::parse("s3://tables/qualify/").unwrap();
        let out = output_root("s3://exports/e2e/", &tables).unwrap();
        assert_eq!(out.url(), "s3://exports/e2e/");
        assert!(output_root("s3://tables/out/", &tables).is_some());
        for bad in [
            "s3://tables/",
            "s3://tables/qualify/",
            "s3://tables/qualify/out/",
            // The same bucket under the other spelling is the same physical store.
            "r2://tables/",
            "r2://tables/qualify/out/",
            "s3://exports/e2e",
            "S3://exports/",
            "s3://user@exports/",
            "gs://exports/",
        ] {
            assert!(output_root(bad, &tables).is_none(), "{bad}");
        }
    }
    #[test]
    fn lease_expiry_answers_503_lease_expired_with_retry_after() {
        // Admitted at t = 1000 with a 1000 ms lease, as the handler admits a request.
        let gate = Rc::new(Gate::default());
        let (admitted, lease_ms) = (1_000, 1_000);
        let _permit = gate.acquire(1, admitted, lease_ms).unwrap();
        let expires_at = admitted + lease_ms;
        assert_eq!(lease_remaining(expires_at, admitted), Ok(1_000));
        assert_eq!(lease_remaining(expires_at, 1_999), Ok(1));
        for now in [2_000, 2_001, u64::MAX] {
            let rejection = lease_remaining(expires_at, now).unwrap_err();
            assert_eq!(rejection.status, 503);
            assert_eq!(rejection.body(), r#"{"error":"lease_expired"}"#);
            assert_eq!(rejection.headers(), [("Retry-After", "1")]);
        }
    }
    #[test]
    fn unreadable_headers_answer_401_for_the_secret_and_400_otherwise() {
        for name in [SECRET_HEADER, "X-Leaf-Shared-Secret"] {
            let rejection = read_header(name, Err("injected header-read failure")).unwrap_err();
            assert_eq!(rejection.status, 401, "{name}");
            assert_eq!(rejection.body(), r#"{"error":"unauthorized"}"#);
            assert!(rejection.headers().is_empty());
        }
        let rejection =
            read_header("content-length", Err("injected header-read failure")).unwrap_err();
        assert_eq!(rejection.status, 400);
        assert_eq!(rejection.body(), r#"{"error":"invalid_task_json"}"#);
        assert!(rejection.headers().is_empty());
        // Readable headers, present or absent, pass through.
        assert_eq!(
            read_header::<()>("content-length", Ok(Some("5".into()))),
            Ok(Some("5".into()))
        );
        assert_eq!(read_header::<()>(SECRET_HEADER, Ok(None)), Ok(None));
    }
    #[test]
    fn only_busy_and_lease_expired_ask_for_a_retry() {
        let busy = Rejection::new(503, "busy");
        assert_eq!(busy.body(), r#"{"error":"busy"}"#);
        assert_eq!(busy.headers(), [("Retry-After", "1")]);
        for (status, code) in [
            (503, "secret_not_configured"),
            (503, "invalid_config"),
            (401, "unauthorized"),
            (413, "body_too_large"),
        ] {
            assert!(Rejection::new(status, code).headers().is_empty(), "{code}");
        }
    }
}
