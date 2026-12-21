//! Interoperability of the COUNT store client with the actual #238 Worker, locally: Rust client ->
//! loopback HTTP forwarding stub (tests/support/count_store_stub.mjs) -> named RPC -> pinned
//! Miniflare/workerd with real local R2 bindings. No network beyond 127.0.0.1, no hosted service,
//! no credentials.
//!
//! Opt-in target: `required-features = ["count-store-interop"]`, so ordinary `cargo test` and
//! `--workspace` runs do not build it. When enabled, every input is required (no skips):
//! * `AXON_COUNT_STORE_WORKER_DIR`: the `crates/front-door/worker` directory holding
//!   `src/count-store-entry.js` (default `../front-door/worker`, present once #238 is on main);
//! * `AXON_PINNED_TOOLS`: a directory whose `node_modules` has the pinned miniflare and esbuild
//!   (default `../scan-leaf-worker`, after `npm ci` there).
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axon_object_commit::clock::{Clock, SystemClock};
use axon_object_commit::conformance::{self, Env, Status};
use axon_object_commit::count_store::*;
use axon_object_commit::{CommitStore, ETag, ManualClock, PutIfAbsent, PutIfMatch, StoreError};
use axon_scan_task::v3::OutputRootV3;
use bytes::Bytes;
use futures::future::BoxFuture;
use serde_json::{json, Value};

const ROOT: &str = "axon/";
const OWNER: &str = "abababababababababababababababababababababababababababababababab";

// ---- the test transport: the only HTTP client, used by the harness, not the library ----
struct Http {
    client: reqwest::Client,
    url: String,
    binding: ScopeBinding,
}

impl Http {
    /// Establishes the transport: the forwarder's own startup handshake yields the immutable
    /// scope it is pinned to (nothing here is caller-supplied).
    fn new(port: u64, deadline: Duration) -> Self {
        let probe = Self::with_binding(
            port,
            deadline,
            ScopeBinding::new(CountRole::Executor, "probe/", "probe").unwrap(),
        );
        let bytes = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current()
                .block_on(probe.post("binding", BINDING_REQUEST.to_vec()))
        })
        .expect("binding handshake");
        let binding = ScopeBinding::from_wire(&bytes).expect("binding reply");
        Self { binding, ..probe }
    }

    fn with_binding(port: u64, deadline: Duration, binding: ScopeBinding) -> Self {
        Self {
            binding,
            client: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(deadline)
                .build()
                .unwrap(),
            url: LoopbackEndpoint::parse(&format!("http://127.0.0.1:{port}{FORWARD_PATH}"))
                .unwrap()
                .url(),
        }
    }

    async fn post(&self, op: &str, wire: Vec<u8>) -> Result<Vec<u8>, CallError> {
        let mut response = self
            .client
            .post(&self.url)
            .body(wire)
            .send()
            .await
            .map_err(|e| {
                if e.is_connect() {
                    CallError::NotSent(e.to_string())
                } else {
                    CallError::Lost(e.to_string())
                }
            })?;
        if response.status().as_u16() != 200 {
            return Err(CallError::Lost(format!(
                "{op}: forwarder answered {}",
                response.status()
            )));
        }
        let mut out = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|e| CallError::Lost(e.to_string()))?
        {
            out.extend_from_slice(&chunk);
            if out.len() > MAX_REPLY_BYTES {
                return Err(CallError::Lost("reply over the bound".into()));
            }
        }
        Ok(out)
    }
}

impl CountStoreTransport for Http {
    fn binding(&self) -> &ScopeBinding {
        &self.binding
    }

    fn call<'a>(
        &'a self,
        request: &'a CountRequest,
    ) -> BoxFuture<'a, Result<CountReply, CallError>> {
        Box::pin(async move {
            let bytes = self.post(request.op(), request.to_wire()).await?;
            CountReply::from_wire(request.op(), &bytes)
                .map_err(|e| CallError::BadReply(e.to_string()))
        })
    }
}

// ---- the harness: Node stub + Miniflare ----
struct Harness {
    child: Child,
    ports: Value,
    admin: reqwest::Client,
    root: String,
}

fn inputs() -> Result<(PathBuf, PathBuf), String> {
    let crate_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let worker = std::env::var_os("AXON_COUNT_STORE_WORKER_DIR")
        .map_or_else(|| crate_dir.join("../front-door/worker"), PathBuf::from);
    if !worker.join("src/count-store-entry.js").exists() {
        return Err(format!(
            "no #238 Worker source at {} (set AXON_COUNT_STORE_WORKER_DIR)",
            worker.display()
        ));
    }
    let tools = std::env::var_os("AXON_PINNED_TOOLS")
        .map_or_else(|| crate_dir.join("../scan-leaf-worker"), PathBuf::from);
    if !tools.join("node_modules/miniflare").exists()
        || !tools.join("node_modules/esbuild").exists()
    {
        return Err(format!(
            "no pinned miniflare/esbuild at {} (npm ci there, or set AXON_PINNED_TOOLS)",
            tools.display()
        ));
    }
    if Command::new("node").arg("--version").output().is_err() {
        return Err("node is not installed".into());
    }
    Ok((worker, tools))
}

impl Harness {
    /// Fails closed: this target is opt-in (feature `count-store-interop`), so missing inputs are
    /// an error, never a skip.
    fn start(executions: &[&str]) -> Self {
        Self::start_rooted(executions, ROOT)
    }

    fn start_rooted(executions: &[&str], root: &str) -> Self {
        let (worker, tools) =
            inputs().unwrap_or_else(|why| panic!("count-store-interop inputs missing: {why}"));
        let stub = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/support/count_store_stub.mjs");
        let config = json!({ "root": root, "owner": OWNER, "executions": executions }).to_string();
        let mut child = Command::new("node")
            .arg(stub)
            .arg(worker)
            .arg(tools)
            .arg(config)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let ports: Value =
            serde_json::from_str(&line).unwrap_or_else(|e| panic!("stub said {line:?}: {e}"));
        Self {
            child,
            ports,
            admin: reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(30))
                .build()
                .unwrap(),
            root: root.to_string(),
        }
    }

    fn port(&self, exec: &str, role: &str) -> u64 {
        self.ports[format!("{exec}.{role}")].as_u64().unwrap()
    }

    fn store(&self, exec: &str, role: CountRole) -> CountStoreClient<Http> {
        self.store_with(exec, role, Duration::from_secs(10))
    }

    fn store_with(
        &self,
        exec: &str,
        role: CountRole,
        deadline: Duration,
    ) -> CountStoreClient<Http> {
        let name = if role == CountRole::Coordinator {
            "coordinator"
        } else {
            "executor"
        };
        let expected = ScopeBinding::new(role, &self.root, exec).unwrap();
        CountStoreClient::new_expecting(Http::new(self.port(exec, name), deadline), &expected)
            .expect("the forwarder is bound to the scope this test expects")
    }

    async fn admin(&self, cmd: Value) -> Value {
        let url = format!(
            "http://127.0.0.1:{}/",
            self.ports["admin"].as_u64().unwrap()
        );
        let r = self
            .admin
            .post(url)
            .body(cmd.to_string())
            .send()
            .await
            .unwrap();
        assert_eq!(r.status().as_u16(), 200);
        serde_json::from_slice(&r.bytes().await.unwrap()).unwrap()
    }

    async fn snapshot(&self, exec: &str) -> Value {
        self.admin(json!({"cmd":"snapshot","exec":exec})).await
    }

    async fn calls(&self, exec: &str) -> Value {
        self.admin(json!({"cmd":"calls","exec":exec})).await
    }

    /// A raw forged request to a role's forwarder: what a compromised caller could send.
    async fn raw(&self, exec: &str, role: &str, op: &str, args: Value) -> CountReply {
        let http = Http::with_binding(
            self.port(exec, role),
            Duration::from_secs(10),
            ScopeBinding::new(CountRole::Executor, "raw/", "raw").unwrap(),
        );
        let wire = serde_json::to_vec(&json!({"op": op, "args": args})).unwrap();
        CountReply::from_wire(op, &http.post(op, wire).await.unwrap()).unwrap()
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        drop(self.child.stdin.take());
        std::thread::sleep(Duration::from_millis(200));
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn b(s: &str) -> Bytes {
    Bytes::from(s.to_string())
}

fn strong(e: &ETag) -> bool {
    e.as_str().len() == 32
        && e.as_str()
            .bytes()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "opt-in: needs node, the #238 Worker source and pinned Miniflare; run with --features count-store-interop -- --ignored"]
async fn roles_etags_races_and_bounds_against_the_real_worker() {
    let h = Harness::start(&["q-1"]);
    let co = Arc::new(h.store("q-1", CountRole::Coordinator));
    let ex = Arc::new(h.store("q-1", CountRole::Executor));
    let key = "axon/q-1/result.json";

    // Create-only, same-bytes duplicate vs conflict (both are AlreadyExists with the strong ETag).
    assert_eq!(
        ex.put_if_absent(key, b("A")).await,
        Ok(PutIfAbsent::Created)
    );
    let stored = co.get(key, 1024).await.unwrap().unwrap();
    assert_eq!(stored.bytes, b("A"));
    assert!(strong(&stored.etag));
    assert_eq!(
        co.put_if_absent(key, b("A")).await,
        Ok(PutIfAbsent::AlreadyExists(stored.etag.clone()))
    );
    assert_eq!(
        co.put_if_absent(key, b("B")).await,
        Ok(PutIfAbsent::AlreadyExists(stored.etag.clone()))
    );
    assert_eq!(
        co.get(key, 1024).await.unwrap().unwrap().bytes,
        b("A"),
        "nothing overwritten"
    );
    assert_eq!(co.get("axon/q-1/missing", 8).await, Ok(None));
    assert!(matches!(
        co.get(key, 0).await,
        Err(StoreError::TooLarge { size: 1, .. })
    ));

    // CAS on the coordinator's ledger: strong ETags, stale, missing.
    let ledger = "axon/_ops/ledger.json";
    assert_eq!(
        co.put_if_absent(ledger, b("1")).await,
        Ok(PutIfAbsent::Created)
    );
    let l1 = co.get(ledger, 16).await.unwrap().unwrap().etag;
    let PutIfMatch::Updated(l2) = co.put_if_match(ledger, b("2"), &l1).await.unwrap() else {
        panic!("cas")
    };
    assert!(strong(&l2) && l2 != l1);
    assert_eq!(
        co.put_if_match(ledger, b("3"), &l1).await,
        Ok(PutIfMatch::PreconditionFailed)
    );
    assert_eq!(
        co.put_if_match("axon/_control/q-1/none", b("3"), &l1).await,
        Ok(PutIfMatch::PreconditionFailed)
    );
    assert_eq!(co.get(ledger, 16).await.unwrap().unwrap().bytes, b("2"));

    // Atomic races through the real R2: one creator, one swapper.
    let mut tasks = Vec::new();
    for i in 0..8 {
        let (c, e) = (co.clone(), ex.clone());
        tasks.push(tokio::spawn(async move {
            let s: &dyn CommitStore = if i % 2 == 0 { &*c } else { &*e };
            s.put_if_absent("axon/q-1/race", Bytes::from(format!("w{i}")))
                .await
                .unwrap()
        }));
    }
    let mut created = 0;
    for t in tasks {
        if t.await.unwrap() == PutIfAbsent::Created {
            created += 1;
        }
    }
    assert_eq!(created, 1);
    let mut tasks = Vec::new();
    for i in 0..8 {
        let (c, base) = (co.clone(), l2.clone());
        tasks.push(tokio::spawn(async move {
            c.put_if_match(ledger, Bytes::from(format!("c{i}")), &base)
                .await
                .unwrap()
        }));
    }
    let mut swapped = 0;
    for t in tasks {
        match t.await.unwrap() {
            PutIfMatch::Updated(_) => swapped += 1,
            PutIfMatch::PreconditionFailed => {}
        }
    }
    assert_eq!(swapped, 1);

    // #238's legacy writes are exercised at its RPC boundary. The client only probes the key.
    let marker = "_ops/running/q-1";
    assert!(matches!(
        h.raw(
            "q-1",
            "coordinator",
            "create",
            json!({"key":marker,"body_hex":"72"})
        )
        .await,
        CountReply::Created { size: 1, .. }
    ));
    assert_eq!(
        co.get(&format!("axon/{marker}"), 8)
            .await
            .unwrap()
            .unwrap()
            .bytes,
        b("r")
    );
    assert!(
        matches!(co.list("axon/_ops/running/").await, Err(StoreError::Failed { message, .. }) if message.contains("out_of_scope"))
    );
    for _ in 0..2 {
        assert_eq!(
            h.raw("q-1", "coordinator", "remove", json!({"key":marker}))
                .await,
            CountReply::Removed
        );
    }

    // Lists: one bounded page; 100 objects fit, a 101st makes it fail closed (no cursor).
    for i in 0..3 {
        ex.put_if_absent(&format!("axon/q-1/p-{i}"), b("x"))
            .await
            .unwrap();
    }
    let page = ex.list("axon/q-1/p-").await;
    assert!(page.is_err(), "`p-` is not a directory prefix");
    let kids = ex.list("axon/q-1/").await.unwrap();
    assert!(kids.iter().all(|o| o.key.starts_with("axon/q-1/")) && kids.len() >= 5);
    for i in 0..100 {
        ex.put_if_absent(&format!("axon/q-1/many/{i:03}"), b("x"))
            .await
            .unwrap();
    }
    assert_eq!(ex.list("axon/q-1/many/").await.unwrap().len(), 100);
    ex.put_if_absent("axon/q-1/many/100", b("x")).await.unwrap();
    assert!(
        matches!(ex.list("axon/q-1/many/").await, Err(StoreError::Failed { message, .. }) if message.contains("truncated"))
    );
    let before_calls = h.calls("q-1").await;
    assert!(ex.list("axon/q-1/many/").await.is_err());
    assert_eq!(
        h.calls("q-1").await["executor.list"].as_u64().unwrap(),
        before_calls["executor.list"].as_u64().unwrap() + 1,
        "one call, no paging loop"
    );

    // Body bounds: 256 KiB round-trips, one byte more never leaves the client, and a larger
    // object already in R2 is TooLarge without its body being returned.
    let max = Bytes::from(vec![7u8; MAX_BODY_BYTES]);
    assert_eq!(
        ex.put_if_absent("axon/q-1/max", max.clone()).await,
        Ok(PutIfAbsent::Created)
    );
    assert_eq!(
        ex.get("axon/q-1/max", 1 << 30)
            .await
            .unwrap()
            .unwrap()
            .bytes,
        max
    );
    let snapshot = h.snapshot("q-1").await;
    let calls = h.calls("q-1").await;
    assert!(ex
        .put_if_absent("axon/q-1/big", Bytes::from(vec![0u8; MAX_BODY_BYTES + 1]))
        .await
        .is_err());
    assert_eq!(h.calls("q-1").await, calls, "no call for an oversized body");
    h.admin(json!({"cmd":"seed","exec":"q-1","bucket":"output","key":"axon/q-1/huge","body":"x".repeat(MAX_BODY_BYTES + 1)})).await;
    assert!(matches!(
        ex.get("axon/q-1/huge", 1 << 30).await,
        Err(StoreError::TooLarge { size, limit, .. }) if size == MAX_BODY_BYTES as u64 + 1 && limit == MAX_BODY_BYTES as u64
    ));
    // A forged oversized body is refused by the Worker itself, and nothing is written.
    let forged = h
        .raw(
            "q-1",
            "executor",
            "create",
            json!({"key":"q-1/forged","body_hex":"00".repeat(MAX_BODY_BYTES + 1)}),
        )
        .await;
    assert!(matches!(forged, CountReply::Rejected { reason, .. } if reason == "body_too_large"));
    let mut after = h.snapshot("q-1").await;
    after["output"]
        .as_array_mut()
        .unwrap()
        .retain(|o| o["key"] != "axon/q-1/huge");
    assert_eq!(after, snapshot);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "opt-in: needs node, the #238 Worker source and pinned Miniflare; run with --features count-store-interop -- --ignored"]
async fn unauthorized_work_claims_and_stop_reach_no_bucket() {
    let h = Harness::start(&["q-1"]);
    let co = h.store("q-1", CountRole::Coordinator);
    let ex = h.store("q-1", CountRole::Executor);
    let claim = "axon/_ops/count-read-v1/q-1";
    let admit = format!("axon/_ops/count-admission-v1/{OWNER}/q-1");

    // The leaf's one-shot claim: 8 racing create-only puts, exactly one wins; the roles read it
    // (coordinator only) and can neither create, swap nor delete it.
    assert_eq!(
        h.admin(json!({"cmd":"claim_race","exec":"q-1","key":claim,"n":8}))
            .await["winners"],
        1
    );
    let claimed = co.get(claim, 64).await.unwrap().unwrap();
    let base = h.snapshot("q-1").await;
    assert!(co.put_if_absent(claim, b("x")).await.is_err());
    assert!(co.put_if_match(claim, b("x"), &claimed.etag).await.is_err());
    assert!(co.delete(claim).await.is_err());
    assert!(
        ex.get(claim, 64).await.is_err(),
        "executor cannot read the claim (Worker role_denied)"
    );
    for (role, op, args) in [
        (
            "coordinator",
            "create",
            json!({"key":"_ops/count-read-v1/q-1","body_hex":"78"}),
        ),
        (
            "coordinator",
            "cas",
            json!({"key":"_ops/count-read-v1/q-1","body_hex":"78","etag":claimed.etag.as_str()}),
        ),
        (
            "coordinator",
            "remove",
            json!({"key":"_ops/count-read-v1/q-1"}),
        ),
        ("executor", "get", json!({"key":"_ops/count-read-v1/q-1"})),
        ("executor", "remove", json!({"key":"_ops/running/q-1"})),
        (
            "executor",
            "cas",
            json!({"key":"q-1/a","body_hex":"78","etag":claimed.etag.as_str()}),
        ),
        (
            "executor",
            "create",
            json!({"key":"_ops/ledger.json","body_hex":"78"}),
        ),
        (
            "executor",
            "create",
            json!({"key":"_control/q-1/a","body_hex":"78"}),
        ),
        (
            "coordinator",
            "create",
            json!({"key":"_ops/stop.json","body_hex":"78"}),
        ),
        (
            "coordinator",
            "get",
            json!({"key":"q-1/a","bucket":"OTHER"}),
        ),
        ("coordinator", "get", json!({"key":"q-1/a","root":"evil/"})),
        (
            "executor",
            "get",
            json!({"key":"q-1/a","role":"coordinator"}),
        ),
        ("coordinator", "get", json!({"key":"q-1/../x"})),
        (
            "coordinator",
            "get",
            json!({"key":"q-1/_ops/count-read-v1/q-1"}),
        ),
        ("coordinator", "list", json!({"prefix":"_ops/"})),
        ("coordinator", "list", json!({"prefix":"q-1/","cursor":"c"})),
    ] {
        let reply = h.raw("q-1", role, op, args.clone()).await;
        assert!(
            matches!(reply, CountReply::Rejected { .. }),
            "{role}.{op} {args}: {reply:?}"
        );
    }
    assert_eq!(
        h.snapshot("q-1").await,
        base,
        "refusals never touched a bucket"
    );
    assert_eq!(
        h.admin(json!({"cmd":"get","exec":"q-1","bucket":"output","key":claim}))
            .await["etag"],
        claimed.etag.as_str()
    );

    // Admission reservation: coordinator-only, create-only, immutable.
    assert_eq!(
        co.put_if_absent(&admit, b("r1")).await,
        Ok(PutIfAbsent::Created)
    );
    assert!(matches!(
        co.put_if_absent(&admit, b("r2")).await,
        Ok(PutIfAbsent::AlreadyExists(_))
    ));
    assert_eq!(co.get(&admit, 8).await.unwrap().unwrap().bytes, b("r1"));
    assert!(ex.get(&admit, 8).await.is_err() && ex.put_if_absent(&admit, b("r")).await.is_err());
    assert!(co
        .put_if_match(
            &admit,
            b("r3"),
            &co.get(&admit, 8).await.unwrap().unwrap().etag
        )
        .await
        .is_err());
    assert_eq!(co.get(&admit, 8).await.unwrap().unwrap().bytes, b("r1"));

    // STOP: both roles read it; every create/cas fails with zero writes; #238's raw drain still works.
    assert!(matches!(
        h.raw(
            "q-1",
            "coordinator",
            "create",
            json!({"key":"_ops/running/q-1","body_hex":"72"})
        )
        .await,
        CountReply::Created { size: 1, .. }
    ));
    let led = {
        co.put_if_absent("axon/_ops/ledger.json", b("1"))
            .await
            .unwrap();
        co.get("axon/_ops/ledger.json", 8)
            .await
            .unwrap()
            .unwrap()
            .etag
    };
    h.admin(json!({"cmd":"seed","exec":"q-1","bucket":"control","key":"axon/_ops/stop.json","body":"{}"})).await;
    let stopped = h.snapshot("q-1").await;
    for result in [
        co.put_if_absent("axon/q-1/x", b("x")).await.map(|_| ()),
        ex.put_if_absent("axon/q-1/x", b("x")).await.map(|_| ()),
        co.put_if_absent("axon/_control/q-1/x", b("x"))
            .await
            .map(|_| ()),
        co.put_if_match("axon/_ops/ledger.json", b("2"), &led)
            .await
            .map(|_| ()),
    ] {
        assert!(
            matches!(result, Err(StoreError::Failed { ref message, .. }) if message.starts_with("stopped")),
            "{result:?}"
        );
    }
    assert_eq!(h.snapshot("q-1").await, stopped, "STOP: zero writes");
    assert!(co.get("axon/_ops/stop.json", 64).await.unwrap().is_some());
    assert!(ex.get("axon/_ops/stop.json", 64).await.unwrap().is_some());
    assert!(
        co.get("axon/_ops/ledger.json", 8).await.unwrap().is_some(),
        "reads stay open"
    );
    assert_eq!(
        h.raw(
            "q-1",
            "coordinator",
            "remove",
            json!({"key":"_ops/running/q-1"})
        )
        .await,
        CountReply::Removed,
        "drain stays possible"
    );
    assert!(co.get("axon/_ops/running/q-1", 8).await.unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "opt-in: needs node, the #238 Worker source and pinned Miniflare; run with --features count-store-interop -- --ignored"]
async fn lost_replies_are_ambiguous_and_never_retried() {
    let h = Harness::start(&["q-1"]);
    let co = h.store("q-1", CountRole::Coordinator);
    h.admin(json!({"cmd":"reset_calls","exec":"q-1"})).await;

    // Applied, reply lost: Ambiguous; one call; the object is there; a read-back resolves it.
    h.admin(json!({"cmd":"mode","exec":"q-1","mode":"lost_ack"}))
        .await;
    let e = co.put_if_absent("axon/q-1/a", b("A")).await.unwrap_err();
    assert!(e.is_ambiguous(), "{e}");
    h.admin(json!({"cmd":"mode","exec":"q-1","mode":"normal"}))
        .await;
    assert_eq!(h.calls("q-1").await["coordinator.create"], 1, "no retry");
    assert_eq!(
        co.get("axon/q-1/a", 8).await.unwrap().unwrap().bytes,
        b("A")
    );
    let led = {
        co.put_if_absent("axon/_ops/ledger.json", b("1"))
            .await
            .unwrap();
        co.get("axon/_ops/ledger.json", 8)
            .await
            .unwrap()
            .unwrap()
            .etag
    };
    h.admin(json!({"cmd":"mode","exec":"q-1","mode":"lost_ack"}))
        .await;
    assert!(co
        .put_if_match("axon/_ops/ledger.json", b("2"), &led)
        .await
        .unwrap_err()
        .is_ambiguous());
    h.admin(json!({"cmd":"mode","exec":"q-1","mode":"normal"}))
        .await;
    assert_eq!(
        h.calls("q-1").await["coordinator.cas"],
        1,
        "a conditional write is never retried"
    );
    assert_eq!(
        co.get("axon/_ops/ledger.json", 8)
            .await
            .unwrap()
            .unwrap()
            .bytes,
        b("2")
    );

    // Deadline: a reply that never comes is Ambiguous at the deadline, not later.
    h.admin(json!({"cmd":"mode","exec":"q-1","mode":"stall"}))
        .await;
    let quick = h.store_with("q-1", CountRole::Coordinator, Duration::from_millis(800));
    let started = Instant::now();
    assert!(quick
        .put_if_absent("axon/q-1/b", b("B"))
        .await
        .unwrap_err()
        .is_ambiguous());
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
    h.admin(json!({"cmd":"mode","exec":"q-1","mode":"normal"}))
        .await;
    // lost-ack create, the ledger seed, and this one: each attempted exactly once.
    assert_eq!(h.calls("q-1").await["coordinator.create"], 3);

    // A refused connection is certainly-not-sent: Failed, not Ambiguous.
    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let dead = CountStoreClient::new(Http::with_binding(
        port as u64,
        Duration::from_secs(2),
        ScopeBinding::new(CountRole::Coordinator, ROOT, "q-1").unwrap(),
    ));
    assert!(matches!(
        dead.put_if_absent("axon/q-1/c", b("C")).await,
        Err(StoreError::Failed { .. })
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "opt-in: needs node, the #238 Worker source and pinned Miniflare; run with --features count-store-interop -- --ignored"]
async fn forwarder_serves_one_fixed_route_without_redirects() {
    let h = Harness::start(&["q-1"]);
    let port = h.port("q-1", "coordinator");
    let c = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    for path in ["/", "/v1/count-store/", "/v1/other", "/admin"] {
        let r = c
            .post(format!("http://127.0.0.1:{port}{path}"))
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status().as_u16(), 404, "{path}");
    }
    assert_eq!(
        c.get(format!("http://127.0.0.1:{port}{FORWARD_PATH}"))
            .send()
            .await
            .unwrap()
            .status()
            .as_u16(),
        404
    );
    assert_eq!(
        h.snapshot("q-1").await,
        json!({"control": [], "output": []})
    );
}

/// The scenarios of the shared suite that the narrowed #238 allowlist can run. Each runs against
/// its own pinned execution (the Worker pins exactly one), as the coordinator role (a superset of
/// the executor's create/get/list on exchange keys).
const APPLICABLE: &[&str] = &[
    "w-create", "w-limits", "happy", "resend", "acks", "fences", "restart", "empty",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "opt-in: needs node, the #238 Worker source and pinned Miniflare; run with --features count-store-interop -- --ignored"]
async fn shared_conformance_scenarios_that_fit_the_allowlist() {
    let mut all: Vec<&str> = APPLICABLE.to_vec();
    all.push("gc");
    all.push("race-1");
    let h = Harness::start(&all);
    let clock = ManualClock::new(SystemClock.now_ms());
    let root = OutputRootV3::parse("s3://exchange/axon/").unwrap();
    macro_rules! scenario {
        ($exec:expr, $f:path) => {{
            let store = h.store($exec, CountRole::Coordinator);
            let env = Env {
                store: &store,
                root: root.clone(),
                clock: &clock,
                cas: true,
            };
            $f(&env).await
        }};
    }
    let results = vec![
        (
            "writer_create_only",
            scenario!("w-create", conformance::writer_create_only),
        ),
        (
            "writer_limits",
            scenario!("w-limits", conformance::writer_limits),
        ),
        ("happy_path", scenario!("happy", conformance::happy_path)),
        (
            "concurrent_resends",
            scenario!("resend", conformance::concurrent_resends),
        ),
        ("dropped_acks", scenario!("acks", conformance::dropped_acks)),
        (
            "stale_fences",
            scenario!("fences", conformance::stale_fences),
        ),
        (
            "coordinator_restart",
            scenario!("restart", conformance::coordinator_restart),
        ),
        (
            "empty_stages",
            scenario!("empty", conformance::empty_stages),
        ),
    ];
    let outcomes: Vec<_> = results
        .into_iter()
        .map(|(name, r)| conformance::Outcome {
            name,
            status: r.map_or_else(Status::Failed, |()| Status::Passed),
        })
        .collect();
    println!("{}", conformance::render(&outcomes));
    assert!(
        outcomes.iter().all(|o| o.status == Status::Passed),
        "{}",
        conformance::render(&outcomes)
    );

    // Not applicable, and failing closed for the documented reasons (not by hanging or passing).
    let gc = scenario!("gc", conformance::gc_protects_winners);
    println!("gc_never_deletes_winners: {gc:?}");
    assert!(
        gc.is_err(),
        "garbage collection needs delete of attempt objects, which #238 refuses"
    );
    let races = scenario!("race-1", conformance::terminal_races);
    println!("cancel_publish_deadline_races: {races:?}");
    assert!(
        races.is_err(),
        "the scenario spans executions; the Worker pins one"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "opt-in: needs node, the #238 Worker source and pinned Miniflare; run with --features count-store-interop -- --ignored"]
async fn a_forwarder_bound_to_another_scope_is_refused_before_any_operation() {
    // The forwarder is pinned to `other/`; the caller expects `axon/`. The client must not pair
    // axon/ keys with an other/ adapter, and no store operation may reach the Worker.
    let h = Harness::start_rooted(&["q-1"], "other/");
    for (role_name, role) in [
        ("coordinator", CountRole::Coordinator),
        ("executor", CountRole::Executor),
    ] {
        let http = Http::new(h.port("q-1", role_name), Duration::from_secs(10));
        assert_eq!(http.binding().root(), "other/");
        let expected = ScopeBinding::new(role, ROOT, "q-1").unwrap();
        assert!(
            CountStoreClient::new_expecting(http, &expected).is_err(),
            "{role_name}"
        );
    }
    // Wrong role (executor listener where a coordinator is expected) and wrong execution.
    let h2 = Harness::start(&["q-1", "q-2"]);
    let exec_http = Http::new(h2.port("q-1", "executor"), Duration::from_secs(10));
    let want = ScopeBinding::new(CountRole::Coordinator, ROOT, "q-1").unwrap();
    assert!(CountStoreClient::new_expecting(exec_http, &want).is_err());
    let other_exec = Http::new(h2.port("q-2", "coordinator"), Duration::from_secs(10));
    assert!(CountStoreClient::new_expecting(other_exec, &want).is_err());
    // The matching pairing works and the handshake itself did no store work.
    let ok = h2.store("q-1", CountRole::Coordinator);
    assert_eq!(h2.calls("q-1").await, json!({}));
    assert_eq!(h.calls("q-1").await, json!({}));
    assert!(ok.get("axon/q-1/none", 8).await.unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "opt-in: needs node, the #238 Worker source and pinned Miniflare; run with --features count-store-interop -- --ignored"]
async fn unknown_methods_are_refused_before_dispatch_and_rpc_throws_after_dispatch_are_unknown() {
    let h = Harness::start(&["q-1"]);
    let co = h.store("q-1", CountRole::Coordinator);
    let ex = h.store("q-1", CountRole::Executor);

    // Pre-dispatch: an unknown method, and a method the role has no entrypoint for, are refused by
    // the forwarder with nothing dispatched (no call counted, no bucket touched).
    let before = h.snapshot("q-1").await;
    for (role, op) in [
        ("executor", "cas"),
        ("executor", "remove"),
        ("coordinator", "put"),
        ("executor", "delete"),
    ] {
        let reply = h
            .raw(
                "q-1",
                role,
                op,
                json!({"key": "q-1/a", "etag": "0".repeat(32)}),
            )
            .await;
        assert!(
            matches!(reply, CountReply::Rejected { ref reason, .. } if reason == "no_such_method"),
            "{role}.{op}: {reply:?}"
        );
    }
    assert_eq!(h.calls("q-1").await, json!({}), "nothing was dispatched");
    assert_eq!(
        h.admin(json!({"cmd":"refused","exec":"q-1"})).await["executor.cas"],
        1
    );
    assert_eq!(h.snapshot("q-1").await, before);

    // After dispatch: the RPC method call itself throws (a real workerd RPC failure on a method
    // that does not exist on the entrypoint). For writes that is `unknown`, never a refusal.
    h.admin(json!({"cmd":"mode","exec":"q-1","mode":"rpc_throw"}))
        .await;
    let e = co
        .put_if_absent("axon/q-1/thrown", b("A"))
        .await
        .unwrap_err();
    assert!(e.is_ambiguous(), "{e}");
    let led = ETag::new("0".repeat(32));
    assert!(co
        .put_if_match("axon/_ops/ledger.json", b("2"), &led)
        .await
        .unwrap_err()
        .is_ambiguous());
    assert!(co
        .delete("axon/_ops/running/q-1~owner")
        .await
        .unwrap_err()
        .is_ambiguous());
    assert!(ex
        .put_if_absent("axon/q-1/thrown2", b("A"))
        .await
        .unwrap_err()
        .is_ambiguous());
    let raw = h
        .raw(
            "q-1",
            "coordinator",
            "create",
            json!({"key":"q-1/thrown3","body_hex":"41"}),
        )
        .await;
    assert_eq!(
        raw,
        CountReply::Unknown,
        "the stub answers unknown, not rejected"
    );
    // Reads that throw after dispatch do not become an absence: they are not a reply at all.
    assert!(ex.get("axon/q-1/thrown", 8).await.is_err());
    let calls = h.calls("q-1").await;
    assert_eq!(
        (
            calls["coordinator.create"].as_u64(),
            calls["coordinator.cas"].as_u64(),
            calls["executor.create"].as_u64()
        ),
        (Some(2), Some(1), Some(1)),
        "each attempted once"
    );
    h.admin(json!({"cmd":"mode","exec":"q-1","mode":"normal"}))
        .await;
    assert!(
        co.get("axon/q-1/thrown", 8).await.unwrap().is_none(),
        "nothing was written"
    );
}
