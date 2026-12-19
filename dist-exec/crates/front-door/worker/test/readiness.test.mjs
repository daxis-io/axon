// Real-port readiness (opt-in, private door). Mocks only: nothing here touches a provider.
//
// Proven here, for both the coordinator and the native executor where it applies:
//  - a container is forwarded to only through an eligible generation (one start, intercepts first, a probe
//    of the container's own port answered 2xx), and the original request is forwarded at most once;
//  - every pre-forward step (intercepts, start, inactivity, probes) is bounded by one overall deadline, and a
//    caller waits no longer than its own arrival + that deadline;
//  - a failure or timeout after an actual start retires the container; a retiring generation is never
//    adopted, and a late health answer for it is never accepted, even while `running` is still true;
//  - a caller's cancellation ends only that caller: no readiness poisoning, no destroy, no second start;
//  - overlapping cold starts and restarts share one start; an idle alarm never destroys live admitted work.
import { test } from "node:test";
import assert from "node:assert/strict";
import { registerHooks } from "node:module";

const hooks = registerHooks({
  resolve(specifier, context, nextResolve) {
    if (specifier === "cloudflare:workers") {
      return { url: "data:text/javascript,export class WorkerEntrypoint { constructor(ctx, env) { this.ctx = ctx; this.env = env; } }", shortCircuit: true };
    }
    return nextResolve(specifier, context);
  },
});
const { makeFrontDoor } = await import("../src/shared.js");
const { privateRefusal, prepareContainer, ENDPOINTS } = await import("../src/private-core.js");
const { PRIVATE_READINESS, OPERATOR_BUDGET_MS, HOP_HEADROOM_MS } = await import("../src/private.js");
hooks.deregister();
const { COORDINATOR_HEADER, LEAF_HEADER } = await import("../src/lib.js");

const SECRET = "coordinator-secret";
const LEAF_SECRET = "leaf-secret";
const EXPORTS = { LeafOutbound: "leaf-stub", NativeOutbound: "native-stub" };
const READY = { path: "/healthz", overallMs: 300, attemptMs: 30, intervalMs: 2, stopPollMs: 2, stopBoundMs: 250 };
const SLOW = { ...READY, overallMs: 800, attemptMs: 200 };
const ROLES = ["coordinator", "native"];

function env(overrides = {}) {
  return {
    LEAF_SHARED_SECRET: LEAF_SECRET,
    COORDINATOR_SECRET: SECRET,
    ALLOW_HOSTED: "1", SPEND_CAP_USD: "50", STOP_OWNER: "ops", CLOUDFLARE_ACCOUNT_ID: "0123456789abcdef0123456789abcdef",
    OUTPUT_URI_PREFIX: "r2://axon-dist-bench-exchange/bench/",
    CONTROL_BUCKET: "axon-dist-bench-control",
    TABLE_URI_PREFIX: "r2://axon-dist-bench-fixtures/tiny/",
    TABLES_CATALOG: "fact=r2://axon-dist-bench-fixtures/tiny/fact/",
    BUCKET_ALLOWLIST: "axon-dist-bench-fixtures,axon-dist-bench-exchange,axon-dist-bench-control",
    PRIVATE_M3: "1",
    NATIVE_INSTANCES: "1",
    LEAF: { fetch: async () => new Response("leaf") },
    CONTROL: { head: async () => null },
    EXECUTION: { idFromName: (n) => n, get: () => ({ fetch: async () => new Response("exec") }) },
    ...overrides,
  };
}

// ---- A container mock: its own TCP port, a probe that can hang, lie late or reject, and deferred teardown.
// `c.starts` / `c.destroys` count real operations; `c.forwards` records each original request with the number
// of starts that had happened when it was forwarded, so the tests can tell which generation served it.
function fakeContainer(options = {}) {
  const c = {
    running: false, starts: 0, intercepts: 0, destroys: 0, probes: 0,
    forwards: [], log: [], storage: { setAlarm: async () => {} },
  };
  c.interceptOutboundHttp = async (host) => {
    c.intercepts++;
    c.log.push(["intercept", host]);
    if (options.intercept) return options.intercept(host, c.intercepts);
  };
  c.start = () => {
    if (c.running) throw new Error("already running");
    if (options.startThrows) throw new Error("provider refused start");
    c.starts++;
    c.running = true;
    c.log.push(["start"]);
  };
  c.setInactivityTimeout = async () => {
    c.log.push(["inactivity"]);
    if (options.inactivity) return options.inactivity();
  };
  c.destroy = async () => {
    c.destroys++;
    c.log.push(["destroy"]);
    if (options.destroy) return options.destroy(c);
    c.running = false;
  };
  c.getTcpPort = (port) => ({
    fetch: async (url, init) => {
      const u = new URL(url);
      if (init.method === "GET" && u.pathname === "/healthz") {
        c.probes++;
        c.log.push(["probe", port]);
        return (options.probe ?? ok)(c.probes, init.signal, port, c);
      }
      const body = init.body ? new TextDecoder().decode(init.body) : "";
      c.log.push(["forward", port]);
      c.forwards.push({ port, path: u.pathname, body, startsAtForward: c.starts });
      return (options.forward ?? (async () => new Response("forwarded")))(body, port);
    },
  });
  return c;
}

const ok = async () => new Response("ok");
const refusedProbe = async () => { throw new Error("The container is not listening in the TCP address 10.0.0.1:8090"); };
const notListening = (n) => (attempt) => (attempt <= n ? refusedProbe() : ok());
// Never answers, and honours the abort: only the attempt bound ends it.
const deafHang = () => new Promise(() => {});
// Honours the abort: it rejects as soon as the attempt is aborted.
const honourHang = (_attempt, signal) => new Promise((_resolve, reject) => signal.addEventListener("abort", () => reject(new Error("aborted"))));
// Ignores the abort and answers 200 late: the late answer must never be accepted.
const lateOk = (ms) => () => new Promise((resolve) => setTimeout(() => resolve(new Response("ok")), ms));

function door(readiness = READY) {
  return makeFrontDoor({ gate: privateRefusal, local: false, internalNativeOnly: true, endpoints: ENDPOINTS, prepareContainer, readiness });
}

function processFor(role, c, e = env(), d = door()) {
  const ctx = { container: c, exports: EXPORTS, storage: c.storage };
  return role === "coordinator" ? new d.CoordinatorContainer(ctx, e) : new d.NativeExecutor(ctx, e);
}

function call(role, { body = '{"t":1}', signal } = {}) {
  return role === "coordinator"
    ? new Request("https://coordinator/v1/queries", { method: "POST", headers: { [COORDINATOR_HEADER]: SECRET }, body, signal })
    : new Request("https://native/v3/tasks", { method: "POST", headers: { [LEAF_HEADER]: LEAF_SECRET }, body, signal });
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// ---- Admission and timeout proofs, both roles.

for (const role of ROLES) {
  test(`${role}: a readiness that never answers is a typed 503 within the overall deadline, nothing is forwarded, the container is retired`, async () => {
    const c = fakeContainer({ probe: deafHang });
    const t0 = Date.now();
    const response = await processFor(role, c).fetch(call(role));
    const elapsed = Date.now() - t0;
    assert.equal(response.status, 503);
    assert.equal(response.headers.get("retry-after"), "5");
    assert.deepEqual(await response.json(), { error: "container_not_ready" });
    assert.equal(c.forwards.length, 0, "the original request never reaches the port");
    assert.ok(c.probes >= 3, `bounded retries inside the budget (${c.probes} probes)`);
    assert.ok(elapsed >= READY.overallMs - 30 && elapsed < READY.overallMs + 250, `answered within the overall deadline (${elapsed}ms)`);
    assert.equal(c.destroys, 1, "a started container that never became ready is retired");
    assert.equal(c.running, false);
  });

  test(`${role}: overlapping cold callers share one start and one readiness; every forward waits for it`, async () => {
    const c = fakeContainer({ probe: notListening(3) });
    const p = processFor(role, c);
    const responses = await Promise.all([1, 2, 3, 4].map((i) => p.fetch(call(role, { body: `r${i}` }))));
    assert.deepEqual(responses.map((r) => r.status), [200, 200, 200, 200]);
    assert.equal(c.starts, 1, "one start for overlapping cold callers");
    assert.deepEqual(c.forwards.map((f) => f.body).sort(), ["r1", "r2", "r3", "r4"]);
    assert.ok(c.forwards.every((f) => f.startsAtForward === 1));
  });

  test(`${role}: restart after an idle stop: concurrent callers share one new start, and the readiness is probed again`, async () => {
    const c = fakeContainer();
    const d = door();
    const p = processFor(role, c, env(), d);
    assert.equal((await p.fetch(call(role, { body: "a" }))).status, 200);
    await p.alarm();
    assert.equal(c.running, false, "the idle alarm stops the container");
    const responses = await Promise.all(["b", "c", "e"].map((body) => p.fetch(call(role, { body }))));
    assert.deepEqual(responses.map((r) => r.status), [200, 200, 200]);
    assert.equal(c.starts, 2, "one new start for all three restarted callers");
    assert.equal(c.destroys, 1);
    assert.deepEqual(c.forwards.map((f) => f.startsAtForward), [1, 2, 2, 2]);
    if (role === "coordinator") assert.equal(c.intercepts, 4, "both intercepts registered before each start");
  });

  test(`${role}: a caller cancelled before admission is refused with no start, no probe and no forward`, async () => {
    const c = fakeContainer();
    const controller = new AbortController();
    controller.abort();
    const response = await processFor(role, c).fetch(call(role, { signal: controller.signal }));
    assert.equal(response.status, 499);
    assert.equal(c.starts + c.probes + c.intercepts + c.forwards.length, 0);
  });

  test(`${role}: a caller cancelled while waiting stops only itself: the shared setup, readiness and other callers are unaffected`, async () => {
    const c = fakeContainer({ probe: lateOk(100) });
    const p = processFor(role, c, env(), door(SLOW));
    const controller = new AbortController();
    const cancelled = p.fetch(call(role, { body: "A", signal: controller.signal }));
    await sleep(30);
    controller.abort();
    const cancelledResponse = await cancelled;
    assert.equal(cancelledResponse.status, 499);
    const other = await p.fetch(call(role, { body: "B" }));
    assert.equal(other.status, 200);
    assert.deepEqual(c.forwards.map((f) => f.body), ["B"], "the cancelled request is never forwarded");
    assert.equal(c.destroys, 0, "a caller's cancellation never destroys the container");
    const probesBefore = c.probes;
    assert.equal((await p.fetch(call(role, { body: "C" }))).status, 200);
    assert.equal(c.probes, probesBefore, "readiness is not poisoned: a later caller forwards without a new probe");
    assert.equal(c.starts, 1);
  });

  test(`${role}: an idle alarm never destroys a container with live admitted work`, async () => {
    const c = fakeContainer({ probe: lateOk(100) });
    const p = processFor(role, c, env(), door(SLOW));
    const admitted = p.fetch(call(role, { body: "A" }));
    await sleep(40);
    await p.alarm();
    assert.equal(c.destroys, 0, "the alarm defers while a caller is admitted");
    assert.equal((await admitted).status, 200);
    assert.deepEqual(c.forwards.map((f) => f.body), ["A"]);
  });

  test(`${role}: an idle alarm that races a new caller: the caller waits for the stop, then one new start serves every caller`, async () => {
    const c = fakeContainer({ destroy: (x) => setTimeout(() => { x.running = false; }, 80) });
    const p = processFor(role, c);
    assert.equal((await p.fetch(call(role, { body: "A" }))).status, 200);
    const alarm = p.alarm(); // the stop is in flight: `running` is still true
    const late = await Promise.all(["B", "C", "E"].map((body) => p.fetch(call(role, { body }))));
    await alarm;
    assert.deepEqual(late.map((r) => r.status), [200, 200, 200]);
    assert.equal(c.starts, 2, "one start for the callers that raced the stop");
    assert.equal(c.destroys, 1);
    assert.deepEqual(c.forwards.map((f) => f.startsAtForward), [1, 2, 2, 2], "nothing was forwarded through the retiring generation");
  });

  test(`${role}: a failed setup after a start is retired; overlapping callers all get the same typed refusal`, async () => {
    const c = fakeContainer({ probe: deafHang });
    const p = processFor(role, c);
    const responses = await Promise.all([1, 2, 3].map(() => p.fetch(call(role))));
    assert.deepEqual(await Promise.all(responses.map((r) => r.json())), [{ error: "container_not_ready" }, { error: "container_not_ready" }, { error: "container_not_ready" }]);
    assert.equal(c.starts, 1);
    assert.equal(c.destroys, 1);
    assert.equal(c.forwards.length, 0);
  });

  test(`${role}: a port error after readiness re-probes the same generation (no second start) and the request is never replayed`, async () => {
    const c = fakeContainer({ forward: async (body) => { if (body === "A") throw new Error("connection reset"); return new Response("ok"); } });
    const p = processFor(role, c);
    await assert.rejects(p.fetch(call(role, { body: "A" })));
    assert.equal((await p.fetch(call(role, { body: "B" }))).status, 200);
    assert.equal(c.starts, 1, "a broken port never starts a second container");
    assert.equal(c.probes, 2, "the generation is probed again before the next forward");
    assert.deepEqual(c.forwards.map((f) => [f.body, f.startsAtForward]), [["A", 1], ["B", 1]], "A was sent once and never replayed");
  });
}

// ---- Pre-forward setup: intercepts, start and inactivity, each bounded, each failure handled once.

test("coordinator: intercepts that hang never start a container; a late completion changes nothing and the next caller starts fresh", async () => {
  let release;
  const c = fakeContainer({
    intercept: (_host, n) => (n === 1 ? new Promise((resolve) => { release = resolve; }) : undefined),
  });
  const p = processFor("coordinator", c);
  const t0 = Date.now();
  const first = await p.fetch(call("coordinator", { body: "A" }));
  const elapsed = Date.now() - t0;
  assert.equal(first.status, 503);
  assert.deepEqual(await first.json(), { error: "container_not_ready" });
  assert.ok(elapsed < READY.overallMs + 250, `the hung intercept is bounded by the overall deadline (${elapsed}ms)`);
  assert.equal(c.starts, 0, "no start while an intercept has not completed");
  release();
  await sleep(10);
  assert.equal(c.starts, 0, "the late intercept completion starts nothing");
  assert.equal(c.forwards.length, 0);
  assert.equal((await p.fetch(call("coordinator", { body: "B" }))).status, 200);
  assert.equal(c.starts, 1);
  assert.deepEqual(c.forwards.map((f) => f.body), ["B"]);
});

test("coordinator: an intercept that rejects or is refused never starts a container and returns the typed refusal", async () => {
  const rejected = fakeContainer({ intercept: () => { throw new Error("secret provider detail"); } });
  const response = await processFor("coordinator", rejected).fetch(call("coordinator"));
  assert.equal(response.status, 503);
  assert.deepEqual(await response.json(), { error: "private_intercept_failed" });
  assert.equal(rejected.starts, 0);
  assert.equal(rejected.probes, 0);

  const missing = fakeContainer();
  const ctx = { container: missing, exports: {}, storage: missing.storage };
  const refused = await new (door().CoordinatorContainer)(ctx, env()).fetch(call("coordinator"));
  assert.deepEqual(await refused.json(), { error: "private_intercept_unavailable" });
  assert.equal(missing.starts, 0);
});

test("a start the provider refuses leaves nothing running and never probes", async () => {
  const c = fakeContainer({ startThrows: true });
  const response = await processFor("coordinator", c).fetch(call("coordinator"));
  assert.equal(response.status, 503);
  assert.deepEqual(await response.json(), { error: "container_not_ready" });
  assert.equal(c.probes, 0);
  assert.equal(c.destroys, 0, "nothing was started, so nothing is retired");
});

for (const role of ROLES) {
  test(`${role}: an inactivity setting that hangs after an actual start retires the container and forwards nothing`, async () => {
    const c = fakeContainer({ inactivity: () => new Promise(() => {}) });
    const response = await processFor(role, c).fetch(call(role));
    assert.equal(response.status, 503);
    assert.deepEqual(await response.json(), { error: "container_not_ready" });
    assert.equal(c.starts, 1);
    assert.equal(c.probes, 0, "no probe, no forward after the timeout");
    assert.equal(c.destroys, 1, "the started container is retired through the same handling");
    assert.equal(c.running, false);
    assert.equal(c.forwards.length, 0);
  });

  test(`${role}: an inactivity setting that rejects after an actual start retires the container the same way`, async () => {
    const c = fakeContainer({ inactivity: async () => { throw new Error("provider detail"); } });
    const response = await processFor(role, c).fetch(call(role));
    assert.equal(response.status, 503);
    assert.equal(c.destroys, 1);
    assert.equal(c.running, false);
    assert.equal(c.forwards.length, 0);
  });
}

// ---- Teardown: deferred, failed and hung; a retiring generation is never adopted and never forwarded.

test("deferred teardown: a late 200 from the retiring generation is never accepted while `running` is still true, and the next caller starts after the stop", async () => {
  const c = fakeContainer({
    probe: (_n, signal, port, x) => (x.starts >= 2 ? ok() : lateOk(150)()),
    destroy: (x) => setTimeout(() => { x.running = false; }, 80),
  });
  const p = processFor("coordinator", c);
  const failing = await p.fetch(call("coordinator", { body: "A" }));
  assert.equal(failing.status, 503, "the first generation never became ready");
  assert.equal(c.running, true, "destroy resolved but the container still reports running");
  const next = await p.fetch(call("coordinator", { body: "B" }));
  assert.equal(next.status, 200);
  assert.equal(c.starts, 2);
  assert.equal(c.destroys, 1);
  assert.deepEqual(c.forwards.map((f) => [f.body, f.startsAtForward]), [["B", 2]], "nothing was forwarded through the retiring generation");
});

test("a destroy that never settles keeps the generation ineligible: callers time out with the typed 503 and nothing starts", async () => {
  const c = fakeContainer({ destroy: () => new Promise(() => {}) });
  const p = processFor("coordinator", c);
  assert.equal((await p.fetch(call("coordinator", { body: "A" }))).status, 200);
  p.alarm(); // never settles: the latch stays set
  const t0 = Date.now();
  const waiting = await p.fetch(call("coordinator", { body: "B" }));
  assert.equal(waiting.status, 503);
  assert.deepEqual(await waiting.json(), { error: "container_not_ready" });
  assert.ok(Date.now() - t0 < READY.overallMs + 250, "the waiting caller is bounded by its own deadline");
  assert.equal(c.starts, 1, "no second start while the old container may still run");
  assert.deepEqual(c.forwards.map((f) => f.body), ["A"]);
});

test("a destroy that rejects leaves the generation retiring, and the next caller retires it again before any start", async () => {
  const c = fakeContainer({
    destroy: (x) => {
      if (x.destroys === 1) throw new Error("provider refused destroy");
      x.running = false;
    },
  });
  const p = processFor("coordinator", c);
  assert.equal((await p.fetch(call("coordinator", { body: "A" }))).status, 200);
  await p.alarm();
  assert.equal(c.running, true, "the failed destroy leaves the container running");
  assert.equal((await p.fetch(call("coordinator", { body: "B" }))).status, 200);
  assert.equal(c.destroys, 2, "the retry destroyed the still-running container");
  assert.equal(c.starts, 2);
  assert.deepEqual(c.forwards.map((f) => f.startsAtForward), [1, 2]);
});

test("native: a destroy that rejects is retried before any start, the same as the coordinator", async () => {
  const c = fakeContainer({
    destroy: (x) => {
      if (x.destroys === 1) throw new Error("provider refused destroy");
      x.running = false;
    },
  });
  const p = processFor("native", c);
  assert.equal((await p.fetch(call("native", { body: "A" }))).status, 200);
  await p.alarm();
  assert.equal((await p.fetch(call("native", { body: "B" }))).status, 200);
  assert.equal(c.destroys, 2);
  assert.equal(c.starts, 2);
});

// ---- Health attempts are individually bounded.

test("each health attempt is bounded even when the port ignores the abort: the whole probe stays inside the overall deadline", async () => {
  const c = fakeContainer({ probe: deafHang });
  const t0 = Date.now();
  const response = await processFor("native", c).fetch(call("native"));
  const elapsed = Date.now() - t0;
  assert.equal(response.status, 503);
  assert.ok(c.probes >= 3, `attempts are bounded by attemptMs (${c.probes})`);
  assert.ok(elapsed < READY.overallMs + 250);
});

test("a health answer that arrives after its attempt was aborted is never accepted", async () => {
  const c = fakeContainer({ probe: lateOk(60) }); // every attempt answers 200, but only after its 30 ms bound
  const response = await processFor("native", c).fetch(call("native"));
  assert.equal(response.status, 503, "no late 200 counts as readiness");
  assert.equal(c.forwards.length, 0);
});

test("a probe that honours the abort is aborted on retirement, so no attempt outlives its generation", async () => {
  const c = fakeContainer({ probe: honourHang });
  const response = await processFor("coordinator", c).fetch(call("coordinator"));
  assert.equal(response.status, 503);
  assert.equal(c.forwards.length, 0);
});

// ---- The public and default shapes, unchanged.

test("the default door (no readiness) forwards at once and never probes", async () => {
  const c = fakeContainer({ probe: deafHang });
  const d = makeFrontDoor({ gate: privateRefusal, local: false, internalNativeOnly: true, endpoints: ENDPOINTS, prepareContainer });
  const response = await new d.CoordinatorContainer({ container: c, exports: EXPORTS, storage: c.storage }, env()).fetch(call("coordinator"));
  assert.equal(response.status, 200);
  assert.equal(c.probes, 0);
  assert.equal(c.forwards.length, 1);
});

test("the invalid and unauthenticated requests never start, probe, intercept or reach a Durable Object", async () => {
  const c = fakeContainer();
  let lookups = 0;
  const e = env({ EXECUTION: { idFromName: (n) => { lookups++; return n; }, get: () => { lookups++; return { fetch: async () => new Response("exec") }; } } });
  const d = door();
  const cases = [
    [new Request("https://door/v1/queries", { method: "POST", headers: { [COORDINATOR_HEADER]: SECRET }, body: "{not json" }), 400],
    [new Request("https://door/v1/queries", { method: "POST", headers: { [COORDINATOR_HEADER]: SECRET }, body: '{"execution_id":"bad id"}' }), 400],
    [new Request("https://door/v1/queries", { method: "POST", body: '{"execution_id":"ok"}' }), 401],
    [new Request("https://door/v1/queries", { method: "GET", headers: { [COORDINATOR_HEADER]: SECRET } }), 405],
  ];
  for (const [request, status] of cases) assert.equal((await d.handler.fetch(request, e)).status, status, request.url);
  assert.equal(lookups, 0, "no Durable Object lookup for an invalid request");
  assert.equal(c.starts + c.probes + c.intercepts, 0);
  assert.equal((await processFor("native", c, e, d).fetch(new Request("https://native/v3/tasks", { method: "POST", body: "{}" }))).status, 401);
  assert.equal(c.starts + c.probes + c.intercepts, 0, "an unauthenticated native call starts nothing");
  assert.equal((await d.handler.fetch(new Request("https://door/healthz"), e)).status, 200);
  assert.equal(c.starts + c.probes + c.intercepts, 0, "Worker liveness never cold-starts or probes a container");
});

test("the private door's readiness is one overall deadline, derived from the operator budget with two hop headrooms", () => {
  assert.equal(OPERATOR_BUDGET_MS, 60000);
  assert.equal(HOP_HEADROOM_MS, 5000);
  assert.equal(PRIVATE_READINESS.overallMs, OPERATOR_BUDGET_MS - 2 * HOP_HEADROOM_MS);
  assert.equal(PRIVATE_READINESS.path, "/healthz");
  assert.ok(PRIVATE_READINESS.attemptMs > 0 && PRIVATE_READINESS.attemptMs <= PRIVATE_READINESS.overallMs);
  assert.ok(PRIVATE_READINESS.intervalMs > 0 && PRIVATE_READINESS.intervalMs <= PRIVATE_READINESS.attemptMs);
  assert.ok(PRIVATE_READINESS.stopPollMs > 0 && PRIVATE_READINESS.stopBoundMs > PRIVATE_READINESS.stopPollMs);
});
