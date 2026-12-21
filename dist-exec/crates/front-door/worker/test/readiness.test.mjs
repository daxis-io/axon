// Real-port readiness (opt-in, private door). Mocks only: nothing here touches a provider.
//
// Proven here, for the coordinator and the native executor where it applies:
//  - admission: a generation is dispatched to only after its own port answers GET /healthz, and the original
//    request is dispatched at most once, never replayed;
//  - one absolute per-caller cutoff covers setup, health, teardown waits and the final synchronous check;
//  - provider setup mutations are serial: a pending registration or inactivity call fences the next generation,
//    an abandoned generation's queued work is skipped, and no start happens behind a pending mutation;
//  - retirement is fenced before destroy, waits for every dispatched forward on the generation, and a late
//    health answer from a retired attempt is never accepted;
//  - cancellation is honoured only before dispatch (499). After dispatch the caller's abort neither cancels the
//    application request nor invalidates readiness or retires the container;
//  - overlapping and restarted callers share one start; the idle alarm defers while any caller is admitted.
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
const { PRIVATE_READINESS, privateDoor, privateReadinessDiagnostics } = await import("../src/private.js");
hooks.deregister();
const { COORDINATOR_HEADER, LEAF_HEADER } = await import("../src/lib.js");
const { createReadinessGate } = await import("../src/readiness.js");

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
    NATIVE_EXECUTOR: { idFromName: (n) => n, get: () => ({ fetch: async () => new Response("native") }) },
    LEAF: { fetch: async () => new Response("leaf") },
    CONTROL: { head: async () => null },
    EXECUTION: { idFromName: (n) => n, get: () => ({ fetch: async () => new Response("exec") }) },
    ...overrides,
  };
}

// ---- A container mock: a TCP port that can hang, lie late or reject, provider mutations that can be held
// open, and deferred teardown. `c.forwards` records each dispatched application request with the number of
// starts that had happened at dispatch; `c.attemptSignals` records every health attempt's AbortSignal.
function fakeContainer(options = {}) {
  const c = {
    running: false, starts: 0, intercepts: 0, destroys: 0, probes: 0,
    forwards: [], attemptSignals: [], log: [], storage: { setAlarm: async () => {} },
  };
  c.interceptOutboundHttp = async (host) => {
    c.intercepts++;
    c.log.push(["intercept", c.intercepts]);
    if (options.intercept) return options.intercept(host, c.intercepts);
  };
  c.start = () => {
    if (c.running) throw new Error("already running");
    if (options.startThrows) throw new Error("provider refused start");
    c.starts++;
    c.running = true;
    c.log.push(["start", c.starts]);
  };
  c.setInactivityTimeout = async () => {
    c.log.push(["inactivity"]);
    if (options.inactivity) return options.inactivity();
  };
  c.destroy = async () => {
    c.destroys++;
    c.log.push(["destroy", c.destroys]);
    if (options.destroy) return options.destroy(c);
    c.running = false;
  };
  c.getTcpPort = (port) => ({
    fetch: async (url, init) => {
      const u = new URL(url);
      if (init.method === "GET" && u.pathname === "/healthz") {
        c.probes++;
        c.attemptSignals.push(init.signal);
        c.log.push(["probe", c.probes]);
        return (options.probe ?? ok)(c.probes, init.signal, port, c);
      }
      const body = init.body ? new TextDecoder().decode(init.body) : "";
      const record = { port, body, startsAtForward: c.starts, settled: false };
      c.forwards.push(record);
      c.log.push(["forward", body]);
      const answer = options.forward ? options.forward(body, port, c) : new Response(null, { status: 200 });
      return Promise.resolve(answer).finally(() => { record.settled = true; });
    },
  });
  return c;
}

const ok = async () => new Response("ok");
const refusedProbe = async () => { throw new Error("The container is not listening in the TCP address 10.0.0.1:8090"); };
const notListening = (n) => (attempt) => (attempt <= n ? refusedProbe() : ok());
// Never answers, and ignores the abort: only the attempt bound ends it.
const deafHang = () => new Promise(() => {});
// Ignores the abort and answers 200 late: the late answer must never be accepted.
const lateOk = (ms) => () => new Promise((resolve) => setTimeout(() => resolve(new Response("ok")), ms));

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => { resolve = res; reject = rej; });
  return { promise, resolve, reject };
}

async function waitFor(predicate, ms = 3000) {
  const until = Date.now() + ms;
  while (!predicate()) {
    if (Date.now() > until) throw new Error("condition not reached in time");
    await new Promise((resolve) => setTimeout(resolve, 2));
  }
}

function door(readiness = READY) {
  return makeFrontDoor({
    gate: privateRefusal, local: false, internalNativeOnly: true, endpoints: ENDPOINTS, prepareContainer, readiness,
    readinessDiagnostics: privateReadinessDiagnostics,
  });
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

function warmCoordinatorGate(c) {
  return createReadinessGate({
    container: c, port: 8090, path: SLOW.path, settings: SLOW,
    prepare: () => assert.fail("alarm must not prepare a container"),
    startContainer: () => assert.fail("alarm must not start a container"),
    idleTimeoutMs: 60000,
    startRecord: { storage: c.storage, fingerprint: "private-v1" },
  });
}

test("an idle alarm awaits adoption of a running coordinator and leaves a stopped one alone", async () => {
  const health = deferred();
  const probing = deferred();
  const c = fakeContainer({ probe: () => { probing.resolve(); return health.promise; } });
  const gate = warmCoordinatorGate(c);
  assert.equal(await gate.alarm(), "settled");
  assert.deepEqual(c.log, []);

  c.running = true;
  let settled = false;
  const alarm = gate.alarm().then((result) => { settled = true; return result; });
  await Promise.race([probing.promise, alarm]);
  assert.equal(settled, false, "the initiating alarm waits for the adoption probe");
  assert.equal(await gate.alarm(), "busy", "only an overlapping alarm reports busy");
  health.resolve(new Response("ok"));
  assert.equal(await alarm, "settled");
  assert.deepEqual(c.log, [["inactivity"], ["probe", 1]]);
  assert.equal(c.running, true);
  c.running = false;
  assert.equal(await gate.alarm(), "settled");
  assert.deepEqual(c.log, [["inactivity"], ["probe", 1]]);
});

test("idle adoption does not probe a coordinator that stops while inactivity setup is pending", async () => {
  const inactivity = deferred();
  const configuring = deferred();
  const c = fakeContainer({ inactivity: () => { configuring.resolve(); return inactivity.promise; } });
  c.running = true;
  const alarm = warmCoordinatorGate(c).alarm();
  await Promise.race([configuring.promise, alarm]);
  c.running = false;
  inactivity.resolve();
  assert.equal(await alarm, "settled");
  assert.deepEqual(c.log, [["inactivity"]]);
});

test("a stopped coordinator stays fenced until its pending destroy settles", { timeout: 5000 }, async () => {
  const destroying = deferred();
  const destroyed = deferred();
  const c = fakeContainer({
    inactivity: () => {
      if (c.starts === 0) throw new Error("adopted coordinator inactivity setup failed");
    },
    destroy: async () => {
      c.running = false;
      destroying.resolve();
      await destroyed.promise;
    },
  });
  const gate = createReadinessGate({
    container: c, port: 8090, path: SLOW.path, settings: { ...SLOW, stopBoundMs: 30 },
    prepare: () => null,
    startContainer: c.start,
    idleTimeoutMs: 60000,
    startRecord: {
      storage: { ...c.storage, put: async () => {}, sync: async () => {}, kv: { put() {} } },
      fingerprint: "private-v1",
    },
  });
  assert.equal(await gate.alarm(), "settled");
  assert.deepEqual(c.log, [], "a stopped coordinator without a fence needs no cleanup");

  c.running = true;
  const cleanupError = /private coordinator cleanup did not complete/;
  const firstAlarm = assert.rejects(gate.alarm(), cleanupError);
  await destroying.promise;
  assert.equal(c.running, false, "the provider reports stopped before destroy settles");
  await Promise.all([firstAlarm, assert.rejects(gate.alarm(), cleanupError)]);
  assert.deepEqual(c.log, [["inactivity"], ["probe", 1], ["destroy", 1]],
    "alarms join the existing destroy without re-probing, re-starting or destroying again");

  const finalAlarm = gate.alarm();
  const ticket = gate.enter();
  const admission = gate.admit(ticket);
  await Promise.resolve();
  assert.equal(c.starts, 0, "admission also waits for the pending destroy");
  destroyed.resolve();
  assert.equal(await finalAlarm, "settled");
  const { generation } = await admission;
  gate.leave();
  assert.ok(generation, "successful destroy released the fence for cold admission");
  assert.equal(c.starts, 1);
  assert.equal(c.probes, 2);
  assert.equal(c.destroys, 1);
});

test("a refused commit cannot authorize a coordinator that survives retirement", async () => {
  const release = deferred();
  const c = fakeContainer({ destroy: async () => { throw new Error("destroy failed"); } });
  let stored;
  let outstandingWrite;
  const storage = {
    get: async () => stored,
    put: async (_key, record) => {
      if (record.state === "committed") {
        outstandingWrite = release.promise.then(() => { stored = record; });
        await outstandingWrite;
      } else {
        stored = record;
      }
    },
    setAlarm: c.storage.setAlarm,
    sync: async () => { c.log.push(["sync", stored.state]); },
    kv: { put() { throw new Error("synchronous commit failed"); } },
  };
  const makeGate = () => createReadinessGate({
    container: c, port: 8090, path: READY.path, settings: READY,
    prepare: () => null, startContainer: c.start, idleTimeoutMs: 60000,
    startRecord: { storage, fingerprint: "private-v1" },
  });
  const gate = makeGate();
  const cold = await gate.admit(gate.enter());
  gate.leave();
  assert.equal((await cold.refusal.json()).error, "start_record_unavailable");
  assert.deepEqual(c.log.slice(0, 4), [["sync", "pending"], ["start", 1], ["inactivity"], ["probe", 1]]);
  assert.equal(c.running, true);
  await assert.rejects(gate.alarm(), /private coordinator cleanup did not complete/);
  assert.ok(c.destroys >= 1);

  release.resolve();
  await outstandingWrite;
  const replacement = makeGate();
  const warm = await replacement.admit(replacement.enter());
  replacement.leave();
  assert.equal(warm.refusal?.status, 503, "late storage completion must not authorize a replacement DO");
  assert.equal((await warm.refusal.json()).error, "container_config_stale");
  assert.deepEqual(stored, { state: "pending" });
  assert.equal(c.starts, 1);
});

// ---- Admission and timeout: both roles.

for (const role of ROLES) {
  test(`${role}: a readiness that never answers is a typed 503 by the cutoff; every attempt is aborted; nothing dispatched; the container is retired`, async () => {
    const c = fakeContainer({ probe: deafHang });
    const t0 = Date.now();
    const response = await processFor(role, c).fetch(call(role));
    const elapsed = Date.now() - t0;
    assert.equal(response.status, 503);
    assert.equal(response.headers.get("retry-after"), "5");
    assert.deepEqual(await response.json(), { error: "container_not_ready" });
    assert.ok(elapsed >= READY.overallMs - 60 && elapsed < READY.overallMs + 250, `answered by the cutoff (${elapsed}ms)`);
    assert.equal(c.forwards.length, 0, "the original request is never dispatched");
    assert.ok(c.probes >= 3, `bounded attempts (${c.probes})`);
    await waitFor(() => c.destroys === 1 && c.running === false);
    assert.ok(c.attemptSignals.every((signal) => signal.aborted), "every attempt's signal was aborted");
  });

  test(`${role}: a late 200 from an aborted attempt never makes the generation ready`, async () => {
    const c = fakeContainer({
      probe: (_attempt, signal) => new Promise((resolve) => {
        signal.addEventListener("abort", () => resolve(new Response("ok")), { once: true });
      }),
    });
    const response = await processFor(role, c).fetch(call(role));
    assert.equal(response.status, 503);
    await sleep(100);
    assert.equal(c.forwards.length, 0, "no late answer ever dispatches");
  });

  test(`${role}: overlapping cold callers share one start and one readiness; every dispatch waits for it`, async () => {
    const c = fakeContainer({ probe: notListening(3) });
    const p = processFor(role, c);
    const responses = await Promise.all([1, 2, 3, 4].map((i) => p.fetch(call(role, { body: `r${i}` }))));
    assert.deepEqual(responses.map((r) => r.status), [200, 200, 200, 200]);
    assert.equal(c.starts, 1);
    assert.deepEqual(c.forwards.map((f) => f.body).sort(), ["r1", "r2", "r3", "r4"]);
    assert.ok(c.forwards.every((f) => f.startsAtForward === 1));
  });

  test(`${role}: restart after an idle stop: concurrent callers share one new start and the readiness is probed again`, async () => {
    const c = fakeContainer();
    const p = processFor(role, c);
    assert.equal((await p.fetch(call(role, { body: "a" }))).status, 200);
    await p.alarm();
    assert.equal(c.running, false, "the idle alarm stopped the container");
    const responses = await Promise.all(["b", "c", "e"].map((body) => p.fetch(call(role, { body }))));
    assert.deepEqual(responses.map((r) => r.status), [200, 200, 200]);
    assert.equal(c.starts, 2, "one new start for all three restarted callers");
    assert.deepEqual(c.forwards.map((f) => f.startsAtForward), [1, 2, 2, 2]);
    assert.equal(c.probes, 2, "the new generation was probed before its first dispatch");
  });

  test(`${role}: a caller cancelled before admission gets 499 and nothing is started, probed or dispatched`, async () => {
    const c = fakeContainer();
    const controller = new AbortController();
    controller.abort();
    const response = await processFor(role, c).fetch(call(role, { signal: controller.signal }));
    assert.equal(response.status, 499);
    assert.equal(c.starts + c.probes + c.intercepts + c.forwards.length, 0);
  });

  test(`${role}: a caller cancelled while waiting for readiness gets 499 before dispatch; the shared probe is not aborted; others and later callers are unaffected`, async () => {
    const c = fakeContainer({ probe: lateOk(100) });
    const p = processFor(role, c, env(), door(SLOW));
    const controller = new AbortController();
    const cancelled = p.fetch(call(role, { body: "A", signal: controller.signal }));
    await sleep(30);
    controller.abort();
    assert.equal((await cancelled).status, 499);
    assert.equal((await p.fetch(call(role, { body: "B" }))).status, 200);
    assert.equal(c.attemptSignals[0].aborted, false, "the caller's cancellation never aborted the shared probe");
    const probesBefore = c.probes;
    assert.equal((await p.fetch(call(role, { body: "C" }))).status, 200);
    assert.equal(c.probes, probesBefore, "readiness was not poisoned: no re-probe for the later caller");
    assert.deepEqual(c.forwards.map((f) => f.body), ["B", "C"], "the cancelled caller was never dispatched");
    assert.equal(c.destroys, 0);
    assert.equal(c.starts, 1);
  });

  test(`${role}: an idle alarm defers while a caller is admitted; the admitted caller completes without a destroy`, async () => {
    const c = fakeContainer({ probe: lateOk(100) });
    const p = processFor(role, c, env(), door(SLOW));
    const admittedCall = p.fetch(call(role, { body: "A" }));
    await sleep(40);
    await p.alarm();
    assert.equal(c.destroys, 0, "the alarm deferred while a caller was admitted");
    assert.equal((await admittedCall).status, 200);
    assert.deepEqual(c.forwards.map((f) => f.body), ["A"]);
  });

  test(`${role}: an idle alarm racing a new caller: the stop is deferred (running still true), then one new start serves every caller`, async () => {
    const c = fakeContainer({ destroy: (x) => setTimeout(() => { x.running = false; }, 80) });
    const p = processFor(role, c);
    assert.equal((await p.fetch(call(role, { body: "A" }))).status, 200);
    const alarm = p.alarm();
    const late = await Promise.all(["B", "C", "E"].map((body) => p.fetch(call(role, { body }))));
    await alarm;
    assert.deepEqual(late.map((r) => r.status), [200, 200, 200]);
    assert.equal(c.starts, 2, "one start for the callers that raced the stop");
    assert.equal(c.destroys, 1);
    assert.deepEqual(c.forwards.map((f) => f.startsAtForward), [1, 2, 2, 2], "nothing dispatched through the old generation");
  });

  test(`${role}: a failed setup after a start is retired; overlapping callers get the same typed refusal and nothing dispatches`, async () => {
    const c = fakeContainer({ probe: deafHang });
    const p = processFor(role, c);
    const responses = await Promise.all([1, 2, 3].map(() => p.fetch(call(role))));
    assert.deepEqual(await Promise.all(responses.map((r) => r.json())), [{ error: "container_not_ready" }, { error: "container_not_ready" }, { error: "container_not_ready" }]);
    assert.equal(c.starts, 1);
    await waitFor(() => c.destroys === 1);
    assert.equal(c.forwards.length, 0);
  });
}

// ---- Provider setup mutations: serial, fenced, and skipped once abandoned. Coordinator intercepts; both roles'
// inactivity.

test("coordinator: a registration that hangs fences the next generation; the abandoned generation's queued work never registers", async () => {
  let release;
  const c = fakeContainer({
    intercept: (_host, n) => (n === 1 ? new Promise((resolve) => { release = resolve; }) : undefined),
  });
  const p = processFor("coordinator", c);
  const first = await p.fetch(call("coordinator", { body: "A" }));
  assert.deepEqual(await first.json(), { error: "container_not_ready" });
  assert.equal(c.starts, 0, "no start while a registration is pending");

  // The next caller arrives while the old registration is still pending: it is fenced and refused at its cutoff.
  const second = await p.fetch(call("coordinator", { body: "B" }));
  assert.equal(second.status, 503);
  assert.equal(c.intercepts, 1, "no registration for the new generation while the old one is pending");

  release(); // the old registration completes (its second intercept runs); the abandoned generation starts nothing
  await waitFor(() => c.intercepts === 2);
  await sleep(20);
  assert.equal(c.starts, 0, "the late old registration did not start anything");
  assert.equal(c.intercepts, 2, "the abandoned generation's queued registration was skipped");

  const third = await p.fetch(call("coordinator", { body: "C" }));
  assert.equal(third.status, 200);
  assert.equal(c.starts, 1);
  assert.deepEqual(c.forwards.map((f) => f.body), ["C"]);
  const startAt = c.log.findIndex((x) => x[0] === "start");
  assert.equal(c.log.slice(0, startAt).filter((x) => x[0] === "intercept").length, 4, "both generations' registrations precede the one start");
});

test("coordinator: intercepts that reject never start a container and return the typed refusal", async () => {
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
  assert.equal(c.destroys, 0, "nothing started, so nothing is retired");
});

for (const role of ROLES) {
  test(`${role}: an inactivity call that hangs after a start retires the container; the next caller stays fenced until that call settles`, async () => {
    let release;
    const c = fakeContainer({ inactivity: () => (c.starts === 1 ? new Promise((resolve) => { release = resolve; }) : undefined) });
    const p = processFor(role, c);
    assert.equal((await p.fetch(call(role, { body: "A" }))).status, 503);
    assert.equal(c.starts, 1);
    assert.equal(c.probes, 0, "no probe and no dispatch after the timeout");
    await waitFor(() => c.destroys === 1 && c.running === false);

    assert.equal((await p.fetch(call(role, { body: "B" }))).status, 503, "fenced behind the pending inactivity call");
    assert.equal(c.starts, 1, "no start behind a pending mutation");

    release();
    assert.equal((await p.fetch(call(role, { body: "C" }))).status, 200);
    assert.equal(c.starts, 2);
    assert.deepEqual(c.forwards.map((f) => f.body), ["C"]);
  });

  test(`${role}: an inactivity call that rejects after a start retires the container and dispatches nothing`, async () => {
    const c = fakeContainer({ inactivity: async () => { throw new Error("provider detail"); } });
    const response = await processFor(role, c).fetch(call(role));
    assert.equal(response.status, 503);
    await waitFor(() => c.destroys === 1 && c.running === false);
    assert.equal(c.forwards.length, 0);
  });
}

// ---- Re-probe failure, in-flight forwards, and retirement fencing.

test("re-probe failure blocks new dispatches at once and destroys only after every in-flight forward on that generation settles", async (t) => {
  const output = captureDiagnostics(t);
  const aForward = deferred();
  let probesFail = false;
  const c = fakeContainer({
    probe: () => (probesFail ? refusedProbe() : ok()),
    forward: (body) => {
      if (body === "A") return aForward.promise;
      if (body === "B") throw new Error("connection reset");
      return new Response(null, { status: 200 });
    },
  });
  const p = processFor("coordinator", c, env(DIAGNOSTICS_ON));
  assert.equal((await p.fetch(call("coordinator", { body: "W" }))).status, 200, "readiness established");

  const a = p.fetch(call("coordinator", { body: "A" })); // dispatched, still in flight
  await waitFor(() => c.forwards.some((f) => f.body === "A"));
  await assert.rejects(p.fetch(call("coordinator", { body: "B" })), /connection reset/); // port error after readiness

  probesFail = true;
  const cRes = await p.fetch(call("coordinator", { body: "C" })); // re-probe fails
  assert.equal(cRes.status, 503);
  assert.equal(c.destroys, 0, "no destroy while A is in flight");
  const dRes = await p.fetch(call("coordinator", { body: "D" })); // arrives while retiring
  assert.equal(dRes.status, 503);
  assert.equal(c.destroys, 0, "still no destroy while A is in flight");
  assert.deepEqual(c.forwards.map((f) => f.body), ["W", "A", "B"], "no dispatch for C or D");
  const events = output.map(([event]) => event);
  for (const [stage, category, request] of [
    ["dispatch", "invalidated", 3], ["setup", "reprobe", 4], ["listener", "port_failed", 4],
    ["admission", "retirement_timeout", 5],
  ]) {
    assert.equal(events.filter((e) => e.stage === stage && e.category === category && e.request === request &&
      e.generation === 1).length, 1, category);
  }

  aForward.resolve(new Response("A-done"));
  const aRes = await a;
  assert.equal(aRes.status, 200, "A keeps the response it was dispatched for");
  assert.equal(await aRes.text(), "A-done");
  await waitFor(() => c.destroys === 1 && c.running === false);
});

test("a caller waiting on a retirement is bounded by its own absolute cutoff, even while forwards are still in flight", async () => {
  const never = deferred();
  let probesFail = false;
  const c = fakeContainer({
    probe: () => (probesFail ? refusedProbe() : ok()),
    forward: (body) => {
      if (body === "A") return never.promise;
      if (body === "B") throw new Error("connection reset");
      return new Response(null, { status: 200 });
    },
  });
  const p = processFor("native", c);
  assert.equal((await p.fetch(call("native", { body: "W" }))).status, 200);
  p.fetch(call("native", { body: "A" })); // dispatched, never settles until released below
  await waitFor(() => c.forwards.some((f) => f.body === "A"));
  await assert.rejects(p.fetch(call("native", { body: "B" })), /connection reset/); // port error: unverified
  probesFail = true;
  // The re-probe fails, so the generation is retired while A is still in flight.
  assert.equal((await p.fetch(call("native", { body: "C" }))).status, 503);
  const t0 = Date.now();
  const late = await p.fetch(call("native", { body: "D" }));
  const elapsed = Date.now() - t0;
  assert.equal(late.status, 503);
  assert.ok(elapsed <= READY.overallMs + 100, `D waited no longer than its own cutoff (${elapsed}ms)`);
  assert.equal(c.destroys, 0);
  never.resolve(new Response(null, { status: 200 }));
  await waitFor(() => c.destroys === 1);
});

test("a destroy that rejects is retried by the next caller before any start", async () => {
  const c = fakeContainer({
    destroy: (x) => {
      if (x.destroys === 1) throw new Error("provider refused destroy");
      x.running = false;
    },
  });
  const p = processFor("coordinator", c);
  assert.equal((await p.fetch(call("coordinator", { body: "A" }))).status, 200);
  await p.alarm();
  assert.equal(c.running, true, "the failed destroy left the container running");
  assert.equal((await p.fetch(call("coordinator", { body: "B" }))).status, 200);
  assert.equal(c.destroys, 2, "the retry destroyed the still-running container");
  assert.equal(c.starts, 2);
  assert.deepEqual(c.forwards.map((f) => f.startsAtForward), [1, 2]);
});

test("a destroy that never settles keeps every later caller at the typed 503 until its cutoff, and nothing starts", async () => {
  const c = fakeContainer({ destroy: () => new Promise(() => {}) });
  const p = processFor("coordinator", c);
  assert.equal((await p.fetch(call("coordinator", { body: "A" }))).status, 200);
  p.alarm(); // never settles: the latch stays set
  const t0 = Date.now();
  const waiting = await p.fetch(call("coordinator", { body: "B" }));
  assert.equal(waiting.status, 503);
  assert.deepEqual(await waiting.json(), { error: "container_not_ready" });
  assert.ok(Date.now() - t0 < READY.overallMs + 250, "bounded by the caller's own cutoff");
  assert.equal(c.starts, 1, "no second start while the old container may still run");
  assert.deepEqual(c.forwards.map((f) => f.body), ["A"]);
});

test("deferred teardown: a late 200 from the retiring generation is never accepted while `running` is still true; the next caller starts after the stop", async () => {
  const c = fakeContainer({
    probe: (_n, _signal, _port, x) => (x.starts >= 2 ? ok() : lateOk(150)()),
    destroy: (x) => setTimeout(() => { x.running = false; }, 80),
  });
  const p = processFor("coordinator", c);
  assert.equal((await p.fetch(call("coordinator", { body: "A" }))).status, 503, "the first generation never became ready");
  await waitFor(() => c.destroys === 1); // the stop is in flight; `running` clears 80 ms after destroy resolves
  assert.equal(c.running, true, "destroy resolved but the container still reports running");
  const next = await p.fetch(call("coordinator", { body: "B" }));
  assert.equal(next.status, 200);
  assert.equal(c.starts, 2);
  assert.deepEqual(c.forwards.map((f) => [f.body, f.startsAtForward]), [["B", 2]], "nothing dispatched through the retiring generation");
});

// ---- Cancellation after dispatch: no 499, no invalidation, no replay.

test("after dispatch, the caller's abort does not cancel the application request: the caller keeps its response and readiness stays intact", async () => {
  const aForward = deferred();
  const c = fakeContainer({ forward: (body) => (body === "A" ? aForward.promise : new Response(null, { status: 200 })) });
  const p = processFor("coordinator", c);
  assert.equal((await p.fetch(call("coordinator", { body: "W" }))).status, 200);
  const controller = new AbortController();
  const a = p.fetch(call("coordinator", { body: "A", signal: controller.signal }));
  await waitFor(() => c.forwards.some((f) => f.body === "A"));
  controller.abort(); // after dispatch
  aForward.resolve(new Response("A-done"));
  const aRes = await a;
  assert.equal(aRes.status, 200, "no 499 after dispatch");
  assert.equal(await aRes.text(), "A-done");
  const probesBefore = c.probes;
  assert.equal((await p.fetch(call("coordinator", { body: "B" }))).status, 200);
  assert.equal(c.probes, probesBefore, "readiness was not invalidated by the caller's cancellation");
  assert.equal(c.destroys, 0, "the container was not retired by the caller's cancellation");
  assert.deepEqual(c.forwards.map((f) => f.body), ["W", "A", "B"], "A was dispatched once and never replayed");
});

test("after dispatch, a failed forward is surfaced as before, is never replayed, and does not invalidate readiness when the caller cancelled", async () => {
  const aForward = deferred();
  const c = fakeContainer({ forward: (body) => (body === "A" ? aForward.promise : new Response(null, { status: 200 })) });
  const p = processFor("coordinator", c);
  assert.equal((await p.fetch(call("coordinator", { body: "W" }))).status, 200);
  const controller = new AbortController();
  const a = p.fetch(call("coordinator", { body: "A", signal: controller.signal }));
  await waitFor(() => c.forwards.some((f) => f.body === "A"));
  controller.abort();
  aForward.reject(new Error("transport ambiguous"));
  await assert.rejects(a, /transport ambiguous/);
  const probesBefore = c.probes;
  assert.equal((await p.fetch(call("coordinator", { body: "B" }))).status, 200);
  assert.equal(c.probes, probesBefore, "no re-probe: the caller's cancellation did not invalidate readiness");
  assert.equal(c.forwards.filter((f) => f.body === "A").length, 1, "A was dispatched exactly once");
});

test("pre-dispatch cancellation on a ready generation returns 499 and dispatches nothing", async () => {
  const c = fakeContainer();
  const p = processFor("coordinator", c);
  assert.equal((await p.fetch(call("coordinator", { body: "W" }))).status, 200);
  const controller = new AbortController();
  controller.abort();
  assert.equal((await p.fetch(call("coordinator", { body: "A", signal: controller.signal }))).status, 499);
  assert.deepEqual(c.forwards.map((f) => f.body), ["W"]);
});

// ---- Configuration and the unchanged public/default shapes.

test("the private readiness budget is 10 s per role, and two roles in series fit inside the 60 s operator budget", () => {
  assert.equal(PRIVATE_READINESS.overallMs, 10000);
  assert.ok(2 * PRIVATE_READINESS.overallMs <= 60000, "serial coordinator and native readiness fit the W1 operator budget");
  assert.equal(PRIVATE_READINESS.path, "/healthz");
  assert.ok(PRIVATE_READINESS.attemptMs > 0 && PRIVATE_READINESS.attemptMs <= PRIVATE_READINESS.overallMs);
  assert.ok(PRIVATE_READINESS.intervalMs > 0 && PRIVATE_READINESS.intervalMs <= PRIVATE_READINESS.attemptMs);
  assert.ok(PRIVATE_READINESS.stopBoundMs > PRIVATE_READINESS.stopPollMs);
});

test("the default door (no readiness) dispatches at once and never probes", async () => {
  const c = fakeContainer({ probe: deafHang });
  const d = makeFrontDoor({ gate: privateRefusal, local: false, internalNativeOnly: true, endpoints: ENDPOINTS, prepareContainer });
  const response = await new d.CoordinatorContainer({ container: c, exports: EXPORTS, storage: c.storage }, env()).fetch(call("coordinator"));
  assert.equal(response.status, 200);
  assert.equal(c.probes, 0);
  assert.equal(c.forwards.length, 1);
});

test("invalid and unauthenticated requests never start, probe, intercept or reach a Durable Object", async () => {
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

// ---- Response lifecycle: a streamed response keeps its admission lease and its in-flight lease until the body
// reaches EOF, fails to read, or is cancelled. Each lease is released exactly once. Mocks only.

// A controllable upstream body: the test enqueues, closes, errors or observes cancel and pulls.
function upstreamBody() {
  const u = { controller: null, pulls: 0, cancelled: undefined };
  u.body = new ReadableStream({
    start(controller) { u.controller = controller; },
    pull() { u.pulls++; },
    cancel(reason) { u.cancelled = reason ?? true; },
  }, { highWaterMark: 0 });
  return u;
}

// Counts storage writes: every lease release refreshes the idle alarm exactly once.
function countingStorage(c) {
  c.alarmWrites = 0;
  c.storage.setAlarm = async () => { c.alarmWrites++; };
  return c;
}

const streamedResponse = (u) => new Response(u.body, { status: 201, statusText: "Created", headers: { "x-upstream": "kept" } });

test("a streamed response keeps status and headers, and ordinary retirement waits for the body to reach EOF", async () => {
  const u = upstreamBody();
  const c = countingStorage(fakeContainer({ forward: (body) => (body === "S" ? streamedResponse(u) : new Response(null, { status: 200 })) }));
  const p = processFor("coordinator", c);
  const streamed = await p.fetch(call("coordinator", { body: "S" }));
  assert.equal(streamed.status, 201);
  assert.equal(streamed.statusText, "Created");
  assert.equal(streamed.headers.get("x-upstream"), "kept");
  assert.equal(c.forwards.length, 1, "one application fetch");
  assert.equal(u.pulls, 0, "headers resolved, nothing read yet: no read-ahead");
  const reader = streamed.body.getReader();
  const first = reader.read();
  await sleep(5);
  assert.equal(u.pulls, 1, "one upstream pull per consumer read (backpressure)");
  u.controller.enqueue(new TextEncoder().encode("chunk-1"));
  assert.equal(new TextDecoder().decode((await first).value), "chunk-1");

  await p.alarm(); // ordinary retirement while the body is pending: deferred by the admitted caller
  assert.equal(c.destroys, 0, "the stream is still being consumed");
  const pending = reader.read();
  u.controller.close();
  assert.equal((await pending).done, true);
  await p.alarm();
  assert.equal(c.destroys, 1, "after EOF the admission is released and retirement proceeds");
});

test("EOF releases the lease exactly once; a later consumer cancel releases nothing again", async () => {
  const u = upstreamBody();
  const c = countingStorage(fakeContainer({ forward: () => streamedResponse(u) }));
  const p = processFor("coordinator", c);
  const streamed = await p.fetch(call("coordinator"));
  const reader = streamed.body.getReader();
  const before = c.alarmWrites;
  const read = reader.read();
  u.controller.close();
  assert.equal((await read).done, true);
  assert.equal(c.alarmWrites, before + 1, "exactly one release at EOF");
  await reader.cancel();
  assert.equal(c.alarmWrites, before + 1, "no second release");
  assert.equal(u.cancelled, undefined, "the closed upstream was not cancelled again");
  await p.alarm();
  assert.equal(c.destroys, 1);
});

test("a read error mid-body surfaces to the consumer and releases the lease exactly once", async () => {
  const u = upstreamBody();
  const c = countingStorage(fakeContainer({ forward: () => streamedResponse(u) }));
  const p = processFor("coordinator", c);
  const streamed = await p.fetch(call("coordinator"));
  const reader = streamed.body.getReader();
  const before = c.alarmWrites;
  const read = reader.read();
  u.controller.error(new Error("upstream reset"));
  await assert.rejects(read, /upstream reset/);
  assert.equal(c.alarmWrites, before + 1, "exactly one release on the read error");
  await p.alarm();
  assert.equal(c.destroys, 1, "retirement proceeds after the error");
});

test("a consumer cancel cancels the upstream body and releases the lease exactly once", async () => {
  const u = upstreamBody();
  const c = countingStorage(fakeContainer({ forward: () => streamedResponse(u) }));
  const p = processFor("coordinator", c);
  const streamed = await p.fetch(call("coordinator"));
  const reader = streamed.body.getReader();
  const before = c.alarmWrites;
  await reader.cancel("client gone");
  assert.equal(u.cancelled, "client gone", "the upstream body saw the cancel");
  assert.equal(c.alarmWrites, before + 1, "exactly one release on cancel");
  await reader.cancel("again");
  assert.equal(c.alarmWrites, before + 1, "no second release");
  await p.alarm();
  assert.equal(c.destroys, 1);
});

test("a bodyless response is released at once: status and headers kept, no pending lease", async () => {
  const c = countingStorage(fakeContainer({ forward: () => new Response(null, { status: 204, headers: { "x-upstream": "kept" } }) }));
  const p = processFor("coordinator", c);
  const before = c.alarmWrites;
  const response = await p.fetch(call("coordinator"));
  assert.equal(response.status, 204);
  assert.equal(response.headers.get("x-upstream"), "kept");
  assert.equal(c.alarmWrites, before + 1, "released once, at return");
  await p.alarm();
  assert.equal(c.destroys, 1, "nothing holds the container busy");
});

test("a null-body status with an upstream body: the body is cancelled, the lease released once, status kept", async () => {
  const u = upstreamBody();
  const c = countingStorage(fakeContainer({
    forward: () => ({ status: 304, statusText: "Not Modified", headers: new Headers({ "x-upstream": "kept" }), body: u.body }),
  }));
  const p = processFor("native", c);
  const before = c.alarmWrites;
  const response = await p.fetch(call("native"));
  assert.equal(response.status, 304);
  assert.equal(response.headers.get("x-upstream"), "kept");
  await waitFor(() => c.alarmWrites === before + 1);
  await sleep(5);
  assert.equal(c.alarmWrites, before + 1, "exactly one release");
  assert.ok(u.cancelled !== undefined, "the upstream body was cancelled");
});

test("a streamed response in flight holds re-probe retirement back until the body drains, then retirement completes", async () => {
  const u = upstreamBody();
  let probesFail = false;
  const c = countingStorage(fakeContainer({
    probe: () => (probesFail ? refusedProbe() : ok()),
    forward: (body) => {
      if (body === "S") return streamedResponse(u);
      if (body === "B") throw new Error("connection reset");
      return new Response(null, { status: 200 });
    },
  }));
  const p = processFor("coordinator", c);
  const streamed = await p.fetch(call("coordinator", { body: "S" })); // headers resolved, body pending
  assert.equal(streamed.status, 201);
  await assert.rejects(p.fetch(call("coordinator", { body: "B" })), /connection reset/); // port error: unverified
  probesFail = true;
  assert.equal((await p.fetch(call("coordinator", { body: "C" }))).status, 503, "the re-probe failed");
  await sleep(20);
  assert.equal(c.destroys, 0, "no destroy while the streamed body is still being consumed");
  assert.deepEqual(c.forwards.map((f) => f.body), ["S", "B"], "no dispatch for C");

  const reader = streamed.body.getReader();
  const read = reader.read();
  u.controller.close();
  assert.equal((await read).done, true);
  await waitFor(() => c.destroys === 1 && c.running === false);
});

// ---- Per-ticket deadlines with controlled setup and retirement. Each ticket stops waiting at its own cutoff, and
// the shared setup or retirement finishes whether or not anyone is still waiting on it.

test("a ticket that joins a held setup stops at the setup's end, and no ticket dispatches after its cutoff", async () => {
  const held = deferred();
  const c = fakeContainer({ intercept: (_host, n) => (n === 1 ? held.promise : undefined) });
  const p = processFor("coordinator", c);
  const t0 = Date.now();
  const initiator = p.fetch(call("coordinator", { body: "I" }));
  await sleep(100);
  const joiner = p.fetch(call("coordinator", { body: "J" }));
  const [iRes, jRes] = await Promise.all([initiator, joiner]);
  const iEnd = Date.now() - t0;
  const jEnd = Date.now() - t0;
  assert.equal(iRes.status, 503);
  assert.equal(jRes.status, 503);
  assert.ok(iEnd >= READY.overallMs - 60 && iEnd < READY.overallMs + 250, `initiator stops at its cutoff (${iEnd}ms)`);
  // The joiner (cutoff at +400 ms) stops when the setup it joined fails at its deadline (+300 ms), before its own cutoff.
  assert.ok(jEnd < READY.overallMs + 60, `joiner stops when the setup it joined ends (${jEnd}ms)`);
  assert.equal(c.forwards.length, 0, "neither ticket dispatched");
  assert.equal(c.starts, 0);

  held.resolve(); // the held registration completes late: the abandoned generation starts nothing
  await waitFor(() => c.intercepts === 2);
  await sleep(20);
  assert.equal(c.starts, 0);
  const k = await p.fetch(call("coordinator", { body: "K" }));
  assert.equal(k.status, 200);
  assert.deepEqual(c.forwards.map((f) => [f.body, f.startsAtForward]), [["K", 1]], "only the live ticket dispatched");
});

test("a waiter on retirement stops at its own cutoff; a later ticket starts after the stop and dispatches before its cutoff", async () => {
  const destroyGate = deferred();
  const c = fakeContainer({ destroy: (x) => destroyGate.promise.then(() => { x.running = false; }) });
  const p = processFor("coordinator", c);
  assert.equal((await p.fetch(call("coordinator", { body: "A" }))).status, 200);
  const alarm = p.alarm(); // retirement starts; destroy is held
  const t0 = Date.now();
  const x = p.fetch(call("coordinator", { body: "X" })); // cutoff t0 + overallMs
  await sleep(100);
  const y = p.fetch(call("coordinator", { body: "Y" })); // cutoff t0 + 100 + overallMs
  const xRes = await x;
  assert.equal(xRes.status, 503, "X stopped at its own cutoff while the stop was held");
  assert.ok(Date.now() - t0 < READY.overallMs + 250);
  await sleep(50);
  destroyGate.resolve(); // the stop settles after X left
  const yRes = await y;
  assert.equal(yRes.status, 200, "Y started after the stop and dispatched before its cutoff");
  await alarm;
  assert.equal(c.destroys, 1);
  assert.equal(c.starts, 2);
  assert.deepEqual(c.forwards.map((f) => [f.body, f.startsAtForward]), [["A", 1], ["Y", 2]], "X was never dispatched");
});

test("the setup and its retirement finish when every waiter has stopped: a cancelled initiator does not stall the stop", async () => {
  let release;
  const c = fakeContainer({ inactivity: () => (c.starts === 1 ? new Promise((resolve) => { release = resolve; }) : undefined) });
  const p = processFor("coordinator", c);
  const controller = new AbortController();
  const initiator = p.fetch(call("coordinator", { body: "I", signal: controller.signal }));
  await sleep(50);
  controller.abort();
  assert.equal((await initiator).status, 499, "the caller stopped waiting before dispatch");
  await waitFor(() => c.destroys === 1 && c.running === false); // the started setup retired at its own deadline
  assert.equal(c.forwards.length, 0);
  assert.equal(typeof release, "function", "the inactivity call was still pending when the setup retired");
  release();
});

// ---- Downstream cancel: the lease is released at once, even while the upstream cancel is paused.

function upstreamBodyPausedCancel() {
  const u = { controller: null, pulls: 0, cancelled: undefined, cancelPause: deferred() };
  u.body = new ReadableStream({
    start(controller) { u.controller = controller; },
    pull() { u.pulls++; },
    cancel(reason) {
      u.cancelled = reason ?? true;
      return u.cancelPause.promise;
    },
  }, { highWaterMark: 0 });
  return u;
}

test("a consumer disconnect releases the lease at once while the upstream cancel is paused; retirement proceeds; nothing is released twice", async () => {
  const u = upstreamBodyPausedCancel();
  const c = countingStorage(fakeContainer({ forward: () => streamedResponse(u) }));
  const p = processFor("coordinator", c);
  const streamed = await p.fetch(call("coordinator"));
  const reader = streamed.body.getReader();
  const before = c.alarmWrites;
  const cancelled = reader.cancel("client gone");
  await waitFor(() => c.alarmWrites === before + 1);
  assert.equal(u.cancelled, "client gone", "the cancellation propagated upstream");
  await p.alarm();
  assert.equal(c.destroys, 1, "retirement proceeds while the upstream cancel is still paused");
  u.cancelPause.resolve();
  await cancelled;
  assert.equal(c.alarmWrites, before + 1, "no second release when the upstream settles");
});

test("a rejecting upstream cancel is observed, not left unhandled, and the lease is still released exactly once", async () => {
  const u = upstreamBodyPausedCancel();
  const c = countingStorage(fakeContainer({ forward: () => streamedResponse(u) }));
  const p = processFor("coordinator", c);
  const streamed = await p.fetch(call("coordinator"));
  const reader = streamed.body.getReader();
  const before = c.alarmWrites;
  const cancelled = reader.cancel("client gone");
  u.cancelPause.reject(new Error("upstream cancel failed"));
  await cancelled; // resolves: the rejection is observed inside the wrapper
  assert.equal(c.alarmWrites, before + 1, "exactly one release");
  await p.alarm();
  assert.equal(c.destroys, 1);
});

// ---- Private diagnostic output uses only fields created by the readiness gate.

const DIAGNOSTICS_ON = { PRIVATE_READINESS_DIAGNOSTICS: "1" };

function captureDiagnostics(t) {
  const events = [];
  t.mock.method(console, "log", (...args) => {
    events.push(args);
  });
  return events;
}

test("diagnostics are off by default and require the exact private opt-in", async (t) => {
  const output = captureDiagnostics(t);
  for (const [vars, status] of [
    [{}, 200],
    [{ PRIVATE_READINESS_DIAGNOSTICS: "true" }, 200],
    [{ ...DIAGNOSTICS_ON, PRIVATE_M3: undefined }, 503],
  ]) {
    const c = fakeContainer();
    Object.assign(c.storage, { put: async () => {}, sync: async () => {}, kv: { put() {} } });
    const p = processFor("coordinator", c, env(vars), privateDoor);
    const response = await p.fetch(call("coordinator"));
    assert.equal(response.status, status);
    await response.text();
    await p.alarm();
  }

  const standardDoor = makeFrontDoor({ gate: () => null, local: false });
  const ordinary = processFor("coordinator", fakeContainer(), env(DIAGNOSTICS_ON), standardDoor);
  assert.equal((await ordinary.fetch(call("coordinator"))).status, 200);
  assert.deepEqual(output, []);
});

test("the opted-in private door correlates an intercept refusal without logging any caller or provider data", async (t) => {
  const output = captureDiagnostics(t);
  const c = fakeContainer({ intercept: () => { throw new Error("raw-provider-diagnostic-sensitive"); } });
  const p = processFor("coordinator", c, env(DIAGNOSTICS_ON), privateDoor);
  const response = await p.fetch(new Request("https://caller-host-sensitive/v1/queries/caller-id-sensitive?query-sensitive", {
    method: "POST",
    headers: { [COORDINATOR_HEADER]: SECRET, "x-supplied": "header-sensitive" },
    body: "body-sensitive",
  }));
  assert.equal(response.status, 503);
  assert.equal(response.headers.get("retry-after"), "5");
  assert.deepEqual(await response.json(), { error: "private_intercept_failed" });
  assert.equal(c.starts + c.probes + c.forwards.length, 0);

  assert.equal(output.length, 4);
  const [[first]] = output;
  const { instance } = first;
  assert.match(instance, /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/);
  assert.deepEqual(output.map(([event, ...extra]) => {
    assert.deepEqual(extra, []);
    const { elapsed_ms, ...fields } = event;
    assert.ok(Number.isSafeInteger(elapsed_ms) && elapsed_ms >= 0);
    return fields;
  }), [
    ["setup", "begin", null],
    ["intercepts", "begin", null],
    ["intercepts", "refused", 503],
    ["admission", "setup_refused", 503],
  ].map(([stage, category, status]) => ({
    event: "private_readiness", role: "coordinator", instance, generation: 1, request: 1, stage, category, status,
  })));
  assert.doesNotMatch(JSON.stringify(output), /sensitive|secret|fixture|axon-leaf|axon-native/);
});

test("native start refusal, listener timeout and final eligibility loss keep the same typed 503", async (t) => {
  const output = captureDiagnostics(t);
  const e = env(DIAGNOSTICS_ON);
  const noStart = fakeContainer({ startThrows: true });
  const noListener = fakeContainer({ probe: deafHang });
  let healthAnswered = false;
  const stopped = fakeContainer({ probe: () => ({
    ok: true,
    text: async () => { healthAnswered = true; return "ok"; },
  }) });
  let wasRunning = false;
  let reads = 0;
  Object.defineProperty(stopped, "running", {
    get: () => wasRunning && (!healthAnswered || ++reads === 1),
    set: (value) => { wasRunning = value; },
  });
  for (const c of [noStart, noListener, stopped]) {
    const response = await processFor("native", c, e).fetch(call("native"));
    assert.equal(response.status, 503);
    assert.equal(response.headers.get("retry-after"), "5");
    assert.deepEqual(await response.json(), { error: "container_not_ready" });
    assert.equal(c.forwards.length, 0);
  }
  const events = output.map(([event]) => event);
  assert.ok(events.every(({ role }) => role === "native"));
  const find = (stage, category) => events.find((event) => event.stage === stage && event.category === category);
  const start = find("start", "refused");
  const listener = find("listener", "deadline");
  const eligibility = find("eligibility", "stopped");
  assert.equal(new Set([start.instance, listener.instance, eligibility.instance]).size, 3);
  assert.equal(events.filter((event) => event.category === "attempt_timeout").length, 1);
  assert.ok(noListener.probes > 1);
  assert.equal(find("retirement", "setup_failed").instance, listener.instance);
  assert.equal(find("destroy", "complete").instance, listener.instance);
});

test("alarm and destroy failure events are associated with the retired generation, and retry starts a new one", async (t) => {
  const output = captureDiagnostics(t);
  const c = fakeContainer({
    destroy: (x) => {
      if (x.destroys === 1) throw new Error("destroy-sensitive");
      x.running = false;
    },
  });
  const p = processFor("coordinator", c, env(DIAGNOSTICS_ON));
  assert.equal((await p.fetch(call("coordinator"))).status, 200);
  await p.alarm();
  assert.equal((await p.fetch(call("coordinator"))).status, 200);

  const events = output.map(([event]) => event);
  const [[first]] = output;
  assert.ok(events.every((event) => event.instance === first.instance));
  assert.deepEqual(events.filter(({ stage }) => ["alarm", "retirement", "destroy"].includes(stage)).map(
    ({ generation, request, stage, category }) => [generation, request, stage, category],
  ), [
    [1, null, "alarm", "retire"],
    [1, null, "retirement", "alarm"],
    [1, null, "destroy", "begin"],
    [1, null, "destroy", "failed"],
    [1, 2, "retirement", "retry"],
    [1, 2, "destroy", "begin"],
    [1, 2, "destroy", "complete"],
    [1, 2, "retirement", "complete"],
  ]);
  assert.deepEqual(events.filter(({ stage }) => stage === "setup").map(({ generation, request }) => [generation, request]), [[1, 1], [2, 2]]);
  assert.doesNotMatch(JSON.stringify(output), /destroy-sensitive/);
});

test("diagnostics are bounded per gate and logging failures leave forwarding and retirement intact", async (t) => {
  let writes = 0;
  t.mock.method(console, "log", () => {
    writes++;
    throw new Error("log sink unavailable");
  });
  const c = fakeContainer({ forward: () => streamedResponse(upstreamBody()) });
  const p = processFor("coordinator", c, env(DIAGNOSTICS_ON));
  const response = await p.fetch(call("coordinator"));
  assert.equal(response.status, 201);
  for (let i = 0; i < 70; i++) await p.alarm();
  assert.equal(writes, 64);
  assert.equal(c.destroys, 0);
  await response.body.cancel();
  await p.alarm();
  assert.equal(c.forwards.length, 1);
  assert.equal(c.destroys, 1);
  assert.equal(writes, 64);
});
