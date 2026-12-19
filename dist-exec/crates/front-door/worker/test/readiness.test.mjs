// Real-port readiness (opt-in, private door): a container is forwarded to only after its own port
// answers GET /healthz. Probes are GET-only and carry no payload; the original request is forwarded
// exactly once, after readiness. Mocks only: nothing here touches a provider.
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
const { PRIVATE_READINESS } = await import("../src/private.js");
hooks.deregister();
const { COORDINATOR_HEADER, LEAF_HEADER } = await import("../src/lib.js");

const SECRET = "coordinator-secret";
const READINESS = { path: "/healthz", budgetMs: 80, attemptMs: 20, intervalMs: 2 };
const EXPORTS = { LeafOutbound: "leaf-stub", NativeOutbound: "native-stub" };

function env(overrides = {}) {
  return {
    LEAF_SHARED_SECRET: "leaf-secret",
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

// A container whose TCP port is the only way in: `probe` answers GET /healthz, `forward` answers the rest.
function fakeContainer({ probe = async () => new Response("ok"), forward = async () => new Response("forwarded") } = {}) {
  const c = {
    running: false, starts: 0, intercepts: 0, destroys: 0,
    probes: [], forwards: [], log: [],
    interceptOutboundHttp: async (host) => { c.intercepts++; c.log.push(["intercept", host]); },
    start: () => {
      if (c.running) throw new Error("already running");
      c.starts++; c.running = true; c.log.push(["start"]);
    },
    setInactivityTimeout: async () => {},
    destroy: async () => { c.destroys++; c.running = false; c.log.push(["destroy"]); },
    getTcpPort: (port) => ({
      fetch: async (url, init) => {
        const u = new URL(url);
        if (init.method === "GET" && u.pathname === "/healthz") {
          c.probes.push(port); c.log.push(["probe", port]);
          return probe(c.probes.length, port);
        }
        const body = init.body ? new TextDecoder().decode(init.body) : "";
        c.forwards.push({ port, method: init.method, path: u.pathname, body });
        c.log.push(["forward", port]);
        return forward(new Request(url, { method: init.method, body: body || undefined }), port);
      },
    }),
    storage: { setAlarm: async () => {} },
  };
  return c;
}

const notListening = (n) => async (attempt) => {
  if (attempt <= n) throw new Error("The container is not listening in the TCP address 10.0.0.1:8090");
  return new Response("ok");
};
const hang = () => new Promise(() => {});

function door(readiness = READINESS) {
  return makeFrontDoor({ gate: privateRefusal, local: false, internalNativeOnly: true, endpoints: ENDPOINTS, prepareContainer, readiness });
}

function coordinatorRequest(path = "/v1/queries", body = '{"t":1}') {
  return new Request(`https://coordinator${path}`, { method: "POST", headers: { [COORDINATOR_HEADER]: SECRET }, body });
}

function coordinatorFor(c, e = env(), d = door()) {
  return new d.CoordinatorContainer({ container: c, exports: EXPORTS, storage: c.storage }, e);
}

test("cold unready -> ready: the port is probed until it answers, then the original request is forwarded once", async () => {
  const c = fakeContainer({ probe: notListening(2) });
  const response = await coordinatorFor(c).fetch(coordinatorRequest("/v1/queries", '{"t":1}'));
  assert.equal(response.status, 200);
  assert.equal(await response.text(), "forwarded");
  assert.deepEqual(c.log.map((x) => x[0] + (x[1] ? ` ${x[1]}` : "")), [
    "intercept axon-leaf.internal", "intercept axon-native.internal", "start",
    "probe 8090", "probe 8090", "probe 8090", "forward 8090",
  ], "two intercepts and one start first, then probes, then the single forward");
  assert.deepEqual(c.forwards, [{ port: 8090, method: "POST", path: "/v1/queries", body: '{"t":1}' }]);
  assert.ok(c.probes.length === 3 && c.forwards.length === 1, "probes are GET-only and never carry the payload");
});

test("timeout: no readiness in budget -> typed redacted 503, the original request is never forwarded, the container is destroyed", async () => {
  const c = fakeContainer({ probe: hang });
  const response = await coordinatorFor(c).fetch(coordinatorRequest());
  assert.equal(response.status, 503);
  assert.equal(response.headers.get("retry-after"), "5");
  assert.deepEqual(await response.json(), { error: "container_not_ready" });
  assert.equal(c.forwards.length, 0, "no application request reaches the port");
  assert.ok(c.probes.length >= 2, "bounded retries inside the budget");
  assert.equal(c.destroys, 1, "a failed readiness does not leave a wedged container running");
  assert.equal(c.running, false);
});

test("exception: a probe error is never echoed and never forwards the request", async () => {
  const c = fakeContainer({ probe: async () => { throw new Error("secret detail 10.0.0.1 token=abc"); } });
  const response = await coordinatorFor(c).fetch(coordinatorRequest());
  assert.equal(response.status, 503);
  const text = await response.text();
  assert.equal(text, JSON.stringify({ error: "container_not_ready" }));
  assert.doesNotMatch(text, /secret|token|10\.0\.0\.1/);
  assert.equal(c.forwards.length, 0);
});

test("a probe that answers a non-2xx status is not readiness", async () => {
  const c = fakeContainer({ probe: async () => new Response("down", { status: 503 }) });
  const response = await coordinatorFor(c).fetch(coordinatorRequest());
  assert.equal(response.status, 503);
  assert.equal(c.forwards.length, 0);
});

test("restart: after the container stops, a new start re-registers intercepts and probes again before any forward", async () => {
  const c = fakeContainer({ probe: notListening(0) });
  const coordinator = coordinatorFor(c);
  assert.equal((await coordinator.fetch(coordinatorRequest("/v1/queries", "a"))).status, 200);
  await coordinator.alarm();
  assert.equal(c.running, false, "idle alarm stops the container");
  assert.equal((await coordinator.fetch(coordinatorRequest("/v1/queries", "b"))).status, 200);
  assert.equal(c.starts, 2);
  assert.equal(c.intercepts, 4, "both intercepts registered before each start");
  assert.deepEqual(c.log.map((x) => x[0]), ["intercept", "intercept", "start", "probe", "forward", "destroy", "intercept", "intercept", "start", "probe", "forward"]);
  assert.deepEqual(c.forwards.map((f) => f.body), ["a", "b"]);
});

test("a port that stops answering after readiness is probed again before the next forward (no start)", async () => {
  let fail = false;
  const c = fakeContainer({
    forward: async () => { if (fail) throw new Error("connection reset"); return new Response("ok"); },
  });
  const coordinator = coordinatorFor(c);
  assert.equal((await coordinator.fetch(coordinatorRequest())).status, 200);
  fail = true;
  await assert.rejects(coordinator.fetch(coordinatorRequest()));
  fail = false;
  assert.equal((await coordinator.fetch(coordinatorRequest())).status, 200);
  assert.equal(c.starts, 1, "a broken port re-probes; it never starts a second container");
  assert.equal(c.probes.length, 2);
});

test("overlap: concurrent cold requests share one start and one readiness, and every forward waits for it", async () => {
  const c = fakeContainer({ probe: notListening(3) });
  const coordinator = coordinatorFor(c);
  const responses = await Promise.all([1, 2, 3, 4].map((i) => coordinator.fetch(coordinatorRequest("/v1/queries", `r${i}`))));
  assert.deepEqual(responses.map((r) => r.status), [200, 200, 200, 200]);
  assert.equal(c.starts, 1);
  assert.equal(c.intercepts, 2);
  const firstForward = c.log.findIndex((x) => x[0] === "forward");
  assert.ok(c.log.slice(0, firstForward).filter((x) => x[0] === "probe").length >= 4, "all forwards came after the probes that gated them");
  assert.deepEqual(c.forwards.map((f) => f.body).sort(), ["r1", "r2", "r3", "r4"]);
});

test("overlap during a failed readiness: every caller gets the same typed 503 and nothing is forwarded", async () => {
  const c = fakeContainer({ probe: hang });
  const coordinator = coordinatorFor(c);
  const responses = await Promise.all([1, 2].map(() => coordinator.fetch(coordinatorRequest())));
  assert.deepEqual(await Promise.all(responses.map((r) => r.json())), [{ error: "container_not_ready" }, { error: "container_not_ready" }]);
  assert.equal(c.forwards.length, 0);
  assert.equal(c.starts, 1);
});

test("native: the NativeExecutor is probed on its own port before forwarding, and registers no intercept", async () => {
  const c = fakeContainer({ probe: notListening(1) });
  const e = env({ CONTROL_READ_ACCESS_KEY_ID: "k", CONTROL_READ_SECRET_ACCESS_KEY: "s" });
  const native = new (door().NativeExecutor)({ container: c, exports: {}, storage: c.storage }, e);
  const request = new Request("https://native/v3/tasks", { method: "POST", headers: { [LEAF_HEADER]: "leaf-secret" }, body: '{"t":1}' });
  const response = await native.fetch(request);
  assert.equal(response.status, 200);
  assert.equal(c.intercepts, 0);
  assert.deepEqual(c.log.map((x) => x[0] + (x[1] ? ` ${x[1]}` : "")), ["start", "probe 8080", "probe 8080", "forward 8080"]);
  assert.deepEqual(c.forwards, [{ port: 8080, method: "POST", path: "/v3/tasks", body: '{"t":1}' }]);
});

test("native: a readiness timeout is the same typed 503 with no forward", async () => {
  const c = fakeContainer({ probe: hang });
  const native = new (door().NativeExecutor)({ container: c, exports: {}, storage: c.storage }, env());
  const response = await native.fetch(new Request("https://native/v3/tasks", { method: "POST", headers: { [LEAF_HEADER]: "leaf-secret" }, body: "{}" }));
  assert.equal(response.status, 503);
  assert.deepEqual(await response.json(), { error: "container_not_ready" });
  assert.equal(c.forwards.length, 0);
});

test("invalid and unauthenticated requests never start, probe or reach a container", async () => {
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
  for (const [request, status] of cases) {
    assert.equal((await d.handler.fetch(request, e)).status, status, request.url);
  }
  assert.equal(lookups, 0, "no Durable Object lookup for an invalid request");
  assert.equal(c.starts + c.probes.length + c.intercepts, 0, "no start, no probe, no intercept");
  // Worker liveness is answered by the Worker itself and never cold-starts or probes a container.
  assert.equal((await d.handler.fetch(new Request("https://door/healthz"), e)).status, 200);
  assert.equal(c.starts + c.probes.length + c.intercepts, 0);
});

test("the default door (no readiness) forwards at once and never probes", async () => {
  const c = fakeContainer({ probe: hang });
  const d = makeFrontDoor({ gate: privateRefusal, local: false, internalNativeOnly: true, endpoints: ENDPOINTS, prepareContainer });
  const response = await new d.CoordinatorContainer({ container: c, exports: EXPORTS, storage: c.storage }, env()).fetch(coordinatorRequest());
  assert.equal(response.status, 200);
  assert.equal(c.probes.length, 0);
  assert.equal(c.forwards.length, 1);
});

test("the private door opts in with a bounded readiness config on the health path", () => {
  assert.equal(PRIVATE_READINESS.path, "/healthz");
  assert.ok(PRIVATE_READINESS.budgetMs > 0 && PRIVATE_READINESS.budgetMs <= 10000);
  assert.ok(PRIVATE_READINESS.attemptMs > 0 && PRIVATE_READINESS.attemptMs <= PRIVATE_READINESS.budgetMs);
  assert.ok(PRIVATE_READINESS.intervalMs > 0 && PRIVATE_READINESS.intervalMs <= PRIVATE_READINESS.attemptMs);
});
