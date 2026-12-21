// The strict-private M3 mode: fixed outbound adapters, fail-closed bindings, private config.
import { test } from "node:test";
import assert from "node:assert/strict";
import { registerHooks } from "node:module";
import { readFileSync } from "node:fs";

const hooks = registerHooks({
  resolve(specifier, context, nextResolve) {
    if (specifier === "cloudflare:workers") {
      return { url: "data:text/javascript,export class WorkerEntrypoint { constructor(ctx, env) { this.ctx = ctx; this.env = env; } }", shortCircuit: true };
    }
    return nextResolve(specifier, context);
  },
});
const entry = await import("../src/index.private.js");
hooks.deregister();
const { LeafOutbound, NativeOutbound, CoordinatorContainer, NativeExecutor } = entry;
const { LEAF_HEADER } = await import("../src/lib.js");

const LEAF_SECRET = "leaf-secret";
const ACCOUNT = "0123456789abcdef0123456789abcdef";

function recorder(respond = () => new Response("ok")) {
  const calls = [];
  return {
    calls,
    fetch: async (request, init) => {
      calls.push({ url: request.url, method: request.method, headers: request.headers, body: await request.text(), redirect: init?.redirect ?? request.redirect });
      return respond(request);
    },
  };
}

function privateEnv(overrides = {}) {
  const nativeCalls = [];
  return {
    nativeCalls,
    LEAF_SHARED_SECRET: LEAF_SECRET,
    COORDINATOR_SECRET: "coordinator-secret",
    ALLOW_HOSTED: "1", SPEND_CAP_USD: "50", STOP_OWNER: "ops", CLOUDFLARE_ACCOUNT_ID: ACCOUNT,
    OUTPUT_URI_PREFIX: "r2://axon-dist-bench-exchange/bench/",
    CONTROL_BUCKET: "axon-dist-bench-control",
    TABLE_URI_PREFIX: "r2://axon-dist-bench-fixtures/tiny/",
    TABLES_CATALOG: "fact=r2://axon-dist-bench-fixtures/tiny/fact/",
    BUCKET_ALLOWLIST: "axon-dist-bench-fixtures,axon-dist-bench-exchange,axon-dist-bench-control",
    PRIVATE_M3: "1",
    NATIVE_INSTANCES: "1",
    LEAF: recorder(),
    NATIVE_EXECUTOR: {
      idFromName: (n) => n,
      get: () => ({ fetch: async (request) => { nativeCalls.push({ url: request.url, method: request.method, headers: request.headers, body: await request.text() }); return new Response("native"); } }),
    },
    ...overrides,
  };
}

const task = (host, path, init = {}) =>
  new Request(`http://${host}${path}`, { method: "POST", headers: { [LEAF_HEADER]: LEAF_SECRET, "content-type": "application/json", "x-extra": "1" }, body: '{"t":1}', ...init });

test("the leaf adapter forwards only JSON and the caller credential for scans and tasks", async () => {
  const e = privateEnv();
  const response = await new LeafOutbound({}, e).fetch(task("axon-leaf.internal", "/v3/tasks"));
  assert.equal(response.status, 200);
  const [call] = e.LEAF.calls;
  assert.equal(call.method, "POST");
  assert.equal(new URL(call.url).pathname + new URL(call.url).search, "/v3/tasks");
  assert.equal(call.body, '{"t":1}');
  assert.equal(call.headers.get(LEAF_HEADER), LEAF_SECRET, "the caller's own credential, passed through");
  assert.equal(call.headers.get("x-extra"), null);
  for (const path of ["/scan", "/v3/count?x=1"]) {
    assert.equal((await new LeafOutbound({}, e).fetch(task("axon-leaf.internal", path))).status, 200);
  }
  assert.deepEqual(e.LEAF.calls.map((c) => c.method + " " + new URL(c.url).pathname), ["POST /v3/tasks", "POST /scan", "POST /v3/count"]);
  assert.equal(new URL(e.LEAF.calls[2].url).search, "?x=1");
  assert.equal(e.LEAF.calls[2].headers.get("x-extra"), "1");
  assert.equal(e.LEAF.calls[2].redirect, "manual");
});

test("the adapters refuse any other host, scheme, port, method or path without a call", async () => {
  const e = privateEnv();
  const leaf = new LeafOutbound({}, e);
  const native = new NativeOutbound({}, e);
  const get = (host, path) => new Request(`http://${host}${path}`, { headers: { [LEAF_HEADER]: LEAF_SECRET } });
  const cases = [
    [leaf, task("example.com", "/v3/tasks"), 403],
    [leaf, task("axon-native.internal", "/v3/tasks"), 403],
    [leaf, task("axon-leaf.internal:8080", "/v3/tasks"), 403],
    [leaf, new Request("https://axon-leaf.internal/v3/tasks", { method: "POST", body: "{}" }), 403],
    [leaf, task("axon-leaf.internal", "/v3/tasks", { method: "DELETE", body: undefined }), 405],
    [leaf, task("axon-leaf.internal", "/v3/tasks", { method: "PUT" }), 405],
    [leaf, get("axon-leaf.internal", "/v3/tasks"), 405],
    [leaf, get("axon-leaf.internal", "/v1/metrics"), 404],
    [leaf, get("axon-leaf.internal", "/healthz"), 404],
    [leaf, task("axon-leaf.internal", "/v1/metrics"), 404],
    [leaf, task("axon-leaf.internal", "/v3/other"), 404],
    [leaf, task("axon-leaf.internal", "/admin"), 404],
    [leaf, task("axon-leaf.internal", "/v3/a/b"), 404],
    [native, task("axon-leaf.internal", "/v3/tasks"), 403],
    [native, task("axon-native.internal", "/v3/count"), 404],
    [native, task("axon-native.internal", "/v1/queries"), 404],
    [native, task("axon-native.internal", "/v1/metrics"), 404],
    [native, get("axon-native.internal", "/v3/tasks"), 405],
    [native, task("axon-native.internal", "/healthz"), 405],
    [native, task("axon-native.internal", "/v3/tasks", { method: "PATCH" }), 405],
  ];
  for (const [adapter, request, status] of cases) assert.equal((await adapter.fetch(request)).status, status, request.url);
  assert.equal(e.LEAF.calls.length, 0);
  assert.equal(e.nativeCalls.length, 0);
});

test("native GET /healthz stays at the Worker after the secret and the private gate", async () => {
  const e = privateEnv();
  const health = (headers = { [LEAF_HEADER]: LEAF_SECRET }) => new Request("http://axon-native.internal/healthz", { headers });
  const ok = await new NativeOutbound({}, e).fetch(health());
  assert.equal(ok.status, 200);
  assert.equal(await ok.text(), "ok");
  assert.equal((await new NativeOutbound({}, e).fetch(health({}))).status, 401);
  assert.equal((await new NativeOutbound({}, e).fetch(health({ [LEAF_HEADER]: "wrong" }))).status, 401);
  for (const overrides of [{ PRIVATE_M3: undefined }, { LEAF: undefined }, { ALLOW_HOSTED: undefined }]) {
    const closed = privateEnv(overrides);
    assert.equal((await new NativeOutbound({}, closed).fetch(health({}))).status, 401);
    assert.equal((await new NativeOutbound({}, closed).fetch(health())).status, 503);
    assert.equal(closed.nativeCalls.length, 0);
  }
  assert.equal(e.nativeCalls.length, 0, "no NativeExecutor DO, so no container, is ever reached");
  assert.equal(e.LEAF.calls.length, 0);
});

test("the native adapter reaches the NativeExecutor through the leaf secret and the gate", async () => {
  const e = privateEnv();
  assert.equal((await new NativeOutbound({}, e).fetch(task("axon-native.internal", "/v3/tasks"))).status, 200);
  const [call] = e.nativeCalls;
  assert.equal(new URL(call.url).pathname, "/v3/tasks", "the /native prefix is stripped as on the public route");
  assert.equal(call.method, "POST");
  assert.equal(call.body, '{"t":1}');
  assert.equal(call.headers.get(LEAF_HEADER), LEAF_SECRET);
  assert.equal(call.headers.get("x-extra"), null);
  const unauthenticated = task("axon-native.internal", "/v3/tasks", { headers: {} });
  assert.equal((await new NativeOutbound({}, e).fetch(unauthenticated)).status, 401);
  assert.equal(e.nativeCalls.length, 1);
});

test("both task adapters enforce JSON, stream limits and manual redirects", async () => {
  for (const [Adapter, host] of [[LeafOutbound, "axon-leaf.internal"], [NativeOutbound, "axon-native.internal"]]) {
    const destination = recorder((request) => {
      assert.equal(request.redirect, "manual");
      return new Response("stopped", { status: 423, headers: { "retry-after": "5", "x-task-metrics": "kept" } });
    });
    const e = privateEnv({ LEAF: destination });
    e.NATIVE_EXECUTOR.get = () => destination;
    const adapter = new Adapter({}, e);
    const headers = { [LEAF_HEADER]: LEAF_SECRET, "content-type": "application/json" };
    assert.equal((await adapter.fetch(task(host, "/scan?x=1"))).status, 404);
    assert.equal((await adapter.fetch(task(host, "/scan", { headers: { ...headers, "content-type": "application/jsonx" } }))).status, 415);
    assert.equal((await adapter.fetch(task(host, "/scan", { headers: { "content-type": "application/json" } }))).status, 401);
    const unread = new ReadableStream({ pull: () => assert.fail("unauthorized body was read") }, { highWaterMark: 0 });
    assert.equal((await adapter.fetch(task(host, "/scan", { headers: { ...headers, [LEAF_HEADER]: "wrong" }, body: unread, duplex: "half" }))).status, 401);
    const tooLarge = new ReadableStream({ start: (stream) => stream.enqueue(new Uint8Array(16 * 1024 * 1024 + 1)) });
    assert.equal((await adapter.fetch(task(host, "/scan", { headers, body: tooLarge, duplex: "half" }))).status, 413);
    assert.equal(destination.calls.length, 0);
    const stopped = await adapter.fetch(task(host, "/scan"));
    assert.equal(stopped.status, 423);
    assert.equal(stopped.headers.get("retry-after"), "5");
    assert.equal(stopped.headers.get("x-task-metrics"), "kept");
    assert.equal(await stopped.text(), "stopped");
    const redirect = { fetch: async () => Response.redirect("https://example.invalid") };
    e.LEAF = redirect;
    e.NATIVE_EXECUTOR.get = () => redirect;
    assert.deepEqual(await (await adapter.fetch(task(host, "/scan"))).json(), { error: "task_redirect" });
  }
});

test("the task relay accepts exactly 16 MiB of JSON and rejects a declared excess", async () => {
  const limit = 16 * 1024 * 1024;
  const e = privateEnv({ LEAF: { fetch: async (request) => {
    assert.equal((await request.arrayBuffer()).byteLength, limit);
    return new Response(null, { status: 204 });
  } } });
  const leaf = new LeafOutbound({}, e);
  const headers = { [LEAF_HEADER]: LEAF_SECRET, "content-type": "application/json; charset=utf-8" };
  assert.equal((await leaf.fetch(task("axon-leaf.internal", "/v3/tasks", { headers, body: JSON.stringify("a".repeat(limit - 2)) }))).status, 204);
  assert.equal((await leaf.fetch(task("axon-leaf.internal", "/v3/tasks", { headers: { ...headers, "content-length": String(limit + 1) } }))).status, 413);
});

test("everything fails closed without the opt-in, the LEAF binding or the hosted authorization", async () => {
  for (const [overrides, error] of [
    [{ PRIVATE_M3: undefined }, "private_not_enabled"],
    [{ LEAF: undefined }, "private_binding_missing"],
    [{ LEAF: {} }, "private_binding_missing"],
    [{ ALLOW_HOSTED: undefined }, "hosted_not_authorized"],
  ]) {
    const e = privateEnv(overrides);
    for (const [adapter, host] of [[new LeafOutbound({}, e), "axon-leaf.internal"], [new NativeOutbound({}, e), "axon-native.internal"]]) {
      const response = await adapter.fetch(task(host, "/v3/tasks"));
      assert.equal(response.status, 503);
      assert.equal((await response.json()).error, error);
    }
    assert.equal(e.nativeCalls.length, 0);
    const door = await entry.default.fetch(new Request("https://door/native/v3/tasks", { method: "POST", headers: { [LEAF_HEADER]: LEAF_SECRET }, body: "{}" }), e);
    assert.equal(door.status, 404, "no client-facing /native on the private door");
  }
});

function container() {
  const calls = [];
  let running = false;
  return {
    calls,
    get running() { return running; },
    interceptOutboundHttp: async (host, target) => calls.push(["intercept", host, target]),
    start: (options) => { calls.push(["start", options]); running = true; },
    destroy: async () => { running = false; },
    setInactivityTimeout: async () => {},
    getTcpPort: () => ({ fetch: async () => new Response("ok") }),
  };
}

function coordinatorStorage() {
  const storage = {
    record: undefined,
    async get() { return this.record; },
    async put(key, value) { assert.equal(key, "start_state"); this.record = value; },
    async sync() {},
    async setAlarm(at) { this.alarmAt = at; },
  };
  storage.kv = { put(key, value) { assert.equal(key, "start_state"); storage.record = value; } };
  return storage;
}

test("the coordinator registers exactly its two fixed intercepts before start and ignores endpoint vars", async () => {
  const c = container();
  const exportsStub = { LeafOutbound: "leaf-stub", NativeOutbound: "native-stub" };
  const e = privateEnv({ LEAF_ENDPOINTS: "https://evil.example", NATIVE_ENDPOINTS: "https://evil.example/native" });
  const ctx = { container: c, exports: exportsStub, storage: coordinatorStorage() };
  const request = new Request("https://coordinator/v1/queries", { method: "POST", headers: { "x-axon-coordinator-secret": e.COORDINATOR_SECRET }, body: "{}" });
  assert.equal((await new CoordinatorContainer(ctx, e).fetch(request)).status, 200);
  assert.deepEqual(c.calls.map((x) => x[0]), ["intercept", "intercept", "start"]);
  assert.deepEqual(c.calls.slice(0, 2).map((x) => x.slice(1)), [["axon-leaf.internal", "leaf-stub"], ["axon-native.internal", "native-stub"]]);
  const [, options] = c.calls[2];
  assert.equal(options.env.LEAF_ENDPOINTS, "http://axon-leaf.internal");
  assert.equal(options.env.NATIVE_ENDPOINTS, "http://axon-native.internal");
});

test("a coordinator start fails closed without the intercept API, an entrypoint or the binding", async () => {
  for (const [ctxOverrides, overrides] of [
    [{ exports: {} }, {}],
    [{ exports: { LeafOutbound: 1, NativeOutbound: 1 }, noIntercept: true }, {}],
    [{ exports: { LeafOutbound: 1, NativeOutbound: 1 } }, { LEAF: undefined }],
    [{ exports: { LeafOutbound: 1, NativeOutbound: 1 } }, { NATIVE_EXECUTOR: undefined }],
    [{ exports: { LeafOutbound: 1, NativeOutbound: 1 } }, { PRIVATE_M3: undefined }],
  ]) {
    const c = container();
    if (ctxOverrides.noIntercept) delete c.interceptOutboundHttp;
    const e = privateEnv(overrides);
    const ctx = { container: c, storage: { setAlarm: async () => {} }, ...ctxOverrides };
    const request = new Request("https://coordinator/v1/queries", { method: "POST", headers: { "x-axon-coordinator-secret": e.COORDINATOR_SECRET }, body: "{}" });
    assert.equal((await new CoordinatorContainer(ctx, e).fetch(request)).status, 503);
    assert.equal(c.calls.filter((x) => x[0] === "start").length, 0, "no container starts");
  }
});

test("a failed second intercept never starts a container and a retry registers both again", async () => {
  const c = container();
  let failures = 1;
  const original = c.interceptOutboundHttp;
  c.interceptOutboundHttp = async (host, target) => {
    if (host === "axon-native.internal" && failures-- > 0) throw new Error("provider failure with secret detail");
    return original(host, target);
  };
  const e = privateEnv();
  const ctx = { container: c, exports: { LeafOutbound: "l", NativeOutbound: "n" }, storage: coordinatorStorage() };
  const request = () => new Request("https://coordinator/v1/queries", { method: "POST", headers: { "x-axon-coordinator-secret": e.COORDINATOR_SECRET }, body: "{}" });
  const coordinator = new CoordinatorContainer(ctx, e);
  const failed = await coordinator.fetch(request());
  assert.equal(failed.status, 503);
  assert.deepEqual(await failed.json(), { error: "private_intercept_failed" }, "no provider detail echoed");
  assert.equal(c.calls.filter((x) => x[0] === "start").length, 0);
  assert.equal((await coordinator.fetch(request())).status, 200);
  assert.deepEqual(c.calls.map((x) => x[0] === "intercept" ? x[1] : x[0]), ["axon-leaf.internal", "axon-leaf.internal", "axon-native.internal", "start"]);
});

test("overlapping cold coordinator requests register intercepts and start exactly once", async () => {
  const c = container();
  const original = c.interceptOutboundHttp;
  c.interceptOutboundHttp = async (host, target) => { await new Promise((r) => setTimeout(r, 5)); return original(host, target); };
  const e = privateEnv();
  const ctx = { container: c, exports: { LeafOutbound: "l", NativeOutbound: "n" }, storage: coordinatorStorage() };
  const request = () => new Request("https://coordinator/v1/queries", { method: "POST", headers: { "x-axon-coordinator-secret": e.COORDINATOR_SECRET }, body: "{}" });
  const coordinator = new CoordinatorContainer(ctx, e);
  const results = await Promise.all([1, 2, 3].map(() => coordinator.fetch(request())));
  assert.deepEqual(results.map((r) => r.status), [200, 200, 200]);
  assert.deepEqual(c.calls.map((x) => x[0]), ["intercept", "intercept", "start"]);
  // A refusal is shared by overlapping callers, each with its own readable body.
  const refusing = privateEnv({ LEAF: undefined });
  const bare = new CoordinatorContainer({ container: container(), exports: {}, storage: { setAlarm: async () => {} } }, refusing);
  const refused = await Promise.all([1, 2].map(() => bare.fetch(new Request("https://coordinator/v1/queries", { method: "POST", headers: { "x-axon-coordinator-secret": refusing.COORDINATOR_SECRET }, body: "{}" }))));
  assert.deepEqual(await Promise.all(refused.map((r) => r.json())), [{ error: "private_binding_missing" }, { error: "private_binding_missing" }]);
});

test("the pending start record must flush before start and a committed warm coordinator is reusable", async () => {
  const c = container();
  const storage = coordinatorStorage();
  const ctx = { container: c, exports: { LeafOutbound: "l", NativeOutbound: "n" }, storage };
  const e = privateEnv();
  const query = () => new Request("https://coordinator/v1/queries", { method: "POST", headers: { "x-axon-coordinator-secret": e.COORDINATOR_SECRET }, body: "{}" });
  const coordinator = new CoordinatorContainer(ctx, e);
  storage.sync = undefined;
  const failed = await coordinator.fetch(query());
  assert.equal(failed.status, 503);
  assert.deepEqual(await failed.json(), { error: "start_record_unavailable" });
  assert.equal(c.running, false);

  let release;
  let flushing;
  const flushed = new Promise((resolve) => { release = resolve; });
  const entered = new Promise((resolve) => { flushing = resolve; });
  storage.sync = async () => {
    if (storage.record.state === "pending") {
      flushing();
      await flushed;
    }
  };
  const retry = coordinator.fetch(query());
  await entered;
  assert.equal(c.running, false);
  assert.ok(storage.alarmAt > Date.now(), "cleanup alarm is armed before start");
  release();
  assert.equal((await retry).status, 200);
  assert.equal(storage.record.state, "committed");
  const timeouts = [];
  c.setInactivityTimeout = async (ms) => { timeouts.push(ms); };
  const replacement = new CoordinatorContainer(ctx, e);
  const [, warm] = await Promise.all([replacement.alarm(), replacement.fetch(query())]);
  assert.equal(warm.status, 200);
  assert.equal(await warm.text(), "ok");
  await replacement.alarm();
  assert.deepEqual(timeouts, [60000]);
  assert.equal(c.running, true);
  assert.equal(c.calls.filter(([kind]) => kind === "start").length, 1);
  assert.equal(c.calls.filter(([kind]) => kind === "intercept").length, 4);
});

test("a partial start cannot leave an earlier commit authorizing the live coordinator", async () => {
  const c = container();
  const storage = coordinatorStorage();
  const ctx = { container: c, exports: { LeafOutbound: "l", NativeOutbound: "n" }, storage };
  const e = privateEnv();
  const query = () => new Request("https://coordinator/v1/queries", { method: "POST", headers: { "x-axon-coordinator-secret": e.COORDINATOR_SECRET }, body: "{}" });
  assert.equal((await new CoordinatorContainer(ctx, e).fetch(query())).status, 200);
  assert.equal(storage.record.state, "committed");
  await c.destroy();
  c.setInactivityTimeout = async () => { throw new Error("timeout setup failed"); };
  const destroy = c.destroy;
  let destroys = 0;
  c.destroy = async () => {
    if (++destroys < 3) throw new Error("provider has not stopped the container");
    await destroy();
  };
  assert.equal((await new CoordinatorContainer(ctx, e).fetch(query())).status, 503);
  assert.equal(c.running, true);
  assert.deepEqual(storage.record, { state: "pending" });
  const replacement = new CoordinatorContainer(ctx, e);
  assert.deepEqual(await (await replacement.fetch(query())).json(), { error: "container_config_stale" });
  const status = new Request("https://coordinator/v1/queries/job", { headers: { "x-axon-coordinator-secret": e.COORDINATOR_SECRET } });
  const warm = await replacement.fetch(status);
  assert.equal(warm.status, 200);
  assert.equal(await warm.text(), "ok");
  await assert.rejects(replacement.alarm(), /private coordinator cleanup did not complete/);
  assert.equal(c.running, true);
  await replacement.alarm();
  assert.equal(c.running, false);
  assert.equal(destroys, 3);
});

test("a warm coordinator with a stale start record preserves status and cancel without stopping", async () => {
  for (const record of [undefined, { state: "pending" }, { state: "committed", fingerprint: "old" }]) {
    const c = container();
    c.start({});
    const timeouts = [];
    c.setInactivityTimeout = async (ms) => { timeouts.push(ms); };
    c.destroy = () => assert.fail("the replacement DO cannot prove quiescence");
    const storage = coordinatorStorage();
    storage.record = record;
    const e = privateEnv();
    const ctx = { container: c, exports: { LeafOutbound: "l", NativeOutbound: "n" }, storage };
    const coordinator = new CoordinatorContainer(ctx, e);
    const request = (path, method) => new Request(`https://coordinator/v1/queries${path}`, { method, headers: { "x-axon-coordinator-secret": e.COORDINATOR_SECRET }, body: method === "POST" ? "{}" : undefined });
    const refused = await coordinator.fetch(request("", "POST"));
    assert.equal(refused.status, 503);
    assert.deepEqual(await refused.json(), { error: "container_config_stale" });
    ctx.exports = {};
    assert.equal(await (await coordinator.fetch(request("/job", "GET"))).text(), "ok");
    assert.equal(await (await coordinator.fetch(request("/job/cancel", "POST"))).text(), "ok");
    assert.deepEqual(await (await coordinator.fetch(request("", "POST"))).json(), { error: "private_intercept_unavailable" });
    await coordinator.alarm();
    assert.deepEqual(timeouts, [60000]);
    assert.equal(storage.record, record);
    assert.deepEqual(c.calls.map(([kind]) => kind), ["start"]);
  }
});

test("the private coordinator refuses an upstream redirect without exposing the location", async () => {
  const c = container();
  const e = privateEnv();
  let forwards = 0;
  let cancelled = false;
  c.getTcpPort = () => ({ fetch: async (url, init) => {
    assert.equal(init.redirect, "manual");
    if (new URL(url).pathname === "/healthz") return new Response("ok");
    forwards++;
    const body = new ReadableStream({ cancel: () => { cancelled = true; } });
    return new Response(body, { status: 307, headers: { location: "https://example.invalid" } });
  } });
  const coordinator = new CoordinatorContainer({ container: c, exports: { LeafOutbound: "l", NativeOutbound: "n" }, storage: coordinatorStorage() }, e);
  const response = await coordinator.fetch(new Request("https://coordinator/v1/estimates", { method: "POST", headers: { "x-axon-coordinator-secret": e.COORDINATOR_SECRET }, body: "{}" }));
  assert.equal(response.status, 502);
  assert.equal(response.headers.get("location"), null);
  assert.deepEqual(await response.json(), { error: "container_redirect" });
  assert.equal(forwards, 1);
  assert.equal(cancelled, true);
  await coordinator.alarm();
  assert.equal(c.running, false, "a rejected redirect does not hold the coordinator lease");
});

test("the private door entrypoint rejects direct /native requests before any Durable Object lookup", async () => {
  const e = privateEnv();
  let lookups = 0;
  const native = e.NATIVE_EXECUTOR;
  e.NATIVE_EXECUTOR = { idFromName: (n) => { lookups++; return native.idFromName(n); }, get: (id) => { lookups++; return native.get(id); } };
  for (const path of ["/native/v3/tasks", "/native/healthz", "/native/", "/native"]) {
    for (const headers of [{}, { [LEAF_HEADER]: LEAF_SECRET }]) {
      const response = await entry.default.fetch(new Request(`https://door${path}`, { method: "POST", headers, body: "{}" }), e);
      assert.equal(response.status, 404, path);
    }
  }
  assert.equal(lookups, 0);
  assert.equal(e.nativeCalls.length, 0);
  // The internal adapter still reaches the same route and DO.
  assert.equal((await new NativeOutbound({}, e).fetch(task("axon-native.internal", "/v3/tasks"))).status, 200);
  assert.equal(lookups, 2);
  assert.equal(e.nativeCalls.length, 1);
  // The door's other client routes still work.
  assert.equal((await entry.default.fetch(new Request("https://door/healthz"), e)).status, 200);
});

test("a mismatched tier/catalog or capacity setting is refused before any start or relay", async () => {
  const base = { exports: { LeafOutbound: "l", NativeOutbound: "n" } };
  for (const overrides of [
    { TABLE_URI_PREFIX: "r2://axon-dist-bench-fixtures/" },
    { TABLE_URI_PREFIX: "r2://axon-dist-bench-fixtures/tiny" },
    { TABLES_CATALOG: "fact=r2://axon-dist-bench-fixtures/10g/fact/" },
    { TABLES_CATALOG: "" },
    { OUTPUT_URI_PREFIX: "r2://axon-dist-bench-exchange/bench" },
    { NATIVE_INSTANCES: "0" },
    { NATIVE_INSTANCES: "x" },
    ...["1e1", "+1", "-1", " 1", "1 ", "1.0", "01", "17", "99999999999999999999", "\uff11", "0x1", ""].map((v) => ({ NATIVE_INSTANCES: v })),
    { NATIVE_MAX_CONCURRENT_SCANS: "1e1" },
    { NATIVE_MAX_QUEUED_TASKS: " 4" },
    { NATIVE_MAX_CONCURRENT_SCANS: "0" },
    { NATIVE_MAX_QUEUED_TASKS: "-1" },
  ]) {
    const e = privateEnv(overrides);
    const c = container();
    const ctx = { container: c, ...base, storage: { setAlarm: async () => {} } };
    const response = await new CoordinatorContainer(ctx, e).fetch(new Request("https://coordinator/v1/queries", { method: "POST", headers: { "x-axon-coordinator-secret": e.COORDINATOR_SECRET }, body: "{}" }));
    assert.equal(response.status, 503, JSON.stringify(overrides));
    assert.equal(c.calls.length, 0, "no intercept and no start");
    assert.equal((await new LeafOutbound({}, e).fetch(task("axon-leaf.internal", "/v3/tasks"))).status, 503);
    assert.equal(e.LEAF.calls.length, 0);
  }
});

test("a native executor registers no intercept", async () => {
  const c = container();
  const e = privateEnv({ CONTROL_READ_ACCESS_KEY_ID: "k", CONTROL_READ_SECRET_ACCESS_KEY: "s" });
  const ctx = { container: c, exports: {}, storage: { setAlarm: async () => {} } };
  const request = new Request("https://native/healthz", { headers: { [LEAF_HEADER]: LEAF_SECRET } });
  assert.equal((await new NativeExecutor(ctx, e).fetch(request)).status, 200);
  assert.deepEqual(c.calls.map((x) => x[0]), ["start"]);
});

test("the private configs have no public ingress and no broad binding", () => {
  const door = readFileSync(new URL("../wrangler.private.toml", import.meta.url), "utf8");
  const leaf = readFileSync(new URL("../../../scan-leaf-worker/wrangler.private.toml", import.meta.url), "utf8");
  for (const text of [door, leaf]) {
    assert.match(text, /^workers_dev = false$/m);
    assert.match(text, /^preview_urls = false$/m);
    assert.doesNotMatch(text, /^\s*(routes?|zone_id|zone_name|custom_domain|account_id)\b/m);
    assert.doesNotMatch(text, /LEAF_ENDPOINTS\s*=|NATIVE_ENDPOINTS\s*=/);
  }
  assert.match(door, /binding = "LEAF"\nservice = "axon-scan-leaf-private"/);
  assert.match(leaf, /service = "axon-front-door-private"\nentrypoint = "StopStatus"/);
  assert.match(door, /^main = "src\/index\.private\.js"$/m);
});

test("the private bridge forwards only the door's exact method+path pairs and only on loopback", async () => {
  const { bridge } = await import("../tools/private-bridge/bridge.js");
  const door = recorder();
  const e = { DOOR: door };
  const ask = (method, path, host = "127.0.0.1:8787") =>
    bridge(new Request(`http://${host}${path}`, { method, headers: { "x-axon-coordinator-secret": "s" }, body: method === "POST" ? "{}" : undefined }), e);
  const allowed = [["GET", "/healthz"], ["GET", "/v1/metrics"], ["POST", "/v1/estimates"], ["POST", "/v1/queries"], ["GET", "/v1/queries/q-1"], ["POST", "/v1/queries/q-1/cancel"]];
  for (const [method, path] of allowed) assert.equal((await ask(method, path)).status, 200, `${method} ${path}`);
  assert.equal(door.calls.length, allowed.length);
  assert.equal(door.calls[3].headers.get("x-axon-coordinator-secret"), "s", "the operator's own credential, passed through");
  const before = door.calls.length;
  for (const [method, path, host] of [
    ["POST", "/healthz"], ["POST", "/v1/metrics"], ["GET", "/v1/estimates"], ["GET", "/v1/queries"], ["DELETE", "/v1/queries/q-1"],
    ["POST", "/v1/queries/q-1"], ["GET", "/v1/queries/q-1/cancel"], ["PUT", "/v1/queries"], ["POST", "/native/v3/tasks"],
    ["POST", "/v1/queries/a/b/cancel"], ["GET", "/v1/other"], ["GET", "/v1/queries", "example.com"],
  ]) {
    assert.notEqual((await ask(method, path, host)).status, 200, `${method} ${path}`);
  }
  assert.equal(door.calls.length, before, "rejected before the binding");
  assert.equal((await bridge(new Request("http://127.0.0.1/v1/queries"), {})).status, 503);
  const config = readFileSync(new URL("../tools/private-bridge/wrangler.toml", import.meta.url), "utf8");
  assert.match(config, /^ip = "127\.0\.0\.1"$/m);
  assert.match(config, /^remote = true$/m);
});

const { relayExportR2 } = await import("../src/private-export.js");
const boundedHost = `${ACCOUNT}.r2.cloudflarestorage.com`;
const boundedEnv = (overrides = {}) => privateEnv({
  PRIVATE_EXPORT_BOUND: "1",
  PRIVATE_EXPORT_EXECUTION_ID: "w2-test",
  PRIVATE_EXPORT_DEADLINE_MS: String(Date.now() + 800_000),
  TABLES_S3_ENDPOINT: `https://${boundedHost}`,
  OUTPUT_S3_ENDPOINT: `https://${boundedHost}`,
  COORDINATOR: { idFromName: name => name },
  ...overrides,
});

const boundedRequest = (path = "/v1/metrics", init = {}) => new Request(`https://door${path}`, {
  ...init, headers: { "x-axon-coordinator-secret": "coordinator-secret" },
});
const boundedQuery = (path = "/v1/queries", deadlines = { deadline_ms: 600_000 }) => boundedRequest(path, {
  method: "POST",
  body: JSON.stringify({
    execution_id: "w2-test", ...deadlines, expected_fixture_root: "r2://axon-dist-bench-fixtures/tiny/",
    query: { kind: "export", spec: { input: { snapshot_version: 0 }, partitioning: { scheme: "single" } } },
  }),
});

const STOP_ROUTE = "/v1/private-export/stop";
const stopReceipt = () => Response.json({
  execution_id: "w2-test", publication_fenced: true, fence: { failed: [] },
});
const requestStop = door => door.fetch(boundedRequest(STOP_ROUTE, { method: "POST" }));
const requestReceipt = door => door.fetch(boundedRequest("/v1/private-export/receipt")).then(r => r.json());

function boundedContext(stop = stopReceipt, readiness = () => new Response("axon-private-export-v1")) {
  const calls = [];
  const pending = [];
  const records = new Map();
  const storage = {
    get: async key => records.get(key),
    put: async (key, value) => { records.set(key, value); },
    setAlarm: async at => { calls.push(["alarm", at]); },
  };
  let tx = Promise.resolve();
  storage.transaction = fn => {
    const result = tx.then(() => fn(storage));
    tx = result.catch(() => {});
    return result;
  };
  const container = {
    running: false,
    async interceptOutboundHttp(host) { calls.push(["http", host]); },
    async interceptOutboundHttps(host) { calls.push(["https", host]); },
    start(options) {
      assert.equal(options.enableInternet, false);
      assert.equal(options.entrypoint.at(-1), "--private-export-bound");
      assert.equal(options.env.NATIVE_ENDPOINTS, "");
      assert.equal(options.labels.axon_w2_launch, records.get("private-export-launch").label);
      assert.ok(options.env.PRIVATE_EXPORT_DEADLINE_MS);
      calls.push(["start"]);
      this.running = true;
    },
    async destroy() { this.running = false; calls.push(["destroy"]); },
    async setInactivityTimeout() {},
    getTcpPort: () => ({
      async fetch(url, init) {
        const path = new URL(url).pathname;
        calls.push(["port", path]);
        if (path === "/healthz") return readiness();
        if (path === STOP_ROUTE) return stop(init);
        if (path === "/v1/queries" || path === "/v1/estimates") {
          return Response.json(JSON.parse(new TextDecoder().decode(init.body)));
        }
        return Response.json({ state: "published" });
      },
    }),
  };
  const ctx = {
    id: { name: "private-export" }, storage, container,
    exports: { ExportLeafOutbound: {}, ExportR2Outbound: {} },
    waitUntil: promise => pending.push(promise),
  };
  const drain = () => Promise.all(pending.splice(0));
  return { ctx, calls, records, drain };
}

test("export launch refuses missing reservation and unavailable HTTPS before estimate or metrics starts", async () => {
  for (const path of ["/v1/metrics", "/v1/estimates"]) {
    const request = () => path === "/v1/metrics" ? boundedRequest() : boundedQuery(path);
    for (const missing of ["deadline", "HTTPS", "write", "intercept"]) {
      const { ctx, calls } = boundedContext();
      const env = boundedEnv();
      if (missing === "deadline") delete env.PRIVATE_EXPORT_DEADLINE_MS;
      if (missing === "HTTPS") delete ctx.container.interceptOutboundHttps;
      if (missing === "write") ctx.storage.put = async () => { throw new Error("write failed"); };
      if (missing === "intercept") ctx.container.interceptOutboundHttps = async () => false;
      assert.equal((await new CoordinatorContainer(ctx, env).fetch(request())).status, 503);
      assert.equal(calls.filter(([event]) => ["start", "port"].includes(event)).length, 0);
    }
  }
});

test("export claims once and a warm query, alternate execution and DO restart do not forward", async () => {
  const { ctx, calls, records } = boundedContext();
  const env = boundedEnv();
  const alternate = new CoordinatorContainer({ ...ctx, id: { name: "coordinator" } }, env);
  assert.equal((await alternate.fetch(boundedRequest())).status, 503);
  assert.equal(calls.length, 0);
  const door = new CoordinatorContainer(ctx, env);
  const [estimate, first, second] = await Promise.all([
    door.fetch(boundedQuery("/v1/estimates")), door.fetch(boundedQuery()), door.fetch(boundedQuery()),
  ]);
  assert.deepEqual([estimate.status, first.status, second.status], [200, 200, 409]);
  assert.deepEqual(calls.slice(0, 4).map(([event]) => event), ["alarm", "http", "https", "start"]);
  assert.equal((await door.fetch(boundedRequest("/v1/queries/another-id"))).status, 404);
  assert.equal((await new CoordinatorContainer(ctx, env).fetch(boundedRequest())).status, 503);
  ctx.container.running = false;
  assert.equal((await new CoordinatorContainer(ctx, env).fetch(boundedRequest())).status, 503);
  assert.equal(calls.filter(([event]) => event === "start").length, 1);
  assert.equal(calls.filter(([, path]) => path === "/v1/queries").length, 1);
  assert.ok(records.get("private-export-launch"));
  assert.equal(records.has("start_state"), false);
  assert.equal(calls.filter(([event]) => event === "alarm").length, 1);
  const native = new NativeExecutor(ctx, env);
  assert.equal((await native.fetch(task("axon-native.internal", "/v3/tasks"))).status, 404);
});

test("bounded export refuses a coordinator redirect and spends the one submit", async () => {
  const { ctx, calls } = boundedContext();
  const getPort = ctx.container.getTcpPort;
  let forwards = 0;
  ctx.container.getTcpPort = (port) => ({
    async fetch(url, init) {
      if (new URL(url).pathname !== "/v1/queries") return getPort(port).fetch(url, init);
      forwards++;
      assert.equal(init.redirect, "manual");
      return Response.redirect("https://example.invalid", 307);
    },
  });
  const coordinator = new CoordinatorContainer(ctx, boundedEnv());
  const response = await coordinator.fetch(boundedQuery());
  assert.equal(response.status, 502);
  assert.deepEqual(await response.json(), { error: "container_redirect" });
  assert.equal(response.headers.get("location"), null);
  assert.equal((await coordinator.fetch(boundedQuery())).status, 409);
  assert.equal(forwards, 1);
  assert.equal(calls.filter(([event]) => event === "alarm").length, 1);
});

test("private export carries its fixed endpoint through readiness and refuses an expired forward", async (t) => {
  let now = Date.now();
  t.mock.method(Date, "now", () => now);
  const env = boundedEnv({ PRIVATE_EXPORT_DEADLINE_MS: String(now + 660_000) });
  const cutoff = now + 600_000;
  const ready = () => {
    now += 5_000;
    return new Response("axon-private-export-v1");
  };

  const first = boundedContext(stopReceipt, ready);
  const accepted = await new CoordinatorContainer(first.ctx, env).fetch(boundedQuery());
  assert.equal(accepted.status, 200);
  const forwarded = await accepted.json();
  assert.equal(forwarded.deadline_ms, 600_000);
  assert.equal(forwarded.deadline_at_ms, cutoff);
  assert.ok(now + forwarded.deadline_ms > cutoff, "a relative deadline at port receipt would enter the STOP reserve");

  const late = boundedContext(stopReceipt, ready);
  const expired = await new CoordinatorContainer(late.ctx, env).fetch(
    boundedQuery("/v1/queries", { deadline_ms: 60_000, deadline_at_ms: now + 2_000 }),
  );
  assert.equal(expired.status, 504);
  assert.equal(late.calls.filter(([, path]) => path === "/v1/queries").length, 0);
});

test("private export bounds caller deadlines and requires at least one valid input", async (t) => {
  const now = Date.now();
  t.mock.method(Date, "now", () => now);
  const env = boundedEnv({ PRIVATE_EXPORT_DEADLINE_MS: String(now + 360_000) });
  for (const [supplied, relative, absolute] of [
    [{ deadline_ms: 600_000, deadline_at_ms: now + 800_000 }, 600_000, now + 300_000],
    [{ deadline_ms: 90_000, deadline_at_ms: now + 30_000 }, 90_000, now + 30_000],
    [{ deadline_ms: 30_000, deadline_at_ms: now + 90_000 }, 30_000, now + 30_000],
    [{ deadline_at_ms: now + 800_000 }, 300_000, now + 300_000],
  ]) {
    const { ctx } = boundedContext();
    const reply = await new CoordinatorContainer(ctx, env).fetch(boundedQuery("/v1/estimates", supplied));
    assert.equal(reply.status, 200, JSON.stringify(supplied));
    const forwarded = await reply.json();
    assert.equal(forwarded.deadline_ms, relative);
    assert.equal(forwarded.deadline_at_ms, absolute);
  }

  for (const [supplied, status] of [
    [{}, 409],
    [{ deadline_ms: null, deadline_at_ms: now + 30_000 }, 409],
    [{ deadline_ms: 30_000, deadline_at_ms: String(now + 25_000) }, 409],
    [{ deadline_at_ms: now - 1 }, 504],
  ]) {
    const { ctx, calls } = boundedContext();
    const reply = await new CoordinatorContainer(ctx, env).fetch(boundedQuery("/v1/queries", supplied));
    assert.equal(reply.status, status, JSON.stringify(supplied));
    assert.equal(calls.length, 0);
  }
});

test("private export starts the relative clock before the Worker-to-DO hop", async (t) => {
  let now = Date.now();
  t.mock.method(Date, "now", () => now);
  const arrived = now;
  const { ctx } = boundedContext();
  const env = boundedEnv();
  const door = new CoordinatorContainer(ctx, env);
  env.COORDINATOR.get = () => ({
    fetch(request) {
      now += 5_000;
      return door.fetch(request);
    },
  });
  const request = boundedQuery("/v1/queries", { deadline_ms: 30_000 });
  request.headers.set("x-axon-private-export-arrived-at", String(now + 60_000));
  const forwarded = await entry.default.fetch(request, env);
  assert.equal(forwarded.status, 200);
  assert.equal((await forwarded.json()).deadline_at_ms, arrived + 30_000);
});

test("only one STOP delivery runs and the verified receipt is replayed without a port call", async () => {
  let release;
  let entered;
  const sending = new Promise(resolve => { entered = resolve; });
  const held = new Promise(resolve => { release = resolve; });
  const { ctx, calls, records } = boundedContext(async () => {
    entered();
    await held;
    return stopReceipt();
  });
  const env = boundedEnv();
  const door = new CoordinatorContainer(ctx, env);
  for (let call = 0; call < 8; call++) assert.equal((await door.fetch(boundedRequest())).status, 200);
  assert.equal((await door.fetch(boundedRequest())).status, 409);
  const first = requestStop(door);
  await sending;
  const restarted = new CoordinatorContainer(ctx, env);
  assert.equal((await requestStop(restarted)).status, 503);
  assert.equal((await requestReceipt(restarted)).stop.confirmed, false);
  release();
  assert.equal((await first).status, 200);
  assert.equal((await requestStop(restarted)).status, 200);
  assert.equal(calls.filter(([, path]) => path === STOP_ROUTE).length, 1);
  assert.equal((await requestReceipt(restarted)).stop.receipt.publication_fenced, true);
  records.get("private-export-launch").deadline = Date.now() - 1;
  await restarted.alarm();
  assert.equal((await requestReceipt(restarted)).inactivity.observed_inactive, true);
});

test("W2 STOP refuses a redirect receipt and reconciles through the alarm", async (t) => {
  let now = Date.now();
  t.mock.method(Date, "now", () => now);
  const modes = [];
  const { ctx, drain } = boundedContext(({ redirect }) => {
    modes.push(redirect);
    const receipt = stopReceipt();
    return modes.length === 1
      ? new Response(receipt.body, { status: 307, headers: { location: "https://example.invalid" } })
      : receipt;
  });
  const env = boundedEnv();
  const door = new CoordinatorContainer(ctx, env);
  assert.equal((await door.fetch(boundedRequest())).status, 200);
  now = Number(env.PRIVATE_EXPORT_DEADLINE_MS) - 61_000;
  const refused = await requestStop(door);
  assert.equal(refused.status, 503);
  assert.deepEqual(modes, ["manual"]);
  const { stop } = await requestReceipt(door);
  assert.equal(stop.status, 307);
  assert.equal(stop.attempts, 1);
  assert.equal(stop.confirmed, false);
  assert.equal(stop.receipt, undefined);
  assert.equal(stop.active_until, null);

  now += 1_000;
  await door.alarm();
  await drain();
  assert.deepEqual(modes, ["manual", "manual"]);
  const reconciled = (await requestReceipt(door)).stop;
  assert.equal(reconciled.attempts, 2);
  assert.equal(reconciled.confirmed, true);
  assert.deepEqual(reconciled.receipt, await stopReceipt().json());
});

for (const failure of ["before delivery", "after the fence lands"]) {
  test(`STOP reconciles ${failure} across a DO restart and the scheduled cleanup tail`, async (t) => {
    let now = Date.now();
    t.mock.method(Date, "now", () => now);
    let deliveries = 0;
    let fenceWrites = 0;
    const { ctx, calls, drain } = boundedContext(() => {
      deliveries++;
      if (deliveries === 1 && failure === "before delivery") throw new Error("port unavailable");
      // Model the Rust receipt cache and idempotent fence. A second delivery must not repeat the effect.
      if (!fenceWrites) fenceWrites++;
      if (deliveries === 1) throw new Error("reply lost");
      return stopReceipt();
    });
    const env = boundedEnv();
    const deadline = Number(env.PRIVATE_EXPORT_DEADLINE_MS);
    const door = new CoordinatorContainer(ctx, env);
    assert.equal((await door.fetch(boundedRequest())).status, 200);
    // The first manual STOP loses its outcome shortly before the scheduled alarm.
    now = deadline - 61_000;
    assert.equal((await requestStop(door)).status, 503);
    assert.equal((await requestReceipt(door)).stop.receipt, undefined);
    const restarted = new CoordinatorContainer(ctx, env);
    assert.equal((await restarted.fetch(boundedRequest())).status, 503);
    now = deadline - 60_000;
    await restarted.alarm();
    await drain();
    assert.equal(deliveries, 1, "the alarm cannot overlap an ambiguous delivery lease");
    now = calls.at(-1)[1];
    await restarted.alarm();
    await drain();
    assert.equal(deliveries, 2);
    assert.equal(fenceWrites, 1);
    assert.equal((await requestReceipt(restarted)).stop.confirmed, true);
    now = deadline;
    await restarted.alarm();
    assert.equal((await requestReceipt(restarted)).inactivity.observed_inactive, true);
    assert.equal(calls.filter(([event]) => event === "start").length, 1);
  });
}

test("an expired delivery lease across a DO restart cannot replace the receipt from reconciliation", async (t) => {
  let now = Date.now();
  t.mock.method(Date, "now", () => now);
  let deliveries = 0;
  let release;
  let entered;
  const held = new Promise(resolve => { release = resolve; });
  const sending = new Promise(resolve => { entered = resolve; });
  const { ctx, calls, drain } = boundedContext(async () => {
    const delivery = ++deliveries;
    entered();
    // Both deliveries join the same outstanding coordinator fence.
    await held;
    return Response.json({
      execution_id: "w2-test", publication_fenced: true,
      fence: { failed: [], terminal: [delivery === 1 ? "stale" : "w2-test"] },
    });
  });
  const env = boundedEnv();
  const deadline = Number(env.PRIVATE_EXPORT_DEADLINE_MS);
  const door = new CoordinatorContainer(ctx, env);
  assert.equal((await door.fetch(boundedRequest())).status, 200);
  now = deadline - 61_000;
  const first = requestStop(door);
  await sending;
  const restarted = new CoordinatorContainer(ctx, env);
  now = deadline - 60_000;
  await restarted.alarm();
  await drain();
  assert.equal(deliveries, 1);
  now = calls.at(-1)[1];
  await restarted.alarm();
  release();
  await drain();
  assert.equal((await first).status, 503);
  const stop = (await requestReceipt(restarted)).stop;
  assert.equal(deliveries, 2);
  assert.equal(stop.confirmed, true);
  assert.deepEqual(stop.receipt.fence.terminal, ["w2-test"]);
});

test("manual STOP cannot consume the alarm delivery and unverified replies still lead to destruction", async (t) => {
  let now = Date.now();
  t.mock.method(Date, "now", () => now);
  let deliveries = 0;
  let release;
  let started;
  const held = new Promise(resolve => { release = resolve; });
  const sending = new Promise(resolve => { started = resolve; });
  const { ctx, calls, drain } = boundedContext(async () => {
    if (++deliveries === 3) {
      started();
      await held;
    }
    return Response.json({ execution_id: "other", publication_fenced: true, fence: { failed: [] } });
  });
  const env = boundedEnv();
  const door = new CoordinatorContainer(ctx, env);
  assert.equal((await door.fetch(boundedRequest())).status, 200);
  assert.equal((await requestStop(door)).status, 503);
  assert.equal((await requestStop(door)).status, 503);
  assert.equal((await requestStop(door)).status, 503);
  assert.equal(deliveries, 2);
  now = Number(env.PRIVATE_EXPORT_DEADLINE_MS) - 60_000;
  await door.alarm();
  await sending;
  assert.equal(deliveries, 3);
  assert.equal((await requestReceipt(door)).stop.confirmed, false);
  now = Number(env.PRIVATE_EXPORT_DEADLINE_MS);
  await door.alarm();
  assert.equal((await requestReceipt(door)).inactivity.observed_inactive, true);
  assert.equal(calls.filter(([event]) => event === "destroy").length, 1);
  release();
  await drain();
  assert.equal((await requestReceipt(door)).stop.confirmed, false);
});

test("scoped R2 relay passes signed inputs to one manual-redirect fetch and rejects alternate routing", async () => {
  const env = boundedEnv();
  const origin = `https://${boundedHost}`;
  const path = "/axon-dist-bench-control/bench/x/w2-test/_control/w2-test/_execution.json";
  let sends = 0;
  const headers = { host: boundedHost, authorization: "dummy-signed-input",
    "x-amz-content-sha256": "dummy-hash", "if-match": '"etag"', "content-type": "application/json" };
  const write = request => relayExportR2(request, env, async forwarded => {
    sends++;
    assert.equal(forwarded.url, origin + path);
    assert.equal(forwarded.method, "PUT");
    assert.equal(forwarded.redirect, "manual");
    assert.deepEqual(Object.fromEntries(forwarded.headers), headers);
    assert.equal(await forwarded.text(), '{"updated":true}');
    return new Response(null, { status: 503 });
  });
  const put = (url, h = headers) => new Request(url, { method: "PUT", headers: h, body: '{"updated":true}' });
  for (const request of [
    put(origin + path, { ...headers, host: "other.example" }),
    put(`http://${boundedHost}${path}`),
    put(origin + path.replaceAll("w2-test", "another-id")),
    put(origin + path.replace("bench/", "bench%2F")),
    put(origin + path + "?uploads"),
    new Request(origin + "/axon-dist-bench-control/bench/_ops/stop.json", { method: "DELETE" }),
    put(origin + path, { ...headers, "x-amz-copy-source": "other/source" }),
  ]) assert.equal((await write(request)).status, 403);
  assert.equal(sends, 0);
  assert.equal((await write(put(origin + path))).status, 503);
  assert.equal(sends, 1);

  const leaf = new entry.ExportLeafOutbound({}, env);
  for (const route of ["/scan", "/v3/count", "/v3/tasks?other=1"]) {
    assert.equal((await leaf.fetch(task("axon-leaf.internal", route))).status, 403);
  }
  assert.equal(env.LEAF.calls.length, 0);
  assert.equal((await leaf.fetch(task("axon-leaf.internal", "/v3/tasks"))).status, 200);
  assert.equal(env.LEAF.calls.length, 1);
});
