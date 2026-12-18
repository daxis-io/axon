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
    fetch: async (request) => {
      calls.push({ url: request.url, method: request.method, headers: request.headers, body: await request.text() });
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

test("the leaf adapter forwards the normal method, path, query, headers and body to the LEAF binding only", async () => {
  const e = privateEnv();
  const response = await new LeafOutbound({}, e).fetch(task("axon-leaf.internal", "/v3/tasks?x=1"));
  assert.equal(response.status, 200);
  const [call] = e.LEAF.calls;
  assert.equal(call.method, "POST");
  assert.equal(new URL(call.url).pathname + new URL(call.url).search, "/v3/tasks?x=1");
  assert.equal(call.body, '{"t":1}');
  assert.equal(call.headers.get(LEAF_HEADER), LEAF_SECRET, "the caller's own credential, passed through");
  assert.equal(call.headers.get("x-extra"), "1");
  const get = await new LeafOutbound({}, e).fetch(new Request("http://axon-leaf.internal/healthz"));
  assert.equal(get.status, 200);
  assert.equal(e.LEAF.calls[1].method, "GET");
});

test("the adapters refuse any other host, scheme, port, method or path without a call", async () => {
  const e = privateEnv();
  const leaf = new LeafOutbound({}, e);
  const native = new NativeOutbound({}, e);
  const cases = [
    [leaf, task("example.com", "/v3/tasks"), 403],
    [leaf, task("axon-native.internal", "/v3/tasks"), 403],
    [leaf, task("axon-leaf.internal:8080", "/v3/tasks"), 403],
    [leaf, new Request("https://axon-leaf.internal/v3/tasks", { method: "POST", body: "{}" }), 403],
    [leaf, task("axon-leaf.internal", "/v3/tasks", { method: "DELETE", body: undefined }), 405],
    [leaf, task("axon-leaf.internal", "/admin"), 404],
    [leaf, task("axon-leaf.internal", "/v3/a/b"), 404],
    [native, task("axon-leaf.internal", "/v3/tasks"), 403],
    [native, task("axon-native.internal", "/v1/queries"), 404],
  ];
  for (const [adapter, request, status] of cases) assert.equal((await adapter.fetch(request)).status, status, request.url);
  assert.equal(e.LEAF.calls.length, 0);
  assert.equal(e.nativeCalls.length, 0);
});

test("the native adapter reaches the NativeExecutor through the leaf secret and the gate", async () => {
  const e = privateEnv();
  assert.equal((await new NativeOutbound({}, e).fetch(task("axon-native.internal", "/v3/tasks"))).status, 200);
  const [call] = e.nativeCalls;
  assert.equal(new URL(call.url).pathname, "/v3/tasks", "the /native prefix is stripped as on the public route");
  assert.equal(call.method, "POST");
  assert.equal(call.body, '{"t":1}');
  assert.equal(call.headers.get(LEAF_HEADER), LEAF_SECRET);
  const unauthenticated = task("axon-native.internal", "/v3/tasks", { headers: {} });
  assert.equal((await new NativeOutbound({}, e).fetch(unauthenticated)).status, 401);
  assert.equal(e.nativeCalls.length, 1);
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
    assert.equal(door.status, 503);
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
    setInactivityTimeout: async () => {},
    getTcpPort: () => ({ fetch: async () => new Response("ok") }),
  };
}

test("the coordinator registers exactly its two fixed intercepts before start and ignores endpoint vars", async () => {
  const c = container();
  const exportsStub = { LeafOutbound: "leaf-stub", NativeOutbound: "native-stub" };
  const e = privateEnv({ LEAF_ENDPOINTS: "https://evil.example", NATIVE_ENDPOINTS: "https://evil.example/native" });
  const ctx = { container: c, exports: exportsStub, storage: { setAlarm: async () => {} } };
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

test("the private bridge forwards only the door's client routes and only on loopback", async () => {
  const { bridge } = await import("../tools/private-bridge/bridge.js");
  const door = recorder();
  const e = { DOOR: door };
  assert.equal((await bridge(new Request("http://127.0.0.1:8787/v1/queries", { method: "POST", headers: { "x-axon-coordinator-secret": "s" }, body: "{}" }), e)).status, 200);
  assert.equal(door.calls[0].headers.get("x-axon-coordinator-secret"), "s");
  assert.equal(new URL(door.calls[0].url).pathname, "/v1/queries");
  assert.equal((await bridge(new Request("http://example.com/v1/queries"), e)).status, 403);
  assert.equal((await bridge(new Request("http://127.0.0.1/native/v3/tasks"), e)).status, 404);
  assert.equal((await bridge(new Request("http://127.0.0.1/v1/queries"), {})).status, 503);
  assert.equal(door.calls.length, 1);
});
