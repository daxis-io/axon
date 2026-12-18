// The private task bridge: fake-binding unit tests plus a real workerd (Miniflare) boundary run.
// No Cloudflare account, container runtime or network: `node --test test/`.
import { test } from "node:test";
import assert from "node:assert/strict";
import { registerHooks, createRequire } from "node:module";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { LEAF_HEADER } from "../src/lib.js";

const hooks = registerHooks({
  resolve(specifier, context, nextResolve) {
    if (specifier === "cloudflare:workers") {
      return { url: "data:text/javascript,export class WorkerEntrypoint { constructor(ctx, env) { this.ctx = ctx; this.env = env; } }", shortCircuit: true };
    }
    return nextResolve(specifier, context);
  },
});
const entry = await import("../src/index.js");
hooks.deregister();
const { CoordinatorContainer, TaskBridge } = entry;

const SECRET = "leaf-secret";
const hosted = { ALLOW_HOSTED: "1", SPEND_CAP_USD: "1", STOP_OWNER: "test", CLOUDFLARE_ACCOUNT_ID: "0".repeat(32),
  CONTROL_BUCKET: "control", OUTPUT_URI_PREFIX: "r2://exchange/bench/", BUCKET_ALLOWLIST: "exchange,control" };

function recorder(label, status = 200, headers = {}) {
  const calls = [];
  return { calls, fetch: async (request) => { calls.push({ label, url: request.url, method: request.method, headers: Object.fromEntries(request.headers), body: await request.text() }); return new Response("{\"ok\":true}", { status, headers }); } };
}
function nativeNs(rec) {
  return { idFromName: (n) => n, get: () => ({ fetch: (r) => rec.fetch(r) }) };
}
function env(over = {}) {
  const leaf = recorder("leaf", 200, { "retry-after": "3", "x-axon-export-metrics": "m" });
  const nativeRec = recorder("native");
  return { leaf, nativeRec, e: { ...hosted, TASK_BRIDGE: "1", LEAF_SHARED_SECRET: SECRET, NATIVE_INSTANCES: "2", LEAF_TASKS: leaf, NATIVE_EXECUTOR: nativeNs(nativeRec), ...over } };
}
function post(host, path = "/v3/tasks", init = {}) {
  return new Request(`http://${host}${path}`, { method: "POST", headers: { "content-type": "application/json", [LEAF_HEADER]: SECRET, ...init.headers }, body: init.body ?? '{"t":1}' });
}
const bridge = (target, e) => new TaskBridge({ props: { target } }, e);

test("leaf and native task dispatch route to their own destination, unchanged", async () => {
  const { e, leaf, nativeRec } = env();
  for (const path of ["/scan", "/v3/tasks"]) {
    const l = await bridge("leaf", e).fetch(post("axon-leaf.task.internal", path, { headers: { "x-extra": "no" } }));
    assert.equal(l.status, 200);
    assert.equal(l.headers.get("retry-after"), "3", "response headers (retry/backpressure) survive");
    assert.equal(l.headers.get("x-axon-export-metrics"), "m");
    const n = await bridge("native", e).fetch(post("axon-native.task.internal", path));
    assert.equal(n.status, 200);
  }
  const withCharset = await bridge("leaf", e).fetch(post("axon-leaf.task.internal", "/scan", { headers: { "content-type": "Application/JSON; charset=utf-8" } }));
  assert.equal(withCharset.status, 200);
  assert.equal(leaf.calls.length, 3);
  assert.equal(nativeRec.calls.length, 2);
  const c = leaf.calls[1];
  assert.equal(c.url, "https://leaf.task.internal/v3/tasks");
  assert.equal(c.headers[LEAF_HEADER], SECRET, "same credential, not widened");
  assert.equal(c.headers["x-extra"], undefined, "other headers are not forwarded");
  assert.equal(c.body, '{"t":1}');
  assert.equal(new URL(nativeRec.calls[1].url).pathname, "/v3/tasks");
});

test("typed refusals pass through untouched (STOP, cancel, deadline)", async () => {
  const stopped = { fetch: async () => Response.json({ error: "stopped" }, { status: 503, headers: { "retry-after": "5" } }) };
  const { e } = env({ LEAF_TASKS: stopped });
  const r = await bridge("leaf", e).fetch(post("axon-leaf.task.internal"));
  assert.equal(r.status, 503);
  assert.deepEqual(await r.json(), { error: "stopped" });
  assert.equal(r.headers.get("retry-after"), "5");
  // A redirect is never followed or relayed.
  const { e: e2 } = env({ LEAF_TASKS: { fetch: async () => new Response(null, { status: 302, headers: { location: "https://elsewhere" } }) } });
  assert.equal((await bridge("leaf", e2).fetch(post("axon-leaf.task.internal"))).status, 502);
});

test("a wrong target, host, path, method, port or body is refused before any destination", async () => {
  const { e, leaf, nativeRec } = env();
  const cases = [
    ["leaf", post("axon-native.task.internal"), 404],
    ["native", post("axon-leaf.task.internal"), 404],
    ["leaf", post("evil.example.com"), 404],
    ["leaf", post("axon-leaf.task.internal", "/v1/metrics"), 404],
    ["leaf", post("axon-leaf.task.internal", "/v3/tasks/../scan"), 404],
    ["leaf", post("axon-leaf.task.internal:8080"), 404],
    ["leaf", post("axon-leaf.task.internal", "/scan?x=1"), 404],
    ["leaf", new Request("http://axon-leaf.task.internal/scan", { method: "GET" }), 405],
    ["leaf", post("axon-leaf.task.internal", "/scan", { headers: { "content-type": "text/plain" } }), 415],
    ["leaf", post("axon-leaf.task.internal", "/scan", { headers: { "content-type": "application/jsonx" } }), 415],
    ["leaf", post("axon-leaf.task.internal", "/scan", { headers: { [LEAF_HEADER]: "" } }), 401],
    ["native", post("axon-native.task.internal", "/scan", { headers: { [LEAF_HEADER]: "wrong" } }), 401],
    ["leaf", post("axon-leaf.task.internal", "/scan", { body: "x".repeat(16 * 1024 * 1024 + 1) }), 413],
    ["other", post("axon-leaf.task.internal"), 404],
    [undefined, post("axon-leaf.task.internal"), 404],
  ];
  for (const [target, request, status] of cases) {
    assert.equal((await bridge(target, e).fetch(request)).status, status, `${target} ${request.url}`);
  }
  assert.equal(leaf.calls.length + nativeRec.calls.length, 0);
});

test("the bridge fails closed: off, missing bindings, or an unauthorized hosted gate", async () => {
  for (const over of [{ TASK_BRIDGE: undefined }, { LEAF_TASKS: undefined }, { NATIVE_EXECUTOR: undefined }]) {
    const { e } = env(over);
    const r = await bridge("leaf", e).fetch(post("axon-leaf.task.internal"));
    assert.equal(r.status, 503);
    assert.deepEqual(await r.json(), { error: "task_bridge_unconfigured" });
  }
  const { e, leaf } = env({ ALLOW_HOSTED: "0" });
  const r = await bridge("leaf", e).fetch(post("axon-leaf.task.internal"));
  assert.equal(r.status, 503);
  assert.equal((await r.json()).error, "hosted_not_authorized");
  assert.equal(leaf.calls.length, 0);
});

function memoryStorage() {
  const data = new Map();
  const storage = { setAlarm: async () => {}, get: async (k) => data.get(k), put: async (k, v) => { data.set(k, v); }, delete: async (k) => { data.delete(k); }, sync: async () => {}, data };
  return storage;
}
function container(log) {
  return {
    running: false,
    start: (o) => log.push(["start", o]),
    setInactivityTimeout: async () => {},
    interceptOutboundHttp: async (addr, binding) => log.push(["intercept", addr, binding]),
    interceptAllOutboundHttp: async () => log.push(["ALL"]),
    getTcpPort: () => ({ fetch: async () => new Response("{}") }),
  };
}
const coordRequest = () => new Request("https://coordinator/v1/metrics", { headers: { "x-axon-coordinator-secret": "c" } });
const exportsFor = (log) => ({ TaskBridge: (o) => ({ bridge: o.props }) });

test("the coordinator registers exactly two hostname intercepts before it starts, with bridge endpoints", async () => {
  const log = [];
  const { e } = env({ COORDINATOR_SECRET: "c", LEAF_ENDPOINTS: "https://not-provisioned.invalid", NATIVE_ENDPOINTS: "https://not-provisioned.invalid/native" });
  const ctx = { container: container(log), exports: exportsFor(log), storage: memoryStorage() };
  const response = await new CoordinatorContainer(ctx, e).fetch(coordRequest());
  assert.equal(response.status, 200);
  assert.deepEqual(log.map((x) => x[0]), ["intercept", "intercept", "start"]);
  // Literal names, independent of the production constants: hostname HTTP rules take a bare
  // hostname (docs: interceptOutboundHttp("my.kv", ...)); `host:port` is the IP-rule form.
  assert.deepEqual(log.slice(0, 2).map((x) => [x[1], x[2].bridge.target]), [
    ["axon-leaf.task.internal", "leaf"], ["axon-native.task.internal", "native"]]);
  const start = log[2][1];
  assert.equal(start.env.LEAF_ENDPOINTS, "http://axon-leaf.task.internal");
  assert.equal(start.env.NATIVE_ENDPOINTS, "http://axon-native.task.internal");
});

test("with the bridge off the coordinator is started exactly as before, with no intercept", async () => {
  const log = [];
  const { e } = env({ TASK_BRIDGE: undefined, COORDINATOR_SECRET: "c", LEAF_ENDPOINTS: "https://leaf.example", NATIVE_ENDPOINTS: "https://door.example/native" });
  const ctx = { container: container(log), exports: exportsFor(log), storage: memoryStorage() };
  assert.equal((await new CoordinatorContainer(ctx, e).fetch(coordRequest())).status, 200);
  assert.deepEqual(log.map((x) => x[0]), ["start"]);
  assert.equal(log[0][1].env.LEAF_ENDPOINTS, "https://leaf.example");
  assert.equal(log[0][1].env.NATIVE_ENDPOINTS, "https://door.example/native");
});

test("an enabled bridge never starts the coordinator without its bindings or the intercept API", async () => {
  for (const [over, ctxOver] of [[{ LEAF_TASKS: undefined }, {}], [{}, { exports: {} }], [{}, { noIntercept: true }]]) {
    const log = [];
    const { e } = env({ COORDINATOR_SECRET: "c", ...over });
    const c = container(log);
    if (ctxOver.noIntercept) delete c.interceptOutboundHttp;
    const ctx = { container: c, exports: exportsFor(log), storage: memoryStorage(), ...ctxOver };
    delete ctx.noIntercept;
    const r = await new CoordinatorContainer(ctx, e).fetch(coordRequest());
    assert.equal(r.status, 503);
    assert.deepEqual(await r.json(), { error: "task_bridge_unconfigured" });
    assert.equal(log.filter((x) => x[0] === "start").length, 0);
    assert.equal(log.filter((x) => x[0] === "ALL").length, 0);
  }
});

// ---- real workerd (Miniflare): the Service binding to the named entrypoint with props ----
test("pinned workerd routes both targets through the TaskBridge entrypoint", async () => {
  const worker = dirname(dirname(fileURLToPath(import.meta.url)));
  const require = createRequire(join(worker, "../../scan-leaf-worker/package.json"));
  const { build } = require("esbuild");
  const { Miniflare, convertV4MiniflareOptions } = require("miniflare");
  // The real Worker graph; only the NativeExecutor class is swapped for an echo (no container here).
  const { outputFiles } = await build({
    absWorkingDir: worker, bundle: true, write: false, format: "esm", external: ["cloudflare:workers"],
    stdin: { resolveDir: worker, contents: `import { DurableObject } from "cloudflare:workers";
      export { TaskBridge, Execution, CoordinatorContainer } from "./src/index.js";
      export class NativeExecutor extends DurableObject { fetch(r) { return Response.json({ native: new URL(r.url).pathname, secret: r.headers.get("${LEAF_HEADER}") }); } }
      export default { fetch() { return new Response("n/a"); } };` },
  });
  const common = { compatibilityDate: "2026-11-01", modules: true };
  const mf = new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", cf: false, telemetry: { enabled: false },
    workers: [
      {
        ...common, name: "caller",
        script: `export default { async fetch(req, env) { const u = new URL(req.url); const t = u.searchParams.get("t");
          return env[t].fetch(new Request("http://" + u.searchParams.get("h") + u.searchParams.get("p"), { method: req.method, headers: req.headers, body: req.body })); } }`,
        serviceBindings: {
          leaf: { name: "front-door", entrypoint: "TaskBridge", props: { target: "leaf" } },
          native: { name: "front-door", entrypoint: "TaskBridge", props: { target: "native" } },
        },
      },
      { ...common, name: "scan", script: 'export default { async fetch(r) { return Response.json({ leaf: new URL(r.url).pathname, secret: r.headers.get("x-leaf-shared-secret"), body: await r.text() }, { headers: { "retry-after": "7" } }); } }' },
      {
        ...common, name: "front-door", script: outputFiles[0].text,
        durableObjects: { NATIVE_EXECUTOR: "NativeExecutor", EXECUTION: "Execution", COORDINATOR: "CoordinatorContainer" },
        serviceBindings: { LEAF_TASKS: "scan" },
        bindings: { ...hosted, TASK_BRIDGE: "1", LEAF_SHARED_SECRET: SECRET, NATIVE_INSTANCES: "2" },
      },
    ],
  }));
  const call = (t, h, p, init = {}) => mf.dispatchFetch(`http://localhost/?t=${t}&h=${h}&p=${encodeURIComponent(p)}`, {
    method: "POST", headers: { "content-type": "application/json", [LEAF_HEADER]: SECRET, ...init.headers }, body: '{"task":1}' });
  try {
    const leaf = await call("leaf", "axon-leaf.task.internal", "/v3/tasks");
    assert.equal(leaf.status, 200);
    assert.equal(leaf.headers.get("retry-after"), "7");
    assert.deepEqual(await leaf.json(), { leaf: "/v3/tasks", secret: SECRET, body: '{"task":1}' });
    const nativeOk = await call("native", "axon-native.task.internal", "/scan");
    assert.equal(nativeOk.status, 200);
    assert.deepEqual(await nativeOk.json(), { native: "/scan", secret: SECRET });
    // Wrong target / host / secret never reach a destination.
    assert.equal((await call("leaf", "axon-native.task.internal", "/scan")).status, 404);
    assert.equal((await call("native", "axon-native.task.internal", "/v1/metrics")).status, 404);
    assert.equal((await call("native", "axon-native.task.internal", "/scan", { headers: { [LEAF_HEADER]: "wrong" } })).status, 401);
  } finally {
    await mf.dispose();
  }
});

// ---- single flight and warm-container activation (fake container; no task call may be made) ----
function gatedContainer(log) {
  let release;
  const gate = new Promise((r) => { release = r; });
  const c = container(log);
  c.interceptOutboundHttp = async (addr, binding) => { log.push(["intercept", addr, binding]); await gate; };
  c.start = (o) => { log.push(["start", o]); c.running = true; };
  c.destroy = async () => { log.push(["destroy"]); c.running = false; };
  c.getTcpPort = () => ({ fetch: async (url) => { log.push(["task-call", url]); return new Response("{}"); } });
  return { c, release };
}

test("concurrent cold starts register and start once, and all callers share the outcome", async () => {
  const log = [];
  const { c, release } = gatedContainer(log);
  const { e } = env({ COORDINATOR_SECRET: "c" });
  const door = new CoordinatorContainer({ container: c, exports: exportsFor(log), storage: memoryStorage() }, e);
  const calls = [door.fetch(coordRequest()), door.fetch(coordRequest()), door.fetch(coordRequest())];
  await new Promise((r) => setTimeout(r, 10)); // all three are inside the first registration
  assert.equal(log.filter((x) => x[0] === "start").length, 0);
  release();
  const responses = await Promise.all(calls);
  assert.deepEqual(responses.map((r) => r.status), [200, 200, 200]);
  assert.equal(log.filter((x) => x[0] === "intercept").length, 2, "one registration pair");
  assert.equal(log.filter((x) => x[0] === "start").length, 1, "one start");
  assert.equal(log.filter((x) => x[0] === "task-call").length, 3, "served only after activation");
});

test("a failed registration is shared by concurrent callers, starts nothing, and a later call retries", async () => {
  const log = [];
  const c = container(log);
  let fail = true;
  c.interceptOutboundHttp = async (addr) => { log.push(["intercept", addr]); await new Promise((r) => setTimeout(r, 5)); if (fail) throw new Error("boom"); };
  c.start = (o) => { log.push(["start", o]); c.running = true; };
  const { e } = env({ COORDINATOR_SECRET: "c" });
  const door = new CoordinatorContainer({ container: c, exports: exportsFor(log), storage: memoryStorage() }, e);
  const results = await Promise.allSettled([door.fetch(coordRequest()), door.fetch(coordRequest())]);
  assert.ok(results.every((r) => r.status === "rejected"));
  assert.equal(log.filter((x) => x[0] === "intercept").length, 1, "one flight, not one per caller");
  assert.equal(log.filter((x) => x[0] === "start").length, 0);
  fail = false;
  assert.equal((await door.fetch(coordRequest())).status, 200);
  assert.equal(log.filter((x) => x[0] === "start").length, 1);
});

async function warm(over, later) {
  // Cold start with `over`, then a restarted Durable Object (fresh instance, same storage and the
  // still-running container) under `later` settings.
  const log = [];
  const storage = memoryStorage();
  const c = container(log);
  c.start = (o) => { log.push(["start", o]); c.running = true; };
  c.destroy = async () => { log.push(["destroy"]); c.running = false; };
  c.getTcpPort = () => ({ fetch: async (url) => { log.push(["task-call", url]); return new Response("{}"); } });
  const base = { COORDINATOR_SECRET: "c", LEAF_ENDPOINTS: "https://leaf.example", NATIVE_ENDPOINTS: "https://door.example/native" };
  const ctx = { container: c, exports: exportsFor(log), storage };
  const first = new CoordinatorContainer(ctx, env({ ...base, ...over }).e);
  assert.equal((await first.fetch(coordRequest())).status, 200);
  log.length = 0;
  const second = new CoordinatorContainer(ctx, env({ ...base, ...later }).e);
  return { log, second };
}

test("a warm coordinator started with the same settings is reused after a Durable Object restart", async () => {
  const { log, second } = await warm({}, {});
  assert.equal((await second.fetch(coordRequest())).status, 200);
  assert.deepEqual(log.map((x) => x[0]), ["task-call"], "no restart, no re-registration");
});

const queryRequest = () => new Request("https://coordinator/v1/queries", { method: "POST", headers: { "x-axon-coordinator-secret": "c" }, body: "{}" });
const cancelRequest = () => new Request("https://coordinator/v1/queries/q-1/cancel", { method: "POST", headers: { "x-axon-coordinator-secret": "c" } });
const statusRequest = () => new Request("https://coordinator/v1/queries/q-1", { headers: { "x-axon-coordinator-secret": "c" } });
const count = (log, kind) => log.filter((x) => x[0] === kind).length;

test("stale settings (bridge on to off and off to on) forward no new query, never stop, even after DO replacement", async () => {
  for (const [over, later] of [[{ TASK_BRIDGE: undefined }, {}], [{}, { TASK_BRIDGE: undefined }]]) {
    const { log, second } = await warm(over, later);
    for (const make of [coordRequest, queryRequest, queryRequest]) {
      const r = await second.fetch(make());
      assert.equal(r.status, 503);
      assert.deepEqual(await r.json(), { error: "container_config_stale" });
      assert.equal(r.headers.get("retry-after"), "5");
    }
    assert.equal(count(log, "task-call"), 0, "no request reached the stale coordinator");
    assert.equal(count(log, "destroy"), 0, "never stopped on a volatile in-flight count");
    assert.equal(count(log, "start"), 0);
    // Admitted work keeps its status and cancel paths: neither dispatches a task.
    assert.equal((await second.fetch(cancelRequest())).status, 200);
    assert.equal((await second.fetch(statusRequest())).status, 200);
    assert.equal(count(log, "task-call"), 2);
  }
});

test("a legacy warm coordinator with no start record keeps serving direct traffic untouched while the bridge is off", async () => {
  const log = [];
  const c = container(log);
  c.running = true;
  c.destroy = async () => { log.push(["destroy"]); };
  c.getTcpPort = () => ({ fetch: async () => { log.push(["task-call"]); return new Response("{}"); } });
  const storage = memoryStorage();
  const base = { COORDINATOR_SECRET: "c", TASK_BRIDGE: undefined, LEAF_ENDPOINTS: "https://leaf.example", NATIVE_ENDPOINTS: "https://door.example/native" };
  const door = new CoordinatorContainer({ container: c, exports: exportsFor(log), storage }, env(base).e);
  assert.equal((await door.fetch(coordRequest())).status, 200);
  assert.equal((await door.fetch(queryRequest())).status, 200);
  assert.deepEqual(log.map((x) => x[0]), ["task-call", "task-call"]);
  assert.equal(storage.data.size, 0, "no record is invented for a process whose launch is unknown");
  // The same process under the bridge is NOT legacy-admitted: new-mode work needs a committed record.
  const bridged = new CoordinatorContainer({ container: c, exports: exportsFor(log), storage }, env({ COORDINATOR_SECRET: "c" }).e);
  const r = await bridged.fetch(queryRequest());
  assert.equal(r.status, 503);
  assert.deepEqual(log.map((x) => x[0]), ["task-call", "task-call"]);
});

test("a cold start records pending before container.start and commits only after a complete start", async () => {
  const log = [];
  const storage = memoryStorage();
  const c = container(log);
  c.start = (o) => { log.push(["start", storage.data.get("start_state")]); c.running = true; };
  c.setInactivityTimeout = async () => { log.push(["timeout", storage.data.get("start_state")]); };
  const door = new CoordinatorContainer({ container: c, exports: exportsFor(log), storage }, env({ COORDINATOR_SECRET: "c" }).e);
  assert.equal((await door.fetch(coordRequest())).status, 200);
  assert.deepEqual(log.filter((x) => x[0] === "start" || x[0] === "timeout"), [["start", { state: "pending" }], ["timeout", { state: "pending" }]]);
  assert.equal(storage.data.get("start_state").state, "committed");
});

test("an interrupted start never lets the previous committed record authorize the live process", async () => {
  for (const later of [{}, { TASK_BRIDGE: undefined, LEAF_ENDPOINTS: "https://leaf.example", NATIVE_ENDPOINTS: "https://door.example/native" }]) {
    const log = [];
    const storage = memoryStorage();
    const c = container(log);
    c.start = (o) => { log.push(["start"]); c.running = true; };
    c.destroy = async () => { log.push(["destroy"]); c.running = false; };
    c.getTcpPort = () => ({ fetch: async () => { log.push(["task-call"]); return new Response("{}"); } });
    const ctx = { container: c, exports: exportsFor(log), storage };
    // 1. A committed start under the bridge.
    const first = new CoordinatorContainer(ctx, env({ COORDINATOR_SECRET: "c" }).e);
    assert.equal((await first.fetch(coordRequest())).status, 200);
    // 2. The container stops; the next start is interrupted after container.start (inactivity setup error).
    c.running = false;
    c.setInactivityTimeout = async () => { throw new Error("reset"); };
    await assert.rejects(new CoordinatorContainer(ctx, env({ COORDINATOR_SECRET: "c" }).e).fetch(coordRequest()), /reset/);
    assert.equal(c.running, true);
    assert.deepEqual(storage.data.get("start_state"), { state: "pending" }, "the old commit was invalidated before the start");
    log.length = 0;
    // 3. A replaced Durable Object, with the OLD committed settings or a replacement, sees a live
    //    process with only a pending record: nothing is forwarded or stopped.
    const replaced = new CoordinatorContainer(ctx, env({ COORDINATOR_SECRET: "c", ...later }).e);
    for (const make of [coordRequest, queryRequest]) {
      const r = await replaced.fetch(make());
      assert.equal(r.status, 503);
      assert.deepEqual(await r.json(), { error: "container_config_stale" });
    }
    assert.deepEqual(log, []);
  }
});

test("a warm matching coordinator still needs the bridge prerequisites before any task client runs", async () => {
  const { log, second } = await warm({}, {});
  const base = { COORDINATOR_SECRET: "c", LEAF_ENDPOINTS: "https://leaf.example", NATIVE_ENDPOINTS: "https://door.example/native" };
  const ctxOf = (second_) => second_.process.ctx;
  for (const [what, mutate] of [
    ["binding", (ctx, e) => { e.LEAF_TASKS = undefined; }],
    ["entrypoint", (ctx) => { ctx.exports = {}; }],
    ["intercept API", (ctx) => { delete ctx.container.interceptOutboundHttp; }],
  ]) {
    const { e } = env(base);
    const ctx = { ...ctxOf(second) };
    ctx.container = Object.assign(Object.create(Object.getPrototypeOf(ctx.container)), ctx.container);
    mutate(ctx, e);
    log.length = 0;
    const door = new CoordinatorContainer(ctx, e);
    for (const make of [queryRequest, coordRequest]) {
      const r = await door.fetch(make());
      assert.equal(r.status, 503, what);
      assert.deepEqual(await r.json(), { error: "task_bridge_unconfigured" }, what);
    }
    assert.deepEqual(log, [], what);
    // Authenticated status and cancel of the already-running coordinator stay usable.
    for (const make of [statusRequest, cancelRequest]) assert.equal((await door.fetch(make())).status, 200, what);
    assert.deepEqual(log.map((x) => x[0]), ["task-call", "task-call"], what);
  }
});

test("the pending record is flushed before container.start; a deferred flush means zero starts", async () => {
  const log = [];
  const storage = memoryStorage();
  let release;
  storage.sync = () => { log.push(["sync", storage.data.get("start_state")]); return new Promise((r) => { release = r; }); };
  const c = container(log);
  c.start = () => { log.push(["start"]); c.running = true; };
  const door = new CoordinatorContainer({ container: c, exports: exportsFor(log), storage }, env({ COORDINATOR_SECRET: "c" }).e);
  const calls = [door.fetch(coordRequest()), door.fetch(coordRequest())];
  await new Promise((r) => setTimeout(r, 10));
  assert.equal(count(log, "start"), 0, "no start while the flush is pending");
  assert.deepEqual(log.filter((x) => x[0] === "sync"), [["sync", { state: "pending" }]], "one flush of the pending record");
  release();
  assert.deepEqual((await Promise.all(calls)).map((r) => r.status), [200, 200]);
  assert.deepEqual(log.filter((x) => x[0] === "sync" || x[0] === "start").map((x) => x[0]), ["sync", "start"]);
  assert.equal(storage.data.get("start_state").state, "committed");
});

test("a failed or missing durability flush fails closed with zero starts, then a later call retries", async () => {
  for (const broken of [() => { throw new Error("flush"); }, undefined]) {
    const log = [];
    const storage = memoryStorage();
    let healthy = false;
    storage.sync = broken === undefined ? undefined : async () => { if (!healthy) broken(); };
    const c = container(log);
    c.start = () => { log.push(["start"]); c.running = true; };
    const door = new CoordinatorContainer({ container: c, exports: exportsFor(log), storage }, env({ COORDINATOR_SECRET: "c" }).e);
    const results = await Promise.all([door.fetch(coordRequest()), door.fetch(coordRequest())]);
    for (const r of results) {
      assert.equal(r.status, 503);
      assert.deepEqual(await r.json(), { error: "start_record_unavailable" });
    }
    assert.equal(count(log, "start"), 0);
    if (broken !== undefined) {
      healthy = true;
      assert.equal((await door.fetch(coordRequest())).status, 200);
      assert.equal(count(log, "start"), 1);
    }
  }
});
