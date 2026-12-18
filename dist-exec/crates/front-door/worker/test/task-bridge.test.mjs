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
  return { setAlarm: async () => {}, get: async (k) => data.get(k), put: async (k, v) => { data.set(k, v); }, delete: async (k) => { data.delete(k); }, data };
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

test("a warm coordinator with stale task settings makes zero calls, drains, and then cold-starts", async () => {
  // bridge off -> on, and on -> off (rollback), each across a Durable Object restart.
  for (const [over, later] of [[{ TASK_BRIDGE: undefined }, {}], [{}, { TASK_BRIDGE: undefined }]]) {
    const { log, second } = await warm(over, later);
    const results = await Promise.all([second.fetch(coordRequest()), second.fetch(coordRequest())]);
    for (const r of results) {
      assert.equal(r.status, 503);
      assert.deepEqual(await r.json(), { error: "container_config_stale" });
      assert.equal(r.headers.get("retry-after"), "5");
    }
    assert.equal(log.filter((x) => x[0] === "task-call").length, 0, "no call reached the stale coordinator");
    assert.ok(log.filter((x) => x[0] === "destroy").length >= 1, "drained");
    assert.equal((await second.fetch(coordRequest())).status, 200);
    assert.equal(log.filter((x) => x[0] === "start").length, 1, "the next call cold-starts");
    assert.equal(log.at(-1)[0], "task-call");
  }
});

test("a running coordinator with no activation record (an older Worker version) fails closed", async () => {
  const log = [];
  const c = container(log);
  c.running = true;
  c.destroy = async () => { log.push(["destroy"]); c.running = false; };
  c.getTcpPort = () => ({ fetch: async () => { log.push(["task-call"]); return new Response("{}"); } });
  const { e } = env({ COORDINATOR_SECRET: "c" });
  const door = new CoordinatorContainer({ container: c, exports: exportsFor(log), storage: memoryStorage() }, e);
  const r = await door.fetch(coordRequest());
  assert.equal(r.status, 503);
  assert.deepEqual(log, [["destroy"]]);
});
