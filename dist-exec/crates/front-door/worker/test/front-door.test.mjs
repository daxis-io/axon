// Unit tests of every hop's authentication and forwarding in the front door Worker, with fake
// bindings (no Cloudflare account, no network): `node --test test/`.
import { test } from "node:test";
import assert from "node:assert/strict";
import worker, { CoordinatorContainer, Execution, NativeExecutor } from "../src/index.js";
import { COORDINATOR_HEADER, LEAF_HEADER, secretEquals, stopRecordKey, validExecutionId } from "../src/lib.js";
import * as entry from "../src/index.js";

const COORDINATOR_SECRET = "coordinator-secret";
const LEAF_SECRET = "leaf-secret";

function namespace(handler) {
  const calls = [];
  return {
    calls,
    idFromName: (name) => name,
    get: (id) => ({
      fetch: async (request) => {
        calls.push({ id, url: request.url, method: request.method, headers: request.headers });
        return handler(id, request);
      },
    }),
  };
}

function env(overrides = {}) {
  return {
    COORDINATOR_SECRET,
    LEAF_SHARED_SECRET: LEAF_SECRET,
    OUTPUT_URI_PREFIX: "s3://exports/e2e/",
    NATIVE_INSTANCES: "2",
    EXECUTION: namespace(() => Response.json({ state: "published" })),
    COORDINATOR: namespace(() => Response.json({ state: "published" })),
    NATIVE_EXECUTOR: namespace(() => new Response("{}")),
    ...overrides,
  };
}

function query(id = "q-1", secret = COORDINATOR_SECRET) {
  const headers = { "content-type": "application/json" };
  if (secret !== null) headers[COORDINATOR_HEADER] = secret;
  return new Request("https://door/v1/queries", {
    method: "POST",
    headers,
    body: JSON.stringify({ execution_id: id, deadline_ms: 1000, query: {} }),
  });
}

test("the entry module exports only the handler and the Durable Object classes", () => {
  // workerd treats every export of the entry module as an entrypoint.
  assert.deepEqual(Object.keys(entry).sort(), ["CoordinatorContainer", "Execution", "NativeExecutor", "default"]);
});

test("secrets compare exactly and never match when empty", () => {
  assert.ok(secretEquals("abc", "abc"));
  for (const [a, b] of [["abc", "abd"], ["abc", "ab"], ["abc", "abcd"], ["", ""], ["abc", ""], [undefined, "x"]]) {
    assert.equal(secretEquals(a, b), false, `${a} ${b}`);
  }
  assert.equal(stopRecordKey("s3://exports/e2e/"), "e2e/_ops/stop.json");
  assert.equal(stopRecordKey("r2://exports/"), "_ops/stop.json");
  assert.equal(stopRecordKey("s3://exports/e2e"), null);
  assert.ok(validExecutionId("bench_W1-c8-3"));
  for (const bad of ["", "_control", "a/b", "a".repeat(65), "a.b"]) assert.equal(validExecutionId(bad), false);
});

test("the Worker needs the coordinator secret and routes a query to its own Durable Object", async () => {
  const e = env();
  for (const secret of [null, "", "wrong", LEAF_SECRET]) {
    const response = await worker.fetch(query("q-1", secret), e);
    assert.equal(response.status, 401);
    assert.deepEqual(await response.json(), { error: "unauthorized" });
  }
  for (const path of ["/v1/metrics", "/v1/queries/q-1", "/v1/queries/q-1/cancel"]) {
    assert.equal((await worker.fetch(new Request(`https://door${path}`), e)).status, 401, path);
  }
  assert.equal(e.EXECUTION.calls.length, 0);
  const response = await worker.fetch(query("q-7"), e);
  assert.equal(response.status, 200);
  assert.equal(e.EXECUTION.calls.length, 1);
  assert.equal(e.EXECUTION.calls[0].id, "q-7");
  assert.equal(e.EXECUTION.calls[0].headers.get(COORDINATOR_HEADER), COORDINATOR_SECRET);
  assert.equal((await worker.fetch(query("_control"), e)).status, 400);
  assert.equal((await (await worker.fetch(new Request("https://door/healthz"), e)).text()), "ok");
});

test("the Worker refuses queries while STOP is set and fails closed when it cannot read it", async () => {
  const stopped = env({ CONTROL: { head: async (key) => (key === "e2e/_ops/stop.json" ? {} : null) } });
  const response = await worker.fetch(query(), stopped);
  assert.equal(response.status, 503);
  assert.equal(response.headers.get("retry-after"), "5");
  assert.deepEqual(await response.json(), { error: "stopped" });
  assert.equal(stopped.EXECUTION.calls.length, 0);
  const broken = env({ CONTROL: { head: async () => { throw new Error("r2 down"); } } });
  assert.deepEqual(await (await worker.fetch(query(), broken)).json(), { error: "stop_unknown" });
  const running = env({ CONTROL: { head: async () => null } });
  assert.equal((await worker.fetch(query(), running)).status, 200);
});

test("the native executor service route needs the leaf secret", async () => {
  const e = env();
  for (const secret of [undefined, "wrong", COORDINATOR_SECRET]) {
    const headers = secret === undefined ? {} : { [LEAF_HEADER]: secret };
    const response = await worker.fetch(new Request("https://door/native/v3/tasks", { method: "POST", headers, body: "{}" }), e);
    assert.equal(response.status, 401);
  }
  assert.equal(e.NATIVE_EXECUTOR.calls.length, 0);
  const response = await worker.fetch(
    new Request("https://door/native/v3/tasks", { method: "POST", headers: { [LEAF_HEADER]: LEAF_SECRET }, body: "{}" }),
    e,
  );
  assert.equal(response.status, 200);
  const call = e.NATIVE_EXECUTOR.calls[0];
  assert.match(call.id, /^native-[01]$/);
  assert.equal(new URL(call.url).pathname, "/v3/tasks");
  assert.equal(call.headers.get(LEAF_HEADER), LEAF_SECRET);
});

function storage() {
  const map = new Map();
  return {
    map,
    get: async (k) => map.get(k),
    put: async (k, v) => map.set(k, v),
    setAlarm: async (at) => map.set("alarm", at),
  };
}

test("the execution Durable Object checks the secret, forwards, records and replays", async () => {
  let answers = [Response.json({ error: "busy" }, { status: 503, headers: { "retry-after": "2" } }), Response.json({ state: "published", manifest: {} })];
  const e = env({ COORDINATOR: namespace(() => answers.shift()) });
  const ctx = { storage: storage() };
  const execution = new Execution(ctx, e);
  assert.equal((await execution.fetch(query("q-1", "wrong"))).status, 401);
  assert.equal(e.COORDINATOR.calls.length, 0);
  // A refusal before admission is not recorded: the id may be sent again.
  const busy = await execution.fetch(query());
  assert.equal(busy.status, 503);
  assert.equal(busy.headers.get("retry-after"), "2");
  assert.equal(await ctx.storage.get("answer"), undefined);
  const published = await execution.fetch(query());
  assert.equal(published.status, 200);
  assert.equal(e.COORDINATOR.calls.length, 2);
  assert.equal(e.COORDINATOR.calls[1].headers.get(COORDINATOR_HEADER), COORDINATOR_SECRET);
  assert.ok(ctx.storage.map.get("alarm") > Date.now());
  // Replayed from the Durable Object's record, without the coordinator.
  const replay = await execution.fetch(query());
  assert.deepEqual(await replay.json(), { state: "published", manifest: {} });
  assert.equal(e.COORDINATOR.calls.length, 2);
  // The deadline alarm does nothing once an answer is recorded.
  await execution.alarm();
  assert.equal(e.COORDINATOR.calls.length, 2);
});

test("an unanswered execution's alarm cancels it at the coordinator", async () => {
  const e = env();
  const ctx = { storage: storage() };
  await ctx.storage.put("execution_id", "q-9");
  await new Execution(ctx, e).alarm();
  assert.equal(new URL(e.COORDINATOR.calls[0].url).pathname, "/v1/queries/q-9/cancel");
  assert.equal(e.COORDINATOR.calls[0].headers.get(COORDINATOR_HEADER), COORDINATOR_SECRET);
});

test("container classes check their secret and forward only to loopback stubs locally", async (t) => {
  const seen = [];
  t.mock.method(globalThis, "fetch", async (url, init) => {
    seen.push({ url, headers: new Headers(init.headers) });
    return new Response("ok");
  });
  const local = env({ LOCAL_CONTAINER_STUBS: "1", COORDINATOR_URL: "http://127.0.0.1:8090", NATIVE_EXECUTOR_URL: "http://127.0.0.1:8080/" });
  const coordinatorDo = new CoordinatorContainer({}, local);
  const ask = (secret) =>
    new Request("https://coordinator/v1/queries", { method: "POST", headers: secret ? { [COORDINATOR_HEADER]: secret } : {}, body: "{}" });
  assert.equal((await coordinatorDo.fetch(ask())).status, 401);
  assert.equal((await coordinatorDo.fetch(ask("wrong"))).status, 401);
  assert.equal((await coordinatorDo.fetch(ask(COORDINATOR_SECRET))).status, 200);
  assert.equal(seen[0].url, "http://127.0.0.1:8090/v1/queries");
  assert.equal(seen[0].headers.get(COORDINATOR_HEADER), COORDINATOR_SECRET);
  const nativeDo = new NativeExecutor({}, local);
  const task = (secret) =>
    new Request("https://native/v3/tasks", { method: "POST", headers: secret ? { [LEAF_HEADER]: secret } : {}, body: "{}" });
  assert.equal((await nativeDo.fetch(task("wrong"))).status, 401);
  assert.equal((await nativeDo.fetch(task(LEAF_SECRET))).status, 200);
  assert.equal(seen[1].url, "http://127.0.0.1:8080/v3/tasks");
  assert.equal((await nativeDo.fetch(new Request("https://native/healthz"))).status, 200);
  // A stub never forwards off loopback, and needs the explicit local flag.
  for (const bad of [
    env({ LOCAL_CONTAINER_STUBS: "1", COORDINATOR_URL: "https://coordinator.example.com" }),
    env({ COORDINATOR_URL: "http://127.0.0.1:8090" }),
  ]) {
    const response = await new CoordinatorContainer({}, bad).fetch(ask(COORDINATOR_SECRET));
    assert.equal(response.status, 503);
  }
  assert.equal(seen.length, 3);
});

test("a hosted container starts with every guard and stops when idle", async () => {
  const calls = [];
  const alarms = [];
  let running = false;
  const container = {
    get running() { return running; },
    start: (options) => { calls.push(["start", options]); running = true; },
    destroy: async () => { calls.push(["destroy"]); running = false; },
    setInactivityTimeout: async (ms) => calls.push(["inactivity", ms]),
    getTcpPort: (port) => ({ fetch: async (url) => { calls.push(["fetch", port, url]); return new Response("ok"); } }),
  };
  const ctx = { container, storage: { setAlarm: async (at) => alarms.push(at) } };
  const e = env({ CONTAINER_IDLE_TIMEOUT_MS: "1000", STOP_OWNER: "ops on-call", CLOUDFLARE_ACCOUNT_ID: "x" });
  const coordinatorDo = new CoordinatorContainer(ctx, e);
  const request = new Request("https://coordinator/v1/queries", { method: "POST", headers: { [COORDINATOR_HEADER]: COORDINATOR_SECRET }, body: "{}" });
  assert.equal((await coordinatorDo.fetch(request)).status, 200);
  const [, options] = calls[0];
  assert.deepEqual(options.entrypoint.slice(0, 5), ["axon-front-door", "serve", "--allow-hosted", "--hosted-target", "cloudflare"]);
  assert.ok(options.entrypoint.includes("--spend-cap-usd") && options.entrypoint.includes("50"));
  assert.ok(options.entrypoint.includes("ops on-call"));
  assert.equal(options.env.COORDINATOR_SECRET, COORDINATOR_SECRET);
  assert.deepEqual(calls[1], ["inactivity", 1000]);
  assert.deepEqual(calls[2], ["fetch", 8090, "http://container/v1/queries"]);
  assert.equal(alarms.length, 1);
  // The idle alarm stops it (nothing in flight); a second request starts it again.
  await coordinatorDo.alarm();
  assert.deepEqual(calls.at(-1), ["destroy"]);
  assert.equal(running, false);
});
