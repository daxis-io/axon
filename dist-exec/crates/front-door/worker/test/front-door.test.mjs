// Unit tests of every hop's authentication and forwarding in the front door Worker, with fake
// bindings (no Cloudflare account, no network): `node --test test/`.
import { test } from "node:test";
import assert from "node:assert/strict";
import { createHash, createHmac } from "node:crypto";
import { registerHooks } from "node:module";
import { readFileSync } from "node:fs";
// The local entry (wrangler dev) for the local-mode tests; the hosted entry for the hosted ones.
import worker, { CoordinatorContainer, Execution, NativeExecutor } from "../src/local.js";
import { COORDINATOR_HEADER, LEAF_HEADER, hostedMissing, secretEquals, validExecutionId } from "../src/lib.js";
import * as localEntry from "../src/local.js";
import { hostedNativeStartEnv } from "../tools/hosted-native-env.mjs";

// Provide only the runtime entrypoint base class. All bindings below are ordinary mocks.
const hooks = registerHooks({
  resolve(specifier, context, nextResolve) {
    if (specifier === "cloudflare:workers") {
      return { url: "data:text/javascript,export class WorkerEntrypoint { constructor(ctx, env) { this.env = env; } }", shortCircuit: true };
    }
    return nextResolve(specifier, context);
  },
});
const entry = await import("../src/index.js");
const { CountDispatch, default: countDefault } = await import("../src/count-dispatch.js");
hooks.deregister();
const { default: hostedWorker, CoordinatorContainer: HostedCoordinator, Execution: HostedExecution, NativeExecutor: HostedNative, StopStatus } = entry;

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

// The local (wrangler dev) shape by default: container stubs and a running CONTROL bucket.
function env(overrides = {}) {
  return {
    COORDINATOR_SECRET,
    LEAF_SHARED_SECRET: LEAF_SECRET,
    LOCAL_CONTAINER_STUBS: "1",
    CONTROL: { head: async () => null },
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

test("both hosted entries share the named STOP entrypoint", async () => {
  assert.deepEqual(Object.keys(localEntry).sort(), ["CoordinatorContainer", "Execution", "NativeExecutor", "default"]);
  assert.deepEqual(Object.keys(entry).sort(), ["CoordinatorContainer", "Execution", "NativeExecutor", "StopStatus", "default"]);
  assert.deepEqual(Object.getOwnPropertyNames(StopStatus.prototype).sort(), ["constructor", "fetch"]);
  const syntheticEntry = await import("../src/synthetic-hosted.js");
  assert.equal(syntheticEntry.StopStatus, StopStatus);
});

test("private COUNT dispatch verifies origin and receipt before the leaf call", async () => {
  const owner = "a".repeat(64);
  const execution = "b".repeat(64);
  const profile = "c".repeat(64);
  const key = "d".repeat(64);
  const deadline = Date.now() + 60_000;
  const body = JSON.stringify({ contract_version: 3, identity: { execution_id: execution },
    deadline_at_ms: deadline, task: { file: "part-a.parquet", sink: "r2://output/scope/a/" } });
  const sign = (payload) => createHmac("sha256", Buffer.from(key, "hex"))
    .update(`axon-count-dispatch-v1\n${owner}\n${profile}\n17000\n`).update(payload).digest("hex");
  const signature = sign(body);
  const request = (payload = body, proof = signature) => new Request("https://adapter/v3/count", {
    method: "POST", body: payload, headers: { "x-axon-count-signature-v1": proof,
      "x-axon-count-profile-sha256": profile, "x-axon-count-read-bytes": "17000" },
  });
  const admission = { profile_sha256: profile, leaf_read_bytes: 17_000, planning_read_bytes: 16_384,
    reserved_table_read_bytes: 33_384, deadline_at_ms: deadline };
  let receipt = admission;
  let stopped = false;
  let lookups = 0;
  const calls = [];
  const adapter = new CountDispatch(null, {
    COUNT_OWNER_SHA256: owner, COUNT_DISPATCH_HMAC_KEY: key, OUTPUT_URI_PREFIX: "r2://output/scope/",
    CONTROL: {
      async get(name) {
        assert.equal(name, `scope/_ops/count-admission-v1/${owner}/${execution}`);
        lookups++;
        return receipt && { size: JSON.stringify(receipt).length, json: async () => receipt };
      },
      async head(name) {
        assert.equal(name, "scope/_ops/stop.json");
        return stopped ? {} : null;
      },
    },
    COUNT_LEAF: { runCount(bytes, reservation) {
      calls.push([Buffer.from(bytes).toString(), reservation]);
      return new Response("leaf");
    } },
  });
  assert.equal(countDefault.fetch(request()).status, 404);
  for (const path of ["/v3/count?key=other", "/v3/%63ount", "/v3/count/"]) {
    assert.equal((await adapter.fetch(new Request(`https://adapter${path}`, request()))).status, 404);
  }
  assert.equal((await adapter.fetch(new Request("https://adapter/v3/count"))).status, 404);
  const changedAllowance = request();
  changedAllowance.headers.set("x-axon-count-read-bytes", "17001");
  assert.equal((await adapter.fetch(changedAllowance)).status, 401);
  assert.equal((await adapter.fetch(request("{", sign("{")))).status, 400);
  for (const mutated of [body + " ", body.replace("part-a", "part-b"), body.replace("/a/", "/b/"),
    body.replace(execution, "e".repeat(64))]) {
    assert.equal((await adapter.fetch(request(mutated))).status, 401);
  }
  for (const malformed of ["", signature.slice(1), signature + "0", "A" + signature.slice(1), "g" + signature.slice(1)]) {
    assert.equal((await adapter.fetch(request(body, malformed))).status, 401);
  }
  assert.equal(lookups, 0);
  for (const [changed, error] of [
    [null, "count_admission_missing"],
    [{ ...admission, profile_sha256: owner }, "count_admission_invalid"],
    [{ ...admission, deadline_at_ms: deadline + 1 }, "count_deadline_mismatch"],
    [{ ...admission, leaf_read_bytes: 17_001, reserved_table_read_bytes: 33_385 }, "count_allowance_mismatch"],
  ]) {
    receipt = changed;
    const reply = await adapter.fetch(request());
    assert.equal(reply.status, 403);
    assert.deepEqual(await reply.json(), { error });
  }
  receipt = admission;
  stopped = true;
  assert.equal((await adapter.fetch(request())).status, 503);
  assert.equal(calls.length, 0);
  stopped = false;
  assert.equal(await (await adapter.fetch(request())).text(), "leaf");
  assert.deepEqual(calls, [[body, `${createHash("sha256").update(body).digest("hex")}:17000`]]);
});

test("private COUNT admission reads keys with the shared STOP golden prefix", async () => {
  const fixture = readFileSync(new URL("../../../scan-leaf-worker/tests/stop-roots.tsv", import.meta.url), "utf8");
  const owner = "a".repeat(64);
  const execution = "b".repeat(64);
  const profile = "c".repeat(64);
  const key = "d".repeat(64);
  const body = JSON.stringify({ contract_version: 3, identity: { execution_id: execution },
    deadline_at_ms: Date.now() + 60_000 });
  const signature = createHmac("sha256", Buffer.from(key, "hex"))
    .update(`axon-count-dispatch-v1\n${owner}\n${profile}\n17000\n`).update(body).digest("hex");
  for (const row of fixture.split(/\r?\n/).filter(line => line && !line.startsWith("#"))) {
    const [configured, stop, canonical] = row.split("\t");
    const keys = [];
    const adapter = new CountDispatch(null, {
      COUNT_OWNER_SHA256: owner, COUNT_DISPATCH_HMAC_KEY: key, OUTPUT_URI_PREFIX: canonical ?? configured,
      CONTROL: { async get(name) { keys.push(name); return null; } }, COUNT_LEAF: {},
    });
    const response = await adapter.fetch(new Request("https://adapter/v3/count", {
      method: "POST", body, headers: { "x-axon-count-signature-v1": signature,
        "x-axon-count-profile-sha256": profile, "x-axon-count-read-bytes": "17000" },
    }));
    assert.equal(response.status, stop ? 403 : 503, configured);
    const admission = stop?.replace(/_ops\/stop\.json$/, `_ops/count-admission-v1/${owner}/${execution}`);
    assert.deepEqual(keys, admission ? [admission] : [], configured);
  }
});

test("secrets compare exactly and never match when empty", () => {
  assert.ok(secretEquals("abc", "abc"));
  for (const [a, b] of [["abc", "abd"], ["abc", "ab"], ["abc", "abcd"], ["", ""], ["abc", ""], [undefined, "x"]]) {
    assert.equal(secretEquals(a, b), false, `${a} ${b}`);
  }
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
  // No CONTROL binding at all: the record cannot be read, so it fails closed too.
  const unbound = env({ CONTROL: undefined });
  const response2 = await worker.fetch(query(), unbound);
  assert.equal(response2.status, 503);
  assert.deepEqual(await response2.json(), { error: "stop_unknown" });
  assert.equal(unbound.EXECUTION.calls.length, 0);
});

test("public liveness is answered by the Worker itself, never by a container", async () => {
  const e = env();
  for (const path of ["/healthz", "/native/healthz"]) {
    const response = await worker.fetch(new Request(`https://door${path}`), e);
    assert.equal(response.status, 200, path);
    assert.equal(await response.text(), "ok");
  }
  assert.equal(e.NATIVE_EXECUTOR.calls.length, 0, "no Durable Object (or container) woken");
  assert.equal(e.COORDINATOR.calls.length, 0);
  // The native executor Durable Object needs the leaf secret on every path, /healthz included.
  const nativeDo = new NativeExecutor({}, env({ NATIVE_EXECUTOR_URL: "http://127.0.0.1:9" }));
  assert.equal((await nativeDo.fetch(new Request("https://native/healthz"))).status, 401);
});

const ACCOUNT = "0123456789abcdef0123456789abcdef";
// Every piece of the hosted authorization (as a deployed Worker would hold it).
function hosted(overrides = {}) {
  return env({
    LOCAL_CONTAINER_STUBS: undefined,
    ALLOW_HOSTED: "1",
    SPEND_CAP_USD: "50",
    STOP_OWNER: "ops on-call",
    CLOUDFLARE_ACCOUNT_ID: ACCOUNT,
    OUTPUT_URI_PREFIX: "r2://axon-dist-bench-exchange/bench/",
    CONTROL_BUCKET: "axon-dist-bench-control",
    TABLE_URI_PREFIX: "r2://axon-dist-bench-fixtures/1g/",
    TABLES_CATALOG: "fact=r2://axon-dist-bench-fixtures/1g/fact/,dim=r2://axon-dist-bench-fixtures/1g/dim/",
    BUCKET_ALLOWLIST: "axon-dist-bench-fixtures,axon-dist-bench-exchange,axon-dist-bench-control",
    ...overrides,
  });
}

test("authenticated benchmark requests assert the live tier without selecting it", async () => {
  for (const tier of ["tiny", "10g"]) {
    const root = `r2://axon-dist-bench-fixtures/${tier}/`;
    const forwarded = [];
    const handle = async (_, request) => {
      forwarded.push(await request.json());
      return Response.json({ state: "fixture" });
    };
    const e = hosted({
      TABLE_URI_PREFIX: root,
      TABLES_CATALOG: `fact=${root}fact/,dim=${root}dim/`,
      COORDINATOR: namespace(handle),
      EXECUTION: namespace(handle),
    });
    const ask = (path, expected, secret = COORDINATOR_SECRET) => new Request(`https://door${path}`, {
      method: "POST",
      headers: { [COORDINATOR_HEADER]: secret },
      body: JSON.stringify({ execution_id: "fixture", expected_fixture_root: expected }),
    });
    for (const path of ["/v1/estimates", "/v1/queries"]) {
      const unauthenticated = await hostedWorker.fetch(ask(path, root, "wrong"), e);
      assert.equal(unauthenticated.status, 401);
      assert.equal(unauthenticated.headers.get("x-axon-benchmark-worker-root"), null);
      const wrong = await hostedWorker.fetch(ask(path, root.replace(tier, "stale"), COORDINATOR_SECRET), e);
      assert.equal(wrong.status, 409);
      assert.equal(wrong.headers.get("x-axon-benchmark-worker-root"), null);
    }
    assert.deepEqual(forwarded, []);
    const estimate = await hostedWorker.fetch(ask("/v1/estimates", root), e);
    assert.equal(estimate.status, 200);
    assert.equal(estimate.headers.get("x-axon-benchmark-worker-root"), root);
    assert.equal((await hostedWorker.fetch(ask("/v1/queries", root), e)).status, 200);
    assert.deepEqual(forwarded.map((request) => request.expected_fixture_root), [root, root]);
    const regular = await hostedWorker.fetch(ask("/v1/estimates"), e);
    assert.equal(regular.headers.get("x-axon-benchmark-worker-root"), null);
  }
});

test("the named status reports only confirmed presence or absence under the configured key", async () => {
  const calls = [];
  const root = "r2://axon-dist-bench-exchange/bench/a%20b/";
  const req = new Request("https://stop.internal/v1/status");
  function client(head, overrides = {}) {
    return new StopStatus({}, hosted({
      OUTPUT_URI_PREFIX: root,
      CONTROL: { head: async (key) => { calls.push(key); return head(); } },
      ...overrides,
    }));
  }
  for (const [head, code] of [
    [() => null, 204],
    [() => ({ size: 1 }), 423],
    [() => undefined, 503],
    [() => { throw new Error("access denied"); }, 503],
  ]) {
    const response = await client(head).fetch(req);
    assert.equal(response.status, code);
    assert.equal(response.headers.get("cache-control"), "no-store");
    assert.equal(response.headers.get("x-axon-stop-root-v1"), code === 503 ? null : root);
  }
  assert.deepEqual(calls, Array(4).fill("bench/a b/_ops/stop.json"));
  for (const overrides of [
    { CONTROL: undefined, OUTPUT: { head: () => assert.fail("no fallback") } },
    { ALLOW_HOSTED: undefined },
    { OUTPUT_URI_PREFIX: "r2://axon-dist-bench-exchange/bench/%2f/" },
  ]) {
    assert.equal((await client(() => assert.fail("no read"), overrides).fetch(req)).status, 503);
  }
  for (const bad of [
    new Request("https://stop.internal/v1/status?key=_ops/ledger.json"),
    new Request("https://stop.internal/v1/queries"),
    new Request("https://stop.internal/v1/status", { method: "POST" }),
  ]) {
    assert.equal((await client(() => assert.fail("no read")).fetch(bad)).status, 404);
  }
  assert.equal((await hostedWorker.fetch(new Request(req, {
    headers: { [COORDINATOR_HEADER]: COORDINATOR_SECRET },
  }), hosted())).status, 404);
  assert.equal(calls.length, 4);
});

test("the named status reads the exact shared golden key and returns the canonical root", async () => {
  const fixture = readFileSync(new URL("../../../scan-leaf-worker/tests/stop-roots.tsv", import.meta.url), "utf8");
  const request = new Request("https://stop.internal/v1/status");
  for (const row of fixture.split(/\r?\n/).filter((line) => line && !line.startsWith("#"))) {
    const [output, key, canonical] = row.split("\t");
    const bucket = output.split("/")[2];
    for (const [head, status] of [[null, 204], [{ size: 1 }, 423]]) {
      const keys = [];
      const result = await new StopStatus({}, hosted({
        OUTPUT_URI_PREFIX: output,
        BUCKET_ALLOWLIST: `axon-dist-bench-fixtures,axon-dist-bench-control,${bucket}`,
        CONTROL: { head: async (requested) => { keys.push(requested); return head; } },
      })).fetch(request);
      assert.equal(result.status, key === undefined ? 503 : status, output);
      assert.deepEqual(keys, key === undefined ? [] : [key], output);
      assert.equal(result.headers.get("x-axon-stop-root-v1"), canonical ?? null, output);
    }
  }
});

test("the named status deadline refuses a stalled HEAD", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout", "Date"], now: 1 });
  let complete;
  const caller = new StopStatus({}, hosted({
    CONTROL: { head: () => new Promise((resolve) => { complete = resolve; }) },
  }));
  const pending = caller.fetch(new Request("https://stop.internal/v1/status"));
  t.mock.timers.tick(1000);
  const response = await pending;
  assert.equal(response.status, 503);
  assert.equal(response.headers.get("x-axon-stop-root-v1"), null);
  complete(null);
});

test("nothing billable runs before the hosted authorization", async () => {
  assert.deepEqual(hostedMissing(hosted()), []);
  for (const [name, value] of [
    ["ALLOW_HOSTED", "<SET_TO_1_IN_THE_HOSTED_PHASE>"],
    ["SPEND_CAP_USD", undefined],
    ["SPEND_CAP_USD", "0"],
    ["STOP_OWNER", "<STOP_OWNER>"],
    ["CLOUDFLARE_ACCOUNT_ID", undefined],
    ["BUCKET_ALLOWLIST", "axon-dist-bench-fixtures,axon-dist-bench-exchange"],
  ]) {
    let headCalls = 0;
    const e = hosted({ [name]: value, CONTROL: { head: async () => { headCalls++; return null; } } });
    assert.deepEqual(hostedMissing(e), [name], `${name}=${value}`);
    // An authenticated query: refused before the STOP read (R2) and before any Durable Object.
    const response = await hostedWorker.fetch(query(), e);
    assert.equal(response.status, 503, name);
    const body = await response.json();
    assert.equal(body.error, "hosted_not_authorized");
    assert.deepEqual(body.missing, [name]);
    assert.ok(!JSON.stringify(body).includes(ACCOUNT));
    for (const path of ["/v1/metrics", "/v1/estimates", "/v1/queries/q-1"]) {
      const headers = { [COORDINATOR_HEADER]: COORDINATOR_SECRET };
      assert.equal((await hostedWorker.fetch(new Request(`https://door${path}`, { headers }), e)).status, 503, path);
    }
    const task = new Request("https://door/native/v3/tasks", { method: "POST", headers: { [LEAF_HEADER]: LEAF_SECRET }, body: "{}" });
    assert.equal((await hostedWorker.fetch(task, e)).status, 503);
    assert.equal(headCalls, 0, "no R2 read");
    assert.equal(e.EXECUTION.calls.length + e.COORDINATOR.calls.length + e.NATIVE_EXECUTOR.calls.length, 0);
    // A container is never started without it either (the Durable Object checks again).
    let started = 0;
    const ctx = { container: { running: false, start: () => { started++; } }, storage: { setAlarm: async () => {} } };
    const request = new Request("https://coordinator/v1/queries", { method: "POST", headers: { [COORDINATOR_HEADER]: COORDINATOR_SECRET }, body: "{}" });
    assert.equal((await new HostedCoordinator(ctx, e).fetch(request)).status, 503);
    const native = new Request("https://native/v3/tasks", { method: "POST", headers: { [LEAF_HEADER]: LEAF_SECRET }, body: "{}" });
    assert.equal((await new HostedNative(ctx, e).fetch(native)).status, 503);
    assert.equal(started, 0);
  }
  // Authorized: the query proceeds.
  const e = hosted();
  assert.equal((await hostedWorker.fetch(query(), e)).status, 200);
  assert.equal(e.EXECUTION.calls.length, 1);
});

test("the query body limit counts UTF-8 bytes while the body streams", async () => {
  const e = env();
  const wide = JSON.stringify({ execution_id: "q-1", deadline_ms: 1000, query: { pad: "é".repeat(40 * 1024) } });
  assert.ok(wide.length < 64 * 1024 && new TextEncoder().encode(wide).length > 64 * 1024);
  const headers = { [COORDINATOR_HEADER]: COORDINATOR_SECRET };
  const declared = new Request("https://door/v1/queries", { method: "POST", headers, body: wide });
  assert.equal((await worker.fetch(declared, e)).status, 413);
  // No content-length: a stream that never ends is cut at the limit, not buffered.
  let pulled = 0;
  const endless = new ReadableStream({
    pull(controller) {
      pulled++;
      controller.enqueue(new Uint8Array(16 * 1024).fill(0x20));
    },
  });
  const streamed = new Request("https://door/v1/queries", { method: "POST", headers, body: endless, duplex: "half" });
  assert.equal((await worker.fetch(streamed, e)).status, 413);
  assert.ok(pulled <= 6, `read ${pulled} chunks`);
  assert.equal(e.EXECUTION.calls.length, 0);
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

function submit(body) {
  return new Request("https://execution/v1/queries", {
    method: "POST",
    headers: { [COORDINATOR_HEADER]: COORDINATOR_SECRET, "content-type": "application/json" },
    body,
  });
}

async function expectConflict(execution, body, error = "execution_request_mismatch") {
  const response = await execution.fetch(submit(body));
  assert.equal(response.status, 409);
  assert.deepEqual(await response.json(), { error });
}

test("a finished execution replays only the original request bytes, including exact u64 pins", async () => {
  const body = '{"execution_id":"q-1","deadline_ms":1000,"query":{"table":"events","snapshot_version":9007199254740992}}';
  const changedPin = body.replace("9007199254740992", "9007199254740993");
  assert.deepEqual(JSON.parse(body), JSON.parse(changedPin), "a Number round trip loses this distinction");
  for (const status of [200, 500]) {
    const receipt = status === 200 ? { state: "published" } : { error: "query_failed" };
    const e = env({ COORDINATOR: namespace(async (_, request) => {
      assert.equal(await request.text(), body);
      return Response.json(receipt, { status });
    }) });
    const ctx = { storage: storage() };
    assert.equal((await new Execution(ctx, e).fetch(submit(body))).status, status);
    const saved = await ctx.storage.get("answer");
    assert.equal(saved.requestDigest, createHash("sha256").update(body).digest("hex"));
    const restarted = new Execution(ctx, e);
    for (const changed of [changedPin, body.replace("events", "sales"), body.replace("1000", "5000"), body + "\n"]) {
      await expectConflict(restarted, changed);
    }
    const replay = await restarted.fetch(submit(body));
    assert.equal(replay.status, status);
    assert.deepEqual(await replay.json(), receipt);
    assert.equal(e.COORDINATOR.calls.length, 1);
  }
});

test("legacy unbound receipts cannot be claimed and fixture mismatch takes precedence", async () => {
  const e = hosted();
  const ctx = { storage: storage() };
  const execution = new HostedExecution(ctx, e);
  const body = JSON.stringify({ execution_id: "q-1", expected_fixture_root: e.TABLE_URI_PREFIX, query: {} });
  const wrongRoot = body.replace("/1g/", "/10g/");
  await ctx.storage.put("answer", { fixtureRoot: e.TABLE_URI_PREFIX, status: 200, body: { old: true } });
  await expectConflict(execution, body);
  await expectConflict(execution, wrongRoot, "fixture_binding_mismatch");
  assert.equal(e.COORDINATOR.calls.length, 0);
  const current = new HostedExecution({ storage: storage() }, e);
  assert.equal((await current.fetch(submit(body))).status, 200);
  await expectConflict(current, wrongRoot, "fixture_binding_mismatch");
  await expectConflict(current, JSON.stringify({ execution_id: "q-1", query: {} }));
  assert.equal(e.COORDINATOR.calls.length, 1);
});

test("overlapping duplicates cannot replace the first execution's alarm or reach the coordinator", async () => {
  const started = Promise.withResolvers();
  const finish = Promise.withResolvers();
  const e = env({ COORDINATOR: namespace(async () => {
    started.resolve();
    return finish.promise;
  }) });
  const alarms = [];
  const ctx = { storage: { ...storage(), setAlarm: async at => alarms.push(at) } };
  const execution = new Execution(ctx, e);
  const body = await query().text();
  const first = execution.fetch(submit(body));
  await started.promise;
  await expectConflict(execution, body, "execution_in_progress");
  await expectConflict(execution, body.replace("1000", "100000"));
  assert.equal(alarms.length, 1);
  assert.equal(e.COORDINATOR.calls.length, 1);
  finish.resolve(Response.json({ state: "published" }));
  assert.equal((await first).status, 200);
});

test("interrupted forwards remain bound across restart without extending the cancellation deadline", async () => {
  const alarms = [];
  const ctx = { storage: { ...storage(), setAlarm: async at => alarms.push(at) } };
  const e = env({ COORDINATOR: namespace(async (_, request) => {
    if (request.url.endsWith("/cancel")) return Response.json({});
    if (e.COORDINATOR.calls.length === 1) throw new Error("lost response");
    if (e.COORDINATOR.calls.length === 2) return Response.json({ error: "busy" }, { status: 503 });
    return Response.json({ error: "execution_in_progress" }, { status: 409 });
  }) });
  const body = await query().text();
  await assert.rejects(new Execution(ctx, e).fetch(submit(body)), /lost response/);
  const restarted = new Execution(ctx, e);
  await expectConflict(restarted, body.replace("1000", "3000"));
  assert.equal((await restarted.fetch(submit(body))).status, 503);
  await expectConflict(restarted, body.replace("1000", "4000"));
  await expectConflict(restarted, body, "execution_in_progress");
  await expectConflict(restarted, body.replace("1000", "5000"));
  assert.equal(alarms.length, 1);
  assert.equal(e.COORDINATOR.calls.length, 3);
  await restarted.alarm();
  assert.equal(new URL(e.COORDINATOR.calls[3].url).pathname, "/v1/queries/q-1/cancel");
});

test("a pre-admission refusal releases the request binding for a corrected submission", async () => {
  const e = env({ COORDINATOR: namespace(() => e.COORDINATOR.calls.length === 1
    ? Response.json({ error: "budget_exceeded" }, { status: 422 })
    : Response.json({ state: "published" })) });
  const execution = new Execution({ storage: storage() }, e);
  const body = await query().text();
  assert.equal((await execution.fetch(submit(body))).status, 422);
  await execution.alarm();
  assert.equal(e.COORDINATOR.calls.length, 1);
  assert.equal((await execution.fetch(submit(body.replace("1000", "500")))).status, 200);
  await expectConflict(execution, body);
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
  assert.equal((await nativeDo.fetch(new Request("https://native/healthz", { headers: { [LEAF_HEADER]: LEAF_SECRET } }))).status, 200);
  // A stub never forwards off loopback, and needs the explicit local flag.
  for (const bad of [
    env({ LOCAL_CONTAINER_STUBS: "1", COORDINATOR_URL: "https://coordinator.example.com" }),
    hosted({ COORDINATOR_URL: "http://127.0.0.1:8090" }),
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
  const e = hosted({
    CONTAINER_IDLE_TIMEOUT_MS: "1000",
    SPEND_CAP_USD: "35",
    CONTROL_ACCESS_KEY_ID: "control-rw-key",
    CONTROL_SECRET_ACCESS_KEY: "control-rw-secret",
    CONTROL_READ_ACCESS_KEY_ID: "control-ro-key",
    CONTROL_READ_SECRET_ACCESS_KEY: "control-ro-secret",
  });
  const coordinatorDo = new HostedCoordinator(ctx, e);
  const request = new Request("https://coordinator/v1/queries", { method: "POST", headers: { [COORDINATOR_HEADER]: COORDINATOR_SECRET }, body: "{}" });
  assert.equal((await coordinatorDo.fetch(request)).status, 200);
  const [, options] = calls[0];
  assert.deepEqual(options.entrypoint.slice(0, 5), ["axon-front-door", "serve", "--allow-hosted", "--hosted-target", "cloudflare"]);
  const flag = (name) => options.entrypoint[options.entrypoint.indexOf(name) + 1];
  assert.equal(flag("--spend-cap-usd"), "35", "the configured cap, never a default");
  assert.equal(flag("--stop-owner"), "ops on-call");
  assert.equal(flag("--bucket-allowlist"), e.BUCKET_ALLOWLIST);
  assert.equal(options.env.COORDINATOR_SECRET, COORDINATOR_SECRET);
  // The coordinator alone gets the control bucket's read-write keys.
  assert.equal(options.env.CONTROL_AWS_ACCESS_KEY_ID, "control-rw-key");
  assert.deepEqual(calls[1], ["inactivity", 1000]);
  assert.deepEqual(calls[2], ["fetch", 8090, "http://container/v1/queries"]);
  assert.equal(alarms.length, 1);
  // The idle alarm stops it (nothing in flight); a second request starts it again.
  await coordinatorDo.alarm();
  assert.deepEqual(calls.at(-1), ["destroy"]);
  assert.equal(running, false);
});

test("the hosted native executor starts with read-only control keys and an accepted table prefix", async () => {
  const { e, start } = hostedNativeStartEnv();
  assert.deepEqual(hostedMissing(e), []);
  const { response, options } = await start();
  assert.equal(response.status, 200);
  const env = options.env;
  // Read-only control keys (the STOP record); never the coordinator's read-write ones.
  assert.equal(env.CONTROL_AWS_ACCESS_KEY_ID, "control-ro-key");
  assert.equal(env.CONTROL_AWS_SECRET_ACCESS_KEY, "control-ro-secret");
  assert.ok(!Object.values(env).includes("control-rw-key") && !Object.values(env).includes("control-rw-secret"));
  assert.ok(!Object.values(env).includes(COORDINATOR_SECRET), "no coordinator secret");
  assert.equal(env.AWS_ACCESS_KEY_ID, "fixtures-ro-key");
  // A tier prefix, not the bucket root (ALLOW_ROOT_PREFIX stays unset), covering every table.
  assert.equal(env.TABLE_URI_PREFIX, "r2://axon-dist-bench-fixtures/1g/");
  assert.equal(env.ALLOW_ROOT_PREFIX, undefined);
  for (const entry of e.TABLES_CATALOG.split(",")) assert.ok(entry.split("=")[1].startsWith(env.TABLE_URI_PREFIX), entry);
});

test("the hosted entry has no stand-in and no local exception", async (t) => {
  let fetched = 0;
  t.mock.method(globalThis, "fetch", async () => { fetched++; return new Response("ok"); });
  // LOCAL_CONTAINER_STUBS never stands in for the hosted authorization.
  const stubbed = env({ LOCAL_CONTAINER_STUBS: "1", COORDINATOR_URL: "http://127.0.0.1:8090", NATIVE_EXECUTOR_URL: "http://127.0.0.1:8080" });
  assert.ok(hostedMissing(stubbed).length > 0, "no local exception");
  assert.equal((await hostedWorker.fetch(query(), stubbed)).status, 503);
  assert.equal(stubbed.EXECUTION.calls.length, 0);
  // Authorized but without a container: 503, never a loopback stand-in.
  const ask = new Request("https://coordinator/v1/queries", { method: "POST", headers: { [COORDINATOR_HEADER]: COORDINATOR_SECRET }, body: "{}" });
  const authorizedStubbed = hosted({ LOCAL_CONTAINER_STUBS: "1", COORDINATOR_URL: "http://127.0.0.1:8090" });
  const response = await new HostedCoordinator({}, authorizedStubbed).fetch(ask);
  assert.equal(response.status, 503);
  assert.deepEqual(await response.json(), { error: "container_unavailable" });
  assert.equal(fetched, 0);
});

test("the local entry refuses a real container and any hosted setting", async () => {
  let started = 0;
  const ctx = { container: { running: false, start: () => { started++; } }, storage: { setAlarm: async () => {} } };
  const ask = () => new Request("https://coordinator/v1/queries", { method: "POST", headers: { [COORDINATOR_HEADER]: COORDINATOR_SECRET }, body: "{}" });
  const local = env({ COORDINATOR_URL: "http://127.0.0.1:8090" });
  const real = await new CoordinatorContainer(ctx, local).fetch(ask());
  assert.equal(real.status, 503);
  assert.deepEqual(await real.json(), { error: "container_in_local_entry" });
  assert.equal(started, 0);
  for (const name of ["ALLOW_HOSTED", "CLOUDFLARE_ACCOUNT_ID", "SPEND_CAP_USD", "BUCKET_ALLOWLIST"]) {
    const e = env({ [name]: "x" });
    const response = await worker.fetch(query(), e);
    assert.equal(response.status, 503, name);
    assert.deepEqual(await response.json(), { error: "hosted_settings_in_local_entry" });
    assert.equal(e.EXECUTION.calls.length, 0);
  }
  const notLocal = env({ LOCAL_CONTAINER_STUBS: undefined });
  assert.deepEqual(await (await worker.fetch(query(), notLocal)).json(), { error: "not_a_local_deployment" });
});

test("the execution alarm passes the hosted authorization before the backstop cancel", async () => {
  const stored = new Map([["execution_id", "q-9"]]);
  const ctx = { storage: { get: async (k) => stored.get(k), put: async (k, v) => stored.set(k, v), setAlarm: async () => {} } };
  const unauthorized = hosted({ ALLOW_HOSTED: undefined });
  await new HostedExecution(ctx, unauthorized).alarm();
  assert.equal(unauthorized.COORDINATOR.calls.length, 0, "no coordinator call without authorization");
  const authorized = hosted();
  await new HostedExecution(ctx, authorized).alarm();
  assert.equal(authorized.COORDINATOR.calls.length, 1);
  assert.match(authorized.COORDINATOR.calls[0].url, /\/v1\/queries\/q-9\/cancel$/);
});

test("the local stand-in rejects redirects at the first hop", async (t) => {
  const calls = [];
  t.mock.method(globalThis, "fetch", async (url, init) => {
    calls.push([url, init.redirect]);
    return new Response(null, {status: 307, headers: {Location: "https://example.invalid/"}});
  });
  const target = "http://127.0.0.1:8090";
  const response = await new CoordinatorContainer({}, env({COORDINATOR_URL: target})).fetch(
    new Request("https://coordinator/v1/metrics", {headers: {[COORDINATOR_HEADER]: COORDINATOR_SECRET}}));
  assert.deepEqual(calls, [[target + "/v1/metrics", "manual"]]);
  assert.equal(response.status, 502);
  assert.equal(response.headers.get("location"), null);
});

test("synthetic expiry is bound to the route and /native still uses #186 authentication", async () => {
  const {default: synthetic} = await import("../src/synthetic-hosted.js");
  const sha = "a".repeat(64);
  const prefix = "r2://axon-dist-bench-fixtures/synthetic-orders-v1/";
  const expiry = Date.now() + 60_000;
  const e = hosted({
    SYNTHETIC_EXPIRES_AT_MS: String(expiry),
    SYNTHETIC_PROFILE_SHA256: sha,
    SYNTHETIC_STOP_OWNER: "ops on-call",
    SYNTHETIC_SPEND_CAP_USD: "50",
    TABLE_URI_PREFIX: prefix,
    TABLES_CATALOG: `${sha}=${prefix}${sha}/${sha}/`,
  });
  const native = secret => new Request("https://door/native/v3/tasks", {
    method: "POST",
    headers: secret ? {[LEAF_HEADER]: secret} : {},
  });
  for (const secret of [undefined, "incorrect", COORDINATOR_SECRET]) {
    assert.equal((await synthetic.fetch(native(secret), e)).status, 401);
  }
  assert.equal(e.NATIVE_EXECUTOR.calls.length, 0);
  assert.equal((await synthetic.fetch(native(LEAF_SECRET), {...e, ALLOW_HOSTED: undefined})).status, 503);
  assert.equal(e.NATIVE_EXECUTOR.calls.length, 0);
  assert.equal((await synthetic.fetch(native(LEAF_SECRET), e)).status, 200);
  assert.equal(e.NATIVE_EXECUTOR.calls.length, 1);
  assert.equal(new URL(e.NATIVE_EXECUTOR.calls[0].url).pathname, "/v3/tasks");

  const syntheticQuery = (pin, deadline = expiry - 1) => new Request(
    `https://door/synthetic/v1/${sha}/${sha}/queries`, {
      method: "POST",
      headers: {[COORDINATOR_HEADER]: COORDINATOR_SECRET, "x-axon-synthetic-profile": sha,
        "x-axon-synthetic-expiry": pin, "x-axon-spend-cap": "50", "x-axon-stop-owner": "ops on-call"},
      body: JSON.stringify({execution_id: sha, deadline_at_ms: deadline,
        query: {kind: "aggregate", spec: {input: {table: sha}}}}),
    });
  assert.equal((await synthetic.fetch(syntheticQuery(undefined), e)).status, 503);
  assert.equal((await synthetic.fetch(syntheticQuery(String(expiry + 1)), e)).status, 503);
  assert.equal((await synthetic.fetch(syntheticQuery(String(expiry), expiry + 1), e)).status, 504);
  assert.equal((await synthetic.fetch(syntheticQuery(String(expiry), Date.now() - 1), e)).status, 504);
  assert.equal(e.EXECUTION.calls.length, 0);
  assert.equal((await synthetic.fetch(syntheticQuery(String(expiry)), e)).status, 200);
  assert.equal(e.EXECUTION.calls.length, 1);
});

const tenantShares = ["alpha", "beta"].map((id, i) => ({
  id, secret: ("fixture-" + i).repeat(4), max_outstanding: 1, max_cpu_slots: 2, max_memory_bytes: 1 << 29,
}));

test("tenant credentials scope Worker routing, replay, cancellation and alarm delivery", async () => {
  const [alpha, beta] = tenantShares;
  const e = env({ AXON_TENANTS: JSON.stringify(tenantShares) });
  const control = (id, secret, suffix = "") => new Request("https://door/v1/queries/" + id + suffix, {
    method: suffix ? "POST" : "GET", headers: { [COORDINATOR_HEADER]: secret, "x-axon-tenant": "alpha" },
  });
  const id = "alpha_a";
  for (const secret of [COORDINATOR_SECRET, LEAF_SECRET, null]) {
    assert.equal((await worker.fetch(query(id, secret), e)).status, 401);
  }
  assert.equal((await worker.fetch(query(id, beta.secret), e)).status, 403);
  assert.equal((await worker.fetch(query("alpha2_b", alpha.secret), e)).status, 403);
  assert.equal((await worker.fetch(control(id, beta.secret), e)).status, 401);
  assert.equal((await worker.fetch(control(id, beta.secret, "/cancel"), e)).status, 401);
  assert.equal((await worker.fetch(new Request("https://door/v1/metrics", {
    headers: { [COORDINATOR_HEADER]: beta.secret },
  }), e)).status, 401);
  assert.equal(e.EXECUTION.calls.length, 0);
  assert.equal(e.COORDINATOR.calls.length, 0);
  assert.equal((await worker.fetch(query(id, alpha.secret), e)).status, 200);
  assert.equal(e.EXECUTION.calls[0].headers.get(COORDINATOR_HEADER), alpha.secret);
  assert.equal(e.EXECUTION.calls[0].id, "tenant:alpha_a");
  assert.equal((await worker.fetch(control(id, alpha.secret), e)).status, 200);
  assert.equal(e.EXECUTION.calls.at(-1).id, "tenant:alpha_a");

  const ctx = { storage: storage() };
  const execution = new Execution(ctx, e);
  assert.equal((await execution.fetch(query(id, alpha.secret))).status, 200);
  assert.equal((await execution.fetch(query(id, beta.secret))).status, 403);
  assert.equal((await execution.fetch(query(id, alpha.secret))).status, 200);
  assert.equal(e.COORDINATOR.calls.length, 1, "replayed for the owner");
  assert.equal(e.COORDINATOR.calls[0].headers.get(COORDINATOR_HEADER), alpha.secret);
  assert.ok(!JSON.stringify([...ctx.storage.map]).includes(alpha.secret));
  assert.equal((await execution.fetch(control(id, alpha.secret))).status, 200);
  assert.equal(e.COORDINATOR.calls.at(-1).headers.get(COORDINATOR_HEADER), alpha.secret);
  ctx.storage.map.delete("answer");
  const rotated = { ...alpha, secret: "rotated-test-credential".repeat(2) };
  e.AXON_TENANTS = JSON.stringify([rotated, beta]);
  await execution.alarm();
  assert.equal(e.COORDINATOR.calls.at(-1).headers.get(COORDINATOR_HEADER), rotated.secret);
  const calls = e.COORDINATOR.calls.length;
  e.AXON_TENANTS = JSON.stringify([beta]);
  await execution.alarm();
  assert.equal(e.COORDINATOR.calls.length, calls, "no fallback on missing tenant");
  delete e.AXON_TENANTS;
  await execution.alarm();
  assert.equal(e.COORDINATOR.calls.length, calls, "no fallback on policy removal");
});

test("malformed or conflicting tenant shares fail closed", async () => {
  const [a,b] = tenantShares;
  for (const policy of ["", "null", "[]", "not-json",
    JSON.stringify([a, { ...b, secret: a.secret }]), JSON.stringify([a, { ...b, id: a.id }]),
    JSON.stringify([{ ...a, max_cpu_slots: 0 }]), JSON.stringify([{ ...a, max_memory_bytes: -1 }]),
    JSON.stringify([{ ...a, max_outstanding: 5 }])]) {
    const e = env({ AXON_TENANTS: policy });
    for (const secret of [COORDINATOR_SECRET, a.secret]) {
      assert.equal((await worker.fetch(query("alpha_test", secret), e)).status, 401);
    }
    assert.equal(e.EXECUTION.calls.length, 0);
  }
});

test("only the coordinator receives the tenant policy", async () => {
  const { e, start } = hostedNativeStartEnv();
  e.AXON_TENANTS = JSON.stringify(tenantShares);
  e.NATIVE_CONCURRENCY = "4";
  e.LEAF_CONCURRENCY = "4";
  const { options } = await start();
  assert.equal(options.env.AXON_TENANTS, undefined);

  let started;
  const coordinator = new HostedCoordinator({
    container: { running: false, start: opts => { started = opts; }, getTcpPort: () => ({ fetch: async () => new Response("ok") }) },
    storage: { setAlarm: async () => {} },
  }, { ...e, MAX_PLANNING: "3", MAX_OUTSTANDING_PER_TABLE: "2", NATIVE_TASK_BUFFER_FLOOR_BYTES: "67108864" });
  assert.equal((await coordinator.fetch(query("alpha_test", COORDINATOR_SECRET))).status, 401);
  assert.equal(started, undefined);
  assert.equal((await coordinator.fetch(query("alpha_test", tenantShares[0].secret))).status, 200);
  assert.equal(started.env.AXON_TENANTS, e.AXON_TENANTS);
  assert.equal(started.env.MAX_OUTSTANDING_PER_TABLE, "2");
  assert.equal(started.env.MAX_PLANNING, "3");
  assert.equal(started.env.NATIVE_CONCURRENCY, "4");
  assert.equal(started.env.LEAF_CONCURRENCY, "4");
  assert.equal(started.env.NATIVE_MAX_BUFFERED_BYTES, "67108864");
});
