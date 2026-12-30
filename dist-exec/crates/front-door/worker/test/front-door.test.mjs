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
  assert.deepEqual(Object.keys(localEntry).sort(), ["CoordinatorContainer", "Execution", "NativeExecutor", "PlacementHints", "default"]);
  assert.deepEqual(Object.keys(entry).sort(), ["CoordinatorContainer", "Execution", "NativeExecutor", "PlacementHints", "StopStatus", "default"]);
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
  let head = Promise.resolve();
  return {
    map,
    get: async (k) => map.get(k),
    put: async (k, v) => typeof k === "object" ? Object.entries(k).forEach(([key, value]) => map.set(key, value)) : map.set(k, v),
    setAlarm: async (at) => map.set("alarm", at),
    transaction(run) {
      const result = head.then(async () => {
        const copy = new Map(map);
        const out = await run({
          get: async key => Array.isArray(key)
            ? new Map(key.filter(k => copy.has(k)).map(k => [k, copy.get(k)])) : copy.get(key),
          put: async (key, value) => {
            if (typeof key === "string") copy.set(key, value);
            else for (const [k, v] of Object.entries(key)) copy.set(k, v);
          },
          setAlarm: async at => copy.set("alarm", at),
          deleteAlarm: async () => copy.delete("alarm"),
        });
        map.clear();
        for (const [k, v] of copy) map.set(k, v);
        return out;
      });
      head = result.catch(() => {});
      return result;
    },
  };
}

const published = { execution_id: "q-1", state: "published", manifest: {} };
function submission(overrides = {}) {
  return new Request(query(), {
    body: JSON.stringify({ execution_id: "q-1", deadline_ms: 1000, query: {}, ...overrides }),
  });
}

test("the execution Durable Object checks the secret, forwards, records and replays", async () => {
  const answers = [Response.json({ error: "busy", detail: { retryable: true } }, { status: 503, headers: { "retry-after": "2" } }), Response.json(published)];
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
  assert.equal(await ctx.storage.get("alarm"), undefined);
  await execution.alarm();
  assert.equal(e.COORDINATOR.calls.length, 1);
  assert.equal((await execution.fetch(submission({ query: { kind: "export" } }))).status, 409);
  const success = await execution.fetch(query());
  assert.equal(success.status, 200);
  assert.equal(e.COORDINATOR.calls.length, 2);
  assert.equal(e.COORDINATOR.calls[1].headers.get(COORDINATOR_HEADER), COORDINATOR_SECRET);
  assert.ok(ctx.storage.map.get("alarm") > Date.now());
  // Replayed from the Durable Object's record, without the coordinator.
  const replay = await execution.fetch(query());
  assert.deepEqual(await replay.json(), published);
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

async function expectConflict(execution, body, error = "execution_conflict") {
  const response = await execution.fetch(submit(body));
  assert.equal(response.status, 409);
  assert.deepEqual(await response.json(), { error });
}

test("a finished execution replays only the original request bytes, including exact u64 pins", async () => {
  const body = '{"execution_id":"q-1","deadline_ms":1000,"query":{"table":"events","snapshot_version":9007199254740992}}';
  const changedPin = body.replace("9007199254740992", "9007199254740993");
  assert.deepEqual(JSON.parse(body), JSON.parse(changedPin), "a Number round trip loses this distinction");
  for (const status of [200, 500]) {
    const receipt = status === 200 ? published : { error: "query_failed" };
    const e = env({ COORDINATOR: namespace(async (_, request) => {
      assert.equal(await request.text(), body);
      return Response.json(receipt, { status });
    }) });
    const ctx = { storage: storage() };
    assert.equal((await new Execution(ctx, e).fetch(submit(body))).status, status);
    const saved = await ctx.storage.get("answer");
    assert.equal(saved.request, createHash("sha256").update(body).digest("hex"));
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

test("the request and scope stay pinned across overlap, completion and DO restart", async () => {
  const ctx = { storage: storage() };
  const arrived = Promise.withResolvers();
  const done = Promise.withResolvers();
  const e = hosted({ COORDINATOR: namespace(() => { arrived.resolve(); return done.promise; }) });
  const execution = new HostedExecution(ctx, e);
  const first = execution.fetch(query());
  await arrived.promise;
  const alarm = await ctx.storage.get("alarm");
  await execution.alarm(); // stale alarm, current deadline still in the future
  assert.equal(e.COORDINATOR.calls.length, 1);
  assert.equal((await (await execution.fetch(query())).json()).error, "execution_in_progress");
  const conflict = async (door, request) => {
    const reply = await door.fetch(request);
    assert.equal(reply.status, 409);
    assert.deepEqual(await reply.json(), { error: "execution_conflict" });
  };
  await conflict(execution, submission({ budget: { max_tasks: 1 } }));
  await conflict(execution, submission({ deadline_ms: 9000 }));
  assert.equal(await ctx.storage.get("alarm"), alarm);
  done.resolve(Response.json(published));
  assert.deepEqual(await (await first).json(), published);
  const restored = new HostedExecution(ctx, e);
  await conflict(restored, submission({ query: { input: { snapshot_version: 1 } } }));
  await conflict(restored, submission({ deadline_ms: 9000 }));
  await conflict(restored, submission({ deadline_at_ms: Date.now() + 500 }));
  for (const change of [
    { TABLES_CATALOG: e.TABLES_CATALOG.replace("fact/", "other/") },
    { CONTROL_BUCKET: "other", BUCKET_ALLOWLIST: e.BUCKET_ALLOWLIST + ",other" },
    { OUTPUT_URI_PREFIX: e.OUTPUT_URI_PREFIX + "other/" },
    { SYNTHETIC_PROFILE_SHA256: "d".repeat(64) },
  ]) {
    await conflict(new HostedExecution(ctx, { ...e, ...change }), query());
  }
  assert.deepEqual(await (await restored.fetch(query())).json(), published);
  assert.equal(e.COORDINATOR.calls.length, 1);
});

test("a local Turntable adapter can replay publication after preflight consumes a different duration", async () => {
  const ctx = { storage: storage() };
  const snapshot = "b".repeat(64);
  // orders-revenue/src/local_worker.rs::bound_execution_id, with the invocation
  // selected by the host. Its relative preflight time is absent from this tuple.
  const invocation = id => createHash("sha256").update(JSON.stringify([
    "orders_revenue_v1", id, snapshot, "2026-01-01", "2026-02-01", "paid",
  ])).digest("hex");
  const execution_id = invocation("first-caller");
  const answer = { ...published, execution_id };
  const e = env({ COORDINATOR: namespace(() => Response.json(answer)) });
  const door = new Execution(ctx, e);
  const input = { execution_id, query: { kind: "aggregate", spec: {
    input: { table: snapshot, snapshot_version: 0, predicate: [{ column: "status", op: "eq", value: "paid" }] },
  } }, budget: { max_tasks: 128 } };
  assert.equal((await door.fetch(submission(input))).status, 200);
  const replay = await new Execution(ctx, e).fetch(submission({ ...input, deadline_ms: 930 }));
  assert.deepEqual(await replay.json(), answer);
  assert.equal((await door.fetch(submission({ ...input, deadline_at_ms: 500 }))).status, 409);
  for (const change of [
    r => r.query.spec.input.snapshot_version++,
    r => { r.query.spec.input.table = "a".repeat(64); },
    r => { r.query.spec.input.predicate[0].value = "refunded"; },
    r => { r.budget.max_tasks = 1; },
    r => { r.execution_id = invocation("second-caller"); },
  ]) {
    const attempt = { ...structuredClone(input), deadline_ms: 930 };
    change(attempt);
    const refused = await door.fetch(submission(attempt));
    assert.equal(refused.status, 409);
    assert.equal((await refused.json()).manifest, undefined);
  }
  assert.equal(e.COORDINATOR.calls.length, 1);
  const unpinned = structuredClone(input);
  unpinned.query.spec.input.snapshot_version = null;
  const other = new Execution({ storage: storage() }, e);
  assert.equal((await other.fetch(submission(unpinned))).status, 200);
  assert.equal((await other.fetch(submission({ ...unpinned, deadline_ms: 930 }))).status, 409);
});

test("adjacent u64 pins, indistinguishable after a JS JSON round trip, cannot share an answer", async () => {
  const e = env({ COORDINATOR: namespace(() => Response.json(published)) });
  const door = new Execution({ storage: storage() }, e);
  const request = version => new Request(query(), { body:
    `{"execution_id":"q-1","deadline_ms":1000,"query":{"snapshot_version":${version}}}` });
  assert.equal((await door.fetch(request("9007199254740992"))).status, 200);
  assert.equal((await door.fetch(request("9007199254740993"))).status, 409);
  assert.equal(e.COORDINATOR.calls.length, 1);
});

test("a lost POST reply is repaired by a bound status read only", async () => {
  const ctx = { storage: storage() };
  const digest = createHash("sha256").update(await query().text()).digest("hex");
  const status = { state: "finished", status: 200, answer: published };
  const answers = [
    Response.json({ error: "unknown_execution" }, { status: 404 }),
    Response.json(status),
    Response.json(status, { headers: { "x-axon-query-sha256": "f".repeat(64) } }),
    Response.json({ state: "running" }, { headers: { "x-axon-query-sha256": digest } }),
    Response.json(status, { headers: { "x-axon-query-sha256": digest } }),
  ];
  const e = env({ COORDINATOR: namespace((_, req) => {
    if (req.method === "POST") throw new Error("lost acknowledgement");
    assert.equal(new URL(req.url).pathname, "/v1/queries/q-1");
    return answers.shift();
  }) });
  const lost = await new Execution(ctx, e).fetch(query());
  assert.equal(lost.status, 500);
  assert.deepEqual(await lost.json(), { error: "outcome_unknown" });
  assert.equal((await ctx.storage.get("request_v1")).request, digest);
  for (const code of ["outcome_unknown", "outcome_unknown", "outcome_unknown", "execution_in_progress"]) {
    assert.deepEqual(await (await new Execution(ctx, e).fetch(query())).json(), { error: code });
    assert.equal(await ctx.storage.get("answer"), undefined);
  }
  for (let i = 0; i < 2; i++) assert.deepEqual(await (await new Execution(ctx, e).fetch(query())).json(), published);
  assert.deepEqual(e.COORDINATOR.calls.map(call => call.method), ["POST", "GET", "GET", "GET", "GET", "GET"]);
});

test("an unbound legacy execution or answer cannot be adopted by resubmission", async () => {
  const e = env();
  const ctx = { storage: storage() };
  await ctx.storage.put("execution_id", "q-1");
  for (const finished of [false, true]) {
    if (finished) await ctx.storage.put("answer", { status: 200, body: published });
    const reply = await new Execution(ctx, e).fetch(query());
    assert.equal(reply.status, 409);
    assert.deepEqual(await reply.json(), { error: "execution_unbound" });
  }
  assert.equal(e.COORDINATOR.calls.length, 0);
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
  const ctx = { container, storage: { ...storage(), setAlarm: async (at) => alarms.push(at) } };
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

const scanOrigins = Array.from({length:4}, (_, i) => `https://scan-${i}.example.invalid`);
const localOrigins = Array.from({length:8}, (_, i) => `http://127.0.0.1:${7000 + i}`);
const pool = n => env({
  COORDINATOR: namespace(async (_, req) => new URL(req.url).pathname === "/v1/queries"
    ? Response.json({ ...published, execution_id: (await req.json()).execution_id })
    : Response.json({ state: "running" })),
  COORDINATOR_INSTANCES: String(n),
  COORDINATOR_URLS: JSON.stringify(localOrigins.slice(0,n)),
});
const control = (id, cancel = false) => new Request(`https://door/v1/queries/${id}${cancel ? "/cancel" : ""}`, {
  method: cancel ? "POST" : "GET",
  headers: { [COORDINATOR_HEADER]: COORDINATOR_SECRET },
});

test("placement precedes dispatch and survives refusal, restart, growth, status, cancel and alarm", async () => {
  const ctx = { storage: storage() };
  const first = pool(2);
  const calls = [];
  first.COORDINATOR = namespace(async (name, req) => {
    assert.equal(await ctx.storage.get("execution_id"), "q-2");
    assert.equal(await ctx.storage.get("coordinator_index"), 1);
    calls.push([name, new URL(req.url).pathname]);
    return Response.json({ error: "busy", detail: { retryable: true } }, { status: 503 });
  });
  assert.equal((await new Execution(ctx, first).fetch(query("q-2"))).status, 503);
  const grown = { ...pool(4), COORDINATOR: first.COORDINATOR };
  const next = new Execution(ctx, grown);
  await next.fetch(control("q-2"));
  await next.fetch(control("q-2", true));
  await next.alarm(); // An explicit refusal disarms the old attempt.
  await next.fetch(query("q-2")); // A new placement at width four would choose index three.
  assert.deepEqual(calls, ["/v1/queries", "/v1/queries/q-2", "/v1/queries/q-2/cancel",
    "/v1/queries"].map(path => ["coordinator-1", path]));
  const shrunk = new Execution(ctx, { ...env(), COORDINATOR: first.COORDINATOR });
  for (const req of [query("q-2"), control("q-2"), control("q-2", true)]) {
    assert.equal((await shrunk.fetch(req)).status, 503);
  }
  await shrunk.alarm();
  assert.equal(calls.length, 4, "removing the owner cannot authorize another process");
});

test("the prior singleton keeps legacy execution ownership and answers replay across resize", async () => {
  const ctx = { storage: storage() };
  const e = pool(4);
  await ctx.storage.put("execution_id", "q-2");
  const legacy = new Execution(ctx, e);
  await legacy.fetch(control("q-2"));
  assert.deepEqual(await (await legacy.fetch(query("q-2"))).json(), { error: "execution_unbound" });
  assert.equal(await ctx.storage.get("coordinator_index"), undefined);
  assert.deepEqual(e.COORDINATOR.calls.map(r => r.id), ["coordinator"]);
  const own = { storage: storage() };
  await new Execution(own, e).fetch(query("q-2"));
  assert.equal(await own.storage.get("coordinator_index"), 3);
  const singleton = env();
  assert.equal((await new Execution(own, singleton).fetch(query("q-2"))).status, 200);
  assert.deepEqual(singleton.COORDINATOR.calls, []);
});

test("an unresolved pre-pool binding is repaired at owner zero without a new POST or a hint", async () => {
  const ctx = { storage: storage() };
  const initial = env({ COORDINATOR: namespace(() => { throw new Error("lost response"); }) });
  assert.equal((await new Execution(ctx, initial).fetch(query())).status, 500);
  const claim = await ctx.storage.get("request_v1");
  // These two fields did not exist in the singleton implementation.
  delete claim.wireRequest;
  ctx.storage.map.delete("coordinator_index");
  const { e } = adaptivePool();
  e.COORDINATOR = namespace(() => Response.json({ state: "finished", status: 200, answer: published },
    { headers: { "x-axon-query-sha256": claim.request } }));
  const restored = new Execution(ctx, e);
  assert.deepEqual(await (await restored.fetch(query())).json(), published);
  assert.deepEqual(e.COORDINATOR.calls.map(({ id, method }) => [id, method]), [["coordinator", "GET"]]);
  assert.equal(e.PLACEMENT_HINTS.calls.length, 0);
});

test("an overdue backstop stays on the original coordinator after expansion", async () => {
  const ctx = { storage: storage() };
  const e = pool(2);
  e.COORDINATOR = namespace(() => { throw new Error("lost response"); });
  assert.equal((await new Execution(ctx, e).fetch(query("q-2"))).status, 500);
  const grown = pool(4);
  const restored = new Execution(ctx, grown);
  await restored.alarm();
  assert.equal(grown.COORDINATOR.calls.length, 0);
  const claim = await ctx.storage.get("request_v1");
  await ctx.storage.put("request_v1", { ...claim, cancelAt: Date.now() - 1 });
  await restored.alarm();
  assert.deepEqual(grown.COORDINATOR.calls.map(({ id, method, url }) => [id, method, new URL(url).pathname]),
    [["coordinator-1", "POST", "/v1/queries/q-2/cancel"]]);
});

test("interleaved duplicate is refused while status and cancellation still reach the owner", async () => {
  const ctx = { storage: storage() };
  const entered = Promise.withResolvers();
  const answer = Promise.withResolvers();
  const e = pool(4);
  e.COORDINATOR = namespace(async (_, req) => {
    if (new URL(req.url).pathname === "/v1/queries") {
      entered.resolve();
      return answer.promise;
    }
    return Response.json({ state: "running" });
  });
  const execution = new Execution(ctx, e);
  const first = execution.fetch(query());
  await entered.promise;
  assert.equal((await execution.fetch(query())).status, 409);
  assert.equal((await execution.fetch(control("q-1"))).status, 200);
  assert.equal((await execution.fetch(control("q-1", true))).status, 200);
  answer.resolve(Response.json(published));
  assert.equal((await first).status, 200);
  assert.equal((await execution.fetch(query())).status, 200);
  assert.deepEqual(e.COORDINATOR.calls.map(c => c.id), Array(3).fill("coordinator-2"));
});

test("ambiguous transport errors preserve placement and a corrupt owner never causes fallback", async () => {
  const ctx = { storage: storage() };
  const e = pool(2);
  e.COORDINATOR = namespace(() => { throw new Error("lost response"); });
  assert.deepEqual(await (await new Execution(ctx, e).fetch(query("q-2"))).json(), { error: "outcome_unknown" });
  const grown = pool(4);
  await new Execution(ctx, grown).fetch(query("q-2"));
  assert.equal(grown.COORDINATOR.calls[0].id, "coordinator-1");
  assert.equal(grown.COORDINATOR.calls[0].method, "GET");
  for (const invalid of [-1, 1.5, null, "1", 4]) {
    await ctx.storage.put("coordinator_index",invalid);
    assert.equal((await new Execution(ctx, grown).fetch(control("q-2"))).status, 503);
  }
  assert.equal(grown.COORDINATOR.calls.length, 1);
});

test("pool configuration is bounded and invalid origins are refused before R2 or DO work", async () => {
  for (const n of ["0", "2.0", 2, " 2", "02", "2x", "5", null]) {
    const e = { ...pool(2), COORDINATOR_INSTANCES: n };
    assert.equal((await worker.fetch(query(), e)).status, 503);
    assert.equal(e.EXECUTION.calls.length, 0);
  }
  for (const bad of ["http://127.0.0.1:7000", "http://example.invalid:7001", "http://127.0.0.1:7001/",
    "http://test@127.0.0.1:7001", "http://127.0.0.1:7001/path"]) {
    const e = { ...pool(2), COORDINATOR_URLS: JSON.stringify([localOrigins[0], bad]) };
    assert.equal((await worker.fetch(query(), e)).status, 503);
    assert.equal(e.EXECUTION.calls.length, 0);
  }
  let reads = 0;
  for (const bad of [undefined, [], "https://one.invalid", "https://one.invalid,https://one.invalid",
    "https://one.invalid,http://two.invalid", "https://one.invalid,https://two.invalid/path",
    "https://one.invalid,https://name@two.invalid"]) {
    const e = hosted({COORDINATOR_INSTANCES:"2", LEAF_ENDPOINTS:bad, CONTROL:{head: async () => {reads++; return null;}}});
    assert.equal((await hostedWorker.fetch(query(), e)).status, 503);
    assert.equal(e.EXECUTION.calls.length, 0);
  }
  assert.equal(reads, 0);
  const stopped = hosted({COORDINATOR_INSTANCES:"4", LEAF_ENDPOINTS:scanOrigins.join(","), CONTROL:{head:async () => ({})}});
  assert.equal((await hostedWorker.fetch(query(),stopped)).status,503);
  assert.equal(stopped.EXECUTION.calls.length,0);
});

test("the eight-lane experiment only accepts eight distinct local origins", async () => {
  const origins = Array.from({ length: 8 }, (_, i) => `https://scan-${i}.example.invalid`);
  const publicPool = hosted({ COORDINATOR_INSTANCES: "8", LEAF_ENDPOINTS: origins.join(",") });
  let reads = 0;
  for (const e of [publicPool, pool(5), pool(6), pool(7), { ...pool(8), COORDINATOR_INSTANCES: 8 },
                   { ...pool(8), COORDINATOR_INSTANCES: "08" }, { ...pool(4), COORDINATOR_INSTANCES: "8" },
                   { ...pool(8), COORDINATOR_URLS: JSON.stringify([...localOrigins.slice(0, 7), localOrigins[1]]) },
                   { ...pool(8), COORDINATOR_URLS: JSON.stringify([...localOrigins.slice(0, 7), origins[7]]) }]) {
    e.CONTROL = { head: async () => { reads++; return null; } };
    const entry = e === publicPool ? hostedWorker : worker;
    const response = await entry.fetch(query(), e);
    assert.equal(response.status, 503);
    assert.equal((await response.json()).error, "invalid_coordinator_pool");
    assert.equal(e.EXECUTION.calls.length, 0);
    assert.equal(e.COORDINATOR.calls.length, 0);
  }
  assert.equal(reads, 0);
});

test("eight local hash owners stay pinned for control calls and reject removal", async () => {
  const e = pool(8);
  const shrunk = pool(4);
  for (const [i, owner] of [1, 6, 3, 0, 5, 2, 7, 4].entries()) {
    const id = `q-${i}`;
    const ctx = { storage: storage() };
    const name = owner === 0 ? "coordinator" : "coordinator-" + owner;
    assert.equal((await new Execution(ctx, e).fetch(query(id))).status, 200);
    assert.equal(await ctx.storage.get("coordinator_index"), owner);
    assert.equal(e.COORDINATOR.calls.at(-1).id, name);
    assert.equal((await new Execution(ctx, e).fetch(control(id, true))).status, 200);
    assert.equal(e.COORDINATOR.calls.at(-1).id, name);
    if (owner >= 4) assert.equal((await new Execution(ctx, shrunk).fetch(control(id))).status, 503);
  }
  assert.equal(shrunk.COORDINATOR.calls.length, 0);
});

test("each public coordinator gets one scan origin and a partition of global process limits", async () => {
  const e = hosted({COORDINATOR_INSTANCES:"4",LEAF_ENDPOINTS:scanOrigins.join(",")});
  const starts = [];
  for (const [i, name] of ["coordinator","coordinator-1","coordinator-2","coordinator-3"].entries()) {
    const ctx = {
      id: { equals: other => other === name },
      storage: storage(),
      container: {
        running:false,
        start(options) { starts.push(options); this.running=true; },
        getTcpPort: () => ({ fetch: async () => Response.json({state:"ok"}) }),
      },
    };
    const instance = new HostedCoordinator(ctx,e);
    assert.equal((await instance.fetch(query())).status,200);
    assert.equal((await new HostedCoordinator(ctx,e).fetch(query())).status,200);
    const options = starts.at(-1);
    assert.equal(options.env.LEAF_ENDPOINTS,scanOrigins[i]);
    assert.equal(options.env.CONTROL_BUCKET,e.CONTROL_BUCKET);
    assert.equal(options.env.OUTPUT_URI_PREFIX,e.OUTPUT_URI_PREFIX);
    assert.equal(options.entrypoint[options.entrypoint.indexOf("--spend-cap-usd")+1],e.SPEND_CAP_USD);
    assert.equal(options.entrypoint[options.entrypoint.indexOf("--stop-owner")+1],e.STOP_OWNER);
    assert.equal(options.env.MAX_CONCURRENT_EXECUTIONS,"1");
    assert.equal(options.env.MAX_QUEUED_EXECUTIONS,"2");
    assert.equal(options.env.MAX_PLANNING,"1");
    const changed = {...e,LEAF_ENDPOINTS:scanOrigins.slice().reverse().join(",")};
    assert.equal((await new HostedCoordinator(ctx,changed).fetch(query())).status,503);
    assert.equal((await new HostedCoordinator(ctx,hosted()).fetch(query())).status,503);
    ctx.storage.map.delete("coordinator_pool"); // live legacy singleton
    assert.equal((await new HostedCoordinator(ctx,e).fetch(query())).status,503);
  }
  assert.equal(starts.length,4);
  const req = new Request("https://door/v1/metrics",{headers:{[COORDINATOR_HEADER]:COORDINATOR_SECRET}});
  const metrics = await hostedWorker.fetch(req,e);
  assert.equal(metrics.headers.get("x-axon-coordinator-index"),"0");
  assert.equal(metrics.headers.get("x-axon-coordinator-instances"),"4");
});

function adaptivePool() {
  const e = { ...pool(4), COORDINATOR_PLACEMENT: "two-choice" };
  const hints = new localEntry.PlacementHints({}, e);
  e.PLACEMENT_HINTS = namespace((_, req) => hints.fetch(req));
  return { e, hints };
}

test("two choices count pending submissions and persist one winner before dispatch", async () => {
  // Both IDs hash to 2, with 1 as their alternate. Only the first is running.
  const { e, hints } = adaptivePool();
  const entered = Promise.withResolvers();
  const finish = Promise.withResolvers();
  const first = { storage: storage() };
  const second = { storage: storage() };
  let attempts = 0;
  let wireDigest;
  let replyDigest;
  e.COORDINATOR = namespace(async (name, req) => {
    if (new URL(req.url).pathname === "/v1/queries") {
      const wire = await req.text();
      const id = JSON.parse(wire).execution_id;
      if (id === "q-1") {
        assert.equal(name, "coordinator-2");
        assert.deepEqual(await first.storage.get("placement_decision"),
          { primary: 2, secondary: 1, choice: 2, primary_load: 0, secondary_load: 0 });
        entered.resolve();
        return finish.promise;
      }
      assert.equal(id, "q-9");
      assert.equal(await second.storage.get("execution_id"), id);
      assert.equal(await second.storage.get("coordinator_index"), 1);
      attempts++;
      wireDigest = createHash("sha256").update(wire).digest("hex");
      throw new Error("ambiguous delivery");
    }
    assert.equal(name, "coordinator-1");
    return Response.json({ state: "finished", status: 200, answer: { ...published, execution_id: "q-9" } },
      { headers: { "x-axon-query-sha256": replyDigest } });
  });
  const original = new Execution(first, e).fetch(query("q-1"));
  await entered.promise;
  assert.deepEqual(await (await new Execution(second, e).fetch(query("q-9"))).json(), { error: "outcome_unknown" });
  replyDigest = createHash("sha256").update(await query("q-9").text()).digest("hex");
  assert.notEqual(wireDigest, replyDigest, "the dispatched wire includes a placement deadline");
  assert.equal((await second.storage.get("request_v1")).request, replyDigest);
  assert.equal((await second.storage.get("request_v1")).wireRequest, wireDigest);
  assert.deepEqual(await second.storage.get("placement_decision"),
    { primary: 2, secondary: 1, choice: 1, primary_load: 1, secondary_load: 0 });
  assert.equal(hints.leases.size, 1);
  finish.resolve(Response.json(published));
  assert.equal((await original).status, 200);
  assert.equal(hints.leases.size, 0);
  assert.equal(e.PLACEMENT_HINTS.calls.length, 4);
  assert(e.PLACEMENT_HINTS.calls.every(c => c.id === "coordinators-v1-4"));
  // A new choice would select the now-idle primary. Neither retries nor
  // controls should even consult PLACEMENT_HINTS after the durable write.
  e.PLACEMENT_HINTS = namespace(() => { throw new Error("no hints"); });
  const retry = new Execution(second, e);
  await retry.fetch(control("q-9"));
  await retry.fetch(control("q-9", true));
  await retry.alarm(); // A stale alarm cannot cancel a later attempt.
  assert.equal((await retry.fetch(submission({ execution_id: "q-9", deadline_ms: 900 }))).status, 409);
  assert.deepEqual(await (await retry.fetch(query("q-9"))).json(), { error: "outcome_unknown" });
  replyDigest = wireDigest;
  assert.equal((await retry.fetch(query("q-9"))).status, 200);
  assert.equal((await retry.fetch(query("q-9"))).status, 200);
  assert.equal(attempts, 1, "lost delivery can only be repaired with a bound GET");
  assert.equal(e.PLACEMENT_HINTS.calls.length, 0);
  assert.deepEqual(e.COORDINATOR.calls.map(r => r.id), ["coordinator-2", ...Array(5).fill("coordinator-1")]);
});

test("interleaved status and duplicate cannot race the first two-choice selection", async () => {
  const { e, hints } = adaptivePool();
  const entered = Promise.withResolvers();
  const resume = Promise.withResolvers();
  e.PLACEMENT_HINTS = namespace(async (_, req) => {
    if (req.url.endsWith("/choose")) {
      entered.resolve();
      await resume.promise;
    }
    return hints.fetch(req);
  });
  const instance = new Execution({ storage: storage() }, e);
  const first = instance.fetch(query());
  await entered.promise;
  assert.equal((await instance.fetch(query())).status, 409);
  assert.equal((await instance.fetch(control("q-1"))).status, 503);
  assert.equal((await instance.fetch(control("q-1", true))).status, 503);
  assert.equal(e.COORDINATOR.calls.length, 0);
  resume.resolve();
  assert.equal((await first).status, 200);
  assert.equal(e.COORDINATOR.calls.length, 1);
  assert.equal(hints.leases.size, 0);
});

test("hint failures are advisory and cannot transfer ownership after a refusal", async () => {
  for (const failure of [
    undefined,
    namespace(() => { throw new Error("unavailable"); }),
    namespace(() => new Promise(() => {})),
    namespace(() => new Response(null, { status: 204, headers: {
      "x-axon-choice": "3", "x-axon-first-load": "1", "x-axon-second-load": "0",
    } })),
    namespace(() => new Response(null, { status: 204, headers: {
      "x-axon-choice": "1", "x-axon-first-load": "0", "x-axon-second-load": "0",
    } })),
  ]) {
    const ctx = { storage: storage() };
    const { e } = adaptivePool();
    e.PLACEMENT_HINTS = failure;
    e.COORDINATOR = namespace(() => Response.json({ error: "busy", detail: { retryable: true } }, { status: 503 }));
    assert.equal((await new Execution(ctx, e).fetch(query())).status, 503);
    assert.deepEqual(await ctx.storage.get("placement_decision"),
      { primary: 2, secondary: 1, choice: 2, primary_load: null, secondary_load: null });
    const next = adaptivePool().e;
    assert.equal((await new Execution(ctx, next).fetch(query())).status, 200);
    assert.deepEqual(next.COORDINATOR.calls.map(c => c.id), ["coordinator-2"]);
    assert.equal(next.PLACEMENT_HINTS.calls.length, 0);
  }
});

test("the hint service bounds abandoned leases, validates candidates and expires stale occupancy", async t => {
  const { e, hints } = adaptivePool();
  let now = 1000;
  t.mock.method(Date, "now", () => now);
  const request = (token, overrides = {}, path = "choose") => new Request("https://placement/" + path, {
    method: "POST",
    headers: {
      [COORDINATOR_HEADER]: e.COORDINATOR_SECRET,
      "x-axon-lease": token,
      "x-axon-first": "2", "x-axon-second": "1", "x-axon-expires": "1100",
      ...overrides,
    },
  });
  const token = crypto.randomUUID();
  assert.equal((await hints.fetch(request(token, { [COORDINATOR_HEADER]: "bad" }))).status, 401);
  for (const bad of [{ "x-axon-first": "1" }, { "x-axon-second": "4" }, { "x-axon-first": "02" },
                     { "x-axon-expires": "999" }, { "x-axon-expires": "11001" }]) {
    assert.equal((await hints.fetch(request(token, bad))).status, 400);
  }
  assert.equal(hints.leases.size, 0);
  assert.equal((await hints.fetch(request(token))).headers.get("x-axon-choice"), "2");
  assert.equal((await hints.fetch(request(token))).status, 409);
  assert.equal((await hints.fetch(request(crypto.randomUUID()))).headers.get("x-axon-choice"), "1");
  for (let i = 2; i < 64; i++) assert.equal((await hints.fetch(request(crypto.randomUUID()))).status, 204);
  assert.equal((await hints.fetch(request(crypto.randomUUID()))).status, 503);
  now = 1100;
  const after = await hints.fetch(request(crypto.randomUUID(), { "x-axon-expires": "2100" }));
  assert.equal(after.headers.get("x-axon-first-load"), "0");
  assert.equal(after.headers.get("x-axon-second-load"), "0");
  assert.equal(after.headers.get("x-axon-choice"), "2");
  assert.equal((await hints.fetch(request(token, {}, "release"))).status, 204);
  assert.equal(hints.leases.size, 1, "a late release cannot revoke the newer lease");
});

test("two-choice release covers storage failure and a lost release cannot erase the answer", async () => {
  const { e, hints } = adaptivePool();
  const broken = storage();
  broken.transaction = async () => { throw new Error("write failed"); };
  await assert.rejects(new Execution({ storage: broken }, e).fetch(query()), /write failed/);
  assert.equal(hints.leases.size, 0);
  assert.equal(e.COORDINATOR.calls.length, 0);
  e.PLACEMENT_HINTS = namespace((_, request) => {
    if (request.url.endsWith("/release")) throw new Error("release lost");
    return hints.fetch(request);
  });
  const ctx = { storage: storage() };
  assert.equal((await new Execution(ctx, e).fetch(query())).status, 200);
  assert.equal((await new Execution(ctx, e).fetch(query())).status, 200);
  assert.equal(e.COORDINATOR.calls.length, 1);
});

test("legacy owners, singleton, default hash and unauthorized submissions do not consult hints", async () => {
  const { e } = adaptivePool();
  const ctx = { storage: storage() };
  // Simulate a bound, retryable singleton created before coordinator_index existed.
  const singleton = env({ COORDINATOR: namespace(() => Response.json({ error: "busy", detail: { retryable: true } }, { status: 503 })) });
  assert.equal((await new Execution(ctx, singleton).fetch(query())).status, 503);
  ctx.storage.map.delete("coordinator_index");
  assert.equal((await new Execution(ctx, e).fetch(query())).status, 200);
  assert.equal(await ctx.storage.get("coordinator_index"), 0);
  assert.equal((await new Execution({ storage: storage() }, e).fetch(query("q-1", "wrong"))).status, 401);
  for (const config of [pool(1), { COORDINATOR_PLACEMENT: undefined }, { COORDINATOR_PLACEMENT: "hash" }]) {
    const s = storage();
    assert.equal((await new Execution({ storage: s }, { ...e, ...config }).fetch(query())).status, 200);
    assert.equal(await s.get("placement_decision"), undefined);
  }
  assert.equal(e.PLACEMENT_HINTS.calls.length, 0);
  assert.equal((await worker.fetch(query(), { ...e, COORDINATOR_PLACEMENT: "bad" })).status, 503);
});

function timedQuery(body) {
  return new Request("https://door/v1/queries", {
    method: "POST", headers: { [COORDINATOR_HEADER]: COORDINATOR_SECRET }, body,
  });
}

test("short or non-rewritable deadlines bypass a stalled hint and preserve the wire request", async t => {
  t.mock.timers.enable({ apis: ["setTimeout", "Date"], now: 10000 });
  const { e } = adaptivePool();
  e.PLACEMENT_HINTS = namespace(() => new Promise(() => {}));
  const bodies = [];
  e.COORDINATOR = namespace(async (name, req) => {
    assert.equal(name, "coordinator-2");
    bodies.push(await req.text());
    return Response.json(published);
  });
  const body = (duration, absolute) => JSON.stringify({
    execution_id: "q-1", deadline_ms: duration, deadline_at_ms: absolute, query: {},
  });
  const nearLimit = body(500);
  for (const raw of [
    body(10), body(500, 10010), body(500, 10600), body(500, null),
    nearLimit + " ".repeat(65536 - nearLimit.length),
  ]) {
    const ctx = { storage: storage() };
    assert.equal((await new Execution(ctx, e).fetch(timedQuery(raw))).status, 200);
    assert.equal(bodies.at(-1), raw);
    assert.equal(await ctx.storage.get("coordinator_index"), 2);
    assert.equal((await ctx.storage.get("placement_decision")).primary_load, null);
  }
  assert.equal(e.PLACEMENT_HINTS.calls.length, 0);
});

test("a stalled hint consumes at most a tenth of the remaining time and never resets the deadline", async t => {
  t.mock.timers.enable({ apis: ["setTimeout", "Date"], now: 10000 });
  const { e } = adaptivePool();
  const ctx = { storage: storage() };
  const originalRead = ctx.storage.get;
  ctx.storage.get = async key => {
    if (key === "execution_id") t.mock.timers.tick(40);
    return originalRead(key);
  };
  const entered = Promise.withResolvers();
  e.PLACEMENT_HINTS = namespace(() => {
    entered.resolve();
    return new Promise(() => {});
  });
  const original = ' {"execution_id":"q-1", "deadline_ms":240,"query":{"n":9007199254740993}}';
  e.COORDINATOR = namespace(async (name, req) => {
    assert.equal(name, "coordinator-2");
    assert.equal(Date.now(), 10060);
    const wire = await req.text();
    assert.equal(wire, original.replace("{", '{"deadline_at_ms":10240,'));
    // This is the coordinator's effective deadline calculation.
    const query = JSON.parse(wire);
    assert.equal(Math.min(Date.now() + query.deadline_ms, query.deadline_at_ms) - Date.now(), 180);
    return Response.json(published);
  });
  const pending = new Execution(ctx, e).fetch(timedQuery(original));
  await entered.promise;
  t.mock.timers.tick(19);
  await Promise.resolve();
  assert.equal(e.COORDINATOR.calls.length, 0);
  t.mock.timers.tick(1);
  assert.equal((await pending).status, 200);
  assert.equal(e.COORDINATOR.calls.length, 1);
  assert.equal(await ctx.storage.get("alarm"), 15240);
});

test("caller-pinned absolute deadline survives advisory timeout without changing request identity", async t => {
  t.mock.timers.enable({ apis: ["setTimeout", "Date"], now: 10000 });
  const { e } = adaptivePool();
  const entered = Promise.withResolvers();
  e.PLACEMENT_HINTS = namespace(() => {
    entered.resolve();
    return new Promise(() => {});
  });
  const raw = '{"execution_id":"q-1", "deadline_ms":1000,"deadline_at_ms":10150,"query":{}}';
  e.COORDINATOR = namespace(async (_, req) => {
    assert.equal(await req.text(), raw);
    return Response.json(published);
  });
  const ctx = { storage: storage() };
  const pending = new Execution(ctx, e).fetch(timedQuery(raw));
  await entered.promise;
  t.mock.timers.tick(15);
  assert.equal((await pending).status, 200);
  assert.equal(await ctx.storage.get("alarm"), 15150);
});

test("a late timer cannot dispatch expired work or cache a refusal on the pinned owner", async t => {
  t.mock.timers.enable({ apis: ["setTimeout", "Date"], now: 10000 });
  const { e } = adaptivePool();
  const entered = Promise.withResolvers();
  e.PLACEMENT_HINTS = namespace(() => {
    entered.resolve();
    return new Promise(() => {});
  });
  const ctx = { storage: storage() };
  const pending = new Execution(ctx, e).fetch(query());
  await entered.promise;
  t.mock.timers.tick(1100);
  assert.equal((await pending).status, 504);
  assert.equal(e.COORDINATOR.calls.length, 0);
  assert.equal(await ctx.storage.get("answer"), undefined);
  assert.equal(await ctx.storage.get("alarm"), undefined);
  assert.equal(await ctx.storage.get("coordinator_index"), 2);
  const retry = new Execution(ctx, e);
  assert.equal((await retry.fetch(query())).status, 200);
  assert.equal(e.PLACEMENT_HINTS.calls.length, 1);
  assert.deepEqual(e.COORDINATOR.calls.map(c => c.id), ["coordinator-2"]);
});

const tenantShares = ["alpha", "beta"].map((id, i) => ({
  id, secret: ("fixture-" + i).repeat(4), max_outstanding: 1, max_cpu_slots: 2, max_memory_bytes: 1 << 29,
}));

test("tenant credentials scope Worker routing, replay, cancellation and alarm delivery", async () => {
  const [alpha, beta] = tenantShares;
  const e = env({
    AXON_TENANTS: JSON.stringify(tenantShares),
    COORDINATOR: namespace(() => Response.json({ ...published, execution_id: "alpha_a" })),
  });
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
  const claim = await ctx.storage.get("request_v1");
  assert.equal(claim.tenantId, alpha.id);
  await execution.alarm();
  assert.equal(e.COORDINATOR.calls.length, 2, "a stale alarm must respect the active deadline");
  await ctx.storage.put("request_v1", { ...claim, cancelAt: 1 });
  const rotated = { ...alpha, secret: "rotated-test-credential".repeat(2) };
  e.AXON_TENANTS = JSON.stringify([rotated, beta]);
  await execution.alarm();
  assert.equal(e.COORDINATOR.calls.at(-1).headers.get(COORDINATOR_HEADER), rotated.secret);
  assert.equal(new URL(e.COORDINATOR.calls.at(-1).url).pathname, "/v1/queries/alpha_a/cancel");
  const calls = e.COORDINATOR.calls.length;
  e.AXON_TENANTS = JSON.stringify([beta]);
  await execution.alarm();
  assert.equal(e.COORDINATOR.calls.length, calls, "no fallback on missing tenant");
  delete e.AXON_TENANTS;
  await execution.alarm();
  assert.equal(e.COORDINATOR.calls.length, calls, "no fallback on policy removal");
});

test("an unresolved tenant claim can only be repaired by its owner's bound status read", async () => {
  const [alpha, beta] = tenantShares;
  const id = "alpha_lost";
  const ctx = { storage: storage() };
  const digest = createHash("sha256").update(await query(id).text()).digest("hex");
  const answer = { ...published, execution_id: id };
  const e = env({
    AXON_TENANTS: JSON.stringify(tenantShares),
    COORDINATOR: namespace((_, request) => {
      if (request.method === "POST") throw new Error("lost reply");
      return Response.json({ state: "finished", status: 200, answer }, {
        headers: { "x-axon-query-sha256": digest },
      });
    }),
  });
  const send = secret => new Execution(ctx, e).fetch(query(id, secret));
  const lost = await send(alpha.secret);
  assert.deepEqual(await lost.json(), { error: "outcome_unknown" });
  const alarm = await ctx.storage.get("alarm");
  assert.equal((await send(beta.secret)).status, 403);
  assert.equal(e.COORDINATOR.calls.length, 1);

  const rotated = { ...alpha, secret: "new-fixture-credential".repeat(2) };
  e.AXON_TENANTS = JSON.stringify([rotated, beta]);
  assert.equal((await send(alpha.secret)).status, 401);
  assert.deepEqual(await (await send(rotated.secret)).json(), answer);
  assert.deepEqual(e.COORDINATOR.calls.map(c => c.method), ["POST", "GET"]);
  assert.equal(e.COORDINATOR.calls[1].headers.get(COORDINATOR_HEADER), rotated.secret);
  assert.equal((await ctx.storage.get("request_v1")).request, digest);
  assert.equal(await ctx.storage.get("alarm"), alarm);
  assert.ok(!JSON.stringify([...ctx.storage.map]).includes(rotated.secret));

  // Even with the wrong DO namespace a shared credential cannot inherit a tenant receipt.
  delete e.AXON_TENANTS;
  assert.deepEqual(await (await send(COORDINATOR_SECRET)).json(), { error: "execution_conflict" });
  assert.equal(e.COORDINATOR.calls.length, 2);
});

test("tenant contention permits retry of the same wire request only", async () => {
  const [alpha] = tenantShares;
  const id = "alpha_busy";
  const ctx = { storage: storage() };
  const responses = [
    Response.json({ error: "tenant_busy" }, { status: 429, headers: { "retry-after": "3" } }),
    Response.json({ ...published, execution_id: id }),
  ];
  const e = env({ AXON_TENANTS: JSON.stringify(tenantShares), COORDINATOR: namespace(() => responses.shift()) });
  const first = await new Execution(ctx, e).fetch(query(id, alpha.secret));
  assert.equal(first.status, 429);
  assert.equal(first.headers.get("retry-after"), "3");
  assert.equal(await ctx.storage.get("alarm"), undefined);
  const changed = new Request(query(id, alpha.secret), { body: (await query(id).text()) + " " });
  assert.equal((await new Execution(ctx, e).fetch(changed)).status, 409);
  assert.equal((await new Execution(ctx, e).fetch(query(id, alpha.secret))).status, 200);
  assert.deepEqual(e.COORDINATOR.calls.map(c => c.method), ["POST", "POST"]);
});

test("malformed UTF-8 cannot collapse into a replacement character in a receipt", async () => {
  const e = env();
  const ctx = { storage: storage() };
  const bytes = new TextEncoder().encode('{"execution_id":"q-1","deadline_ms":1000,"query":"X"}');
  bytes[bytes.indexOf(88)] = 255;
  assert.equal((await worker.fetch(submit(bytes), e)).status, 400);
  assert.equal((await new Execution(ctx, e).fetch(submit(bytes))).status, 400);
  assert.equal(ctx.storage.map.size, 0);
  assert.equal(e.EXECUTION.calls.length, 0);
  assert.equal(e.COORDINATOR.calls.length, 0);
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
    storage: storage(),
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

test("a tenant's status, cancellation and rotated alarm follow the saved owner after pool growth", async () => {
  const [alpha, beta] = tenantShares;
  const id = "alpha_a"; // owner one at width two, owner three at width four
  const ctx = { storage: storage() };
  const coordinator = namespace(async (_, request) => {
    if (new URL(request.url).pathname === "/v1/queries") throw new Error("lost reply");
    return Response.json({ state: "cancelling" });
  });
  const first = { ...pool(2), AXON_TENANTS: JSON.stringify(tenantShares), COORDINATOR: coordinator };
  const reply = await new Execution(ctx, first).fetch(query(id, alpha.secret));
  assert.equal((await reply.json()).error, "outcome_unknown");
  assert.equal(await ctx.storage.get("coordinator_index"), 1);
  const rotated = { ...alpha, secret: "replacement-test-credential".repeat(2) };
  const grown = { ...pool(4), AXON_TENANTS: JSON.stringify([rotated, beta]), COORDINATOR: coordinator };
  const execution = new Execution(ctx, grown);
  const route = (secret, cancel) => {
    const req = control(id, cancel);
    req.headers.set(COORDINATOR_HEADER, secret);
    return execution.fetch(req);
  };
  for (const cancel of [false, true]) {
    assert.equal((await route(alpha.secret, cancel)).status, 401);
    assert.equal((await route(beta.secret, cancel)).status, 401);
    assert.equal((await route(rotated.secret, cancel)).status, 200);
  }
  const claim = await ctx.storage.get("request_v1");
  await ctx.storage.put("request_v1", { ...claim, cancelAt: 1 });
  await execution.alarm();
  assert.deepEqual(coordinator.calls.map(c => c.id), Array(4).fill("coordinator-1"));
  assert.deepEqual(coordinator.calls.map(c => new URL(c.url).pathname),
    ["/v1/queries", "/v1/queries/alpha_a", "/v1/queries/alpha_a/cancel", "/v1/queries/alpha_a/cancel"]);
  assert.deepEqual(coordinator.calls.map(c => c.headers.get(COORDINATOR_HEADER)),
    [alpha.secret, rotated.secret, rotated.secret, rotated.secret]);
  for (const secret of [alpha.secret, rotated.secret]) {
    assert.ok(!JSON.stringify([...ctx.storage.map]).includes(secret));
  }
});

test("a hosted pool checks tenant capacity against one coordinator and one scan origin", async () => {
  let reads = 0;
  const [alpha] = tenantShares;
  const e = hosted({
    COORDINATOR_INSTANCES: "2", LEAF_ENDPOINTS: scanOrigins.slice(0, 2).join(","),
    CONTROL: { head: async () => { reads++; return null; } },
  });
  for (const policy of [tenantShares.map(t => ({ ...t, max_cpu_slots: 1 })), [alpha], [{ ...alpha, max_cpu_slots: 1, max_outstanding: 2 }]]) {
    e.AXON_TENANTS = JSON.stringify(policy);
    const denied = await hostedWorker.fetch(query("alpha_a", alpha.secret), e);
    assert.equal(denied.status, 503);
    assert.equal((await denied.json()).error, "invalid_coordinator_pool");
  }
  assert.equal(reads, 0);
  assert.equal(e.EXECUTION.calls.length, 0);
  e.AXON_TENANTS = JSON.stringify([{ ...alpha, max_cpu_slots: 1 }]);
  assert.equal((await hostedWorker.fetch(query("alpha_a", alpha.secret), e)).status, 200);
  assert.equal(e.EXECUTION.calls[0].id, "tenant:alpha_a");
});

for (const refusal of [
  { error: "busy", detail: { retryable: true } }, { error: "stop_unknown", detail: { retryable: true } }, { error: "stopped", detail: { stopped_by: "operator", retryable: true } },
  { error: "stopped", detail: { retryable: true } },
  { error: "ledger_unavailable", detail: { retryable: true } },
  { error: "control_unavailable", detail: { retryable: true } }, { error: "tenant_admission_unavailable" },
  ...["coordinator_unavailable", "coordinator_drain_required", "container_unavailable",
    "container_in_local_entry", "container_not_ready", "start_record_unavailable", "container_config_stale",
    "private_intercept_failed", "private_intercept_unavailable",
    "private_not_enabled", "private_binding_missing", "private_configuration_invalid", "hosted_not_authorized",
    "invalid_coordinator_pool", "not_a_local_deployment", "hosted_settings_in_local_entry"].map(error => ({ error })),
]) {
  test(`pre-start 503 ${refusal.error}${refusal.detail?.stopped_by ? " by operator" : ""} allows one same-ID retry after restart`, async () => {
    const ctx = { storage: storage() };
    const responses = [Response.json(refusal, { status: 503, headers: { "retry-after": "3" } }), Response.json(published)];
    const e = env({ COORDINATOR: namespace(() => responses.shift()) });
    const first = await new Execution(ctx, e).fetch(query());
    assert.equal(first.status, 503);
    assert.equal(first.headers.get("retry-after"), "3");
    assert.equal(await ctx.storage.get("alarm"), undefined);
    const restarted = new Execution(ctx, e);
    assert.equal((await restarted.fetch(submission({ deadline_ms: 2000 }))).status, 409);
    const copies = await Promise.all([restarted.fetch(query()), restarted.fetch(query())]);
    assert.ok(copies.some(r => r.status === 200));
    assert.ok(copies.every(r => [200, 409].includes(r.status)));
    assert.deepEqual(await (await new Execution(ctx, e).fetch(query())).json(), published);
    assert.deepEqual(e.COORDINATOR.calls.map(c => c.method), ["POST", "POST"]);
  });
}

for (const refusal of [
  { error: "ledger_unavailable" }, { error: "ledger_unavailable", detail: { retryable: "true" } },
  { error: "control_unavailable" }, { error: "busy" }, { error: "stop_unknown" },
  { error: "stopped", detail: { stopped_by: "operator" } }, { error: "private_export_unavailable" },
  { error: "ledger_charge_uncertain" }, { error: "stopped" }, { error: "unknown", detail: { retryable: true } },
]) {
  test(`terminal or legacy 503 ${JSON.stringify(refusal)} survives restart`, async () => {
    const ctx = { storage: storage() };
    const e = env({ COORDINATOR: namespace(() => Response.json(refusal, { status: 503, headers: { "retry-after": "3" } })) });
    for (let i = 0; i < 2; i++) {
      const response = await new Execution(ctx, e).fetch(query());
      assert.equal(response.status, 503);
      assert.deepEqual(await response.json(), refusal);
    }
    assert.equal(e.COORDINATOR.calls.length, 1);
  });
}

test("hosted and private executions distinguish a refused reservation from a possible charge", async () => {
  const { privateDoor } = await import("../src/private.js");
  for (const Door of [HostedExecution, privateDoor.Execution]) {
    const ctx = { storage: storage() };
    const answers = [{ error: "ledger_unavailable", detail: { retryable: true } }, { error: "ledger_charge_uncertain" }];
    const e = hosted({ PRIVATE_M3: "1", LEAF: { fetch() {} },
      COORDINATOR: namespace(() => Response.json(answers.shift(), { status: 503 })) });
    for (const error of ["ledger_unavailable", "ledger_charge_uncertain", "ledger_charge_uncertain"]) {
      assert.equal((await (await new Door(ctx, e).fetch(query())).json()).error, error);
    }
    assert.deepEqual(e.COORDINATOR.calls.map(c => c.method), ["POST", "POST"]);
  }
});
