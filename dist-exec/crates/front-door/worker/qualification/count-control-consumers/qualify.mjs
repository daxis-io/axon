// The hosted qualification invokes this file explicitly with its native and WASM artifacts.
import assert from "node:assert/strict";
import { createHash, createHmac } from "node:crypto";
import { mkdir, mkdtemp, readFile, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { createRequire } from "node:module";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { test, after } from "node:test";
import { startBoundedChild } from "../../tools/bounded-child.mjs";
import { startDispatchSpy } from "../../tools/dispatch-spy.mjs";

const worker = fileURLToPath(new URL("../..", import.meta.url));
const leafBuild = process.env.COUNT_CONTROL_LEAF_BUILD;
const receipts = process.env.COUNT_CONTROL_RECEIPTS;
const bin = process.env.COUNT_CONTROL_NATIVE;
const stock = process.env.COUNT_CONTROL_STOCK;
assert.ok(leafBuild && receipts && bin && stock, "exact native/WASM artifacts and receipt directory are required");
const require = createRequire(new URL("../../../../scan-leaf-worker/package.json", import.meta.url));
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");
const sha = value => createHash("sha256").update(value).digest("hex");
const qualify = "qualification/count-control-consumers";
const controlHarness = "qualification/count-control-authority";
const root = "count-control-qualification/";
const scope = "r2://exchange/" + root;
const execution = "a".repeat(64);
const owner = "local-count-control-owner";
const bearer = "c".repeat(64);
const dispatchKey = "d".repeat(64);
const allowance = 33316;
const slot = root + "_ops/owners/" + execution;
const marker = root + "_ops/running/" + execution + "~" + owner;
const stopKey = root + "_ops/stop.json";
const claim = root + "_ops/count-read-v1/" + execution;
const pin = { scope, execution_id: execution, owner, epoch: 1, generation: 1, slot_key: slot, marker_key: marker };
const fresh = { ok: true, admitted: true, disposition: "admitted", epoch: 1, generation: 1 };
const tracked = granted => ({ ok: true, admitted: false, disposition: "tracked", granted });
const used = [409, "execution_used"];
const stopped = [503, "stopped"];
const unknown = [502, "outcome_unknown"];
const observed = [503, "qualification_admission_settled"];

const fixture = new URL("../../../../scan-leaf/tests/data/table-without-dv-small/", import.meta.url);
const part = "part-00000-517f5d32-9c95-48e8-82b4-0229cc194867-c000.snappy.parquet";
const log0 = "_delta_log/00000000000000000000.json";
const log1 = "_delta_log/00000000000000000001.json";
const log = await readFile(new URL(log0, fixture));
const data = await readFile(new URL(part, fixture));
const { add } = JSON.parse(log.toString().split("\n").find(line => line.startsWith('{"add":')));
assert.equal(JSON.parse(add.stats).numRecords, 10);
const v1 = JSON.stringify({ add: { ...add, path: "new-data.parquet" } }) + "\n";
const manifest = JSON.stringify([[log0, log], [part, data]].map(([path, bytes]) =>
  ({ byte_size: bytes.length, path, sha256: sha(bytes) })));
assert.equal(sha(manifest), "1cb406ecc6ad702d4e95bcdc713c4b863dd3368ff54875caed45e7c699f2d646");
assert.equal(data.length + 16384, 16932);
const tablePrefix = `synthetic-orders-v1/${sha(manifest)}/${sha("count control v0")}/`;
const table = "r2://tables/" + tablePrefix;
const reads = [{ key: tablePrefix + "_fixture.json", requested: 16384, bytes: Buffer.byteLength(manifest) },
  { key: tablePrefix + part, requested: data.length, bytes: data.length }];
const binding = {
  execution_id: execution, enforcement_owner: owner, scope_id: "local-scope", policy_decision_id: "local-policy",
  resource: { connection_id: "local", provider_namespace: "tables", provider_object_id: "fixture" },
  table_uri: table, delta_version: 0, manifest_sha256: sha(manifest),
  active_snapshot_sha256: sha(JSON.stringify([0, [[part, data.length, sha(data)]]])),
};

const module = (path, contents) => ({ type: "ESModule", path, ...(contents && { contents }) });
const controlModules = [`${controlHarness}/harness.mjs`, "src/count-control-authority.js",
  "src/count-control-entry.js", "src/count-lifecycle.js", "src/lib.js"].map(path => module(join(worker, path)));
const leafModules = [
  module(join(leafBuild, "leaf.mjs"), await readFile(join(worker, qualify, "leaf.mjs"), "utf8")),
  module(join(leafBuild, "joined-tables.mjs"), await readFile(join(worker, "qualification/count-admission-authority/joined-tables.mjs"), "utf8")),
  module(join(leafBuild, "private-count.js"), await readFile(new URL("../../../../scan-leaf-worker/private-count.js", import.meta.url), "utf8")),
  module(join(leafBuild, "build/index.js")),
  { type: "CompiledWasm", path: join(leafBuild, "build/index_bg.wasm") },
];

const results = {};
after(async () => {
  await writeFile(join(receipts, "cases.json"), JSON.stringify({
    fixture: { binding, log0: sha(log), append: sha(v1), parquet: sha(data), v0Rows: 10, v1Rows: 20 },
    allowance: { planning: 16384, leaf: 16932, combined: allowance },
    artifacts: { native: sha(await readFile(bin)), stock: sha(await readFile(stock)),
      wasm: sha(await readFile(join(leafBuild, "build/index_bg.wasm"))) },
    results,
  }, null, 2));
});

async function serve(t, handler) {
  const server = createServer((req, res) => handler(req, res).catch(error => {
    res.writeHead(500).end(String(error.stack));
  }));
  await new Promise((resolve, reject) => server.once("error", reject).listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise(resolve => { server.closeAllConnections(); server.close(resolve); }));
  return "http://127.0.0.1:" + server.address().port;
}

async function boot(t, { admission = true, budget = false, profileCap = allowance,
  deploymentCap = allowance, variants = {} } = {}) {
  const name = t.name;
  const dir = await mkdtemp(join(receipts, "state-" + name + "-"));
  const source = join(dir, "source");
  await mkdir(join(source, "_delta_log"), { recursive: true });
  await Promise.all([[log0, log], [part, data], [log1, v1], ["new-data.parquet", data]].map(([file, body]) =>
    writeFile(join(source, file), body)));
  const profile = JSON.stringify({
    port: 0, bearer_sha256: sha(bearer), source_directory: source, manifest_json: manifest,
    binding, deadline_at_ms: Date.now() + 60_000, max_scan_bytes: profileCap, max_arrow_ipc_bytes: 4096,
    hosted: { plan: "one_wasm_scan_one_native_count_reducer", planning_read_bytes: 16384,
      output_root: scope, control_bucket: "control" },
  });
  const profilePath = join(dir, "profile.json");
  await writeFile(profilePath, profile, { mode: 0o600 });
  const service = (target, entrypoint) => ({ name: target, entrypoint });
  const trace = [];
  const calls = [];
  const storeArrivals = [];
  const faults = {};
  const config = { modulesRoot: worker, compatibilityDate: "2026-11-01" };
  const dispatchServices = {
    COUNT_DISPATCH_AUTHORITY: service("authority", "CountControlDispatch"),
    STOP_STATUS: service("authority", "CountControlStop"), COUNT_LEAF: service("leaf", "CountLeaf"),
  };
  const dispatcher = (name, { bindings, omit, stop } = {}) => ({
    ...config, name,
    modules: ["src/count-dispatch.js", "src/lib.js"].map(path => module(join(worker, path))),
    bindings: { COUNT_DISPATCH_MODE: "authority-budget", OUTPUT_URI_PREFIX: scope,
      COUNT_OWNER_SHA256: sha(owner), COUNT_DISPATCH_HMAC_KEY: dispatchKey, ...bindings },
    serviceBindings: Object.fromEntries(Object.entries({ ...dispatchServices, ...(stop && { STOP_STATUS: stop }) })
      .filter(([key]) => key !== omit)),
  });
  const mf = new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false }, resourcePersistencePath: dir,
    workers: [{
      ...config, name: "bridge", modules: [module(join(worker, qualify, budget ? "budget-bridge.mjs" : "bridge.mjs"))],
      serviceBindings: { COORDINATOR: service("authority", "CountControlCoordinator"),
        STOP: service("authority", "CountControlStop"),
        ...(budget ? { DISPATCH: service("dispatch", "CountDispatch"), ...Object.fromEntries(
          Object.keys(variants).map(name => ["TEST_" + name, service(name, "CountDispatch")])) }
          : { LEAF: service("leaf", "CountLeaf") }) },
    }, {
      ...config, name: "authority", modules: controlModules,
      bindings: { COUNT_CONTROL_ENABLED: "1", COUNT_CONTROL_ADMISSION: admission ? "1" : "0",
        COUNT_CONTROL_SCOPE: scope, COUNT_CONTROL_EXECUTION_ID: execution, COUNT_CONTROL_OWNER: owner,
        ...(budget && { COUNT_CONTROL_BUDGET_DISPATCH: "1", COUNT_CONTROL_BUDGET_MAX_BYTES: String(deploymentCap) }) },
      durableObjects: { COUNT_CONTROL_AUTHORITY: { className: "CountControlAuthority", useSQLite: true } },
      r2Buckets: { CONTROL: "control" },
    }, {
      ...config, name: "operator", modules: [module(join(worker, controlHarness, "caller.mjs"))],
      serviceBindings: { OPERATOR: service("authority", "CountControlOperator") },
    }, {
      ...config, name: "leaf", modulesRoot: leafBuild, modules: leafModules,
      bindings: { LEAF_SHARED_SECRET: "fixture-only", TABLE_URI_PREFIX: table,
        OUTPUT_URI_PREFIX: scope, QUALIFICATION_READS: JSON.stringify(reads) },
      r2Buckets: { TABLES: "tables", CLAIMS: "claims" },
      serviceBindings: { STOP_STATUS: service("authority", "CountControlStop"),
        TRACE: async request => {
          const kind = new URL(request.url).pathname.slice(1);
          trace.push({ kind, ...await request.json() });
          if (kind === "invocation" && faults.stopAtClaim) await install();
          if (kind === "invocation" && faults.unknownAtClaim) await inspect("testFault", { kind: "head-fails", key: stopKey });
          if (kind === "table" && faults.stopAfterClaim && trace.filter(e => e.kind === "table").length === 2) {
            await install();
          }
          return new Response(null, { status: 204 });
        } },
    }, ...(budget ? [dispatcher("dispatch"), ...Object.entries(variants).map(([name, options]) => dispatcher(name, options))] : [])],
  }));
  t.after(() => mf.dispose());
  const tables = await mf.getR2Bucket("TABLES", "leaf");
  const claims = await mf.getR2Bucket("CLAIMS", "leaf");
  const control = await mf.getR2Bucket("CONTROL", "authority");
  await Promise.all([[log0, log], [part, data], [log1, v1], ["new-data.parquet", data], ["_fixture.json", manifest]]
    .map(([key, bytes]) => tables.put(tablePrefix + key, bytes)));
  const runtimes = await Promise.all(["bridge", "authority", "operator"].map(id => mf.getWorker(id)));
  const [bridge, authority, operator] = runtimes;
  const post = (target, body) => target.fetch("http://test.invalid/", { method: "POST", body: JSON.stringify(body) });
  const inspect = async (method, ...args) => (await post(authority, { method, args })).json();
  const install = async () => {
    const result = await (await post(operator, { target: "OPERATOR", method: "installStop", args: [{
      scope, epoch: 1, request_id: sha(name), stopped_by: "test operator", reason: name,
    }] })).json();
    assert.equal(result.ok, true, JSON.stringify(result));
    return result;
  };
  const stopStatus = async () => {
    const response = await bridge.fetch("http://test.invalid/stop");
    return [response.status, response.headers.get("x-axon-stop-root-v1")];
  };
  const taskHeaders = ["x-axon-count-signature-v1", "x-axon-count-profile-sha256", "x-axon-count-read-bytes",
    "x-axon-count-epoch", "x-axon-count-generation"];
  const sendDispatch = (body, headers, name = "dispatch") =>
    bridge.fetch("http://test.invalid/" + name, { method: "POST", body, headers });
  const relay = await serve(t, async (req, res) => {
    const path = req.url;
    const routes = budget ? ["admit", "bind", "dispatch"] : ["admit", "leaf"];
    if (!routes.some(route => path === "/v1/control-qualification/" + route)) {
      storeArrivals.push(path);
      res.writeHead(404).end();
      return;
    }
    const route = path.split("/").at(-1);
    const entry = { route };
    calls.push(entry);
    assert.equal(req.method, "POST");
    const chunks = [];
    let length = 0;
    for await (const chunk of req) {
      length += chunk.length;
      assert.ok(length <= 64 * 1024);
      chunks.push(chunk);
    }
    const body = Buffer.concat(chunks);
    entry.wire = body.toString();
    entry.body = JSON.parse(body);
    entry.sha256 = sha(body);
    if (route === "admit") {
      const { budget: proposed, ...identity } = entry.body;
      assert.deepEqual(identity, pin);
      assert.equal(proposed !== undefined, budget);
    }
    if (route === "leaf" || route === "dispatch") {
      entry.planningBytes = Number(req.headers["x-axon-qualification-planning-bytes"]);
      assert.ok(Number.isSafeInteger(entry.planningBytes) && entry.planningBytes >= log.length + data.length &&
        entry.planningBytes <= 16384);
    }
    if (route === "leaf" && faults.stopBeforeLeaf) await install();
    if (route === "leaf" && faults.unknownBeforeLeaf) {
      await inspect("testFault", { kind: "head-fails", key: stopKey });
    }
    let reply;
    if (route === "dispatch") {
      entry.headers = Object.fromEntries(taskHeaders.map(name => [name, req.headers[name]]));
      assert.ok(Object.values(entry.headers).every(value => typeof value === "string"));
      await faults.beforeDispatch?.(entry, sendDispatch);
      reply = await sendDispatch(body, entry.headers, faults.dispatchTarget);
    } else {
      reply = await bridge.fetch("http://test.invalid/" + route, { method: "POST", body });
    }
    entry.status = reply.status;
    entry.reply = await reply.json();
    if (route === "leaf" || route === "dispatch") {
      if (faults.dropDispatchReply) return res.destroy();
      return res.end(reply.status === 200 ? "observed" : reply.status === 503 && entry.reply.error === "stopped" ? "stopped" : "unknown");
    }
    if ((route === "admit" && faults.dropReply) || (route === "bind" && faults.dropBindReply)) return res.destroy();
    if (faults.timeoutReply) {
      await new Promise(resolve => res.once("close", resolve));
      return;
    }
    if (faults.malformedReply) return res.end('{"ok":true,"admitted":true,"disposition":"admitted","epoch":1,"generation":1,"extra":true}');
    res.end(JSON.stringify(entry.reply));
  });
  const spies = await startDispatchSpy(t, ["s3", "output", "table", "leaf", "native"]);
  const directControl = [];
  const controlEndpoint = await serve(t, async (req, res) => {
    directControl.push({ method: req.method, path: req.url });
    req.resume();
    res.writeHead(403, { "content-type": "application/xml" }).end("<Error><Code>AccessDenied</Code></Error>");
  });
  const selfCheck = await fetch(controlEndpoint + "/self-check");
  assert.equal(selfCheck.status, 403);
  await selfCheck.arrayBuffer();
  assert.deepEqual(directControl.splice(0), [{ method: "GET", path: "/self-check" }]);
  await spies.selfCheck();
  const children = [];
  const spawn = async (useStock = false) => {
    const target = useStock ? stock : bin;
    const audit = join(dir, `native-${children.length}.strace`);
    const configDir = join(worker, "../config");
    const env = {
      AXON_COUNT_QUALIFICATION_CONTROL_ENDPOINT: relay,
      AWS_ENDPOINT_URL_S3: spies.endpoints.s3, CONTROL_AWS_ENDPOINT: controlEndpoint,
      OUTPUT_AWS_ENDPOINT: spies.endpoints.output, TABLE_AWS_ENDPOINT: spies.endpoints.table,
      LEAF_ENDPOINTS: spies.endpoints.leaf, NATIVE_ENDPOINTS: spies.endpoints.native,
      ...(budget && { AXON_COUNT_QUALIFICATION_BUDGET_DISPATCH: "1",
        LEAF_SHARED_SECRET: "fixture-only", COUNT_DISPATCH_HMAC_KEY: dispatchKey }),
      ...(useStock && {
        AWS_ACCESS_KEY_ID: "stock-fixture-key", AWS_SECRET_ACCESS_KEY: "stock-fixture-secret",
        AWS_REGION: "us-east-1", AWS_ALLOW_HTTP: "true", AWS_CONDITIONAL_PUT: "etag",
        AWS_VIRTUAL_HOSTED_STYLE_REQUEST: "false", TABLES: "orders=" + table,
        OUTPUT_URI_PREFIX: scope, CONTROL_BUCKET: "control", LEAF_SHARED_SECRET: "fixture-only",
        COUNT_DISPATCH_HMAC_KEY: "d".repeat(64),
        PRICING_CONFIG: join(configDir, "pricing.json"), SPEND_GUARD_CONFIG: join(configDir, "spend-guard.local.json"),
      }),
    };
    const child = startBoundedChild(t, "/usr/bin/strace", ["-D", "-f", "-e", "trace=openat,openat2", "-o",
      audit, target, "--authorized-handoff", profilePath, sha(profile)], { env });
    children.push({ child, audit, credentialNames: Object.keys(env).filter(k => /ACCESS_KEY|SESSION_TOKEN/.test(k)).sort() });
    const addr = await child.announce(line => {
      assert.match(line, /^127\.0\.0\.1:[0-9]+$/);
      return line;
    }).catch(error => { throw new Error(child.stderrText(), { cause: error }); });
    return { child, query: async ({ cap = allowance, deadline = Date.now() + 8500, ask = binding } = {}) => {
      const reply = await fetch(`http://${addr}/private/v1/authorized-count`, {
        method: "POST", headers: { authorization: "Bearer " + bearer },
        body: JSON.stringify({ binding: ask, max_scan_bytes: cap, deadline_at_ms: deadline,
          sql: "SELECT COUNT(*) AS row_count FROM axon_table" }),
        signal: AbortSignal.timeout(12_000),
      });
      return [reply.status, (await reply.json()).error];
    } };
  };
  const snapshot = async () => ({ rows: await inspect("testRows"), operations: await inspect("testLog"),
    keys: (await control.list()).objects.map(o => o.key).sort(), trace: structuredClone(trace),
    claims: (await claims.list()).objects.map(o => o.key) });
  const record = async (details, { localTableOpens = false, stockControl = false } = {}) => {
    const audits = [];
    for (const { child, audit, credentialNames } of children) {
      assert.equal((await child.stop()).confirmed, true);
      const lines = (await readFile(audit, "utf8")).split("\n");
      assert.ok(lines.some(line => line.includes(profilePath)), "the native open audit must see the profile");
      const tableOpens = lines.filter(line => [log0, log0.split("/").at(-1), log1.split("/").at(-1), part, "new-data.parquet"]
        .some(path => line.includes('"' + path + '"')));
      audits.push({ credentialNames, tableOpens });
    }
    assert.equal(audits.some(a => a.tableOpens.length > 0), localTableOpens, JSON.stringify(audits));
    assert.ok(audits.every(a => a.credentialNames.length === (stockControl ? 2 : 0)));
    assert.deepEqual(storeArrivals, []);
    assert.equal(spies.total(), 0, JSON.stringify(spies.counts));
    assert.deepEqual(directControl, stockControl ? [{ method: "GET", path: "/control/" + stopKey }] : []);
    const state = await snapshot();
    results[name] = { ...details, calls, nativeAudits: audits, direct: { ...spies.counts, control: directControl }, storeArrivals, ...state };
  };
  return { spawn, faults, calls, trace, inspect, install, stopStatus, snapshot, record, control, claims, sendDispatch,
    profileSha: sha(profile), async bridgeLeaf() {
      return (await bridge.fetch("http://test.invalid/leaf", { method: "POST", body: "{}" })).status;
    },
    async replay() {
      const sent = calls.find(call => call.route === (budget ? "dispatch" : "leaf"));
      const body = sent.wire;
      assert.equal(sha(body), sent.sha256);
      const reply = budget ? await sendDispatch(body, sent.headers)
        : await bridge.fetch("http://test.invalid/leaf", { method: "POST", body });
      return [reply.status, (await reply.json()).error];
    } };
}

function grants(state, expected) {
  assert.deepEqual(state.rows.control_admission.map(row => row.granted), expected);
}

function puts(state, keys) {
  assert.deepEqual(state.operations.filter(op => op.op === "put").map(op => op.key), keys);
  assert.equal(state.operations.filter(op => op.op === "delete").length, 0);
}

function noLeaf(s) {
  assert.deepEqual(s.trace, []);
  assert.equal(s.calls.filter(call => ["leaf", "dispatch"].includes(call.route)).length, 0);
}

test("budget-one-byte-short", async t => {
  const s = await boot(t);
  const { query } = await s.spawn();
  const before = await s.snapshot();
  assert.deepEqual(await query({ cap: allowance - 1 }), [413, "read_limit_exceeded"]);
  assert.deepEqual(await s.snapshot(), before);
  assert.deepEqual(s.calls, []);
  await s.record({ status: 413, requested: allowance - 1 });
});

test("wrong-request-identity", async t => {
  const s = await boot(t);
  const { query } = await s.spawn();
  const before = await s.snapshot();
  assert.deepEqual(await query({ ask: { ...binding, execution_id: "b".repeat(64) } }), [403, "scope_mismatch"]);
  assert.deepEqual(await query({ ask: { ...binding, delta_version: 1 } }), [409, "snapshot_mismatch"]);
  assert.deepEqual(await s.snapshot(), before);
  assert.deepEqual(s.calls, []);
  await s.record({ status: [403, 409] });
});

async function realV0(t, budget, dropDispatchReply = false) {
  const s = await boot(t, { budget });
  const { query } = await s.spawn();
  const before = await s.snapshot();
  const unbound = await s.stopStatus();
  assert.deepEqual(unbound, [503, null]);
  const afterUnbound = await s.snapshot();
  assert.deepEqual(afterUnbound.rows, before.rows);
  assert.deepEqual(afterUnbound.keys, []);
  puts(afterUnbound, []);
  noLeaf(s);
  const deadline = Date.now() + 8500;
  s.faults.dropDispatchReply = dropDispatchReply;
  assert.deepEqual(await query({ deadline }), dropDispatchReply ? unknown : observed, JSON.stringify({ calls: s.calls, trace: s.trace }));
  assert.deepEqual(s.calls.map(call => call.route), budget ? ["admit", "bind", "dispatch"] : ["admit", "leaf"]);
  assert.deepEqual(s.calls[0].reply, fresh);
  const clear = await s.stopStatus();
  assert.deepEqual(clear, [204, scope]);
  const state = await s.snapshot();
  grants(state, [1]);
  puts(state, [slot, marker]);
  assert.deepEqual(state.keys, [slot, marker].sort());
  for (const effect of state.rows.control_effects) {
    const object = await s.control.get(effect.object_key);
    assert.deepEqual([await object.text(), object.version, object.etag, object.customMetadata.attempt],
      [effect.body, effect.version, effect.etag, effect.attempt_id]);
  }
  assert.deepEqual(state.claims, [claim]);
  assert.deepEqual(s.trace.slice(0, 4).map(event => event.kind), ["invocation", "claim", "table", "table"]);
  const [invocation, claimed, manifestRead, partRead] = s.trace;
  // An R2 binding exception is ambiguous to the stock writer. Every repeat is refused
  // in the adapter before reaching R2. Neither the claim nor the leaf dispatch repeats.
  const [proposed, ...refusals] = s.trace.slice(4, -1);
  assert.equal(proposed.kind, "refused-part");
  assert.equal(refusals.length, 3);
  for (const refusal of refusals) assert.deepEqual(refusal, proposed);
  const wasm = s.trace.at(-1);
  assert.equal(wasm.kind, "wasm");
  const dispatched = s.calls.at(-1);
  const task = dispatched.body;
  const allocation = dispatched.sha256 + ":16932";
  assert.deepEqual(invocation, { kind: "invocation", allocation, identity: task.identity, deadline });
  assert.equal(task.deadline_at_ms, deadline);
  assert.deepEqual(claimed, { kind: "claim", key: claim, body: allocation, created: true });
  assert.equal(await (await s.claims.get(claim)).text(), allocation);
  assert.deepEqual([manifestRead, partRead], reads.map(({ key, requested, bytes }) => ({
    kind: "table", key, range: { offset: 0, length: requested }, requested, returned: bytes, status: "complete",
  })));
  assert.equal(manifestRead.requested + partRead.requested, 16932);
  assert.deepEqual(JSON.parse(proposed.body.split("\n")[1]), { keys: [], states: [{ Count: 10 }] });
  assert.equal(wasm.status, 200);
  assert.ok(JSON.parse(wasm.metrics).wasm_memory_bytes > 0);
  assert.deepEqual(wasm.body.identity, task.identity);
  assert.match(wasm.body.outcome.Err.message, /qualification_output_refused/);

  if (budget) {
    const [row] = state.rows.control_dispatch;
    assert.deepEqual(JSON.parse(row.receipt), {
      scope, execution_id: execution, owner, owner_sha256: sha(owner), epoch: 1, generation: 1,
      profile_sha256: s.profileSha, deadline_at_ms: deadline, reserved_table_read_bytes: 33316,
      planning_read_bytes: 16384, leaf_read_bytes: 16932,
    });
    assert.deepEqual([JSON.parse(row.task), row.spent], [{
      sha256: dispatched.sha256, bytes: Buffer.byteLength(dispatched.wire), identity: task.identity,
    }, 1]);
    assert.equal(await s.bridgeLeaf(), 404);
    await s.inspect("testAbort");
  }
  assert.deepEqual(await query(), used);
  assert.deepEqual(s.calls.at(-1).reply, tracked(true));
  assert.equal(s.calls.filter(call => call.route === (budget ? "dispatch" : "leaf")).length, 1);
  const replayStart = s.trace.length;
  const replay = await s.replay();
  if (budget) {
    assert.deepEqual(replay, [403, "count_dispatch_refused"]);
    assert.deepEqual(s.trace.slice(replayStart), []);
  } else {
    assert.deepEqual(replay, [409, "count_read_already_claimed"]);
    assert.deepEqual(s.trace.slice(replayStart).map(event => event.kind), ["invocation", "claim", "wasm"]);
    assert.deepEqual(s.trace[replayStart + 1], { ...claimed, created: false });
  }
  assert.equal(await (await s.claims.get(claim)).text(), allocation);
  await s.record({ unbound, afterUnbound, clear, replay, deadline, countState: 10 }, { localTableOpens: true });
}

test("unbound-clear-and-real-v0-leaf", t => realV0(t, false));

async function untilPaused(s) {
  const deadline = Date.now() + 4000;
  while (!await s.inspect("testPaused")) {
    assert.ok(Date.now() < deadline, "authority did not reach the held effect");
    await delay(10);
  }
}

test("concurrent-native-and-restart", async t => {
  const s = await boot(t);
  const { query, child } = await s.spawn();
  await s.inspect("testArm", { op: "sent", key: slot });
  const pending = query();
  await untilPaused(s);
  try {
    assert.deepEqual(await query(), used);
    assert.deepEqual(s.calls.find(call => call.reply)?.reply, tracked(false));
    noLeaf(s);
  } finally {
    await s.inspect("testRelease");
  }
  assert.deepEqual(await pending, observed, JSON.stringify(s.trace));
  const before = await s.snapshot();
  await s.inspect("testAbort");
  assert.equal((await child.stop()).confirmed, true);
  const next = await s.spawn();
  assert.deepEqual(await next.query(), used);
  assert.deepEqual(s.calls.at(-1).reply, tracked(true));
  const state = await s.snapshot();
  grants(state, [1]);
  puts(before, [slot, marker]);
  puts(state, []);
  assert.deepEqual(state.keys, before.keys);
  assert.deepEqual(state.trace, before.trace);
  assert.deepEqual(state.claims, [claim]);
  assert.equal(s.calls.filter(call => call.route === "leaf").length, 1);
  await s.record({ beforeRestart: before }, { localTableOpens: true });
});

test("definite-admit-refusal", async t => {
  const s = await boot(t, { admission: false });
  const { query } = await s.spawn();
  const before = await s.snapshot();
  assert.deepEqual(await query(), [503, "scoped_admission_refused"]);
  assert.equal(s.calls.length, 1);
  assert.deepEqual(s.calls[0].reply, { ok: false, admitted: false, error: "admission_disabled" });
  assert.deepEqual(await s.snapshot(), before);
  noLeaf(s);
  await s.record({});
});

test("timeout-during-slot-write", async t => {
  const s = await boot(t);
  const { query } = await s.spawn();
  await s.inspect("testArm", { op: "landed", key: slot });
  const pending = query({ deadline: Date.now() + 2400 });
  await untilPaused(s);
  try {
    assert.deepEqual(await pending, unknown);
    assert.deepEqual(s.calls.map(call => call.route), ["admit"]);
    const inFlight = await s.snapshot();
    grants(inFlight, [0]);
    puts(inFlight, [slot]);
    assert.deepEqual(inFlight.keys, [slot]);
  } finally {
    await s.inspect("testRelease");
  }
  const ends = Date.now() + 4000;
  while (s.calls[0].reply === undefined) {
    assert.ok(Date.now() < ends, "late admission never completed");
    await delay(10);
  }
  assert.deepEqual(s.calls[0].reply, fresh);
  assert.deepEqual(await query(), used);
  assert.deepEqual(s.calls[1].reply, tracked(true));
  const state = await s.snapshot();
  grants(state, [1]);
  puts(state, [slot, marker]);
  noLeaf(s);
  await s.record({});
});

test("unknown-stop-at-admit", async t => {
  const s = await boot(t);
  const { query } = await s.spawn();
  await s.inspect("testFault", { kind: "head-fails", key: stopKey });
  assert.deepEqual(await query(), unknown);
  assert.equal(s.calls[0].reply.error, "stop_unknown");
  const state = await s.snapshot();
  puts(state, []);
  grants(state, []);
  assert.deepEqual(state.keys, []);
  noLeaf(s);
  await s.record({});
});

test("physical-stop-before-admit", async t => {
  const s = await boot(t);
  const { query } = await s.spawn();
  await s.control.put(stopKey, "fixture: even a malformed physical STOP is present");
  assert.deepEqual(await query(), stopped);
  assert.deepEqual(await s.stopStatus(), [423, scope]);
  const state = await s.snapshot();
  grants(state, []);
  puts(state, []);
  assert.deepEqual(state.keys, [stopKey]);
  noLeaf(s);
  await s.record({});
});

test("stop-during-admit", async t => {
  const s = await boot(t);
  const { query } = await s.spawn();
  await s.inspect("testArm", { op: "landed", key: slot });
  const pending = query();
  await untilPaused(s);
  try {
    await s.install();
  } finally {
    await s.inspect("testRelease");
  }
  assert.deepEqual(await pending, stopped);
  const state = await s.snapshot();
  grants(state, [0]);
  puts(state, [slot, stopKey]);
  assert.deepEqual(state.keys, [slot, stopKey].sort());
  noLeaf(s);
  await s.record({});
});

test("ambiguous-slot-write", async t => {
  const s = await boot(t);
  const { query } = await s.spawn();
  await s.inspect("testFault", { kind: "ack-lost", key: slot });
  assert.deepEqual(await query(), unknown);
  assert.equal(s.calls.length, 1);
  assert.equal(s.calls[0].reply.error, "held");
  const held = await s.snapshot();
  assert.equal(held.rows.control_effects.find(row => row.kind === "slot").state, "held");
  assert.deepEqual(await query(), used);
  assert.deepEqual(s.calls[1].reply, tracked(false));
  const state = await s.snapshot();
  grants(state, [0]);
  puts(state, [slot]);
  assert.deepEqual(state.keys, [slot]);
  noLeaf(s);
  await s.record({ held });
});

for (const [name, fault] of [
  ["lost-admit-reply", "dropReply"], ["malformed-admit-reply", "malformedReply"], ["timeout-admit-reply", "timeoutReply"],
]) {
  test(name, async t => {
    const s = await boot(t);
    const { query } = await s.spawn();
    s.faults[fault] = true;
    assert.deepEqual(await query({ deadline: Date.now() + 2400 }), unknown);
    assert.equal(s.calls.length, 1);
    assert.deepEqual(s.calls[0].reply, fresh);
    s.faults[fault] = false;
    assert.deepEqual(await query(), used);
    assert.deepEqual(s.calls[1].reply, tracked(true));
    const state = await s.snapshot();
    grants(state, [1]);
    puts(state, [slot, marker]);
    noLeaf(s);
    await s.record({});
  });
}

for (const [name, fault, error] of [
  ["stop-before-leaf-claim", "stopBeforeLeaf", "stopped"],
  ["unknown-stop-before-leaf-claim", "unknownBeforeLeaf", "stop_unknown"],
]) {
  test(name, async t => {
    const s = await boot(t);
    const { query } = await s.spawn();
    s.faults[fault] = true;
    assert.deepEqual(await query(), error === "stopped" ? stopped : unknown, JSON.stringify(s.trace));
    assert.deepEqual(s.calls[0].reply, fresh);
    assert.deepEqual(s.trace.map(event => event.kind), ["invocation", "wasm"]);
    assert.deepEqual(s.trace[1].body, { error });
    const state = await s.snapshot();
    grants(state, [1]);
    puts(state, error === "stopped" ? [slot, marker, stopKey] : [slot, marker]);
    assert.deepEqual(state.claims, []);
    await s.record({}, { localTableOpens: true });
  });
}

test("stop-after-claim-prevents-part-write", async t => {
  const s = await boot(t);
  const { query } = await s.spawn();
  s.faults.stopAfterClaim = true;
  assert.deepEqual(await query(), observed, JSON.stringify(s.trace));
  assert.deepEqual(s.trace.map(event => event.kind), ["invocation", "claim", "table", "table", "wasm"]);
  assert.equal(s.trace[1].created, true);
  assert.match(s.trace.at(-1).body.outcome.Err.message, /stopped: no new writes/);
  const state = await s.snapshot();
  grants(state, [1]);
  puts(state, [slot, marker, stopKey]);
  assert.deepEqual(state.claims, [claim]);
  await s.record({}, { localTableOpens: true });
});

test("default-feature-negative", async t => {
  const s = await boot(t);
  const { query } = await s.spawn(true);
  assert.deepEqual(await query({ cap: allowance - 1 }), [413, "read_limit_exceeded"]);
  assert.deepEqual(await query(), stopped);
  assert.deepEqual(s.calls, []);
  const state = await s.snapshot();
  puts(state, []);
  grants(state, []);
  noLeaf(s);
  await s.record({ status: [413, 503] }, { stockControl: true });
});

if (process.env.COUNT_CONTROL_BUDGET_GATE === "1") {
  for (const [name, options, cap, expected] of [
    ["budget-dispatch-request-cap-and-v1", {}, 33315, [413, "read_limit_exceeded"]],
    ["budget-dispatch-profile-cap", { profileCap: 33315 }, 33316, [413, "read_limit_exceeded"]],
    ["budget-dispatch-deployment-cap", { deploymentCap: 33315 }, 33316, [503, "scoped_admission_refused"]],
  ]) {
    test(name, async t => {
      const s = await boot(t, { budget: true, ...options });
      const { query } = await s.spawn();
      const before = await s.snapshot();
      if (cap === 33315) {
        assert.deepEqual(await query({ ask: { ...binding, delta_version: 1 } }), [409, "snapshot_mismatch"]);
      }
      assert.deepEqual(await query({ cap }), expected);
      assert.deepEqual(await s.snapshot(), before);
      assert.deepEqual(s.calls.map(call => call.route), options.deploymentCap ? ["admit"] : []);
      await s.record({ cap, status: expected });
    });
  }

  test("budget-dispatch-real-v0-and-restart", t => realV0(t, true));
  test("budget-dispatch-native-reply-lost-after-leaf", t => realV0(t, true, true));

  test("budget-dispatch-refuses-drift-and-missing-services", async t => {
    const otherOwner = sha("another owner");
    const s = await boot(t, { budget: true, variants: {
      scope: { bindings: { OUTPUT_URI_PREFIX: "r2://exchange/foreign/" } },
      owner: { bindings: { COUNT_OWNER_SHA256: otherOwner } },
      "missing-authority": { omit: "COUNT_DISPATCH_AUTHORITY" },
      "missing-stop": { omit: "STOP_STATUS" },
      "missing-leaf": { omit: "COUNT_LEAF" },
    } });
    const { query } = await s.spawn();
    const refusals = {};
    s.faults.beforeDispatch = async (entry, send) => {
      const resign = (body, headers = {}, ownerSha = sha(owner)) => {
        const signed = { ...entry.headers, ...headers };
        signed["x-axon-count-signature-v1"] = createHmac("sha256", Buffer.from(dispatchKey, "hex"))
          .update(["axon-count-dispatch-v1", ownerSha, signed["x-axon-count-profile-sha256"],
            signed["x-axon-count-read-bytes"], ""].join("\n")).update(body).digest("hex");
        return signed;
      };
      const probe = async (name, expected, body = entry.wire, headers = entry.headers, worker) => {
        const reply = await send(body, headers, worker);
        const result = [reply.status, (await reply.json()).error];
        assert.deepEqual(result, expected, name);
        refusals[name] = result;
      };
      const denied = [403, "count_dispatch_refused"];
      await probe("tampered", [401, "unauthorized"], entry.wire + " ");
      await probe("resigned-same-json", denied, entry.wire + " ", resign(entry.wire + " "));
      for (const [name, mutate] of [
        ["different-execution", task => { task.identity.execution_id = "b".repeat(64); }],
        ["different-plan", task => { task.identity.plan_digest = "e".repeat(64); }],
        ["different-stage", task => { task.identity.stage_id += "b"; }],
        ["different-task", task => { task.identity.task_id += "b"; }],
        ["different-fence", task => { task.identity.fence++; }],
        ["different-attempt", task => { task.identity.invocation_id = "f1-i2"; }],
        ["different-deadline", task => { task.deadline_at_ms++; }],
        ["v1", task => { task.task.ScanToObjects.scan.table.snapshot_version = 1; }],
      ]) {
        const task = structuredClone(entry.body);
        mutate(task);
        const body = JSON.stringify(task);
        await probe(name, denied, body, resign(body));
      }
      for (const [name, header, value] of [
        ["different-profile", "x-axon-count-profile-sha256", "e".repeat(64)],
        ["different-cap", "x-axon-count-read-bytes", "16933"],
        ["different-epoch", "x-axon-count-epoch", "2"],
        ["different-generation", "x-axon-count-generation", "2"],
      ]) {
        await probe(name, denied, entry.wire, resign(entry.wire, { [header]: value }));
      }
      await probe("different-scope", denied, entry.wire, entry.headers, "scope");
      await probe("different-owner", denied, entry.wire, resign(entry.wire, {}, otherOwner), "owner");
      for (const worker of ["authority", "stop", "leaf"]) {
        await probe("missing-" + worker, [503, "count_dispatch_not_configured"], entry.wire, entry.headers, "missing-" + worker);
      }
      assert.deepEqual(s.trace, []);
      assert.equal((await s.snapshot()).rows.control_dispatch[0].spent, 0);
    };
    assert.deepEqual(await query(), observed);
    assert.equal((await s.snapshot()).rows.control_dispatch[0].spent, 1);
    assert.equal(s.trace.filter(event => event.kind === "claim").length, 1);
    await s.record({ refusals }, { localTableOpens: true });
  });

  for (const [phase, fault] of [["admit", "dropReply"], ["bind", "dropBindReply"]]) {
    test("budget-dispatch-lost-" + phase, async t => {
      const s = await boot(t, { budget: true });
      const { query } = await s.spawn();
      s.faults[fault] = true;
      assert.deepEqual(await query(), unknown);
      assert.deepEqual(s.calls.map(call => call.route), phase === "admit" ? ["admit"] : ["admit", "bind"]);
      const [receipt] = (await s.snapshot()).rows.control_dispatch;
      assert.equal(receipt.spent, 0);
      assert.equal(receipt.task === null, phase === "admit");
      await s.inspect("testAbort");
      s.faults[fault] = false;
      assert.deepEqual(await query(), used);
      noLeaf(s);
      await s.record({ receipt }, { localTableOpens: phase === "bind" });
    });
  }

  test("budget-dispatch-lost-spend-ack", async t => {
    const s = await boot(t, { budget: true });
    const { query } = await s.spawn();
    await s.inspect("testArm", { op: "spent" });
    const pending = query();
    await untilPaused(s);
    try {
      assert.deepEqual(await pending, unknown);
      assert.equal(s.calls.at(-1).reply.error, "count_dispatch_unknown");
      assert.equal((await s.snapshot()).rows.control_dispatch[0].spent, 1);
    } finally {
      await s.inspect("testRelease");
    }
    await s.inspect("testAbort");
    assert.deepEqual(await s.replay(), [403, "count_dispatch_refused"]);
    assert.deepEqual(await query(), used);
    assert.deepEqual(s.trace, []);
    assert.deepEqual((await s.snapshot()).claims, []);
    await s.record({}, { localTableOpens: true });
  });

  test("budget-dispatch-deadline-holds-sent-slot", async t => {
    const s = await boot(t, { budget: true });
    const { query } = await s.spawn();
    await s.inspect("testArm", { op: "sent", key: slot });
    const deadline = Date.now() + 2400;
    const pending = query({ deadline });
    await untilPaused(s);
    let held;
    try {
      assert.deepEqual(await pending, unknown);
      const ends = Date.now() + 2000;
      do {
        held = await s.snapshot();
        assert.ok(Date.now() < ends, "the sent slot must be held after the original deadline");
        if (held.rows.control_effects[0].state === "held") break;
        await delay(10);
      } while (true);
      grants(held, [0]);
      puts(held, [slot]);
      assert.deepEqual(held.keys, []);
    } finally {
      await s.inspect("testRelease");
    }
    const ends = Date.now() + 2000;
    while (!await s.control.head(slot)) {
      assert.ok(Date.now() < ends, "the originally sent write must be able to land");
      await delay(10);
    }
    await s.inspect("status");
    assert.deepEqual(await query(), used);
    const after = await s.snapshot();
    grants(after, [0]);
    puts(after, [slot]);
    assert.deepEqual(after.keys, [slot]);
    assert.equal(after.rows.control_effects[0].resolution, "readback");
    assert.deepEqual(after.rows.control_dispatch, held.rows.control_dispatch);
    noLeaf(s);
    await s.record({ deadline, held });
  });

  for (const [name, fault, expected, spent, leaf] of [
    ["durable-stop", s => s.install(), stopped, 0, false],
    ["unknown-stop", s => s.inspect("testFault", { kind: "head-fails", key: stopKey }), unknown, 1, false],
    ["stop-at-leaf", s => { s.faults.stopAtClaim = true; }, stopped, 1, true],
    ["unknown-at-leaf", s => { s.faults.unknownAtClaim = true; }, unknown, 1, true],
    ["foreign-stop-clear", s => { s.faults.dispatchTarget = "foreign-stop"; }, unknown, 1, false],
  ]) {
    test("budget-dispatch-" + name, async t => {
      const s = await boot(t, { budget: true, variants: name === "foreign-stop-clear" ? {
        "foreign-stop": { stop: () => new Response(null, {
          status: 204, headers: { "x-axon-stop-root-v1": "r2://exchange/foreign/" },
        }) },
      } : {} });
      const { query } = await s.spawn();
      s.faults.beforeDispatch = () => fault(s);
      assert.deepEqual(await query(), expected);
      if (name === "foreign-stop-clear") {
        assert.deepEqual([s.calls.at(-1).status, s.calls.at(-1).reply.error], [503, "stop_unknown"]);
      }
      const state = await s.snapshot();
      assert.equal(state.rows.control_dispatch[0].spent, spent);
      assert.deepEqual(state.claims, []);
      assert.deepEqual(s.trace.map(event => event.kind), leaf ? ["invocation", "wasm"] : []);
      await s.record({}, { localTableOpens: true });
    });
  }

  for (const [part, key, keys] of [["slot", slot, [slot]], ["marker", marker, [slot, marker]]]) {
    test("budget-dispatch-held-" + part, async t => {
      const s = await boot(t, { budget: true });
      const { query } = await s.spawn();
      await s.inspect("testFault", { kind: "ack-lost", key });
      assert.deepEqual(await query(), unknown);
      const held = await s.snapshot();
      grants(held, [0]);
      puts(held, keys);
      assert.equal(held.rows.control_effects.find(row => row.kind === part).state, "held");
      await s.inspect("testAbort");
      await s.inspect("status");
      assert.deepEqual(await query(), used);
      const after = await s.snapshot();
      grants(after, [0]);
      assert.equal(after.rows.control_effects.find(row => row.kind === part).resolution, "readback");
      assert.deepEqual(after.rows.control_dispatch, held.rows.control_dispatch);
      assert.equal(after.rows.control_dispatch[0].task, null);
      noLeaf(s);
      await s.record({ held });
    });
  }
}
