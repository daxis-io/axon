import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { createServer } from "node:http";
import { setTimeout as delay } from "node:timers/promises";
import { mkdir, mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { checkStopAckDrift } from "../qualification/count-admission-authority/fixtures/stop-ack-drift.mjs";
import { JoinedTables } from "../qualification/count-admission-authority/joined-tables.mjs";
import { countWriterOwner } from "../tools/count-writer-owner.mjs";
import { runJoinedStopRelease } from "../tools/count-stop-release-case.mjs";
import { runJoinedWriter } from "../tools/count-writer-case.mjs";
import { startBoundedChild } from "../tools/bounded-child.mjs";
import { startDispatchSpy, waitUntil } from "../tools/dispatch-spy.mjs";

const bin = process.env.AXON_COUNT_ADMISSION_RECEIVER_BIN;
const defaultBin = process.env.AXON_COUNT_ADMISSION_DEFAULT_BIN;
const provenancePath = process.env.AXON_COUNT_ADMISSION_PROVENANCE;
const fixtureCommit = "38d1bc61fe2d29157341c344cb7467f9ac074e1c";
const legacyCaptureCommit = "7cd3fa2fb3d66e7354e7a11a891f94b26c49ff4b";
const legacyExecutionCommit = "a164c4acab1e35d1a9cbe3cc424c89c07416cfcc";
const receiptPath = process.env.AXON_COUNT_ADMISSION_RECEIPT;
const sha = bytes => createHash("sha256").update(bytes).digest("hex");
const worker = fileURLToPath(new URL("..", import.meta.url));
const qual = "qualification/count-admission-authority";
const pin = `${qual}/fixtures/count-scoped-preflight-38d1bc61.js`;
const pinDigest = "81cbbc76d7f1942f8345db357fbcab77a1513db3293e7b2bf3efed05f78cb962";
const root = "receiver-qualification/";
const execution = "a".repeat(64); // The native synthetic path requires a digest, as in #290.
const ownerName = "local count owner";
const owner = sha(ownerName);
const markerOwnerPin = sha("axon local COUNT marker owner v1");
const key = `_ops/count-admission-v1/${owner}/${execution}`;
const physical = root + key;
const stopKey = root + "_ops/stop.json";
const outputRoot = `r2://exchange/${root}`;
const controlBucket = "control";
const preflightOps = ["binding", "binding", "head", "get"];
const createOps = [...preflightOps, "binding", "get", "create"];
const bearer = "c".repeat(64);
const cap = 33316;
const leafBuild = process.env.AXON_COUNT_JOINED_LEAF_BUILD;
const taskSecret = "local-task-secret";
const reducerBin = process.env.AXON_COUNT_JOINED_REDUCER_BIN;
const writerProof = process.env.AXON_COUNT_JOINED_WRITER_PROOF === "1";
const successorProof = process.env.AXON_COUNT_FULL_SUCCESSOR_PROOF === "1";
const releaseProof = process.env.AXON_COUNT_JOINED_STOP_RELEASE_PROOF === "1";
const exchangeReceipts = process.env.AXON_COUNT_EXCHANGE_RECEIPTS;

async function server(t, handle) {
  const listener = createServer((req, res) => {
    handle(req, res).catch(error => {
      res.writeHead(500);
      res.end(error.message);
    });
  });
  await new Promise((ok, fail) => listener.once("error", fail).listen(0, "127.0.0.1", ok));
  t.after(() => new Promise(ok => {
    listener.closeAllConnections();
    listener.close(ok);
  }));
  return `http://127.0.0.1:${listener.address().port}`;
}

async function bodyOf(req, cap = 8192) {
  let body = "";
  req.setEncoding("utf8");
  for await (const chunk of req) {
    body += chunk;
    assert.ok(body.length <= cap);
  }
  return body;
}

async function directS3(t) {
  const calls = [];
  const endpoint = await server(t, async (req, res) => {
    const call = { method: req.method, target: req.url, condition: req.headers["if-none-match"] ?? null };
    calls.push(call);
    call.body = await bodyOf(req);
    if (req.method === "GET" && req.url === `/control/${stopKey}`) {
      res.writeHead(404, { "content-type": "application/xml" });
      res.end("<Error><Code>NoSuchKey</Code><Message>absent</Message></Error>");
    } else if (req.method === "PUT" && req.url === `/control/${physical}` && call.condition === "*") {
      res.writeHead(200, { etag: '"0123456789abcdef0123456789abcdef"' });
      res.end();
    } else {
      res.writeHead(400);
      res.end();
    }
  });
  return { endpoint, calls };
}

// Mutate only the named request or binding response between the real binary and Workerd.
async function scopeRelay(t, target) {
  const replies = [];
  const relay = { replies, mutation: null };
  relay.endpoint = (await server(t, async (req, res) => {
    const body = JSON.parse(await bodyOf(req));
    const headers = Object.fromEntries(["root", "execution", "owner"].map(name =>
      [`x-axon-count-${name}`, req.headers[`x-axon-count-${name}`]]));
    headers["content-type"] = req.headers["content-type"];
    const { request, bound } = relay.mutation;
    if (body.op === "create") request?.(body.args, headers);
    const upstream = await fetch(target, {
      method: "POST", headers, body: JSON.stringify(body), signal: AbortSignal.timeout(2500),
    });
    let reply = await upstream.json();
    if (body.op === "binding" && bound) reply = { ...reply, ...bound };
    replies.push({ op: body.op, http: upstream.status, reply });
    res.writeHead(upstream.status, { "content-type": "application/json" });
    res.end(JSON.stringify(reply));
  })) + "/v1/count-store";
  return relay;
}

// Relay only inside the qualification harness. The grant nonce stays in test memory.
async function executionRelay(t, base, id, mode, held, barrier, forward = fetch) {
  const stage = `x/${id}/_control/${id}/partial/_stage.json`;
  assert.equal(base.protocol, "http:");
  assert.equal(base.hostname, "127.0.0.1");
  const relay = { nonce: null, stageSeen: false, calls: [], leafRequest: null };
  relay.endpoint = (await server(t, async (req, res) => {
    const path = new URL(req.url, base).pathname;
    assert.ok(["/v1/count-store", "/probe-leaf/v3/count", "/probe-native/v3/tasks"].includes(path));
    const body = await bodyOf(req);
    const wire = path === "/v1/count-store" ? JSON.parse(body) : null;
    if (wire?.op === "capture_begin") relay.nonce = wire.args.nonce;
    const stageCreate = wire?.op === "create" && wire.args.key === stage;
    if (mode === "capture-execution-transport" && relay.stageSeen && wire?.op === "get" &&
        req.headers["x-axon-count-execution-nonce"]) {
      res.writeHead(503).end();
      return;
    }
    if (stageCreate && mode === "capture-execution-wrong-key") wire.args.key += ".foreign";
    const headers = Object.fromEntries(Object.entries(req.headers)
      .filter(([key]) => key === "content-type" || key === "x-leaf-shared-secret" || key.startsWith("x-axon-count-")));
    if (path === "/probe-leaf/v3/count") relay.leafRequest = { path, body, headers };
    if (path === "/probe-native/v3/tasks") await relay.beforeNative?.(body, headers);
    const upstream = await forward(new URL(path, base), {
      method: "POST", headers, body: wire ? JSON.stringify(wire) : body, redirect: "error",
      signal: AbortSignal.timeout(5000),
    });
    let reply = await upstream.text();
    delete headers["x-axon-count-writer-token"];
    if (mode.startsWith("capture-joined-")) relay.calls.push({ path, body, headers, status: upstream.status, reply });
    if (stageCreate) {
      relay.stageSeen = true;
      if (mode === "capture-execution-malformed") reply = "{";
      if (mode === "capture-execution-wrong-reason") reply = JSON.stringify({
        status: "rejected", reason: "unrelated durable_authority_required",
      });
      if (mode === "capture-execution-unexpected-success") reply = JSON.stringify({
        status: "created", etag: "f".repeat(32), size: wire.args.body_hex.length / 2,
      });
      if (mode === "capture-execution-dispatch" || mode === "capture-execution-output") {
        held.push("/stage-reply");
        await barrier.promise;
      }
    }
    const metrics = upstream.headers.get("x-axon-export-metrics");
    res.writeHead(upstream.status, { "content-type": "application/json",
      ...(metrics && { "x-axon-export-metrics": metrics }) }).end(reply);
  })) + "/v1/count-store";
  return relay;
}

const refused = [503, "scoped_admission_refused"];
const mismatch = [403, "scope_mismatch"];
const refusals = [
  ["wrong-key", { request: args => { args.key += "-other"; } }, "bad_create", preflightOps, refused],
  ...Object.entries({ root: "other/", execution: "b".repeat(64), owner: "b".repeat(64) }).map(([name, value]) =>
    [`wrong-${name}`, { request: (_, headers) => { headers[`x-axon-count-${name}`] = value; } },
      "scope_mismatch", [...preflightOps, "binding"], mismatch]),
  ["executor-binding", { bound: { role: "executor" } }, null, ["binding"], mismatch],
  ["mismatched-binding", { bound: { root: "other/" } }, null, ["binding"], mismatch],
  ["malformed-receipt", { request: args => { args.body_hex = "7b"; } }, "bad_receipt", preflightOps, refused],
  ["oversized-body", { request: args => { args.body_hex = "61".repeat(1200); } }, "body_too_large", preflightOps, refused],
];

test("the joined table facade exposes one exact bounded GET per pinned object", async () => {
  const fixture = [{ key: "pinned/_fixture.json", requested: 8, bytes: 3 },
    { key: "pinned/file.parquet", requested: 4, bytes: 4 }];
  const calls = [];
  const trace = [];
  const bucket = { async get(key, options) {
    calls.push({ key, options });
    const bytes = fixture.find(read => read.key === key).bytes;
    return { size: bytes, body: new Response(new Uint8Array(bytes)).body };
  } };
  const record = event => trace.push(event);
  assert.throws(() => new JoinedTables(bucket, fixture, 11, record), /count_table_allowance/);
  const tables = new JoinedTables(bucket, fixture, 12, record);
  for (const method of ["put", "delete", "createMultipartUpload", "resumeMultipartUpload", "list", "head"]) {
    assert.equal(tables[method], undefined);
  }
  assert.deepEqual(Object.getOwnPropertyNames(Object.getPrototypeOf(tables)), ["constructor", "get"]);
  const opts = length => ({ range: { offset: 0, length } });
  await assert.rejects(tables.get("foreign/_fixture.json", opts(8)), /count_table_read_scope/);
  await assert.rejects(tables.get(fixture[0].key, opts(9)), /count_table_read_scope/);
  await assert.rejects(tables.get(fixture[0].key, { range: { ...opts(8).range, suffix: 1 } }), /count_table_read_scope/);
  assert.deepEqual(calls, []);
  for (const { key, requested, bytes } of fixture) {
    const object = await tables.get(key, { onlyIf: undefined, range: { ...opts(requested).range, suffix: undefined } });
    assert.equal(object.arrayBuffer, undefined);
    assert.equal(object.bodyUsed, false);
    assert.equal((await new Response(object.body).arrayBuffer()).byteLength, bytes);
    assert.equal(object.bodyUsed, true);
    await assert.rejects(tables.get(key, opts(requested)), /count_table_read_scope/);
  }
  assert.deepEqual(calls, fixture.map(({ key, requested }) => ({ key, options: opts(requested) })));
  assert.deepEqual(trace, fixture.map(({ key, requested, bytes }) =>
    ({ key, range: opts(requested).range, requested, returned: bytes, status: "complete" })));
});

test("the joined table facade rejects an overlong or truncated underlying body", async () => {
  const fixture = [{ key: "pinned/file.parquet", requested: 4, bytes: 4 }];
  for (const bytes of [3, 5]) {
    const trace = [];
    const bucket = { get: async () => ({ size: 4, body: new Response(new Uint8Array(bytes)).body }) };
    const tables = new JoinedTables(bucket, fixture, 4, event => trace.push(event));
    const range = { offset: 0, length: 4 };
    const { body } = await tables.get(fixture[0].key, { range });
    await assert.rejects(new Response(body).arrayBuffer(), /count_table_body_size/);
    assert.deepEqual(trace, [{ key: fixture[0].key, range, requested: 4, returned: bytes, status: "failed" }]);
  }
});

test("the preflight bridge is the exact reviewed #290 file", async () => {
  assert.equal(sha(await readFile(join(worker, pin))), pinDigest);
});

test("native authorized COUNT uses one scoped reservation and an opt-in capture grant", {
  skip: !bin && "set AXON_COUNT_ADMISSION_RECEIVER_BIN to the qualification-feature build",
  timeout: 165_000,
}, async t => {
  const require = createRequire(process.env.AXON_COUNT_RUNTIME_PACKAGE ??
    new URL("../../../scan-leaf-worker/package.json", import.meta.url));
  const { Miniflare, convertV4MiniflareOptions } = require("miniflare");
  const files = [
    `${qual}/receiver.mjs`, `${qual}/marker-lifecycle.mjs`, `${qual}/execution-probe.mjs`, `${qual}/harness.mjs`, `${qual}/gate.js`, pin,
    ...["count-store.js", "lib.js", "count-store-entry.js"].map(name => `${qual}/fixtures/count-store-239e5833/${name}`),
    `${qual}/joined-writer.mjs`, `${qual}/joined-dispatch.mjs`, `${qual}/joined-exchange.mjs`, `${qual}/joined-stop.mjs`, "src/count-lifecycle.js", "src/count-dispatch.js", "src/lib.js",
  ];
  const modules = await Promise.all(files.map(async rel => ({
    type: "ESModule", path: join(worker, rel), contents: await readFile(join(worker, rel)),
  })));
  const stopObserverPath = join(worker, qual, "fixtures/joined-stop-observer.mjs");
  const stopObserverModule = { type: "ESModule", path: stopObserverPath, contents: await readFile(stopObserverPath) };
  const runtimeSources = {
    ...Object.fromEntries(files.map((file, i) => [file, sha(modules[i].contents)])),
    [`${qual}/fixtures/joined-stop-observer.mjs`]: sha(stopObserverModule.contents),
    ...Object.fromEntries(await Promise.all([
      "test/count-receiver-admission.test.mjs", "tools/count-stop-release-case.mjs",
      "tools/count-writer-case.mjs", "tools/count-writer-owner.mjs", "tools/dispatch-spy.mjs",
      "tools/bounded-child.mjs", "src/count-receiver-readiness.js",
      ...(successorProof ? ["tools/count-fixture-reads.py", "tools/verify-count-stop-release-native.mjs",
        `${qual}/verify-exchange.py`] : []),
    ].map(async file => [file, sha(await readFile(join(worker, file)))]))),
  };
  const priorModules = (commit, names) => modules.map((module, index) => {
    const rel = files[index];
    return names.some(name => rel === `${qual}/${name}`) ? { ...module,
      contents: execFileSync("git", ["show", `${commit}:dist-exec/crates/front-door/worker/${rel}`],
        { cwd: worker }),
    } : module;
  });
  const legacyCaptureModules = priorModules(legacyCaptureCommit, ["receiver.mjs", "marker-lifecycle.mjs"]);
  const legacyExecutionModules = priorModules(legacyExecutionCommit,
    ["receiver.mjs", "marker-lifecycle.mjs", "execution-probe.mjs"]);
  const fixture = new URL("../../../scan-leaf/tests/data/table-without-dv-small/", import.meta.url);
  const parquet = "part-00000-517f5d32-9c95-48e8-82b4-0229cc194867-c000.snappy.parquet";
  const log0 = "_delta_log/00000000000000000000.json";
  const log1 = "_delta_log/00000000000000000001.json";
  const paths = [log0, parquet];
  const sourceBytes = await Promise.all(paths.map(path => readFile(new URL(path, fixture))));
  const manifest = paths.map((path, i) => ({ byte_size: sourceBytes[i].length, path, sha256: sha(sourceBytes[i]) }));
  assert.equal(2 * 16384 + manifest[1].byte_size, cap);
  const manifestJson = JSON.stringify(manifest);
  const manifestSha = sha(manifestJson);
  const binding = {
    execution_id: execution, enforcement_owner: ownerName, scope_id: "local-scope", policy_decision_id: "local-policy",
    resource: { connection_id: "local", provider_namespace: "tables", provider_object_id: "fixture" },
    table_uri: `r2://tables/synthetic-orders-v1/${manifestSha}/${"b".repeat(64)}/`,
    delta_version: 0,
    active_snapshot_sha256: sha(JSON.stringify([0, [[parquet, manifest[1].byte_size, manifest[1].sha256]]])),
    manifest_sha256: manifestSha,
  };

  // Same v0 and subsequent append as retained #233, including its synthetic table URI.
  const v1 = sourceBytes[0].toString().split("\n").find(line => line.startsWith('{"add":'))
    .replace(parquet, "new-data.parquet") + "\n";
  assert.equal(sha(v1), "78ce06f1405434cd892950baefa6c913123a8600863d94c5b7f8671c2dcd6ee0");
  const tableSnapshot = sha(JSON.stringify(["wasm", manifestSha]));
  const joinedBinding = { ...binding, table_uri: binding.table_uri.replace("b".repeat(64), tableSnapshot) };
  assert.equal(manifestSha, "1cb406ecc6ad702d4e95bcdc713c4b863dd3368ff54875caed45e7c699f2d646");
  assert.equal(binding.active_snapshot_sha256, "0d9b996c9a076fa6d55689b5af3af8e417c2cc67737952a11d51ae251a22cd07");
  assert.equal(tableSnapshot, "29406ba2c4869eec33743854de2a664991d7f5f38ba1c664d091c95454f1a643");

  const provenance = provenancePath ? JSON.parse(await readFile(provenancePath, "utf8")) : null;
  const sourceInputs = Object.fromEntries(files.map((file, i) => [file, sha(modules[i].contents)]));
  assert.equal(sourceInputs[pin], pinDigest);
  const executableSha256 = sha(await readFile(bin));
  const defaultExecutableSha256 = defaultBin ? sha(await readFile(defaultBin)) : null;
  assert.notEqual(markerOwnerPin, owner);
  if (provenance) {
    assert.equal(provenance.markerOwner, markerOwnerPin);
    assert.equal(provenance.restoredClientSha256, provenance.checkoutClientSha256);
    assert.equal(provenance.fixtureCommit, fixtureCommit);
    assert.equal(provenance.fixtureSha256, sourceInputs[pin]);
    assert.equal(provenance.scopedSha256, executableSha256);
    assert.equal(provenance.defaultSha256, defaultExecutableSha256);
    assert.notEqual(executableSha256, defaultExecutableSha256);
  }

  const leafModules = leafBuild && [
    { type: "ESModule", path: join(leafBuild, "joined-leaf.mjs"), contents: await readFile(join(worker, qual, "joined-leaf.mjs")) },
    { type: "ESModule", path: join(leafBuild, "joined-tables.mjs"), contents: await readFile(join(worker, qual, "joined-tables.mjs")) },
    { type: "ESModule", path: join(leafBuild, "private-count.js"), contents: await readFile(new URL("../../../scan-leaf-worker/private-count.js", import.meta.url)) },
    { type: "ESModule", path: join(leafBuild, "build/index.js") },
    { type: "CompiledWasm", path: join(leafBuild, "build/index_bg.wasm") },
  ];
  const leafInputs = leafModules && Object.fromEntries(await Promise.all(leafModules.map(async module =>
    [module.path.slice(leafBuild.length + 1), sha(module.contents ?? await readFile(module.path))])));
  const results = {};
  const modes = ["normal", "collision", "store-stop", "lifecycle-stop", "lost-ack", "refusals", "preflight-timeout", "create-timeout", "marker-release", "marker-stop-restart", "marker-collision",
    "capture-release", "capture-tampered", "capture-stop-restart", "capture-finish-stop-restart", "capture-begin-refused",
    "capture-finish-ack-lost", "capture-finish-unresolved", "capture-deadline-close", "capture-marker-replaced", "capture-plan-cap",
    "capture-plan-rejected", "capture-unpinned", "capture-execution-refusal",
    "capture-execution-stop", "capture-execution-ack-lost", "capture-execution-wrong-key",
    "capture-execution-wrong-reason", "capture-execution-malformed", "capture-execution-transport",
    "capture-execution-unexpected-success", "capture-execution-dispatch", "capture-execution-output",
    "capture-legacy-pending", "capture-legacy-stop", "capture-execution-legacy", "capture-execution-legacy-empty"];
  if (defaultBin) modes.push("default");
  if (leafBuild) modes.push("capture-joined-leaf", "capture-joined-stage-stop", "capture-joined-attempt-lost");
  if (reducerBin) {
    assert.ok(leafBuild && exchangeReceipts);
    modes.splice(0, modes.length, "capture-joined-leaf", "capture-joined-exchange", "capture-joined-exchange-stop",
      "capture-joined-exchange-stop-before-native", "capture-joined-exchange-native-store-stop",
      "capture-joined-exchange-native-lifecycle-stop", "capture-joined-exchange-native-settlement",
      "capture-joined-exchange-native-settlement-invalid", "capture-joined-exchange-native-settlement-interrupted",
      "capture-joined-exchange-native-settlement-no-bucket-ack");
    await t.test("native route requires literal true from the authority RPC", async st => {
      const entry = {
        type: "ESModule", path: join(worker, qual, "native-denial-test.mjs"), contents: `
          import { DurableObject } from "cloudflare:workers";
          export { default } from "./receiver.mjs";
          export class DenialFixture extends DurableObject {
            joinedNative(op, body) {
              if (op !== "authorize") throw new Error("unexpected authorization operation");
              return JSON.parse(new TextDecoder().decode(body));
            }
          }
        `,
      };
      let upstreamCalls = 0;
      const mf = new Miniflare(convertV4MiniflareOptions({
        host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false },
        modules: [entry, ...modules], modulesRoot: worker, compatibilityDate: "2026-11-01",
        bindings: { COUNT_EXECUTION_PROBE: "1", COUNT_JOINED_DISPATCH: "1", COUNT_JOINED_EXCHANGE: "1",
          COUNT_LIFECYCLE_SCOPE: "denial-fixture", LEAF_SHARED_SECRET: taskSecret },
        durableObjects: { COUNT_LIFECYCLE: { className: "DenialFixture", useSQLite: true } },
        serviceBindings: { COUNT_NATIVE: async request => {
          upstreamCalls++;
          assert.equal(await request.text(), "true");
          return new Response(null, { status: 204 });
        } },
      }));
      st.after(() => mf.dispose());
      const request = body => mf.dispatchFetch(new URL("/probe-native/v3/tasks", base), {
        method: "POST", headers: { "x-leaf-shared-secret": taskSecret }, body: JSON.stringify(body),
      });
      const base = await mf.ready;
      for (const denial of [false, null, { status: "rejected", reason: "native_grant" },
        { status: "unknown", attempted: true }, { allowed: true }, "true", 1]) {
        const response = await request(denial);
        assert.deepEqual([response.status, await response.json()], [403, { error: "native_grant" }]);
        assert.equal(upstreamCalls, 0);
      }
      assert.equal((await request(true)).status, 204);
      assert.equal(upstreamCalls, 1);
    });
  }
  if (successorProof) assert.ok(releaseProof);
  if (releaseProof) assert.ok(writerProof);
  if (writerProof) {
    assert.ok(reducerBin && leafBuild && exchangeReceipts && receiptPath);
    modes.splice(0, modes.length, "capture-joined-exchange-native-settlement-same-writer",
      "capture-joined-exchange-native-settlement-writer-stopped");
    if (releaseProof) modes.push(...["resume", "delete-lost", "slot-lost", "marker-replaced",
      "slot-replaced", "resume-stopped", "successor-stopped", "evidence-drift",
      ...(successorProof ? ["full-successor"] : [])]
      .map(name => `capture-joined-exchange-native-settlement-release-${name}`));
  }
  for (const mode of modes) {
    await t.test(mode, async st => {
      const dir = await mkdtemp(join(tmpdir(), "axon-receiver-admission-"));
      const profileDir = join(dir, "profile.json");
      const held = [];
      const barrier = Promise.withResolvers();
      const release = () => barrier.resolve();
      st.after(release);
      const captureMode = mode.startsWith("capture-");
      const joined = mode.startsWith("capture-joined-");
      const exchange = mode.startsWith("capture-joined-exchange");
      const settleNative = mode.startsWith("capture-joined-exchange-native-settlement");
      const writerOwner = writerProof ? countWriterOwner() : null;
      const releaseCase = releaseProof && mode.includes("-release-");
      const successorOwner = releaseCase ? countWriterOwner() : null;
      const fullSuccessor = successorProof && mode.endsWith("-release-full-successor");
      const successorMarkerOwner = fullSuccessor ? sha("axon local COUNT successor marker owner") : markerOwnerPin;
      const successorBearer = fullSuccessor ? sha("local successor authorized COUNT bearer") : bearer;
      const resumeAuthorizations = new Map();
      let releaseFault;
      let driftExitBoot;
      let bindWriterService = Boolean(writerOwner);
      const invalidSettlement = mode.endsWith("-settlement-invalid");
      const interruptedSettlement = mode.endsWith("-settlement-interrupted");
      const lostBucketAck = mode.endsWith("-settlement-no-bucket-ack");
      const stopTrace = [];
      const slotAck = Promise.withResolvers();
      st.after(slotAck.resolve);
      const exchangeStop = mode === "capture-joined-exchange-stop";
      const stopBeforeNative = mode === "capture-joined-exchange-stop-before-native";
      const storeStopAtNative = mode === "capture-joined-exchange-native-store-stop";
      const lifecycleStopAtNative = mode === "capture-joined-exchange-native-lifecycle-stop";
      const stopAtNative = storeStopAtNative || lifecycleStopAtNative;
      const nativeFixtureStop = JSON.stringify({ version: 1, stopped_by: "count-qualification",
        reason: "hold before native STOP read", at_ms: 1 });
      const nativeCalls = [];
      const nativeStoreCalls = [];
      let predecessorStoreCreate;
      const reducerCaller = sha(`local reducer caller ${mode}`);
      const nativeAddresses = {};
      let reducer;
      const events = [];
      const executionProbe = mode.startsWith("capture-execution-") || joined;
      const legacyCapture = mode.startsWith("capture-legacy-");
      const legacyExecution = mode.startsWith("capture-execution-legacy");
      const legacyEmpty = mode === "capture-execution-legacy-empty";
      const holdLegacyGrant = legacyCapture || legacyEmpty;
      const legacyModules = legacyCapture ? legacyCaptureModules : legacyExecution ? legacyExecutionModules : modules;
      const executionNegative = executionProbe && !legacyExecution &&
        !["capture-execution-refusal", "capture-execution-stop", "capture-execution-ack-lost"].includes(mode);
      const markerMode = captureMode || mode.startsWith("marker-");
      const planRejected = mode === "capture-plan-rejected";
      const caseLog = planRejected
        ? Buffer.from(sourceBytes[0].toString().replaceAll("value", "other"))
        : sourceBytes[0];
      const caseManifest = planRejected
        ? JSON.stringify([{ byte_size: caseLog.length, path: log0, sha256: sha(caseLog) }, manifest[1]])
        : manifestJson;
      const caseManifestSha = sha(caseManifest);
      const requestBinding = captureMode ? { ...joinedBinding, manifest_sha256: caseManifestSha,
        table_uri: joinedBinding.table_uri.replace(manifestSha, caseManifestSha) } : binding;
      const planningCap = mode === "capture-plan-cap" ? 5000 : 16384;
      const caseCap = planningCap + 16932;
      const markerOwner = markerMode ? markerOwnerPin : "";
      const scope = markerMode ? `${controlBucket}|${outputRoot}|${execution}|${markerOwner}` : "qualification/receiver-admission";
      const profile = {
        port: 0, bearer_sha256: sha(bearer), source_directory: join(dir, "absent-source"),
        manifest_json: caseManifest, binding: requestBinding, deadline_at_ms: Date.now() + 60_000,
        max_scan_bytes: caseCap, max_arrow_ipc_bytes: 4096,
        hosted: { plan: "one_wasm_scan_one_native_count_reducer", planning_read_bytes: planningCap,
          output_root: outputRoot, control_bucket: controlBucket },
      };
      if (writerOwner) profile.readiness = {
        launch_id: writerOwner.launchId, bearer_sha256: sha(writerOwner.readinessBearer),
      };
      const bytes = JSON.stringify(profile);
      const profileSha = sha(bytes);
      await writeFile(profileDir, bytes, { mode: 0o600 });
      const captureDeadline = Date.now() + (mode === "capture-deadline-close" ? 5000 : 8000);
      const captureIdentity = {
        manifest_sha256: caseManifestSha,
        deadline_at_ms: captureDeadline,
        receipt_sha256: sha(JSON.stringify({
          deadline_at_ms: captureDeadline, leaf_read_bytes: 16932, planning_read_bytes: planningCap,
          profile_sha256: profileSha, reserved_table_read_bytes: caseCap,
        })),
      };
      const successorExecution = sha("local COUNT successor execution");
      const successorBinding = { ...requestBinding, execution_id: successorExecution };
      const successorProfile = successorOwner && { ...profile, binding: successorBinding,
        ...(fullSuccessor && { bearer_sha256: sha(successorBearer), source_directory: join(dir, "successor-source") }),
        readiness: { launch_id: successorOwner.launchId, bearer_sha256: sha(successorOwner.readinessBearer) } };
      const successorBytes = JSON.stringify(successorProfile);
      const successorSha = sha(successorBytes);
      let successorCapture;
      const successorProfileDir = join(dir, "successor.json");
      if (successorOwner) await writeFile(successorProfileDir, successorBytes, { mode: 0o600 });
      const tablePrefix = requestBinding.table_uri.slice("r2://tables/".length);
      const tableFixture = [
        { key: tablePrefix + "_fixture.json", requested: 16384, bytes: Buffer.byteLength(manifestJson) },
        { key: tablePrefix + parquet, requested: manifest[1].byte_size, bytes: manifest[1].byte_size },
      ];
      const nativeService = successor => async request => {
        const record = { complete: false };
        nativeCalls.push(record);
        const body = await request.text();
        Object.assign(record, { bodySha256: sha(body), task: JSON.parse(body), ...(writerOwner && { taskWire: body }) });
        const reply = await fetch(new URL("/v3/tasks", nativeAddresses[successor]), {
          method: "POST", body, headers: request.headers, redirect: "error", signal: AbortSignal.timeout(5000),
        }).catch(error => {
          if (!interruptedSettlement) throw error;
          record.transportLost = true;
          return null;
        });
        if (!reply) return Response.json({ error: "native_transport_lost" }, { status: 502 });
        const bytes = await reply.arrayBuffer();
        Object.assign(record, { complete: true, status: reply.status, ...(writerOwner && {
          terminalSha256: sha(Buffer.from(bytes)), terminalWire: Buffer.from(bytes).toString("utf8"),
        }), result: JSON.parse(Buffer.from(bytes)),
          metrics: JSON.parse(reply.headers.get("x-axon-export-metrics") ?? "null") });
        return new Response(bytes, { status: reply.status, headers: reply.headers });
      };
      const boot = (port, fault, probeEnabled = executionProbe, bootModules = modules, joinedEnabled = joined,
        stopObserver = settleNative ? { dropAck: lostBucketAck } : null) => new Miniflare(convertV4MiniflareOptions({
        host: "127.0.0.1", port, cf: false, telemetry: { enabled: false },
        resourcePersistencePath: join(dir, "runtime"),
        workers: [{
          name: "receiver", modules: stopObserver ? [stopObserverModule, ...bootModules] : bootModules,
          modulesRoot: worker, compatibilityDate: "2026-11-01",
          bindings: {
            COUNT_LIFECYCLE_SCOPE: scope, COUNT_STORE_ENABLED: "1",
            COUNT_STORE_ROOT: root, COUNT_STORE_EXECUTION_ID: execution, COUNT_STORE_OWNER_SHA256: owner,
            ...(markerMode && { COUNT_MARKER_OWNER: markerOwner }), COUNT_MARKER_OUTPUT_ROOT: outputRoot, COUNT_MARKER_CONTROL: controlBucket,
            COUNT_QUALIFICATION_FAULT: fault,
            ...(probeEnabled && { COUNT_EXECUTION_PROBE: "1" }),
            ...(joinedEnabled && { COUNT_JOINED_DISPATCH: "1" }),
            ...(settleNative && { COUNT_JOINED_STOP_SETTLEMENT: "1" }),
            ...(writerOwner && { COUNT_JOINED_WRITER: "1" }),
            ...(releaseCase && { COUNT_JOINED_STOP_RELEASE: "1",
              ...(stopObserver && !stopObserver.writable && { STOP_RELEASE_CONTROL: "authority-only" }),
              STOP_RELEASE_CASE: mode.slice(mode.indexOf("-release-") + "-release-".length),
              COUNT_RELEASE_SUCCESSOR: { execution: successorExecution,
                profile_sha256: successorSha, receipt_sha256: successorCapture?.receipt_sha256 ?? null },
              ...(releaseFault && { STOP_RELEASE_FAULT: releaseFault }) }),
            ...(fullSuccessor && successorCapture && { COUNT_FULL_SUCCESSOR: {
              execution: successorExecution, markerOwner: successorMarkerOwner, capture: successorCapture,
            } }),
            ...(stopObserver?.dropAck && { STOP_DROP_BUCKET_ACK: "1" }),
            ...(stopObserver?.etagView && { STOP_ETAG_VIEW: stopObserver.etagView }),
            ...(exchange && { COUNT_JOINED_EXCHANGE: "1", COUNT_REDUCER_CALLER: reducerCaller,
              COUNT_JOINED_TABLE_READS: JSON.stringify(tableFixture.map((item, i) =>
                ({ ...item, sha256: sha(i === 0 ? manifestJson : sourceBytes[1]) }))) }),
            ...(joined && { COUNT_QUALIFICATION_TABLE_URI: requestBinding.table_uri,
              COUNT_OWNER_SHA256: owner, COUNT_DISPATCH_HMAC_KEY: "a".repeat(64),
              LEAF_SHARED_SECRET: taskSecret, OUTPUT_URI_PREFIX: outputRoot }),
            ...(captureMode && mode !== "capture-unpinned" && { COUNT_CAPTURE_IDENTITY: JSON.stringify(captureIdentity) }),
          },
          r2Buckets: ["CONTROL", "OUTPUT"],
          durableObjects: { COUNT_LIFECYCLE: {
            className: stopObserver ? "ObservedStopLifecycle" : markerMode ? "MarkerAdmissionLifecycle" : "AdmissionLifecycle",
            useSQLite: true,
          } },
          serviceBindings: {
            ...(bindWriterService && { COUNT_WRITER_OWNER: async request => {
              const response = await writerOwner.service(request);
              if (!driftExitBoot || !response.ok || new URL(request.url).pathname !== "/exit") return response;
              const exit = await response.json();
              return Response.json({ ...exit, writer: { ...exit.writer, boot_id: driftExitBoot } });
            } }),
            ...(releaseCase && { COUNT_RESUME_OBSERVER: async request => {
              const { identity, authorization } = await request.json();
              const approval = resumeAuthorizations.get(authorization);
              if (!approval || JSON.stringify(approval.identity) !== JSON.stringify(identity)) {
                return new Response(null, { status: 403 });
              }
              approval.entered = true;
              await approval.hold;
              return Response.json(approval.observation);
            } }),
            STORE_COORDINATOR: { name: "receiver",
              entrypoint: stopObserver?.writable ? "WritableStopStore" : "CountCoordinatorStore" },
            ...(stopObserver && { STOP_TRACE: async request => {
              const event = await request.json();
              stopTrace.push(event);
              if (releaseFault === "slot-ack-lost" && event.op === "drop_ack" && event.target === "CONTROL") {
                await slotAck.promise;
              }
              return new Response(null, { status: 204 });
            } }),
            ...(fullSuccessor && successorCapture && { COUNT_SUCCESSOR_STORE: {
              name: "successor", entrypoint: "CountCoordinatorStore",
            } }),
            ...(joined && {
              COUNT_DISPATCH: { name: "receiver", entrypoint: "CountDispatch" },
              COUNT_LEAF: { name: "leaf", entrypoint: "CountLeaf" },
            }),
            ...(exchange && { COUNT_NATIVE: nativeService(false) }),
            HOLD: async request => {
              held.push(new URL(request.url).pathname);
              await barrier.promise;
              return new Response(null, { status: 204 });
            },
          },
        }, ...(successorCapture ? [{
          name: "successor", modules: bootModules, modulesRoot: worker, compatibilityDate: "2026-11-01",
          bindings: {
            COUNT_LIFECYCLE_SCOPE: scope, COUNT_STORE_ENABLED: "1",
            COUNT_STORE_ROOT: root, COUNT_STORE_EXECUTION_ID: successorExecution, COUNT_STORE_OWNER_SHA256: owner,
            COUNT_MARKER_OWNER: successorMarkerOwner, COUNT_MARKER_OUTPUT_ROOT: outputRoot, COUNT_MARKER_CONTROL: controlBucket,
            COUNT_EXECUTION_PROBE: "1", COUNT_JOINED_DISPATCH: "1", COUNT_JOINED_EXCHANGE: "1", COUNT_JOINED_STOP_SETTLEMENT: "1",
            COUNT_JOINED_WRITER: "1", COUNT_JOINED_STOP_RELEASE: "1",
            ...(fullSuccessor ? { COUNT_RELEASE_FULL_SUCCESSOR: "1", COUNT_REDUCER_CALLER: reducerCaller,
              COUNT_OWNER_SHA256: owner, COUNT_DISPATCH_HMAC_KEY: "a".repeat(64),
              LEAF_SHARED_SECRET: taskSecret, OUTPUT_URI_PREFIX: outputRoot } : { COUNT_RELEASE_RESERVATION_ONLY: "1" }),
            COUNT_CAPTURE_IDENTITY: JSON.stringify(successorCapture),
            ...(mode.endsWith("-successor-stopped") && { COUNT_QUALIFICATION_FAULT: "stop-before-successor-authority" }),
          },
          r2Buckets: { CONTROL: "CONTROL", OUTPUT: "OUTPUT" },
          durableObjects: { COUNT_LIFECYCLE: {
            className: "ObservedStopLifecycle", scriptName: "receiver", useSQLite: true,
          } },
          serviceBindings: {
            COUNT_WRITER_OWNER: request => successorOwner.service(request),
            STORE_COORDINATOR: { name: "successor", entrypoint: "CountCoordinatorStore" },
            ...(fullSuccessor && {
              COUNT_DISPATCH: { name: "successor", entrypoint: "CountDispatch" },
              COUNT_LEAF: { name: "successor-leaf", entrypoint: "CountLeaf" },
              COUNT_NATIVE: nativeService(true),
            }),
            ...(mode.endsWith("-successor-stopped") && { HOLD: async request => {
              assert.equal(new URL(request.url).pathname, "/successor-admission");
              const stop = await admin("/lc/releaseFixture", { op: "stop", object: "stop", body: "STOP at successor admission" });
              assert.ok(stop.version);
              return new Response(null, { status: 204 });
            } }),
          },
        }] : []), ...(joined ? (fullSuccessor && successorCapture ? ["receiver", "successor"] : ["receiver"]).map(target => ({
          name: target === "receiver" ? "leaf" : "successor-leaf", modules: leafModules, modulesRoot: leafBuild, compatibilityDate: "2026-11-01",
          bindings: { LEAF_SHARED_SECRET: taskSecret, TABLE_URI_PREFIX: joinedBinding.table_uri,
            COUNT_TABLE_FIXTURE: JSON.stringify(tableFixture),
            ...(exchange && { COUNT_JOINED_EXCHANGE: "1" }),
            OUTPUT_URI_PREFIX: outputRoot, MAX_CONCURRENT_SCANS: "1", MAX_BUFFERED_BYTES: "16777216" },
          r2Buckets: { TABLES: "TABLES" },
          serviceBindings: {
            AUTHORITY: { name: target, entrypoint: "JoinedLeafAuthority" },
            STOP_STATUS: { name: target, entrypoint: "JoinedLeafAuthority" },
            TRACE: async request => {
              events.push({ path: new URL(request.url).pathname, ...await request.json() });
              return new Response(null, { status: 204 });
            },
          },
        })) : [])],
      }));
      let mf = boot(0, {
        "lost-ack": "lose-response-after-put",
        "preflight-timeout": "hold-preflight",
        "create-timeout": "hold-before-put",
        "marker-stop-restart": "hold-marker-ack",
        "capture-stop-restart": "hold-capture-ack",
        "capture-finish-stop-restart": "hold-finish-ack",
        "capture-begin-refused": "refuse-capture-begin",
        "capture-finish-ack-lost": "lose-finish-ack",
        "capture-finish-unresolved": "lose-finish-before-do",
        "capture-deadline-close": "hold-capture-check",
        "capture-marker-replaced": "hold-capture-check",
        "capture-execution-stop": "hold-close-before-cas",
        "capture-execution-ack-lost": "lose-close-ack",
        "capture-legacy-pending": "hold-capture-ack",
        "capture-legacy-stop": "hold-capture-ack",
        "capture-execution-legacy": "lose-close-ack",
        "capture-execution-legacy-empty": "hold-capture-ack",
        "capture-joined-leaf": "hold-claim-before-put",
        "capture-joined-stage-stop": "hold-stage-before-put",
        "capture-joined-attempt-lost": "hold-attempt-ack",
        "capture-joined-exchange-stop": "hold-exchange-ack",
        "capture-joined-exchange-native-settlement": "hold-native-part-ack",
        "capture-joined-exchange-native-settlement-same-writer": "hold-native-part-ack",
        "capture-joined-exchange-native-settlement-invalid": "hold-native-part-ack",
        "capture-joined-exchange-native-settlement-interrupted": "hold-native-part-ack",
      }[mode] ?? (releaseCase ? "hold-native-part-ack" : ""), executionProbe, legacyModules);
      let disposal;
      const dispose = () => disposal ??= mf.dispose();
      st.after(async () => {
        release();
        await dispose();
        await rm(dir, { recursive: true, force: true });
      });
      const base = await mf.ready;
      const startReducer = async successor => {
        const nativeRelay = await server(st, async (req, res) => {
          assert.equal(req.url, "/v1/count-store");
          const body = await bodyOf(req, 9216);
          const wire = JSON.parse(body);
          const entry = { op: wire.op, key: wire.args.key, task: req.headers["x-axon-count-reducer-task"], complete: false };
          nativeStoreCalls.push(entry);
          if (fullSuccessor && !successor && wire.op === "create") {
            assert.equal(predecessorStoreCreate, undefined);
            predecessorStoreCreate = { body, headers: req.headers };
          }
          if (stopAtNative && nativeStoreCalls.length === 1) {
            assert.deepEqual(wire, { op: "get", args: { key: "_ops/stop.json" } });
            held.push("/native-stop-poll");
            await barrier.promise;
          }
          const forward = successor ? async (...args) => (await mf.getWorker("successor")).fetch(...args) : fetch;
          const upstream = await forward(new URL("/reducer/v1/count-store", base), {
            method: "POST", body, headers: req.headers, redirect: "error", signal: AbortSignal.timeout(4000),
          });
          const reply = await upstream.text();
          const observation = JSON.parse(reply);
          Object.assign(entry, { complete: true, http: upstream.status, status: observation.status });
          if (entry.key === "_ops/stop.json") entry.stop = observation;
          res.writeHead(upstream.status).end(reply);
        });
        const child = startBoundedChild(st, reducerBin, [], { env: {
          LEAF_SHARED_SECRET: taskSecret, TABLE_URI_PREFIX: `file://${dir}/reducer-no-tables/`,
          OUTPUT_URI_PREFIX: outputRoot, LISTEN_ADDR: "127.0.0.1:0", MAX_CONCURRENT_SCANS: "1",
          MAX_BUFFERED_BYTES: "16777216", STOP_CHECK_MS: "0", REQUEST_TIMEOUT_MS: "10000",
          SCRATCH_DIR: join(dir, "reducer-scratch"), AXON_COUNT_REDUCER_CALLER: reducerCaller,
          AXON_COUNT_REDUCER_EXECUTION: successor ? successorExecution : execution, AXON_COUNT_REDUCER_STORE_ENDPOINT: nativeRelay + "/v1/count-store",
        } });
        nativeAddresses[successor] = "http://" + await child.announce(line => {
          assert.match(line, /^127\.0\.0\.1:[1-9][0-9]{0,4}$/);
          return line;
        });
        return child;
      };
      if (exchange) reducer = await startReducer(false);
      let control = await mf.getR2Bucket("CONTROL", "receiver");
      let output = await mf.getR2Bucket("OUTPUT", "receiver");
      if (joined) {
        const tables = await mf.getR2Bucket("TABLES", "leaf");
        const prefix = requestBinding.table_uri.slice("r2://tables/".length);
        for (const [index, path] of paths.entries()) await tables.put(prefix + path, sourceBytes[index]);
        await tables.put(prefix + "_fixture.json", manifestJson);
        await tables.put(prefix + log1, v1);
        await tables.put(prefix + "new-data.parquet", sourceBytes[1]);
      }
      const admin = async (path, body) => {
        const response = await mf.dispatchFetch(new URL(path, base), {
          ...(body === undefined ? {} : { method: "POST", body: JSON.stringify(body) }),
          signal: AbortSignal.timeout(5000),
        });
        assert.equal(response.status, 200);
        return response.json();
      };
      const lc = (op, args) => admin(`/lc/${op}`, { args });
      const generation = await lc("acquireGeneration", { epoch: 1 });
      assert.equal(generation.ok, true, JSON.stringify(generation));
      assert.equal(generation.generation, 1);
      if (mode === "collision") await control.put(physical, "foreign receipt");
      if (mode === "store-stop") await control.put(stopKey, "present even if malformed");
      if (mode === "lifecycle-stop") {
        const stop = await lc("installStop", { epoch: 1, request_id: sha("receiver stop") });
        assert.equal(stop.ok, true, JSON.stringify(stop));
      }

      const spies = await startDispatchSpy(st, ["leaf", "native", "table"]);
      await spies.selfCheck();
      const s3 = await directS3(st);
      const endpoint = new URL("/v1/count-store", base).href;
      const probeRelay = executionProbe || legacyCapture
        ? await executionRelay(st, base, execution, mode, held, barrier) : null;
      const relay = mode === "refusals" ? await scopeRelay(st, endpoint) : probeRelay;
      const config = fileURLToPath(new URL("../../config/", import.meta.url));
      const spawnReceiver = (successorEndpoint) => startBoundedChild(st, mode === "default" ? defaultBin : bin,
        ["--authorized-handoff", successorEndpoint ? successorProfileDir : profileDir,
          successorEndpoint ? successorSha : profileSha], { env: {
          AXON_COUNT_QUALIFICATION_STORE_ENDPOINT: successorEndpoint ?? relay?.endpoint ?? endpoint,
          ...(writerOwner && { AXON_COUNT_QUALIFICATION_WRITER_TOKEN: (successorEndpoint ? successorOwner : writerOwner).token }),
          ...((executionProbe || mode === "default") && { AXON_COUNT_QUALIFICATION_EXECUTION: exchange ? "exchange" : joined ? "dispatch" : "1" }),
          ...(markerMode || mode === "default" ? { AXON_COUNT_QUALIFICATION_MARKER_OWNER: successorEndpoint ? successorMarkerOwner : markerOwnerPin } : {}),
          ...((captureMode || mode === "default") && { AXON_COUNT_QUALIFICATION_CAPTURE: "1" }),
          LEAF_ENDPOINTS: spies.endpoints.leaf, NATIVE_ENDPOINTS: spies.endpoints.native,
          TABLE_AWS_ENDPOINT: spies.endpoints.table,
          AWS_ENDPOINT_URL_S3: s3.endpoint, OUTPUT_AWS_ENDPOINT: s3.endpoint, CONTROL_AWS_ENDPOINT: s3.endpoint,
          AWS_ALLOW_HTTP: "true", AWS_ACCESS_KEY_ID: "local-access-key", AWS_SECRET_ACCESS_KEY: "local-test-key",
          AWS_REGION: "us-east-1", AWS_CONDITIONAL_PUT: "etag", AWS_VIRTUAL_HOSTED_STYLE_REQUEST: "false",
          TABLES: `orders=${requestBinding.table_uri}`, OUTPUT_URI_PREFIX: profile.hosted.output_root, CONTROL_BUCKET: "control",
          LEAF_SHARED_SECRET: taskSecret, COUNT_DISPATCH_HMAC_KEY: "a".repeat(64),
          PRICING_CONFIG: join(config, "pricing.json"), SPEND_GUARD_CONFIG: join(config, "spend-guard.local.json"),
        } });
      const announceReceiver = child => child.announce(line => {
        assert.match(line, /^127\.0\.0\.1:[1-9][0-9]{0,4}$/);
        return line;
      });
      const child = spawnReceiver();
      const address = await announceReceiver(child);
      const deadline = Date.now() + 8000;
      const requestCount = async (scanCap = caseCap, deadlineAtMs = captureMode ? captureDeadline : deadline,
        asked = requestBinding, token = bearer, target = address) => {
        const response = await fetch(`http://${target}/private/v1/authorized-count`, {
          method: "POST", headers: { authorization: `Bearer ${token}` },
          body: JSON.stringify({ binding: asked, deadline_at_ms: deadlineAtMs, max_scan_bytes: scanCap,
            sql: "SELECT COUNT(*) AS row_count FROM axon_table" }),
          signal: AbortSignal.timeout(9000),
        });
        if (exchange && response.status === 200) {
          return [response.status, Buffer.from(await response.arrayBuffer()), Object.fromEntries(response.headers)];
        }
        return [response.status, await response.json()];
      };
      const query = async (...args) => {
        const [status, body] = await requestCount(...args);
        return [status, body.error];
      };
      const evidence = () => admin("/receiver-evidence");
      const noWrites = { puts: 0, deletes: 0 };
      const empty = { arrivals: [], storeCalls: [], admissions: [], counts: noWrites, admissionDispatches: 0 };
      const finish = async (result, staged = false) => {
        assert.equal(spies.total(), 0);
        if (mode !== "default") assert.deepEqual(s3.calls, []);
        const controlKeys = (await control.list()).objects.map(object => object.key);
        const outputKeys = (await output.list()).objects.map(object => object.key);
        if (!joined) assert.deepEqual(outputKeys, []);
        if (executionProbe) {
          const expectedArrivals = { leaf: 0, native: 0, output: 0 };
          if (mode === "capture-execution-dispatch") expectedArrivals.leaf = expectedArrivals.native = 1;
          if (mode === "capture-execution-output") expectedArrivals.output = 1;
          const { leaf, native, output: outputArrivals } = (await admin("/marker-journal", {})).probe;
          assert.deepEqual({ leaf, native, output: outputArrivals }, expectedArrivals);
        }
        assert.deepEqual((await readdir(dir)).sort(), [...(staged ? ["absent-source"] : []), "profile.json", "runtime"]);
        const exit = await child.stop();
        assert.equal(exit.confirmed, true);
        assert.equal(exit.escalated, false);
        await dispose();
        for (const url of [`http://${address}/`, base]) {
          await assert.rejects(fetch(url, { signal: AbortSignal.timeout(2000) }), error => error.cause?.code === "ECONNREFUSED");
        }
        results[mode] = { ...result, controlKeys, outputKeys,
          externalArrivals: { s3: s3.calls.length, ...Object.fromEntries(
            Object.entries(spies.counts).map(([name, requests]) => [name, requests.length])) },
          receiverExit: exit, listenersClosed: true };
      };
      if (markerMode) {
        const slot = `_ops/owners/${execution}`;
        const marker = `_ops/running/${execution}~${markerOwner}`;
        const read = key => admin("/r2/get", { key: root + key });
        const journal = () => admin("/marker-journal", {});
        const releaseGeneration = () => admin("/lc/releaseGeneration", { epoch: 1, generation: 1 });
        const headers = {
          "x-axon-count-root": root, "x-axon-count-execution": execution, "x-axon-count-owner": owner,
          "x-axon-count-marker-owner": markerOwner, "x-axon-count-output-root": outputRoot,
          "x-axon-count-control": controlBucket,
          ...(captureMode && { "x-axon-count-capture": "1", "x-axon-count-capture-manifest": caseManifestSha }),
        };
        const wire = async (op, args, changed = {}) => {
          const response = await mf.dispatchFetch(endpoint, { method: "POST", headers: { ...headers, ...changed },
            body: JSON.stringify({ op, args }), signal: AbortSignal.timeout(5000) });
          assert.equal(response.status, 200);
          return response.json();
        };
        if (writerOwner) {
          const writer = await writerOwner.bind(child, address, profileSha, profile.deadline_at_ms);
          await mkdir(join(profile.source_directory, "_delta_log"), { recursive: true });
          await Promise.all(paths.map((path, i) => writeFile(join(profile.source_directory, path), sourceBytes[i])));
          const restart = async fault => {
            await dispose();
            disposal = undefined;
            bindWriterService = releaseCase;
            releaseFault = fault;
            mf = boot(Number(base.port), "");
            await mf.ready;
            control = await mf.getR2Bucket("CONTROL", "receiver");
            output = await mf.getR2Bucket("OUTPUT", "receiver");
          };
          const dispatches = () => [probeRelay.calls.filter(call => call.path !== "/v1/count-store").length,
            nativeCalls.length, nativeStoreCalls.length, events.length, spies.total(), s3.calls.length];
          const snapshot = async () => ({
            control: (await control.list()).objects.map(({ key, etag }) => ({ key, etag })),
            output: (await output.list()).objects.map(({ key, etag }) => ({ key, etag })),
          });
          const joinedWriter = await runJoinedWriter({
            mode, writer, writerOwner, spawnReceiver, announceReceiver, address, bearer,
            requestAt: target => requestCount(caseCap, captureDeadline, requestBinding, bearer, target),
            lc, admin, journal, wire, evidence, release, restart, releaseGeneration,
            snapshot,
            reservationKey: key, receipt: JSON.stringify({
              deadline_at_ms: captureDeadline, leaf_read_bytes: 16932, planning_read_bytes: planningCap,
              profile_sha256: profileSha, reserved_table_read_bytes: caseCap,
            }),
            marker: root + marker, slot: root + slot, stopKey, stopTrace, held, nativeCalls, nativeStoreCalls,
            driftExit: boot => { driftExitBoot = boot; },
            laneReplies: () => probeRelay.calls
              .filter(call => call.path === "/v1/count-store" && JSON.parse(call.body).op === "capture_lane")
              .map(({ status, reply }) => ({ status, reply })),
            dispatches, releaseCase,
          });
          if (fullSuccessor) {
            joinedWriter.nativeCalls = [...joinedWriter.nativeCalls];
            joinedWriter.nativeStoreCalls = [...joinedWriter.nativeStoreCalls];
          }
          results[mode] = joinedWriter;
          if (releaseCase) {
            results[mode].release = await runJoinedStopRelease({
              mode, scope, lc, admin, journal, restart, snapshot, dispatches, joinedWriter, stopTrace, stopKey,
              marker: root + marker, slot: root + slot,
              fixture: (op, object, options) => admin("/lc/releaseFixture", { op, object, ...options }),
              driftExit: boot => { driftExitBoot = boot; }, resumeAuthorizations, finishSlotAck: slotAck.resolve,
              async successor() {
                if (fullSuccessor) {
                  const exit = await reducer.stop();
                  assert.ok(exit.confirmed && !exit.escalated);
                }
                const successorDeadline = Date.now() + 8000;
                const successorReceipt = JSON.stringify({
                  deadline_at_ms: successorDeadline, leaf_read_bytes: 16932, planning_read_bytes: planningCap,
                  profile_sha256: successorSha, reserved_table_read_bytes: caseCap,
                });
                successorCapture = { ...captureIdentity, deadline_at_ms: successorDeadline, receipt_sha256: sha(successorReceipt) };
                await restart();
                const calls = [];
                const forward = async (...args) => (await mf.getWorker("successor")).fetch(...args);
                const successorRelay = fullSuccessor &&
                  await executionRelay(st, base, successorExecution, mode, held, barrier, forward);
                const endpoint = successorRelay ? successorRelay.endpoint : (await server(st, async (req, res) => {
                  assert.equal(req.url, "/v1/count-store");
                  const body = await bodyOf(req);
                  const upstream = await (await mf.getWorker("successor")).fetch(new URL(req.url, base), {
                    method: "POST", headers: req.headers, body,
                  });
                  const reply = await upstream.text();
                  calls.push({ op: JSON.parse(body).op, reply: JSON.parse(reply) });
                  res.writeHead(upstream.status).end(reply);
                })) + "/v1/count-store";
                const next = spawnReceiver(endpoint);
                const address = await announceReceiver(next);
                const writer = await successorOwner.bind(next, address, successorSha, successorProfile.deadline_at_ms);
                if (fullSuccessor) {
                  const successorReducer = await startReducer(true);
                  const observe = async () => ({
                    storage: await lc("writeCount"), state: await lc("status"), physical: await snapshot(),
                    bucketCalls: stopTrace.length, relayCalls: successorRelay.calls.length,
                    nativeCalls: nativeCalls.length, nativeStoreCalls: nativeStoreCalls.length, events: events.length,
                    external: [spies.total(), s3.calls.length],
                  });
                  const successorJournal = async () => {
                    const response = await forward(new URL("/marker-journal", base), { method: "POST" });
                    assert.equal(response.status, 200);
                    return response.json();
                  };
                  const observeActive = async () => {
                    const predecessor = await journal();
                    const successor = await successorJournal();
                    const physical = {};
                    for (const [name, bucket] of [["control", control], ["output", output]]) {
                      const { objects, truncated } = await bucket.list();
                      assert.equal(truncated, false);
                      physical[name] = objects.map(({ key, etag, version, size }) => ({ key, etag, version, size }));
                    }
                    const lane = (current, id) => ({
                      capture: current.capture, journalSha256: sha(JSON.stringify(current)),
                      rows: current.execution.length, nativeTask: current.exchange.native_task,
                      publications: current.execution.filter(row => row.key === root + `x/${id}/_control/${id}/_execution.json` &&
                        JSON.parse(Buffer.from(row.body_hex, "hex").toString()).state?.Published).length,
                    });
                    const observed = { ...await observe(), physical, predecessorRelayCalls: probeRelay.calls.length,
                      predecessor: lane(predecessor, execution), successor: lane(successor, successorExecution) };
                    assert.equal(observed.state.epoch, 2);
                    assert.equal(observed.state.generation.active, 2);
                    assert.equal(observed.state.stop.installed, false);
                    assert.equal(observed.predecessor.capture.state, "closed");
                    assert.equal(observed.successor.capture.state, "pending");
                    assert.equal(observed.successor.rows, 15);
                    assert.equal(observed.successor.nativeTask, null);
                    return observed;
                  };
                  let latePredecessor;
                  successorRelay.beforeNative = async body => {
                    assert.equal(latePredecessor, undefined, "repeat successor reducer dispatch");
                    const previous = probeRelay.calls.filter(call => call.path === "/v1/count-store");
                    const begins = previous.filter(call => JSON.parse(call.body).op === "capture_begin" &&
                      call.status === 200 && JSON.parse(call.reply).status === "ok");
                    assert.equal(begins.length, 1);
                    const accepted = JSON.parse(begins[0].reply);
                    const request = JSON.parse(begins[0].body);
                    const { nonce, ...grant } = accepted.identity;
                    const matchingNonce = /^[0-9a-f]{32}$/.test(nonce) &&
                      nonce === request.args.nonce && nonce === probeRelay.nonce;
                    assert.ok(matchingNonce, "predecessor nonce differs from the successful capture_begin");
                    assert.deepEqual(grant, captureIdentity);
                    const recordKey = `x/${execution}/_control/${execution}/_execution.json`;
                    const cas = previous.map(call => ({ ...call, wire: JSON.parse(call.body) })).findLast(call =>
                      call.wire.op === "cas" && call.wire.args?.key === recordKey && call.status === 200 &&
                      JSON.parse(call.reply).status === "swapped");
                    assert.ok(cas, "missing successful predecessor execution CAS");
                    const attempt = async run => {
                      const before = await observeActive();
                      const response = await run();
                      const after = await observeActive();
                      assert.deepEqual(after, before);
                      return { before, after, response };
                    };
                    const oldCAS = await attempt(() => admin("/lc/releaseFixture", {
                      op: "late-predecessor-cas", nonce: probeRelay.nonce, body: cas.wire,
                    }));
                    assert.deepEqual(oldCAS.response, { nonceMatches: true,
                      result: { status: "rejected", reason: "execution_grant" } });
                    const oldTask = joinedWriter.nativeCalls[0];
                    const oldNative = await attempt(async () => {
                      const response = await fetch(new URL("/probe-native/v3/tasks", base), {
                        method: "POST", headers: { "x-leaf-shared-secret": taskSecret }, body: oldTask.taskWire,
                        signal: AbortSignal.timeout(2000),
                      });
                      return [response.status, await response.json()];
                    });
                    assert.deepEqual(oldNative.response, [403, { error: "native_grant" }]);
                    assert.ok(predecessorStoreCreate, "missing predecessor reducer Store create");
                    const oldStore = await attempt(async () => {
                      const response = await fetch(new URL("/reducer/v1/count-store", base), {
                        method: "POST", headers: predecessorStoreCreate.headers, body: predecessorStoreCreate.body,
                        signal: AbortSignal.timeout(2000),
                      });
                      return [response.status, await response.json()];
                    });
                    assert.deepEqual(oldStore.response, [200, { status: "rejected", reason: "exchange_key_or_size" }]);
                    latePredecessor = {
                      successorTaskSha256: sha(body),
                      captureBegin: { successes: begins.length, matchingNonce, phase: accepted.phase, grant },
                      cas: { ...oldCAS, request: cas.wire },
                      native: { ...oldNative, taskSha256: sha(oldTask.taskWire) },
                      store: { ...oldStore, request: JSON.parse(predecessorStoreCreate.body),
                        taskSha256: predecessorStoreCreate.headers["x-axon-count-reducer-task"] },
                    };
                  };
                  const fixtureFiles = [...paths, log1, "new-data.parquet"];
                  const fixtureBytes = [...sourceBytes, Buffer.from(v1), sourceBytes[1]];
                  const source = successorProfile.source_directory;
                  await mkdir(join(source, "_delta_log"), { recursive: true });
                  await Promise.all(fixtureFiles.map((file, i) => writeFile(join(source, file), fixtureBytes[i])));
                  const watcher = startBoundedChild(st, "/usr/bin/python3", [
                    join(worker, "tools/count-fixture-reads.py"), ...fixtureFiles.map(file => join(source, file)),
                  ], { spawnFn: (bin, args, options) => spawn(bin, args, { ...options, stdio: ["pipe", "pipe", "pipe"] }) });
                  assert.equal(await watcher.announce(line => line), "ready");
                  const fileAccess = () => {
                    const events = watcher.announce(JSON.parse, 2000);
                    watcher.child.stdin.write("\n");
                    return events;
                  };
                  const beforeShort = await observe();
                  const oldBearer = await requestCount(caseCap, successorDeadline, successorBinding, bearer, address);
                  assert.deepEqual(oldBearer, [403, { error: "access_denied" }]);
                  const afterOldBearer = await observe();
                  const oldBearerReads = await fileAccess();
                  assert.deepEqual(afterOldBearer, beforeShort);
                  assert.deepEqual(oldBearerReads, []);
                  const short = await requestCount(caseCap - 1, successorDeadline, successorBinding, successorBearer, address);
                  assert.deepEqual(short, [413, { error: "read_limit_exceeded" }]);
                  const afterShort = await observe();
                  const shortReads = await fileAccess();
                  assert.deepEqual(afterShort, beforeShort);
                  assert.deepEqual(shortReads, []);
                  const [status, result, headers] = await requestCount(caseCap, successorDeadline, successorBinding, successorBearer, address);
                  const planningReads = await fileAccess();
                  watcher.child.stdin.end();
                  const diagnostic = {
                    status, planningReads, shortReads, oldBearerReads, latePredecessor,
                    response: Buffer.isBuffer(result) ? { sha256: sha(result), headers } : result,
                    calls: successorRelay.calls.map(({ path, status, reply }) =>
                      ({ path, status, reply: successorRelay.nonce ? reply.replaceAll(successorRelay.nonce, "[redacted]") : reply })),
                    journal: await successorJournal(),
                    nativeCalls: nativeCalls.slice(beforeShort.nativeCalls), events: events.slice(beforeShort.events),
                  };
                  const diagnosticText = JSON.stringify(diagnostic, null, 2);
                  assert.ok(![probeRelay.nonce, successorRelay.nonce].filter(Boolean).some(nonce => diagnosticText.includes(nonce)),
                    "capture nonce leaked into diagnostics");
                  const receipts = join(exchangeReceipts, "full-successor");
                  await mkdir(join(receipts, "fixture", "_delta_log"), { recursive: true });
                  await writeFile(join(receipts, "capture-joined-exchange.json"), diagnosticText);
                  assert.equal(status, 200, JSON.stringify(diagnostic.response));
                  assert.ok(latePredecessor, "expected predecessor probes before successor reducer forwarding");
                  assert.deepEqual([...new Set(planningReads.map(event => event.file))].sort(),
                    [log0.split("/").at(-1), parquet].sort());
                  assert.deepEqual(await watcher.exited, { code: 0, signal: null });
                  await writeFile(join(receipts, "result.arrow"), result);
                  await Promise.all(fixtureFiles.map((file, i) => writeFile(join(receipts, "fixture", file), fixtureBytes[i])));
                  const row = diagnostic.journal.execution.at(-1);
                  const published = await read(row.key.slice(root.length));
                  assert.equal(published.text, Buffer.from(row.body_hex, "hex").toString());
                  assert.equal(published.etag, row.etag);
                  assert.equal(published.provenance, row.operation_id);
                  const beforeReplay = await observe();
                  const replay = await requestCount(caseCap, successorDeadline, successorBinding, successorBearer, address);
                  assert.deepEqual(replay, [409, { error: "execution_used" }]);
                  const replayCalls = successorRelay.calls.slice(beforeReplay.relayCalls);
                  assert.deepEqual(replayCalls.map(({ path, body, reply }) => [path, JSON.parse(body).op, JSON.parse(reply)]),
                    [["/v1/count-store", "capture_lane", { status: "used" }]]);
                  const afterReplay = await observe();
                  assert.deepEqual(afterReplay, { ...beforeReplay, relayCalls: beforeReplay.relayCalls + replayCalls.length });
                  const trace = stopTrace.slice(beforeShort.bucketCalls, beforeReplay.bucketCalls);
                  const effects = trace.filter(event => ["put", "delete"].includes(event.op));
                  const exit = await successorOwner.confirmExit();
                  const reducerExit = await successorReducer.stop();
                  assert.ok(exit && reducerExit.confirmed && !reducerExit.escalated);
                  const evidence = await (await forward(new URL("/receiver-evidence", base))).json();
                  const reservationKey = root + `_ops/count-admission-v1/${owner}/${successorExecution}`;
                  return { full: { ...diagnostic, published, oldBearer, afterOldBearer, beforeShort, short, afterShort,
                    beforeReplay, afterReplay, replay,
                    effects, exit, reducerExit, binding: successorBinding, markerOwner: successorMarkerOwner,
                    slot: await read(`_ops/owners/${successorExecution}`),
                    marker: await read(`_ops/running/${successorExecution}~${successorMarkerOwner}`),
                    dispatches: successorRelay.calls.slice(0, beforeReplay.relayCalls)
                      .filter(call => call.path !== "/v1/count-store")
                      .map(({ path, status, body }) => ({ path, status, sha256: sha(body), task: JSON.parse(body) })),
                    nativeStoreCalls: nativeStoreCalls.slice(beforeShort.nativeStoreCalls),
                  }, evidence, reservationKey, object: await read(reservationKey.slice(root.length)),
                  writer, execution: successorExecution };
                }
                const query = await requestCount(caseCap, successorDeadline, successorBinding, bearer, address);
                const response = await (await mf.getWorker("successor")).fetch(new URL("/receiver-evidence", base));
                assert.equal(response.status, 200);
                const evidence = await response.json();
                const key = `_ops/count-admission-v1/${owner}/${successorExecution}`;
                const object = await read(key);
                const exit = await successorOwner.confirmExit();
                assert.ok(exit);
                return { writer, execution: successorExecution, query, calls, evidence,
                  reservationKey: root + key, object };
              },
            });
            if (fullSuccessor) {
              const serialized = JSON.stringify(results[mode]);
              assert.ok(!serialized.includes(probeRelay.nonce), "predecessor nonce leaked into receipt");
            }
          }
          return;
        }
        const checkReleaseClosed = async () => assert.deepEqual(await releaseGeneration(),
          { ok: false, error: "marker_release_unsettled" });
        const assertMarkerPayload = (effect, operation) => {
          const bytes = Buffer.from(effect.body_hex, "hex");
          const { at_ms } = JSON.parse(bytes);
          assert.ok(Number.isSafeInteger(at_ms) && at_ms > 0);
          assert.deepEqual(bytes, Buffer.from(JSON.stringify({
            version: 1, execution_id: execution, execution_root: `${outputRoot}x/${execution}/`,
            owner: markerOwner, at_ms,
          })));
          assert.equal(operation.object_key, outputRoot + marker);
          assert.equal(operation.record_sha256, sha(bytes));
          assert.equal(operation.bytes, bytes.length);
          assert.deepEqual([operation.scope, operation.execution_id, operation.epoch, operation.generation],
            [scope, execution, 1, 1]);
          return bytes.toString();
        };
        const short = await query(caseCap - 1);
        const prereadEvidence = await evidence();
        assert.deepEqual(short, [413, "read_limit_exceeded"]);
        assert.deepEqual(prereadEvidence, empty);
        if (joined) {
          assert.deepEqual(probeRelay.calls, []);
          assert.deepEqual(events, []);
          assert.deepEqual((await journal()).execution, []);
          assert.deepEqual((await output.list()).objects, []);
        }
        if (captureMode) {
          const phases = () => admin("/capture-evidence", {});
          assert.deepEqual(await query(caseCap, captureDeadline, requestBinding, "d".repeat(64)), [403, "access_denied"]);
          assert.deepEqual(await query(caseCap, captureDeadline, { ...requestBinding, scope_id: "foreign" }),
            [403, "scope_mismatch"]);
          if (joined) assert.deepEqual(await query(caseCap, captureDeadline, { ...requestBinding, enforcement_owner: "foreign" }),
            [403, "scope_mismatch"]);
          assert.deepEqual(await query(caseCap, captureDeadline, { ...requestBinding, delta_version: 1 }),
            [409, "snapshot_mismatch"]);
          assert.deepEqual(await query(caseCap, captureDeadline, { ...requestBinding, manifest_sha256: "d".repeat(64) }),
            [409, "snapshot_mismatch"]);
          assert.deepEqual(await evidence(), empty);
          assert.deepEqual((await readdir(dir)).sort(), ["profile.json", "runtime"]);
          assert.deepEqual((await control.list()).objects, []);
          if (mode === "capture-unpinned") {
            const result = await query();
            assert.deepEqual(result, refused);
            assert.deepEqual(await evidence(), { ...empty, arrivals: ["POST"] });
            assert.deepEqual((await journal()).effects, []);
            await finish({ short, result });
            return;
          }
          assert.equal((await journal()).capture, null);
          assert.deepEqual(await query(caseCap, captureDeadline - 1), refused);
          assert.deepEqual((await control.list()).objects, []);
          assert.equal((await journal()).capture, null);

          const staged = !holdLegacyGrant && !["capture-stop-restart", "capture-begin-refused"].includes(mode);
          if (staged) {
            await mkdir(join(profile.source_directory, "_delta_log"), { recursive: true });
            await Promise.all([
              writeFile(join(profile.source_directory, log0), caseLog),
              writeFile(join(profile.source_directory, parquet), mode === "capture-tampered"
                ? Buffer.alloc(sourceBytes[1].length) : sourceBytes[1]),
              writeFile(join(profile.source_directory, log1), v1),
              writeFile(join(profile.source_directory, "new-data.parquet"), sourceBytes[1]),
            ]);
          }
          assert.deepEqual(events, []);
          const proof = exchange ? { short, nativeCalls, nativeStoreCalls, events, authorizationDenials: [],
            preread: { cap: caseCap - 1, response: short, evidence: prereadEvidence } } : null;
          if (exchange && !exchangeStop) {
            const nativeRoute = new URL("/probe-native/v3/tasks", base);
            const denyNative = async (scenario, body, headers) => {
              const res = await fetch(nativeRoute, { method: "POST", headers, body, signal: AbortSignal.timeout(2000) });
              const reply = await res.json();
              assert.deepEqual([res.status, reply], [403, { error: "native_grant" }]);
              assert.deepEqual(nativeCalls, []);
              assert.deepEqual(nativeStoreCalls, []);
              proof.authorizationDenials.push({ scenario, http: res.status, reply, upstreamCalls: nativeCalls.length });
            };
            await denyNative("before-grant", "{}", { "x-leaf-shared-secret": taskSecret });
            probeRelay.beforeNative = async (body, headers) => {
              if (stopBeforeNative) {
                proof.atStop = await journal();
                assert.equal(proof.atStop.execution.length, 15);
                assert.equal(proof.atStop.exchange.native_task, null);
                assert.equal((await lc("installStop", { epoch: 1, request_id: sha(mode) })).ok, true);
              } else if (!stopAtNative) {
                const wrong = JSON.parse(body);
                wrong.identity.execution_id = "b".repeat(64);
                await denyNative("wrong-execution", JSON.stringify(wrong), headers);
                const badStoreBinding = await fetch(new URL("/reducer/v1/count-store", base), {
                  method: "POST", signal: AbortSignal.timeout(2000), body: JSON.stringify({ op: "get", args: { key: "_ops/stop.json" } }),
                  headers: { "x-axon-count-reducer-caller": reducerCaller, "x-axon-count-reducer-task": sha(body),
                    "x-axon-count-root": "foreign/", "x-axon-count-execution": execution },
                });
                const reply = await badStoreBinding.json();
                assert.deepEqual([badStoreBinding.status, reply], [200, { status: "rejected", reason: "native_caller" }]);
                proof.authorizationDenials.push({ scenario: "wrong-store-root", http: badStoreBinding.status, reply });
              }
            };
          }
          const stopArgs = { epoch: 1, request_id: sha(mode) };
          const settleStop = (args = stopArgs) => admin("/lc/settleJoinedStop", args);
          if (exchange && !settleNative) {
            const disabled = await mf.dispatchFetch(new URL("/lc/settleJoinedStop", base), {
              method: "POST", body: JSON.stringify(stopArgs),
            });
            assert.equal(disabled.status, 404);
          }
          if (settleNative) {
            proof.empty = await settleStop();
            assert.deepEqual(proof.empty, { status: "rejected", reason: "stop_identity_or_capture" });
          }
          const pending = requestCount();
          if (exchange) {
            try {
              if (stopAtNative) {
                await waitUntil(() => held.includes("/native-stop-poll"), 5500);
                proof.atStop = await journal();
                assert.equal(proof.atStop.execution.length, 15);
                assert.equal(nativeCalls.length, 1);
                assert.equal(proof.atStop.exchange.native_task, nativeCalls[0].bodySha256);
                assert.equal(proof.atStop.exchange.native_grant, proof.atStop.execution[14].operation_id);
                assert.equal(nativeStoreCalls.length, 1);
                assert.equal(nativeStoreCalls[0].complete, false);
                assert.equal(await control.head(stopKey), null);
                if (storeStopAtNative) {
                  const object = await control.put(stopKey, nativeFixtureStop);
                  proof.fixtureStoreStop = { etag: object.etag, size: Buffer.byteLength(nativeFixtureStop),
                    body: Buffer.from(nativeFixtureStop).toString("hex") };
                } else {
                  assert.equal((await lc("installStop", { epoch: 1, request_id: sha(mode) })).ok, true);
                }
                release();
              }
              if (settleNative) {
                await waitUntil(() => held.includes("/native-part-ack"), 5500);
                proof.stopObservedAtMs = Date.now();
                assert.ok(proof.stopObservedAtMs < captureDeadline);
                proof.installed = await lc("installStop", stopArgs);
                assert.deepEqual(proof.installed, { ok: true, replayed: false, stop_epoch: 1,
                  request_id: stopArgs.request_id, seq: 1 });
                assert.equal((await lc("installStop", stopArgs)).replayed, true);
                assert.equal((await lc("installStop", { ...stopArgs, request_id: sha("foreign STOP") })).error, "stop_conflict");
                proof.atStop = await journal();
                proof.stoppedStatus = await lc("status");
                assert.equal(proof.stoppedStatus.publication.fenced, false);
                assert.equal(proof.stoppedStatus.provider.drained, false);
                assert.equal(proof.atStop.execution.length, 16);
                const last = proof.atStop.execution.at(-1);
                assert.deepEqual([last.state, last.bucket_attempted], ["dispatched", 1]);
                assert.match(last.key, /\.parquet$/);
                const landed = await output.head(last.key);
                if (lostBucketAck) {
                  assert.equal(last.etag, null);
                  assert.deepEqual(stopTrace.find(event => event.op === "drop_ack"),
                    { target: "OUTPUT", op: "drop_ack", key: last.key, operation: last.operation_id, landedETag: landed.etag });
                } else {
                  assert.equal(landed.etag, last.etag);
                }
                assert.equal(landed.customMetadata.operation, last.operation_id);
                assert.equal(nativeCalls[0].complete, false);
                assert.equal(nativeStoreCalls.at(-1).complete, false);
                proof.held = await settleStop();
                assert.deepEqual(proof.held, { status: "rejected", reason: "local_work_unsettled" });
                assert.deepEqual(await settleStop({ ...stopArgs, local_drained: true, publication_fenced: true }),
                  { status: "rejected", reason: "stop_identity" });
                assert.deepEqual(await releaseGeneration(), { ok: false, error: "capture_release_unsettled" });
                assert.deepEqual(await journal(), proof.atStop);
                assert.equal(await control.head(stopKey), null);
                if (interruptedSettlement) {
                  assert.ok(reducer.child.kill("SIGKILL"));
                  proof.reducerExit = await reducer.stop();
                  assert.equal(proof.reducerExit.confirmed, true);
                  assert.equal(proof.reducerExit.signal, "SIGKILL");
                }
                release();
              }
              if (exchangeStop) {
                await waitUntil(() => held.includes("/exchange-ack"), 5500);
                proof.atStop = await journal();
                const last = proof.atStop.execution.at(-1);
                assert.deepEqual([last.state, last.bucket_attempted], ["dispatched", 1]);
                assert.match(last.key, /\.aggstate$/);
                const object = await output.get(last.key);
                assert.equal(object.customMetadata.operation, last.operation_id);
                assert.equal(Buffer.from(await object.arrayBuffer()).toString("hex"), last.body_hex);
                assert.equal((await lc("installStop", { epoch: 1, request_id: sha(mode) })).ok, true);
                release();
              }
              const [http, result, responseHeaders] = await pending;
              proof.http = http;
              proof.response = responseHeaders ?? result;
              proof.journal = await journal();
              proof.status = await lc("status");
              proof.transport = probeRelay.calls.map(({ path, body, status, reply }) => ({
                path, ...(path === "/v1/count-store" && { op: JSON.parse(body).op, key: JSON.parse(body).args?.key }),
                status, verdict: JSON.parse(reply).status, error: JSON.parse(reply).error,
              }));
              const reservation = await control.get(physical);
              const reservationBody = await reservation.text();
              assert.equal(sha(reservationBody), captureIdentity.receipt_sha256);
              proof.reservation = JSON.parse(reservationBody);
              assert.deepEqual([proof.reservation.planning_read_bytes, proof.reservation.leaf_read_bytes,
                proof.reservation.reserved_table_read_bytes], [16384, 16932, 33316]);
              proof.controlKeys = (await control.list()).objects.map(object => object.key);
              proof.outputKeys = (await output.list()).objects.map(object => object.key);
              proof.externalArrivals = { s3: s3.calls.length, ...Object.fromEntries(
                Object.entries(spies.counts).map(([name, requests]) => [name, requests.length])) };
              const before = await evidence();
              const counts = [probeRelay.calls.length, nativeCalls.length, nativeStoreCalls.length, events.length];
              proof.replay = await query();
              assert.deepEqual(proof.replay, [409, "execution_used"]);
              assert.deepEqual([probeRelay.calls.length, nativeCalls.length, nativeStoreCalls.length, events.length],
                [counts[0] + 1, ...counts.slice(1)]);
              assert.equal(JSON.parse(probeRelay.calls.at(-1).body).op, "capture_lane");
              assert.deepEqual((await evidence()).storeCalls, before.storeCalls);
              assert.deepEqual(await journal(), proof.journal);
              assert.deepEqual(proof.externalArrivals, { s3: 0, leaf: 0, native: 0, table: 0 });
              assert.deepEqual(proof.journal.tableReads.map(row => [row.requested, row.returned, row.state]),
                tableFixture.map(row => [row.requested, row.bytes, "complete"]));
              proof.leafTableBytes = {
                requested: proof.journal.tableReads.reduce((sum, row) => sum + row.requested, 0),
                returned: proof.journal.tableReads.reduce((sum, row) => sum + row.returned, 0),
              };
              assert.deepEqual(proof.leafTableBytes, { requested: 16932, returned: 860 });
              assert.equal(probeRelay.calls.filter(call => call.path === "/probe-leaf/v3/count").length, 1);
              const published = proof.journal.execution.filter(row => row.key.endsWith("/_execution.json") &&
                JSON.parse(Buffer.from(row.body_hex, "hex")).state.Published);
              if (exchangeStop) {
                assert.deepEqual([http, result], [502, { error: "outcome_unknown" }]);
                assert.equal(proof.journal.capture.state, "pending");
                assert.equal(proof.journal.execution.at(-1).state, "dispatched");
                assert.equal(proof.status.stop.installed, true);
                assert.equal(proof.status.publication.fenced, false);
                assert.equal(proof.status.provider.drained, false);
                assert.equal(await control.head(stopKey), null);
                assert.equal(proof.status.generation.active, 1);
                assert.ok(await control.head(root + marker));
                assert.equal(published.length, 0);
                assert.equal(nativeCalls.length, 0);
                assert.deepEqual(await releaseGeneration(), { ok: false, error: "capture_release_unsettled" });
                await dispose();
                disposal = undefined;
                mf = boot(Number(base.port), "");
                await mf.ready;
                control = await mf.getR2Bucket("CONTROL", "receiver");
                output = await mf.getR2Bucket("OUTPUT", "receiver");
                proof.restartReplay = await query();
                assert.deepEqual(proof.restartReplay, [409, "execution_used"]);
                assert.equal(JSON.parse(probeRelay.calls.at(-1).body).op, "capture_lane");
                assert.deepEqual((await evidence()).storeCalls, []);
                assert.deepEqual(await journal(), proof.journal);
                assert.deepEqual(await lc("status"), proof.status);
                assert.ok(await control.head(root + marker));
                const landed = proof.journal.execution.at(-1);
                assert.equal((await output.head(landed.key)).customMetadata.operation, landed.operation_id);
              } else if (settleNative) {
                assert.deepEqual([http, result], [502, { error: "outcome_unknown" }]);
                assert.deepEqual(proof.journal, proof.atStop);
                assert.equal(nativeCalls.length, 1);
                assert.equal(nativeCalls[0].complete, !interruptedSettlement);
                if (interruptedSettlement) assert.equal(nativeCalls[0].transportLost, true);
                else assert.equal(nativeStoreCalls.at(-1).status, "unknown");
                assert.equal(proof.journal.capture.state, "pending");
                assert.equal(proof.status.generation.active, 1);
                assert.equal(published.length, 0);
                assert.equal(proof.outputKeys.filter(key => key.includes("/final/")).length, 1);
                const restart = async (fault, observer = { writable: true }) => {
                  await dispose();
                  disposal = undefined;
                  mf = boot(Number(base.port), fault, executionProbe, modules, joined, observer);
                  await mf.ready;
                  control = await mf.getR2Bucket("CONTROL", "receiver");
                  output = await mf.getR2Bucket("OUTPUT", "receiver");
                };
                const part = proof.journal.execution[15];
                const partBody = Buffer.from(part.body_hex, "hex");
                await restart("lose-stop-fence-ack");
                assert.equal(Buffer.from(await (await output.get(part.key)).arrayBuffer()).toString("hex"), part.body_hex);
                proof.wrongStop = await settleStop({ ...stopArgs, request_id: sha("foreign STOP") });
                assert.deepEqual(proof.wrongStop, { status: "rejected", reason: "stop_identity_or_capture" });
                if (interruptedSettlement || lostBucketAck) {
                  proof.interrupted = await settleStop();
                  assert.deepEqual(proof.interrupted, { status: "rejected",
                    reason: lostBucketAck ? "settlement_unverified" : "local_work_unsettled" });
                  if (lostBucketAck) {
                    proof.bucketAckLost = { persistedETag: part.etag, actual: stopTrace.find(event => event.op === "drop_ack") };
                    assert.notEqual(proof.bucketAckLost.actual.landedETag, null);
                  }
                  assert.deepEqual(await journal(), proof.journal);
                  assert.deepEqual(await lc("status"), proof.status);
                  assert.deepEqual(await releaseGeneration(), { ok: false, error: "capture_release_unsettled" });
                  assert.ok(await control.head(root + marker));
                  // An interrupted or lost-acknowledgement settlement mints no proof.
                  proof.stopAck = await lc("stopAck", {});
                  assert.deepEqual(proof.stopAck, { ok: true, trusted: false });
                  proof.receiverExit = await child.stop();
                  assert.ok(proof.receiverExit.confirmed && !proof.receiverExit.escalated);
                  results[mode] = proof;
                  return;
                }
                if (invalidSettlement) {
                  // These fixture-only mutations run on a separate execution from positive recovery.
                  await output.delete(part.key);
                  proof.absent = await settleStop();
                  await output.put(part.key, partBody, { customMetadata: { operation: sha("foreign operation") } });
                  proof.foreign = await settleStop();
                  await output.put(part.key, "wrong body", { customMetadata: { operation: part.operation_id } });
                  proof.changed = await settleStop();
                  for (const refusal of [proof.absent, proof.foreign, proof.changed]) {
                    assert.deepEqual(refusal, { status: "rejected", reason: "settlement_unverified" });
                  }
                  // Absent, foreign and changed objects mint no proof.
                  proof.stopAck = await lc("stopAck", {});
                  assert.deepEqual(proof.stopAck, { ok: true, trusted: false });
                  assert.deepEqual(await journal(), proof.journal);
                  assert.deepEqual(await lc("status"), proof.status);
                  assert.deepEqual(await releaseGeneration(), { ok: false, error: "capture_release_unsettled" });
                  assert.ok(await control.head(root + marker));
                  proof.receiverExit = await child.stop();
                  proof.reducerExit = await reducer.stop();
                  for (const exit of [proof.receiverExit, proof.reducerExit]) assert.ok(exit.confirmed && !exit.escalated);
                  results[mode] = proof;
                  return;
                }
                const snapshot = async bucket => Promise.all((await bucket.list()).objects.map(async ({ key }) => {
                  const object = await bucket.get(key);
                  return { key, etag: object.etag, metadata: object.customMetadata, sha256: sha(Buffer.from(await object.arrayBuffer())) };
                }));
                const traceSince = start => stopTrace.slice(start);
                const revision = sha("test opaque output revision").slice(0, 32);
                assert.notEqual(revision, part.etag);
                await restart("lose-stop-fence-ack", { writable: true, etagView: { key: part.key, etag: revision } });
                const controlBefore = await snapshot(control);
                const running = proof.journal.execution[5];
                const writableCAS = controlBefore.find(object => object.key === running.key);
                assert.equal(writableCAS.etag, running.etag);
                const viewStart = stopTrace.length;
                proof.etagMismatch = await settleStop();
                assert.deepEqual(proof.etagMismatch, { status: "rejected", reason: "settlement_unverified" });
                const viewTrace = traceSince(viewStart);
                const mismatch = viewTrace.find(event => event.op === "read_view");
                assert.deepEqual(mismatch, { target: "OUTPUT", op: "read_view", key: part.key, actualETag: part.etag,
                  etag: revision, sha256: sha(partBody), size: partBody.length, operation: part.operation_id });
                const bindingOnly = { target: "STORE_COORDINATOR", op: "binding", writable: true };
                assert.deepEqual(viewTrace.filter(event => event.target === "STORE_COORDINATOR"), [bindingOnly]);
                assert.ok(viewTrace.every(event => !["put", "delete", "cas", "create"].includes(event.op)));
                assert.deepEqual(await snapshot(control), controlBefore);
                assert.deepEqual(await journal(), proof.journal);
                assert.deepEqual(await lc("status"), proof.status);
                proof.etagEvidence = { persistedETag: part.etag, observed: mismatch,
                  trace: viewTrace, writableCAS, controlUnchanged: true };
                // An ETag mismatch mints no acknowledgement proof.
                proof.etagMismatchTrust = await lc("stopAck", {});
                assert.deepEqual(proof.etagMismatchTrust, { ok: true, trusted: false });

                await restart("lose-stop-fence-ack");
                const closeStart = stopTrace.length;
                proof.fenceAckLostReply = await settleStop();
                assert.deepEqual(proof.fenceAckLostReply, { status: "unknown", attempted: true });
                proof.fenceAckLost = await journal();
                const landings = traceSince(closeStart);
                const physicalWrites = landings.filter(event => event.op === "put");
                assert.deepEqual(landings.filter(event => event.target === "STORE_COORDINATOR"), [bindingOnly]);
                assert.equal(physicalWrites.length, 4);
                for (const [index, event] of physicalWrites.entries()) {
                  const row = proof.fenceAckLost.execution[16 + index];
                  assert.equal(event.target, "CONTROL");
                  assert.deepEqual(event.journal, { seq: row.seq, key: row.key, operation: row.operation_id,
                    condition: row.condition, state: "dispatched", attempted: 1, etag: null });
                  assert.equal(event.key, row.key);
                  assert.equal(event.operation, row.operation_id);
                  assert.deepEqual(event.onlyIf, row.op === "cas" ? { etagMatches: row.condition } : { etagDoesNotMatch: "*" });
                }
                proof.fencingTrace = landings;
                const unacknowledged = proof.fenceAckLost.execution.at(-1);
                const terminalObject = await control.get(unacknowledged.key);
                const fencedOnlyBody = Buffer.from(await terminalObject.arrayBuffer());
                assert.equal(fencedOnlyBody.toString("hex"), unacknowledged.body_hex);
                assert.equal(terminalObject.etag, unacknowledged.etag);
                assert.equal(terminalObject.customMetadata.operation, unacknowledged.operation_id);
                assert.equal(JSON.parse(fencedOnlyBody).state.Cancelled.fenced, true);
                proof.fencedOnly = { etag: terminalObject.etag, operation: unacknowledged.operation_id,
                  state: JSON.parse(fencedOnlyBody).state, lifecycle: await lc("status") };
                assert.deepEqual(proof.fenceAckLost.execution.map(row => row.state),
                  [...Array(19).fill("settled"), "dispatched"]);
                assert.equal((await lc("status")).publication.fenced, false);
                // A fence whose acknowledgement was lost mints no proof: nothing is trusted yet.
                proof.stopAckFenceAckLost = await lc("stopAck", {});
                assert.deepEqual(proof.stopAckFenceAckLost, { ok: true, trusted: false });
                assert.equal(proof.fenceAckLost.capture.state, "pending");
                assert.deepEqual(await releaseGeneration(), { ok: false, error: "capture_release_unsettled" });
                await restart("");
                const ackStart = stopTrace.length;
                const beforeAck = await snapshot(control);
                proof.ack = await settleStop();
                assert.ok(traceSince(ackStart).every(event => !["put", "delete", "cas", "create"].includes(event.op)));
                assert.deepEqual(await snapshot(control), beforeAck);
                assert.equal(proof.ack.status, "acknowledged", JSON.stringify(proof.ack));
                assert.deepEqual(proof.ack.stop, proof.stoppedStatus.stop);
                assert.deepEqual([proof.ack.local_drained, proof.ack.publication_fenced], [true, true]);
                assert.deepEqual(proof.ack.recovered, { key: part.key, etag: part.etag, operation_id: part.operation_id });
                proof.settled = await journal();
                const closure = proof.settled.execution.slice(16);
                assert.deepEqual(closure.map(row => [row.op, row.state, row.bucket_attempted]),
                  [["cas", "settled", 1], ["cas", "settled", 1], ["create", "settled", 1], ["cas", "settled", 1]]);
                const [decision, task, stage, terminal] = closure.map(row => JSON.parse(Buffer.from(row.body_hex, "hex")));
                assert.deepEqual(decision.state, { Cancelled: { at_ms: terminal.state.Cancelled.at_ms,
                  reason: `local COUNT STOP ${stopArgs.request_id}`, fenced: false } });
                assert.equal(task.closed, "Cancelled");
                assert.equal(task.winner, null);
                assert.equal(stage.closure, "Cancelled");
                assert.equal(stage.stage_id, "final");
                assert.equal(terminal.state.Cancelled.fenced, true);
                assert.deepEqual(terminal.stages, ["partial", "final"]);
                assert.equal(closure[3].condition, closure[0].etag);
                assert.deepEqual(proof.ack.terminal, { key: closure[3].key, etag: closure[3].etag, operation_id: closure[3].operation_id });
                for (const row of closure.slice(1)) {
                  const actual = await control.get(row.key);
                  assert.equal(actual.etag, row.etag);
                  assert.equal(actual.customMetadata.operation, row.operation_id);
                  assert.equal(Buffer.from(await actual.arrayBuffer()).toString("hex"), row.body_hex);
                }
                assert.equal(proof.settled.capture.state, "closed");
                proof.settledStatus = await lc("status");
                assert.equal(proof.settledStatus.publication.fenced, true);
                assert.equal(proof.settledStatus.provider.drained, false);
                assert.equal(proof.settledStatus.generation.active, 1);
                // The trusted settlement minted the proof for this exact STOP installation, generation and task.
                proof.stopAck = await lc("stopAck", {});
                assert.equal(proof.stopAck.trusted, true, JSON.stringify(proof.stopAck));
                assert.deepEqual([proof.stopAck.ack.epoch, proof.stopAck.ack.stop_request_id,
                  proof.stopAck.ack.stop_seq, proof.stopAck.ack.generation],
                [stopArgs.epoch, stopArgs.request_id, proof.ack.stop.seq, 1]);
                // Restart the lifecycle on the same persisted state: the exact proof is durable.
                await restart("");
                proof.stopAckAfterRestart = await lc("stopAck", {});
                assert.deepEqual(proof.stopAckAfterRestart, proof.stopAck);
                const ownerBeforeResume = await snapshot(control);
                const resumeStart = stopTrace.length;
                const resumeArgs = { epoch: stopArgs.epoch, stop_request_id: stopArgs.request_id,
                  evidence: { fence: true, drain: true } };
                const resume = await lc("resume", resumeArgs);
                assert.deepEqual(resume, { ok: false, error: "generation_active", generation: 1 });
                // A refused resume while the generation is held neither mints nor changes the proof.
                proof.stopAckAfterRefusedResume = await lc("stopAck", {});
                assert.deepEqual(proof.stopAckAfterRefusedResume, proof.stopAck);
                assert.deepEqual(traceSince(resumeStart), []);
                assert.deepEqual(await snapshot(control), ownerBeforeResume);
                assert.deepEqual(await journal(), proof.settled);
                assert.deepEqual(await lc("status"), proof.settledStatus);
                proof.resumeWhileHeld = { request: resumeArgs, response: resume, status: proof.settledStatus,
                  trace: traceSince(resumeStart), controlUnchanged: true };
                proof.releaseAfterFence = await releaseGeneration();
                assert.deepEqual(proof.releaseAfterFence, { ok: false, error: "capture_release_unsettled" });
                proof.markerReleaseAfterFence = await wire("remove", { key: marker });
                assert.deepEqual(proof.markerReleaseAfterFence, { status: "rejected", reason: "capture_release_unsettled" });
                assert.ok(await control.head(root + marker));
                assert.equal(await control.head(stopKey), null);
                const replayStart = stopTrace.length;
                const replayBefore = await lc("writeCount", {});
                assert.deepEqual(await settleStop(), proof.ack);
                // Replay is read-only: no SQLite mutation, no durability sync and no bucket call happen.
                proof.replay = { before: replayBefore, after: await lc("writeCount", {}), bucketTrace: traceSince(replayStart) };
                assert.deepEqual(proof.replay.after, proof.replay.before, "a replayed settle issues no SQLite mutation or sync");
                assert.deepEqual(proof.replay.bucketTrace, [], "a replayed settle issues no bucket call");
                // Replaying the acknowledgement writes no new proof and leaves the recorded one unchanged.
                proof.stopAckAfterReplay = await lc("stopAck", {});
                assert.deepEqual(proof.stopAckAfterReplay, proof.stopAck);
                assert.deepEqual(await query(), [409, "execution_used"]);
                assert.deepEqual(await journal(), proof.settled);
                assert.deepEqual((await output.list()).objects.map(object => object.key), proof.outputKeys);
                // Live drift after the acknowledgement fails closed. The shared contract proves the injected, refused
                // and restored states separately; test/count-stop-ack-adapter.test.mjs runs it without native binaries.
                assert.deepEqual(await journal(), proof.settled);
                proof.drift = await checkStopAckDrift({ lc, journal, settleStop: () => settleStop(),
                  bucketCalls: async () => stopTrace, stopAck: proof.stopAck, ack: proof.ack });
                assert.deepEqual(await journal(), proof.settled);
              } else if (stopBeforeNative || stopAtNative) {
                assert.deepEqual([http, result], [502, { error: "outcome_unknown" }]);
                assert.deepEqual(proof.journal, proof.atStop);
                assert.equal(proof.journal.capture.state, "pending");
                assert.equal(proof.journal.effects.length, 2);
                assert.ok(proof.journal.effects.every(row => row.state === "settled"));
                assert.equal(proof.status.generation.active, 1);
                assert.equal(proof.status.stop.installed, !storeStopAtNative);
                assert.equal(proof.status.publication.fenced, false);
                assert.equal(proof.status.provider.drained, false);
                assert.ok(await control.head(root + marker));
                assert.equal(published.length, 0);
                assert.equal(proof.outputKeys.length, 4);
                assert.ok(proof.outputKeys.every(key => !key.includes("/final/")));
                assert.deepEqual(await releaseGeneration(), { ok: false, error: "capture_release_unsettled" });
                const [dispatch] = proof.transport.filter(call => call.path === "/probe-native/v3/tasks");
                assert.equal(proof.transport.filter(call => call.path === "/probe-native/v3/tasks").length, 1);
                if (stopBeforeNative) {
                  assert.deepEqual([dispatch.status, dispatch.error], [403, "native_grant"]);
                  assert.deepEqual(nativeCalls, []);
                  assert.deepEqual(nativeStoreCalls, []);
                } else {
                  const denied = storeStopAtNative ? "stopped" : "stop_unknown";
                  assert.deepEqual([dispatch.status, dispatch.error], [503, denied]);
                  assert.equal(nativeCalls.length, 1);
                  assert.equal(nativeCalls[0].complete, true);
                  assert.deepEqual([nativeCalls[0].status, nativeCalls[0].result.error], [503, denied]);
                  assert.equal(nativeStoreCalls.length, 1);
                  assert.deepEqual(nativeStoreCalls[0], {
                    op: "get", key: "_ops/stop.json", task: nativeCalls[0].bodySha256, complete: true, http: 200,
                    status: storeStopAtNative ? "ok" : "rejected",
                    stop: storeStopAtNative ? { status: "ok", ...proof.fixtureStoreStop } :
                      { status: "rejected", reason: "lifecycle_stopped" },
                  });
                }
                assert.equal(await control.head(stopKey) !== null, storeStopAtNative);
              } else {
                assert.equal(http, 200, JSON.stringify(proof.response));
                assert.equal(responseHeaders["content-type"], "application/vnd.apache.arrow.stream");
                for (const [header, value] of Object.entries({ "snapshot-version": "0", "scan-bytes": "33316",
                  "snapshot-files": "1", "leaf-invocations": "1", "native-invocations": "1" })) {
                  assert.equal(responseHeaders["x-axon-" + header], value);
                }
                assert.equal(nativeCalls.length, 1);
                assert.equal(nativeCalls[0].status, 200);
                assert.ok(nativeCalls[0].result.outcome.Ok);
                assert.equal(proof.journal.exchange.native_task, nativeCalls[0].bodySha256);
                const executionRows = proof.journal.execution;
                const stops = nativeStoreCalls.filter(call => call.key === "_ops/stop.json");
                assert.equal(stops.length, 5);
                assert.ok(stops.every(call => call.op === "get" && call.status === "absent" && call.stop.status === "absent"));
                const nativeReads = proof.journal.exchangeReads.filter(read => read.role === "native");
                const inputKeys = [13, 11, 10, 9].map(index => executionRows[index].key);
                assert.deepEqual(nativeReads.map(read => read.key), inputKeys);
                const polled = ["get", "_ops/stop.json", "absent"];
                assert.deepEqual(nativeStoreCalls.map(call => [call.op, call.key, call.status]), [
                  polled, polled, ...inputKeys.map(key => ["get", key.slice(root.length), "ok"]),
                  ...executionRows.slice(15, 18).flatMap(row => [polled, ["create", row.key.slice(root.length), "created"]]),
                ]);
                assert.ok(nativeStoreCalls.every(call => call.complete && call.http === 200 && call.task === nativeCalls[0].bodySha256));
                assert.ok(nativeReads.every(read => read.state === "complete" && read.returned === read.requested));
                assert.equal(proof.journal.capture.state, "closed");
                assert.equal(proof.journal.execution.length, 21);
                assert.ok(proof.journal.execution.every(row => row.state === "settled" && row.bucket_attempted === 1));
                assert.deepEqual(proof.journal.effects.map(row => [row.op, row.state]),
                  [["create", "settled"], ["create", "settled"], ["remove", "settled"], ["cas", "settled"]]);
                assert.equal(proof.status.generation.active, null);
                assert.equal(await control.head(root + marker), null);
                assert.equal(published.length, 1);
                assert.equal(published[0].op, "cas");
                assert.equal(published[0].condition, proof.journal.execution[5].etag);
                await writeFile(join(exchangeReceipts, "result.arrow"), result);
                for (const name of [log0, log1, parquet, "new-data.parquet"]) {
                  await mkdir(join(exchangeReceipts, "fixture", "_delta_log"), { recursive: true });
                  await writeFile(join(exchangeReceipts, "fixture", name), await readFile(join(profile.source_directory, name)));
                }
              }
              proof.receiverExit = await child.stop();
              proof.reducerExit = await reducer.stop();
              for (const exit of [proof.receiverExit, proof.reducerExit]) assert.ok(exit.confirmed && !exit.escalated);
              results[mode] = proof;
            } finally {
              proof.lastJournal = await journal().catch(() => null);
              proof.lastTransport = probeRelay.calls.map(({ path, status, reply }) => ({ path, status, reply }));
              await writeFile(join(exchangeReceipts, mode + ".json"), JSON.stringify(proof, null, 2));
            }
            return;
          }
          if (joined) {
            const claimKey = root + `_ops/count-read-v1/${execution}`;
            const successfulLeaf = mode === "capture-joined-leaf";
            const lost = mode === "capture-joined-attempt-lost";
            const stageKey = root + `x/${execution}/_control/${execution}/partial/_stage.json`;
            const replayEffect = async (row, allowSecret = true) => {
              const { op, key, body_hex, condition } = row;
              return wire(op, { key: key.slice(root.length), body_hex, ...(op === "cas" && { etag: condition }) },
                { "x-axon-count-execution-nonce": probeRelay.nonce,
                  ...(allowSecret && { "x-leaf-shared-secret": taskSecret }) });
            };
            const abandon = () => wire("capture_abandon", { ...captureIdentity, nonce: probeRelay.nonce });
            const checkHeld = async () => {
              assert.deepEqual(await abandon(), successfulLeaf
                ? { status: "rejected", reason: "capture_already_granted" } : { status: "stopped" });
              assert.deepEqual(await releaseGeneration(), { ok: false, error: "capture_release_unsettled" });
              assert.deepEqual(await wire("capture_release", { ...captureIdentity, nonce: probeRelay.nonce }),
                successfulLeaf ? { status: "unknown", attempted: true } : { status: "stopped" });
            };
            let atStop = null;
            let claimInterleave = null;
            if (successfulLeaf) {
              await waitUntil(() => held.includes("/claim-before-put"));
              const before = await journal();
              const claim = before.execution.at(-1);
              assert.deepEqual([claim.key, claim.state, claim.bucket_attempted], [claimKey, "prepared", 0]);
              const { path, headers, body } = probeRelay.leafRequest;
              const competing = await fetch(new URL(path, base), {
                method: "POST", headers, body, signal: AbortSignal.timeout(2000),
              });
              const refusal = await competing.json();
              assert.deepEqual([competing.status, refusal.error], [403, "count_attempt_unavailable"]);
              await checkHeld();
              assert.deepEqual(await journal(), before);
              assert.equal(await output.head(claimKey), null);
              assert.deepEqual(events, []);
              assert.equal((await lc("status")).stop.installed, false);
              claimInterleave = { claim, duplicateStatus: competing.status, tableReads: events.length };
              release();
            } else {
              const barrierKey = lost ? "/attempt-ack" : "/stage-before-put";
              await waitUntil(() => held.includes(barrierKey));
              atStop = await journal();
              const last = atStop.execution.at(-1);
              assert.deepEqual(await abandon(), { status: "rejected", reason: "capture_already_granted" });
              assert.deepEqual(await journal(), atStop);
              assert.deepEqual([last.state, last.bucket_attempted], lost ? ["dispatched", 1] : ["prepared", 0]);
              const object = await control.get(last.key);
              if (lost) {
                assert.equal(last.op, "cas");
                assert.match(last.key, /partial\/[^/]+\/_fence\.json$/);
                assert.equal(object.customMetadata.operation, last.operation_id);
                assert.equal(Buffer.from(await object.arrayBuffer()).toString("hex"), last.body_hex);
                assert.equal(JSON.parse(Buffer.from(last.body_hex, "hex")).fence, 1);
                assert.deepEqual(await replayEffect(last), { status: "unknown", attempted: true });
                assert.deepEqual(await journal(), atStop);
              } else {
                assert.equal(last.key, stageKey);
                assert.equal(object, null);
              }
              assert.equal((await lc("installStop", { epoch: 1, request_id: sha(mode) })).ok, true);
              release();
            }
            const result = await pending;
            const beforeRestart = await journal();
            const status = await lc("status");
            const reservation = await control.get(physical);
            const reservationBody = await reservation.text();
            assert.equal(sha(reservationBody), captureIdentity.receipt_sha256);
            const capture = JSON.parse(beforeRestart.capture.identity);
            assert.equal(capture.owner, markerOwner);
            assert.equal(capture.reservation, reservation.customMetadata.operation);
            const allocation = JSON.parse(reservationBody);
            assert.deepEqual([allocation.planning_read_bytes, allocation.leaf_read_bytes, allocation.reserved_table_read_bytes],
              [16384, 16932, 33316]);
            assert.deepEqual(result, [502, { error: "outcome_unknown" }], JSON.stringify({ beforeRestart, events, calls: probeRelay.calls.map(({ path, status, reply }) => ({ path, status, reply })) }));
            assert.equal(status.stop.installed, !successfulLeaf);
            assert.equal(status.publication.fenced, false);
            assert.equal(status.provider.drained, false);
            if (!successfulLeaf) assert.equal(status.stop.request_id, sha(mode));
            assert.equal(status.generation.active, 1);
            assert.equal(await control.head(stopKey), null);
            const expected = successfulLeaf
              ? [["create", "settled", 1], ["create", "settled", 1], ["cas", "settled", 1],
                  ["create", "settled", 1], ["create", "settled", 1], ["cas", "settled", 1],
                  ["create", "settled", 1], ["cas", "settled", 1], ["create", "settled", 1]]
              : lost
                ? [["create", "settled", 1], ["create", "settled", 1], ["cas", "settled", 1],
                    ["create", "settled", 1], ["create", "settled", 1], ["cas", "settled", 1],
                    ["create", "settled", 1], ["cas", "dispatched", 1]]
                : [["create", "settled", 1], ["create", "refused", 0]];
            assert.deepEqual(beforeRestart.execution.map(row => [row.op, row.state, row.bucket_attempted]),
              expected, JSON.stringify({ beforeRestart, events, calls: probeRelay.calls.map(({ path, status, reply }) => ({ path, status, reply })) }));
            for (const row of beforeRestart.execution) {
              assert.equal(row.identity, beforeRestart.capture.identity);
              const bodyDigest = sha(Buffer.from(row.body_hex, "hex"));
              assert.equal(row.operation_id, sha(JSON.stringify(["count-joined-dispatch-v1", row.identity,
                probeRelay.nonce, row.seq, row.key, row.op, row.condition, bodyDigest])));
            }
            const submitted = beforeRestart.execution;
            if (successfulLeaf || lost) {
              for (const [index, previous] of [[2, 0], [5, 2], [7, 3]]) {
                assert.equal(submitted[index].key, submitted[previous].key);
                assert.equal(submitted[index].condition, submitted[previous].etag);
              }
            }
            const last = submitted.at(-1);
            const leafCalls = probeRelay.calls.filter(call => call.path === "/probe-leaf/v3/count");
            assert.equal(leafCalls.length, successfulLeaf ? 1 : 0);
            let duplicateLeaf;
            if (successfulLeaf) {
              const [leaf] = leafCalls;
              const task = JSON.parse(leaf.body);
              const partial = JSON.parse(Buffer.from(beforeRestart.execution[1].body_hex, "hex"));
              const final = JSON.parse(Buffer.from(beforeRestart.execution[4].body_hex, "hex"));
              assert.deepEqual([partial.limits.max_bytes, final.limits.max_bytes], [65536, 4096]);
              assert.deepEqual([task.identity.fence, task.identity.invocation_id, task.deadline_at_ms], [1, "f1-i1", captureDeadline]);
              const hash = sha(leaf.body);
              assert.equal(beforeRestart.dispatch.task_sha256, hash);
              assert.equal(beforeRestart.dispatch.attempt_operation, beforeRestart.execution[7].operation_id);
              const claim = await output.get(claimKey);
              assert.equal(claim.customMetadata.operation, last.operation_id);
              assert.equal(await claim.text(), `${hash}:16932`);
              assert.deepEqual(events.slice(0, 2), tableFixture.map(({ key, requested, bytes }) =>
                ({ path: "/table", key, range: { offset: 0, length: requested },
                  requested, returned: bytes, status: "complete" })));
              assert.equal(events.length, 3, JSON.stringify(events));
              const wasm = events[2];
              assert.equal(wasm.path, "/wasm");
              assert.equal(wasm.status, 200);
              assert.ok(JSON.parse(wasm.metrics).wasm_memory_bytes > 0);
              const leafResult = JSON.parse(wasm.body);
              assert.equal(leafResult.identity.execution_id, execution);
              assert.equal(leafResult.outcome.Err.kind, "Io");
              assert.ok(leafResult.outcome.Err.message.includes(beforeRestart.dispatch.refused_key));
              assert.match(leafResult.outcome.Err.message, /aggregate_state_part_create_requires_authority/);
              assert.match(beforeRestart.dispatch.refused_key, /00000000000000000000\.aggstate$/);
              assert.ok(beforeRestart.dispatch.refused_bytes > 0);
              assert.match(beforeRestart.dispatch.refused_sha256, /^[0-9a-f]{64}$/);
              assert.deepEqual((await output.list()).objects.map(o => o.key), [claimKey]);
              duplicateLeaf = { path: leaf.path, body: leaf.body, headers: leaf.headers };
            } else {
              assert.deepEqual(events, []);
              assert.deepEqual((await output.list()).objects, []);
            }
            assert.equal(probeRelay.calls.filter(call => call.path === "/probe-native/v3/tasks").length, 0);
            assert.equal((await read(slot)).text, markerOwner);
            assert.equal((await read(marker)).observed, "present");
            assert.deepEqual((await replayEffect(beforeRestart.execution[0], false)).reason, "execution_transport");
            await checkHeld();
            await dispose();
            disposal = undefined;
            mf = boot(Number(new URL(base).port), "", true, modules, false);
            await mf.ready;
            const disabledReplay = await replayEffect(submitted[0]);
            assert.deepEqual(disabledReplay, { status: "rejected", reason: "execution_profile_changed" });
            assert.deepEqual(await abandon(), successfulLeaf
              ? { status: "rejected", reason: "execution_profile_changed" } : { status: "stopped" });
            assert.deepEqual(await releaseGeneration(), { ok: false, error: "capture_release_unsettled" });
            assert.deepEqual(await lc("status"), status);
            assert.equal((await read(slot)).text, markerOwner);
            assert.equal((await read(marker)).observed, "present");
            await dispose();
            mf = boot(Number(new URL(base).port), "");
            disposal = undefined;
            await mf.ready;
            control = await mf.getR2Bucket("CONTROL", "receiver");
            output = await mf.getR2Bucket("OUTPUT", "receiver");
            const replay = await replayEffect(beforeRestart.execution[successfulLeaf ? 7 : beforeRestart.execution.length - 1]);
            assert.equal(replay.status, successfulLeaf ? "rejected" : "stopped");
            assert.deepEqual(await query(), [409, "execution_used"]);
            if (duplicateLeaf) {
              const forged = await fetch(new URL(duplicateLeaf.path, base), {
                method: "POST", headers: { ...duplicateLeaf.headers, "x-axon-count-signature-v1": "0".repeat(64) },
                body: duplicateLeaf.body,
              });
              assert.equal(forged.status, 401);
              const duplicate = await fetch(new URL(duplicateLeaf.path, base), {
                method: "POST", headers: duplicateLeaf.headers, body: duplicateLeaf.body,
              });
              assert.equal(duplicate.status, 403);
              assert.equal((await duplicate.json()).error, "count_attempt_unavailable");
              assert.equal(events.length, 3);
            }
            const finalJournal = await journal();
            assert.deepEqual(finalJournal, beforeRestart);
            assert.deepEqual(await lc("status"), status);
            await checkHeld();
            const landed = await control.head(lost ? last.key : stageKey);
            assert.equal(landed?.customMetadata.operation, lost ? last.operation_id :
              successfulLeaf ? beforeRestart.execution[1].operation_id : undefined);
            await finish({ short, result, allocation, atStop, claimInterleave, disabledReplay, status, finalJournal, replay, events,
              leafCalls: leafCalls.map(call => ({ path: call.path, status: call.status, taskSha256: sha(call.body) })),
              transport: await evidence(), nativeArrivals: 0 }, true);
            return;
          }
          if (legacyCapture || legacyExecution) {
            const stopped = mode === "capture-legacy-stop";
            if (holdLegacyGrant) {
              await waitUntil(() => held.includes("/capture-ack"));
              if (stopped) assert.equal((await lc("installStop", { epoch: 1, request_id: sha("legacy STOP") })).ok, true);
            }
            if (!holdLegacyGrant) await pending;
            const oldJournal = await journal();
            const { identity, state, nonce: omittedNonce } = oldJournal.capture;
            const oldGrant = { identity, state };
            assert.equal(Object.hasOwn(oldJournal.capture, "probe"), false);
            assert.equal(oldGrant.state, "pending");
            if (legacyExecution) assert.equal(omittedNonce, probeRelay.nonce);
            const grant = { ...captureIdentity, nonce: probeRelay.nonce };
            const oldStatus = await lc("status");
            const oldSlot = await read(slot);
            const oldMarker = await read(marker);
            assert.equal(oldStatus.stop.installed, stopped);
            assert.equal(oldStatus.generation.active, 1);
            assert.equal(oldSlot.text, markerOwner);
            assert.equal(oldMarker.observed, "present");
            if (legacyExecution) {
              assert.deepEqual(oldJournal.execution.map(row => [row.state, row.bucket_attempted]),
                legacyEmpty ? [] : [["settled", 1], ["settled", 1], ["dispatched", 1]]);
            }

            assert.deepEqual(await pending, [502, { error: "outcome_unknown" }]);
            if (holdLegacyGrant) {
              // The old actor never received its grant and exited before any recovery call.
              assert.equal((await phases()).some(call => call.op === "capture_check"), false);
            }
            const restart = async probeEnabled => {
              await dispose();
              release();
              disposal = undefined;
              mf = boot(Number(new URL(base).port), "", probeEnabled);
              assert.equal(new URL(await mf.ready).href, new URL(base).href);
              control = await mf.getR2Bucket("CONTROL", "receiver");
              output = await mf.getR2Bucket("OUTPUT", "receiver");
              const migrated = await journal();
              assert.deepEqual(migrated.capture, { ...oldGrant, probe: Number(legacyExecution) });
              assert.deepEqual(migrated.effects, oldJournal.effects);
              assert.deepEqual(await lc("status"), oldStatus);
              assert.deepEqual(await read(slot), oldSlot);
              assert.deepEqual(await read(marker), oldMarker);
              assert.deepEqual(await releaseGeneration(), { ok: false, error: "capture_release_unsettled" });
              return migrated;
            };
            const mismatchBoot = await restart(legacyCapture);
            const denial = stopped ? { status: "stopped" } : { status: "rejected", reason: "execution_probe_disabled" };
            for (const op of ["capture_finish", "capture_release", "capture_abandon"]) {
              assert.deepEqual(await wire(op, grant), denial);
            }
            if (legacyCapture) {
              assert.deepEqual(mismatchBoot.execution, []);
              assert.deepEqual(await wire("create", { key: `x/${execution}/_control/${execution}/_execution.json`,
                body_hex: "7b7d" }, { "x-axon-count-execution-nonce": grant.nonce }),
              { status: "rejected", reason: "execution_grant" });
            }
            const matchingBoot = await restart(legacyExecution);
            assert.deepEqual(await wire("capture_release", grant), stopped ? denial : { status: "unknown", attempted: true });
            if (legacyExecution) {
              assert.deepEqual(matchingBoot.execution, oldJournal.execution);
              assert.equal(matchingBoot.probe.proven, 0);
              assert.equal((await wire("capture_prove", grant)).status, "unknown");
              assert.equal((await wire("capture_finish", grant)).status, "unknown");
              assert.equal((await lc("status")).generation.active, 1);
            } else if (!stopped) {
              assert.equal((await wire("capture_finish", grant)).status, "ok");
              assert.equal((await wire("capture_release", grant)).status, "ok");
              assert.equal((await lc("status")).generation.active, null);
              assert.equal((await read(slot)).text, `released:${markerOwner}`);
              assert.deepEqual(await read(marker), { observed: "absent" });
            } else {
              assert.deepEqual(await wire("capture_finish", grant), denial);
              assert.equal((await lc("status")).generation.active, 1);
            }
            await finish({ short, legacyCommit: legacyCapture ? legacyCaptureCommit : legacyExecutionCommit,
              oldGrant, oldStatus, mismatchBoot, matchingBoot, status: await lc("status") }, staged);
            return;
          }
          if (executionProbe) {
            const record = `x/${execution}/_control/${execution}/_execution.json`;
            const stage = `x/${execution}/_control/${execution}/partial/_stage.json`;
            const states = async () => (await journal()).execution.map(row => [row.op, row.state, row.bucket_attempted]);
            const getRecord = async () => JSON.parse((await read(record)).text);
            const settle = [
              ["create", "settled", 1], ["cas", "settled", 1], ["cas", "settled", 1],
            ];
            if (mode === "capture-execution-dispatch" || mode === "capture-execution-output") {
              await waitUntil(() => held.includes("/stage-reply"));
              if (mode === "capture-execution-dispatch") {
                for (const path of ["/probe-leaf/v3/count", "/probe-native/v3/tasks"]) {
                  const denied = await fetch(new URL(path, probeRelay.endpoint), { method: "POST", body: "{}" });
                  assert.equal(denied.status, 403);
                  assert.equal((await denied.json()).reason, "execution_dispatch_prohibited");
                }
              } else {
                const denied = await wire("create", { key: `x/${execution}/${execution}/part`, body_hex: "00" },
                  { "x-axon-count-execution-nonce": probeRelay.nonce });
                assert.equal(denied.reason, "execution_key_or_role");
              }
              release();
            }
            if (mode === "capture-execution-stop") {
              await waitUntil(() => held.length === 1);
              assert.deepEqual(held, ["/close-before-cas"]);
              assert.deepEqual(await states(), [...settle.slice(0, 2), ["cas", "prepared", 0]]);
              assert.equal((await getRecord()).state.Cancelled.fenced, false);
              const installed = await lc("installStop", { epoch: 1, request_id: sha("execution CAS STOP") });
              assert.equal(installed.ok, true);
              assert.deepEqual(await releaseGeneration(), { ok: false, error: "capture_release_unsettled" });
              assert.equal((await read(slot)).text, markerOwner);
              release();
            }
            const result = await pending;
            const beforeRestart = await journal();
            const transport = await evidence();
            assert.equal(Object.hasOwn(beforeRestart.capture, "nonce"), false);
            assert.ok(!JSON.stringify({ beforeRestart, transport }).includes(probeRelay.nonce));
            const grant = { ...captureIdentity, nonce: probeRelay.nonce };
            if (executionNegative) {
              assert.deepEqual(result, [502, { error: "outcome_unknown" }]);
              assert.equal(beforeRestart.probe.proven, 0);
              assert.equal(beforeRestart.capture.state, "pending");
              assert.equal((await lc("status")).generation.active, 1);
              assert.equal((await read(slot)).text, markerOwner);
              assert.equal((await read(marker)).observed, "present");
              assert.deepEqual(await read(stage), { observed: "absent" });
              assert.equal((await wire("capture_finish", grant)).status, "unknown");
              assert.equal((await wire("capture_release", grant)).status, "unknown");
              assert.equal((await wire("capture_abandon", grant)).reason, "capture_already_granted");
              assert.deepEqual(await releaseGeneration(), { ok: false, error: "capture_release_unsettled" });
              assert.deepEqual(await query(), [409, "execution_used"]);
              if (mode === "capture-execution-transport") {
                // Expiry of an unresolved grant does not authorize cleanup.
                await delay(Math.max(0, captureDeadline - Date.now() + 10));
                assert.equal((await wire("capture_finish", grant)).status, "unknown");
                assert.equal((await wire("capture_release", grant)).status, "unknown");
                assert.equal((await wire("capture_abandon", grant)).reason, "capture_already_granted");
              }
              assert.deepEqual(await journal(), beforeRestart);
              await finish({ short, result, beforeRestart, status: await lc("status"), transport }, staged);
              return;
            }
            const stageCalls = transport.storeCalls.filter(call => call.key === stage);
            assert.deepEqual(stageCalls, [{ op: "create", key: stage,
              status: "rejected", reason: "durable_authority_required" }]);
            assert.deepEqual(await read(stage), { observed: "absent" });
            assert.equal((await read(record)).provenance,
              beforeRestart.execution[mode === "capture-execution-stop" ? 1 : 2].operation_id);
            assert.ok(beforeRestart.execution.every(effect =>
              effect.identity === beforeRestart.capture.identity && effect.key === root + record));
            assert.deepEqual(beforeRestart.execution.map(row => row.condition),
              ["*", beforeRestart.execution[0].etag, beforeRestart.execution[1].etag]);
            const closed = await getRecord();
            assert.equal(closed.execution_id, execution);
            assert.equal(closed.deadline_at_ms, captureDeadline);
            assert.deepEqual(closed.stages, []);
            assert.equal(closed.state.Cancelled.fenced, mode !== "capture-execution-stop");
            const before = await lc("status");
            if (mode === "capture-execution-refusal") {
              assert.deepEqual(await states(), settle);
              assert.equal(before.generation.active, null);
              assert.equal((await read(slot)).text, `released:${markerOwner}`);
              assert.deepEqual(await read(marker), { observed: "absent" });
              assert.deepEqual([result[0], result[1].error], [503, "qualification_capture_settled"]);
              assert.deepEqual(result[1].capture.execution_refusal,
                { key: root + stage, reason: "durable_authority_required" });
              assert.ok(result[1].capture.planning_read_bytes <= 16384);
              assert.deepEqual(await query(), [409, "execution_used"]);
              assert.deepEqual(await journal(), beforeRestart);
            } else {
              const stopped = mode === "capture-execution-stop";
              assert.deepEqual(result, [502, { error: "outcome_unknown" }]);
              assert.deepEqual(await states(), [...settle.slice(0, 2), stopped
                ? ["cas", "refused", 0] : ["cas", "dispatched", 1]]);
              assert.equal(before.stop.installed, stopped);
              assert.equal(before.publication.fenced, false);
              assert.equal(before.generation.active, 1);
              assert.equal((await read(slot)).text, markerOwner);
              assert.equal((await read(marker)).observed, "present");
              if (!stopped) {
                const replayHeaders = { "x-axon-count-execution-nonce": probeRelay.nonce };
                const [open, , close] = beforeRestart.execution;
                assert.equal((await wire("create", { key: record, body_hex: open.body_hex },
                  replayHeaders)).reason, "execution_transition");
                assert.equal((await wire("cas", { key: record, body_hex: close.body_hex, etag: close.condition },
                  replayHeaders)).reason, "execution_transition");
                assert.deepEqual(await query(), [409, "execution_used"]);
                assert.deepEqual(await journal(), beforeRestart);
              }
              await dispose();
              disposal = undefined;
              if (!stopped) {
                mf = boot(Number(new URL(base).port), "", false);
                assert.equal(new URL(await mf.ready).href, new URL(base).href);
                for (const op of ["capture_finish", "capture_release", "capture_abandon"]) {
                  assert.deepEqual(await wire(op, grant), { status: "rejected", reason: "execution_probe_disabled" });
                }
                assert.equal((await read(slot)).text, markerOwner);
                assert.equal((await lc("status")).generation.active, 1);
                await dispose();
                disposal = undefined;
              }
              mf = boot(Number(new URL(base).port), "");
              assert.equal(new URL(await mf.ready).href, new URL(base).href);
              control = await mf.getR2Bucket("CONTROL", "receiver");
              output = await mf.getR2Bucket("OUTPUT", "receiver");
              assert.deepEqual(await journal(), beforeRestart);
              assert.deepEqual(await getRecord(), closed);
              assert.deepEqual(await lc("status"), before);
              if (stopped) {
                assert.deepEqual(await wire("capture_finish", grant), { status: "stopped" });
                assert.deepEqual(await wire("capture_release", grant), { status: "stopped" });
                assert.equal((await read(slot)).text, markerOwner);
              } else {
                assert.equal((await wire("capture_finish", grant)).status, "ok");
                assert.equal((await wire("capture_release", grant)).status, "ok");
                assert.deepEqual(await states(), settle);
                assert.equal((await lc("status")).generation.active, null);
                assert.equal((await read(slot)).text, `released:${markerOwner}`);
                assert.deepEqual(await read(marker), { observed: "absent" });
              }
            }
            const finalJournal = await journal();
            const status = await lc("status");
            await finish({ short, result, beforeRestart, before, finalJournal, status, closed, transport }, staged);
            return;
          }
          if (mode.endsWith("stop-restart")) {
            const finishHeld = mode === "capture-finish-stop-restart";
            await waitUntil(() => held.length === 1);
            assert.deepEqual(held, [finishHeld ? "/finish-ack" : "/capture-ack"]);
            const audited = await journal();
            assert.equal(audited.capture.state, finishHeld ? "closed" : "pending");
            assert.deepEqual(audited.effects.map(row => row.state), ["settled", "settled"]);
            const markerBefore = await read(marker);
            const slotBefore = await read(slot);
            assert.equal(markerBefore.observed, "present");
            assert.equal(slotBefore.text, markerOwner);
            const foreignGrant = { ...captureIdentity, nonce: "a".repeat(32) };
            assert.deepEqual(await wire("capture_begin", foreignGrant), { status: "rejected", reason: "capture_already_granted" });
            assert.deepEqual(await wire("capture_finish", foreignGrant), { status: "rejected", reason: "capture_grant_mismatch" });
            const installed = await lc("installStop", { epoch: 1, request_id: sha("capture ack stop") });
            assert.equal(installed.ok, true);
            const timedOut = await pending;
            assert.deepEqual(timedOut, [502, { error: "outcome_unknown" }]);
            const status = await lc("status");
            assert.equal(status.stop.installed, true);
            assert.deepEqual(status.publication, { fenced: false });
            assert.deepEqual(status.provider, { drained: false });
            assert.equal(status.generation.active, 1);
            const transport = await evidence();
            assert.equal(transport.admissionDispatches, 1);
            const beforeRestart = await phases();
            assert.equal(beforeRestart.some(call => call.op === "capture_check"), finishHeld);
            await dispose();
            release();
            disposal = undefined;
            mf = boot(Number(new URL(base).port), "");
            assert.equal(new URL(await mf.ready).href, new URL(base).href);
            control = await mf.getR2Bucket("CONTROL", "receiver");
            output = await mf.getR2Bucket("OUTPUT", "receiver");
            assert.deepEqual(await journal(), audited);
            assert.deepEqual(await lc("status"), status);
            assert.deepEqual(await wire("capture_begin", foreignGrant), { status: "stopped" });
            assert.deepEqual(await wire("capture_finish", foreignGrant), { status: "stopped" });
            assert.deepEqual(await wire("capture_release", foreignGrant), { status: "stopped" });
            assert.deepEqual(await wire("remove", { key: marker }), { status: "rejected", reason: "capture_release_unsettled" });
            assert.deepEqual(await releaseGeneration(), { ok: false, error: "capture_release_unsettled" });
            assert.deepEqual(await read(marker), markerBefore);
            assert.deepEqual(await read(slot), slotBefore);
            assert.equal((await evidence()).admissionDispatches, 0);
            await finish({ short, timedOut, audited, status, transport, installed, markerBefore, slotBefore }, staged);
            return;
          }

          if (mode === "capture-marker-replaced" || mode === "capture-deadline-close") {
            await waitUntil(() => held.length === 1);
            assert.deepEqual(held, ["/capture-check"]);
            assert.equal((await journal()).capture.state, "pending");
            assert.equal((await read(slot)).text, markerOwner);
            if (mode === "capture-marker-replaced") {
              await control.put(root + marker, "foreign marker");
              release();
              const result = await pending;
              assert.deepEqual(result, [502, { error: "outcome_unknown" }]);
              assert.equal((await read(marker)).text, "foreign marker");
              assert.equal((await read(slot)).text, markerOwner);
              const audited = await journal();
              assert.equal(audited.capture.state, "pending");
              assert.deepEqual(audited.effects.map(row => row.state), ["settled", "settled"]);
              const trace = await phases();
              assert.ok(trace.some(call => call.op === "capture_check" && call.reason === "marker_snapshot_changed"));
              assert.equal((await lc("status")).generation.active, 1);
              await finish({ short, result, audited, trace, transport: await evidence() }, true);
              return;
            }
          }

          const result = await pending;
          if (mode === "capture-finish-unresolved") {
            assert.deepEqual(result, [502, { error: "outcome_unknown" }]);
            const audited = await journal();
            assert.equal(audited.capture.state, "pending");
            assert.deepEqual(audited.effects.map(row => row.state), ["settled", "settled"]);
            assert.equal((await read(marker)).observed, "present");
            assert.equal((await read(slot)).text, markerOwner);
            const status = await lc("status");
            assert.equal(status.generation.active, 1);
            const trace = await phases();
            assert.deepEqual(trace.filter(call => call.op === "capture_finish").map(call => call.status),
              ["lost_before_authority", "lost_before_authority"]);
            assert.deepEqual(trace.filter(call => call.op === "capture_release").map(call => call.status),
              ["unknown", "unknown"]);
            await finish({ short, result, audited, status, trace, transport: await evidence() }, true);
            return;
          }
          const expected = {
            "capture-tampered": [409, "snapshot_mismatch"],
            "capture-begin-refused": refused,
            "capture-deadline-close": [502, "outcome_unknown"],
            "capture-plan-cap": [413, "read_limit_exceeded"],
            "capture-plan-rejected": [502, "execution_failed"],
          }[mode] ?? [503, "qualification_capture_settled"];
          assert.deepEqual([result[0], result[1].error], expected);
          if (result[1].capture) {
            const capture = result[1].capture;
            assert.deepEqual(capture.snapshot, { delta_version: 0, file_count: 1,
              sha256: binding.active_snapshot_sha256, manifest_sha256: manifestSha });
            assert.deepEqual([capture.reserved_table_read_bytes, capture.planned_leaf_tasks, capture.planned_reducer_tasks],
              [cap, 1, 1]);
            assert.ok(capture.planning_read_bytes >= sourceBytes[0].length + sourceBytes[1].length);
            assert.ok(capture.planning_read_bytes <= 16384);
          }
          if (mode === "capture-deadline-close") {
            // The handler timed out while the post-freeze marker observation was held.
            // The actor must still finish and release, without waiting for that late check.
            const settleBy = performance.now() + 3000;
            while ((await lc("status")).generation.active !== null) {
              assert.ok(performance.now() < settleBy, "cleanup did not release the generation after deadline");
              await delay(10);
            }
            release();
          }
          const audited = await journal();
          const beginRefused = mode === "capture-begin-refused";
          assert.equal(audited.capture.state, beginRefused ? "refused" : "closed");
          const { scope: grantScope, epoch, generation: grantGeneration, execution: grantExecution,
            owner: grantOwner, reservation, marker: markerOperation, slot_etag: slotEtag, ...pin } =
            JSON.parse(audited.capture.identity);
          assert.deepEqual(pin, captureIdentity);
          assert.deepEqual([grantScope, epoch, grantGeneration, grantExecution, grantOwner],
            [scope, 1, 1, execution, markerOwner]);
          assert.match(reservation, /^[0-9a-f]{64}$/);
          assert.equal(markerOperation, audited.effects[1].operation_id);
          assert.equal(slotEtag, audited.effects[0].etag);
          assert.deepEqual(audited.effects.map(row => row.state), Array(4).fill("settled"));
          const status = await lc("status");
          assert.equal(status.generation.active, null);
          assert.deepEqual(await read(marker), { observed: "absent" });
          const slotAfter = await read(slot);
          assert.equal(slotAfter.text, `released:${markerOwner}`);
          const trace = await phases();
          if (beginRefused) assert.deepEqual(trace.map(call => call.op), ["capture_begin", "capture_release"]);
          if (mode === "capture-finish-ack-lost") {
            assert.deepEqual(trace.filter(call => call.op === "capture_finish").map(call => call.status), ["ok", "ok"]);
          }
          if (mode === "capture-plan-cap" || planRejected) {
            assert.equal(trace.filter(call => call.op === "capture_check" && call.status === "ok").length, 2);
          }
          if (mode === "capture-deadline-close") {
            assert.ok(trace.some(call => call.op === "capture_finish" && call.at_ms >= captureDeadline));
            assert.equal(trace.filter(call => call.op === "capture_check" && call.status === "ok").length, 1);
          }
          const replay = mode === "capture-deadline-close" ? null : await query();
          if (replay) assert.deepEqual(replay, [409, "execution_used"]);
          assert.deepEqual(await journal(), audited);
          assert.equal((await evidence()).admissionDispatches, 1); // Single authority reservation PUT, no task dispatch.
          await finish({ short, result, replay, audited, status, slotAfter, trace, transport: await evidence() }, staged);
          return;
        }
        await checkReleaseClosed();
        if (mode === "marker-collision") {
          const foreign = "foreign generation marker";
          await control.put(root + marker, foreign);
          const queryResult = await query();
          assert.deepEqual(queryResult, [502, "outcome_unknown"]);
          const audited = await journal();
          const [acquire, install] = audited.effects;
          assert.deepEqual(audited.effects.map(({ op, state }) => [op, state]),
            [["create", "settled"], ["create", "pending"]]);
          assert.equal(install.observed_hex, null);
          assert.equal(audited.operations.length, 1);
          const [operation] = audited.operations;
          assertMarkerPayload(install, operation);
          assert.equal(operation.state, "pending");
          assert.deepEqual(audited.collisions, [{ operation_id: operation.operation_id, object_key: outputRoot + marker }]);
          assert.deepEqual(await wire("create", { key: marker, body_hex: install.body_hex }),
            { status: "rejected", reason: "effect_already_recorded" });
          assert.deepEqual(await wire("cas", { key: marker, etag: acquire.etag, body_hex: install.body_hex }),
            { status: "rejected", reason: "out_of_scope" });
          await checkReleaseClosed();
          const markerAfter = await read(marker);
          const slotAfter = await read(slot);
          assert.equal(markerAfter.text, foreign);
          assert.deepEqual([slotAfter.text, slotAfter.etag], [markerOwner, acquire.etag]);
          assert.deepEqual(await journal(), audited);
          await finish({ short, queryResult, scope, markerOwner, audited, markerAfter, slotAfter });
          return;
        }
        if (mode === "marker-release") {
          const queryResult = await query();
          assert.deepEqual(queryResult, [503, "qualification_admission_settled"]);
          const audited = await journal();
          assert.deepEqual(audited.collisions, []);
          const [acquire, install, remove, releaseSlot] = audited.effects;
          assert.deepEqual(audited.effects.map(({ seq, op, key, condition, state }) => [seq, op, key, condition, state]), [
            [1, "create", root + slot, "*", "settled"],
            [2, "create", root + marker, "*", "settled"],
            [3, "remove", root + marker, null, "settled"],
            [4, "cas", root + slot, acquire.etag, "settled"],
          ]);
          assert.equal(Buffer.from(acquire.body_hex, "hex").toString(), markerOwner);
          assert.equal(install.observed_hex, install.body_hex);
          assert.equal(Buffer.from(releaseSlot.body_hex, "hex").toString(), `released:${markerOwner}`);
          assert.deepEqual(audited.operations.map(row => [row.action, row.state, JSON.parse(row.result)]),
            ["marker_create", "marker_remove"].map(action => [action, "settled",
              { action, record: audited.operations[0].record_sha256 }]));
          assert.equal(install.operation_id, audited.operations[0].operation_id);
          assert.equal(remove.operation_id, audited.operations[1].operation_id);
          assert.equal(releaseSlot.operation_id, remove.operation_id);
          for (const operation of audited.operations) assertMarkerPayload(install, operation);
          const markerAfter = await read(marker);
          const slotAfter = await read(slot);
          assert.deepEqual(markerAfter, { observed: "absent" });
          assert.deepEqual([slotAfter.text, slotAfter.etag], [`released:${markerOwner}`, releaseSlot.etag]);
          const beforeRelease = await lc("status");
          assert.deepEqual(beforeRelease.operations, { pending: 0, blocked: 0, settled: 3 });
          assert.equal(beforeRelease.generation.active, 1);
          assert.deepEqual(await releaseGeneration(), { ok: true, released: 1 });
          const afterRelease = await lc("status");
          assert.equal(afterRelease.generation.active, null);
          const transport = await evidence();
          assert.deepEqual(transport.storeCalls.slice(createOps.length).map(({ op, key }) => [op, key]), [
            ["get", `_ops/running/${execution}`], ["binding", null], ["create", slot],
            ["binding", null], ["create", marker], ["get", slot], ["binding", null], ["remove", marker],
            ["binding", null], ["cas", slot],
          ]);
          assert.deepEqual((await control.list()).objects.map(x => x.key).sort(), [physical, root + slot].sort());
          await finish({ short, queryResult, scope, markerOwner, transport, audited, markerAfter, slotAfter, beforeRelease, afterRelease });
          return;
        }

        const pending = query(cap, Date.now() + 3000);
        await waitUntil(() => held.length === 1);
        assert.deepEqual(held, ["/marker-ack"]);
        const beforeStop = await journal();
        const [acquire, install] = beforeStop.effects;
        assert.deepEqual(beforeStop.effects.map(x => [x.op, x.state]), [["create", "settled"], ["create", "pending"]]);
        assert.equal(beforeStop.operations.length, 1);
        assert.equal(beforeStop.operations[0].state, "pending");
        const markerText = assertMarkerPayload(install, beforeStop.operations[0]);
        const markerRead = await read(marker);
        const slotRead = await read(slot);
        assert.equal(markerRead.text, markerText);
        assert.deepEqual([slotRead.text, slotRead.etag], [markerOwner, acquire.etag]);
        assert.equal((await lc("installStop", { epoch: 1, request_id: sha("marker ack stop") })).ok, true);
        await checkReleaseClosed();
        const timedOut = await pending;
        assert.deepEqual(timedOut, [502, "outcome_unknown"]);
        const stopBeforeRestart = await lc("status");
        assert.deepEqual(stopBeforeRestart.operations, { pending: 1, settled: 1, blocked: 0 });
        assert.equal(stopBeforeRestart.stop.installed, true);
        assert.equal(stopBeforeRestart.publication.fenced, false);
        assert.equal(stopBeforeRestart.provider.drained, false);
        // Kill Workerd with the acknowledgement still held. The replacement opens the same SQLite and R2.
        const beforeRestartTransport = await evidence();
        await dispose();
        release();
        disposal = undefined;
        mf = boot(Number(new URL(base).port), "");
        assert.equal(new URL(await mf.ready).href, new URL(base).href);
        control = await mf.getR2Bucket("CONTROL", "receiver");
        output = await mf.getR2Bucket("OUTPUT", "receiver");
        assert.deepEqual(await journal(), beforeStop);
        assert.deepEqual(await lc("status"), stopBeforeRestart);
        await checkReleaseClosed();
        const replayArgs = { key: marker, body_hex: install.body_hex };
        assert.deepEqual(await wire("create", replayArgs, { "x-axon-count-marker-owner": owner }),
          { status: "rejected", reason: "scope_mismatch" });
        assert.deepEqual(await wire("create", replayArgs), { status: "rejected", reason: "effect_already_recorded" });
        assert.deepEqual(await wire("remove", { key: marker }), { status: "rejected", reason: "prior_effect_unsettled" });
        assert.deepEqual(await wire("cas", { key: slot, etag: acquire.etag,
          body_hex: Buffer.from(`released:${markerOwner}`).toString("hex") }),
        { status: "rejected", reason: "prior_effect_unsettled" });
        const retry = await query(cap, Date.now() + 8000);
        assert.deepEqual(retry, [503, "stopped"]);
        await checkReleaseClosed();
        const afterRestart = await journal();
        assert.deepEqual(afterRestart, beforeStop);
        assert.deepEqual(await lc("status"), stopBeforeRestart);
        assert.deepEqual(await read(marker), markerRead);
        assert.deepEqual(await read(slot), slotRead);
        assert.deepEqual((await control.list()).objects.map(x => x.key).sort(), [physical, root + marker, root + slot].sort());
        await finish({ short, timedOut, retry, scope, markerOwner, beforeStop, markerRead, slotRead,
          stopBeforeRestart, beforeRestartTransport, afterRestart, afterRestartTransport: await evidence() });
        return;
      }
      if (mode === "default") {
        const short = await query(cap - 1, Date.now() + 8000);
        assert.deepEqual(short, [413, "read_limit_exceeded"]);
        assert.deepEqual(s3.calls, []);
        const ordinary = await query(cap, Date.now() + 8000);
        assert.deepEqual(ordinary, [409, "snapshot_mismatch"]);
        assert.deepEqual(s3.calls.map(({ method, target, condition }) => [method, target, condition]), [
          ["GET", `/control/${stopKey}`, null], ["PUT", `/control/${physical}`, "*"],
        ]);
        assert.equal(JSON.parse(s3.calls[1].body).profile_sha256, profileSha);
        assert.equal(JSON.parse(s3.calls[1].body).reserved_table_read_bytes, cap);
        assert.deepEqual(await evidence(), empty);
        await finish({ short, ordinary, directS3: s3.calls, scoped: empty });
        return;
      }
      if (mode === "refusals") {
        const cases = [];
        for (const [name, mutation, reason, ops, expected] of refusals) {
          relay.mutation = mutation;
          const start = await evidence();
          const from = relay.replies.length;
          const response = await query(cap, Date.now() + 8000);
          assert.deepEqual(response, expected, name);
          const end = await evidence();
          const replies = relay.replies.slice(from);
          const arrivals = end.arrivals.slice(start.arrivals.length);
          assert.deepEqual(replies.map(r => r.op), reason ? ["binding", "get", "create"] : ["binding"], name);
          assert.equal(arrivals.length, replies.length, name);
          assert.ok(replies.every(r => r.http === 200), name);
          if (reason) assert.deepEqual(replies.at(-1).reply, { status: "rejected", reason }, name);
          else assert.deepEqual(replies[0].reply, { status: "bound", role: "coordinator", root,
            execution_id: execution, ...mutation.bound }, name);
          const storeCalls = end.storeCalls.slice(start.storeCalls.length);
          assert.deepEqual(storeCalls.map(call => call.op), ops, name);
          assert.deepEqual({ admissions: end.admissions, counts: end.counts, admissionDispatches: end.admissionDispatches },
            { admissions: [], counts: noWrites, admissionDispatches: 0 }, name);
          assert.deepEqual(await admin("/r2/get", { key: physical }), { observed: "absent" }, name);
          cases.push({ name, response, replies, arrivals, storeCalls, counts: end.counts, admissionDispatches: end.admissionDispatches });
        }
        await finish({ cases });
        return;
      }
      if (mode.endsWith("-timeout")) {
        const effectful = mode === "create-timeout";
        const pending = query(cap, Date.now() + (effectful ? 1200 : 2400));
        await waitUntil(() => held.length === 1);
        const response = await pending;
        assert.deepEqual(response, effectful ? [502, "outcome_unknown"] : [504, "deadline_exceeded"]);
        const timedOut = await evidence();
        assert.equal(timedOut.arrivals.length, effectful ? 3 : 1);
        assert.deepEqual(timedOut.storeCalls.map(call => call.op), effectful ? createOps : ["binding"]);
        assert.deepEqual(timedOut.counts, noWrites);
        assert.equal(timedOut.admissionDispatches, Number(effectful));
        assert.deepEqual(timedOut.admissions, []);
        const timedOutLifecycle = await lc("status");
        assert.deepEqual(timedOutLifecycle.operations, { pending: Number(effectful), settled: 0, blocked: 0 });
        assert.deepEqual(await admin("/r2/get", { key: physical }), { observed: "absent" });
        release();
        if (!effectful) {
          assert.deepEqual(held, ["/preflight"]);
          await finish({ response, timedOut, timedOutLifecycle, held });
          return;
        }
        let landed;
        const settleBy = performance.now() + 3000;
        do {
          landed = await evidence();
          if (landed.admissions.length) break;
          assert.ok(performance.now() < settleBy, "the held create must finish after native timeout");
          await delay(10);
        } while (true);
        const [claim] = landed.admissions;
        const readback = await admin("/r2/get", { key: physical });
        assert.deepEqual([claim.status, readback.provenance, readback.text],
          ["settled", claim.boundary.operation_id, claim.body]);
        const replay = await query(cap, Date.now() + 8000);
        assert.deepEqual(replay, [409, "execution_used"]);
        const after = await evidence();
        assert.equal(after.arrivals.length, 6);
        assert.deepEqual(after.storeCalls.map(call => call.op), [...createOps, ...createOps]);
        assert.equal(after.admissions[1].reason, "duplicate_action");
        assert.equal(after.admissionDispatches, 1);
        assert.deepEqual(after.counts, { puts: 1, deletes: 0 });
        assert.deepEqual(held, ["/dispatch"]);
        assert.deepEqual(await admin("/r2/get", { key: physical }), readback);
        await finish({ response, timedOut, timedOutLifecycle, landed, replay, after, readback, held });
        return;
      }
      const queries = {};
      let beforeAdmission;
      if (mode === "normal") {
        for (const path of ["/admit", "/r2/put-if-absent"]) {
          const response = await mf.dispatchFetch(new URL(path, base), { method: "POST", body: "{}" });
          assert.equal(response.status, 404, path);
          await response.arrayBuffer();
        }
        queries.short = await query(cap - 1);
        assert.deepEqual(queries.short, [413, "read_limit_exceeded"]);
        queries.expired = await query(cap, Date.now() - 1);
        assert.deepEqual(queries.expired, [504, "deadline_exceeded"]);
        beforeAdmission = await evidence();
        assert.deepEqual(beforeAdmission, empty);
        assert.deepEqual(s3.calls, []);
        assert.equal(spies.total(), 0);
      }

      queries.first = await query();
      assert.deepEqual(queries.first, {
        normal: [503, "qualification_admission_settled"], collision: [409, "execution_used"],
        "store-stop": [503, "stopped"], "lifecycle-stop": [503, "stopped"], "lost-ack": [502, "outcome_unknown"],
      }[mode]);
      const first = await evidence();
      const storeStop = mode === "store-stop";
      assert.equal(first.arrivals.length, storeStop ? 2 : 3);
      assert.deepEqual(first.storeCalls.map(call => call.op), storeStop ? preflightOps : createOps);
      assert.equal(first.storeCalls[2].key, key);
      const puts = ["normal", "collision", "lost-ack"].includes(mode) ? 1 : 0;
      assert.deepEqual(first.counts, { puts, deletes: 0 });
      assert.equal(first.admissionDispatches, puts);
      const [admission] = first.admissions;
      const readback = await admin("/r2/get", { key: physical });
      if (puts) {
        assert.deepEqual(JSON.parse(admission.body), {
          profile_sha256: profileSha, deadline_at_ms: deadline, reserved_table_read_bytes: cap,
          planning_read_bytes: 16384, leaf_read_bytes: cap - 16384,
        });
        assert.equal(admission.boundary.object_key, physical);
        assert.equal(admission.boundary.record_sha256, sha(admission.body));
        assert.equal(admission.boundary.state, "pending");
        assert.equal(admission.boundary.collision, false);
      }
      if (mode === "normal" || mode === "lost-ack") {
        assert.equal(readback.text, admission.body);
        assert.equal(readback.provenance, admission.boundary.operation_id);
        if (mode === "normal") assert.deepEqual(admission.receipt, {
          key: physical, sha256: sha(admission.body), bytes: readback.size, etag: readback.etag,
        });
        else assert.deepEqual([admission.status, admission.stage, admission.state], ["crashed", "after-put", "pending"]);
      } else if (mode === "collision") {
        assert.deepEqual([admission.status, admission.recorded, readback.text, readback.provenance],
          ["collision", true, "foreign receipt", null]);
      } else {
        assert.deepEqual(readback, { observed: "absent" });
      }

      queries.replay = await query();
      assert.deepEqual(queries.replay, mode === "normal" ? [409, "execution_used"] :
        mode === "collision" ? [502, "outcome_unknown"] : queries.first);
      const after = await evidence();
      assert.equal(after.arrivals.length, storeStop ? 4 : 6);
      assert.deepEqual(after.counts, { puts, deletes: 0 });
      assert.equal(after.admissionDispatches, puts);
      assert.deepEqual(after.storeCalls.slice(first.storeCalls.length).map(call => call.op), storeStop ? preflightOps : createOps);
      if (!storeStop) assert.equal(after.admissions.length, 2);
      if (puts) assert.equal(after.admissions[1].status, "tracked");
      assert.deepEqual(await admin("/r2/get", { key: physical }), readback);
      const lifecycle = await lc("status");
      assert.deepEqual(lifecycle.operations, {
        settled: Number(mode === "normal"), blocked: Number(mode === "collision"), pending: Number(mode === "lost-ack"),
      });
      const controlKeys = (await control.list()).objects.map(object => object.key);
      assert.deepEqual(controlKeys, puts ? [physical] : storeStop ? [stopKey] : []);
      let markerOffRead;
      if (mode === "normal") {
        // In marker-off mode every GET reaches the byte-pinned STOP-only fixture, even a refused key.
        const response = await mf.dispatchFetch(endpoint, {
          method: "POST", headers: { "x-axon-count-root": root, "x-axon-count-execution": execution,
            "x-axon-count-owner": owner },
          body: JSON.stringify({ op: "get", args: { key: `_ops/owners/${execution}` } }),
        });
        markerOffRead = { status: response.status, cacheControl: response.headers.get("cache-control"),
          contentType: response.headers.get("content-type"), body: await response.text() };
        assert.deepEqual(markerOffRead, { status: 400, cacheControl: "no-store", contentType: null, body: "" });
        assert.deepEqual(await evidence(), { ...after, arrivals: [...after.arrivals, "POST"] });
      }
      await finish({ queries, beforeAdmission, first, after, readback, lifecycle, markerOffRead });
    });
  }
  assert.equal(Object.keys(results).length, modes.length);
  if (receiptPath) await writeFile(receiptPath, JSON.stringify({
    node: process.version, miniflare: require("miniflare/package.json").version, workerd: require("workerd/package.json").version,
    executableSha256, defaultExecutableSha256, provenance, sourceInputs, runtimeSources, leafInputs,
    ...(reducerBin && { reducerExecutableSha256: sha(await readFile(reducerBin)) }),
    joinedFixture: { manifest, tableUri: joinedBinding.table_uri, activeSnapshot: binding.active_snapshot_sha256,
      v1LogSha256: sha(v1), v1DataSha256: manifest[1].sha256 },
    manifest, role: "coordinator", root, owner, markerOwner: markerOwnerPin, execution, cap, results,
    controlBucket, outputRoot,
  }, null, 2) + "\n");
});
