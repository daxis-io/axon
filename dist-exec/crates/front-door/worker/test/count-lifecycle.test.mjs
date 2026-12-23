// Unregistered COUNT lifecycle DO, run under the pinned workerd (Miniflare) with SQLite storage.
// The test-only Worker entry below is appended to the module source; it is never deployed.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtemp, readdir, readFile, rm } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

// Dependency resolution follows CI: `npm ci` in scan-leaf-worker, then `node --test` here.
const require = createRequire(process.env.AXON_COUNT_RUNTIME_PACKAGE ??
  new URL("../../../scan-leaf-worker/package.json", import.meta.url));
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");

const source = await readFile(new URL("../src/count-lifecycle.js", import.meta.url), "utf8");
// Checked independently against Rust mark_running/unmark_running by object-commit/tests/ops.rs.
const [GOLDEN_MARKER_URI, GOLDEN_SLOT_URI, GOLDEN_BODY] = (await readFile(new URL(
  "../../../object-commit/tests/support/running-marker-v1.txt", import.meta.url), "utf8")).split("\n");
const scope = "scope-a";
const digest = (ch) => ch.repeat(64);
const idFor = (n) => n.toString(16).padStart(64, "0");
const EXEC = digest("c");
const ROOT = "r2://axon-dist-bench-exchange/bench/";
const OWNER = "r" + "a".repeat(32);
const markerBinding = { role: "coordinator", scope, root: ROOT, execution_id: EXEC, owner: OWNER };
const RECORD = digest("e");
const RECORD2 = digest("f");
const STOP1 = digest("1");
const STOP2 = digest("2");
const STOP3 = digest("3");
// Mirrors MAX_RETAINED_OPERATIONS in src/count-lifecycle.js.
const RETAINED_CAP = 16;

// Test-only verifier. It checks each evidence binding against the persisted context the DO passes in,
// so evidence for another epoch, generation, operation, STOP install or scope is not accepted.
const harness = `
const holds = new Map();
const hold = (key) => {
  let h = holds.get(key);
  if (!h) {
    h = { entered: false, open: false };
    holds.set(key, h);
  }
  return h;
};
const pause = () => new Promise((resolve) => setTimeout(resolve, 5));
const waitForRelease = async (key) => {
  const h = hold(key);
  h.entered = true;
  while (!h.open) await pause();
};
let fixtureRevision = 0;
let nextMarkerRead;
const readBytes = async (bucket, key, maxBytes) => {
  const object = await bucket.get(key.slice(key.indexOf("/", "r2://".length) + 1));
  if (object === null) return null;
  if (object.size > maxBytes) throw new Error("oversized marker evidence");
  return new Uint8Array(await object.arrayBuffer());
};
const canonical = (value) => JSON.stringify(Object.fromEntries(
  Object.entries(value).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))));
const digestHex = async (value) => {
  const bytes = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(canonical(value)));
  return [...new Uint8Array(bytes)].map((b) => b.toString(16).padStart(2, "0")).join("");
};
export class TestLifecycle extends CountLifecycle {
  static markerStorage = (env) => ({
    binding: env.TEST_MARKER_BINDING,
    async readSnapshot({ markerKey, ownerKey, removing, maxBytes }) {
      const fault = nextMarkerRead;
      nextMarkerRead = undefined;
      const revision = fixtureRevision;
      if (revision % 2) return null;
      // All fixture writes are bracketed by revision changes. Even a completed write between
      // the two reads invalidates the pair. The pin bucket is populated only from a prior read.
      const ownerSlot = await readBytes(env.MARKER_CONTROL, ownerKey, maxBytes);
      if (fault === "mid-pair") await waitForRelease(fault);
      if (fault === "unavailable") throw new Error("marker read unavailable");
      const marker = await readBytes(env.MARKER_CONTROL, markerKey, maxBytes);
      const pinnedMarker = removing ? await readBytes(env.MARKER_PINS, markerKey, maxBytes) : null;
      if (fixtureRevision !== revision) return null;
      if (fault?.startsWith("snapshot-")) await waitForRelease(fault);
      return { ownerSlot, marker, pinnedMarker };
    },
  });
  static verifier = {
    async settle(context, evidence) {
      if (evidence.binding !== await digestHex(context)) return null;
      // Snapshots are frozen: a strict-mode assignment throws, and Reflect.set reports false.
      if (evidence.tamper === "throw") context.epoch = 99;
      if (evidence.tamper === "reflect") Reflect.set(context, "operation_id", "0".repeat(64));
      if (evidence.hold) {
        const h = hold(evidence.hold);
        h.entered = true;
        while (!h.open) await pause();
      }
      if (evidence.observe === "settled") {
        return { outcome: "settled", result: { action: context.action, record: context.record_sha256 } };
      }
      if (evidence.observe === "ambiguous") return { outcome: "ambiguous" };
      if (evidence.observe === "absent") return { outcome: "absent" };
      if (evidence.observe === "throw") throw new Error("verifier unavailable");
      return null;
    },
    async resume(identity, evidence) {
      if (evidence.binding !== await digestHex(identity)) return null;
      if (evidence.hold) {
        const h = hold(evidence.hold);
        h.entered = true;
        while (!h.open) await pause();
      }
      if (evidence.observe === "throw") throw new Error("verifier unavailable");
      if (evidence.tamper === "throw") identity.stop_seq = 9;
      if (evidence.tamper === "reflect") Reflect.set(identity, "stop_seq", 9);
      return { publicationFenced: evidence.fence === true, providerDrained: evidence.drain === true };
    },
  };
}
export class ClosedLifecycle extends CountLifecycle {}
const METHODS = new Set(["status", "installStop", "acquireGeneration", "releaseGeneration",
  "registerOperation", "settleOperation", "resume"]);
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/binding") {
      return Response.json({ binding: await digestHex(await request.json()) });
    }
    if (url.pathname === "/await") {
      const h = hold(url.searchParams.get("key"));
      while (!h.entered) await pause();
      return Response.json({ ok: true });
    }
    if (url.pathname === "/release") {
      hold(url.searchParams.get("key")).open = true;
      return Response.json({ ok: true });
    }
    if (url.pathname === "/marker-control") {
      if (url.searchParams.has("advance")) fixtureRevision++;
      else nextMarkerRead = url.searchParams.get("fault");
      return Response.json({ ok: true });
    }
    const [, ns, name, method] = url.pathname.split("/");
    if (request.method !== "POST" || !METHODS.has(method) || !["lifecycle", "closed"].includes(ns)) {
      return Response.json({ error: "not_found" }, { status: 404 });
    }
    const args = await request.json();
    const stub = (ns === "closed" ? env.CLOSED : env.LIFECYCLE).getByName(name);
    return Response.json(await stub[method](args));
  },
};`;

async function boot(persistRoot, bindings) {
  return new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false },
    resourcePersistencePath: persistRoot,
    workers: [{
      name: "lifecycle", modules: true, compatibilityDate: "2026-11-01",
      script: source + harness,
      bindings: { TEST_MARKER_BINDING: markerBinding, ...bindings },
      r2Buckets: ["MARKER_CONTROL", "MARKER_PINS"],
      durableObjects: {
        LIFECYCLE: { className: "TestLifecycle", useSQLite: true },
        CLOSED: { className: "ClosedLifecycle", useSQLite: true },
      },
    }],
  }));
}

// Each session owns a temp directory under the platform temp root and removes it when the test ends.
async function session(t, bindings = { COUNT_LIFECYCLE_SCOPE: scope }) {
  const dir = await mkdtemp(join(tmpdir(), "count-lifecycle-"));
  const box = { bindings, mf: await boot(dir, bindings) };
  t.after(async () => {
    await box.mf.dispose();
    await rm(dir, { recursive: true, force: true });
  });
  return {
    dir,
    get mf() { return box.mf; },
    async restart(bindings = box.bindings) {
      await box.mf.dispose();
      box.bindings = bindings;
      box.mf = await boot(dir, bindings);
      return box.mf;
    },
  };
}

async function call(mf, method, args = {}, { ns = "lifecycle", name = scope } = {}) {
  const response = await mf.dispatchFetch(`http://lifecycle.invalid/${ns}/${name}/${method}`, {
    method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(args),
  });
  return response.json();
}

const bindingOf = async (mf, context) => (await (await mf.dispatchFetch("http://lifecycle.invalid/binding", {
  method: "POST", body: JSON.stringify(context),
})).json()).binding;

// Typed operations. Same-execution create and remove differ by action and operation_id.
const recordKey = (execution) => `r2://axon-dist-bench-exchange/count/${execution}/record.json`;
const markerKey = (execution) => `${ROOT}_ops/running/${execution}~${OWNER}`;
const localKey = (uri) => uri.slice(uri.indexOf("/", "r2://".length) + 1);
const SLOT_KEY = localKey(GOLDEN_SLOT_URI);
const MARKER_KEY = localKey(GOLDEN_MARKER_URI);
const markerBody = (overrides) => JSON.stringify({ ...JSON.parse(GOLDEN_BODY), ...overrides });
const operation = ({ id, action = "publish", execution = EXEC, key, record = RECORD, bytes = 1024 }) => ({
  operation_id: id,
  action,
  execution_id: execution,
  key: key ?? (action === "publish" ? recordKey(execution) : markerKey(execution)),
  record_sha256: record,
  bytes,
});
const operationContext = (op, epoch, generation, sc = scope) => ({
  scope: sc, epoch, generation, operation_id: op.operation_id, action: op.action,
  execution_id: op.execution_id, object_key: op.key, record_sha256: op.record_sha256, bytes: op.bytes,
});
const markerOperation = (id, action, body = GOLDEN_BODY, overrides = {}) => ({
  ...operation({ id: idFor(id), action, key: GOLDEN_MARKER_URI, record: createHash("sha256").update(body).digest("hex"),
    bytes: Buffer.byteLength(body) }), ...overrides,
});
const testControl = (mf, route, query) => mf.dispatchFetch(`http://lifecycle.invalid/${route}?${query}`);
async function writeMarkerFixture(mf, { marker, slot, pin = false }) {
  const control = await mf.getR2Bucket("MARKER_CONTROL", "lifecycle");
  const pins = await mf.getR2Bucket("MARKER_PINS", "lifecycle");
  await testControl(mf, "marker-control", "advance");
  try {
    if (pin) {
      assert.equal(await pins.head(MARKER_KEY), null, "the fixture pin is immutable");
      const observed = await control.get(MARKER_KEY);
      assert.ok(observed, "the pin requires an existing marker");
      assert.equal(await (await control.get(SLOT_KEY)).text(), OWNER, "the fixture pins under the live owner");
      await pins.put(MARKER_KEY, await observed.arrayBuffer());
    }
    if (marker === null) await control.delete(MARKER_KEY);
    else if (marker !== undefined) await control.put(MARKER_KEY, marker);
    if (slot === null) await control.delete(SLOT_KEY);
    else if (slot !== undefined) await control.put(SLOT_KEY, slot);
  } finally {
    await testControl(mf, "marker-control", "advance");
  }
}
const settleMarker = (mf, operation, generation = 1, evidence) =>
  call(mf, "settleOperation", { epoch: 1, generation, operation, evidence });
const markerResult = (op) => ({ action: op.action, record: op.record_sha256 });
const resumeContext = (epoch, stopRequestId, stopSeq, attemptSeq, sc = scope) => ({
  scope: sc, epoch, stop_request_id: stopRequestId, stop_seq: stopSeq, attempt_seq: attemptSeq,
});

// The test is the caller. A provider mutation is "dispatched" only on disposition "dispatch".
const provider = () => ({ calls: [] });
async function submit(mf, fake, epoch, generation, op) {
  const reply = await call(mf, "registerOperation", { epoch, generation, operation: op });
  if (reply.disposition === "dispatch") fake.calls.push(op.operation_id);
  return reply;
}
async function settle(mf, op, epoch, generation, observe, extra = {}) {
  const binding = await bindingOf(mf, operationContext(op, epoch, generation));
  return call(mf, "settleOperation", { epoch, generation, operation: op, evidence: { observe, binding, ...extra } });
}
// The attempt sequence is predicted from status when not given. Concurrent callers must pass it.
async function resume(mf, epoch, stopRequestId, stopSeq, evidence = {}, attemptSeq) {
  const seq = attemptSeq ?? (await call(mf, "status", {})).resume.attempt_seq + 1;
  const binding = await bindingOf(mf, resumeContext(epoch, stopRequestId, stopSeq, seq));
  return call(mf, "resume", { epoch, stop_request_id: stopRequestId, evidence: { binding, ...evidence } });
}

test("only the COUNT CONTROL authority imports the lifecycle module, and no config binds it", async () => {
  const worker = new URL("../", import.meta.url);
  const sources = (await readdir(new URL("src/", worker)))
    .filter(name => name.endsWith(".js") && !["count-lifecycle.js", "count-control-authority.js"].includes(name))
    .map(name => new URL(`src/${name}`, worker));
  const configs = (await readdir(worker)).filter(name => name.endsWith(".toml")).map(name => new URL(name, worker));
  configs.push(new URL("tools/private-bridge/wrangler.toml", worker));
  for (const path of [...sources, ...configs]) {
    assert.doesNotMatch(await readFile(path, "utf8"), /count-lifecycle|CountLifecycle/, path.pathname);
  }
  // The one importer holds the lifecycle privately: it never exports or extends it as its own object.
  const authority = await readFile(new URL("src/count-control-authority.js", worker), "utf8");
  assert.deepEqual(authority.match(/^export .*/gm), ["export const STOP_READ_WAIT_MS = 750; // the wait of the existing stopStatus contract in lib.js",
    "export function controlConfig(env) {", "export class CountControlAuthority extends DurableObject {"]);
});

test("STOP-first: a registration after STOP makes zero provider calls", async (t) => {
  const s = await session(t);
  const fake = provider();
  assert.equal((await call(s.mf, "acquireGeneration", { epoch: 1 })).generation, 1);
  const stop = await call(s.mf, "installStop", { epoch: 1, request_id: STOP1 });
  assert.deepEqual([stop.ok, stop.replayed, stop.request_id], [true, false, STOP1]);
  assert.deepEqual(await submit(s.mf, fake, 1, 1, operation({ id: idFor(1) })), { ok: false, error: "stopped" });
  assert.deepEqual(fake.calls, []);
  assert.equal((await call(s.mf, "installStop", { epoch: 1, request_id: STOP1 })).replayed, true);
  assert.equal((await call(s.mf, "installStop", { epoch: 1, request_id: STOP2 })).error, "stop_conflict");
  const status = await call(s.mf, "status", {});
  assert.deepEqual(status.stop, { installed: true, epoch: 1, request_id: STOP1, seq: 1 });
  assert.deepEqual([status.publication, status.provider], [{ fenced: false }, { drained: false }]);
  assert.deepEqual(await call(s.mf, "releaseGeneration", { epoch: 1, generation: 1 }), { ok: true, released: 1 });
});

test("intent-first: STOP stays pending across restart; replay tracks without dispatch", async (t) => {
  const s = await session(t);
  const fake = provider();
  const op = operation({ id: idFor(11) });
  await call(s.mf, "acquireGeneration", { epoch: 1 });
  assert.equal((await submit(s.mf, fake, 1, 1, op)).disposition, "dispatch");
  await call(s.mf, "installStop", { epoch: 1, request_id: STOP1 });

  await s.restart();
  assert.deepEqual((await call(s.mf, "status", {})).operations, { pending: 1, blocked: 0, settled: 0 });
  assert.deepEqual(await submit(s.mf, fake, 1, 1, op),
    { ok: true, disposition: "tracked", state: "pending", reason: null, result: null });
  assert.deepEqual(fake.calls, [op.operation_id]);

  assert.deepEqual(await call(s.mf, "releaseGeneration", { epoch: 1, generation: 1 }),
    { ok: false, error: "unresolved_operations", unresolved: 1 });
  assert.equal((await call(s.mf, "acquireGeneration", { epoch: 1 })).error, "stopped");
  assert.deepEqual(await resume(s.mf, 1, STOP1, 1, { fence: true, drain: true }),
    { ok: false, error: "generation_active", generation: 1 });

  assert.equal((await settle(s.mf, op, 1, 1, "ambiguous")).state, "blocked");
  assert.equal((await settle(s.mf, op, 1, 1, "absent")).reason, "absent");
  assert.deepEqual(await settle(s.mf, op, 1, 1, "settled"),
    { ok: true, disposition: "settled", state: "settled", result: { action: "publish", record: RECORD } });
  await s.restart();
  assert.deepEqual(await submit(s.mf, fake, 1, 1, op),
    { ok: true, disposition: "tracked", state: "settled", reason: null, result: { action: "publish", record: RECORD } });
  assert.deepEqual(fake.calls, [op.operation_id], "dispatched exactly once");
  assert.deepEqual(await call(s.mf, "releaseGeneration", { epoch: 1, generation: 1 }), { ok: true, released: 1 });
});

// Regression: same execution, same generation, a create and then a remove. The remove gets a positive
// reply and settles only itself. The create stays unresolved, so release is refused and the generation
// stays held before and after restart.
test("same-execution same-generation create and remove: a positive remove leaves the create holding the generation", async (t) => {
  const s = await session(t);
  const fake = provider();
  const create = markerOperation(101, "marker_create");
  const remove = markerOperation(102, "marker_remove");
  assert.equal((await call(s.mf, "acquireGeneration", { epoch: 1 })).generation, 1);
  assert.equal((await submit(s.mf, fake, 1, 1, create)).disposition, "dispatch");
  assert.equal((await submit(s.mf, fake, 1, 1, remove)).disposition, "dispatch");
  assert.equal(create.execution_id, remove.execution_id);
  assert.equal(create.key, remove.key);

  // Duplicates of either attempt, and a new operation with the same action identity, never dispatch.
  assert.equal((await submit(s.mf, fake, 1, 1, create)).disposition, "tracked");
  assert.equal((await submit(s.mf, fake, 1, 1, operation({ id: idFor(103), action: "marker_create" }))).error,
    "duplicate_action");
  assert.deepEqual(fake.calls, [create.operation_id, remove.operation_id]);

  await writeMarkerFixture(s.mf, { marker: GOLDEN_BODY, slot: OWNER });
  await writeMarkerFixture(s.mf, { pin: true, marker: null, slot: `released:${OWNER}` });
  assert.deepEqual(await settle(s.mf, remove, 1, 1, "settled", { marker: GOLDEN_BODY, ownerSlot: `released:${OWNER}` }),
    { ok: false, error: "invalid_settlement" }, "caller evidence is refused even with a valid stored removal pair");
  assert.deepEqual(await settleMarker(s.mf, remove),
    { ok: true, disposition: "settled", state: "settled", result: markerResult(remove) });

  const assertHeld = async (label) => {
    assert.deepEqual(await call(s.mf, "releaseGeneration", { epoch: 1, generation: 1 }),
      { ok: false, error: "unresolved_operations", unresolved: 1 }, `${label}: release refused`);
    assert.equal((await call(s.mf, "acquireGeneration", { epoch: 1 })).error, "generation_active", `${label}: held`);
    assert.equal((await submit(s.mf, fake, 1, 1, operation({ id: idFor(104) }))).error, "unresolved_markers");
    const status = await call(s.mf, "status", {});
    assert.deepEqual(status.generation, { active: 1 }, `${label}: same generation`);
    assert.deepEqual(status.operations, { pending: 1, blocked: 0, settled: 1 }, `${label}: only the remove settled`);
  };
  await assertHeld("before restart");
  await s.restart();
  await assertHeld("after restart");

  assert.deepEqual(await submit(s.mf, fake, 1, 1, create),
    { ok: true, disposition: "tracked", state: "pending", reason: null, result: null });
  assert.deepEqual(await submit(s.mf, fake, 1, 1, remove),
    { ok: true, disposition: "tracked", state: "settled", reason: null, result: markerResult(remove) });
  assert.deepEqual(fake.calls, [create.operation_id, remove.operation_id]);

  assert.equal((await settleMarker(s.mf, create)).error, "evidence_unverified");
  await assertHeld("after attempting to use the remove's evidence for the create");
});

test("an unresolved marker blocks new publication for its execution but allows cross-execution dispatch and exact replay", async (t) => {
  const s = await session(t);
  const fake = provider();
  const admitted = operation({ id: idFor(105) });
  const create = markerOperation(106, "marker_create");
  const sameExecution = operation({ id: idFor(107), key: `${admitted.key}.new` });
  const otherExecution = operation({ id: idFor(108), execution: digest("d") });
  await call(s.mf, "acquireGeneration", { epoch: 1 });
  assert.equal((await submit(s.mf, fake, 1, 1, admitted)).disposition, "dispatch");
  assert.equal((await submit(s.mf, fake, 1, 1, create)).disposition, "dispatch");
  assert.deepEqual(await submit(s.mf, fake, 1, 1, admitted),
    { ok: true, disposition: "tracked", state: "pending", reason: null, result: null });
  assert.equal((await submit(s.mf, fake, 1, 1, sameExecution)).error, "unresolved_markers");
  assert.equal((await submit(s.mf, fake, 1, 1, otherExecution)).disposition, "dispatch");
  assert.equal((await settle(s.mf, admitted, 1, 1, "settled")).disposition, "settled");
  assert.equal((await settle(s.mf, otherExecution, 1, 1, "settled")).disposition, "settled");
  assert.deepEqual(await call(s.mf, "releaseGeneration", { epoch: 1, generation: 1 }),
    { ok: false, error: "unresolved_operations", unresolved: 1 });

  await call(s.mf, "installStop", { epoch: 1, request_id: STOP1 });
  assert.deepEqual(await submit(s.mf, fake, 1, 1, admitted),
    { ok: true, disposition: "tracked", state: "settled", reason: null, result: { action: "publish", record: RECORD } });
  assert.equal((await submit(s.mf, fake, 1, 1, sameExecution)).error, "stopped");
  assert.deepEqual(fake.calls, [admitted.operation_id, create.operation_id, otherExecution.operation_id]);
});

test("a lost marker create acknowledgement replays after SQLite and R2 restart with STOP installed", async (t) => {
  const s = await session(t);
  const fake = provider();
  const create = markerOperation(110, "marker_create");
  await call(s.mf, "acquireGeneration", { epoch: 1 });
  assert.equal((await submit(s.mf, fake, 1, 1, create)).disposition, "dispatch");
  await writeMarkerFixture(s.mf, { marker: GOLDEN_BODY, slot: OWNER });
  await call(s.mf, "installStop", { epoch: 1, request_id: STOP1 });
  await s.restart();

  assert.equal((await submit(s.mf, fake, 1, 1, markerOperation(111, "marker_remove"))).error, "stopped");
  assert.equal((await submit(s.mf, fake, 1, 1, operation({ id: idFor(112) }))).error, "stopped");
  assert.equal((await settleMarker(s.mf, create, 2)).error, "operation_generation_mismatch");
  assert.deepEqual(await settle(s.mf, create, 1, 1, "settled", { marker: GOLDEN_BODY, ownerSlot: OWNER }),
    { ok: false, error: "invalid_settlement" }, "caller evidence is refused even with a valid stored create pair");
  assert.equal((await submit(s.mf, fake, 1, 1, create)).state, "pending");
  // A lost response leaves the caller without the acknowledgement, even though SQLite committed it.
  await settleMarker(s.mf, create);
  await s.restart();
  const tracked = { ok: true, disposition: "tracked", state: "settled", reason: null, result: markerResult(create) };
  assert.deepEqual(await settleMarker(s.mf, create), tracked);
  assert.deepEqual(await submit(s.mf, fake, 1, 1, create), tracked);
  assert.deepEqual(fake.calls, [create.operation_id]);
  assert.deepEqual(await call(s.mf, "releaseGeneration", { epoch: 1, generation: 1 }), { ok: true, released: 1 });
  const status = await call(s.mf, "status");
  assert.deepEqual([status.stop.installed, status.publication.fenced, status.provider.drained], [true, false, false]);
  assert.equal((await call(s.mf, "acquireGeneration", { epoch: 1 })).error, "stopped");
});

test("a restart interrupts an outstanding marker read and a fresh read recovers the retained intent", { timeout: 10_000 }, async (t) => {
  const s = await session(t);
  const fake = provider();
  const create = markerOperation(113, "marker_create");
  await call(s.mf, "acquireGeneration", { epoch: 1 });
  assert.equal((await submit(s.mf, fake, 1, 1, create)).disposition, "dispatch");
  await writeMarkerFixture(s.mf, { marker: GOLDEN_BODY, slot: OWNER });
  await testControl(s.mf, "marker-control", "fault=mid-pair");
  const interrupted = assert.rejects(settleMarker(s.mf, create));
  await testControl(s.mf, "await", "key=mid-pair");
  assert.deepEqual((await call(s.mf, "status")).operations, { pending: 1, blocked: 0, settled: 0 });

  await s.restart();
  await interrupted;
  assert.equal((await submit(s.mf, fake, 1, 1, create)).state, "pending");
  assert.deepEqual(await call(s.mf, "releaseGeneration", { epoch: 1, generation: 1 }),
    { ok: false, error: "unresolved_operations", unresolved: 1 });
  assert.deepEqual(await settleMarker(s.mf, create),
    { ok: true, disposition: "settled", state: "settled", result: markerResult(create) });
  assert.deepEqual(await call(s.mf, "releaseGeneration", { epoch: 1, generation: 1 }), { ok: true, released: 1 });
  assert.deepEqual(fake.calls, [create.operation_id]);
});

for (const [label, binding, body, overrides] of [
  ["executor role", { role: "executor" }],
  ["wrong physical scope", { scope: "scope-b" }],
  ["wrong bound execution", { execution_id: digest("d") }],
  ["wrong bound root", { root: ROOT.replace("bench/", "other/") }],
  ["replaced bound owner", { owner: "successor" }],
  ["wrong marker key", {}, GOLDEN_BODY, { key: `${GOLDEN_MARKER_URI}-other` }],
  ["wrong marker digest", {}, GOLDEN_BODY, { record_sha256: RECORD }],
  ["wrong marker size", {}, GOLDEN_BODY, { bytes: Buffer.byteLength(GOLDEN_BODY) + 1 }],
  ["cross-root marker body", {}, markerBody({ execution_root: `${ROOT}x/${digest("d")}/` })],
  ["wrong execution in marker body", {}, markerBody({ execution_id: digest("d") })],
  ["wrong owner in marker body", {}, markerBody({ owner: "successor" })],
  ["malformed marker body", {}, GOLDEN_BODY.replace('{"version":1,', '{"version":2,"version":1,')],
]) {
  test(`marker create keeps the generation pending with ${label}`, async (t) => {
    const s = await session(t, { COUNT_LIFECYCLE_SCOPE: scope, TEST_MARKER_BINDING: { ...markerBinding, ...binding } });
    const create = markerOperation(120, "marker_create", body, overrides);
    await call(s.mf, "acquireGeneration", { epoch: 1 });
    assert.equal((await call(s.mf, "registerOperation", { epoch: 1, generation: 1, operation: create })).disposition, "dispatch");
    await writeMarkerFixture(s.mf, { marker: body ?? GOLDEN_BODY, slot: OWNER });
    assert.equal((await settleMarker(s.mf, create)).error, "evidence_unverified");
    assert.deepEqual((await call(s.mf, "status")).operations, { pending: 1, blocked: 0, settled: 0 });
    assert.equal((await call(s.mf, "releaseGeneration", { epoch: 1, generation: 1 })).error, "unresolved_operations");
  });
}

test("marker removal needs a matching prior pin, matching release and definitive absence", async (t) => {
  const s = await session(t);
  const fake = provider();
  const remove = markerOperation(130, "marker_remove");
  const rejected = async (label) => {
    assert.equal((await settleMarker(s.mf, remove)).error, "evidence_unverified", label);
    assert.deepEqual((await call(s.mf, "status")).operations, { pending: 1, blocked: 0, settled: 0 }, label);
  };
  await call(s.mf, "acquireGeneration", { epoch: 1 });
  assert.equal((await submit(s.mf, fake, 1, 1, remove)).disposition, "dispatch");
  await rejected("absence alone");
  await writeMarkerFixture(s.mf, { slot: `released:${OWNER}` });
  await rejected("matching release without a prior pin");
  await writeMarkerFixture(s.mf, { marker: GOLDEN_BODY, slot: OWNER });
  await writeMarkerFixture(s.mf, { pin: true, slot: `released:${OWNER}` });
  await rejected("matching released slot with marker still present");

  await testControl(s.mf, "marker-control", "fault=mid-pair");
  const torn = settleMarker(s.mf, remove);
  await testControl(s.mf, "await", "key=mid-pair");
  await writeMarkerFixture(s.mf, { slot: "released:successor" });
  await writeMarkerFixture(s.mf, { marker: null });
  await testControl(s.mf, "release", "key=mid-pair");
  assert.equal((await torn).error, "evidence_unverified", "stale released slot and later absence form a torn read");
  await rejected("a successor's released slot");
  await writeMarkerFixture(s.mf, { slot: `released:${OWNER}\n` });
  await rejected("malformed owner slot");
  await writeMarkerFixture(s.mf, { slot: OWNER });
  await rejected("the same owner still holds the slot with no marker");
  await writeMarkerFixture(s.mf, { slot: `released:${OWNER}` });
  await testControl(s.mf, "marker-control", "fault=unavailable");
  await rejected("marker lookup errored instead of reporting absence");
  assert.equal((await settleMarker(s.mf, remove)).disposition, "settled");
  assert.deepEqual(await call(s.mf, "releaseGeneration", { epoch: 1, generation: 1 }), { ok: true, released: 1 });
});

test("a matching release cannot settle removal against a different pinned marker body", async (t) => {
  const s = await session(t);
  const remove = markerOperation(131, "marker_remove");
  await call(s.mf, "acquireGeneration", { epoch: 1 });
  assert.equal((await submit(s.mf, provider(), 1, 1, remove)).disposition, "dispatch");
  await writeMarkerFixture(s.mf, { marker: markerBody({ at_ms: 456 }), slot: OWNER });
  await writeMarkerFixture(s.mf, { pin: true, marker: null, slot: `released:${OWNER}` });
  assert.equal((await settleMarker(s.mf, remove)).error, "evidence_unverified");
  assert.equal((await call(s.mf, "releaseGeneration", { epoch: 1, generation: 1 })).error, "unresolved_operations");
});

test("a newer marker read supersedes an older matching snapshot even while the newer read is pending", async (t) => {
  const s = await session(t);
  const create = markerOperation(140, "marker_create");
  await call(s.mf, "acquireGeneration", { epoch: 1 });
  assert.equal((await submit(s.mf, provider(), 1, 1, create)).disposition, "dispatch");
  await writeMarkerFixture(s.mf, { marker: GOLDEN_BODY, slot: OWNER });
  await testControl(s.mf, "marker-control", "fault=snapshot-older");
  const older = settleMarker(s.mf, create);
  await testControl(s.mf, "await", "key=snapshot-older");
  await writeMarkerFixture(s.mf, { slot: "successor" });
  await testControl(s.mf, "marker-control", "fault=snapshot-newer");
  const newer = settleMarker(s.mf, create);
  await testControl(s.mf, "await", "key=snapshot-newer");
  await testControl(s.mf, "release", "key=snapshot-older");
  assert.equal((await older).error, "superseded_attempt");
  await testControl(s.mf, "release", "key=snapshot-newer");
  assert.equal((await newer).error, "evidence_unverified");
  assert.deepEqual((await call(s.mf, "status")).operations, { pending: 1, blocked: 0, settled: 0 });
});

test("concurrent duplicate registrations emit exactly one dispatch", async (t) => {
  const s = await session(t);
  await call(s.mf, "acquireGeneration", { epoch: 1 });
  const op = operation({ id: idFor(201) });
  const replies = await Promise.all([1, 2, 3].map(() =>
    call(s.mf, "registerOperation", { epoch: 1, generation: 1, operation: op })));
  assert.deepEqual(replies.map(r => r.disposition).sort(), ["dispatch", "tracked", "tracked"]);
  assert.equal(replies.filter(r => r.disposition === "dispatch").length, 1);
});

// Both callers predict the same attempt sequence, so at most one admitted attempt can bind; the newest
// admission supersedes the other. Whatever the scheduling, there is never more than one commit.
test("concurrent resume attempts: at most one commit, and every refusal is a known one", async (t) => {
  const s = await session(t);
  await call(s.mf, "acquireGeneration", { epoch: 1 });
  await call(s.mf, "releaseGeneration", { epoch: 1, generation: 1 });
  const stop = await call(s.mf, "installStop", { epoch: 1, request_id: STOP1 });
  const replies = await Promise.all([1, 2, 3].map(() =>
    resume(s.mf, 1, STOP1, stop.seq, { fence: true, drain: true }, undefined)));
  const resumed = replies.filter(r => r.resumed).length;
  assert.ok(resumed <= 1, `resumed ${resumed} times`);
  for (const r of replies.filter(r => !r.resumed)) {
    assert.ok(["superseded_attempt", "evidence_unverified", "stale_epoch"].includes(r.error), JSON.stringify(r));
  }
  assert.equal((await call(s.mf, "status", {})).epoch, resumed === 1 ? 2 : 1);
});

// Deterministic barrier regression. An older positive verifier is admitted and stalls. A newer attempt
// (partial or errored) is admitted and finishes. The older positive then finishes. Whatever the
// completion order, only the newest admitted attempt can apply, and it cannot touch STOP or epoch.
for (const newer of ["partial", "errored"]) {
  for (const order of ["newer-first", "older-first"]) {
    test(`stalled older positive resume, newer ${newer} attempt, ${order} completion: older never applies`, async (t) => {
      const s = await session(t);
      await call(s.mf, "acquireGeneration", { epoch: 1 });
      await call(s.mf, "releaseGeneration", { epoch: 1, generation: 1 });
      const stop = await call(s.mf, "installStop", { epoch: 1, request_id: STOP1 });

      const older = resume(s.mf, 1, STOP1, stop.seq, { fence: true, drain: true, hold: `older-${order}` }, 1);
      await s.mf.dispatchFetch(`http://lifecycle.invalid/await?key=older-${order}`);
      const newerEvidence = newer === "partial"
        ? { fence: true, hold: `newer-${order}` }
        : { observe: "throw", hold: `newer-${order}` };
      const newerCall = resume(s.mf, 1, STOP1, stop.seq, newerEvidence, 2);
      await s.mf.dispatchFetch(`http://lifecycle.invalid/await?key=newer-${order}`);

      let olderReply;
      let newerReply;
      if (order === "newer-first") {
        await s.mf.dispatchFetch(`http://lifecycle.invalid/release?key=newer-${order}`);
        newerReply = await newerCall;
        await s.mf.dispatchFetch(`http://lifecycle.invalid/release?key=older-${order}`);
        olderReply = await older;
      } else {
        await s.mf.dispatchFetch(`http://lifecycle.invalid/release?key=older-${order}`);
        olderReply = await older;
        await s.mf.dispatchFetch(`http://lifecycle.invalid/release?key=newer-${order}`);
        newerReply = await newerCall;
      }
      assert.deepEqual(olderReply, { ok: false, error: "superseded_attempt", attempt_seq: 2 });
      assert.equal(newerReply.error, newer === "partial" ? "resume_not_verified" : "evidence_unverified");

      const status = await call(s.mf, "status", {});
      assert.equal(status.epoch, 1, "older positive did not resume");
      assert.deepEqual(status.stop, { installed: true, epoch: 1, request_id: STOP1, seq: 1 }, "STOP untouched");
      // The partial attempt's fence is recorded; the errored attempt's admission cleared it.
      assert.deepEqual(status.publication, { fenced: newer === "partial" });

      // A fresh attempt with its own verified evidence resumes; no observation is inherited.
      assert.deepEqual(await resume(s.mf, 1, STOP1, stop.seq, { fence: true, drain: true }),
        { ok: true, resumed: true, epoch: 2 });
    });
  }
}

test("attempt sequence is monotonic across restart; stale evidence cannot apply to a later attempt; STOP is not reset", async (t) => {
  const s = await session(t);
  await call(s.mf, "acquireGeneration", { epoch: 1 });
  await call(s.mf, "releaseGeneration", { epoch: 1, generation: 1 });
  const stop = await call(s.mf, "installStop", { epoch: 1, request_id: STOP1 });
  assert.deepEqual(await resume(s.mf, 1, STOP1, stop.seq, { fence: true }),
    { ok: false, error: "resume_not_verified", publication_fenced: true, provider_drained: false });
  const attemptOneBinding = await bindingOf(s.mf, resumeContext(1, STOP1, stop.seq, 1));

  await s.restart();
  assert.equal((await call(s.mf, "status", {})).resume.attempt_seq, 1, "attempt sequence persisted");
  // Re-installing the same STOP is a replay: it neither resets the sequence nor reinstalls.
  assert.deepEqual(await call(s.mf, "installStop", { epoch: 1, request_id: STOP1 }),
    { ok: true, replayed: true, stop_epoch: 1, request_id: STOP1, seq: stop.seq });
  assert.equal((await call(s.mf, "status", {})).resume.attempt_seq, 1);

  // Evidence bound to attempt 1 presented to the next admitted attempt (2) fails closed.
  assert.equal((await call(s.mf, "resume", { epoch: 1, stop_request_id: STOP1,
    evidence: { binding: attemptOneBinding, fence: true, drain: true } })).error, "evidence_unverified");
  assert.equal((await call(s.mf, "status", {})).resume.attempt_seq, 2);
  assert.deepEqual(await resume(s.mf, 1, STOP1, stop.seq, { fence: true, drain: true }),
    { ok: true, resumed: true, epoch: 2 });
  assert.equal((await call(s.mf, "status", {})).resume.attempt_seq, 3);
});

test("a verifier that tries to change its identity snapshot cannot change the commit or misapply it (settlement)", async (t) => {
  const s = await session(t);
  const fake = provider();
  const op = operation({ id: idFor(1601) });
  const other = operation({ id: idFor(1602), execution: idFor(1603) });
  await call(s.mf, "acquireGeneration", { epoch: 1 });
  await submit(s.mf, fake, 1, 1, op);
  await submit(s.mf, fake, 1, 1, other);
  // A strict-mode write to the frozen snapshot throws: fails closed, nothing applies.
  assert.deepEqual(await settle(s.mf, op, 1, 1, "settled", { tamper: "throw" }), { ok: false, error: "evidence_unverified" });
  // Reflect.set reports false, so the verifier cannot retarget the commit: the persisted operation settles.
  assert.deepEqual(await settle(s.mf, op, 1, 1, "settled", { tamper: "reflect" }),
    { ok: true, disposition: "settled", state: "settled", result: { action: "publish", record: RECORD } });
  assert.deepEqual((await call(s.mf, "status", {})).operations, { pending: 1, blocked: 0, settled: 1 });
  assert.deepEqual(await settle(s.mf, other, 1, 1, "settled"),
    { ok: true, disposition: "settled", state: "settled", result: { action: "publish", record: RECORD } });
  assert.deepEqual(fake.calls, [op.operation_id, other.operation_id]);
});

test("a verifier that tries to change the STOP identity snapshot cannot change the STOP or misapply the attempt (resume)", async (t) => {
  const s = await session(t);
  await call(s.mf, "acquireGeneration", { epoch: 1 });
  await call(s.mf, "releaseGeneration", { epoch: 1, generation: 1 });
  await call(s.mf, "installStop", { epoch: 1, request_id: STOP1 });
  assert.deepEqual(await resume(s.mf, 1, STOP1, 1, { fence: true, drain: true, tamper: "throw" }),
    { ok: false, error: "evidence_unverified" });
  assert.deepEqual(await resume(s.mf, 1, STOP1, 1, { fence: true, tamper: "reflect" }),
    { ok: false, error: "resume_not_verified", publication_fenced: true, provider_drained: false });
  const status = await call(s.mf, "status", {});
  assert.deepEqual([status.epoch, status.stop], [1, { installed: true, epoch: 1, request_id: STOP1, seq: 1 }]);
  assert.deepEqual(await resume(s.mf, 1, STOP1, 1, { fence: true, drain: true, tamper: "reflect" }),
    { ok: true, resumed: true, epoch: 2 });
});

test("concurrent settlement: the later completion re-reads and returns the tracked result", async (t) => {
  const s = await session(t);
  const fake = provider();
  const op = operation({ id: idFor(301) });
  await call(s.mf, "acquireGeneration", { epoch: 1 });
  await submit(s.mf, fake, 1, 1, op);

  const binding = await bindingOf(s.mf, operationContext(op, 1, 1));
  const slow = call(s.mf, "settleOperation", { epoch: 1, generation: 1, operation: op,
    evidence: { observe: "settled", binding, hold: "race-1" } });
  await s.mf.dispatchFetch("http://lifecycle.invalid/await?key=race-1");
  const fast = await call(s.mf, "settleOperation", { epoch: 1, generation: 1, operation: op,
    evidence: { observe: "settled", binding } });
  assert.equal(fast.disposition, "settled");
  await s.mf.dispatchFetch("http://lifecycle.invalid/release?key=race-1");
  assert.deepEqual(await slow, { ok: true, disposition: "tracked", state: "settled", reason: null,
    result: { action: "publish", record: RECORD } });
  assert.deepEqual(fake.calls, [op.operation_id]);
});

test("two callers with an explicit barrier: STOP lands while a settlement is in flight", async (t) => {
  const s = await session(t);
  const fake = provider();
  const op = operation({ id: idFor(401) });
  await call(s.mf, "acquireGeneration", { epoch: 1 });
  await submit(s.mf, fake, 1, 1, op);

  const settling = settle(s.mf, op, 1, 1, "settled", { hold: "barrier-1" });
  await s.mf.dispatchFetch("http://lifecycle.invalid/await?key=barrier-1");
  assert.equal((await call(s.mf, "installStop", { epoch: 1, request_id: STOP1 })).replayed, false);
  assert.deepEqual((await call(s.mf, "status", {})).operations, { pending: 1, blocked: 0, settled: 0 });
  await s.mf.dispatchFetch("http://lifecycle.invalid/release?key=barrier-1");
  assert.equal((await settling).disposition, "settled");
  assert.deepEqual(fake.calls, [op.operation_id]);
});

test("unbound evidence, booleans, throws and wrong generations never settle", async (t) => {
  const s = await session(t);
  const fake = provider();
  const op = operation({ id: idFor(501) });
  await call(s.mf, "acquireGeneration", { epoch: 1 });
  await submit(s.mf, fake, 1, 1, op);
  assert.deepEqual(await call(s.mf, "settleOperation", { epoch: 1, generation: 1, operation: op,
    evidence: { settled: true } }), { ok: false, error: "evidence_unverified" });
  assert.deepEqual(await settle(s.mf, op, 1, 1, "throw"), { ok: false, error: "evidence_unverified" });
  // Evidence bound to generation 2 does not settle an operation owned by generation 1.
  const wrongGeneration = await bindingOf(s.mf, operationContext(op, 1, 2));
  assert.deepEqual(await call(s.mf, "settleOperation", { epoch: 1, generation: 1, operation: op,
    evidence: { observe: "settled", binding: wrongGeneration } }), { ok: false, error: "evidence_unverified" });
  assert.deepEqual((await call(s.mf, "status", {})).operations, { pending: 1, blocked: 0, settled: 0 });
});

test("closed by default: no verifier means no settlement and no resume", async (t) => {
  const s = await session(t);
  const op = operation({ id: idFor(601) });
  const closed = { ns: "closed" };
  assert.equal((await call(s.mf, "acquireGeneration", { epoch: 1 }, closed)).generation, 1);
  assert.equal((await call(s.mf, "registerOperation", { epoch: 1, generation: 1, operation: op }, closed)).disposition,
    "dispatch");
  assert.deepEqual(await call(s.mf, "settleOperation", { epoch: 1, generation: 1, operation: op,
    evidence: { observe: "settled", binding: digest("0") } }, closed), { ok: false, error: "settlement_unverified", state: "pending" });
  assert.equal((await call(s.mf, "status", {}, closed)).resume_verifier, false);

  const idle = await session(t);
  const quiet = { ns: "closed" };
  await call(idle.mf, "acquireGeneration", { epoch: 1 }, quiet);
  await call(idle.mf, "releaseGeneration", { epoch: 1, generation: 1 }, quiet);
  const stop = await call(idle.mf, "installStop", { epoch: 1, request_id: STOP1 }, quiet);
  const binding = await bindingOf(idle.mf, resumeContext(1, STOP1, stop.seq, 1));
  assert.deepEqual(await call(idle.mf, "resume", { epoch: 1, stop_request_id: STOP1,
    evidence: { binding, fence: true, drain: true } }, quiet), { ok: false, error: "resume_closed" });
});

test("allocation and every mutation stay closed without the trusted scope pin, including after restart", async (t) => {
  const s = await session(t);
  const fake = provider();
  const op = operation({ id: idFor(701) });
  assert.deepEqual(await call(s.mf, "acquireGeneration", { epoch: 1 }, { name: "scope-b" }),
    { ok: false, error: "allocation_closed" });
  assert.equal((await call(s.mf, "status", {}, { name: "scope-b" })).trusted_scope, false);

  await call(s.mf, "acquireGeneration", { epoch: 1 });
  await submit(s.mf, fake, 1, 1, op);

  // The pin changes after restart: the object is still named scope-a, so every mutation is refused.
  await s.restart({ COUNT_LIFECYCLE_SCOPE: "scope-b" });
  const changed = await call(s.mf, "status", {});
  assert.deepEqual([changed.trusted_scope, changed.scope_bound], [false, false]);
  assert.deepEqual(await call(s.mf, "releaseGeneration", { epoch: 1, generation: 1 }), { ok: false, error: "allocation_closed" });
  assert.deepEqual(await settle(s.mf, op, 1, 1, "settled"), { ok: false, error: "allocation_closed" });
  assert.deepEqual(await call(s.mf, "installStop", { epoch: 1, request_id: STOP1 }), { ok: false, error: "allocation_closed" });
  assert.deepEqual(await submit(s.mf, fake, 1, 1, operation({ id: idFor(702) })), { ok: false, error: "allocation_closed" });

  // The pin is removed after restart: still closed.
  await s.restart({});
  assert.deepEqual(await call(s.mf, "releaseGeneration", { epoch: 1, generation: 1 }), { ok: false, error: "allocation_closed" });
  assert.equal((await call(s.mf, "status", {})).trusted_scope, false);

  // The original pin comes back: the same persisted scope is trusted again.
  await s.restart({ COUNT_LIFECYCLE_SCOPE: scope });
  const restored = await call(s.mf, "status", {});
  assert.deepEqual([restored.trusted_scope, restored.scope_bound], [true, true]);
  assert.deepEqual(await settle(s.mf, op, 1, 1, "settled"), {
    ok: true, disposition: "settled", state: "settled", result: { action: "publish", record: RECORD } });
});

test("stale epoch, stale generation and STOP identity are rejected; old evidence cannot attach to a new epoch", async (t) => {
  const s = await session(t);
  const fake = provider();
  await call(s.mf, "acquireGeneration", { epoch: 1 });
  assert.equal((await submit(s.mf, fake, 1, 2, operation({ id: idFor(801) }))).error, "stale_generation");
  assert.equal((await submit(s.mf, fake, 2, 1, operation({ id: idFor(802) }))).error, "stale_epoch");
  assert.equal((await call(s.mf, "releaseGeneration", { epoch: 1, generation: 2 })).error, "stale_generation");
  assert.equal((await call(s.mf, "installStop", { epoch: 2, request_id: STOP1 })).error, "future_epoch");
  assert.deepEqual(fake.calls, []);

  const stop1 = await call(s.mf, "installStop", { epoch: 1, request_id: STOP1 });
  assert.equal(stop1.seq, 1);
  assert.deepEqual(await call(s.mf, "releaseGeneration", { epoch: 1, generation: 1 }), { ok: true, released: 1 });
  assert.equal((await resume(s.mf, 1, STOP2, 1, { fence: true, drain: true })).error, "stop_identity_mismatch");

  // A fence without drain is recorded; it does not resume.
  assert.deepEqual(await resume(s.mf, 1, STOP1, 1, { fence: true }),
    { ok: false, error: "resume_not_verified", publication_fenced: true, provider_drained: false });
  assert.deepEqual((await call(s.mf, "status", {})).publication, { fenced: true });
  // Evidence bound to a different STOP install seq fails closed. Its admission cleared the earlier
  // fence observation, so nothing from the partial attempt carries into this one.
  assert.equal((await resume(s.mf, 1, STOP1, 9, { drain: true })).error, "evidence_unverified");
  assert.deepEqual((await call(s.mf, "status", {})).publication, { fenced: false });

  assert.deepEqual(await resume(s.mf, 1, STOP1, 1, { fence: true, drain: true }), { ok: true, resumed: true, epoch: 2 });
  const status = await call(s.mf, "status", {});
  assert.deepEqual([status.epoch, status.stop.installed, status.publication, status.provider],
    [2, false, { fenced: false }, { drained: false }]);
  assert.equal((await call(s.mf, "installStop", { epoch: 1, request_id: STOP1 })).error, "stale_epoch");
  assert.equal((await resume(s.mf, 1, STOP1, 1, { fence: true, drain: true })).error, "stale_epoch");

  // Second cycle: old evidence for epoch 1 / STOP 1 cannot resume epoch 2 / STOP 2.
  assert.deepEqual(await call(s.mf, "acquireGeneration", { epoch: 2 }), { ok: true, epoch: 2, generation: 2 });
  assert.equal((await call(s.mf, "releaseGeneration", { epoch: 2, generation: 2 })).released, 2);
  const stop2 = await call(s.mf, "installStop", { epoch: 2, request_id: STOP2 });
  assert.equal(stop2.seq, 2);
  const oldBinding = await bindingOf(s.mf, resumeContext(1, STOP1, 1, 1));
  assert.equal((await call(s.mf, "resume", { epoch: 2, stop_request_id: STOP2,
    evidence: { binding: oldBinding, fence: true, drain: true } })).error, "evidence_unverified");
  assert.deepEqual(await resume(s.mf, 2, STOP2, 2, { fence: true, drain: true }), { ok: true, resumed: true, epoch: 3 });
});

test("historical replay is exact within the current epoch and fails closed across generations and epochs", async (t) => {
  const s = await session(t);
  const fake = provider();
  const op = operation({ id: idFor(901) });
  await call(s.mf, "acquireGeneration", { epoch: 1 });
  await submit(s.mf, fake, 1, 1, op);
  await settle(s.mf, op, 1, 1, "settled");
  await call(s.mf, "releaseGeneration", { epoch: 1, generation: 1 });
  // Same epoch, same generation, already settled: the tracked result replays and nothing dispatches.
  assert.equal((await submit(s.mf, fake, 1, 1, op)).disposition, "tracked");

  // Same epoch, a different generation, same digest, already settled: fails closed.
  assert.deepEqual(await call(s.mf, "acquireGeneration", { epoch: 1 }), { ok: true, epoch: 1, generation: 2 });
  assert.equal((await submit(s.mf, fake, 1, 2, op)).error, "operation_generation_mismatch");
  assert.equal((await settle(s.mf, op, 1, 2, "settled")).error, "operation_generation_mismatch");
  await call(s.mf, "releaseGeneration", { epoch: 1, generation: 2 });

  await call(s.mf, "installStop", { epoch: 1, request_id: STOP1 });
  assert.deepEqual(await resume(s.mf, 1, STOP1, 1, { fence: true, drain: true }), { ok: true, resumed: true, epoch: 2 });
  assert.deepEqual(await call(s.mf, "acquireGeneration", { epoch: 2 }), { ok: true, epoch: 2, generation: 3 });

  // Across the resume: historical in every form, before and after restart. Nothing dispatches.
  const expectHistorical = async (label) => {
    assert.equal((await submit(s.mf, fake, 2, 3, op)).error, "historical_epoch", `${label}: new gen, new epoch`);
    assert.equal((await submit(s.mf, fake, 2, 1, op)).error, "historical_epoch", `${label}: old gen, new epoch`);
    assert.equal((await submit(s.mf, fake, 1, 1, op)).error, "stale_epoch", `${label}: old epoch`);
    assert.equal((await settle(s.mf, op, 2, 3, "settled")).error, "historical_epoch", `${label}: settle new gen`);
    assert.equal((await settle(s.mf, op, 2, 1, "settled")).error, "historical_epoch", `${label}: settle old gen`);
    assert.deepEqual(fake.calls, [op.operation_id], `${label}: no second dispatch`);
  };
  await expectHistorical("before restart");
  await s.restart();
  await expectHistorical("after restart");
});

test("bounds and shape validation fail closed", async (t) => {
  const s = await session(t);
  const fake = provider();
  await call(s.mf, "acquireGeneration", { epoch: 1 });
  const bad = [
    { ...operation({ id: idFor(1001) }), action: "other" },
    { ...operation({ id: idFor(1002) }), extra: true },
    { ...operation({ id: idFor(1003) }), bytes: 0 },
    { ...operation({ id: idFor(1004) }), bytes: 64 * 1024 * 1024 + 1 },
    { ...operation({ id: idFor(1005) }), record_sha256: "xyz" },
    { ...operation({ id: idFor(1006) }), key: "r2://x/\u0007" },
    { ...operation({ id: idFor(1007) }), key: "k".repeat(1025) },
    { ...operation({ id: "ABC" }) },
    null,
  ];
  for (const op of bad) {
    assert.equal((await submit(s.mf, fake, 1, 1, op)).error, "invalid_operation");
  }
  assert.equal((await submit(s.mf, fake, 1, 0, operation({ id: idFor(1008) }))).error, "invalid_operation");
  assert.equal((await submit(s.mf, fake, 1.5, 1, operation({ id: idFor(1009) }))).error, "invalid_operation");

  // The retained-row cap is lifetime. Sixteen distinct executions fill it; the seventeenth is refused.
  for (let n = 1; n <= 16; n++) {
    const op = operation({ id: idFor(1100 + n), execution: idFor(2000 + n) });
    assert.equal((await submit(s.mf, fake, 1, 1, op)).disposition, "dispatch");
  }
  assert.equal((await submit(s.mf, fake, 1, 1, operation({ id: idFor(1200), execution: idFor(3000) })))
    .error, "retention_limit");
  assert.equal(fake.calls.length, 16);

  assert.deepEqual(await call(s.mf, "settleOperation", { epoch: 1, generation: 1,
    operation: { ...operation({ id: idFor(9999) }), action: "other" },
    evidence: { observe: "settled" } }), { ok: false, error: "invalid_settlement" });
  assert.deepEqual(await call(s.mf, "settleOperation", { epoch: 1, generation: 1, operation: operation({ id: idFor(9998) }),
    evidence: { pad: "x".repeat(9 * 1024) } }), { ok: false, error: "invalid_settlement" });
  assert.equal((await call(s.mf, "settleOperation", { epoch: 1, generation: 1, operation: operation({ id: idFor(9997) }),
    evidence: { observe: "settled", binding: digest("9") } })).error, "unknown_operation");
  assert.equal((await resume(s.mf, 1, STOP1, 1, { pad: "x".repeat(9 * 1024) })).error, "invalid_resume");
});

test("identity conflicts on a reused operation_id fail closed without a second dispatch", async (t) => {
  const s = await session(t);
  const fake = provider();
  await call(s.mf, "acquireGeneration", { epoch: 1 });
  const op = operation({ id: idFor(1301) });
  assert.equal((await submit(s.mf, fake, 1, 1, op)).disposition, "dispatch");
  assert.equal((await submit(s.mf, fake, 1, 1, { ...op, record_sha256: RECORD2 })).error, "identity_conflict");
  assert.equal((await submit(s.mf, fake, 1, 1, { ...op, bytes: 2048 })).error, "identity_conflict");
  assert.equal((await submit(s.mf, fake, 1, 1, { ...op, action: "marker_create" })).error, "identity_conflict");
  assert.equal((await submit(s.mf, fake, 1, 1, { ...op, key: markerKey(EXEC) })).error, "identity_conflict");
  assert.deepEqual(fake.calls, [op.operation_id]);
});

// Retention across verified STOP/resume cycles: each epoch settles its operations and then resumes with
// verified evidence. The lifetime cap counts every epoch, is never compacted, and replay identity survives.
test("the retained-row cap holds across multiple verified STOP/resume cycles without dropping replay or unresolved identity", async (t) => {
  const s = await session(t);
  const fake = provider();
  const plan = [5, 5, 6];
  const cycleOps = [];
  let epoch = 1;
  for (const [cycle, count] of plan.entries()) {
    const stopRequest = [STOP1, STOP2, STOP3][cycle];
    const generation = (await call(s.mf, "acquireGeneration", { epoch })).generation;
    const ops = [];
    for (let n = 0; n < count; n++) {
      const op = operation({ id: idFor(4000 + cycle * 100 + n), execution: idFor(5000 + cycle * 100 + n) });
      assert.equal((await submit(s.mf, fake, epoch, generation, op)).disposition, "dispatch");
      assert.equal((await settle(s.mf, op, epoch, generation, "settled")).state, "settled");
      ops.push(op);
    }
    cycleOps.push(ops);
    assert.deepEqual(await call(s.mf, "releaseGeneration", { epoch, generation }), { ok: true, released: generation });
    const stop = await call(s.mf, "installStop", { epoch, request_id: stopRequest });
    assert.deepEqual(await resume(s.mf, epoch, stopRequest, stop.seq, { fence: true, drain: true }),
      { ok: true, resumed: true, epoch: epoch + 1 });
    epoch += 1;
  }
  const retained = plan.reduce((sum, n) => sum + n, 0);
  assert.equal(retained, 16);
  assert.equal((await call(s.mf, "status", {})).retained, retained);

  const verifyAfterCycles = async (label) => {
    assert.equal((await submit(s.mf, fake, epoch, 4, operation({ id: idFor(6000), execution: idFor(6000) })))
      .error, "retention_limit", `${label}: cap across epochs`);
    const old = cycleOps[0][0];
    assert.equal((await submit(s.mf, fake, epoch, 4, old)).error, "historical_epoch", `${label}: old replay`);
    assert.equal((await call(s.mf, "status", {})).retained, retained, `${label}: nothing compacted`);
    assert.equal(fake.calls.length, retained, `${label}: one dispatch per operation`);
  };
  // Acquire the epoch-4 generation before the cap assertions, so generation identity is not the failure.
  assert.equal((await call(s.mf, "acquireGeneration", { epoch })).generation, 4);
  await verifyAfterCycles("before restart");
  await s.restart();
  await verifyAfterCycles("after restart");
});

test("a fail-closed cap keeps an unresolved operation holding its generation until it settles", async (t) => {
  const s = await session(t);
  const fake = provider();
  await call(s.mf, "acquireGeneration", { epoch: 1 });
  const held = operation({ id: idFor(7000) });
  await submit(s.mf, fake, 1, 1, held);
  for (let n = 1; n < RETAINED_CAP; n++) {
    await submit(s.mf, fake, 1, 1, operation({ id: idFor(7000 + n), execution: idFor(8000 + n) }));
  }
  assert.equal((await submit(s.mf, fake, 1, 1, operation({ id: idFor(7999), execution: idFor(9000) }))).error,
    "retention_limit");
  assert.equal((await call(s.mf, "releaseGeneration", { epoch: 1, generation: 1 })).error, "unresolved_operations");
  assert.equal((await settle(s.mf, held, 1, 1, "settled")).state, "settled");
  assert.equal((await call(s.mf, "status", {})).retained, RETAINED_CAP);
});

test("retained operations and the lifecycle row persist in SQLite across a Miniflare restart", async (t) => {
  const s = await session(t);
  await call(s.mf, "acquireGeneration", { epoch: 1 });
  await submit(s.mf, provider(), 1, 1, operation({ id: idFor(1400) }));
  await call(s.mf, "installStop", { epoch: 1, request_id: STOP1 });
  const files = await readdir(s.dir, { recursive: true });
  assert.ok(files.some(name => name.endsWith(".sqlite")), `durable object sqlite present: ${files.join(", ")}`);
  await s.restart();
  const status = await call(s.mf, "status", {});
  assert.deepEqual([status.stop.installed, status.operations.pending, status.retained], [true, 1, 1]);
});
