// Qualification: one scoped-Store admission claim (the coordinator's create-only reservation receipt)
// under the merged CountLifecycle authority. Runs under the pinned Miniflare/workerd with local R2
// (CONTROL, OUTPUT) and a SQLite Durable Object. The Store is the reviewed 239e5833 source, used as an
// exact fixture; the lifecycle is src/count-lifecycle.js, unchanged. Everything under
// qualification/count-admission-authority is test-only and is never deployed or bound.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";

// Dependency resolution follows CI: `npm ci` in scan-leaf-worker, then `node --test` here.
const require = createRequire(process.env.AXON_COUNT_RUNTIME_PACKAGE ??
  new URL("../../../scan-leaf-worker/package.json", import.meta.url));
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");

const worker = fileURLToPath(new URL("..", import.meta.url));
// Modules of the test Worker. The first is its entry; every other one is imported by it or by the Store.
const MODULES = [
  "qualification/count-admission-authority/harness.mjs",
  "qualification/count-admission-authority/gate.js",
  "qualification/count-admission-authority/fixtures/count-store-239e5833/count-store.js",
  "qualification/count-admission-authority/fixtures/count-store-239e5833/lib.js",
  "qualification/count-admission-authority/fixtures/count-store-239e5833/count-store-entry.js",
  "src/count-lifecycle.js",
];
// Exact bytes the qualification was reviewed against: the Store at 239e58338ad329acca2726089ce5b34cfba4a987
// (src/count-store.js, src/lib.js) and the lifecycle (src/count-lifecycle.js). The lifecycle pin is the
// STOP-acknowledgement amendment on top of the merged main lifecycle (3800fbfb22e270e158631bbb0283ad51f6e9fd28,
// digest 88b2572e4ccdf1b30e7e21ee045065967e340ceaf0bb0900708c90ab11f4201b).
const PINS = {
  "qualification/count-admission-authority/fixtures/count-store-239e5833/count-store.js":
    "eafd389f1cda5321d72859fe46ab8b481bced70e8551490bfca08d3594250e2f",
  "qualification/count-admission-authority/fixtures/count-store-239e5833/lib.js":
    "f4ab2e819336aaf8b00e677fce6e9a0695b327b7147d3217bb0be5f5d97d8928",
  "qualification/count-admission-authority/fixtures/count-store-239e5833/count-store-entry.js":
    "85d63ac14a417db5f4639e575892756660f55956341947a8560b27302fb5b688",
  "src/count-lifecycle.js": "460cdf3de97bc1caa5e7f02760e8dc6941217f5b32784715e686059af79835f6",
};

const sha256 = (value) => createHash("sha256").update(value).digest("hex");
const sourceBytes = await Promise.all(MODULES.map(async (rel) => readFile(join(worker, rel))));
const moduleFiles = MODULES.map((rel, i) => ({ type: "ESModule", path: join(worker, rel), contents: sourceBytes[i] }));

const scope = "qualification/count-admission/bench/";
const ROOT = "bench/";
const EXEC = "q-1";
const OWNER = sha256("count-admission-authority-qualification-owner");
const KEY = `_ops/count-admission-v1/${OWNER}/${EXEC}`;
const PHYSICAL = ROOT + KEY;
const receipt = (overrides = {}) => JSON.stringify({
  deadline_at_ms: 4102444800000, leaf_read_bytes: 4096, planning_read_bytes: 1024,
  profile_sha256: sha256("profile"), reserved_table_read_bytes: 5120, ...overrides,
});
const BODY = receipt();
const BODY_BYTES = new TextEncoder().encode(BODY).byteLength;
const FOREIGN = receipt({ deadline_at_ms: 4102444800001 });
const STOP1 = sha256("stop-1");
const base = {
  COUNT_LIFECYCLE_SCOPE: scope, COUNT_STORE_ENABLED: "1", COUNT_STORE_ROOT: ROOT,
  COUNT_STORE_EXECUTION_ID: EXEC, COUNT_STORE_OWNER_SHA256: OWNER,
};
const withoutKey = (object, key) => Object.fromEntries(Object.entries(object).filter(([k]) => k !== key));

async function boot(dir, bindings) {
  return new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false },
    resourcePersistencePath: dir,
    workers: [{
      name: "count-admission-qualification", modules: moduleFiles, modulesRoot: worker,
      compatibilityDate: "2026-11-01", bindings,
      r2Buckets: ["CONTROL", "OUTPUT"],
      durableObjects: { COUNT_LIFECYCLE: { className: "AdmissionLifecycle", useSQLite: true } },
      // The pinned #247 entrypoints, bound as the deployed Store is bound (Service binding, named entrypoint).
      serviceBindings: {
        STORE_COORDINATOR: { name: "count-admission-qualification", entrypoint: "CountCoordinatorStore" },
        STORE_EXECUTOR: { name: "count-admission-qualification", entrypoint: "CountExecutorStore" },
      },
    }],
  }));
}

// Each session owns a temp directory (R2 and SQLite persist there) and removes it when the test ends.
async function session(t, bindings = base) {
  const dir = await mkdtemp(join(tmpdir(), "count-admission-authority-"));
  const box = { bindings, mf: await boot(dir, bindings) };
  t.after(async () => {
    await box.mf.dispose();
    await rm(dir, { recursive: true, force: true });
  });
  return {
    get mf() { return box.mf; },
    // A Workerd restart: the same persisted directory, a fresh isolate (and so fresh write counters).
    async restart() {
      await box.mf.dispose();
      box.mf = await boot(dir, box.bindings);
      return box.mf;
    },
  };
}

async function post(mf, path, body = {}) {
  const response = await mf.dispatchFetch(`http://admission.invalid${path}`, {
    method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body),
  });
  return response.json();
}
const writesOf = async (mf) => (await mf.dispatchFetch("http://admission.invalid/writes")).json();
const resetWrites = (mf) => post(mf, "/writes/reset");
const readback = (mf, key = PHYSICAL) => post(mf, "/r2/get", { key });
const status = (mf) => post(mf, "/lc/status", { args: {} });
const lc = (mf, op, args = {}, name) => post(mf, `/lc/${op}`, name === undefined ? { args } : { name, args });
const admission = (mf, extra = {}) => post(mf, "/admit", { key: KEY, body: BODY, ...extra });
const opOf = (mf) => post(mf, "/operation", { key: KEY, body: BODY });
// The identity fields of an operation, as persisted (the boundary snapshot is compared on these).
// The operation names the key `key`; the persisted row names it `object_key`. Both are the physical key.
const identityOf = (o) => ({
  operation_id: o.operation_id, action: o.action, execution_id: o.execution_id,
  object_key: o.object_key ?? o.key, record_sha256: o.record_sha256, bytes: o.bytes,
});

// The current epoch and an acquired generation: the only way an admission can register.
async function open(mf) {
  const { epoch } = await status(mf);
  const acquired = await lc(mf, "acquireGeneration", { epoch });
  assert.equal(acquired.ok, true, JSON.stringify(acquired));
  return { epoch, generation: acquired.generation };
}

test("the pinned Store and the merged lifecycle are the exact reviewed bytes", async () => {
  for (const [name, digest] of Object.entries(PINS)) {
    assert.equal(sha256(await readFile(join(worker, name))), digest, name);
  }
});

test("unwired default fails closed: a disabled Store or a missing authority scope refuses with zero writes", async (t) => {
  const cases = [
    { bindings: { ...base, COUNT_STORE_ENABLED: "<SET_TO_1_IN_STAGING>" }, reason: "count_store_disabled", stage: "scope" },
    { bindings: withoutKey(base, "COUNT_STORE_ENABLED"), reason: "count_store_disabled", stage: "scope" },
    { bindings: withoutKey(base, "COUNT_LIFECYCLE_SCOPE"), reason: "authority_unwired", stage: "authority" },
  ];
  for (const c of cases) {
    const s = await session(t, c.bindings);
    const r = await admission(s.mf, { epoch: 1, generation: 1 });
    assert.deepEqual([r.status, r.stage, r.reason, r.writes], ["refused", c.stage, c.reason, 0]);
    assert.deepEqual(await writesOf(s.mf), { puts: 0, deletes: 0 });
    assert.equal((await readback(s.mf)).observed, "absent");
    if (c.bindings.COUNT_LIFECYCLE_SCOPE) assert.equal((await status(s.mf)).retained, 0);
  }
});

test("role refusals and the bare Store stay fail-closed: zero writes, no registered intent; bindings are the pinned ones", async (t) => {
  const s = await session(t);
  await open(s.mf);
  const executor = await post(s.mf, "/store/executor/create", { args: { key: KEY, body: BODY } });
  assert.deepEqual([executor.status, executor.reason], ["rejected", "role_denied"]);
  const unknown = await post(s.mf, "/store/admin/create", { args: { key: KEY, body: BODY } });
  assert.deepEqual([unknown.status, unknown.reason], ["rejected", "role"]);
  // The Store alone never writes: its create is refused after its own checks pass.
  const bare = await post(s.mf, "/store/coordinator/create", { args: { key: KEY, body: BODY } });
  assert.deepEqual([bare.status, bare.reason], ["rejected", "durable_authority_required"]);
  assert.deepEqual(await writesOf(s.mf), { puts: 0, deletes: 0 });
  assert.equal((await status(s.mf)).retained, 0);
  assert.deepEqual(await post(s.mf, "/store/coordinator/binding"), {
    status: "bound", role: "coordinator", root: ROOT, execution_id: EXEC,
  });
  assert.deepEqual(await post(s.mf, "/store/executor/binding"), {
    status: "bound", role: "executor", root: ROOT, execution_id: EXEC,
  });
});

test("STOP installed before admission: the create is refused with zero writes", async (t) => {
  const s = await session(t);
  const { epoch, generation } = await open(s.mf);
  assert.equal((await lc(s.mf, "installStop", { epoch, request_id: STOP1 })).ok, true);
  const r = await admission(s.mf, { epoch, generation });
  assert.deepEqual([r.status, r.reason, r.writes], ["refused", "stopped", 0]);
  assert.equal((await readback(s.mf)).observed, "absent");
  assert.deepEqual(await writesOf(s.mf), { puts: 0, deletes: 0 });
  assert.equal((await status(s.mf)).retained, 0);
});

test("one authorized create: one registered intent, one create-only PUT, exact readback, then settled", async (t) => {
  const s = await session(t);
  const { epoch, generation } = await open(s.mf);
  const r = await admission(s.mf, { epoch, generation });
  assert.deepEqual([r.status, r.state, r.created, r.writes], ["settled", "settled", true, 1]);
  // The bucket-call boundary saw the exact durable pending identity before the PUT was permitted.
  assert.deepEqual(identityOf(r.boundary), identityOf(await opOf(s.mf)));
  assert.deepEqual([r.boundary.state, r.boundary.collision, r.boundary.epoch, r.boundary.generation], ["pending", false, epoch, generation]);
  const got = await readback(s.mf);
  assert.equal(got.observed, "present");
  assert.equal(got.text, BODY);
  // Provenance: the object carries this operation's id, written atomically with its bytes.
  assert.equal(got.provenance, (await opOf(s.mf)).operation_id);
  assert.equal(got.size, BODY_BYTES);
  assert.deepEqual((await status(s.mf)).operations, { pending: 0, blocked: 0, settled: 1 });
  assert.deepEqual(await writesOf(s.mf), { puts: 1, deletes: 0 });
  assert.equal((await lc(s.mf, "releaseGeneration", { epoch, generation })).ok, true);
});

test("replay of a settled admission is tracked: zero writes and the receipt is unchanged", async (t) => {
  const s = await session(t);
  const { epoch, generation } = await open(s.mf);
  assert.equal((await admission(s.mf, { epoch, generation })).status, "settled");
  const before = await readback(s.mf);
  await resetWrites(s.mf);
  const replay = await admission(s.mf, { epoch, generation });
  assert.deepEqual([replay.status, replay.state, replay.writes], ["tracked", "settled", 0]);
  assert.deepEqual(await writesOf(s.mf), { puts: 0, deletes: 0 });
  assert.equal((await readback(s.mf)).etag, before.etag);
  // The precondition itself is real in this runtime: a second create-only PUT at the receipt is refused
  // by R2 and leaves the receipt byte-identical (counted as an attempt, not a write).
  const second = await post(s.mf, "/r2/put-if-absent", { key: PHYSICAL, body: FOREIGN });
  assert.equal(second.created, false);
  assert.equal((await readback(s.mf)).text, BODY);
});

test("scope, role and action checks refuse before any write; the lifecycle refuses foreign names and actions", async (t) => {
  const s = await session(t);
  const { epoch, generation } = await open(s.mf);
  const cases = [
    ["another owner's receipt", `_ops/count-admission-v1/${"cd".repeat(32)}/${EXEC}`, "out_of_scope"],
    ["another execution's receipt", `_ops/count-admission-v1/${OWNER}/q-2`, "out_of_scope"],
    ["a suffix under the receipt", `${KEY}/extra`, "out_of_scope"],
    ["the STOP record", "_ops/stop.json", "role_denied"],
    ["the legacy running marker", `_ops/running/${EXEC}`, "role_denied"],
    // Allowed by the Store's coordinator policy, but not this gate's one reservation: refused by the gate.
    ["the owner slot", `_ops/owners/${EXEC}`, "not_the_reservation"],
    ["a running marker", `_ops/running/${EXEC}~t-1`, "not_the_reservation"],
    ["an exchange object", `x/${EXEC}/${EXEC}/part`, "not_the_reservation"],
  ];
  for (const [name, key, reason] of cases) {
    const r = await post(s.mf, "/admit", { key, body: BODY, epoch, generation });
    assert.deepEqual([r.status, r.stage, r.reason, r.writes], ["refused", "scope", reason, 0], name);
  }
  assert.deepEqual(await writesOf(s.mf), { puts: 0, deletes: 0 }, "no write for any refusal");
  assert.equal((await status(s.mf)).retained, 0);

  const bogus = await post(s.mf, "/operation", { key: KEY, body: BODY });
  const invalid = await lc(s.mf, "registerOperation", { epoch, generation, operation: { ...bogus, action: "remove" } });
  assert.deepEqual([invalid.ok, invalid.error], [false, "invalid_operation"]);
  // A caller that names another scope reaches a different, unpinned object: it is closed.
  const foreign = await lc(s.mf, "registerOperation", { epoch, generation, operation: bogus }, "qualification/other/");
  assert.deepEqual([foreign.ok, foreign.error], [false, "allocation_closed"]);
  assert.equal((await status(s.mf)).retained, 0);
  assert.deepEqual(await writesOf(s.mf), { puts: 0, deletes: 0 });
});

test("stale and conflicting identities are refused with zero writes", async (t) => {
  const s = await session(t);
  const { epoch, generation } = await open(s.mf);
  assert.equal((await admission(s.mf, { epoch, generation })).status, "settled");
  await resetWrites(s.mf);

  // The same key with a different payload while the generation is still held: the one reservation is taken.
  const conflict = await post(s.mf, "/admit", { key: KEY, body: FOREIGN, epoch, generation });
  assert.deepEqual([conflict.status, conflict.reason, conflict.writes], ["refused", "duplicate_action", 0]);

  // The stored operation id with a different record: the identity is compared, not the id alone.
  const stored = await post(s.mf, "/operation", { key: KEY, body: BODY });
  const forged = await lc(s.mf, "registerOperation", {
    epoch, generation, operation: { ...stored, record_sha256: sha256("forged") },
  });
  assert.deepEqual([forged.ok, forged.error], [false, "identity_conflict"]);

  assert.equal((await lc(s.mf, "releaseGeneration", { epoch, generation })).ok, true);
  const otherOperation = { operation_id: sha256("other"), action: "publish", execution_id: stored.execution_id,
    key: ROOT + "_ops/other-receipt", record_sha256: sha256("other"), bytes: 1 };
  const staleGeneration = await lc(s.mf, "registerOperation", { epoch, generation, operation: otherOperation });
  assert.deepEqual([staleGeneration.ok, staleGeneration.error], [false, "stale_generation"]);
  const staleEpoch = await lc(s.mf, "registerOperation", { epoch: epoch + 1, generation, operation: otherOperation });
  assert.deepEqual([staleEpoch.ok, staleEpoch.error], [false, "stale_epoch"]);
  assert.deepEqual(await writesOf(s.mf), { puts: 0, deletes: 0 });
});

test("a create pending across STOP and a Workerd restart: no write landed, absence is blocked, no second dispatch, no resume", async (t) => {
  const s = await session(t);
  const { epoch, generation } = await open(s.mf);
  const crashed = await admission(s.mf, { epoch, generation, fault: "crash-before-put" });
  assert.deepEqual([crashed.status, crashed.state, crashed.writes], ["crashed", "pending", 0]);
  assert.equal((await lc(s.mf, "installStop", { epoch, request_id: STOP1 })).ok, true);
  const mf = await s.restart();

  const replay = await admission(mf, { epoch, generation });
  assert.deepEqual([replay.status, replay.state, replay.writes], ["tracked", "pending", 0]);
  const absent = await post(mf, "/reconcile", { key: KEY, body: BODY, epoch, generation });
  assert.deepEqual([absent.status, absent.state, absent.reason, absent.writes], ["blocked", "blocked", "absent", 0]);
  // Absence is not settlement: the operation still holds its generation, so neither release nor resume passes.
  const release = await lc(mf, "releaseGeneration", { epoch, generation });
  assert.deepEqual([release.ok, release.error], [false, "unresolved_operations"]);
  const resume = await lc(mf, "resume", { epoch, stop_request_id: STOP1, evidence: { fence: true, drain: true } });
  assert.deepEqual([resume.ok, resume.error], [false, "generation_active"]);
  // Replays still dispatch nothing.
  const again = await admission(mf, { epoch, generation });
  assert.deepEqual([again.status, again.state, again.writes], ["tracked", "blocked", 0]);
  assert.deepEqual(await writesOf(mf), { puts: 0, deletes: 0 });
  assert.equal((await readback(mf)).observed, "absent");
});

test("a late landing settles only from the authority's own readback; resume is then admitted; a replay across it fails closed", async (t) => {
  const s = await session(t);
  const { epoch, generation } = await open(s.mf);
  await admission(s.mf, { epoch, generation, fault: "crash-before-put" });
  assert.equal((await lc(s.mf, "installStop", { epoch, request_id: STOP1 })).ok, true);
  const mf = await s.restart();
  assert.equal((await post(mf, "/reconcile", { key: KEY, body: BODY, epoch, generation })).reason, "absent");

  // The in-flight PUT lands after the absence was observed.
  const late = await post(mf, "/r2/put-if-absent", { key: PHYSICAL, body: BODY, provenance: (await opOf(mf)).operation_id });
  assert.equal(late.created, true);
  await resetWrites(mf);
  const settled = await post(mf, "/reconcile", { key: KEY, body: BODY, epoch, generation });
  assert.deepEqual([settled.status, settled.state, settled.writes], ["settled", "settled", 0]);

  assert.equal((await lc(mf, "releaseGeneration", { epoch, generation })).ok, true);
  const resumed = await lc(mf, "resume", { epoch, stop_request_id: STOP1, evidence: { fence: true, drain: true } });
  assert.deepEqual([resumed.ok, resumed.resumed, resumed.epoch], [true, true, epoch + 1]);

  const crossEpoch = await admission(mf, { epoch: epoch + 1, generation });
  assert.deepEqual([crossEpoch.status, crossEpoch.reason, crossEpoch.writes], ["refused", "historical_epoch", 0]);
  const staleEpoch = await admission(mf, { epoch, generation });
  assert.deepEqual([staleEpoch.status, staleEpoch.reason, staleEpoch.writes], ["refused", "stale_epoch", 0]);
  assert.deepEqual(await writesOf(mf), { puts: 0, deletes: 0 });
});

// Post-bucket injection: the real conditional PUT landed, then its response is lost.
test("a real PUT whose response is lost settles on recovery from exact readback, with no second dispatch", async (t) => {
  const s = await session(t);
  const { epoch, generation } = await open(s.mf);
  const lost = await admission(s.mf, { epoch, generation, fault: "lose-response-after-put" });
  assert.deepEqual([lost.status, lost.state, lost.writes], ["crashed", "pending", 1]);
  assert.equal((await lc(s.mf, "installStop", { epoch, request_id: STOP1 })).ok, true);
  const mf = await s.restart();

  const replay = await admission(mf, { epoch, generation });
  assert.deepEqual([replay.status, replay.state, replay.writes], ["tracked", "pending", 0]);
  const recovered = await post(mf, "/reconcile", { key: KEY, body: BODY, epoch, generation });
  assert.deepEqual([recovered.status, recovered.state, recovered.writes], ["settled", "settled", 0]);
  assert.equal((await readback(mf)).text, BODY);
  assert.deepEqual(await writesOf(mf), { puts: 0, deletes: 0 });

  assert.equal((await lc(mf, "releaseGeneration", { epoch, generation })).ok, true);
  const resumed = await lc(mf, "resume", { epoch, stop_request_id: STOP1, evidence: { fence: true, drain: true } });
  assert.equal(resumed.resumed, true);
});

test("a foreign receipt at the create-only key blocks the operation and keeps its generation", async (t) => {
  const s = await session(t);
  const { epoch, generation } = await open(s.mf);
  await admission(s.mf, { epoch, generation, fault: "crash-before-put" });
  assert.equal((await post(s.mf, "/r2/put-if-absent", { key: PHYSICAL, body: FOREIGN })).created, true);
  await resetWrites(s.mf);

  const blocked = await post(s.mf, "/reconcile", { key: KEY, body: BODY, epoch, generation });
  assert.deepEqual([blocked.status, blocked.state, blocked.reason, blocked.writes], ["blocked", "blocked", "ambiguous", 0]);
  const release = await lc(s.mf, "releaseGeneration", { epoch, generation });
  assert.deepEqual([release.ok, release.error], [false, "unresolved_operations"]);
  const replay = await admission(s.mf, { epoch, generation });
  assert.deepEqual([replay.status, replay.state, replay.writes], ["tracked", "blocked", 0]);
  assert.equal((await readback(s.mf)).text, FOREIGN);
  assert.deepEqual(await writesOf(s.mf), { puts: 0, deletes: 0 });
});

test("settlement is observed by the authority: forged evidence cannot settle, and a mismatched identity is refused", async (t) => {
  const s = await session(t);
  const { epoch, generation } = await open(s.mf);
  const operation = await post(s.mf, "/operation", { key: KEY, body: BODY });
  assert.equal((await lc(s.mf, "registerOperation", { epoch, generation, operation })).disposition, "dispatch");

  // The caller's forged 'present, exact bytes' evidence is ignored: the object does not exist.
  const forged = await lc(s.mf, "settleOperation", {
    epoch, generation, operation,
    evidence: { operation_id: operation.operation_id, observed: "present", key: operation.key,
      sha256: operation.record_sha256, bytes: operation.bytes },
  });
  assert.deepEqual([forged.ok, forged.state, forged.reason], [true, "blocked", "absent"]);
  assert.equal((await readback(s.mf)).observed, "absent");

  const wrongKey = await lc(s.mf, "settleOperation", { epoch, generation, operation: { ...operation, key: ROOT + "_ops/other" } });
  assert.deepEqual([wrongKey.ok, wrongKey.error], [false, "identity_conflict"]);
  const unknown = await lc(s.mf, "settleOperation", { epoch, generation, operation: { ...operation, operation_id: sha256("unknown") } });
  assert.deepEqual([unknown.ok, unknown.error], [false, "unknown_operation"]);
  assert.deepEqual(await writesOf(s.mf), { puts: 0, deletes: 0 });
});

test("the pinned #247 entrypoints, Service-bound, answer their own pins and write nothing", async (t) => {
  const s = await session(t);
  await open(s.mf);
  assert.deepEqual(await post(s.mf, "/entry/coordinator/binding"), {
    status: "bound", role: "coordinator", root: ROOT, execution_id: EXEC,
  });
  assert.deepEqual(await post(s.mf, "/entry/executor/binding"), {
    status: "bound", role: "executor", root: ROOT, execution_id: EXEC,
  });
  const coordinator = await post(s.mf, "/entry/coordinator/create", { args: { key: KEY, body: BODY } });
  assert.deepEqual([coordinator.status, coordinator.reason], ["rejected", "durable_authority_required"]);
  const executor = await post(s.mf, "/entry/executor/create", { args: { key: KEY, body: BODY } });
  assert.deepEqual([executor.status, executor.reason], ["rejected", "role_denied"]);
  assert.equal((await readback(s.mf)).observed, "absent");
  assert.equal((await status(s.mf)).retained, 0);
});

// Pre-bucket injection: a synthetic transport error before any bucket call. No R2 request is made.
test("a pre-bucket transport fault leaves the operation pending: replays dispatch nothing, absence blocks, the generation is held", async (t) => {
  const s = await session(t);
  const { epoch, generation } = await open(s.mf);
  const unknown = await admission(s.mf, { epoch, generation, fault: "pre-bucket-throw" });
  assert.deepEqual([unknown.status, unknown.stage, unknown.state, unknown.writes], ["unknown", "put", "pending", 0]);
  await resetWrites(s.mf);
  const replay = await admission(s.mf, { epoch, generation });
  assert.deepEqual([replay.status, replay.state, replay.writes], ["tracked", "pending", 0]);
  const blocked = await post(s.mf, "/reconcile", { key: KEY, body: BODY, epoch, generation });
  assert.deepEqual([blocked.status, blocked.state, blocked.reason, blocked.writes], ["blocked", "blocked", "absent", 0]);
  const release = await lc(s.mf, "releaseGeneration", { epoch, generation });
  assert.deepEqual([release.ok, release.error], [false, "unresolved_operations"]);
  assert.deepEqual(await writesOf(s.mf), { puts: 0, deletes: 0 });
});

// The regression for the admission's own conditional PUT. It goes through /admit, not /r2/put-if-absent:
// removing onlyIf from gate.js makes R2 overwrite the preseeded receipt, and this test then fails.
test("the admission's own conditional PUT is the write: a preseeded different receipt is refused at the bucket boundary and never overwritten", async (t) => {
  const s = await session(t);
  const { epoch, generation } = await open(s.mf);
  assert.equal((await post(s.mf, "/r2/put-if-absent", { key: PHYSICAL, body: FOREIGN })).created, true);
  const before = await readback(s.mf);
  await resetWrites(s.mf);

  const r = await admission(s.mf, { epoch, generation });
  assert.deepEqual([r.status, r.reason, r.recorded, r.writes], ["collision", "collision", true, 1]);
  // The exact durable pending identity, observed at the bucket-call boundary before the PUT was permitted.
  assert.deepEqual(identityOf(r.boundary), identityOf(await opOf(s.mf)));
  assert.deepEqual([r.boundary.state, r.boundary.collision, r.boundary.epoch, r.boundary.generation], ["pending", false, epoch, generation]);
  // R2 refused the create-only PUT: the foreign bytes, their etag and their missing provenance are untouched.
  const after = await readback(s.mf);
  assert.deepEqual([after.text, after.etag, after.provenance], [FOREIGN, before.etag, null]);
  assert.deepEqual((await status(s.mf)).operations, { pending: 0, blocked: 1, settled: 0 });
});

test("a real conditional collision persists through STOP and a restart: blocked, no redispatch, no release or resume, exact foreign bytes", async (t) => {
  const s = await session(t);
  const { epoch, generation } = await open(s.mf);
  assert.equal((await post(s.mf, "/r2/put-if-absent", { key: PHYSICAL, body: FOREIGN })).created, true);
  await resetWrites(s.mf);
  const collided = await admission(s.mf, { epoch, generation });
  assert.deepEqual([collided.status, collided.reason, collided.recorded, collided.writes], ["collision", "collision", true, 1]);
  const before = await readback(s.mf);
  assert.equal((await lc(s.mf, "installStop", { epoch, request_id: STOP1 })).ok, true);
  const mf = await s.restart();

  assert.deepEqual((await status(mf)).operations, { pending: 0, blocked: 1, settled: 0 });
  // Zero redispatch: a replay is tracked, and recovery refuses on the persisted collision fence.
  const replay = await admission(mf, { epoch, generation });
  assert.deepEqual([replay.status, replay.state, replay.writes], ["tracked", "blocked", 0]);
  const recovered = await post(mf, "/reconcile", { key: KEY, body: BODY, epoch, generation });
  assert.deepEqual([recovered.status, recovered.reason, recovered.writes], ["refused", "collision_fail_closed", 0]);
  // No release and no resume while the collision stands.
  const release = await lc(mf, "releaseGeneration", { epoch, generation });
  assert.deepEqual([release.ok, release.error], [false, "unresolved_operations"]);
  const resume = await lc(mf, "resume", { epoch, stop_request_id: STOP1, evidence: { fence: true, drain: true } });
  assert.deepEqual([resume.ok, resume.error], [false, "generation_active"]);
  // The foreign object is exactly what it was before the collision, after the restart.
  const after = await readback(mf);
  assert.deepEqual([after.text, after.etag, after.provenance], [FOREIGN, before.etag, null]);
  assert.deepEqual(await writesOf(mf), { puts: 0, deletes: 0 });
});

test("a pre-existing byte-identical receipt is a collision, not the authorized write: a recorded collision never settles", async (t) => {
  const s = await session(t);
  const { epoch, generation } = await open(s.mf);
  // Identical bytes, but written by no operation of ours: no provenance.
  assert.equal((await post(s.mf, "/r2/put-if-absent", { key: PHYSICAL, body: BODY })).created, true);
  await resetWrites(s.mf);
  const r = await admission(s.mf, { epoch, generation });
  assert.deepEqual([r.status, r.reason, r.recorded, r.writes], ["collision", "collision", true, 1]);
  assert.equal((await status(s.mf)).operations.settled, 0);
  const mf = await s.restart();
  const recovered = await post(mf, "/reconcile", { key: KEY, body: BODY, epoch, generation });
  assert.deepEqual([recovered.status, recovered.reason, recovered.writes], ["refused", "collision_fail_closed", 0]);
  assert.equal((await readback(mf)).provenance, null);
  assert.deepEqual(await writesOf(mf), { puts: 0, deletes: 0 });
});

// The crash window: R2 refused the PUT, the process is gone before the collision is recorded. Nothing
// fences the operation then, so recovery must rely on provenance: identical bytes without our provenance
// must block, never settle.
test("a crash between collision observation and recording cannot settle an identical foreign receipt: provenance blocks it", async (t) => {
  const s = await session(t);
  const { epoch, generation } = await open(s.mf);
  assert.equal((await post(s.mf, "/r2/put-if-absent", { key: PHYSICAL, body: BODY })).created, true);
  await resetWrites(s.mf);
  const crashed = await admission(s.mf, { epoch, generation, fault: "crash-after-collision-observed" });
  assert.deepEqual([crashed.status, crashed.stage, crashed.state, crashed.writes], ["crashed", "after-collision-observed", "pending", 1]);
  assert.equal((await status(s.mf)).operations.pending, 1);
  assert.equal((await lc(s.mf, "installStop", { epoch, request_id: STOP1 })).ok, true);
  const mf = await s.restart();

  const recovered = await post(mf, "/reconcile", { key: KEY, body: BODY, epoch, generation });
  assert.deepEqual([recovered.status, recovered.state, recovered.reason, recovered.writes], ["blocked", "blocked", "ambiguous", 0]);
  assert.deepEqual((await status(mf)).operations, { pending: 0, blocked: 1, settled: 0 });
  const release = await lc(mf, "releaseGeneration", { epoch, generation });
  assert.deepEqual([release.ok, release.error], [false, "unresolved_operations"]);
  const replay = await admission(mf, { epoch, generation });
  assert.deepEqual([replay.status, replay.state, replay.writes], ["tracked", "blocked", 0]);
  const after = await readback(mf);
  assert.deepEqual([after.text, after.provenance], [BODY, null]);
  assert.deepEqual(await writesOf(mf), { puts: 0, deletes: 0 });
});
