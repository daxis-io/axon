// Unregistered COUNT lifecycle DO, run under the pinned workerd (Miniflare) with SQLite storage.
// The test-only Worker entry below is appended to the module source; it is never deployed.
import assert from "node:assert/strict";
import { mkdir, mkdtemp, readdir, readFile, rm } from "node:fs/promises";
import { homedir } from "node:os";
import { createRequire } from "node:module";
import { join } from "node:path";
import { test } from "node:test";

const require = createRequire(process.env.AXON_COUNT_RUNTIME_PACKAGE ??
  new URL("../../../scan-leaf-worker/package.json", import.meta.url));
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");

const source = await readFile(new URL("../src/count-lifecycle.js", import.meta.url), "utf8");
const scope = "scope-a";
const digest = (ch) => ch.repeat(64);
const EXEC = digest("c");
const RECORD = digest("e");
const RECORD2 = digest("f");
const persistRootBase = process.env.AXON_COUNT_LIFECYCLE_ROOT ?? join(homedir(), "axon", ".polly-targets");

// Fake verifier. The trusted-looking inputs are test-only: a real verifier checks canonical evidence.
// `hold` is an explicit barrier: the verifier signals entry, then waits for /release.
const harness = `
// Barriers are plain flags polled inside each request. A promise created in one request cannot be
// settled by a later request under workerd (handle_cross_request_promise_resolution), so no promise
// crosses requests here.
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
export class TestLifecycle extends CountLifecycle {
  static verifier = {
    async settle(intent, evidence) {
      if (evidence.hold) {
        const h = hold(evidence.hold);
        h.entered = true;
        while (!h.open) await pause();
      }
      if (evidence.observe === "settled") return { outcome: "settled", result: { record: intent.record_sha256 } };
      if (evidence.observe === "ambiguous") return { outcome: "ambiguous" };
      if (evidence.observe === "absent") return { outcome: "absent" };
      if (evidence.observe === "throw") throw new Error("verifier unavailable");
      return null;
    },
    async resume(evidence) {
      return { publicationFenced: evidence.fence === true, providerDrained: evidence.drain === true };
    },
  };
}
export class ClosedLifecycle extends CountLifecycle {}
const METHODS = new Set(["status", "installStop", "acquireGeneration", "releaseGeneration",
  "registerIntent", "settleIntent", "resume"]);
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/await") {
      const h = hold(url.searchParams.get("key"));
      while (!h.entered) await new Promise((resolve) => setTimeout(resolve, 5));
      return Response.json({ ok: true });
    }
    if (url.pathname === "/release") {
      hold(url.searchParams.get("key")).open = true;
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

async function boot(persistRoot, bindings = { COUNT_LIFECYCLE_SCOPE: scope }) {
  return new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false },
    resourcePersistencePath: persistRoot,
    workers: [{
      name: "lifecycle", modules: true, compatibilityDate: "2026-11-01",
      script: source + harness,
      bindings,
      durableObjects: {
        LIFECYCLE: { className: "TestLifecycle", useSQLite: true },
        CLOSED: { className: "ClosedLifecycle", useSQLite: true },
      },
    }],
  }));
}

// A test-owned persistence directory, removed with its Miniflare instance when the test ends.
async function session(t, bindings) {
  await mkdir(persistRootBase, { recursive: true });
  const dir = await mkdtemp(join(persistRootBase, "count-lifecycle-"));
  const box = { mf: await boot(dir, bindings) };
  t.after(async () => {
    await box.mf.dispose();
    await rm(dir, { recursive: true, force: true });
  });
  return {
    dir,
    get mf() { return box.mf; },
    async restart() {
      await box.mf.dispose();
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

// The test is the caller. It "dispatches" a provider mutation only on disposition "dispatch".
const provider = () => ({ calls: [] });
async function submit(mf, fake, args) {
  const reply = await call(mf, "registerIntent", args);
  if (reply.disposition === "dispatch") fake.calls.push(args.intent.execution_id);
  return reply;
}

const intent = (executionId = EXEC, recordSha = RECORD, bytes = 1024) => ({
  kind: "publish_execution_record", execution_id: executionId, record_sha256: recordSha, bytes,
});
const idFor = (n) => n.toString(16).padStart(64, "0");

test("the lifecycle module is not imported or bound by any production entry or config", async () => {
  const worker = new URL("../", import.meta.url);
  const sources = (await readdir(new URL("src/", worker)))
    .filter(name => name.endsWith(".js") && name !== "count-lifecycle.js")
    .map(name => new URL(`src/${name}`, worker));
  const configs = (await readdir(worker)).filter(name => name.endsWith(".toml")).map(name => new URL(name, worker));
  configs.push(new URL("tools/private-bridge/wrangler.toml", worker));
  for (const path of [...sources, ...configs]) {
    const text = await readFile(path, "utf8");
    assert.doesNotMatch(text, /count-lifecycle|CountLifecycle/, path.pathname);
  }
});

test("STOP-first: a registration after STOP makes zero provider calls", async (t) => {
  const s = await session(t);
  const fake = provider();
  assert.equal((await call(s.mf, "acquireGeneration", { epoch: 1 })).generation, 1);
  assert.deepEqual(await call(s.mf, "installStop", { epoch: 1 }), { ok: true, stop_epoch: 1, replayed: false });
  assert.deepEqual(await submit(s.mf, fake, { epoch: 1, generation: 1, intent: intent() }),
    { ok: false, error: "stopped" });
  assert.deepEqual(fake.calls, []);
  assert.equal((await call(s.mf, "installStop", { epoch: 1 })).replayed, true);
  const status = await call(s.mf, "status", {});
  assert.deepEqual(status.stop, { installed: true, epoch: 1 });
  assert.deepEqual(status.publication, { fenced: false });
  assert.deepEqual(status.provider, { drained: false });
  assert.deepEqual(status.intents, { pending: 0, blocked: 0, settled: 0 });
  assert.deepEqual(await call(s.mf, "releaseGeneration", { epoch: 1, generation: 1 }), { ok: true, released: 1 });
});

test("intent-first: STOP stays pending across re-instantiation; tracked result is never re-dispatched", async (t) => {
  const s = await session(t);
  const fake = provider();
  await call(s.mf, "acquireGeneration", { epoch: 1 });
  // Caller A registers first and dispatches once; caller B then installs STOP.
  assert.equal((await submit(s.mf, fake, { epoch: 1, generation: 1, intent: intent() })).disposition, "dispatch");
  assert.deepEqual(fake.calls, [EXEC]);
  assert.equal((await call(s.mf, "installStop", { epoch: 1 }, { ns: "lifecycle" })).ok, true);

  await s.restart();
  const before = await call(s.mf, "status", {});
  assert.deepEqual(before.stop, { installed: true, epoch: 1 });
  assert.deepEqual(before.intents, { pending: 1, blocked: 0, settled: 0 });

  // Replay across the reset: the identity is still pending, no new dispatch.
  assert.deepEqual(await submit(s.mf, fake, { epoch: 1, generation: 1, intent: intent() }),
    { ok: true, disposition: "tracked", state: "pending", reason: null, result: null });
  assert.deepEqual(fake.calls, [EXEC]);

  // Pending work blocks release, a new generation and resume.
  assert.deepEqual(await call(s.mf, "releaseGeneration", { epoch: 1, generation: 1 }),
    { ok: false, error: "unresolved_intents", unresolved: 1 });
  assert.equal((await call(s.mf, "acquireGeneration", { epoch: 1 })).error, "stopped");
  assert.deepEqual(await call(s.mf, "resume", { epoch: 1, evidence: { fence: true, drain: true } }),
    { ok: false, error: "generation_active", generation: 1 });

  // Ambiguous and absent observations do not settle; they block.
  assert.deepEqual(await call(s.mf, "settleIntent", { epoch: 1, execution_id: EXEC, evidence: { observe: "ambiguous" } }),
    { ok: true, disposition: "not_settled", state: "blocked", reason: "ambiguous" });
  assert.deepEqual(await call(s.mf, "settleIntent", { epoch: 1, execution_id: EXEC, evidence: { observe: "absent" } }),
    { ok: true, disposition: "not_settled", state: "blocked", reason: "absent" });
  assert.equal((await call(s.mf, "status", {})).intents.blocked, 1);

  // A later trusted settlement completes the prior intent even though STOP is installed.
  assert.deepEqual(await call(s.mf, "settleIntent", { epoch: 1, execution_id: EXEC, evidence: { observe: "settled" } }),
    { ok: true, disposition: "settled", state: "settled", result: { record: RECORD } });
  await s.restart();
  assert.deepEqual(await submit(s.mf, fake, { epoch: 1, generation: 1, intent: intent() }),
    { ok: true, disposition: "tracked", state: "settled", reason: null, result: { record: RECORD } });
  assert.deepEqual(fake.calls, [EXEC], "the provider was dispatched exactly once");
  assert.deepEqual(await call(s.mf, "releaseGeneration", { epoch: 1, generation: 1 }), { ok: true, released: 1 });
});

test("two callers with an explicit barrier: STOP lands while a settlement is in flight", async (t) => {
  const s = await session(t);
  const fake = provider();
  await call(s.mf, "acquireGeneration", { epoch: 1 });
  await submit(s.mf, fake, { epoch: 1, generation: 1, intent: intent() });

  const settling = call(s.mf, "settleIntent", { epoch: 1, execution_id: EXEC,
    evidence: { hold: "barrier-1", observe: "settled" } });
  // The barrier: the verifier has been entered, so the settlement is genuinely in flight.
  await s.mf.dispatchFetch("http://lifecycle.invalid/await?key=barrier-1");
  assert.deepEqual(await call(s.mf, "installStop", { epoch: 1 }), { ok: true, stop_epoch: 1, replayed: false });
  assert.deepEqual((await call(s.mf, "status", {})).intents, { pending: 1, blocked: 0, settled: 0 });

  await s.mf.dispatchFetch("http://lifecycle.invalid/release?key=barrier-1");
  assert.deepEqual(await settling, { ok: true, disposition: "settled", state: "settled", result: { record: RECORD } });
  assert.deepEqual(fake.calls, [EXEC]);
});

test("caller-supplied booleans, throws and malformed evidence never settle", async (t) => {
  const s = await session(t);
  const fake = provider();
  await call(s.mf, "acquireGeneration", { epoch: 1 });
  await submit(s.mf, fake, { epoch: 1, generation: 1, intent: intent() });
  assert.deepEqual(await call(s.mf, "settleIntent", { epoch: 1, execution_id: EXEC, evidence: { settled: true } }),
    { ok: false, error: "evidence_unverified" });
  assert.deepEqual(await call(s.mf, "settleIntent", { epoch: 1, execution_id: EXEC, evidence: { observe: "throw" } }),
    { ok: false, error: "evidence_unverified" });
  assert.deepEqual((await call(s.mf, "status", {})).intents, { pending: 1, blocked: 0, settled: 0 });
  assert.deepEqual(await call(s.mf, "settleIntent", { epoch: 1, execution_id: EXEC, evidence: { observe: "settled" } }),
    { ok: true, disposition: "settled", state: "settled", result: { record: RECORD } });
});

test("closed by default: no verifier means no settlement and no resume", async (t) => {
  const s = await session(t);
  const fake = provider();
  assert.equal((await call(s.mf, "acquireGeneration", { epoch: 1 }, { ns: "closed" })).generation, 1);
  assert.equal((await call(s.mf, "registerIntent", { epoch: 1, generation: 1, intent: intent() }, { ns: "closed" })).disposition, "dispatch");
  fake.calls.push(EXEC);
  assert.deepEqual(await call(s.mf, "settleIntent", { epoch: 1, execution_id: EXEC, evidence: { observe: "settled" } },
    { ns: "closed" }), { ok: false, error: "settlement_unverified", state: "pending" });
  assert.equal((await call(s.mf, "installStop", { epoch: 1 }, { ns: "closed" })).ok, true);
  assert.deepEqual(await call(s.mf, "resume", { epoch: 1, evidence: { fence: true, drain: true } }, { ns: "closed" }),
    { ok: false, error: "generation_active", generation: 1 });
  // With no intent left and the generation released, the only refusal left is the closed seam.
  assert.deepEqual(await call(s.mf, "releaseGeneration", { epoch: 1, generation: 1 }, { ns: "closed" }),
    { ok: false, error: "unresolved_intents", unresolved: 1 });
  // A clean closed object with nothing outstanding reaches the seam, which is closed.
  const clean = await session(t);
  const closed = { ns: "closed" };
  assert.equal((await call(clean.mf, "acquireGeneration", { epoch: 1 }, closed)).generation, 1);
  assert.deepEqual(await call(clean.mf, "releaseGeneration", { epoch: 1, generation: 1 }, closed), { ok: true, released: 1 });
  assert.equal((await call(clean.mf, "installStop", { epoch: 1 }, closed)).ok, true);
  assert.deepEqual(await call(clean.mf, "resume", { epoch: 1, evidence: { fence: true, drain: true } }, closed),
    { ok: false, error: "resume_closed" });
  assert.equal((await call(s.mf, "status", {}, { ns: "closed" })).resume_verifier, false);
});

test("allocation stays closed without a trusted deployment-pinned scope", async (t) => {
  const s = await session(t);
  // The object name differs from the pinned scope: not this physical scope.
  assert.deepEqual(await call(s.mf, "acquireGeneration", { epoch: 1 }, { name: "scope-b" }),
    { ok: false, error: "allocation_closed" });
  assert.equal((await call(s.mf, "status", {}, { name: "scope-b" })).trusted_scope, false);
  assert.equal((await call(s.mf, "status", {})).trusted_scope, true);

  // No pin at all: the STOP still installs, allocation does not.
  const bare = await session(t, {});
  assert.deepEqual(await call(bare.mf, "acquireGeneration", { epoch: 1 }), { ok: false, error: "allocation_closed" });
  assert.deepEqual(await submit(bare.mf, provider(), { epoch: 1, generation: 1, intent: intent() }),
    { ok: false, error: "allocation_closed" });
  assert.equal((await call(bare.mf, "installStop", { epoch: 1 })).ok, true);
  assert.equal((await call(bare.mf, "status", {})).trusted_scope, false);
});

test("stale epoch, stale generation, stale release and resume are rejected", async (t) => {
  const s = await session(t);
  const fake = provider();
  await call(s.mf, "acquireGeneration", { epoch: 1 });
  assert.equal((await submit(s.mf, fake, { epoch: 1, generation: 2, intent: intent() })).error, "stale_generation");
  assert.equal((await submit(s.mf, fake, { epoch: 2, generation: 1, intent: intent() })).error, "stale_epoch");
  assert.equal((await call(s.mf, "releaseGeneration", { epoch: 1, generation: 2 })).error, "stale_generation");
  assert.equal((await call(s.mf, "installStop", { epoch: 2 })).error, "future_epoch");
  assert.equal((await call(s.mf, "installStop", { epoch: 0 })).error, "invalid_epoch");
  assert.deepEqual(fake.calls, []);

  await call(s.mf, "installStop", { epoch: 1 });
  assert.deepEqual(await call(s.mf, "resume", { epoch: 1, evidence: { fence: true } }),
    { ok: false, error: "generation_active", generation: 1 });
  assert.deepEqual(await call(s.mf, "releaseGeneration", { epoch: 1, generation: 1 }), { ok: true, released: 1 });

  // Fence alone is recorded as verified, but does not resume.
  assert.deepEqual(await call(s.mf, "resume", { epoch: 1, evidence: { fence: true } }),
    { ok: false, error: "resume_not_verified", publication_fenced: true, provider_drained: false });
  let status = await call(s.mf, "status", {});
  assert.deepEqual([status.publication, status.provider, status.stop.installed], [{ fenced: true }, { drained: false }, true]);
  // Drain alone (fence not verified) overwrites the recorded facts; neither completes.
  assert.equal((await call(s.mf, "resume", { epoch: 1, evidence: { drain: true } })).error, "resume_not_verified");
  assert.deepEqual((await call(s.mf, "status", {})).publication, { fenced: false });

  assert.deepEqual(await call(s.mf, "resume", { epoch: 1, evidence: { fence: true, drain: true } }),
    { ok: true, resumed: true, epoch: 2 });
  status = await call(s.mf, "status", {});
  assert.deepEqual([status.epoch, status.stop, status.publication, status.provider], [2, { installed: false, epoch: null }, { fenced: false }, { drained: false }]);

  // Old epoch replays are stale; the new epoch allocates.
  assert.equal((await call(s.mf, "installStop", { epoch: 1 })).error, "stale_epoch");
  assert.equal((await call(s.mf, "resume", { epoch: 1, evidence: { fence: true, drain: true } })).error, "stale_epoch");
  assert.deepEqual(await call(s.mf, "acquireGeneration", { epoch: 2 }), { ok: true, epoch: 2, generation: 2 });
});

test("bounds and shape validation fail closed", async (t) => {
  const s = await session(t);
  const fake = provider();
  await call(s.mf, "acquireGeneration", { epoch: 1 });
  const invalidIntents = [
    { ...intent(), execution_id: "ABC" },
    { ...intent(), extra: true },
    { ...intent(), kind: "other" },
    { ...intent(), bytes: 0 },
    { ...intent(), bytes: 64 * 1024 * 1024 + 1 },
    { ...intent(), record_sha256: "xyz" },
    null,
  ];
  for (const bad of invalidIntents) {
    assert.equal((await submit(s.mf, fake, { epoch: 1, generation: 1, intent: bad })).error, "invalid_intent");
  }
  assert.equal((await submit(s.mf, fake, { epoch: 1, generation: 0, intent: intent() })).error, "invalid_intent");
  assert.equal((await submit(s.mf, fake, { epoch: 1.5, generation: 1, intent: intent() })).error, "invalid_intent");

  for (let n = 1; n <= 16; n++) {
    assert.equal((await submit(s.mf, fake, { epoch: 1, generation: 1, intent: intent(idFor(n)) })).disposition, "dispatch");
  }
  assert.equal((await submit(s.mf, fake, { epoch: 1, generation: 1, intent: intent(idFor(17)) })).error, "intent_limit");
  assert.equal(fake.calls.length, 16);

  assert.deepEqual(await call(s.mf, "settleIntent", { epoch: 1, execution_id: "not-a-digest", evidence: {} }),
    { ok: false, error: "invalid_settlement" });
  assert.deepEqual(await call(s.mf, "settleIntent", { epoch: 1, execution_id: EXEC,
    evidence: { pad: "x".repeat(9 * 1024) } }), { ok: false, error: "invalid_settlement" });
  assert.deepEqual(await call(s.mf, "settleIntent", { epoch: 1, execution_id: digest("9"), evidence: { observe: "settled" } }),
    { ok: false, error: "unknown_intent" });
  assert.equal((await call(s.mf, "resume", { epoch: 1, evidence: { pad: "x".repeat(9 * 1024) } })).error, "invalid_resume");
});

// Regression: an admitted create stays unresolved; a later remove gets a positive reply and settles only
// itself. Release stays refused and the same generation stays held across restart until the create settles.
test("an unresolved create keeps its generation held across a positive remove settlement and restart", async (t) => {
  const s = await session(t);
  const fake = provider();
  const CREATE = EXEC;
  const REMOVE = digest("d");
  assert.equal((await call(s.mf, "acquireGeneration", { epoch: 1 })).generation, 1);
  assert.equal((await submit(s.mf, fake, { epoch: 1, generation: 1, intent: intent(CREATE) })).disposition, "dispatch");
  assert.equal((await submit(s.mf, fake, { epoch: 1, generation: 1, intent: intent(REMOVE, RECORD2) })).disposition, "dispatch");

  // The remove gets a positive reply and settles only its own intent.
  assert.deepEqual(await call(s.mf, "settleIntent", { epoch: 1, execution_id: REMOVE,
    evidence: { observe: "settled" } }), { ok: true, disposition: "settled", state: "settled", result: { record: RECORD2 } });

  const assertHeld = async (label) => {
    assert.deepEqual(await call(s.mf, "releaseGeneration", { epoch: 1, generation: 1 }),
      { ok: false, error: "unresolved_intents", unresolved: 1 }, `${label}: release refused`);
    assert.equal((await call(s.mf, "acquireGeneration", { epoch: 1 })).error, "generation_active", `${label}: generation still held`);
    const status = await call(s.mf, "status", {});
    assert.deepEqual(status.generation, { active: 1 }, `${label}: same generation`);
    assert.deepEqual(status.intents, { pending: 1, blocked: 0, settled: 1 }, `${label}: only remove settled`);
  };
  await assertHeld("before restart");
  await s.restart();
  await assertHeld("after restart");

  // The create still cannot be cleared by the remove's reply: its replay is tracked and never re-dispatched.
  assert.deepEqual(await submit(s.mf, fake, { epoch: 1, generation: 1, intent: intent(CREATE) }),
    { ok: true, disposition: "tracked", state: "pending", reason: null, result: null });
  assert.deepEqual(fake.calls, [CREATE, REMOVE]);

  // Only the create's own settlement releases the generation.
  assert.equal((await call(s.mf, "settleIntent", { epoch: 1, execution_id: CREATE,
    evidence: { observe: "settled" } })).state, "settled");
  assert.deepEqual(await call(s.mf, "releaseGeneration", { epoch: 1, generation: 1 }), { ok: true, released: 1 });
});

test("conflicting duplicate identity fails closed without a second dispatch", async (t) => {
  const s = await session(t);
  const fake = provider();
  await call(s.mf, "acquireGeneration", { epoch: 1 });
  assert.equal((await submit(s.mf, fake, { epoch: 1, generation: 1, intent: intent() })).disposition, "dispatch");
  assert.equal((await submit(s.mf, fake, { epoch: 1, generation: 1, intent: intent(EXEC, RECORD2) })).error, "identity_conflict");
  assert.equal((await submit(s.mf, fake, { epoch: 1, generation: 1, intent: intent(EXEC, RECORD, 2048) })).error, "identity_conflict");
  assert.deepEqual(fake.calls, [EXEC]);
});

test("the persisted SQLite state is the real durable record across a Miniflare restart", async (t) => {
  const s = await session(t);
  await call(s.mf, "acquireGeneration", { epoch: 1 });
  await submit(s.mf, provider(), { epoch: 1, generation: 1, intent: intent() });
  await call(s.mf, "installStop", { epoch: 1 });
  const files = await readdir(s.dir, { recursive: true });
  assert.ok(files.some(name => name.endsWith(".sqlite")), `durable object sqlite present: ${files.join(", ")}`);
  await s.restart();
  assert.equal((await call(s.mf, "status", {})).intents.pending, 1);
});
