// STOP acknowledgement provenance for the unregistered COUNT lifecycle, under the pinned Miniflare/workerd
// with SQLite storage. The test-only Worker entry is appended to the merged src/count-lifecycle.js; it is
// never deployed. The joined native path that produces a real acknowledgement is covered by
// test/count-receiver-admission.test.mjs (native binaries required). This file pins the authority rules:
// exact proof, live witness drift, generic fail-closed, read-only trust, and refused resume.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

// Dependency resolution follows CI: `npm ci` in scan-leaf-worker, then `node --test` here.
const require = createRequire(process.env.AXON_COUNT_RUNTIME_PACKAGE ??
  new URL("../../../scan-leaf-worker/package.json", import.meta.url));
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");

const source = await readFile(new URL("../src/count-lifecycle.js", import.meta.url), "utf8");
const scope = "scope-a";
const sha = (label) => createHash("sha256").update(label).digest("hex");
const STOP = sha("stop request A");
const STOP_B = sha("stop request B");
const TASK = sha("admitted native task");
const FENCE = sha("verified fence evidence");
const OWNER = sha("marker owner");
// The live durable witness the joined adapter would report: the exact journal rows, here a fixed string.
const WITNESS = JSON.stringify([{ seq: 20, state: "settled", body_hex: "aa" }]);
const LIVE = { owner: OWNER, task: TASK, witness: WITNESS };

// The exact identity the joined settlement path would present for the current STOP and generation.
const proofFor = (overrides = {}) => ({
  owner: OWNER, scope, epoch: 1, stop_request_id: STOP, stop_seq: 1, generation: 1,
  task: TASK, fence: FENCE, witness: WITNESS, ...overrides,
});
// What stopAck returns: the identity without the witness, which is compared live and never returned.
const ackOf = (proof) => {
  const { witness, ...identity } = proof;
  return identity;
};

// Test-only seams, appended to the merged source. Probe methods are shared by both classes. The live
// witness is a table the test sets the way the joined adapter's synchronous read would report it.
const harness = `
const WRITES = new Set(["INSERT", "UPDATE", "DELETE", "REPLACE", "CREATE", "DROP", "ALTER"]);
export class ProbeLifecycle extends CountLifecycle {
  // Test verifier: resume evidence is the caller's booleans, as in the qualification harness.
  static verifier = {
    async settle() { return null; },
    async resume(identity, evidence) {
      return { publicationFenced: evidence.fence === true, providerDrained: evidence.drain === true };
    },
  };
  #writes = 0;

  constructor(ctx, env) {
    super(ctx, env);
    const sql = ctx.storage.sql;
    const exec = sql.exec.bind(sql);
    sql.exec = (query, ...args) => {
      if (WRITES.has(query.trim().split(" ")[0].toUpperCase())) this.#writes += 1;
      return exec(query, ...args);
    };
    ctx.blockConcurrencyWhile(async () => {
      ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS witness_live (id INTEGER PRIMARY KEY CHECK (id = 1), owner TEXT, task TEXT, witness TEXT)");
      ctx.storage.sql.exec("INSERT OR IGNORE INTO witness_live (id, owner, task, witness) VALUES (1, NULL, NULL, NULL)");
    });
  }

  writeCount() { return { ok: true, sql: this.#writes }; }

  ackStop(proof) {
    let refusal;
    try {
      return this.ctx.storage.transactionSync(() => {
        this.ctx.storage.sql.exec("UPDATE lifecycle SET fenced = 1 WHERE id = 1");
        const minted = this[mintStopAck](proof);
        if (!minted.ok) {
          refusal = minted;
          throw new Error("rolled back");
        }
        return minted;
      });
    } catch {
      return refusal ?? { ok: false, error: "rolled_back" };
    }
  }

  // Test-only: sets the publication flag directly, as a fence observation would, with the generation held.
  fenceForTest() {
    this.ctx.storage.transactionSync(() => this.ctx.storage.sql.exec("UPDATE lifecycle SET fenced = 1 WHERE id = 1"));
    return { ok: true };
  }

  mintDirect(proof) {
    return this.ctx.storage.transactionSync(() => this[mintStopAck](proof));
  }

  proofRows() {
    return this.ctx.storage.sql.exec("SELECT epoch, stop_request_id, stop_seq, generation, identity, witness FROM stop_ack ORDER BY epoch, stop_seq, generation").toArray();
  }

  legacyState() {
    this.ctx.storage.transactionSync(() => {
      this.ctx.storage.sql.exec("DROP TABLE stop_ack");
      this.ctx.storage.sql.exec("UPDATE lifecycle SET fenced = 1 WHERE id = 1");
    });
    return { ok: true };
  }
}

// The joined-adapter stand-in: its witness is whatever the test last set as live.
export class StopAckLifecycle extends ProbeLifecycle {
  [stopAckWitness]() {
    const row = this.ctx.storage.sql.exec("SELECT owner, task, witness FROM witness_live WHERE id = 1").one();
    return row.owner === null ? null : { owner: row.owner, task: row.task, witness: row.witness };
  }

  setLive(args) {
    this.ctx.storage.transactionSync(() => this.ctx.storage.sql.exec(
      "UPDATE witness_live SET owner = ?, task = ?, witness = ? WHERE id = 1", args.owner ?? null, args.task ?? null, args.witness ?? null));
    return { ok: true };
  }
}

// The generic base lifecycle: no joined adapter and therefore no witness.
// The generic base has no verifier, so no resume is verifiable and none can fence it.
export class GenericLifecycle extends ProbeLifecycle {
  static verifier = null;
}

const METHODS = new Set(["status", "installStop", "acquireGeneration", "releaseGeneration", "resume",
  "stopAck", "ackStop", "mintDirect", "proofRows", "legacyState", "writeCount", "setLive", "fenceForTest"]);
const CLASSES = { lifecycle: "LIFECYCLE", generic: "GENERIC" };

export default {
  async fetch(request, env) {
    const [, ns, name, method] = new URL(request.url).pathname.split("/");
    if (request.method !== "POST" || !(ns in CLASSES) || !METHODS.has(method)) {
      return Response.json({ error: "not_found" }, { status: 404 });
    }
    const args = await request.json();
    return Response.json(await env[CLASSES[ns]].getByName(name)[method](args));
  },
};`;

async function boot(persistRoot, bindings) {
  return new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false },
    resourcePersistencePath: persistRoot,
    workers: [{
      name: "stop-ack", modules: true, compatibilityDate: "2026-11-01",
      script: source + harness,
      bindings,
      durableObjects: {
        LIFECYCLE: { className: "StopAckLifecycle", useSQLite: true },
        GENERIC: { className: "GenericLifecycle", useSQLite: true },
      },
    }],
  }));
}

// Each session owns a temp directory and removes it when the test ends. Restart reuses that directory.
async function session(t) {
  const dir = await mkdtemp(join(tmpdir(), "count-stop-ack-"));
  const bindings = { COUNT_LIFECYCLE_SCOPE: scope };
  const box = { mf: await boot(dir, bindings) };
  t.after(async () => {
    await box.mf.dispose();
    await rm(dir, { recursive: true, force: true });
  });
  return {
    get mf() { return box.mf; },
    async restart() {
      await box.mf.dispose();
      box.mf = await boot(dir, bindings);
      return box.mf;
    },
  };
}

async function call(mf, method, args = {}, ns = "lifecycle") {
  const response = await mf.dispatchFetch(`http://lifecycle.invalid/${ns}/${scope}/${method}`, {
    method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(args),
  });
  return response.json();
}

// Installs a STOP while one generation is held, the order the joined path uses, with the live joined state set.
async function stoppedWhileHeld(mf, request = STOP) {
  assert.deepEqual(await call(mf, "setLive", LIVE), { ok: true });
  assert.deepEqual(await call(mf, "acquireGeneration", { epoch: 1 }), { ok: true, epoch: 1, generation: 1 });
  assert.equal((await call(mf, "installStop", { epoch: 1, request_id: request })).ok, true);
}

test("a fenced joined acknowledgement mints one exact proof that stays trusted across restart", async (t) => {
  const sess = await session(t);
  await stoppedWhileHeld(sess.mf);
  assert.deepEqual(await call(sess.mf, "stopAck"), { ok: true, trusted: false });

  assert.deepEqual(await call(sess.mf, "ackStop", proofFor()), { ok: true, disposition: "minted" });
  const trusted = await call(sess.mf, "stopAck");
  assert.deepEqual(trusted, { ok: true, trusted: true, ack: ackOf(proofFor()) });

  const mf = await sess.restart();
  assert.deepEqual(await call(mf, "stopAck"), trusted, "the exact proof is durable across restart");
  assert.equal((await call(mf, "status")).publication.fenced, true);

  // Replaying the same acknowledgement after restart writes no new proof row.
  const rows = await call(mf, "proofRows");
  assert.deepEqual(await call(mf, "ackStop", proofFor()), { ok: true, disposition: "replayed" });
  assert.deepEqual(await call(mf, "proofRows"), rows);
  assert.equal(rows.length, 1);
});

test("a proof is refused for any identity other than the current STOP, generation, epoch or scope, and rolls the fence back", async (t) => {
  const cases = [
    [{ stop_request_id: STOP_B }, "stop_ack_identity_mismatch"],
    [{ stop_seq: 2 }, "stop_ack_identity_mismatch"],
    [{ generation: 2 }, "stop_ack_identity_mismatch"],
    [{ epoch: 2 }, "stop_ack_identity_mismatch"],
    [{ scope: "scope-b" }, "stop_ack_identity_mismatch"],
    [{ owner: "not a valid owner!" }, "invalid_stop_ack"],
    [{ fence: "f".repeat(64).slice(1) }, "invalid_stop_ack"],
  ];
  for (const [overrides, error] of cases) {
    const sess = await session(t);
    await stoppedWhileHeld(sess.mf);
    assert.deepEqual(await call(sess.mf, "ackStop", proofFor(overrides)), { ok: false, error },
      JSON.stringify(overrides));
    assert.equal((await call(sess.mf, "status")).publication.fenced, false, "a refused proof leaves the fence unset");
    assert.deepEqual(await call(sess.mf, "proofRows"), []);
    assert.deepEqual(await call(sess.mf, "stopAck"), { ok: true, trusted: false });
  }
});

test("a proof without a fence is refused, and so is a proof after the generation is released", async (t) => {
  const sess = await session(t);
  await stoppedWhileHeld(sess.mf);
  assert.deepEqual(await call(sess.mf, "mintDirect", proofFor()), { ok: false, error: "stop_not_fenced" });
  assert.deepEqual(await call(sess.mf, "proofRows"), []);

  assert.deepEqual(await call(sess.mf, "releaseGeneration", { epoch: 1, generation: 1 }), { ok: true, released: 1 });
  assert.deepEqual(await call(sess.mf, "ackStop", proofFor()), { ok: false, error: "stop_ack_identity_mismatch" });
  assert.deepEqual(await call(sess.mf, "proofRows"), []);
});

test("a conflicting proof for the same STOP installation and generation is refused; the first one stays", async (t) => {
  const sess = await session(t);
  await stoppedWhileHeld(sess.mf);
  assert.deepEqual(await call(sess.mf, "ackStop", proofFor()), { ok: true, disposition: "minted" });
  const rows = await call(sess.mf, "proofRows");

  const conflicting = proofFor({ fence: sha("different fence evidence") });
  assert.deepEqual(await call(sess.mf, "ackStop", conflicting), { ok: false, error: "stop_ack_conflict" });
  assert.deepEqual(await call(sess.mf, "proofRows"), rows);
  assert.deepEqual((await call(sess.mf, "stopAck")).ack, ackOf(proofFor()));
});

test("a refused resume sets the fence flag but never establishes a trusted acknowledgement", async (t) => {
  // Without a proof: the refused resume's observed fence is only the flag.
  const bare = await session(t);
  await stoppedWhileHeld(bare.mf);
  assert.deepEqual(await call(bare.mf, "releaseGeneration", { epoch: 1, generation: 1 }), { ok: true, released: 1 });
  assert.deepEqual(await call(bare.mf, "resume", { epoch: 1, stop_request_id: STOP, evidence: { fence: true, drain: false } }),
    { ok: false, error: "resume_not_verified", publication_fenced: true, provider_drained: false });
  assert.equal((await call(bare.mf, "status")).publication.fenced, true);
  assert.deepEqual(await call(bare.mf, "stopAck"), { ok: true, trusted: false });
  assert.deepEqual(await call(bare.mf, "proofRows"), []);

  // With a proof, while the generation is held: the refused resume neither mints nor changes the proof.
  const proven = await session(t);
  await stoppedWhileHeld(proven.mf);
  assert.equal((await call(proven.mf, "ackStop", proofFor())).disposition, "minted");
  const rows = await call(proven.mf, "proofRows");
  assert.deepEqual(await call(proven.mf, "resume", { epoch: 1, stop_request_id: STOP, evidence: { fence: true, drain: true } }),
    { ok: false, error: "generation_active", generation: 1 }, "resume stays blocked while the generation is held");
  assert.equal((await call(proven.mf, "stopAck")).trusted, true);
  assert.deepEqual(await call(proven.mf, "releaseGeneration", { epoch: 1, generation: 1 }), { ok: true, released: 1 });
  assert.deepEqual(await call(proven.mf, "resume", { epoch: 1, stop_request_id: STOP, evidence: { fence: true, drain: false } }),
    { ok: false, error: "resume_not_verified", publication_fenced: true, provider_drained: false });
  assert.deepEqual(await call(proven.mf, "stopAck"), { ok: true, trusted: false }, "a released generation is untrusted");
  assert.deepEqual(await call(proven.mf, "proofRows"), rows, "the refused resume writes no proof");
});

test("a resume that succeeds ends the installation's trust; a later epoch needs its own proof", async (t) => {
  const sess = await session(t);
  await stoppedWhileHeld(sess.mf);
  assert.equal((await call(sess.mf, "ackStop", proofFor())).disposition, "minted");
  assert.deepEqual(await call(sess.mf, "releaseGeneration", { epoch: 1, generation: 1 }), { ok: true, released: 1 });
  assert.deepEqual(await call(sess.mf, "resume", { epoch: 1, stop_request_id: STOP, evidence: { fence: true, drain: true } }),
    { ok: true, resumed: true, epoch: 2 });
  assert.deepEqual(await call(sess.mf, "stopAck"), { ok: true, trusted: false });

  // A second STOP in epoch 2 is not covered by the epoch 1 proof, and the epoch 1 identity cannot be replayed.
  assert.deepEqual(await call(sess.mf, "acquireGeneration", { epoch: 2 }), { ok: true, epoch: 2, generation: 2 });
  assert.equal((await call(sess.mf, "installStop", { epoch: 2, request_id: STOP_B })).ok, true);
  assert.deepEqual(await call(sess.mf, "stopAck"), { ok: true, trusted: false });
  assert.deepEqual(await call(sess.mf, "ackStop", proofFor()), { ok: false, error: "stop_ack_identity_mismatch" });

  const next = proofFor({ epoch: 2, stop_request_id: STOP_B, stop_seq: 2, generation: 2 });
  assert.deepEqual(await call(sess.mf, "ackStop", next), { ok: true, disposition: "minted" });
  assert.deepEqual(await call(sess.mf, "stopAck"), { ok: true, trusted: true, ack: ackOf(next) });
  assert.equal((await call(sess.mf, "proofRows")).length, 2);
});

test("live drift in the owner, the admitted task or the durable witness fails closed and mints nothing", async (t) => {
  const sess = await session(t);
  await stoppedWhileHeld(sess.mf);
  assert.equal((await call(sess.mf, "ackStop", proofFor())).disposition, "minted");
  const rows = await call(sess.mf, "proofRows");
  const drifts = [
    ["owner", { ...LIVE, owner: sha("a different owner") }],
    ["task", { ...LIVE, task: sha("a different native task") }],
    ["witness", { ...LIVE, witness: JSON.stringify([{ seq: 20, state: "dispatched", body_hex: "bb" }]) }],
  ];
  // The same three states as the native drift: a baseline read before injection, the post-injection snapshot
  // that a refused replay must leave unchanged, and a restore that must return the baseline exactly.
  const snapshot = async () => ({ status: await call(sess.mf, "status"), rows: await call(sess.mf, "proofRows") });
  const baseline = await snapshot();
  for (const [kind, live] of drifts) {
    assert.deepEqual(await call(sess.mf, "setLive", live), { ok: true }, kind);
    const postInjection = await snapshot();
    assert.deepEqual(postInjection, baseline, `${kind}: the injection touches the live witness only`);
    assert.deepEqual(await call(sess.mf, "stopAck"), { ok: true, trusted: false }, `${kind} drift untrusts the proof`);
    // A replay that would otherwise be accepted is refused and leaves the post-injection state unchanged.
    assert.deepEqual(await call(sess.mf, "ackStop", proofFor()), { ok: false, error: "stop_ack_witness_mismatch" }, kind);
    assert.deepEqual(await snapshot(), postInjection, `${kind}: a refused replay leaves the post-injection state unchanged`);
    // Restoring the exact live state restores trust and the exact baseline, so the drift is the only cause.
    assert.deepEqual(await call(sess.mf, "setLive", LIVE), { ok: true });
    assert.deepEqual(await snapshot(), baseline, `${kind}: restore returns the exact baseline`);
    assert.deepEqual(await call(sess.mf, "stopAck"), { ok: true, trusted: true, ack: ackOf(proofFor()) }, kind);
  }
});

test("a generic lifecycle cannot be fenced by a resume, and without a joined witness it never trusts or mints", async (t) => {
  // No verifier: a resume on a released generation is refused before any flag write.
  const closed = await session(t);
  assert.deepEqual(await call(closed.mf, "acquireGeneration", { epoch: 1 }, "generic"), { ok: true, epoch: 1, generation: 1 });
  assert.equal((await call(closed.mf, "installStop", { epoch: 1, request_id: STOP }, "generic")).ok, true);
  assert.deepEqual(await call(closed.mf, "resume", { epoch: 1, stop_request_id: STOP, evidence: { fence: true, drain: true } }, "generic"),
    { ok: false, error: "generation_active", generation: 1 }, "a held generation refuses resume before any verifier");
  assert.deepEqual(await call(closed.mf, "releaseGeneration", { epoch: 1, generation: 1 }, "generic"), { ok: true, released: 1 });
  assert.deepEqual(await call(closed.mf, "resume", { epoch: 1, stop_request_id: STOP, evidence: { fence: true, drain: true } }, "generic"),
    { ok: false, error: "resume_closed" });
  assert.equal((await call(closed.mf, "status", {}, "generic")).publication.fenced, false, "a closed resume writes no flag");

  // Held generation with the flag set by a test-only fence: the witness is absent, so nothing is trusted or minted.
  const held = await session(t);
  assert.deepEqual(await call(held.mf, "acquireGeneration", { epoch: 1 }, "generic"), { ok: true, epoch: 1, generation: 1 });
  assert.equal((await call(held.mf, "installStop", { epoch: 1, request_id: STOP }, "generic")).ok, true);
  assert.deepEqual(await call(held.mf, "fenceForTest", {}, "generic"), { ok: true });
  assert.equal((await call(held.mf, "status", {}, "generic")).publication.fenced, true);
  assert.deepEqual(await call(held.mf, "stopAck", {}, "generic"), { ok: true, trusted: false });
  assert.deepEqual(await call(held.mf, "ackStop", proofFor(), "generic"), { ok: false, error: "stop_ack_unwitnessed" });
  assert.deepEqual(await call(held.mf, "proofRows", {}, "generic"), []);
});

test("stopAck is read-only: it issues no SQLite mutation, while a real mutation is counted", async (t) => {
  const sess = await session(t);
  await stoppedWhileHeld(sess.mf);
  assert.equal((await call(sess.mf, "ackStop", proofFor())).disposition, "minted");
  const before = await call(sess.mf, "writeCount");
  assert.deepEqual(await call(sess.mf, "stopAck"), { ok: true, trusted: true, ack: ackOf(proofFor()) });
  assert.deepEqual(await call(sess.mf, "stopAck"), { ok: true, trusted: true, ack: ackOf(proofFor()) });
  assert.deepEqual(await call(sess.mf, "writeCount"), before, "reading trust is not a write");
  // Positive control: the counter moves on a real mutation, so the zero above is meaningful.
  assert.equal((await call(sess.mf, "acquireGeneration", { epoch: 1 })).ok, false);
  assert.equal((await call(sess.mf, "installStop", { epoch: 1, request_id: STOP_B })).ok, false);
  assert.equal((await call(sess.mf, "setLive", LIVE)).ok, true);
  assert.ok((await call(sess.mf, "writeCount")).sql > before.sql, "setLive is counted as a mutation");
});

test("an object from before the proof table fails closed after the migration restart", async (t) => {
  const sess = await session(t);
  await stoppedWhileHeld(sess.mf);
  assert.deepEqual(await call(sess.mf, "legacyState"), { ok: true });
  const mf = await sess.restart();
  assert.equal((await call(mf, "status")).publication.fenced, true, "the legacy fence flag survives");
  assert.deepEqual(await call(mf, "stopAck"), { ok: true, trusted: false }, "no proof means no trust");
  assert.deepEqual(await call(mf, "proofRows"), []);
});

test("the proof mint is not an RPC method name", async (t) => {
  const sess = await session(t);
  await stoppedWhileHeld(sess.mf);
  const response = await sess.mf.dispatchFetch("http://lifecycle.invalid/lifecycle/" + scope + "/mintStopAck", {
    method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(proofFor()),
  });
  assert.equal(response.status, 404);
  assert.deepEqual(await call(sess.mf, "proofRows"), []);
});

// Regression: a removed local binding is a ReferenceError that the receiver turns into an `unknown` reply, which
// hid the first acknowledgement in the hosted native job (run 50897651167). Source checks need no native build.
// The scan reads the proof path's adapter methods, strips comments and strings, and reports any member root
// that the method neither declares nor receives as a parameter.
const marker = await readFile(new URL("../qualification/count-admission-authority/marker-lifecycle.mjs", import.meta.url), "utf8");
const SCOPE_GLOBALS = new Set(["this", "JSON", "Object", "Number", "Array", "Boolean", "String", "Math", "Symbol", "Error",
  "Promise", "Uint8Array", "TextDecoder", "TextEncoder", "crypto", "console", "Date", "Reflect", "Map", "Set"]);
function code(text) {
  return text.replace(/\/\*[\s\S]*?\*\//g, " ").replace(/\/\/[^\n]*/g, " ")
    .replace(/"(?:[^"\\\n]|\\.)*"/g, '""').replace(/'(?:[^'\\\n]|\\.)*'/g, "''").replace(/`(?:[^`\\]|\\.)*`/g, "``");
}
function undeclaredRoots(raw, signature) {
  const source = code(raw);
  const start = source.indexOf(signature);
  if (start < 0) throw new Error(`method not found: ${signature}`);
  const rest = source.slice(start + signature.length);
  const next = rest.search(/\n  (?:#?[A-Za-z_]\w*|\[[A-Za-z_]\w*\])\([^)]*\) \{\n/);
  const body = next < 0 ? rest : rest.slice(0, next);
  const declared = new Set();
  const names = (text) => text.split(",").map(s => s.trim().replace(/^\.\.\./, "").split("=")[0].trim()).filter(Boolean);
  for (const m of body.matchAll(/\b(?:const|let|var)\s+([A-Za-z_]\w*)/g)) declared.add(m[1]);
  for (const m of body.matchAll(/\b(?:const|let|var)\s*\[([^\]]*)\]/g)) names(m[1]).forEach(n => declared.add(n));
  for (const m of body.matchAll(/\b(?:const|let|var)\s*\{([^}]*)\}/g)) names(m[1]).forEach(n => declared.add(n));
  for (const m of body.matchAll(/\b(?:for\s*\(\s*)?(?:const|let)\s+([A-Za-z_]\w*)\s+of/g)) declared.add(m[1]);
  for (const m of body.matchAll(/([A-Za-z_]\w*)\s*=>/g)) declared.add(m[1]);
  for (const m of body.matchAll(/\(([^()]*)\)\s*=>/g)) names(m[1]).forEach(n => declared.add(n));
  for (const n of names(signature.slice(signature.indexOf("(") + 1, signature.indexOf(")")))) declared.add(n);
  const roots = new Set([...body.matchAll(/(?<![\w$.#])([A-Za-z_]\w*)(?=\s*(?:\?\.|\.))/g)].map(m => m[1]));
  return [...roots].filter(r => !declared.has(r) && !SCOPE_GLOBALS.has(r) && !/^[A-Z]/.test(r)).sort();
}

test("the proof-path adapter methods use only names they declare or receive", () => {
  for (const signature of ["  async settleJoinedStop(args) {", "  #localWorkSettled() {", "  #replayStop(stored, scope, stop, requestId) {", "  [stopAckWitness]() {"]) {
    assert.deepEqual(undeclaredRoots(marker, signature), [], signature);
  }
});

test("the scope scan catches the removed binding that failed the hosted job", () => {
  const broken = `  async settleJoinedStop(args) {
    try {
      if (!this.#localWorkSettled()) return rejected("local_work_unsettled");
      const pin = JSON.parse(grant.identity);
      const proof = { task: native.native_task };
    } finally {}
  }
  #dispatchGate(grant) {}`;
  assert.deepEqual(undeclaredRoots(broken, "  async settleJoinedStop(args) {"), ["grant", "native"]);
});
