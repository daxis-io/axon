// STOP acknowledgement provenance for the unregistered COUNT lifecycle, under the pinned Miniflare/workerd
// with SQLite storage. The test-only Worker entry is appended to the merged src/count-lifecycle.js; it is
// never deployed. The joined native path that produces a real acknowledgement is covered by
// test/count-receiver-admission.test.mjs (native binaries required); this file pins the authority rules.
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

// The exact identity the joined settlement path would present for the current STOP and generation.
const proofFor = (overrides = {}) => ({
  owner: OWNER, scope, epoch: 1, stop_request_id: STOP, stop_seq: 1, generation: 1,
  task: TASK, fence: FENCE, ...overrides,
});

// Test-only seams, appended to the merged source. The verifier stands in for the resume evidence check.
const harness = `
export class StopAckLifecycle extends CountLifecycle {
  static verifier = {
    async settle() { return null; },
    async resume(identity, evidence) {
      return { publicationFenced: evidence.fence === true, providerDrained: evidence.drain === true };
    },
  };

  // The joined settlement's atomic sequence: set the fence, then mint. A refusal rolls both back.
  ackStop(proof, { fence = true } = {}) {
    let refusal;
    try {
      return this.ctx.storage.transactionSync(() => {
        if (fence) this.ctx.storage.sql.exec("UPDATE lifecycle SET fenced = 1 WHERE id = 1");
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

  // Direct mint with no fence write, as a caller that has not fenced would attempt it.
  mintDirect(proof) {
    return this.ctx.storage.transactionSync(() => this[mintStopAck](proof));
  }

  proofRows() {
    return this.ctx.storage.sql.exec("SELECT epoch, stop_request_id, stop_seq, generation, identity FROM stop_ack ORDER BY epoch, stop_seq, generation").toArray();
  }

  // An object from before the proof table existed, holding a fence a refused resume could have written.
  // Restart recreates the table empty; this is the migration case the proof must fail closed on.
  legacyState() {
    this.ctx.storage.transactionSync(() => {
      this.ctx.storage.sql.exec("DROP TABLE stop_ack");
      this.ctx.storage.sql.exec("UPDATE lifecycle SET fenced = 1 WHERE id = 1");
    });
    return { ok: true };
  }
}

const METHODS = new Set(["status", "installStop", "acquireGeneration", "releaseGeneration", "resume",
  "stopAck", "ackStop", "mintDirect", "proofRows", "legacyState"]);

export default {
  async fetch(request, env) {
    const [, ns, name, method] = new URL(request.url).pathname.split("/");
    if (request.method !== "POST" || ns !== "lifecycle" || !METHODS.has(method)) {
      return Response.json({ error: "not_found" }, { status: 404 });
    }
    const args = await request.json();
    return Response.json(await env.LIFECYCLE.getByName(name)[method](args));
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
      durableObjects: { LIFECYCLE: { className: "StopAckLifecycle", useSQLite: true } },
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

async function call(mf, method, args = {}) {
  const response = await mf.dispatchFetch(`http://lifecycle.invalid/lifecycle/${scope}/${method}`, {
    method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(args),
  });
  return response.json();
}

// Installs a STOP while one generation is held, the order the joined path uses.
async function stoppedWhileHeld(mf, request = STOP) {
  assert.deepEqual(await call(mf, "acquireGeneration", { epoch: 1 }), { ok: true, epoch: 1, generation: 1 });
  assert.equal((await call(mf, "installStop", { epoch: 1, request_id: request })).ok, true);
}

test("a fenced joined acknowledgement mints one exact proof that stays trusted across restart", async (t) => {
  const sess = await session(t);
  await stoppedWhileHeld(sess.mf);
  assert.deepEqual(await call(sess.mf, "stopAck"), { ok: true, trusted: false });

  assert.deepEqual(await call(sess.mf, "ackStop", proofFor()), { ok: true, disposition: "minted" });
  const trusted = await call(sess.mf, "stopAck");
  assert.deepEqual(trusted, { ok: true, trusted: true, ack: proofFor() });

  const mf = await sess.restart();
  assert.deepEqual(await call(mf, "stopAck"), trusted, "the exact proof is durable across restart");
  assert.equal((await call(mf, "status")).publication.fenced, true);

  // Replaying the same acknowledgement after restart writes nothing new.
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
  assert.deepEqual((await call(sess.mf, "stopAck")).ack, proofFor());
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

  // With a proof, released: the refused resume must not change the proof or trust it.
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
  assert.deepEqual(await call(sess.mf, "stopAck"), { ok: true, trusted: true, ack: next });
  assert.equal((await call(sess.mf, "proofRows")).length, 2);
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
