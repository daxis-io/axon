// The real joined adapter (marker-lifecycle.mjs) under the pinned workerd, seeded with a settled STOP. It runs
// the same drift contract as the hosted native test, without native binaries.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { checkStopAckDrift, DRIFTS } from "../qualification/count-admission-authority/fixtures/stop-ack-drift.mjs";

const require = createRequire(process.env.AXON_COUNT_RUNTIME_PACKAGE ??
  new URL("../../../scan-leaf-worker/package.json", import.meta.url));
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");
const sha = value => createHash("sha256").update(value).digest("hex");
const worker = fileURLToPath(new URL("..", import.meta.url));
const qual = "qualification/count-admission-authority";
const modules = await Promise.all([`${qual}/fixtures/seeded-stop-lifecycle.mjs`,
  ...["marker-lifecycle.mjs", "execution-probe.mjs", "harness.mjs", "gate.js", "joined-dispatch.mjs", "joined-exchange.mjs",
    "joined-stop.mjs", "joined-writer.mjs", ...["count-store.js", "lib.js", "count-store-entry.js"].map(name => `fixtures/count-store-239e5833/${name}`),
  ].map(name => `${qual}/${name}`), "src/count-lifecycle.js", "src/count-dispatch.js", "src/lib.js",
].map(async rel => ({ type: "ESModule", path: join(worker, rel), contents: await readFile(join(worker, rel)) })));

const execution = "a".repeat(64);
const owner = sha("marker owner");
const root = "receiver-qualification/";
const outputRoot = `r2://exchange/${root}`;
const scope = `control|${outputRoot}|${execution}|${owner}`;
const STOP = { epoch: 1, request_id: sha("stop") };

async function session(t) {
  const dir = await mkdtemp(join(tmpdir(), "count-stop-ack-adapter-"));
  const boot = () => new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false }, resourcePersistencePath: dir,
    workers: [{
      name: "adapter", modules, modulesRoot: worker, compatibilityDate: "2026-11-01",
      bindings: { COUNT_LIFECYCLE_SCOPE: scope, COUNT_STORE_ROOT: root, COUNT_STORE_EXECUTION_ID: execution,
        COUNT_MARKER_OWNER: owner, COUNT_MARKER_OUTPUT_ROOT: outputRoot, COUNT_MARKER_CONTROL: "control",
        COUNT_CAPTURE_IDENTITY: "{}", COUNT_EXECUTION_PROBE: "1", COUNT_JOINED_DISPATCH: "1",
        COUNT_JOINED_EXCHANGE: "1", COUNT_JOINED_STOP_SETTLEMENT: "1" },
      r2Buckets: ["CONTROL", "OUTPUT"],
      durableObjects: { COUNT_LIFECYCLE: { className: "SeededStopLifecycle", useSQLite: true } },
    }],
  }));
  let mf = boot();
  t.after(async () => {
    await mf.dispose();
    await rm(dir, { recursive: true, force: true });
  });
  const lc = async (method, args = {}) => {
    const response = await mf.dispatchFetch(`http://adapter.invalid/${method}`, { method: "POST", body: JSON.stringify(args) });
    assert.equal(response.status, 200, method);
    return response.json();
  };
  return { lc, settle: (args = STOP) => lc("settleJoinedStop", args),
    async restart() {
      await mf.dispose();
      mf = boot();
    } };
}

// Requires a settle to return `expected` with no mutation, sync, bucket call or binding RPC, and no state change.
async function readOnly({ lc, settle }, args, expected) {
  const observe = async () => ({ writes: await lc("writeCount"), calls: await lc("bucketCalls"),
    journal: await lc("markerJournal"), status: await lc("status"), proofs: await lc("stopAckRows") });
  const before = await observe();
  assert.deepEqual(await settle(args), expected);
  assert.deepEqual(await observe(), before);
}

test("the joined adapter refuses each drift without a write, and replays the exact original without a write", async t => {
  const s = await session(t);
  assert.equal((await s.lc("seed", { request_id: STOP.request_id, task: sha("task") })).stop.installed, true);
  // Control for the call trace: with no stored proof the settle goes on to the binding RPC, and that is recorded.
  assert.deepEqual(await s.settle(), { status: "rejected", reason: "settlement_unverified" });
  assert.deepEqual((await s.lc("bucketCalls")).map(call => [call.target, call.op]), [["STORE_COORDINATOR", "binding"]]);
  assert.deepEqual(await s.lc("acknowledge", { request_id: STOP.request_id, fence: sha("fence") }), { ok: true, disposition: "minted" });
  const stopAck = await s.lc("stopAck");
  assert.equal(stopAck.trusted, true);
  await s.restart();
  assert.deepEqual(await s.lc("stopAck"), stopAck, "the proof is durable");
  const ack = await s.settle();
  assert.equal(ack.status, "acknowledged");
  await readOnly(s, STOP, ack);

  const drift = await checkStopAckDrift({ lc: s.lc, journal: () => s.lc("markerJournal"), settleStop: s.settle,
    bucketCalls: () => s.lc("bucketCalls"), stopAck, ack });
  assert.deepEqual(Object.keys(drift), Object.keys(DRIFTS));
});

test("another STOP request, or incomplete local work, is refused without a write after the acknowledgement", async t => {
  const s = await session(t);
  await s.lc("seed", { request_id: STOP.request_id, task: sha("task") });
  await s.lc("acknowledge", { request_id: STOP.request_id, fence: sha("fence") });
  const ack = await s.settle();
  assert.equal(ack.status, "acknowledged");
  await readOnly(s, { ...STOP, request_id: sha("foreign STOP") }, { status: "rejected", reason: "stop_identity_or_capture" });
  await readOnly(s, { ...STOP, epoch: 2 }, { status: "rejected", reason: "stop_identity" });
  await s.lc("setTableState", { state: "issued" });
  await readOnly(s, STOP, { status: "rejected", reason: "local_work_unsettled" });
  await s.lc("setTableState", { state: "complete" });
  await readOnly(s, STOP, ack);
});
