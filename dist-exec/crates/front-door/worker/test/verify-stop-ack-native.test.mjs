// Negative proof checks for the native STOP acknowledgement gate. These run without native binaries: they build a
// synthetic run whose rows, digest and scope are consistent, confirm the gate accepts it, and confirm the gate
// rejects each forgery the native run could be presented with. The gate is what the hosted job relies on.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { test } from "node:test";
import { fenceDigest, MODES, NATIVE, NEGATIVES, SETTLEMENT, verifyNative, verifyProof } from "../qualification/count-admission-authority/verify-stop-ack-native.mjs";

const sha = (label) => createHash("sha256").update(label).digest("hex");
const EXEC = "a".repeat(64);
const MARKER_OWNER = sha("axon local COUNT marker owner v1");
const OUTPUT_ROOT = "r2://exchange/receiver-qualification/";
const TASK = sha("admitted native task");
const UNTRUSTED = { ok: true, trusted: false };

// Settled execution rows: 0-14 settled, 15 the native part, 16-19 the closure. Row 19 is the fenced terminal.
function rowsFixture() {
  const terminal = { state: { Cancelled: { at_ms: 1, reason: "local COUNT STOP", fenced: true } }, stages: ["partial", "final"] };
  return Array.from({ length: 20 }, (_, i) => ({
    seq: i + 1, state: "settled", bucket_attempted: i >= 15 ? 1 : 0,
    key: i === 15 ? `receiver-qualification/data/part-${EXEC}.parquet` : `receiver-qualification/_ops/row-${i}.json`,
    op: i === 15 ? "create" : i >= 16 ? (i === 16 ? "create" : "cas") : "cas",
    condition: "*", operation_id: sha(`row ${i}`), etag: sha(`etag ${i}`).slice(0, 32),
    body_hex: i === 19 ? Buffer.from(JSON.stringify(terminal)).toString("hex") : Buffer.from(`row ${i}`).toString("hex"),
    identity: "id",
  }));
}

function fixture() {
  const rows = rowsFixture();
  const joined = {
    executableSha256: sha("receiver"), reducerExecutableSha256: sha("reducer"),
    leafInputs: { "build/index.js": sha("leaf js"), "build/index_bg.wasm": sha("leaf wasm") },
    markerOwner: MARKER_OWNER, controlBucket: "control", outputRoot: OUTPUT_ROOT, execution: EXEC,
    results: {},
  };
  const ack = { owner: MARKER_OWNER, scope: `control|${OUTPUT_ROOT}|${EXEC}|${MARKER_OWNER}`, epoch: 1, generation: 1,
    stop_request_id: sha(SETTLEMENT), stop_seq: 1, task: TASK, fence: fenceDigest(rows) };
  const normal = {
    ack: { status: "acknowledged", stop: { installed: true, epoch: 1, request_id: sha(SETTLEMENT), seq: 1 } },
    settled: { execution: rows, exchange: { native_task: TASK } },
    stopAck: { ok: true, trusted: true, ack },
    stopAckFenceAckLost: UNTRUSTED, etagMismatchTrust: UNTRUSTED, etagMismatch: { status: "rejected", reason: "settlement_unverified" },
    stopAckAfterRestart: { ok: true, trusted: true, ack }, stopAckAfterRefusedResume: { ok: true, trusted: true, ack },
    stopAckAfterReplay: { ok: true, trusted: true, ack },
    replay: { before: { ok: true, sql: 3, sync: 2 }, after: { ok: true, sql: 3, sync: 2 }, bucketTrace: [] },
  };
  const count = (sql) => ({ ok: true, sql, sync: 2 });
  const baseline = { journal: sha(JSON.stringify(normal.settled)), all: sha("baseline") };
  normal.drift = Object.fromEntries(["stored-owner", "live-task", "live-witness"].map((kind) => {
    const injected = { journal: kind === "stored-owner" ? baseline.journal : sha(`journal ${kind}`), all: sha(`state ${kind}`) };
    return [kind, {
      value: sha(kind), original: sha(`original ${kind}`), refused: { status: "rejected", reason: "stop_ack_drift" }, untrusted: true,
      injection: { before: count(3), after: count(4) }, refusal: { before: count(4), after: count(4), bucketTrace: [] },
      replay: { before: count(5), after: count(5), bucketTrace: [] },
      states: { baseline, injected, afterRefusal: injected, restored: baseline, afterReplay: baseline },
    }];
  }));
  joined.results[SETTLEMENT] = normal;
  for (const mode of NEGATIVES) joined.results[mode] = { stopAck: UNTRUSTED };
  for (const mode of MODES) if (!joined.results[mode]) joined.results[mode] = {};
  const hashes = { receiver: joined.executableSha256, reducer: joined.reducerExecutableSha256, leaf: { ...joined.leafInputs } };
  const lines = [`    ok 1 - ${NATIVE}`, ...MODES.map((mode, i) => `    ok ${i + 2} - ${mode}`)];
  const tap = ["TAP version 13", ...lines, "# tests 11", "# suites 0", "# pass 11", "# fail 0", "# cancelled 0", "# skipped 0", "# todo 0", ""].join("\n");
  return { tap, joined, hashes };
}

const clone = (value) => structuredClone(value);
const gate = (f) => verifyNative({ tap: f.tap, joined: f.joined, hashes: f.hashes });

test("the gate accepts a consistent native run whose proof matches the settled rows", () => {
  const f = fixture();
  const summary = gate(f);
  assert.equal(summary.gate, "joined-stop-ack-native");
  assert.equal(summary.modes.length, MODES.length);
  assert.equal(summary.proof.task, TASK);
});

test("a forged owner, scope, epoch, request, sequence or task fails the proof check", () => {
  const forgeries = [
    ["owner", (p) => { p.owner = sha("another owner"); }],
    ["scope", (p) => { p.scope = `control|${OUTPUT_ROOT}|${EXEC}|${sha("another owner")}`; }],
    ["scope root", (p) => { p.scope = `control|r2://other/|${EXEC}|${MARKER_OWNER}`; }],
    ["epoch", (p) => { p.epoch = 2; }],
    ["generation", (p) => { p.generation = 2; }],
    ["STOP request", (p) => { p.stop_request_id = sha("forged STOP"); }],
    ["STOP sequence", (p) => { p.stop_seq = 2; }],
    ["task", (p) => { p.task = sha("forged task"); }],
  ];
  for (const [name, mutate] of forgeries) {
    const f = fixture();
    mutate(f.joined.results[SETTLEMENT].stopAck.ack);
    assert.throws(() => gate(f), /AssertionError/, name);
  }
});

test("a fence digest that does not equal the digest of the verified settled rows fails", () => {
  const f = fixture();
  const ack = f.joined.results[SETTLEMENT].stopAck.ack;
  ack.fence = sha("digest of some other evidence");
  assert.throws(() => gate(f), /fence digest/);
});

test("a digest recomputed from a changed terminal row fails, even when the proof was minted earlier", () => {
  const f = fixture();
  const normal = f.joined.results[SETTLEMENT];
  // The proof digest was taken from the original closure; the recorded journal now carries a different terminal body.
  normal.settled.execution[19].body_hex = Buffer.from(JSON.stringify({ state: { Cancelled: { fenced: true, at_ms: 2 } } })).toString("hex");
  assert.throws(() => gate(f), /fence digest/);
});

test("a settled row that is not settled, or a missing native part, fails the closure check", () => {
  const notSettled = fixture();
  notSettled.joined.results[SETTLEMENT].settled.execution[7].state = "dispatched";
  assert.throws(() => gate(notSettled), /every row is settled/);

  const noPart = fixture();
  noPart.joined.results[SETTLEMENT].settled.execution[15].key = "receiver-qualification/data/part.txt";
  assert.throws(() => gate(noPart), /native part/);

  const unfencedTerminal = fixture();
  const rows = unfencedTerminal.joined.results[SETTLEMENT].settled.execution;
  rows[19].body_hex = Buffer.from(JSON.stringify({ state: { Cancelled: { fenced: false } } })).toString("hex");
  unfencedTerminal.joined.results[SETTLEMENT].stopAck.ack.fence = fenceDigest(rows);
  assert.throws(() => gate(unfencedTerminal), /carries the fence/);
});

test("a proof whose task is not the settled exchange's admitted task fails", () => {
  const f = fixture();
  f.joined.results[SETTLEMENT].settled.exchange.native_task = sha("the settled exchange task");
  assert.throws(() => gate(f), /admitted native task/);
});

test("a trusted negative mode fails: no proof may be minted by an interrupted, invalid or lost-ack settlement", () => {
  for (const mode of NEGATIVES) {
    const f = fixture();
    f.joined.results[mode].stopAck = { ok: true, trusted: true, ack: f.joined.results[SETTLEMENT].stopAck.ack };
    assert.throws(() => gate(f), /deepEqual|strictly/, mode);
  }
});

test("a replayed settle that issues any mutation, sync or bucket call fails read-only", () => {
  const mutated = fixture();
  mutated.joined.results[SETTLEMENT].replay.after = { ok: true, sql: 4, sync: 2 };
  assert.throws(() => gate(mutated), /replay|deepEqual|strictly/);

  const bucket = fixture();
  bucket.joined.results[SETTLEMENT].replay.bucketTrace = [{ op: "get", target: "CONTROL" }];
  assert.throws(() => gate(bucket), /strictly deep-equal/);
});

test("a missing live drift, or one that was not refused read-only, fails", () => {
  const missing = fixture();
  delete missing.joined.results[SETTLEMENT].drift["live-task"];
  assert.throws(() => gate(missing), /live-task/);

  const accepted = fixture();
  accepted.joined.results[SETTLEMENT].drift["stored-owner"].refused = { status: "acknowledged" };
  assert.throws(() => gate(accepted), /deepEqual|strictly/);
});

test("each drift needs its own injected, unchanged-after-refusal and exactly restored state, with no write", () => {
  const forgeries = [
    [/baseline is the settled journal/, (d) => { d.states.baseline = { ...d.states.baseline, journal: sha("stale") }; }],
    [/injection changed the state/, (d) => { d.states.injected = d.states.baseline; }],
    [/refusal changed the injected state/, (d) => { d.states.afterRefusal = d.states.baseline; }],
    [/restore is not the original state/, (d) => { d.states.restored = d.states.injected; }],
    [/replay changed the original state/, (d) => { d.states.afterReplay = d.states.injected; }],
    [/injection was not counted/, (d) => { d.injection.after = d.injection.before; }],
    [/refusal wrote to SQLite/, (d) => { d.refusal.after = { ...d.refusal.after, sync: 3 }; }],
    [/replay wrote to SQLite/, (d) => { d.replay.after = { ...d.replay.after, sql: 6 }; }],
    [/refusal called a bucket/, (d) => { d.refusal.bucketTrace = [{ op: "head", target: "CONTROL" }]; }],
    [/replay called a bucket/, (d) => { d.replay.bucketTrace = [{ op: "get", target: "OUTPUT" }]; }],
  ];
  for (const kind of ["stored-owner", "live-task", "live-witness"]) {
    for (const [message, forge] of forgeries) {
      const f = fixture();
      forge(f.joined.results[SETTLEMENT].drift[kind]);
      assert.throws(() => gate(f), message, `${kind} ${message}`);
    }
  }
});

test("the TAP gate rejects a skipped, todo, failing or missing native mode", () => {
  const skipped = fixture();
  skipped.tap = skipped.tap.replace(`    ok 2 - ${MODES[0]}`, `    ok 2 - ${MODES[0]} # SKIP needs a binary`);
  assert.throws(() => gate(skipped), /SKIP|skips/);

  const todo = fixture();
  todo.tap = todo.tap.replace(`    ok 2 - ${MODES[0]}`, `    ok 2 - ${MODES[0]} # TODO later`);
  assert.throws(() => gate(todo), /TODO|skips|without directive/);

  const failing = fixture();
  failing.tap = failing.tap.replace(`    ok 2 - ${MODES[0]}`, `    not ok 2 - ${MODES[0]}`);
  assert.throws(() => gate(failing), /not ok|without directive/);

  const missing = fixture();
  missing.tap = missing.tap.replace(`    ok ${MODES.indexOf(SETTLEMENT) + 2} - ${SETTLEMENT}\n`, "");
  assert.throws(() => gate(missing), /expected exactly one ok line/);
});

test("the receiver, reducer or leaf hash that ran must match the file on disk", () => {
  for (const [name, mutate] of [
    ["receiver", (h) => { h.receiver = sha("another receiver"); }],
    ["reducer", (h) => { h.reducer = sha("another reducer"); }],
    ["leaf", (h) => { h.leaf["build/index_bg.wasm"] = sha("another leaf"); }],
  ]) {
    const f = fixture();
    mutate(f.hashes);
    assert.throws(() => gate(f), /AssertionError/, name);
  }
});

test("verifyProof is the single source of the proof rules and rejects a bare proof object", () => {
  const f = fixture();
  assert.equal(verifyProof(clone(f.joined.results[SETTLEMENT].stopAck.ack), f.joined.results[SETTLEMENT], f.joined), true);
  assert.throws(() => verifyProof(null, f.joined.results[SETTLEMENT], f.joined), /present/);
});
