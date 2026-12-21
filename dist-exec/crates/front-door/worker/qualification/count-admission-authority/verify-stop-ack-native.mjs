// Deterministic gate for the native joined STOP acknowledgement proof (#324). It reads the TAP output and the
// joined receipt that test/count-receiver-admission.test.mjs wrote for the native run, and fails unless every
// intended joined mode ran and passed without a skip, and the stopAck evidence has the exact expected shape.
// Usage: node verify-stop-ack-native.mjs <tap> <joined-receipt> <receiver-bin> <reducer-bin> <leaf-build> <out-json>
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";

const [tapPath, receiptPath, receiverBin, reducerBin, leafBuild, outPath] = process.argv.slice(2);
assert.ok(outPath, "usage: verify-stop-ack-native.mjs <tap> <joined-receipt> <receiver-bin> <reducer-bin> <leaf-build> <out-json>");

const sha = (path) => createHash("sha256").update(readFileSync(path)).digest("hex");
const hex64 = /^[0-9a-f]{64}$/;
const UNTRUSTED = { ok: true, trusted: false };
const NATIVE = "native authorized COUNT uses one scoped reservation and an opt-in capture grant";
const SETTLEMENT = "capture-joined-exchange-native-settlement";
const NEGATIVES = [`${SETTLEMENT}-invalid`, `${SETTLEMENT}-interrupted`, `${SETTLEMENT}-no-bucket-ack`];
const MODES = ["capture-joined-leaf", "capture-joined-exchange", "capture-joined-exchange-stop",
  "capture-joined-exchange-stop-before-native", "capture-joined-exchange-native-store-stop",
  "capture-joined-exchange-native-lifecycle-stop", SETTLEMENT, ...NEGATIVES];
const checks = [];
const check = (name, fn) => { fn(); checks.push(name); };

// 1. TAP: every intended mode is an ok line with no directive, nothing skipped, nothing failed.
const tap = readFileSync(tapPath, "utf8");
check("no skips, todos, failures or cancellations", () => {
  assert.doesNotMatch(tap, /# (SKIP|TODO)/);
  assert.doesNotMatch(tap, /^\s*not ok /m);
  assert.match(tap, /^# fail 0$/m);
  assert.match(tap, /^# cancelled 0$/m);
  assert.match(tap, /^# skipped 0$/m);
});
const lines = tap.split("\n");
for (const name of [NATIVE, ...MODES]) {
  check(`ok without directive: ${name}`, () => {
    const hits = lines.filter((line) => line.endsWith(` - ${name}`) && /^\s*ok \d+ - /.test(line));
    assert.equal(hits.length, 1, `expected exactly one ok line for ${name}, found ${hits.length}`);
  });
}

// 2. Receipt: the executed binaries and leaf are the ones hashed on disk, and every mode is recorded.
const joined = JSON.parse(readFileSync(receiptPath, "utf8"));
check("receiver, reducer and leaf hashes match the files on disk", () => {
  assert.equal(joined.executableSha256, sha(receiverBin));
  assert.equal(joined.reducerExecutableSha256, sha(reducerBin));
  for (const file of ["build/index.js", "build/index_bg.wasm"]) {
    assert.equal(joined.leafInputs[file], sha(join(leafBuild, file)), file);
  }
});
check("every intended mode is recorded in the receipt", () => {
  assert.deepEqual(Object.keys(joined.results).sort(), [...MODES].sort());
});

// 3. Positive: the trusted acknowledgement proof, exact identity, durable across restart, and unchanged after
//    a refused resume and a replayed settle. The ETag mismatch mints nothing.
const normal = joined.results[SETTLEMENT];
const proof = normal.stopAck?.ack;
check("normal settlement is acknowledged", () => {
  assert.equal(normal.ack?.status, "acknowledged");
  assert.equal(normal.ack.stop.installed, true);
});
check("trusted proof with exact STOP identity, generation and task", () => {
  assert.deepEqual(normal.stopAck.trusted, true, JSON.stringify(normal.stopAck));
  assert.equal(proof.epoch, 1);
  assert.equal(proof.generation, 1);
  assert.equal(proof.stop_request_id, normal.ack.stop.request_id);
  assert.equal(proof.stop_seq, normal.ack.stop.seq);
  assert.match(proof.task, hex64);
  assert.match(proof.fence, hex64);
  assert.equal(proof.task, normal.settled.exchange.native_task, "proof names the admitted native task");
});
check("untrusted before the acknowledgement (fence ack lost, ETag mismatch)", () => {
  assert.deepEqual(normal.stopAckFenceAckLost, UNTRUSTED);
  assert.deepEqual(normal.etagMismatchTrust, UNTRUSTED);
  assert.equal(normal.etagMismatch.reason, "settlement_unverified");
});
check("durable across restart", () => assert.deepEqual(normal.stopAckAfterRestart, normal.stopAck));
check("unchanged after a refused resume", () => assert.deepEqual(normal.stopAckAfterRefusedResume, normal.stopAck));
check("unchanged after a replayed settle", () => assert.deepEqual(normal.stopAckAfterReplay, normal.stopAck));

// 4. Negative: interrupted, invalid and lost-bucket-ack settlements mint no proof and trust nothing.
for (const mode of NEGATIVES) {
  check(`no proof minted: ${mode}`, () => {
    assert.deepEqual(joined.results[mode].stopAck, UNTRUSTED);
    assert.equal(joined.results[mode].ack, undefined);
  });
}

const summary = { gate: "joined-stop-ack-native", checks: checks.length, passed: checks, modes: MODES,
  receiverSha256: sha(receiverBin), reducerSha256: sha(reducerBin),
  leafSha256: { "build/index.js": sha(join(leafBuild, "build/index.js")),
    "build/index_bg.wasm": sha(join(leafBuild, "build/index_bg.wasm")) },
  proof: { epoch: proof.epoch, generation: proof.generation, stop_request_id: proof.stop_request_id,
    stop_seq: proof.stop_seq, task: proof.task, fence: proof.fence } };
writeFileSync(outPath, JSON.stringify(summary, null, 2) + "\n");
console.log(JSON.stringify({ gate: summary.gate, checks: summary.checks, modes: MODES.length }));
