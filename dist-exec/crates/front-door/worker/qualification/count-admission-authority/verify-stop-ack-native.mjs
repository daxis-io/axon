// Deterministic gate for the native joined STOP acknowledgement proof (#324). It reads the TAP output and the
// joined receipt that test/count-receiver-admission.test.mjs wrote for the native run. It fails unless every
// intended joined mode ran and passed with no skip, the receiver, reducer and leaf hashes match the files on
// disk, and the acknowledgement proof matches what the verified settled rows and the run's own inputs imply.
//
// The proof is checked against values this gate computes itself: the owner and scope from the receipt inputs,
// the fence digest recomputed from the verified settled execution rows, and the admitted task from the
// settled exchange journal. It never trusts the proof's own claim of any of them.
//
// CLI: node verify-stop-ack-native.mjs <tap> <joined-receipt> <receiver-bin> <reducer-bin> <leaf-build> <out-json>
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

export const NATIVE = "native authorized COUNT uses one scoped reservation and an opt-in capture grant";
export const SETTLEMENT = "capture-joined-exchange-native-settlement";
export const NEGATIVES = [`${SETTLEMENT}-invalid`, `${SETTLEMENT}-interrupted`, `${SETTLEMENT}-no-bucket-ack`];
export const MODES = ["capture-joined-leaf", "capture-joined-exchange", "capture-joined-exchange-stop",
  "capture-joined-exchange-stop-before-native", "capture-joined-exchange-native-store-stop",
  "capture-joined-exchange-native-lifecycle-stop", SETTLEMENT, ...NEGATIVES];
const UNTRUSTED = { ok: true, trusted: false };
const HEX64 = /^[0-9a-f]{64}$/;
const sha256 = (value) => createHash("sha256").update(value).digest("hex");

// The fence digest the adapter computes (marker-lifecycle.mjs fenceEvidence), recomputed from settled rows.
export function fenceDigest(rows) {
  const part = rows[15];
  const terminal = rows.at(-1);
  return sha256(Buffer.from(JSON.stringify({
    part: { key: part.key, etag: part.etag, operation_id: part.operation_id },
    terminal: { key: terminal.key, etag: terminal.etag, operation_id: terminal.operation_id, body_hex: terminal.body_hex },
  })));
}

// The marker scope the adapter builds (marker-lifecycle.mjs markerScope): control|outputRoot|execution|owner.
export function expectedScope(joined) {
  return `${joined.controlBucket}|${joined.outputRoot}|${joined.execution}|${joined.markerOwner}`;
}

// Verifies the settled rows independently: the full 20-row closure, every row settled and attempted, and the
// terminal row is the one the cancellation closes. A proof is only as good as these rows.
export function verifySettledRows(rows) {
  assert.equal(rows.length, 20, "the fenced closure has 20 execution rows");
  assert.ok(rows.every((row) => row.state === "settled"), "every row is settled");
  assert.ok(rows.slice(15).every((row) => row.bucket_attempted === 1), "the native part and the closure were attempted");
  assert.match(rows[15].key, /\.parquet$/, "row 15 is the native part");
  assert.equal(rows[15].op, "create", "the native part was created once");
  const terminal = JSON.parse(Buffer.from(rows.at(-1).body_hex, "hex").toString("utf8"));
  assert.equal(terminal.state?.Cancelled?.fenced, true, "the terminal row carries the fence");
  return true;
}

// Checks one acknowledgement proof against the receipt's inputs and the verified settled rows. Throws on any drift.
export function verifyProof(proof, normal, joined) {
  assert.ok(proof && typeof proof === "object", "a proof is present");
  assert.equal(proof.owner, joined.markerOwner, "the proof owner is the marker owner of this run");
  assert.equal(proof.scope, expectedScope(joined), "the proof scope is the marker scope of this run");
  assert.equal(proof.epoch, 1, "the proof is for epoch 1");
  assert.equal(proof.generation, 1, "the proof is for the held generation 1");
  assert.equal(proof.stop_request_id, sha256(SETTLEMENT), "the proof names this mode's STOP request");
  assert.equal(proof.stop_seq, 1, "the proof names the first STOP install");
  assert.match(proof.task, HEX64);
  assert.equal(proof.task, normal.settled.exchange.native_task, "the proof task is the admitted native task");
  assert.match(proof.fence, HEX64);
  const rows = normal.settled.execution;
  verifySettledRows(rows);
  assert.equal(proof.fence, fenceDigest(rows), "the fence digest equals the digest of the verified settled rows");
  return true;
}

export function verifyNative({ tap, joined, hashes }) {
  const checks = [];
  const check = (name, fn) => {
    fn();
    checks.push(name);
  };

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

  check("receiver, reducer and leaf hashes match the executed inputs", () => {
    assert.equal(joined.executableSha256, hashes.receiver);
    assert.equal(joined.reducerExecutableSha256, hashes.reducer);
    for (const [file, digest] of Object.entries(hashes.leaf)) assert.equal(joined.leafInputs[file], digest, file);
  });
  check("every intended mode is recorded in the receipt", () => {
    assert.deepEqual(Object.keys(joined.results).sort(), [...MODES].sort());
  });

  const normal = joined.results[SETTLEMENT];
  check("normal settlement is acknowledged", () => {
    assert.equal(normal.ack?.status, "acknowledged");
    assert.equal(normal.ack.stop.installed, true);
  });
  check("trusted proof: owner, scope, STOP identity, task and fence recomputed from settled rows", () => {
    assert.deepEqual(normal.stopAck.trusted, true, JSON.stringify(normal.stopAck));
    verifyProof(normal.stopAck.ack, normal, joined);
    assert.deepEqual(normal.stopAck.ack.stop_request_id, normal.ack.stop.request_id);
    assert.equal(normal.stopAck.ack.stop_seq, normal.ack.stop.seq);
  });
  check("untrusted before the acknowledgement (fence ack lost, ETag mismatch)", () => {
    assert.deepEqual(normal.stopAckFenceAckLost, UNTRUSTED);
    assert.deepEqual(normal.etagMismatchTrust, UNTRUSTED);
    assert.equal(normal.etagMismatch.reason, "settlement_unverified");
  });
  check("durable across restart", () => assert.deepEqual(normal.stopAckAfterRestart, normal.stopAck));
  check("unchanged after a refused resume", () => assert.deepEqual(normal.stopAckAfterRefusedResume, normal.stopAck));
  check("unchanged after a replayed settle", () => assert.deepEqual(normal.stopAckAfterReplay, normal.stopAck));
  check("replayed settle is read-only: no SQLite mutation, no sync, no bucket call", () => {
    assert.deepEqual(normal.replay.after, normal.replay.before);
    assert.deepEqual(normal.replay.bucketTrace, []);
  });
  for (const kind of ["stored-owner", "live-task", "live-witness"]) {
    check(`live drift refused read-only and restored exactly: ${kind}`, () => {
      const drift = normal.drift?.[kind];
      assert.ok(drift, `drift ${kind} recorded`);
      assert.deepEqual(drift.refused, { status: "rejected", reason: "stop_ack_drift" });
      assert.equal(drift.untrusted, true);
      assert.notEqual(drift.original, drift.value, `${kind} drift changed the value`);
      // Three separate states, from recorded digests: injected, refused without change, restored exactly.
      const { baseline, injected, afterRefusal, restored, afterReplay } = drift.states;
      for (const digest of [baseline, injected].flatMap(Object.values)) assert.match(digest, HEX64);
      assert.equal(baseline.journal, sha256(JSON.stringify(normal.settled)), `${kind} baseline is the settled journal`);
      assert.notEqual(injected.all, baseline.all, `${kind} injection changed the state`);
      assert.deepEqual(afterRefusal, injected, `${kind} refusal changed the injected state`);
      assert.deepEqual(restored, baseline, `${kind} restore is not the original state`);
      assert.deepEqual(afterReplay, baseline, `${kind} replay changed the original state`);
      assert.ok(drift.injection.after.sql > drift.injection.before.sql, `${kind} injection was not counted`);
      for (const step of ["refusal", "replay"]) {
        assert.ok(Number.isSafeInteger(drift[step].before.sql) && Number.isSafeInteger(drift[step].before.sync));
        assert.deepEqual(drift[step].after, drift[step].before, `${kind} ${step} wrote to SQLite`);
        assert.deepEqual(drift[step].bucketTrace, [], `${kind} ${step} called a bucket`);
      }
    });
  }

  for (const mode of NEGATIVES) {
    check(`no proof minted: ${mode}`, () => {
      assert.deepEqual(joined.results[mode].stopAck, UNTRUSTED);
      assert.equal(joined.results[mode].ack, undefined);
    });
  }

  return { gate: "joined-stop-ack-native", checks: checks.length, passed: checks, modes: MODES,
    proof: normal.stopAck.ack, hashes };
}

// Hash inputs from the files on disk, as the CLI does. Kept separate so the verifier stays pure.
function hashInputs({ receiverBin, reducerBin, leafBuild }) {
  const file = (path) => sha256(readFileSync(path));
  return {
    receiver: file(receiverBin),
    reducer: file(reducerBin),
    leaf: { "build/index.js": file(join(leafBuild, "build/index.js")),
      "build/index_bg.wasm": file(join(leafBuild, "build/index_bg.wasm")) },
  };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const [tapPath, receiptPath, receiverBin, reducerBin, leafBuild, outPath] = process.argv.slice(2);
  assert.ok(outPath, "usage: verify-stop-ack-native.mjs <tap> <joined-receipt> <receiver-bin> <reducer-bin> <leaf-build> <out-json>");
  const summary = verifyNative({
    tap: readFileSync(tapPath, "utf8"),
    joined: JSON.parse(readFileSync(receiptPath, "utf8")),
    hashes: hashInputs({ receiverBin, reducerBin, leafBuild }),
  });
  writeFileSync(outPath, JSON.stringify(summary, null, 2) + "\n");
  console.log(JSON.stringify({ gate: summary.gate, checks: summary.checks, modes: MODES.length }));
}
