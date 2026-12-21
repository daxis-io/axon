// The hosted gate verifies the evidence against the artifacts it just ran.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { validWriter, validWriterExit } from "../qualification/count-admission-authority/joined-writer.mjs";

const [directory, receiver, reducer, leaf] = process.argv.slice(2);
assert.ok(directory && receiver && reducer && leaf);
const read = name => readFileSync(join(directory, name), "utf8");
const sha = body => createHash("sha256").update(body).digest("hex");
const fileHash = path => sha(readFileSync(path));
const input = JSON.parse(read("joined.json"));
const provenance = JSON.parse(read("provenance.json"));
const tap = read("test.tap");
assert.match(tap, /^# fail 0$/m);
assert.match(tap, /^# cancelled 0$/m);
assert.match(tap, /^# skipped 0$/m);
assert.doesNotMatch(tap, /^\s*not ok\b|^\s*ok\b.*#\s*(?:SKIP|TODO)\b/im);
const prefix = "capture-joined-exchange-native-settlement-";
const modes = [prefix + "same-writer", prefix + "writer-stopped"];
assert.deepEqual(Object.keys(input.results).sort(), modes);
for (const mode of modes) assert.equal(tap.match(new RegExp(`^    ok \\d+ - ${mode}$`, "gm"))?.length, 1);
const hashes = name => Object.fromEntries(read(name).trim().split("\n").map(line => {
  const match = /^([a-f0-9]{64})  (.+)$/.exec(line);
  assert.ok(match, line);
  return [match[2], match[1]];
}));
const nativeHashes = hashes("native-sha256.txt");
const defaultHashes = Object.values(hashes("default-receiver-sha256.txt"));
assert.equal(defaultHashes.length, 1);
assert.notEqual(nativeHashes[receiver], defaultHashes[0]);
assert.equal(input.executableSha256, fileHash(receiver));
assert.equal(input.executableSha256, nativeHashes[receiver]);
assert.equal(input.reducerExecutableSha256, fileHash(reducer));
assert.equal(input.reducerExecutableSha256, nativeHashes[reducer]);
const leafHashes = hashes("leaf-sha256.txt");
for (const name of ["build/index.js", "build/index_bg.wasm"]) {
  const path = join(leaf, name);
  assert.equal(input.leafInputs[name], fileHash(path));
  assert.equal(input.leafInputs[name], leafHashes[path]);
}
const [positive, stopped] = modes.map(mode => input.results[mode]);
const proof = positive.joined.proof;
assert.equal(positive.joined.trusted, true);
assert.ok(validWriter(proof.writer) && validWriterExit(proof.exit, proof.writer));
assert.deepEqual(proof.writer, positive.writer);
assert.deepEqual(proof.exit, positive.exit);
assert.equal(positive.wrongBearer, 403);
assert.deepEqual(positive.copied, { status: "rejected", reason: "writer_unverified" });
assert.deepEqual(positive.replacementQuery, [502, { error: "outcome_unknown" }]);
assert.equal(positive.replacementBoot.launch_id, proof.writer.launch_id);
assert.equal(positive.replacementBoot.profile_sha256, proof.writer.profile_sha256);
assert.notEqual(positive.replacementBoot.boot_id, proof.writer.boot_id);
assert.deepEqual(positive.deniedEffects, { control: [], output: [] });
assert.deepEqual(positive.deniedDispatches, Array(6).fill(0));
assert.deepEqual(positive.deniedWrites, positive.writes);
assert.deepEqual(stopped.query, [503, { error: "stopped" }]);
assert.deepEqual(stopped.laneReplies, [{ status: 200, reply: '{"status":"stopped"}' }]);
assert.deepEqual(positive.laneReplies, [
  { status: 200, reply: '{"status":"rejected","reason":"writer_unverified"}' },
  { status: 200, reply: '{"status":"ready"}' },
]);
assert.deepEqual(stopped.zeroEffects, { control: [], output: [] });
assert.deepEqual(stopped.dispatches, Array(6).fill(0));
assert.deepEqual(positive.beforeTerminal, { status: "rejected", reason: "local_work_unsettled" });
assert.deepEqual(positive.beforeExit, { status: "rejected", reason: "writer_exit_unverified" });
assert.deepEqual(positive.driftedExit, positive.beforeExit);
assert.deepEqual(positive.wrongStop, { status: "rejected", reason: "stop_identity_or_capture" });
assert.deepEqual(positive.driftedReplay, { status: "rejected", reason: "writer_proof_drift" });
assert.equal(positive.admission.boundary.state, "pending");
assert.deepEqual(positive.admission.boundary.writer, proof.writer);
assert.equal(JSON.parse(positive.admission.body).profile_sha256, proof.writer.profile_sha256);
assert.equal(proof.reservation.record_sha256, sha(positive.admission.body));
assert.equal(proof.reservation.operation_id, proof.capture.reservation);
assert.equal(proof.capture.writer_id, proof.writer.writer_id);
assert.deepEqual(proof.capture, JSON.parse(positive.settled.capture.identity));
assert.equal(proof.native.task, positive.settled.exchange.native_task);
assert.equal(proof.native.grant, positive.settled.exchange.native_grant);
assert.equal(proof.native.task, sha(positive.nativeCalls[0].taskWire));
assert.deepEqual(JSON.parse(positive.nativeCalls[0].taskWire), positive.nativeCalls[0].task);
assert.equal(proof.native.task, positive.nativeCalls[0].bodySha256);
assert.equal(proof.native.terminal_sha256, sha(positive.nativeCalls[0].terminalWire));
assert.deepEqual(JSON.parse(positive.nativeCalls[0].terminalWire), positive.nativeCalls[0].result);
assert.equal(proof.native.terminal_sha256, positive.nativeCalls[0].terminalSha256);
assert.deepEqual(positive.nativeCalls[0].result.identity, positive.nativeCalls[0].task.identity);
assert.equal(positive.atStop.execution.length, 16);
assert.equal(positive.atStop.execution[15].state, "dispatched");
const rows = positive.settled.execution;
assert.equal(rows.length, 20);
assert.ok(rows.every(row => row.identity === positive.settled.capture.identity && row.state === "settled"));
const terminal = rows.at(-1);
assert.equal(JSON.parse(Buffer.from(terminal.body_hex, "hex")).state.Cancelled.fenced, true);
assert.deepEqual(proof.stopAck, {
  owner: input.markerOwner, scope: proof.capture.scope, epoch: positive.stop.epoch,
  stop_request_id: positive.installed.request_id, stop_seq: positive.installed.seq, generation: positive.status.generation.active,
  task: proof.native.task, fence: sha(JSON.stringify({
    part: positive.fenced.recovered, terminal: { ...positive.fenced.terminal, body_hex: terminal.body_hex },
  })),
});
assert.deepEqual(positive.fenced.terminal, { key: terminal.key, etag: terminal.etag, operation_id: terminal.operation_id });
assert.deepEqual(positive.fenceTrace.filter(row => row.op === "put").map(row => row.key), rows.slice(16).map(row => row.key));
assert.equal(positive.status.publication.fenced, true);
assert.equal(positive.status.provider.drained, false);
assert.equal(positive.status.generation.active, 1);
assert.deepEqual(positive.releaseDenied, { ok: false, error: "capture_release_unsettled" });
assert.deepEqual(positive.joinedAfterRestart, positive.joined);
assert.deepEqual(positive.beforeReplay.dispatches.slice(0, 2), [2, 1]);
assert.deepEqual(positive.beforeReplay.dispatches.slice(-2), [0, 0]);
assert.deepEqual(positive.replay, positive.fenced);
assert.deepEqual(positive.beforeReplay, positive.afterReplay);
console.log(JSON.stringify({ ...provenance, modes, receiver: input.executableSha256, reducer: input.reducerExecutableSha256,
  leaf: input.leafInputs["build/index_bg.wasm"], proof, replay: { writes: 0, dispatches: 0, bucketCalls: 0 } }, null, 2));
