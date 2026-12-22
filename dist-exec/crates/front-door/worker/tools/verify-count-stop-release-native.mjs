import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { validWriter, validWriterExit } from "../qualification/count-admission-authority/joined-writer.mjs";

const [directory, receiver, reducer, leaf] = process.argv.slice(2);
assert.ok(directory && receiver && reducer && leaf);
const read = name => readFileSync(join(directory, name), "utf8");
const sha = bytes => createHash("sha256").update(bytes).digest("hex");
const fileHash = path => sha(readFileSync(path));
const git = (...args) => execFileSync("git", args, { encoding: "utf8" }).trim();
const provenance = JSON.parse(read("provenance.json"));
const input = JSON.parse(read("joined.json"));
assert.equal(provenance.candidate, git("rev-parse", "HEAD"));
assert.equal(provenance.candidateTree, git("rev-parse", "HEAD^{tree}"));
assert.equal(provenance.parent, process.env.PARENT);
git("merge-base", "--is-ancestor", provenance.parent, provenance.candidate);

const qual = "qualification/count-admission-authority";
const sources = Object.keys(input.runtimeSources).sort();
assert.deepEqual(sources, [
  ...["receiver.mjs", "marker-lifecycle.mjs", "execution-probe.mjs", "harness.mjs", "gate.js",
    "fixtures/count-scoped-preflight-38d1bc61.js", "fixtures/joined-stop-observer.mjs", "joined-writer.mjs",
    "joined-dispatch.mjs", "joined-exchange.mjs", "joined-stop.mjs",
    ...["count-store.js", "lib.js", "count-store-entry.js"].map(name => `fixtures/count-store-239e5833/${name}`)]
    .map(file => `${qual}/${file}`),
  "src/count-lifecycle.js", "src/count-dispatch.js", "src/lib.js", "test/count-receiver-admission.test.mjs",
  "tools/count-stop-release-case.mjs", "tools/count-writer-case.mjs", "tools/count-writer-owner.mjs",
  "tools/bounded-child.mjs", "tools/dispatch-spy.mjs", "src/count-receiver-readiness.js",
].sort());
for (const path of sources) assert.equal(input.runtimeSources[path], fileHash(path), path);
for (const [name, hashFile] of [["joined-leaf.mjs", `${qual}/joined-leaf.mjs`],
  ["joined-tables.mjs", `${qual}/joined-tables.mjs`], ["private-count.js", "../../scan-leaf-worker/private-count.js"]]) {
  assert.equal(input.leafInputs[name], fileHash(hashFile));
}
const expectHash = (manifest, path, receiptHash) => {
  assert.equal(receiptHash, fileHash(path));
  assert.ok(read(manifest).split("\n").includes(`${receiptHash}  ${path}`));
};
expectHash("native-sha256.txt", receiver, input.executableSha256);
expectHash("native-sha256.txt", reducer, input.reducerExecutableSha256);
for (const path of ["build/index.js", "build/index_bg.wasm"]) {
  expectHash("leaf-sha256.txt", join(leaf, path), input.leafInputs[path]);
}

const tap = read("test.tap");
const modes = ["same-writer", "writer-stopped", "release-resume", "release-delete-lost"]
  .map(mode => `capture-joined-exchange-native-settlement-${mode}`);
assert.deepEqual(Object.keys(input.results).sort(), [...modes].sort());
for (const mode of modes) assert.equal(tap.match(new RegExp(`^    ok \\d+ - ${mode}$`, "gm"))?.length, 1);
for (const [name, count] of Object.entries({ tests: 9, pass: 9, fail: 0, skipped: 0, cancelled: 0, todo: 0 })) {
  assert.match(tap, new RegExp(`^# ${name} ${count}$`, "m"));
}
assert.doesNotMatch(tap, /^\s*not ok\b|^\s*ok\b.*#\s*(?:SKIP|TODO)\b/im);

const commonCases = ["changed request", "stale generation", "stale install sequence", "caller evidence refused",
  "duplicate STOP", "updated STOP", "resume while held", "digest-only trust drift",
  "digest-only acknowledgement replay", "digest-only release refusal",
  "restored acknowledgement trust", "restored acknowledgement replay", "foreign marker"];
for (const mode of modes.slice(2)) {
  const result = input.results[mode];
  const { release, joined: { trusted, proof }, settled, nativeCalls, atStop } = result;
  assert.ok(trusted && validWriter(proof.writer) && validWriterExit(proof.exit, proof.writer));
  assert.equal(proof.reservation.record_sha256, sha(result.admission.body));
  assert.equal(proof.capture.reservation, proof.reservation.operation_id);
  assert.equal(proof.capture.writer_id, proof.writer.writer_id);
  assert.deepEqual(proof.capture, JSON.parse(settled.capture.identity));
  assert.equal(proof.native.task, sha(nativeCalls[0].taskWire));
  assert.equal(proof.native.terminal_sha256, sha(nativeCalls[0].terminalWire));
  assert.deepEqual(nativeCalls[0].task.identity, nativeCalls[0].result.identity);
  assert.equal(nativeCalls[0].status, 200);
  assert.equal(atStop.execution[15].state, "dispatched");
  const store = result.nativeStoreCalls;
  assert.ok(store.every(call => call.complete && call.http === 200 && call.task === proof.native.task));
  const partWrite = store.find(call => call.op === "create" && atStop.execution[15].key.endsWith(call.key));
  assert.equal(partWrite?.status, "unknown");
  assert.deepEqual(proof.stopAck, {
    owner: proof.capture.owner, scope: proof.capture.scope, epoch: 1, stop_request_id: result.stop.request_id,
    stop_seq: result.installed.seq, generation: 1, task: proof.native.task,
    fence: sha(JSON.stringify({ part: result.fenced.recovered,
      terminal: { ...result.fenced.terminal, body_hex: settled.execution.at(-1).body_hex } })),
  });
  assert.equal(settled.execution.length, 20);
  assert.ok(settled.execution.every(row => row.state === "settled"));
  for (const key of ["releasePendingTask", "releaseLiveWriter", "releaseReplacementExit"]) {
    assert.deepEqual(result[key], { status: "rejected", reason: "release_unverified" });
  }
  assert.deepEqual(result.genericCleanup, { status: "rejected", reason: "capture_release_unsettled" });
  assert.deepEqual(result.beforeReplay, result.afterReplay);
  const lost = mode.endsWith("-delete-lost");
  assert.deepEqual(Object.keys(release.cases), [...commonCases, ...(lost ? ["lost DELETE acknowledgement", "physical STOP remains installed"] :
    ["stale slot ETag after CAS", "exact release replay", "stale release after successor"])]);
  for (const record of Object.values(release.cases)) {
    assert.deepEqual(record.before, record.after);
    assert.deepEqual(record.effects, []);
  }
  const cases = release.cases;
  assert.deepEqual(cases["digest-only trust drift"].result, { ok: true, trusted: false });
  assert.deepEqual(cases["digest-only acknowledgement replay"].result, { status: "rejected", reason: "stop_ack_drift" });
  assert.deepEqual(cases["digest-only release refusal"].result, { status: "rejected", reason: "release_unverified" });
  assert.deepEqual(cases["restored acknowledgement replay"].result, result.fenced);
  assert.deepEqual(cases["restored acknowledgement trust"].result, { ok: true, trusted: true, ack: proof.stopAck });
  for (const name of commonCases.filter(name => name.startsWith("digest-only") || name.startsWith("restored"))) {
    assert.equal(cases[name].bucketCalls, 0);
  }
  assert.equal(release.effects[0].op, "delete");
  assert.match(release.effects[0].key, /\/_ops\/running\//);
  if (lost) {
    assert.deepEqual(release.cases["lost DELETE acknowledgement"].result, { status: "rejected", reason: "release_delete_pending" });
    assert.equal(release.cases["physical STOP remains installed"].result.reason, "release_store_stop");
    assert.equal(release.state.generation.active, 1);
    assert.equal(release.effects.length, 1);
    continue;
  }
  const { receipt, afterRelease, next } = release;
  assert.equal(release.effects.length, 2);
  assert.deepEqual(release.effects[1], { target: "CONTROL", op: "put", key: settled.effects[0].key,
    onlyIf: { etagMatches: receipt.held_slot_etag }, operation: receipt.cleanup_id });
  assert.deepEqual(receipt, { ...proof.stopAck, execution: proof.capture.execution,
    reservation: proof.reservation.operation_id, writer_id: proof.writer.writer_id,
    terminal_sha256: proof.native.terminal_sha256, marker_etag: settled.effects[1].etag,
    held_slot_etag: settled.effects[0].etag, cleanup_id: receipt.cleanup_id, released_slot_etag: receipt.released_slot_etag });
  assert.match(receipt.cleanup_id, /^[\da-f]{64}$/);
  assert.match(receipt.released_slot_etag, /^[\da-f]{32}$/);
  assert.deepEqual(afterRelease, { ...result.status, generation: { active: null } });
  assert.deepEqual(release.cases["exact release replay"].result, { status: "released", receipt });
  assert.equal(release.cases["stale release after successor"].result.reason, "release_stale");
  assert.equal(release.receiptOnly.error, "evidence_unverified");
  assert.equal(release.newerReply.error, "resume_not_verified");
  assert.deepEqual(release.olderReply, { ok: false, error: "superseded_attempt", attempt_seq: 3 });
  assert.deepEqual(release.resumed, { ok: true, resumed: true, epoch: 2 });
  assert.equal(release.final.generation.active, 2);
  assert.equal(release.final.retained, afterRelease.retained + 1);
  assert.equal(release.predecessorSha256, sha(JSON.stringify(settled)));
  assert.ok(validWriter(next.writer));
  for (const field of ["boot_id", "launch_id", "writer_id"]) assert.notEqual(next.writer[field], proof.writer[field]);
  assert.notEqual(next.execution, receipt.execution);
  assert.deepEqual(next.evidence.counts, { puts: 1, deletes: 0 });
  assert.equal(next.evidence.admissions.length, 1);
  const [nextOp] = next.evidence.admissions;
  assert.equal(nextOp.status, "settled");
  assert.deepEqual(nextOp.boundary.writer, next.writer);
  assert.equal(nextOp.boundary.epoch, 2);
  assert.equal(nextOp.boundary.generation, 2);
  assert.notEqual(nextOp.boundary.operation_id, receipt.reservation);
  assert.equal(next.object.provenance, nextOp.boundary.operation_id);
  assert.equal(next.object.etag, nextOp.receipt.etag);
  assert.equal(nextOp.boundary.record_sha256, sha(next.object.text));
}
console.log(JSON.stringify({ ...provenance, modes, successfulTestCases: 9, localOnly: true }));
