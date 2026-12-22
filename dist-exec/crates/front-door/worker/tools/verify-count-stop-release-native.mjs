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
const fullSuccessor = process.env.AXON_COUNT_FULL_SUCCESSOR_PROOF === "1";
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
  ...(fullSuccessor ? ["tools/count-fixture-reads.py", "tools/verify-count-stop-release-native.mjs",
    `${qual}/verify-exchange.py`] : []),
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
const outcomes = {
  resume: ["stale slot ETag after CAS", "exact release replay", "stale release after successor",
    "stale predecessor boot at successor gate", "reused boot with successor profile"],
  "delete-lost": ["lost DELETE acknowledgement", "physical STOP remains installed"],
  "slot-lost": ["lost slot CAS acknowledgement"],
  "marker-replaced": ["unreadable marker", "oversized marker", "foreign marker", "same-byte marker replacement"],
  "slot-replaced": ["foreign slot", "same-byte slot replacement"],
  "resume-stopped": ["stale slot ETag after CAS", "exact release replay", "physical STOP prevents another resume"],
  "successor-stopped": ["stale slot ETag after CAS", "exact release replay"],
  "evidence-drift": ["pending Store read after acknowledgement", "changed exit after acknowledgement",
    "changed part after acknowledgement", "changed reservation after acknowledgement"],
};
if (fullSuccessor) outcomes["full-successor"] = [...outcomes.resume];
const prefix = "capture-joined-exchange-native-settlement-";
const modes = ["same-writer", "writer-stopped", ...Object.keys(outcomes).map(name => "release-" + name)]
  .map(mode => prefix + mode);
const expectedTests = fullSuccessor ? 16 : 15;
assert.deepEqual(Object.keys(input.results).sort(), [...modes].sort());
const roots = [
  "the joined table facade exposes one exact bounded GET per pinned object",
  "the joined table facade rejects an overlong or truncated underlying body",
  "the preflight bridge is the exact reviewed \\#290 file",
  "native authorized COUNT uses one scoped reservation and an opt-in capture grant",
];
const children = ["native route requires literal true from the authority RPC", ...modes];
const events = tap.split("\n").filter(line =>
  /^\s*(?:TAP version\b|# Subtest:|(?:not )?ok\b|\d+\.\.|Bail out!|# (?:tests|suites|pass|fail|cancelled|skipped|todo)\b)/i.test(line));
const entry = (name, index, indent = "") => [`${indent}# Subtest: ${name}`, `${indent}ok ${index} - ${name}`];
const expected = ["TAP version 13", ...roots.slice(0, 3).flatMap((name, i) => entry(name, i + 1)),
  `# Subtest: ${roots[3]}`, ...children.flatMap((name, i) => entry(name, i + 1, "    ")),
  `    1..${children.length}`, `ok 4 - ${roots[3]}`, "1..4", `# tests ${expectedTests}`, "# suites 0",
  `# pass ${expectedTests}`, "# fail 0", "# cancelled 0", "# skipped 0", "# todo 0"];
assert.deepEqual(events, expected, "unexpected COUNT release TAP events");

const commonCases = ["changed request", "stale generation", "stale install sequence", "caller evidence refused",
  "duplicate STOP", "updated STOP", "resume while held", "digest-only trust drift",
  "digest-only acknowledgement replay", "digest-only release refusal",
  "restored acknowledgement trust", "restored acknowledgement replay"];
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
  const outcome = mode.slice((prefix + "release-").length);
  assert.deepEqual(Object.keys(release.cases), [...commonCases, ...outcomes[outcome]]);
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
  if (outcome.endsWith("-replaced")) {
    const name = outcome.slice(0, -"-replaced".length);
    for (const label of [`foreign ${name}`, `same-byte ${name} replacement`]) {
      const record = cases[label];
      assert.equal(record.result.reason, `release_${name}_changed`);
      assert.deepEqual(record.object.before, record.object.after);
      assert.notEqual(record.object.prior.version, record.object.before.version);
      assert.deepEqual(record.effects, []);
    }
    const { prior, before } = cases[`same-byte ${name} replacement`].object;
    assert.equal(before.text, prior.text);
    assert.equal(before.etag, prior.etag);
    if (name === "marker") {
      for (const label of ["unreadable marker", "oversized marker"]) {
        assert.deepEqual(cases[label].result, { status: "unknown", attempted: true });
      }
    }
    assert.deepEqual(release.effects, []);
    assert.equal(release.state.generation.active, 1);
    continue;
  }
  if (outcome === "evidence-drift") {
    for (const label of outcomes[outcome]) assert.equal(cases[label].result.reason, "release_unverified");
    assert.deepEqual(release.effects, []);
    assert.equal(release.state.generation.active, 1);
    continue;
  }
  assert.equal(release.effects[0].op, "delete");
  assert.equal(release.effects[0].key, settled.effects[1].key);
  if (outcome.endsWith("-lost")) {
    const lostSlot = outcome === "slot-lost";
    const name = lostSlot ? "lost slot CAS acknowledgement" : "lost DELETE acknowledgement";
    assert.deepEqual(cases[name].result,
      { status: "rejected", reason: lostSlot ? "release_cleanup_unverified" : "release_delete_pending" });
    assert.deepEqual(release.effects.map(effect => effect.op), lostSlot ? ["delete", "put"] : ["delete"]);
    if (lostSlot) {
      assert.deepEqual(release.concurrent, { stop: { ok: false }, replacement: { ok: false } });
      assert.notEqual(release.landedSlot.version, release.originalSlot.version);
      assert.equal(release.landedSlot.text, `released:${proof.capture.owner}`);
    } else {
      assert.equal(cases["physical STOP remains installed"].result.reason, "release_store_stop");
      assert.deepEqual(release.landedSlot, release.originalSlot);
    }
    assert.equal(release.state.generation.active, 1);
    assert.equal(release.state.stop.installed, true);
    continue;
  }
  const { receipt, afterRelease, next } = release;
  assert.equal(release.effects.length, 2);
  assert.deepEqual(release.effects[1], { target: "CONTROL", op: "put", key: settled.effects[0].key,
    onlyIf: { etagMatches: receipt.held_slot_etag }, operation: receipt.cleanup_id });
  assert.deepEqual(receipt, { ...proof.stopAck, execution: proof.capture.execution,
    reservation: proof.reservation.operation_id, writer_id: proof.writer.writer_id,
    terminal_sha256: proof.native.terminal_sha256, marker_etag: settled.effects[1].etag,
    marker_version: release.origin.marker.version, held_slot_etag: settled.effects[0].etag,
    held_slot_version: release.origin.slot.version, cleanup_id: release.origin.releasedSlot.metadata.operation,
    released_slot_etag: release.origin.releasedSlot.etag, released_slot_version: release.origin.releasedSlot.version });
  assert.match(receipt.cleanup_id, /^[\da-f]{64}$/);
  assert.match(receipt.released_slot_etag, /^[\da-f]{32}$/);
  assert.deepEqual(afterRelease, { ...result.status, generation: { active: null } });
  assert.deepEqual(release.cases["exact release replay"].result, { status: "released", receipt });
  assert.equal(release.cases["exact release replay"].bucketCalls, 0);
  assert.equal(release.receiptOnly.error, "evidence_unverified");
  if (outcome === "resume-stopped") {
    assert.deepEqual(release.refused, { ok: false, error: "evidence_unverified" });
    assert.deepEqual(release.state.stop, afterRelease.stop);
    assert.equal(release.state.epoch, 1);
    assert.equal(release.state.generation.active, null);
    continue;
  }
  if (outcome === "successor-stopped") {
    assert.deepEqual(release.resumed, { ok: true, resumed: true, epoch: 2 });
    assert.deepEqual(next.query, [503, { error: "stopped" }]);
    assert.deepEqual(next.evidence.counts, { puts: 0, deletes: 0 });
    assert.equal(next.evidence.admissions[0].reason, "stopped");
    assert.deepEqual(next.object, { observed: "absent" });
    assert.equal(release.state.generation.active, 2);
    assert.equal(release.state.retained, afterRelease.retained);
    continue;
  }
  assert.equal(release.cases["stale release after successor"].result.reason, "release_stale");
  for (const name of ["stale predecessor boot at successor gate", "reused boot with successor profile"]) {
    assert.equal(cases[name].result.reason, "successor_identity");
    assert.equal(cases[name].bucketCalls, 0);
  }
  assert.equal(release.newerReply.error, "resume_not_verified");
  assert.deepEqual(release.olderReply, { ok: false, error: "superseded_attempt", attempt_seq: 3 });
  assert.deepEqual(release.resumed, { ok: true, resumed: true, epoch: 2 });
  assert.equal(release.final.generation.active, next.full ? null : 2);
  assert.equal(release.final.retained, afterRelease.retained + (next.full ? 3 : 1));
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
  if (outcome === "full-successor") verifySuccessor(next, result);
}
function verifySuccessor({ full: proof, writer, execution, reservationKey, evidence }, predecessor) {
  const { beforeShort, beforeReplay, afterReplay, effects, journal, response, binding } = proof;
  assert.deepEqual(proof.oldBearer, [403, { error: "access_denied" }]);
  assert.deepEqual(proof.afterOldBearer, beforeShort);
  assert.deepEqual(proof.short, [413, { error: "read_limit_exceeded" }]);
  assert.deepEqual(proof.afterShort, beforeShort);
  assert.deepEqual(proof.oldBearerReads, []);
  assert.deepEqual(proof.shortReads, []);
  const plannedFiles = ["00000000000000000000.json", input.manifest[1].path].sort();
  assert.deepEqual([...new Set(proof.planningReads.map(event => event.file))].sort(), plannedFiles);
  for (const file of plannedFiles) assert.ok(proof.planningReads.some(event => event.file === file && event.op === "access"));
  assert.deepEqual(proof.replay, [409, { error: "execution_used" }]);
  assert.deepEqual(afterReplay, { ...beforeReplay, relayCalls: beforeReplay.relayCalls + 1 });
  assert.equal(proof.status, 200);
  assert.equal(journal.capture.state, "closed");
  const identity = JSON.parse(journal.capture.identity);
  assert.deepEqual([identity.epoch, identity.generation, identity.execution, identity.owner, identity.writer_id],
    [2, 2, execution, proof.markerOwner, writer.writer_id]);
  assert.equal(identity.reservation, evidence.admissions[0].boundary.operation_id);
  assert.equal(identity.slot_etag, journal.effects[0].etag);
  assert.equal(identity.marker, journal.effects[1].operation_id);
  assert.equal(identity.receipt_sha256, evidence.admissions[0].boundary.record_sha256);
  assert.deepEqual(journal.operations.map(row => [row.epoch, row.generation, row.execution_id, row.action, row.state]),
    [[2, 2, execution, "marker_create", "settled"], [2, 2, execution, "marker_remove", "settled"]]);
  assert.equal(binding.execution_id, execution);
  assert.equal(binding.table_uri, input.joinedFixture.tableUri);
  assert.equal(binding.active_snapshot_sha256, input.joinedFixture.activeSnapshot);
  assert.equal(binding.manifest_sha256, identity.manifest_sha256);
  assert.equal(binding.manifest_sha256, sha(JSON.stringify(input.manifest)));
  const fixture = join(directory, "full-successor", "fixture");
  for (const object of input.manifest) {
    const bytes = readFileSync(join(fixture, object.path));
    assert.equal(bytes.length, object.byte_size);
    assert.equal(sha(bytes), object.sha256);
  }
  const parquet = input.manifest[1];
  assert.equal(binding.active_snapshot_sha256, sha(JSON.stringify([0, [[parquet.path, parquet.byte_size, parquet.sha256]]])));
  assert.equal(fileHash(join(fixture, "_delta_log", "00000000000000000001.json")), input.joinedFixture.v1LogSha256);
  assert.equal(fileHash(join(fixture, "new-data.parquet")), input.joinedFixture.v1DataSha256);
  assert.equal(binding.delta_version, 0);
  assert.equal(sha(binding.enforcement_owner), input.owner);
  assert.equal(response.headers["content-type"], "application/vnd.apache.arrow.stream");
  assert.equal(response.headers["cache-control"], "no-store");
  for (const [name, expected] of Object.entries({
    "execution-id": execution, "snapshot-manifest": identity.manifest_sha256, "snapshot-version": "0",
    "snapshot-files": "1", "scan-bytes": "33316", "leaf-invocations": "1", "native-invocations": "1",
  })) assert.equal(response.headers["x-axon-" + name], expected);
  assert.deepEqual(proof.dispatches.map(({ path, status }) => [path, status]),
    [["/probe-leaf/v3/count", 200], ["/probe-native/v3/tasks", 200]]);
  const [leaf, native] = proof.dispatches;
  verifyActiveFence(proof, predecessor, native);
  assert.equal(leaf.sha256, journal.dispatch.task_sha256);
  assert.equal(leaf.task.identity.execution_id, execution);
  const table = leaf.task.task.ScanToObjects.scan.table;
  assert.deepEqual([table.root_uri, table.snapshot_version, table.column_mapping_mode, table.reader_features],
    [binding.table_uri, 0, "None", []]);
  assert.equal(native.sha256, journal.exchange.native_task);
  const [reply] = proof.nativeCalls;
  assert.equal(reply.bodySha256, native.sha256);
  assert.equal(reply.terminalSha256, sha(reply.terminalWire));
  assert.equal(reply.status, 200);
  assert.ok(reply.complete && reply.result.outcome.Ok);
  assert.deepEqual(reply.result.identity, native.task.identity);
  assert.equal(native.task.identity.execution_id, execution);
  assert.equal(beforeReplay.nativeCalls - beforeShort.nativeCalls, proof.nativeCalls.length);
  assert.equal(beforeReplay.nativeStoreCalls - beforeShort.nativeStoreCalls, proof.nativeStoreCalls.length);
  assert.ok(proof.nativeStoreCalls.every(call => call.complete && call.http === 200 && call.task === native.sha256));
  assert.deepEqual(beforeReplay.external, beforeShort.external);
  assert.deepEqual(proof.events.filter(event => event.path === "/wasm").map(event => event.status), [200]);
  assert.deepEqual(journal.tableReads.map(row => [row.requested, row.state]), [[16384, "complete"], [548, "complete"]]);
  assert.equal(journal.tableReads[1].sha256, input.manifest[1].sha256);
  assert.equal(journal.execution.length, 21);
  assert.ok(journal.execution.every(row => row.state === "settled" && row.bucket_attempted === 1 &&
    row.key.includes(execution) && row.identity === journal.capture.identity));
  assert.deepEqual(journal.effects.map(row => [row.op, row.state]),
    [["create", "settled"], ["create", "settled"], ["remove", "settled"], ["cas", "settled"]]);
  assert.deepEqual(proof.marker, { observed: "absent" });
  assert.equal(proof.slot.text, `released:${proof.markerOwner}`);
  assert.equal(proof.slot.etag, journal.effects[3].etag);
  assert.ok(validWriterExit(proof.exit, writer));
  assert.ok(proof.reducerExit.confirmed && !proof.reducerExit.escalated);
  const [reserve, slot, marker, ...rest] = effects;
  assert.deepEqual([reserve.key, reserve.op, reserve.onlyIf, reserve.operation],
    [reservationKey, "put", { etagDoesNotMatch: "*" }, identity.reservation]);
  assert.deepEqual([slot.key, marker.key], journal.effects.slice(0, 2).map(row => row.key));
  assert.ok([slot, marker].every(row => row.op === "put" && row.onlyIf?.etagDoesNotMatch === "*"));
  const tail = rest.splice(-2);
  assert.deepEqual(tail.map(row => [row.key, row.op]), [[marker.key, "delete"], [slot.key, "put"]]);
  assert.deepEqual(tail[1].onlyIf, { etagMatches: identity.slot_etag });
  assert.deepEqual(rest.map(row => [row.key, row.operation, row.onlyIf]),
    journal.execution.map(row => [row.key, row.operation_id,
      row.op === "create" ? { etagDoesNotMatch: "*" } : { etagMatches: row.condition }]));
  const published = journal.execution.at(-1);
  const finalKeys = new Map(journal.execution.map(row => [row.key, row.etag]));
  finalKeys.set(reserve.key, evidence.admissions[0].receipt.etag);
  finalKeys.set(slot.key, proof.slot.etag);
  const objectRows = physical => [...physical.control, ...physical.output];
  const beforeKeys = new Set(objectRows(beforeShort.physical).map(row => row.key));
  const newObjects = objectRows(beforeReplay.physical).filter(row => !beforeKeys.has(row.key));
  assert.deepEqual(new Map(newObjects.map(row => [row.key, row.etag])), finalKeys);
  assert.equal(proof.published.provenance, published.operation_id);
  assert.equal(proof.published.etag, published.etag);
  assert.equal(Buffer.from(proof.published.text).toString("hex"), published.body_hex);
  assert.equal(journal.execution.filter(row => row.key === published.key && JSON.parse(Buffer.from(row.body_hex, "hex").toString()).state?.Published).length, 1);
  assert.equal(response.sha256, fileHash(join(directory, "full-successor", "result.arrow")));
  const oracleInput = JSON.parse(read("full-successor/capture-joined-exchange.json"));
  for (const key of ["journal", "nativeCalls", "events", "response", "latePredecessor"]) assert.deepEqual(oracleInput[key], proof[key]);
  for (const call of proof.calls.filter(call => call.path === "/v1/count-store")) {
    const reply = JSON.parse(call.reply);
    if (reply.identity?.nonce !== undefined) assert.equal(reply.identity.nonce, "[redacted]");
  }
  console.log(JSON.stringify({ execution, epoch: identity.epoch, generation: identity.generation,
    beforeShort, beforeReplay, afterReplay, shortFixtureEvents: proof.shortReads.length,
    planningFixtureEvents: proof.planningReads.length, bucketPuts: effects.filter(row => row.op === "put").length,
    bucketDeletes: effects.filter(row => row.op === "delete").length, leafDispatches: proof.dispatches.filter(row =>
      row.path === "/probe-leaf/v3/count").length, reducerDispatches: proof.nativeCalls.length,
    publication: proof.published.provenance,
    latePredecessor: { epoch: proof.latePredecessor.cas.before.state.epoch,
      activeGeneration: proof.latePredecessor.cas.before.state.generation.active,
      cas: proof.latePredecessor.cas.response, native: proof.latePredecessor.native.response,
      store: proof.latePredecessor.store.response } }));
}

function verifyActiveFence(proof, predecessor, successorTask) {
  const { latePredecessor: late, beforeShort } = proof;
  const { settled } = predecessor;
  const { manifest_sha256, deadline_at_ms, receipt_sha256, execution } = predecessor.joined.proof.capture;
  const { native } = predecessor.joined.proof;
  assert.deepEqual(late.captureBegin, { successes: 1, matchingNonce: true, phase: "capture_begin",
    grant: { manifest_sha256, deadline_at_ms, receipt_sha256 } });
  const before = late.cas.before;
  assert.equal(before.state.epoch, 2);
  assert.equal(before.state.generation.active, 2);
  assert.equal(before.state.scope_bound, true);
  assert.equal(before.state.stop.installed, false);
  assert.equal(before.predecessor.capture.state, "closed");
  assert.deepEqual(before.predecessor.capture, settled.capture);
  assert.equal(before.predecessor.journalSha256, sha(JSON.stringify(settled)));
  assert.equal(before.predecessor.nativeTask, native.task);
  assert.equal(before.successor.capture.state, "pending");
  assert.equal(before.successor.capture.identity, proof.journal.capture.identity);
  assert.match(before.successor.journalSha256, /^[0-9a-f]{64}$/);
  assert.equal(before.successor.rows, 15);
  assert.equal(before.successor.nativeTask, null);
  assert.deepEqual([before.predecessor.publications, before.successor.publications], [0, 0]);
  assert.equal(before.nativeCalls, beforeShort.nativeCalls);
  assert.equal(before.nativeStoreCalls, beforeShort.nativeStoreCalls);
  assert.equal(before.events - beforeShort.events, proof.events.length);
  assert.ok(Object.values(before.physical).flat().every(row => typeof row.version === "string" && row.version.length > 0));
  assert.equal(late.successorTaskSha256, successorTask.sha256);
  assert.equal(proof.calls.findIndex(call => call.path === "/probe-native/v3/tasks"), before.relayCalls);
  assert.deepEqual(proof.calls.slice(0, before.relayCalls).filter(call => call.path !== "/v1/count-store")
    .map(({ path, status }) => [path, status]), [["/probe-leaf/v3/count", 200]]);
  for (const probe of [late.cas, late.native, late.store]) {
    assert.deepEqual(probe.before, before);
    assert.deepEqual(probe.after, before);
  }
  const originalCAS = settled.execution[5];
  assert.equal(originalCAS.op, "cas");
  assert.equal(originalCAS.key, `${input.root}x/${execution}/_control/${execution}/_execution.json`);
  assert.deepEqual(late.cas.request, { op: "cas", args: { key: originalCAS.key.slice(input.root.length),
    etag: originalCAS.condition, body_hex: originalCAS.body_hex } });
  assert.deepEqual(late.cas.response, { nonceMatches: true, result: { status: "rejected", reason: "execution_grant" } });
  assert.equal(late.native.taskSha256, native.task);
  assert.deepEqual(late.native.response, [403, { error: "native_grant" }]);
  const originalPart = settled.execution[15];
  assert.deepEqual(late.store.request, { op: "create",
    args: { key: originalPart.key.slice(input.root.length), body_hex: originalPart.body_hex } });
  assert.equal(late.store.taskSha256, native.task);
  assert.deepEqual(late.store.response, [200, { status: "rejected", reason: "exchange_key_or_size" }]);
}
console.log(JSON.stringify({ ...provenance, modes, successfulTestCases: expectedTests, localOnly: true }));
