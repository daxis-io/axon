import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { waitUntil } from "./dispatch-spy.mjs";

const sha = body => createHash("sha256").update(body).digest("hex");
const rejected = reason => ({ status: "rejected", reason });
const unknown = { status: "unknown", attempted: true };

export async function runJoinedStopRelease({
  mode, scope, lc, admin, journal, restart, snapshot, dispatches, joinedWriter, stopTrace,
  stopKey, marker, slot, mutate, resumeAuthorizations, successor,
}) {
  const stop = joinedWriter.stop;
  const args = { ...stop, generation: 1, stop_seq: joinedWriter.installed.seq };
  const release = (request = args) => admin("/lc/releaseJoinedStop", request);
  const object = key => admin("/r2/get", { key });
  const original = await snapshot();
  const readOnly = async (name, run, expected) => {
    const before = { storage: await lc("writeCount"), physical: await snapshot(), dispatch: dispatches() };
    const start = stopTrace.length;
    const result = await run();
    assert.deepEqual(result, expected, name);
    const after = { storage: await lc("writeCount"), physical: await snapshot(), dispatch: dispatches() };
    assert.deepEqual(after, before, name);
    const effects = stopTrace.slice(start).filter(event => ["put", "delete"].includes(event.op));
    assert.deepEqual(effects, [], name);
    cases[name] = { result, before, after, effects, bucketCalls: stopTrace.length - start };
  };
  const cases = {};
  await readOnly("changed request", () => release({ ...args, request_id: sha("wrong") }), rejected("release_stale"));
  await readOnly("stale generation", () => release({ ...args, generation: 2 }), rejected("release_identity"));
  await readOnly("stale install sequence", () => release({ ...args, stop_seq: 2 }), rejected("release_stale"));
  await readOnly("caller evidence refused", () => release({ ...args, proof: {} }), rejected("release_identity"));
  await readOnly("duplicate STOP", () => lc("installStop", stop), { ...joinedWriter.installed, replayed: true });
  await readOnly("updated STOP", () => lc("installStop", { ...stop, request_id: sha("new STOP") }),
    { ok: false, error: "stop_conflict", request_id: stop.request_id });
  await readOnly("resume while held", () => lc("resume", { epoch: 1, stop_request_id: stop.request_id, evidence: {} }),
    { ok: false, error: "generation_active", generation: 1 });

  const ackRows = await lc("stopAckRows");
  const digest = sha("wrong fence");
  const drift = await lc("driftForTest", { kind: "stored-fence", value: digest });
  const changedAckRows = [{ ...ackRows[0], identity: JSON.stringify({ ...joinedWriter.joined.proof.stopAck, fence: digest }) }];
  assert.deepEqual(await lc("stopAckRows"), changedAckRows, "only the stored fence digest changed");
  const driftTrace = stopTrace.length;
  await readOnly("digest-only trust drift", () => lc("stopAck"), { ok: true, trusted: false });
  await readOnly("digest-only acknowledgement replay", () => admin("/lc/settleJoinedStop", stop), rejected("stop_ack_drift"));
  await readOnly("digest-only release refusal", release, rejected("release_unverified"));
  assert.equal(stopTrace.length, driftTrace);
  assert.deepEqual(await lc("stopAckRows"), changedAckRows);
  await lc("driftForTest", { kind: "stored-fence", value: drift.old });
  assert.deepEqual(await lc("stopAckRows"), ackRows);
  await readOnly("restored acknowledgement trust", () => lc("stopAck"), { ok: true, trusted: true, ack: joinedWriter.joined.proof.stopAck });
  await readOnly("restored acknowledgement replay", () => admin("/lc/settleJoinedStop", stop), joinedWriter.fenced);
  const originalMarker = await object(marker);
  await mutate(marker, "foreign marker");
  await readOnly("foreign marker", release, rejected("release_marker_changed"));
  assert.equal((await object(marker)).text, "foreign marker");
  await mutate(marker, originalMarker.text);
  assert.deepEqual(await snapshot(), original);

  const countEffects = start => stopTrace.slice(start).filter(event => ["put", "delete"].includes(event.op))
    .map(({ target, op, key, onlyIf, operation }) => ({ target, op, key, onlyIf, operation }));
  const start = stopTrace.length;
  const beforeDispatch = dispatches();
  if (mode.endsWith("-delete-lost")) {
    await restart("delete-ack-lost");
    assert.deepEqual(await release(), unknown);
    assert.deepEqual(await object(marker), { observed: "absent" });
    await restart();
    await readOnly("lost DELETE acknowledgement", release, rejected("release_delete_pending"));
    await mutate(stopKey, "a physical STOP stays installed");
    await readOnly("physical STOP remains installed", release, rejected("release_store_stop"));
    assert.equal((await object(stopKey)).text, "a physical STOP stays installed");
    assert.deepEqual(dispatches(), beforeDispatch);
    assert.equal((await lc("status")).generation.active, 1);
    assert.deepEqual(countEffects(start), [{ target: "CONTROL", op: "delete", key: marker,
      onlyIf: undefined, operation: undefined }]);
    return { cases, effects: countEffects(start), state: await lc("status") };
  }

  await restart("after-delete");
  assert.deepEqual(await release(), unknown);
  assert.deepEqual(await object(marker), { observed: "absent" });
  assert.equal((await lc("status")).generation.active, 1);
  const held = await object(slot);
  assert.equal(held.etag, joinedWriter.joined.proof.capture.slot_etag);

  await restart("after-slot");
  assert.deepEqual(await release(), unknown);
  assert.equal((await lc("status")).generation.active, 1);
  const releasedSlot = await object(slot);
  assert.equal(releasedSlot.text, `released:${joinedWriter.joined.proof.capture.owner}`);
  await restart("slot-etag-drift");
  await readOnly("stale slot ETag after CAS", release, rejected("release_cleanup_unverified"));
  await restart();
  const released = await release();
  assert.equal(released.status, "released");
  const receipt = released.receipt;
  assert.deepEqual(receipt, {
    ...joinedWriter.joined.proof.stopAck, execution: joinedWriter.joined.proof.capture.execution,
    reservation: joinedWriter.joined.proof.reservation.operation_id,
    writer_id: joinedWriter.writer.writer_id, terminal_sha256: joinedWriter.joined.proof.native.terminal_sha256,
    cleanup_id: releasedSlot.provenance, marker_etag: originalMarker.etag,
    held_slot_etag: held.etag, released_slot_etag: releasedSlot.etag,
  });
  const afterRelease = await lc("status");
  assert.deepEqual(afterRelease, { ...joinedWriter.status, generation: { active: null } });
  const settled = await journal();
  assert.deepEqual(settled, joinedWriter.settled);
  assert.deepEqual(dispatches(), beforeDispatch);

  await restart();
  const traceBeforeReplay = stopTrace.length;
  await readOnly("exact release replay", release, released);
  assert.equal(stopTrace.length, traceBeforeReplay, "replay performed a bucket call");
  const resume = authorization => lc("resume", { epoch: 1, stop_request_id: stop.request_id,
    evidence: { authorization, release: receipt } });
  const receiptOnly = await resume(undefined);
  assert.deepEqual(receiptOnly, { ok: false, error: "evidence_unverified" });

  const admitResume = (attempt, observation, hold) => {
    const key = randomUUID();
    const approval = { identity: { scope, epoch: 1, stop_request_id: stop.request_id,
      stop_seq: args.stop_seq, attempt_seq: attempt }, observation, hold };
    resumeAuthorizations.set(key, approval);
    return { approval, reply: resume(key) };
  };
  const barrier = Promise.withResolvers();
  const older = admitResume(2, { publicationFenced: true, providerDrained: true }, barrier.promise);
  void older.reply.catch(() => {});
  let newerReply, olderReply;
  try {
    await waitUntil(() => older.approval.entered, 2500);
    newerReply = await admitResume(3, { publicationFenced: true, providerDrained: false }).reply;
    assert.deepEqual(newerReply, { ok: false, error: "resume_not_verified", publication_fenced: true, provider_drained: false });
    const writes = await lc("writeCount");
    barrier.resolve();
    olderReply = await older.reply;
    assert.deepEqual(olderReply, { ok: false, error: "superseded_attempt", attempt_seq: 3 });
    assert.deepEqual(await lc("writeCount"), writes);
  } finally {
    barrier.resolve();
  }
  await restart();
  const resumed = await admitResume(4, { publicationFenced: true, providerDrained: true }).reply;
  assert.deepEqual(resumed, { ok: true, resumed: true, epoch: 2 });
  assert.deepEqual(await lc("acquireGeneration", { epoch: 2 }), { ok: true, epoch: 2, generation: 2 });
  const next = await successor();
  assert.notEqual(next.writer.boot_id, joinedWriter.writer.boot_id);
  assert.notEqual(next.writer.launch_id, joinedWriter.writer.launch_id);
  assert.notEqual(next.writer.writer_id, joinedWriter.writer.writer_id);
  assert.notEqual(next.execution, receipt.execution);
  assert.deepEqual(next.query, [502, { error: "outcome_unknown" }]);
  assert.equal(next.calls.at(-1).reply.reason, "successor_reservation_only");
  assert.equal(next.evidence.admissionDispatches, 1);
  assert.deepEqual(next.evidence.counts, { puts: 1, deletes: 0 });
  const [admission] = next.evidence.admissions;
  assert.equal(admission.status, "settled");
  assert.equal(admission.created, true);
  assert.deepEqual(admission.boundary.writer, next.writer);
  assert.deepEqual([admission.boundary.epoch, admission.boundary.generation], [2, 2]);
  assert.notEqual(admission.boundary.operation_id, receipt.reservation);
  assert.equal(admission.boundary.object_key, next.reservationKey);
  assert.equal(next.object.provenance, admission.boundary.operation_id);
  assert.equal(next.object.etag, admission.receipt.etag);
  assert.equal(sha(next.object.text), admission.boundary.record_sha256);
  assert.equal(JSON.parse(next.object.text).profile_sha256, next.writer.profile_sha256);
  const final = await lc("status");
  assert.equal(final.epoch, 2);
  assert.equal(final.generation.active, 2);
  assert.equal(final.retained, afterRelease.retained + 1);
  assert.equal(final.stop.installed, false);
  await readOnly("stale release after successor", release, rejected("release_stale"));
  const predecessor = await journal();
  assert.deepEqual(predecessor, settled);
  assert.deepEqual(await lc("stopAckRows"), ackRows);
  const finalObjects = await snapshot();
  assert.deepEqual(finalObjects.output, original.output);
  assert.deepEqual(finalObjects.control.filter(row => ![marker, slot, next.reservationKey].includes(row.key)),
    original.control.filter(row => ![marker, slot].includes(row.key)));
  assert.deepEqual(await object(stopKey), { observed: "absent" });
  assert.deepEqual(dispatches(), beforeDispatch);

  const effects = countEffects(start);
  assert.deepEqual(effects, [
    { target: "CONTROL", op: "delete", key: marker, onlyIf: undefined, operation: undefined },
    { target: "CONTROL", op: "put", key: slot, onlyIf: { etagMatches: held.etag }, operation: receipt.cleanup_id },
  ]);
  return { cases, effects, receipt, afterRelease, receiptOnly, newerReply, olderReply, resumed, next, final,
    predecessorSha256: sha(JSON.stringify(predecessor)), stopAckRowsSha256: sha(JSON.stringify(ackRows)), finalObjects };
}
