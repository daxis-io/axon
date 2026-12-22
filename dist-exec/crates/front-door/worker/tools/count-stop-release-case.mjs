import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { waitUntil } from "./dispatch-spy.mjs";

const sha = body => createHash("sha256").update(body).digest("hex");
const rejected = reason => ({ status: "rejected", reason });
const unknown = { status: "unknown", attempted: true };

export async function runJoinedStopRelease({
  mode, scope, lc, admin, journal, restart, snapshot, dispatches, joinedWriter, stopTrace,
  stopKey, marker, slot, fixture, driftExit, resumeAuthorizations, successor, finishSlotAck,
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
  const countEffects = start => stopTrace.slice(start).filter(event =>
    [marker, slot].includes(event.key) && ["put", "delete"].includes(event.op))
    .map(({ target, op, key, onlyIf, operation }) => ({ target, op, key, onlyIf, operation }));
  const inspect = object => fixture("inspect", object);
  const originalMarker = await inspect("marker");
  const originalSlot = await inspect("slot");
  const beforeDispatch = dispatches();
  if (mode.endsWith("-marker-replaced") || mode.endsWith("-slot-replaced")) {
    const isMarker = mode.endsWith("-marker-replaced");
    const name = isMarker ? "marker" : "slot";
    const prior = isMarker ? originalMarker : originalSlot;
    const reason = isMarker ? "release_marker_changed" : "release_slot_changed";
    const exercise = async (label, body, expected) => {
      await fixture("replace", name, { body });
      const before = await inspect(name);
      await readOnly(label, release, expected);
      const after = await inspect(name);
      assert.deepEqual(after, before);
      assert.notEqual(before.version, prior.version);
      assert.equal(before.text, body);
      cases[label].object = { prior, before, after };
    };
    if (isMarker) {
      await restart("marker-unreadable");
      await readOnly("unreadable marker", release, unknown);
      await restart();
      await exercise("oversized marker", "x".repeat(4097), unknown);
    }
    await exercise(`foreign ${name}`, "foreign object", rejected(reason));
    await exercise(`same-byte ${name} replacement`, prior.text, rejected(reason));
    assert.equal(cases[`same-byte ${name} replacement`].object.before.etag, prior.etag);
    assert.equal((await lc("status")).generation.active, 1);
    return { cases, effects: [], state: await lc("status") };
  }

  if (mode.endsWith("-evidence-drift")) {
    assert.deepEqual(await fixture("pending-read", undefined, { state: "issued" }), { ok: true });
    await readOnly("pending Store read after acknowledgement", release, rejected("release_unverified"));
    assert.deepEqual(await fixture("pending-read", undefined, { state: "complete" }), { ok: true });
    driftExit(joinedWriter.replacementBoot.boot_id);
    await readOnly("changed exit after acknowledgement", release, rejected("release_unverified"));
    driftExit(undefined);
    for (const name of ["part", "reservation"]) {
      const prior = await inspect(name);
      await fixture("replace", name, { body: "foreign object" });
      const before = await inspect(name);
      assert.notEqual(prior.version, before.version);
      const trace = stopTrace.length;
      await readOnly(`changed ${name} after acknowledgement`, release, rejected("release_unverified"));
      assert.deepEqual(await inspect(name), before);
      const readKey = name === "part" ? joinedWriter.fenced.recovered.key : joinedWriter.joined.proof.reservation.object_key;
      assert.ok(stopTrace.slice(trace).some(event => event.op === "get" && event.key === readKey));
    }
    assert.equal((await lc("status")).generation.active, 1);
    return { cases, effects: [], state: await lc("status") };
  }

  const start = stopTrace.length;
  if (mode.endsWith("-delete-lost") || mode.endsWith("-slot-lost")) {
    const lostSlot = mode.endsWith("-slot-lost");
    await restart(lostSlot ? "slot-ack-lost" : "delete-ack-lost");
    let concurrent;
    if (lostSlot) {
      const pending = release();
      void pending.catch(() => {});
      try {
        await waitUntil(() => stopTrace.some(event => event.op === "drop_ack" && event.key === slot), 2500);
        concurrent = {
          stop: await fixture("stop", "stop", { body: "concurrent STOP writer" }),
          replacement: await fixture("replace", "slot", { body: "concurrent slot writer" }),
        };
        assert.deepEqual(concurrent, { stop: { ok: false }, replacement: { ok: false } });
      } finally {
        finishSlotAck();
      }
      assert.deepEqual(await pending, unknown);
    } else {
      assert.deepEqual(await release(), unknown);
    }
    assert.deepEqual(await object(marker), { observed: "absent" });
    const landedSlot = await inspect("slot");
    if (lostSlot) {
      assert.equal(landedSlot.text, `released:${joinedWriter.joined.proof.capture.owner}`);
      assert.notEqual(landedSlot.version, originalSlot.version);
    } else {
      assert.deepEqual(landedSlot, originalSlot);
    }
    await restart();
    const label = lostSlot ? "lost slot CAS acknowledgement" : "lost DELETE acknowledgement";
    await readOnly(label, release, rejected(lostSlot ? "release_cleanup_unverified" : "release_delete_pending"));
    assert.deepEqual(await inspect("slot"), landedSlot);
    if (!lostSlot) {
      await fixture("stop", "stop", { body: "a physical STOP stays installed" });
      await readOnly("physical STOP remains installed", release, rejected("release_store_stop"));
      assert.equal((await object(stopKey)).text, "a physical STOP stays installed");
    }
    assert.deepEqual(dispatches(), beforeDispatch);
    assert.equal((await lc("status")).generation.active, 1);
    const effects = countEffects(start);
    assert.deepEqual(effects.map(effect => effect.op), lostSlot ? ["delete", "put"] : ["delete"]);
    return { cases, effects, landedSlot, originalSlot, concurrent, state: await lc("status") };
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
  const physicalSlot = await object(slot);
  assert.equal(physicalSlot.text, `released:${joinedWriter.joined.proof.capture.owner}`);
  await restart("slot-etag-drift");
  await readOnly("stale slot ETag after CAS", release, rejected("release_cleanup_unverified"));
  await restart();
  const releasedSlot = await inspect("slot");
  assert.equal(releasedSlot.etag, physicalSlot.etag);
  assert.equal(releasedSlot.metadata.operation, physicalSlot.provenance);
  const released = await release();
  const origin = { marker: originalMarker, slot: originalSlot, releasedSlot };
  assert.equal(released.status, "released");
  const receipt = released.receipt;
  assert.deepEqual(receipt, {
    ...joinedWriter.joined.proof.stopAck, execution: joinedWriter.joined.proof.capture.execution,
    reservation: joinedWriter.joined.proof.reservation.operation_id,
    writer_id: joinedWriter.writer.writer_id, terminal_sha256: joinedWriter.joined.proof.native.terminal_sha256,
    cleanup_id: releasedSlot.metadata.operation, marker_etag: originalMarker.etag, marker_version: originalMarker.version,
    held_slot_etag: held.etag, held_slot_version: originalSlot.version,
    released_slot_etag: releasedSlot.etag, released_slot_version: releasedSlot.version,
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
  if (mode.endsWith("-resume-stopped")) {
    const paused = admitResume(2, { publicationFenced: true, providerDrained: true }, barrier.promise);
    void paused.reply.catch(() => {});
    try {
      await waitUntil(() => paused.approval.entered, 2500);
      await fixture("stop", "stop", { body: "STOP arrived while resume verification awaited" });
      barrier.resolve();
      const refused = await paused.reply;
      assert.deepEqual(refused, { ok: false, error: "evidence_unverified" });
      const state = await lc("status");
      assert.deepEqual(state.stop, afterRelease.stop);
      assert.equal(state.epoch, 1);
      assert.equal(state.generation.active, null);
      assert.deepEqual(await lc("acquireGeneration", { epoch: 1 }), { ok: false, error: "stopped" });
      await restart();
      await readOnly("physical STOP prevents another resume", () => resume(undefined),
        { ok: false, error: "release_or_store_stop" });
      assert.deepEqual(await lc("status"), state);
      return { cases, effects: countEffects(start), receipt, origin, afterRelease, receiptOnly, refused, state };
    } finally {
      barrier.resolve();
    }
  }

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
  if (mode.endsWith("-successor-stopped")) {
    assert.deepEqual(next.query, [503, { error: "stopped" }]);
    assert.deepEqual(next.evidence.counts, { puts: 0, deletes: 0 });
    assert.equal(next.evidence.admissionDispatches, 0);
    assert.equal(next.evidence.admissions[0].reason, "stopped");
    assert.deepEqual(next.object, { observed: "absent" });
    const state = await lc("status");
    assert.equal(state.epoch, 2);
    assert.equal(state.generation.active, 2);
    assert.equal(state.retained, afterRelease.retained);
    assert.equal((await object(stopKey)).text, "STOP at successor admission");
    return { cases, effects: countEffects(start), receipt, origin, afterRelease, receiptOnly, resumed, next, state };
  }
  if (next.full) {
    assert.equal(next.full.status, 200);
  } else {
    assert.deepEqual(next.query, [502, { error: "outcome_unknown" }]);
    assert.equal(next.calls.at(-1).reply.reason, "successor_reservation_only");
  }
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
  assert.equal(final.generation.active, next.full ? null : 2);
  assert.equal(final.retained, afterRelease.retained + (next.full ? 3 : 1));
  assert.equal(final.stop.installed, false);
  await readOnly("stale release after successor", release, rejected("release_stale"));
  const tried = { status: "refused", stage: "authority", reason: "successor_identity", writes: 0, dispatches: 0 };
  await readOnly("stale predecessor boot at successor gate",
    () => fixture("try-successor", undefined, { writer: joinedWriter.writer, body: next.object.text }), tried);
  await readOnly("reused boot with successor profile",
    () => fixture("try-successor", undefined, { writer: { ...next.writer, boot_id: joinedWriter.writer.boot_id },
      body: next.object.text }), tried);
  const predecessor = await journal();
  assert.deepEqual(predecessor, settled);
  assert.deepEqual(await lc("stopAckRows"), ackRows);
  const finalObjects = await snapshot();
  const oldObjects = rows => next.full ? rows.filter(row => !row.key.includes(next.execution)) : rows;
  assert.deepEqual(oldObjects(finalObjects.output), original.output);
  assert.deepEqual(oldObjects(finalObjects.control).filter(row => ![marker, slot, next.reservationKey].includes(row.key)),
    original.control.filter(row => ![marker, slot].includes(row.key)));
  assert.deepEqual(await object(stopKey), { observed: "absent" });
  if (!next.full) assert.deepEqual(dispatches(), beforeDispatch);

  const effects = countEffects(start);
  assert.deepEqual(effects, [
    { target: "CONTROL", op: "delete", key: marker, onlyIf: undefined, operation: undefined },
    { target: "CONTROL", op: "put", key: slot, onlyIf: { etagMatches: held.etag }, operation: receipt.cleanup_id },
  ]);
  return { cases, effects, receipt, origin, afterRelease, receiptOnly, newerReply, olderReply, resumed, next, final,
    predecessorSha256: sha(JSON.stringify(predecessor)), stopAckRowsSha256: sha(JSON.stringify(ackRows)), finalObjects };
}
