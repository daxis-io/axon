import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { waitUntil } from "./dispatch-spy.mjs";

const sha = body => createHash("sha256").update(body).digest("hex");

export async function runJoinedWriter({
  mode, writer, writerOwner, spawnReceiver, announceReceiver, address, bearer, requestAt,
  lc, admin, journal, wire, evidence, release, restart, releaseGeneration, snapshot,
  reservationKey, receipt, marker, slot, stopKey, stopTrace, held, nativeCalls, nativeStoreCalls, dispatches, driftExit, laneReplies, releaseCase,
}) {
  const stop = { epoch: 1, request_id: sha(mode) };
  const testReleaseRefusal = async reason => {
    if (!releaseCase) return;
    const before = { writes: await lc("writeCount"), dispatch: dispatches(), trace: stopTrace.length };
    const reply = await admin("/lc/releaseJoinedStop", { ...stop, generation: 1, stop_seq: 1 });
    assert.deepEqual(reply, { status: "rejected", reason });
    assert.deepEqual({ writes: await lc("writeCount"), dispatch: dispatches(), trace: stopTrace.length }, before);
    return reply;
  };
  const settle = (args = stop) => admin("/lc/settleJoinedStop", args);
  const read = () => admin("/lc/joinedWriterProof", {});
  const untrusted = { ok: true, trusted: false };
  const expectNoWork = async () => {
    assert.deepEqual(await snapshot(), { control: [], output: [] });
    assert.deepEqual((await evidence()).counts, { puts: 0, deletes: 0 });
    assert.equal((await evidence()).admissionDispatches, 0);
    assert.deepEqual(dispatches(), [0, 0, 0, 0, 0, 0]);
    assert.deepEqual((await journal()).effects, []);
    assert.equal((await journal()).capture, null);
    assert.deepEqual(await read(), untrusted);
  };
  const install = async () => {
    const installed = await lc("installStop", stop);
    assert.deepEqual(installed, { ok: true, replayed: false, stop_epoch: 1, request_id: stop.request_id, seq: 1 });
    return installed;
  };
  if (mode.endsWith("-writer-stopped")) {
    const installed = await install();
    const writes = await lc("writeCount");
    const query = await requestAt(address);
    assert.deepEqual(laneReplies(), [{ status: 200, reply: '{"status":"stopped"}' }], JSON.stringify(query));
    assert.deepEqual(query, [503, { error: "stopped" }]);
    await expectNoWork();
    assert.deepEqual(await lc("writeCount"), writes);
    return { writer, stop, installed, query, writes, zeroEffects: await snapshot(), dispatches: dispatches(), laneReplies: laneReplies() };
  }

  const readiness = await fetch(`http://${address}/private/v1/count-readiness`, {
    method: "POST", headers: { authorization: `Bearer ${bearer}` },
    body: JSON.stringify({ role: "coordinator", launch_id: writer.launch_id }),
    signal: AbortSignal.timeout(2000),
  });
  assert.equal(readiness.status, 403);
  await readiness.body.cancel();

  const writes = await lc("writeCount");
  const copied = await wire("create", { key: reservationKey, body_hex: Buffer.from(receipt).toString("hex") }, {
    "x-axon-count-writer-boot": writer.boot_id,
    "x-axon-count-writer-launch": writer.launch_id,
    "x-axon-count-writer-profile": writer.profile_sha256,
    "x-axon-count-writer-id": writer.writer_id,
  });
  assert.deepEqual(copied, { status: "rejected", reason: "writer_unverified" });
  await expectNoWork();

  const replacement = spawnReceiver();
  const replacementAddress = await announceReceiver(replacement);
  const replacementBoot = await writerOwner.replacement(replacementAddress);
  assert.ok(replacementBoot.boot_id);
  assert.notEqual(replacementBoot.boot_id, writer.boot_id);
  assert.equal(replacementBoot.launch_id, writer.launch_id);
  assert.equal(replacementBoot.profile_sha256, writer.profile_sha256);
  const replacementQuery = await requestAt(replacementAddress);
  const replacementLane = { status: 200, reply: '{"status":"rejected","reason":"writer_unverified"}' };
  assert.deepEqual(laneReplies(), [replacementLane], JSON.stringify(replacementQuery));
  assert.deepEqual(replacementQuery, [502, { error: "outcome_unknown" }]);
  assert.ok((await replacement.stop()).confirmed);
  await expectNoWork();
  const deniedWrites = await lc("writeCount");
  assert.deepEqual(deniedWrites, writes);
  const deniedEffects = await snapshot();
  const deniedDispatches = dispatches();

  const pending = requestAt(address);
  // Teardown releases the barrier even if an assertion while the request is in flight fails.
  void pending.catch(() => {});
  await waitUntil(() => held.includes("/native-part-ack"), 5500);
  assert.deepEqual(laneReplies(), [replacementLane, { status: 200, reply: '{"status":"ready"}' }]);
  const atStop = await journal();
  assert.equal(atStop.execution.length, 16);
  assert.equal(atStop.execution[15].state, "dispatched");
  assert.equal(atStop.execution[15].bucket_attempted, 1);
  assert.equal(atStop.exchange.native_task, nativeCalls[0].bodySha256);
  assert.equal(atStop.exchange.native_grant, atStop.execution[14].operation_id);
  assert.equal(nativeCalls[0].complete, false);
  assert.equal(nativeStoreCalls.at(-1).complete, false);
  const installed = await install();
  const releasePendingTask = await testReleaseRefusal("release_unverified");
  const beforeTerminal = await settle();
  assert.deepEqual(beforeTerminal, { status: "rejected", reason: "local_work_unsettled" });
  release();
  const query = await pending;
  assert.deepEqual(query, [502, { error: "outcome_unknown" }]);
  assert.equal(nativeCalls.length, 1);
  assert.equal(nativeCalls[0].complete, true);
  assert.equal(nativeCalls[0].status, 200);
  assert.deepEqual(nativeCalls[0].result.identity, nativeCalls[0].task.identity);
  assert.ok(nativeCalls[0].result.outcome.Err);
  if (releaseCase) {
    assert.ok(nativeStoreCalls.every(call => call.complete && call.http === 200 && call.task === nativeCalls[0].bodySha256));
    const forwarded = nativeStoreCalls.find(call => call.op === "create" && atStop.execution[15].key.endsWith(call.key));
    assert.equal(forwarded?.status, "unknown");
  }

  const heldState = await lc("status");
  const heldFiles = await snapshot();
  const heldWrites = await lc("writeCount");
  const releaseLiveWriter = await testReleaseRefusal("release_unverified");
  let genericCleanup;
  if (releaseCase) {
    const credential = { "x-axon-count-writer-token": writerOwner.token, "x-axon-count-writer-boot": writer.boot_id };
    const calls = dispatches();
    const trace = stopTrace.length;
    genericCleanup = await wire("remove", { key: marker.slice(marker.indexOf("_ops/")) }, credential);
    assert.deepEqual(genericCleanup, { status: "rejected", reason: "capture_release_unsettled" });
    assert.deepEqual(dispatches(), calls);
    assert.deepEqual(stopTrace.slice(trace).filter(event => ["delete", "put"].includes(event.op)), []);
  }
  const beforeExit = await settle();
  assert.deepEqual(beforeExit, { status: "rejected", reason: "writer_exit_unverified" });
  assert.deepEqual(await settle({ ...stop, exit: { listener_closed: true } }), { status: "rejected", reason: "stop_identity" });
  assert.deepEqual(await read(), untrusted);
  assert.deepEqual(await lc("writeCount"), heldWrites);
  assert.deepEqual(await snapshot(), heldFiles);
  assert.deepEqual(await journal(), atStop);

  const exit = await writerOwner.confirmExit();
  assert.ok(exit);
  assert.deepEqual(exit.writer, writer);
  driftExit(replacementBoot.boot_id);
  const releaseReplacementExit = await testReleaseRefusal("release_unverified");
  const driftedExit = await settle();
  assert.deepEqual(driftedExit, beforeExit);
  driftExit(undefined);
  const wrongStop = await settle({ ...stop, request_id: sha("foreign STOP") });
  assert.deepEqual(wrongStop, { status: "rejected", reason: "stop_identity_or_capture" });
  assert.deepEqual(await lc("status"), heldState);
  assert.deepEqual(await lc("writeCount"), heldWrites);
  assert.deepEqual(await read(), untrusted);

  const admission = (await evidence()).admissions[0];
  assert.deepEqual(admission.boundary.writer, writer);
  assert.equal(admission.boundary.state, "pending");
  assert.equal(admission.boundary.record_sha256, sha(receipt));
  const fenceStart = stopTrace.length;
  const fenced = await settle();
  assert.equal(fenced.status, "acknowledged", JSON.stringify(fenced));
  const fenceTrace = stopTrace.slice(fenceStart);
  assert.equal(fenceTrace.filter(event => event.op === "put").length, 4);
  const joined = await read();
  assert.equal(joined.trusted, true, JSON.stringify(joined));
  assert.deepEqual(joined.proof.writer, writer);
  assert.deepEqual(joined.proof.exit, exit);
  assert.deepEqual(joined.proof.stopAck, (await lc("stopAck")).ack);
  assert.deepEqual(joined.proof.capture, JSON.parse(atStop.capture.identity));
  assert.equal(joined.proof.reservation.record_sha256, sha(receipt));
  assert.equal(joined.proof.native.task, nativeCalls[0].bodySha256);
  assert.equal(joined.proof.native.terminal_sha256, nativeCalls[0].terminalSha256);
  const settled = await journal();
  assert.equal(settled.execution.length, 20);
  assert.equal(settled.capture.state, "closed");
  assert.equal(settled.execution.some(row => row.key.endsWith("/_execution.json") &&
    JSON.parse(Buffer.from(row.body_hex, "hex").toString("utf8")).state.Published), false);
  const physical = await snapshot();
  assert.ok(physical.control.some(object => object.key === marker));
  assert.ok(physical.control.some(object => object.key === slot));
  assert.ok(!physical.control.some(object => object.key === stopKey));
  const status = await lc("status");
  assert.equal(status.generation.active, 1);
  assert.equal(status.publication.fenced, true);
  assert.equal(status.provider.drained, false);
  const releaseDenied = await releaseGeneration();
  assert.deepEqual(releaseDenied, { ok: false, error: "capture_release_unsettled" });

  await restart();
  const beforeReplay = { writes: await lc("writeCount"), dispatches: dispatches(), trace: stopTrace.length };
  const joinedAfterRestart = await read();
  assert.deepEqual(joinedAfterRestart, joined);
  assert.deepEqual(beforeReplay.dispatches.slice(0, 2), [2, 1]);
  assert.deepEqual(beforeReplay.dispatches.slice(-2), [0, 0]);
  const replay = await settle();
  assert.deepEqual(replay, fenced);
  const afterReplay = { writes: await lc("writeCount"), dispatches: dispatches(), trace: stopTrace.length };
  assert.deepEqual(afterReplay, beforeReplay);
  assert.deepEqual(await journal(), settled);
  assert.deepEqual(await lc("status"), status);
  assert.deepEqual(await snapshot(), physical);
  const drift = await lc("driftForTest", { kind: "live-witness", value: "00" });
  const beforeDrift = { writes: await lc("writeCount"), dispatches: dispatches(), trace: stopTrace.length };
  assert.deepEqual(await read(), untrusted);
  const driftedReplay = await settle();
  assert.deepEqual(driftedReplay, { status: "rejected", reason: releaseCase ? "stop_ack_drift" : "writer_proof_drift" });
  assert.deepEqual({ writes: await lc("writeCount"), dispatches: dispatches(), trace: stopTrace.length }, beforeDrift);
  assert.deepEqual(await releaseGeneration(), releaseDenied);
  assert.equal((await lc("status")).generation.active, 1);
  await lc("driftForTest", { kind: "live-witness", value: drift.old });
  assert.deepEqual(await read(), joined);
  return { writer, copied, replacementBoot, replacementQuery, deniedEffects, deniedDispatches, writes, deniedWrites,
    wrongBearer: readiness.status, laneReplies: laneReplies(), stop, installed, atStop, beforeTerminal, query, nativeCalls, ...(releaseCase && { nativeStoreCalls }), beforeExit, driftedExit, wrongStop, admission,
    releasePendingTask, releaseLiveWriter, releaseReplacementExit, genericCleanup, exit, fenced, fenceTrace, joined, joinedAfterRestart, settled, physical, status, releaseDenied, replay, beforeReplay, afterReplay, driftedReplay };
}
