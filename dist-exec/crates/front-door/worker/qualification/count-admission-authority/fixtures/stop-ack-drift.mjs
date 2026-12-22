// Drift contract for a stored STOP acknowledgement, shared by the native joined test and the seeded Workerd
// test so both run the same checks. Three separate states are proven for each kind of drift:
//   1. injected: a snapshot taken after the deliberate injection differs from the baseline in that field only;
//   2. refused:  the settle is refused as stop_ack_drift with zero writes and leaves the injected state as is;
//   3. restored: the exact baseline is back, and an exact replay is acknowledged with zero writes.
// The snapshot includes the stop_ack rows, because the marker journal does not cover them.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";

const sha = value => createHash("sha256").update(value).digest("hex");
export const stateDigest = value => sha(JSON.stringify(value));
export const DRIFTS = {
  "stored-owner": [sha("drifted owner"), (state, value) => {
    state.proofs[0].identity = JSON.stringify({ ...JSON.parse(state.proofs[0].identity), owner: value });
  }],
  "live-task": [sha("drifted task"), (state, value) => { state.journal.exchange.native_task = value; }],
  "live-witness": ["00", (state, value) => { state.journal.execution.at(-1).body_hex = value; }],
};

export async function checkStopAckDrift({ lc, journal, settleStop, bucketCalls, stopAck, ack }) {
  const snapshot = async () => ({ journal: await journal(), status: await lc("status", {}), proofs: await lc("stopAckRows", {}) });
  // Runs one settle and requires zero SQLite mutations, zero syncs and zero bucket or binding calls.
  const readOnlySettle = async (expected, label) => {
    const before = await lc("writeCount", {});
    const start = (await bucketCalls()).length;
    assert.deepEqual(await settleStop(), expected, label);
    const measured = { before, after: await lc("writeCount", {}), bucketTrace: (await bucketCalls()).slice(start) };
    assert.deepEqual(measured.after, before, `${label}: no SQLite mutation or sync`);
    assert.deepEqual(measured.bucketTrace, [], `${label}: no bucket call`);
    return measured;
  };

  const drift = {};
  for (const [kind, [value, change]] of Object.entries(DRIFTS)) {
    const baseline = await snapshot();
    assert.equal(baseline.proofs.length, 1, `${kind}: one stored proof`);
    const before = await lc("writeCount", {});
    const { ok, old } = await lc("driftForTest", { kind, value });
    assert.equal(ok, true, kind);
    // Positive control: the counter that must stay still below does move for a real mutation.
    const injection = { before, after: await lc("writeCount", {}) };
    assert.ok(injection.after.sql > before.sql, `${kind}: the injection is a counted mutation`);

    const injected = await snapshot();
    const expected = structuredClone(baseline);
    change(expected, value);
    assert.notDeepEqual(injected, baseline, `${kind}: the injection changed the state`);
    assert.deepEqual(injected, expected, `${kind}: the injection changed only the drifted field`);
    const trust = await lc("stopAck", {});
    assert.deepEqual(trust, { ok: true, trusted: false }, `${kind}: drift untrusts the proof`);

    const refused = { status: "rejected", reason: "stop_ack_drift" };
    const refusal = await readOnlySettle(refused, `${kind}: refused settle`);
    const afterRefusal = await snapshot();
    assert.deepEqual(afterRefusal, injected, `${kind}: the refused settle left the injected state unchanged`);

    assert.deepEqual(await lc("driftForTest", { kind, value: old }), { ok: true, old: value }, kind);
    const restored = await snapshot();
    assert.deepEqual(restored, baseline, `${kind}: the restore returned the exact original state`);
    assert.deepEqual(await lc("stopAck", {}), stopAck, `${kind}: the exact original is trusted again`);
    const replay = await readOnlySettle(ack, `${kind}: exact replay after restore`);
    const afterReplay = await snapshot();
    assert.deepEqual(afterReplay, baseline, `${kind}: the exact replay left the original state unchanged`);

    drift[kind] = { value, original: old, untrusted: trust.trusted === false, refused, injection, refusal, replay,
      states: Object.fromEntries(Object.entries({ baseline, injected, afterRefusal, restored, afterReplay })
        .map(([name, state]) => [name, { journal: stateDigest(state.journal), all: stateDigest(state) }])) };
  }
  return drift;
}
