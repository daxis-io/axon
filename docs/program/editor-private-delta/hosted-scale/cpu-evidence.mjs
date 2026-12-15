import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { cpuProbeModule } from "../../../../apps/axon-web/tests/private-delta/cpu-cancellation.mjs";

const sha = (bytes) => createHash("sha256").update(bytes).digest("hex");
const key = (o) => [o.path, o.start, o.end, o.bodyBytes];

// Compare times only within each clock. BroadcastChannel records page receipt separately.
function checkProbe(attempt, operations) {
  const { probe } = attempt;
  assert(
    attempt.queryAt <= probe[0].receivedAt &&
      probe.at(-1).receivedAt <= attempt.observedAt,
  );
  for (let i = 1; i < probe.length; i++) {
    assert(probe[i].workerAt >= probe[i - 1].workerAt);
    assert(probe[i].receivedAt >= probe[i - 1].receivedAt);
  }
  const ranges = operations.filter(
    (o) => o.status === 206 && !o.path.startsWith("_delta_log/"),
  );
  assert.equal(ranges.length, 17);
  const reads = probe.slice(0, ranges.length);
  assert(reads.every((p) => p.kind === "data-body"));
  assert.deepEqual(reads.map(key).sort(), ranges.map(key).sort());
  return probe.slice(ranges.length);
}

function checkCompute(events, lastCount, completed) {
  const samples = events.slice(0, lastCount / 8);
  assert.equal(samples.length, lastCount / 8);
  for (const [i, p] of samples.entries()) {
    assert.equal(p.kind, "cpu");
    assert.equal(p.count, 8 * (i + 1));
    assert.equal(p.ranges, 17);
  }
  const tail = events.slice(samples.length);
  assert.deepEqual(
    tail.map((p) => p.kind),
    completed ? ["return", "worker-result", "next-task"] : [],
  );
  if (completed) {
    assert.equal(tail[0].count, 293);
    assert.equal(tail[1].bytes, 712);
    assert(tail[0].workerAt > samples.at(-1).workerAt);
  }
  return samples.find((p) => p.count === 24);
}

export function checkCpu(r, kind, recoveryIpc) {
  assert.equal(r.kind, kind);
  const negative = kind === "negative";
  if (negative) assert.equal(r.browser, "chromium");
  assert.equal(r.mode, negative ? "without-worker-termination" : "normal");
  assert.equal(r.probeSha256, sha(cpuProbeModule(r.identity.workerPath)));
  assert.equal(r.probes, 3);
  const { control, cancel, recovery } = r.attempts;
  assert.equal(control.payloadSql, cancel.payloadSql);
  assert.match(
    control.payloadSql,
    /length\(uuid\(\)\).*range\(0, 1200000\).*id = 65536/s,
  );
  assert.deepEqual(r.workload.expected, [["1200000", "3551154600000"]]);
  assert.equal(
    sha(Buffer.from(r.arrow.control, "base64")),
    "db5ea17d2881475bf44735c211f2cbdbd1f34e28814469ecb5bd4c71fdb8cd42",
  );
  assert.match(
    recovery.payloadSql,
    /SELECT value FROM orders WHERE id = 65536/,
  );
  assert.equal(r.arrow.recovery, recoveryIpc);
  const events = {};
  for (const phase of ["control", "cancel", "recovery"]) {
    const a = r.attempts[phase];
    const ev = r.evidence[phase];
    assert.deepEqual(ev.requestIds, [a.requestId]);
    assert.deepEqual(
      a.terminal.map((t) => t.state),
      [phase === "cancel" ? "cancelled" : "completed"],
    );
    assert.deepEqual(a.workerErrors, []);
    assert.deepEqual(a.invariantViolations, []);
    assert.equal(a.workers, 1);
    assert.equal(a.terminations.length, 1);
    events[phase] = checkProbe(a, ev.operations);
    if (phase === "cancel") continue;
    // The same page listener must actually deliver the completed control and recovery.
    const bytes = Buffer.from(r.arrow[phase], "base64");
    assert.equal(a.ipc.length, 1);
    const [ipc] = a.ipc;
    assert.equal(ipc.length, bytes.length);
    assert.equal(ipc.sha256, sha(bytes));
    assert.equal(a.arrowOracle.sha256, ipc.sha256);
    assert.equal(a.arrowOracle.rows, 1);
    assert.equal(a.snapshot, 7);
    assert(a.queryAt <= ipc.at && ipc.at <= a.terminal[0].at);
  }
  assert(control.terminal[0].at < cancel.queryAt);
  const matched = checkCompute(events.control, 288, true);
  const chromium = r.browser === "chromium";
  const witness = checkCompute(
    events.cancel,
    { chromium: 288, firefox: 40, webkit: 120 }[r.browser],
    chromium,
  );
  assert.deepEqual(witness.frames, matched.frames);
  assert(
    witness.frames.length > 2 &&
      witness.frames.every((f) => /^wasm-function\[\d+\]$/.test(f)),
  );
  assert.equal(cancel.trustedClick, true);
  assert(
    Number.isSafeInteger(cancel.probesAtClick) &&
      cancel.probesAtClick <= cancel.probe.length,
  );
  assert(cancel.probesAtClick > 0);
  const before = cancel.probe.slice(0, cancel.probesAtClick);
  const after = cancel.probe.slice(cancel.probesAtClick);
  assert(
    before.includes(witness) &&
      before.at(-1).kind === "cpu" &&
      before.at(-1).count > 24,
  );
  assert(before.at(-1).receivedAt <= cancel.cancelAt);
  const terminal = cancel.terminal[0].at;
  const controlWindow =
    events.control.find((p) => p.kind === "return").workerAt - matched.workerAt;
  assert(cancel.cancelAt - witness.receivedAt < controlWindow);
  assert(
    cancel.terminations[0] >= cancel.cancelAt &&
      terminal >= cancel.terminations[0],
  );
  assert(terminal - cancel.cancelAt < 1000);
  assert.equal(cancel.rowsAfterClick, 0);
  assert(cancel.observedAt - cancel.cancelAt >= 1999);
  assert(
    terminal < recovery.queryAt && recovery.terminal[0].at <= cancel.observedAt,
  );
  if (chromium) {
    assert.equal(before.at(-1).count, negative ? 96 : 80);
    assert.equal(after[0]?.kind, "cpu");
    assert(after[0].receivedAt > terminal);
  } else assert.equal(after.length, 0);
  if (negative) {
    assert.deepEqual(cancel.workerClosed, []);
    assert.equal(cancel.ipc.length, 1);
    const [late] = cancel.ipc;
    assert(late.at > terminal && late.at <= cancel.observedAt);
    assert.equal(late.length, control.ipc[0].length);
    assert.equal(late.sha256, control.ipc[0].sha256);
  } else {
    assert.deepEqual(cancel.ipc, []);
    assert.equal(cancel.workerClosed.length, 1);
    const elapsed = cancel.workerClosed[0] - r.clickCommandAt;
    assert(elapsed >= 0 && elapsed < 2000);
  }
  return {
    dataBodies: witness.ranges,
    lastRngCountReceivedByClick: before.at(-1).count,
    terminalMs: terminal - cancel.cancelAt,
    internalResultReceivedAfterClickMs: chromium
      ? after.find((p) => p.kind === "worker-result").receivedAt -
        cancel.cancelAt
      : null,
    driverCommandToCloseNoticeMs: negative
      ? null
      : cancel.workerClosed[0] - r.clickCommandAt,
    lateIpc: cancel.ipc.length,
    recoveryRows: recovery.arrowOracle.rows,
  };
}
