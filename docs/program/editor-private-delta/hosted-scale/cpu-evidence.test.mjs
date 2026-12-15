import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { gunzipSync } from "node:zlib";
import { checkCpu } from "./cpu-evidence.mjs";

const matrix = JSON.parse(
  gunzipSync(readFileSync(new URL("chromium.json.gz", import.meta.url))),
);
const verify = (r, kind) => checkCpu(r, kind, matrix.selective.arrow.recovery);

test("the page listener sees the positive outputs and only the negative control's late IPC", () => {
  assert.equal(verify(matrix.cpu, "cpu").lateIpc, 0);
  assert.equal(verify(matrix.negative, "negative").lateIpc, 1);
});

for (const [description, mutate] of [
  ["a missing data-body witness", ({ cancel }) => cancel.probe.shift()],
  [
    "a mismatched WASM stack",
    ({ cancel }) => {
      cancel.probe.find((p) => p.count === 24).frames[0] = "wasm-function[1]";
    },
  ],
  [
    "a click before compute",
    ({ cancel }) => {
      cancel.probesAtClick = 17;
    },
  ],
  [
    "an early return marker",
    ({ cancel }) => {
      cancel.probe.splice(21, 0, cancel.probe.splice(-3, 1)[0]);
    },
  ],
  [
    "a missing internal result marker",
    ({ cancel }) => cancel.probe.splice(-2, 1),
  ],
  [
    "a close before the driver command",
    ({ cancel }) => {
      cancel.workerClosed[0] = 1;
    },
  ],
  [
    "a missing control delivery",
    ({ control }) => {
      control.ipc = [];
    },
  ],
  [
    "cancelled grid output",
    ({ cancel }) => {
      cancel.rowsAfterClick = 1;
    },
  ],
  [
    "late page delivery in a normal run",
    ({ cancel }) => {
      cancel.ipc = matrix.negative.attempts.cancel.ipc;
    },
  ],
  [
    "recovery before the cancelled terminal",
    ({ recovery }) => {
      recovery.queryAt = 1;
    },
  ],
  [
    "missing recovery IPC",
    ({ recovery }) => {
      recovery.ipc = [];
    },
  ],
  [
    "a zero-row recovery",
    ({ recovery }) => {
      recovery.arrowOracle.rows = 0;
    },
  ],
]) {
  test("rejects " + description, () => {
    const r = structuredClone(matrix.cpu);
    mutate(r.attempts);
    assert.throws(() => verify(r, "cpu"), assert.AssertionError);
  });
}

test("the negative control must deliver the same IPC after the terminal", () => {
  const r = structuredClone(matrix.negative);
  const { cancel } = r.attempts;
  const [late] = cancel.ipc;
  cancel.ipc = [{ ...late, sha256: r.attempts.recovery.ipc[0].sha256 }];
  assert.throws(() => verify(r, "negative"), assert.AssertionError);
  cancel.ipc = [{ ...late, at: cancel.terminal[0].at }];
  assert.throws(() => verify(r, "negative"), assert.AssertionError);
  cancel.ipc = [];
  assert.throws(() => verify(r, "negative"), assert.AssertionError);
});
