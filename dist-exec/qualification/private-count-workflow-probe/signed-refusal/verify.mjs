import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";
import { execution, owner, scope } from "./fixture.mjs";

assert.equal(process.argv.length, 4, "expected evidence and new receipt paths");
const [input, receipt] = process.argv.slice(2);
const evidence = await readFile(input);
const { observations, outbound } = JSON.parse(evidence);
const key = `${scope}_ops/count-admission-v1/${owner}/${execution}`;
const forwarded = { boundary: "dispatch", binding: "CONTROL", operation: "get", key, result: "forwarded" };
const missing = { binding: "CONTROL", operation: "get", key, result: "missing" };

function verify(actual) {
  assert.deepEqual(actual, {
    unsigned: {
      output: { status: 401, error: "unauthorized" },
      dispatch_traces: [[]], callee_events: [],
    },
    signed: {
      output: { status: 403, error: "count_admission_missing" },
      dispatch_traces: [[forwarded]], callee_events: [missing],
    },
  });
}

assert.equal(outbound, 0);
verify(observations);
const rejected = [];
for (const [name, select] of [
  ["dispatch", result => result.signed.dispatch_traces[0]],
  ["callee", result => result.signed.callee_events],
]) {
  for (const [fault, mutate] of [
    ["missing", events => events.pop()],
    ["extra", events => events.push({ binding: "TABLES", operation: "get", result: "blocked" })],
    ["wrong-key", events => { events[0].key += "-wrong"; }],
  ]) {
    const changed = structuredClone(observations);
    mutate(select(changed));
    assert.throws(() => verify(changed), { code: "ERR_ASSERTION" });
    rejected.push(`${name}:${fault}`);
  }
}
const retried = structuredClone(observations);
retried.signed.dispatch_traces.push(...observations.signed.dispatch_traces);
assert.throws(() => verify(retried), { code: "ERR_ASSERTION" });
rejected.push("duplicate-dispatch");

await writeFile(receipt, JSON.stringify({
  evidence_sha256: createHash("sha256").update(evidence).digest("hex"),
  unsigned: { status: 401, error: "unauthorized", dispatches: 1, control_gets: 0 },
  signed: { status: 403, error: "count_admission_missing", dispatches: 1, control_gets: 1, key },
  scan_calls: 0, table_attempts: 0, dispatch_retries: 0, outbound_attempts: 0,
  rejected, provider: "pending",
}, null, 2) + "\n", { flag: "wx", mode: 0o600 });
console.log(`Verified two named COUNT refusals and rejected ${rejected.length} evidence mutations`);
