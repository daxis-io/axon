import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";

assert.equal(process.argv.length, 4, "expected evidence and new receipt paths");
const [input, receipt] = process.argv.slice(2);
const evidence = await readFile(input);
const { source, tool_pins, platform, modules_sha256, stand_ins_sha256, owner, execution, scope, cases } =
  JSON.parse(evidence);
assert.deepEqual(Object.keys(cases).sort(),
  ["dispatch_default", "missing_reservation", "tripwire_control", "unauthenticated"]);
const admissionKey = `${scope}_ops/count-admission-v1/${owner}/${execution}`;
assert.deepEqual(cases.unauthenticated, { status: 401, body: { error: "unauthorized" }, events: [] });
assert.deepEqual(cases.missing_reservation, {
  status: 403, body: { error: "count_admission_missing" },
  events: [{ binding: "CONTROL", operation: "get", key: admissionKey, result: "missing" }],
});
assert.deepEqual(cases.dispatch_default, { status: 404, body: { error: "not_found" }, events: [] });
assert.deepEqual(cases.tripwire_control.outcomes, Array(4).fill("rejected"));
assert.deepEqual(cases.tripwire_control.events.map(({ binding, operation, result }) =>
  `${binding}.${operation}:${result}`).sort(),
  ["CONTROL.get:blocked", "CONTROL.put:blocked", "COUNT_LEAF.runCount:blocked", "TABLES.get:blocked"].sort());

await writeFile(receipt, JSON.stringify({
  source, platform, tool_pins, modules_sha256, stand_ins_sha256,
  evidence_sha256: createHash("sha256").update(evidence).digest("hex"),
  scope: "local workerd named CountDispatch with an empty scoped CONTROL service",
  cases: {
    unauthenticated: { status: 401, error: "unauthorized", control_gets: 0 },
    missing_reservation: { status: 403, error: "count_admission_missing", control_gets: 1 },
    dispatch_default: { status: 404, error: "not_found", control_gets: 0 },
  },
  count_leaf_calls_in_refusal_cases: 0,
  tables_reads_in_refusal_cases: 0,
  forbidden_operation_controls_rejected: 4,
  provider: "pending",
}, null, 2) + "\n", { flag: "wx", mode: 0o600 });
console.log("Verified COUNT refusal and four tripwire controls");
