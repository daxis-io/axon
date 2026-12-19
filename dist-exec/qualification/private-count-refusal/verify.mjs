import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";

assert.equal(process.argv.length, 4, "expected evidence and new receipt paths");
const [input, receipt] = process.argv.slice(2);
const evidence = await readFile(input);
const {
  source, tool_pins, platform, modules_sha256, stand_ins_sha256, observer_sha256, owner, execution, scope, cases,
} = JSON.parse(evidence);
assert.deepEqual(Object.keys(cases).sort(),
  ["dispatch_default", "missing_reservation", "tripwire_control", "unauthenticated"]);
const admissionKey = `${scope}_ops/count-admission-v1/${owner}/${execution}`;
assert.deepEqual(cases.unauthenticated, {
  status: 401, body: { error: "unauthorized" }, dispatch_traces: [[]], callee_events: [],
});
assert.deepEqual(cases.missing_reservation, {
  status: 403, body: { error: "count_admission_missing" },
  dispatch_traces: [[{ boundary: "dispatch", binding: "CONTROL", operation: "get", result: "forwarded", key: admissionKey }]],
  callee_events: [{ binding: "CONTROL", operation: "get", key: admissionKey, result: "missing" }],
});
const { dispatch_default, tripwire_control, ...namedRefusals } = cases;
assert.deepEqual(dispatch_default, { status: 404, body: { error: "not_found" }, callee_events: [] });
assert.deepEqual(tripwire_control.outcomes, Array(6).fill("rejected"));
assert.deepEqual(tripwire_control.dispatch_traces,
  [[{ boundary: "dispatch", binding: "TABLES", operation: "unlistedProbe", result: "blocked" }]]);
assert.deepEqual(tripwire_control.callee_events.map(({ binding, operation, result }) =>
  `${binding}.${operation}:${result}`).sort(),
  ["CONTROL.get:blocked", "CONTROL.put:blocked", "COUNT_LEAF.runCount:blocked", "TABLES.get:blocked"].sort());

const attempts = Object.values(namedRefusals).flatMap(result => result.dispatch_traces.flat());
await writeFile(receipt, JSON.stringify({
  source, platform, tool_pins, modules_sha256, stand_ins_sha256, observer_sha256,
  evidence_sha256: createHash("sha256").update(evidence).digest("hex"),
  scope: "local workerd binding member accesses in the two wrapped named dispatch requests",
  cases: Object.fromEntries(Object.entries(namedRefusals).map(([name, result]) => [name, {
    status: result.status, error: result.body.error,
    control_gets: result.callee_events.filter(event => event.binding === "CONTROL" && event.operation === "get").length,
  }])),
  dispatch_default_routing_check: {
    status: dispatch_default.status, error: dispatch_default.body.error, callee_events: dispatch_default.callee_events,
  },
  count_leaf_attempts_in_named_refusals: attempts.filter(event => event.binding === "COUNT_LEAF").length,
  tables_attempts_in_named_refusals: attempts.filter(event => event.binding === "TABLES").length,
  forbidden_operation_controls_rejected: tripwire_control.outcomes.filter(outcome => outcome === "rejected").length,
  provider: "pending",
}, null, 2) + "\n", { flag: "wx", mode: 0o600 });
console.log("Verified COUNT refusal, dispatch traces and six tripwire controls");
