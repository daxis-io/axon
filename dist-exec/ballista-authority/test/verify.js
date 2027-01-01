import assert from "node:assert/strict";
import { cp, mkdir, mkdtemp, readFile, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { run } from "node:test";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("../", import.meta.url));
const debitTest = "debits charge the actual units against each kind's exact limit";
const operations = ["submit", "bind", "debit", "publish", "stop", "open", "confirmStopped", "alarm"];
const expected = [
  "empty authority is closed and protocol is private",
  "twenty identical submissions reserve once",
  "one key with concurrent conflicting digests chooses one winner",
  "single slot admits one of twenty different submissions",
  "allowance boundaries and generation fence",
  "only the attempt token, first boot and actual owner can act",
  debitTest,
  "submit refuses a supplied ceiling and always reserves the fixed amount",
  "STOP replays refuse superseded IDs and conflicting operator details",
  "a production-synced reply survives immediate SIGKILL",
  "overview recovers the open generation and an unconfirmed job without tokens",
  "STOP blocks new submissions and beats a held publish",
  "first publication wins, survives STOP and rejects a conflicting reference",
  "publication before the deadline survives expiry",
  "deadline at and above cutoff wins without an alarm",
  "lost launches expire and confirmations restore service repeatedly",
  "two unconfirmed jobs block successors after their slots reopen",
  "missing, repeated and late alarms and clock jumps preserve terminal states",
  "hard restart across deadline and lifetime needs no alarm",
  "fail uses the fixed reason and cannot change a finished job",
  ...operations.flatMap((op) => ["before", "after"].map((phase) => `SIGKILL ${phase} ${op} commit with lost reply`)),
  ...["before", "after"].map((phase) => `abort ${phase} submit commit drops the paused reply`),
  ...[...operations, "fail", "cancel", "status"].map((op) => `transaction rollback preserves every row and alarm for ${op}`),
  "a real alarm due during hard downtime fires after restart",
  ...["before", "after"].map((phase) => `SIGKILL ${phase} scheduled alarm commit`),
];

const guards = [
  ["token", 'if (job.token !== args.token) return refuse("stale_attempt");', "", "only the attempt token, first boot and actual owner can act"],
  ["STOP", 'if (service.stopped) return refuse("stopped");', "", "STOP blocks new submissions and beats a held publish"],
  ["deadline", "else if (now >= job.deadline)", "else if (false)", "deadline at and above cutoff wins without an alarm"],
  ["allowance", 'if (ceiling > service.allowance - service.reserved) return refuse("allowance_exhausted");', "", "allowance boundaries and generation fence"],
  ["single-slot", 'if (this.#holdsSlot(this.#latest(), now)) return refuse("busy");', "", "single slot admits one of twenty different submissions"],
  ["debit amount", "counts[args.kind] = used + args.units;", "counts[args.kind] = used + 1;", debitTest],
  ["debit units", "kind, units: positive", "kind, units: Number.isSafeInteger", debitTest],
  ["debit kind", "JSON.parse(job.limits)[args.kind]", "JSON.parse(job.limits).scan", debitTest],
  ["result-conflict", 'if (job.result !== args.result) return refuse("result_conflict");', "", "first publication wins, survives STOP and rejects a conflicting reference"],
];

async function results(folder, name) {
  const found = new Map();
  const stream = run({
    files: [join(folder, "test", "authority.test.js")],
    timeout: 240_000,
    testNamePatterns: name ? [new RegExp(`^${name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}$`)] : undefined,
  });
  for await (const { type, data } of stream) {
    if ((type !== "test:pass" && type !== "test:fail") || data.name === data.file) continue;
    assert.equal(found.has(data.name), false, `duplicate test result: ${data.name}`);
    found.set(data.name, { type, data });
  }
  return found;
}

const baseline = await results(root);
assert.deepEqual([...baseline.keys()].sort(), [...expected].sort(), "test manifest differs");
for (const [name, { type, data }] of baseline) {
  assert.equal(type, "test:pass", `${name}: ${data.details.error?.stack}`);
  assert.ok(!data.skip && !data.todo, `test did not run: ${name}`);
}
console.log(`${baseline.size} named tests passed`);

const scratch = process.env.AUTHORITY_SCRATCH || tmpdir();
await mkdir(scratch, { recursive: true });
const folder = await mkdtemp(join(scratch, "guards-"));
try {
  await cp(join(root, "test"), join(folder, "test"), { recursive: true });
  await cp(join(root, "package.json"), join(folder, "package.json"));
  await symlink(join(root, "node_modules"), join(folder, "node_modules"), "dir");
  await mkdir(join(folder, "src"));
  const source = await readFile(join(root, "src", "authority.js"), "utf8");
  for (const [guard, original, replacement, name] of guards) {
    assert.equal(source.split(original).length, 2, `guard must match once: ${guard}`);
    await writeFile(join(folder, "src", "authority.js"), source.replace(original, replacement));
    const found = await results(folder, name);
    assert.deepEqual([...found.keys()], [name]);
    const { type, data } = found.get(name);
    const failure = data.details.error?.cause;
    assert.equal(type, "test:fail", `removing ${guard} did not fail ${name}`);
    assert.ok(!data.skip && !data.todo);
    assert.ok(failure?.code === "ERR_ASSERTION"
      || (guard === "allowance" && failure?.message.includes("CHECK constraint failed")),
    `unexpected failure for ${guard}: ${data.details.error?.stack}`);
    console.log(`Removed ${guard}: ${name} failed`);
  }
} finally {
  await rm(folder, { force: true, recursive: true });
}
