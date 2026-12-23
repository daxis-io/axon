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
  ...[...operations, "fail", "cancel", "status", "recordPart", "manifest"].map((op) => `transaction rollback preserves every row and alarm for ${op}`),
  "a real alarm due during hard downtime fires after restart",
  ...["before", "after"].map((phase) => `SIGKILL ${phase} scheduled alarm commit`),
];

const resultTests = [
  "result reader requires publication and owner and checks the complete part",
  "publication rejects missing and extra parts and incorrect totals",
  "one thousand parts consume exactly one thousand upload debits",
  "invalid bytes, checksum and attempt never reach R2",
  "a write follows its own upload debit and exhaustion prevents another send",
  "create-only writes preserve identical and competing parts",
  "ambiguous writes record only bytes verified by read-back",
  "a write with no reply times out and performs one read-back",
  "unknown schema refuses authority requests, stores and reads",
  ...["beforeWrite", "inFlight before retry", "inFlight after retry", "afterWrite", "afterRecord"]
    .map((phase) => `result put survives SIGKILL at ${phase}`),
  ...["before", "after"].map((phase) => `result publish survives SIGKILL ${phase} commit with a lost reply`),
  ...["STOP", "cancel", "deadline"].flatMap((cause) => ["before debit", "in-flight write", "before recordPart", "before publish"]
    .map((phase) => `${cause} fences results ${phase}`)),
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
  ["result-conflict", 'if (result.count !== args.count || result.totalBytes !== args.totalBytes) return refuse("result_conflict");', "", "first publication wins, survives STOP and rejects a conflicting reference"],
  ["create-only", 'onlyIf: new Headers({ "If-None-Match": "*" }), ', "", resultTests[5], "results.js"],
  ["read-back comparison", 'if (!await verifiedBytes(existing, bytes.byteLength, sha256)) return refuse("part_conflict");',
    "", resultTests[6], "results.js"],
  ["debit before write", 'const debit = await ask(this.env, "debit", { ...attempt, kind: "upload", units: 1 });\n      if (!debit.ok) return debit;',
    "", resultTests[4], "results.js"],
  ["gap check", " || first !== 0 || last !== count - 1", "", resultTests[1]],
  ["total check", 'if (total !== args.totalBytes) return refuse("incomplete_result");', "", resultTests[1]],
  ["publication on read", 'if (job.state !== "Published") return refuse("not_published");', "", resultTests[0]],
  ["owner on read", " || job.tenant !== args.tenant || job.principal !== args.principal", "", resultTests[0]],
  ["checksum on read", "await verifiedBytes(object, part.size, part.sha256)",
    "object.size === part.size ? await object.arrayBuffer() : null", resultTests[0], "results.js"],
];

async function results(folder, name) {
  const found = new Map();
  const stream = run({
    files: (name ? [resultTests.includes(name) ? "results.test.js" : "authority.test.js"]
      : ["authority.test.js", "results.test.js"]).map((file) => join(folder, "test", file)),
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
assert.deepEqual([...baseline.keys()].sort(), [...expected, ...resultTests].sort(), "test manifest differs");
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
  await cp(join(root, "src"), join(folder, "src"), { recursive: true });
  for (const [guard, original, replacement, name, file = "authority.js"] of guards) {
    const path = join(folder, "src", file);
    const source = await readFile(path, "utf8");
    assert.equal(source.split(original).length, 2, `guard must match once: ${guard}`);
    await writeFile(path, source.replace(original, replacement));
    const found = await results(folder, name);
    await writeFile(path, source);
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
