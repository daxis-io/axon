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
  "128 parts leave 32 upload debits for retries",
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

const gateTests = [
  "gate and scan examples agree on the metadata bucket and prefix",
  "bind returns job limits and roots and refreshes only the authority time on retry",
  "invalid table config prevents binding and spending",
  "object reads stay under listed table roots",
  "lists require the exact log folder of a listed table",
  "R2 root paths decode once into metadata keys",
  "scan bytes, status and type survive without forwarding guest credentials",
  "scan loss spends the unit and upstream busy stays marked as debited",
  "guest disconnect cancels the upstream scan stream",
  "metadata scopes and ranges are checked before one charged R2 operation",
  "Parquet footer ranges stay inside the exact table root",
  "timed STOP checks serve 256 reads within the 16-call budget",
  "metadata lists one page of at most one thousand names",
  "unknown routes and invalid guest inputs send nothing",
  ...["scan", "metadata", "upload"].map((kind) => `guest ${kind} cap permits the last send and refuses the next`),
  "STOP status covers idle, unbound, active, stopped and expired without caching",
  ...["STOP", "cancel", "deadline"].flatMap((cause) => ["before debit", "during scan"]
    .map((phase) => `${cause} fences guest ${phase}`)),
  ...["fail", "publish"].map((cause) => `${cause} fences guest during scan`),
  ...["after debit", "during send", "before reply"].map((phase) => `scan SIGKILL ${phase} holds its debit and retry spends another`),
  "STOP fences upload read-back after a lost write reply",
  "third simultaneous upload is busy before debit or write",
  "upload slots stay occupied during both read-backs",
  "two hung PUTs release their leases and a later upload succeeds",
  "third simultaneous result read is busy before accessing R2",
  "private role entrypoints reject every other role operation",
  "recordPart refuses conflicting metadata directly",
];
const runnerTests = [
  "runner saves and syncs one private start and reattaches after hard restart",
  "a surviving container retries failed routing and inactivity setup after restart",
  "the launcher cannot confirm a running container or open a second slot",
  "initial routing failure prevents container start",
  "a stale authority reply cannot start an already confirmed runner",
  ...["before starting", "after starting", "after start"].map((phase) => `runner SIGKILL ${phase} preserves at most one start`),
  ...["STOP", "cancel", "deadline"].flatMap((cause) => ["before start", "during start", "while running"]
    .map((phase) => `${cause} reaches the runner ${phase}`)),
  ...["fail", "hang", "lie"].map((mode) => `runner retries a destroy that can ${mode} without confirming a running container`),
  "hard stop destroys at deadline plus 60 seconds even without an authority reply",
  ...["before sealing", "after sealing", "before confirmation save", "after confirmation save"]
    .map((phase) => `runner SIGKILL ${phase} resumes cleanup idempotently`),
  "reconciler seals a lost submission before confirmation and leaves a running one alone",
  "idle reconciliation fences delayed admissions and rearms for a new submission",
  "a stale empty overview cannot disarm a newer admission",
  "lost status and confirmation replies leave a retryable sealed runner",
  "runner exit triggers cleanup without trusting the exit code",
  "lost container monitoring seals and restarts before destroying",
  "overdue cleanup backs off and stays visible until confirmed",
  "two unconfirmed containers block admission and a published result stays readable",
];
const priceTest = "priced job envelope fits the fixed reservation";
const suites = new Map([
  ["authority.test.js", expected], ["results.test.js", resultTests], ["gate.test.js", gateTests], ["price.test.js", [priceTest]], ["runner.test.js", runnerTests],
]);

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
  ["read-back comparison", 'if (!await verifiedBytes(existing, bytes.byteLength, sha256, lease)) return refuse("part_conflict");',
    "", resultTests[6], "results.js"],
  ["debit before write", 'const debit = await ask(env, "debit", { ...attempt, kind: "upload", units: 1 });\n    if (!debit.ok) return debit;',
    "", resultTests[4], "results.js"],
  ["gap check", " || first !== 0 || last !== count - 1", "", resultTests[1]],
  ["total check", 'if (total !== args.totalBytes) return refuse("incomplete_result");', "", resultTests[1]],
  ["publication on read", 'if (job.state !== "Published") return refuse("not_published");', "", resultTests[0]],
  ["owner on read", " || job.tenant !== args.tenant || job.principal !== args.principal", "", resultTests[0]],
  ["checksum on read", "await verifiedBytes(object, part.size, part.sha256, lease)",
    "object.size === part.size ? new Uint8Array(await object.arrayBuffer()) : null", resultTests[0], "results.js"],
  ["scan debit", 'const debit = await ask(env, "debit", { ...attempt, kind: "scan", units: 1 });\n  if (!debit.ok) return error(debit.error, 409);',
    "", "scan bytes, status and type survive without forwarding guest credentials", "gate.js"],
  ["metadata debit", 'const debit = await ask(env, "debit", { ...attempt, kind: "metadata", units: 1 });\n  if (!debit.ok) return error(debit.error, 409);',
    "", "metadata scopes and ranges are checked before one charged R2 operation", "gate.js"],
  ["metadata prefix", ": !permitted(key))", ": false)",
    "metadata scopes and ranges are checked before one charged R2 operation", "gate.js"],
  ["object root", "name.startsWith(path) && ", "",
    "object reads stay under listed table roots", "gate.js"],
  ["exact log list", "!folders.includes(key) || ", "",
    "lists require the exact log folder of a listed table", "gate.js"],
  ["bind job limits", "limits: JSON.parse(job.limits)", "limits: LIMITS.debits",
    "bind returns job limits and roots and refreshes only the authority time on retry"],
  ["STOP for ended jobs", 'Boolean(!service.stopped && job && job.state === "Active" && job.boot !== null)',
    'Boolean(!service.stopped && job && job.boot !== null)',
    "cancel fences guest during scan"],
  ["simultaneous upload limit", 'if (slots.size >= 2) return refuse("busy");', "",
    "third simultaneous upload is busy before debit or write", "results.js"],
  ["price row", '    ["R2 reads", scan * gets + upload, 0.36 / 1e6, R2, CHECKED],', "", priceTest, "../test/price.test.js"],
  ["STOP call cap", "if (scan.checks >= maxChecks) return 503;", "",
    "timed STOP checks serve 256 reads within the 16-call budget", "../test/worker.js"],
  ["lease expiry", "if (lease.expires <= now) {", "if (false) {",
    "two hung PUTs release their leases and a later upload succeeds", "results.js"],
  ["footer range cap", "(!range || range.length > SCAN_BYTES)", "false",
    "Parquet footer ranges stay inside the exact table root", "gate.js"],
  ["list attributes", ".map(({ key, size, uploaded }) => ({ key, size, uploaded: uploaded.toISOString() }))",
    ".map(({ key }) => ({ key }))", "metadata lists one page of at most one thousand names", "gate.js"],
  ["pinned gate CPU", '"cpu_ms": 1000', '"cpu_ms": 30000', priceTest, "../config/wrangler.gate.example.json"],
  ["durable starting mark", 'storage.sql.exec("INSERT INTO launch VALUES (?, ?, \'starting\', 1)", job, before.deadline);',
    "", "runner saves and syncs one private start and reattaches after hard restart", "runner.js"],
  ["authority re-check", 'const current = await bounded(() => ask(this.env, "runnerStatus", { job, token }));',
    "const current = before;", "STOP reaches the runner before start", "runner.js"],
  ["never-start mark", "storage.sql.exec(`INSERT INTO launch VALUES (?, ?, 'sealed', 0)\n        ON CONFLICT(job) DO UPDATE SET phase = 'sealed'`, job, deadline);",
    "", "reconciler seals a lost submission before confirmation and leaves a running one alone", "runner.js"],
  ["running check", 'if (this.#box.running !== false) return refuse("unavailable");',
    "", "runner retries a destroy that can lie without confirming a running container", "runner.js"],
  ["hard stop", "Boolean(row && this.#clock() >= hard)", "false",
    "hard stop destroys at deadline plus 60 seconds even without an authority reply", "runner.js"],
  ["sealed-start re-check", ' || this.#row()?.phase !== "starting"', "",
    "a stale authority reply cannot start an already confirmed runner", "runner.js"],
];

async function results(folder, name) {
  const found = new Map();
  const stream = run({
    files: [...suites].filter(([, names]) => !name || names.includes(name))
      .map(([file]) => join(folder, "test", file)),
    timeout: 240_000,
    testNamePatterns: name ? [new RegExp(`^${name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}$`)] : undefined,
  });
  for await (const { type, data } of stream) {
    if (!name && type === "test:diagnostic" && data.message.startsWith("required:")) console.log(data.message);
    if ((type !== "test:pass" && type !== "test:fail") || data.name === data.file) continue;
    assert.equal(found.has(data.name), false, `duplicate test result: ${data.name}`);
    found.set(data.name, { type, data });
  }
  return found;
}

const baseline = await results(root);
assert.deepEqual([...baseline.keys()].sort(), [...suites.values()].flat().sort(), "test manifest differs");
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
  await cp(join(root, "config"), join(folder, "config"), { recursive: true });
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
