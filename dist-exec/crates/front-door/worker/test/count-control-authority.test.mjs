// COUNT CONTROL authority (create-only slice) under the pinned Wrangler, Miniflare and workerd, with a
// SQLite Durable Object and local R2. Every Worker below is built from the checked-in
// wrangler.count-control.toml; tests replace only its placeholder vars. Local evidence: it says nothing
// about real account credentials, tokens or who can deploy.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtemp, readdir, readFile, rm } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";

const require = createRequire(process.env.AXON_COUNT_RUNTIME_PACKAGE ??
  new URL("../../../scan-leaf-worker/package.json", import.meta.url));
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");
const { unstable_getMiniflareWorkerOptions, unstable_readConfig, experimental_readRawConfig } = require("wrangler");

const worker = fileURLToPath(new URL("..", import.meta.url));
const distExec = fileURLToPath(new URL("../../../../", import.meta.url));
const CONFIG = join(worker, "wrangler.count-control.toml");
const HARNESS = "qualification/count-control-authority/harness.mjs";
const SOURCES = ["src/count-control-entry.js", "src/count-control-authority.js", "src/count-lifecycle.js", "src/lib.js"];
const AUTH = "src/count-control-authority.js";
const AUTHORITY = "axon-count-control-authority";

const hex = (value) => createHash("sha256").update(value).digest("hex");
const SCOPE = "r2://axon-count-exchange/bench/pilot/";
const EXEC = hex("execution");
const OWNER = "owner-0123456789abcdef";
const SLOT = `bench/pilot/_ops/owners/${EXEC}`;
const MARKER = `bench/pilot/_ops/running/${EXEC}~${OWNER}`;
const STOP = "bench/pilot/_ops/stop.json";
const VARS = {
  COUNT_CONTROL_ENABLED: "1", COUNT_CONTROL_ADMISSION: "1", COUNT_CONTROL_SCOPE: SCOPE,
  COUNT_CONTROL_EXECUTION_ID: EXEC, COUNT_CONTROL_OWNER: OWNER,
};
const ADMIT = { scope: SCOPE, execution_id: EXEC, owner: OWNER, epoch: 1, generation: 1, slot_key: SLOT, marker_key: MARKER };
const INSTALL = { scope: SCOPE, epoch: 1, request_id: hex("stop-1"), stopped_by: "operator", reason: "pilot stop" };

async function boot(dir, { vars = VARS, harness = false, mutate = [] } = {}) {
  const config = unstable_readConfig({ config: CONFIG });
  if (vars) config.vars = { ...config.vars, ...vars };
  const { workerOptions } = unstable_getMiniflareWorkerOptions(config);
  const files = harness ? [HARNESS, ...SOURCES] : SOURCES;
  const modules = await Promise.all(files.map(async (rel) => {
    let contents = await readFile(join(worker, rel), "utf8");
    for (const [from, to] of mutate.filter((m) => m.file === rel).map((m) => m.edit)) {
      assert.equal(contents.split(from).length, 2, `mutation target must occur once: ${from}`);
      contents = contents.replace(from, () => to);
    }
    return { type: "ESModule", path: join(worker, rel), contents };
  }));
  if (harness) workerOptions.durableObjects.NETWORK = { className: "Network", useSQLite: true };
  const service = (entrypoint) => ({ name: AUTHORITY, ...(entrypoint && { entrypoint }) });
  return new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false }, resourcePersistencePath: dir,
    workers: [{
      name: "caller", modules: [{ type: "ESModule", path: join(worker, "qualification/count-control-authority/caller.mjs") }],
      modulesRoot: worker, compatibilityDate: config.compatibility_date,
      serviceBindings: { OPERATOR: service("CountControlOperator"), COORDINATOR: service("CountControlCoordinator"),
        STOP: service("CountControlStop"), DEFAULT: service() },
    }, { ...workerOptions, name: config.name, modules, modulesRoot: worker }],
  }));
}

async function session(t, options = {}) {
  const dir = await mkdtemp(join(tmpdir(), "count-control-authority-"));
  let mf = await boot(dir, options);
  t.after(async () => {
    await mf.dispose();
    await rm(dir, { recursive: true, force: true });
  });
  const send = async (fetcher, body) => (await fetcher.fetch("http://test.invalid/", { method: "POST", body: JSON.stringify(body) })).json();
  const caller = async (body) => send(await mf.getWorker("caller"), body);
  const direct = async (body) => send(await mf.getWorker(AUTHORITY), body);
  const s = {
    caller,
    install: (extra = {}) => caller({ target: "OPERATOR", method: "installStop", args: [{ ...INSTALL, ...extra }] }),
    admit: (extra = {}) => caller({ target: "COORDINATOR", method: "admit", args: [{ ...ADMIT, ...extra }] }),
    status: () => caller({ target: "OPERATOR", method: "status" }),
    stop: (path = "/v1/status", init) => caller({ target: "STOP", method: "fetch", args: [`https://stop.internal${path}`], init }),
    direct: (method, args, name) => direct({ method, args, name }),
    config: (vars) => direct({ target: "config", args: [vars] }),
    network: (method) => direct({ target: "network", method }),
    async restart(next = options) {
      await mf.dispose();
      mf = await boot(dir, next);
    },
    async bucket() { return mf.getR2Bucket("CONTROL", AUTHORITY); },
    async object(key) {
      const object = await (await s.bucket()).get(key);
      return object && { text: await object.text(), etag: object.etag, version: object.version, attempt: object.customMetadata.attempt };
    },
    async keys() { return (await (await s.bucket()).list()).objects.map((o) => o.key).sort(); },
    // Runs start(), waits until the armed trap holds it, and returns its still-pending result.
    async pausedAt(trap, start) {
      await s.direct("testArm", [trap]);
      const result = start();
      await until(() => s.direct("testPaused"), `trap ${JSON.stringify(trap)}`);
      return result === undefined ? {} : { result };
    },
    // Create attempts dispatched to R2, in order, with the durable STOP flag read in the same turn.
    async puts() { return (await s.direct("testLog")).filter((e) => e.op === "put"); },
  };
  return s;
}

async function until(check, what) {
  for (let i = 0; i < 400; i += 1) {
    if (await check()) return;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  assert.fail(`timed out waiting for ${what}`);
}
const effect = (status, kind) => status.effects.find((e) => e.kind === kind);
const count = (puts, key) => puts.filter((p) => p.key === key).length;
const admissionPuts = (puts) => puts.filter((p) => p.key !== STOP);

// ---- Checked-in configuration ----

test("the checked-in config has no public ingress, holds placeholders only and is closed as committed", async (t) => {
  const { rawConfig } = experimental_readRawConfig({ config: CONFIG });
  assert.deepEqual(Object.keys(rawConfig).sort(), ["compatibility_date", "durable_objects", "main", "migrations", "name",
    "preview_urls", "r2_buckets", "vars", "workers_dev"]);
  assert.deepEqual([rawConfig.name, rawConfig.main, rawConfig.workers_dev, rawConfig.preview_urls],
    [AUTHORITY, "src/count-control-entry.js", false, false]);
  assert.deepEqual([rawConfig.vars.COUNT_CONTROL_ENABLED, rawConfig.vars.COUNT_CONTROL_ADMISSION], ["0", "0"]);
  for (const name of ["COUNT_CONTROL_SCOPE", "COUNT_CONTROL_EXECUTION_ID", "COUNT_CONTROL_OWNER"]) {
    assert.match(rawConfig.vars[name], /<[A-Z_]+>/, name);
  }
  assert.match(rawConfig.r2_buckets[0].bucket_name, /placeholder/);

  const s = await session(t, { vars: null });
  for (const reply of [await s.install(), await s.admit(), await s.status(),
    await s.caller({ target: "COORDINATOR", method: "status" })]) {
    assert.deepEqual([reply.ok, reply.error], [false, "count_control_disabled"]);
  }
  assert.equal((await s.stop()).status, 503);
  assert.equal((await s.caller({ target: "DEFAULT", method: "fetch", args: ["https://x.invalid/v1/status"] })).status, 404);
  assert.deepEqual(await s.keys(), []);
});

test("flags alone do not open the committed placeholders, and valid pins alone do not open the flags", async (t) => {
  const s = await session(t, { vars: { COUNT_CONTROL_ENABLED: "1", COUNT_CONTROL_ADMISSION: "1" } });
  assert.equal((await s.admit()).error, "count_control_disabled");
  assert.equal((await s.install()).error, "count_control_disabled");
  for (const COUNT_CONTROL_ENABLED of ["0", "true", ""]) {
    await s.restart({ vars: { ...VARS, COUNT_CONTROL_ENABLED } });
    assert.equal((await s.admit()).error, "count_control_disabled");
    assert.equal((await s.install()).error, "count_control_disabled");
    assert.equal((await s.stop()).status, 503);
  }
  assert.deepEqual(await s.keys(), []);
});

test("authority consumers receive only their named services; no other Worker config has the raw bucket or class", async () => {
  const configs = (await readdir(distExec, { recursive: true }))
    .filter((p) => /(^|\/)wrangler[^/]*\.(toml|jsonc?)$/.test(p) && !p.includes("node_modules") && !p.includes("target/"));
  assert.ok(configs.length >= 11, `found ${configs.length} configs`);
  const own = JSON.parse(JSON.stringify(experimental_readRawConfig({ config: CONFIG }).rawConfig)); // plain prototypes
  assert.equal(own.r2_buckets.length, 1);
  assert.deepEqual(own.durable_objects.bindings, [{ name: "COUNT_CONTROL_AUTHORITY", class_name: "CountControlAuthority" }]);
  assert.deepEqual(own.migrations, [{ tag: "v1", new_sqlite_classes: ["CountControlAuthority"] }]);
  const consumers = [
    [join(worker, "wrangler.count-egress.toml"), ["CountControlCoordinator"]],
    [join(worker, "wrangler.private-count.toml"), ["CountControlDispatch", "CountControlStop"]],
    [join(distExec, "crates/scan-leaf-worker/wrangler.private-count.toml"), ["CountControlStop"]],
  ];
  for (const [config, entrypoints] of consumers) {
    const { rawConfig } = experimental_readRawConfig({ config });
    const { vars, r2_buckets = [], services } = rawConfig.env["authority-budget"];
    assert.deepEqual(services.filter(service => service.service === own.name).map(service => service.entrypoint), entrypoints);
    assert.ok(r2_buckets.every(bucket => bucket.binding !== "CONTROL"));
    assert.equal(rawConfig.env["authority-budget"].workers_dev, false);
    assert.equal(rawConfig.env["authority-budget"].preview_urls, false);
    if (entrypoints.includes("CountControlCoordinator")) {
      assert.deepEqual([vars.COUNT_STAGING_ENABLED, vars.COUNT_AUTHORITY_ADMISSION], ["0", "0"]);
    }
  }
  for (const path of configs.map((p) => join(distExec, p)).filter((p) => p !== CONFIG)) {
    const text = await readFile(path, "utf8");
    for (const name of [own.r2_buckets[0].bucket_name, "COUNT_CONTROL_AUTHORITY",
      ...(consumers.some(([pathName]) => path === pathName) ? [] : [own.name, "CountControl"])]) {
      assert.ok(!text.includes(name), `${path} names ${name}`);
    }
  }
  for (const name of (await readdir(join(worker, "src"))).filter((n) => !n.startsWith("count-control-"))) {
    assert.doesNotMatch(await readFile(join(worker, "src", name), "utf8"), /count-control-|CountControl/, name);
  }
});

// ---- Real private topology: production modules only, no harness ----

test("private bindings: one legitimate admission creates the exact slot and marker, once", async (t) => {
  const s = await session(t);
  assert.deepEqual(await s.caller({ target: "bindings" }), ["COORDINATOR", "DEFAULT", "OPERATOR", "STOP"]);
  assert.deepEqual(await s.admit(), { ok: true, admitted: true, disposition: "admitted", epoch: 1, generation: 1 });

  assert.deepEqual(await s.keys(), [SLOT, MARKER]);
  const [slot, marker] = [await s.object(SLOT), await s.object(MARKER)];
  assert.equal(slot.text, OWNER);
  const { at_ms } = JSON.parse(marker.text);
  assert.ok(Math.abs(Date.now() - at_ms) < 60_000);
  assert.equal(marker.text, JSON.stringify({ version: 1, execution_id: EXEC, execution_root: `${SCOPE}x/${EXEC}/`, owner: OWNER, at_ms }));

  const status = await s.status();
  assert.deepEqual(status.admission, { epoch: 1, generation: 1, granted: true });
  assert.deepEqual(status.operations, { pending: 0, blocked: 0, settled: 1 });
  for (const [kind, stored] of [["slot", slot], ["marker", marker]]) {
    const e = effect(status, kind);
    assert.deepEqual([e.state, e.resolution, e.attempt_id, e.version, e.etag],
      ["settled", "acknowledged", stored.attempt, stored.version, stored.etag]);
    assert.match(e.attempt_id, /^[0-9a-f]{64}$/);
  }
  assert.notEqual(slot.attempt, marker.attempt);
  assert.deepEqual(await s.caller({ target: "COORDINATOR", method: "status" }), status);

  // A replay is tracked: it never admits twice and never writes, also after a restart.
  const tracked = { ok: true, admitted: false, disposition: "tracked", granted: true };
  assert.deepEqual(await s.admit(), tracked);
  await s.restart();
  assert.deepEqual(await s.admit(), tracked);
  assert.deepEqual([await s.object(SLOT), await s.object(MARKER)], [slot, marker]);
});

test("private bindings: the operator installs one durable STOP and its exact record", async (t) => {
  const s = await session(t);
  const stop = await s.install();
  assert.deepEqual(stop, { ok: true, replayed: false, stop_epoch: 1, request_id: INSTALL.request_id, seq: 1,
    mirror: { state: "settled", reason: null }, unresolved: [] });
  const record = await s.object(STOP);
  const body = JSON.parse(record.text);
  assert.match(body.generation, /^[0-9a-f]{32}$/);
  assert.equal(record.text, JSON.stringify({ version: 1, stopped_by: "operator", reason: "pilot stop", at_ms: body.at_ms, generation: body.generation }));
  assert.deepEqual([(await s.admit()).error, (await s.stop()).status], ["stopped", 423]);

  await s.restart();
  assert.equal((await s.install()).replayed, true);
  assert.equal((await s.install({ request_id: hex("stop-2") })).error, "stop_conflict");
  assert.equal((await s.install({ reason: "another reason" })).error, "stop_conflict");
  assert.deepEqual([(await s.admit()).error, (await s.stop()).status], ["stopped", 423]);
  assert.deepEqual(await s.object(STOP), record);
  assert.deepEqual(await s.keys(), [STOP]);
});

test("private bindings: roles cannot cross and nothing exposes a bucket, a namespace or an inherited mutation", async (t) => {
  const s = await session(t);
  for (const [target, method] of [["COORDINATOR", "installStop"], ["OPERATOR", "admit"], ["STOP", "admit"], ["STOP", "installStop"],
    ["DEFAULT", "admit"], ["DEFAULT", "installStop"], ["COORDINATOR", "env"], ["OPERATOR", "env"], ["COORDINATOR", "ctx"],
    ["COORDINATOR", "registerOperation"], ["COORDINATOR", "settleOperation"], ["COORDINATOR", "acquireGeneration"]]) {
    const reply = await s.caller({ target, method, args: [{ ...ADMIT }] });
    assert.ok(reply.threw, `${target}.${method} answered ${JSON.stringify(reply)}`);
  }
  assert.equal((await s.status()).admission, null);
  assert.deepEqual(await s.keys(), []);
});

test("delete, CAS, clear, release and resume are refused before any bucket effect", async (t) => {
  const s = await session(t, { harness: true });
  assert.equal((await s.admit()).admitted, true);
  await s.install();
  const [before, log] = [await s.status(), await s.direct("testLog")];
  for (const target of ["OPERATOR", "COORDINATOR"]) {
    for (const method of ["remove", "compareAndSwap", "clearStop", "release", "resume"]) {
      const reply = await s.caller({ target, method, args: [{ scope: SCOPE, epoch: 1, stop_request_id: INSTALL.request_id, key: STOP, evidence: {} }] });
      assert.deepEqual(reply, { ok: false, error: "create_only" }, `${target}.${method}`);
    }
  }
  // The object itself has none of these, nor any inherited lifecycle mutation.
  for (const method of ["remove", "clearStop", "release", "resume", "releaseGeneration", "registerOperation", "settleOperation",
    "acquireGeneration"]) {
    assert.ok((await s.direct(method, [{ epoch: 1, generation: 1 }])).threw, method);
  }
  assert.deepEqual(await s.direct("testLog"), log);
  assert.deepEqual(await s.status(), before);
  assert.deepEqual(await s.keys(), [SLOT, MARKER, STOP]);
});

// ---- Exact identity ----

test("wrong scope, key, owner, execution, epoch, generation or shape is refused with zero bucket calls", async (t) => {
  const s = await session(t, { harness: true });
  const other = hex("other");
  const cases = [
    [{ scope: "r2://axon-count-exchange/bench/other/" }, "scope_mismatch"],
    [{ execution_id: other }, "execution_mismatch"],
    [{ owner: "someone-else" }, "owner_mismatch"],
    [{ slot_key: `bench/pilot/_ops/owners/${other}` }, "key_mismatch"],
    [{ slot_key: MARKER, marker_key: SLOT }, "key_mismatch"],
    [{ marker_key: STOP }, "key_mismatch"],
    [{ epoch: 2 }, "stale_epoch"],
    [{ epoch: 0 }, "invalid_request"],
    [{ generation: 0 }, "invalid_request"],
    [{ generation: "1" }, "invalid_request"],
    [{ extra: true }, "invalid_request"],
    [{ owner: undefined }, "invalid_request"],
  ];
  for (const [change, error] of cases) {
    const reply = await s.admit(change);
    assert.deepEqual([reply.ok, reply.admitted, reply.error], [false, false, error], JSON.stringify(change));
  }
  assert.deepEqual(await s.direct("testLog"), []);
  // The generation is checked against durable state, so this case reads STOP first but writes nothing.
  assert.equal((await s.admit({ generation: 2 })).error, "stale_generation");
  assert.deepEqual(await s.puts(), []);
  for (const [change, error] of [[{ scope: "r2://other/bench/" }, "scope_mismatch"], [{ epoch: 2 }, "future_epoch"],
    [{ request_id: "x" }, "invalid_request"], [{ stopped_by: " " }, "invalid_request"], [{ stopped_by: "a\u0085b" }, "invalid_request"],
    [{ reason: "x".repeat(1025) }, "invalid_request"], [{ key: SLOT }, "invalid_request"]]) {
    assert.equal((await s.install(change)).error, error, JSON.stringify(change));
  }
  const status = await s.status();
  assert.deepEqual([status.admission, status.generation, status.stop.installed, status.effects], [null, null, false, []]);
  assert.deepEqual(await s.keys(), []);
  // Another object of the same class is not the authority.
  assert.equal((await s.direct("admit", [ADMIT], "r2://axon-count-exchange/bench/other/")).error, "count_control_disabled");
  assert.equal((await s.direct("installStop", [INSTALL], "r2://axon-count-exchange/bench/other/")).error, "count_control_disabled");
  assert.deepEqual(await s.puts(), []);
  // The refused generation left nothing behind: the exact request is still admitted.
  assert.equal((await s.admit()).admitted, true);
});

test("a refused STOP or admission leaves every SQLite row unchanged and makes no R2 call", async (t) => {
  const s = await session(t, { harness: true });
  const fresh = await s.direct("testRows");
  assert.deepEqual([fresh.lifecycle[0].scope, fresh.lifecycle[0].stopped, fresh.control_effects, fresh.control_admission, fresh.operations],
    [null, 0, [], [], []]);
  for (const epoch of [2, 3, Number.MAX_SAFE_INTEGER]) {
    assert.deepEqual(await s.install({ epoch }), { ok: false, error: "future_epoch", current_epoch: 1 });
    assert.deepEqual(await s.direct("testRows"), fresh, `STOP epoch ${epoch}`);
    assert.equal((await s.admit({ epoch })).error, "stale_epoch");
    assert.deepEqual(await s.direct("testRows"), fresh, `admission epoch ${epoch}`);
  }
  for (const epoch of [0, -1, 1.5, "1", null]) assert.equal((await s.install({ epoch })).error, "invalid_request");
  assert.deepEqual([await s.direct("testRows"), await s.direct("testLog"), await s.keys()], [fresh, [], []]);
  // The refused generation reads the physical STOP, and also leaves SQLite as it was.
  assert.equal((await s.admit({ generation: 2 })).error, "stale_generation");
  assert.deepEqual([await s.direct("testRows"), await s.puts()], [fresh, []]);

  // The same holds once STOP is installed, and across a restart.
  assert.equal((await s.install()).ok, true);
  await s.restart();
  const [stopped, log] = [await s.direct("testRows"), await s.direct("testLog")];
  assert.equal((await s.install({ epoch: 2, request_id: hex("stop-2") })).error, "future_epoch");
  assert.equal((await s.install({ request_id: hex("stop-2") })).error, "stop_conflict");
  assert.equal((await s.install({ reason: "another reason" })).error, "stop_conflict");
  assert.deepEqual([await s.direct("testRows"), await s.direct("testLog")], [stopped, log]);
});

// A scope of exactly `length` characters, in path segments of at most 200.
const BUCKET = "r2://axon-count-exchange/";
function scopeOf(length) {
  let scope = BUCKET;
  while (length - scope.length > 201) scope += `${"a".repeat(200)}/`;
  scope += `${"b".repeat(length - scope.length - 1)}/`;
  assert.equal(scope.length, length);
  return scope;
}
function pinned(scope) {
  const prefix = scope.slice(BUCKET.length);
  return { vars: { ...VARS, COUNT_CONTROL_SCOPE: scope }, stop: { scope },
    admit: { scope, slot_key: `${prefix}_ops/owners/${EXEC}`, marker_key: `${prefix}_ops/running/${EXEC}~${OWNER}` } };
}
const MARKER_TAIL = `_ops/running/${EXEC}~${OWNER}`.length;

test("key budget: the longest marker key the lifecycle accepts admits, one more character closes the authority", async (t) => {
  const fits = pinned(scopeOf(1024 - MARKER_TAIL));
  const s = await session(t, { vars: fits.vars });
  assert.equal((await s.admit(fits.admit)).admitted, true);
  assert.equal((await s.stop()).status, 204);
  const over = pinned(scopeOf(1025 - MARKER_TAIL)); // the scope alone is far below its own limit
  await s.restart({ vars: over.vars });
  for (const reply of [await s.admit(over.admit), await s.install(over.stop), await s.status()]) {
    assert.equal(reply.error, "count_control_disabled");
  }
  assert.equal((await s.stop()).status, 503);
});

test("scope limit: 1025 characters is closed everywhere, exactly as the lifecycle's own pin is", async (t) => {
  const [max, over] = [pinned(scopeOf(1024)), pinned(scopeOf(1025))];
  const s = await session(t, { vars: over.vars });
  for (const reply of [await s.admit(over.admit), await s.install(over.stop), await s.status()]) {
    assert.equal(reply.error, "count_control_disabled");
  }
  assert.equal((await s.stop()).status, 503);
  assert.deepEqual(await s.keys(), []);
  // The key budget also refuses both, so it is removed here to see each scope limit by itself.
  const budget = [" || marker_operation_key.length > MAX_KEY_LENGTH", ""];
  const limit = [" || scope.length > MAX_SCOPE_LENGTH", ""];
  const without = (vars, ...edits) => ({ vars, harness: true, mutate: edits.map((edit) => ({ file: AUTH, edit })) });
  await s.restart(without(max.vars, budget));
  assert.equal((await s.install(max.stop)).ok, true, "the lifecycle accepts 1024");
  assert.equal((await s.config(max.vars)).scope, max.stop.scope, "so does the authority");
  assert.equal(await s.config(over.vars), null, "the authority's own limit refuses 1025");
  // With that limit and the object-name check gone too, 1025 reaches the lifecycle, which refuses it.
  const name = [" && this.ctx.id.name === config.scope", ""];
  await s.restart(without(over.vars, budget, limit, name));
  assert.equal((await s.config(over.vars)).scope, over.stop.scope);
  assert.equal((await s.install(over.stop)).error, "allocation_closed", "the lifecycle refuses 1025");
});

test("a changed deployment pin cannot reuse or extend an existing admission", async (t) => {
  const s = await session(t);
  assert.equal((await s.admit()).admitted, true);
  const next = hex("execution-2");
  await s.restart({ vars: { ...VARS, COUNT_CONTROL_EXECUTION_ID: next } });
  const reply = await s.admit({ execution_id: next, slot_key: `bench/pilot/_ops/owners/${next}`,
    marker_key: `bench/pilot/_ops/running/${next}~${OWNER}` });
  assert.deepEqual([reply.ok, reply.error], [false, "identity_conflict"]);
  assert.deepEqual(await s.keys(), [SLOT, MARKER]);
});

test("admission off: STOP still installs, admission is refused and an unstopped read is unknown", async (t) => {
  const vars = { ...VARS, COUNT_CONTROL_ADMISSION: "0" };
  const s = await session(t, { vars });
  assert.equal((await s.admit()).error, "admission_disabled");
  assert.equal((await s.stop()).status, 503);
  assert.equal((await s.install()).mirror.state, "settled");
  assert.equal((await s.stop()).status, 423);
  assert.deepEqual(await s.keys(), [STOP]);
});

// ---- Serialization ----

test("concurrent admissions dispatch one slot and one marker and grant exactly once", async (t) => {
  const s = await session(t, { harness: true });
  const replies = await Promise.all(Array.from({ length: 12 }, () => s.admit()));
  assert.equal(replies.filter((r) => r.admitted).length, 1);
  assert.equal(replies.filter((r) => r.disposition === "tracked").length, 11);
  assert.deepEqual((await s.puts()).map((p) => p.key), [SLOT, MARKER]);
});

test("concurrent STOP installs commit one STOP and dispatch one record", async (t) => {
  const s = await session(t, { harness: true });
  const replies = await Promise.all(Array.from({ length: 8 }, (_, i) => s.install({ request_id: hex(`stop-${i % 2}`) })));
  assert.equal(replies.filter((r) => r.ok && !r.replayed).length, 1);
  assert.equal(replies.filter((r) => r.error === "stop_conflict").length, 4);
  assert.equal(count(await s.puts(), STOP), 1);
});

// Every await of an admission, in order. `sent`: the slot and marker PUTs already dispatched there.
const AWAITS = [
  ["the physical STOP read", { op: "head", key: "stop.json" }, 0],
  ["the marker digest", { op: "digest" }, 0],
  ["the slot intent sync", { op: "sync" }, 0],
  ["the slot PUT in flight", { op: "sent", key: "/owners/" }, 1],
  ["the slot PUT landed, unacknowledged", { op: "landed", key: "/owners/" }, 1],
  ["the slot readback", { op: "get", key: "/owners/" }, 1],
  ["the slot readback body", { op: "body", key: "/owners/" }, 1],
  ["the marker intent sync", { op: "sync", nth: 2 }, 1],
  ["the marker PUT in flight", { op: "sent", key: "/running/" }, 2],
  ["the marker PUT landed, unacknowledged", { op: "landed", key: "/running/" }, 2],
  ["the marker readback", { op: "get", key: "/running/" }, 2],
  ["the marker readback body", { op: "body", key: "/running/" }, 2],
  ["the final slot check", { op: "get", key: "/owners/", nth: 2 }, 2],
  ["the final marker check", { op: "get", key: "/running/", nth: 2 }, 2],
  ["the final marker digest", { op: "digest", nth: 2 }, 2],
];
for (const [name, trap, sent] of AWAITS) {
  test(`STOP during ${name}: it commits at once, no later PUT starts and nothing is admitted`, async (t) => {
    const s = await session(t, { harness: true });
    const { result } = await s.pausedAt(trap, () => s.admit());
    const stop = await s.install();
    assert.deepEqual([stop.ok, stop.replayed, stop.mirror.state], [true, false, "settled"]);
    assert.equal(admissionPuts(await s.puts()).length, sent);
    await s.direct("testRelease");
    const reply = await result;
    assert.deepEqual([reply.ok, reply.admitted, reply.error], [false, false, "stopped"]);
    const puts = admissionPuts(await s.puts());
    assert.equal(puts.length, sent);
    assert.ok(puts.every((p) => p.stopped === 0));
    assert.notEqual((await s.status()).admission?.granted, true);
    assert.equal((await s.admit()).admitted, false);
    assert.equal(admissionPuts(await s.puts()).length, sent);
  });
}

test("a STOP installed over an in-flight slot PUT reports it unresolved until the exact readback", async (t) => {
  const s = await session(t, { harness: true });
  const { result } = await s.pausedAt({ op: "sent", key: "/owners/" }, () => s.admit());
  const stop = await s.install();
  assert.deepEqual(stop.unresolved, [{ kind: "slot", state: "pending", reason: null }]);
  assert.equal(effect(await s.status(), "slot").state, "pending");
  assert.equal(await s.object(SLOT), null);
  await s.direct("testRelease");
  assert.equal((await result).error, "stopped");
  assert.deepEqual([effect(await s.status(), "slot").state, effect(await s.status(), "marker")], ["settled", undefined]);
});

// ---- Uncertain writes ----

for (const [kind, key, part] of [["slot", SLOT, "/owners/"], ["marker", MARKER, "/running/"]]) {
  test(`a lost ${kind} acknowledgement is held, resolves only by exact readback and never admits or reruns`, async (t) => {
    const s = await session(t, { harness: true });
    await s.direct("testFault", [{ kind: "ack-lost", key: part }]);
    const reply = await s.admit();
    assert.deepEqual([reply.ok, reply.admitted, reply.error, reply.effect, reply.reason],
      [false, false, "held", kind, "acknowledgement_lost"]);
    const landed = await s.object(key);
    const e = effect(await s.status(), kind);
    assert.deepEqual([e.state, e.resolution, e.attempt_id, e.version, e.etag],
      ["settled", "readback", landed.attempt, landed.version, landed.etag]);
    await s.direct("testFault", [null]);
    assert.deepEqual(await s.admit(), { ok: true, admitted: false, disposition: "tracked", granted: false });
    assert.equal((await s.status()).admission.granted, false);
    assert.equal(count(await s.puts(), key), 1);
    assert.equal(count(await s.puts(), MARKER), kind === "marker" ? 1 : 0);
  });

  test(`a ${kind} replaced with the same bytes before readback is refused: the version differs`, async (t) => {
    const s = await session(t, { harness: true });
    const { result } = await s.pausedAt({ op: "landed", key: part }, () => s.admit());
    const first = await s.object(key);
    await (await s.bucket()).put(key, first.text, { customMetadata: { attempt: first.attempt } });
    const second = await s.object(key);
    assert.deepEqual([second.text, second.etag, second.attempt], [first.text, first.etag, first.attempt]);
    assert.notEqual(second.version, first.version);
    await s.direct("testRelease");
    const reply = await result;
    assert.deepEqual([reply.admitted, reply.error, reply.reason], [false, "held", "version_mismatch"]);
    const e = effect(await s.status(), kind);
    assert.deepEqual([e.state, e.reason, e.observed, e.version], ["held", "version_mismatch", "version_mismatch", first.version]);
    assert.equal(count(await s.puts(), key), 1);
  });

  test(`a ${kind} acknowledgement lost to another attempt's identical bytes stays held`, async (t) => {
    const s = await session(t, { harness: true });
    await s.direct("testFault", [{ kind: "ack-lost", key: part }]);
    const { result } = await s.pausedAt({ op: "landed", key: part }, () => s.admit());
    const { text } = await s.object(key);
    await (await s.bucket()).put(key, text, { customMetadata: { attempt: hex("foreign") } });
    await s.direct("testRelease");
    assert.equal((await result).error, "held");
    for (let i = 0; i < 2; i += 1) {
      const e = effect(await s.status(), kind);
      assert.deepEqual([e.state, e.observed, e.version], ["held", "attempt_mismatch", null]);
    }
    assert.equal((await s.admit()).admitted, false);
    assert.equal(count(await s.puts(), key), 1);
  });
}

test("a slot replaced after it settled is caught by the final pair check", async (t) => {
  const s = await session(t, { harness: true });
  const { result } = await s.pausedAt({ op: "get", key: "/running/" }, () => s.admit());
  const slot = await s.object(SLOT);
  await (await s.bucket()).put(SLOT, slot.text, { customMetadata: { attempt: slot.attempt } });
  await s.direct("testRelease");
  const reply = await result;
  assert.deepEqual([reply.admitted, reply.error, reply.reason], [false, "held", "evidence_unverified"]);
  assert.equal((await s.status()).admission.granted, false);
});

test("a pre-existing slot is a collision: the create-only PUT leaves it untouched and nothing is admitted", async (t) => {
  const s = await session(t, { harness: true });
  await (await s.bucket()).put(SLOT, OWNER);
  const before = await s.object(SLOT);
  const reply = await s.admit();
  assert.deepEqual([reply.admitted, reply.error, reply.reason], [false, "held", "collision"]);
  assert.deepEqual(await s.object(SLOT), before);
  assert.deepEqual([effect(await s.status(), "slot").observed, effect(await s.status(), "marker")], ["attempt_mismatch", undefined]);
  assert.deepEqual((await s.puts()).map((p) => p.key), [SLOT]);
});

test("a failed readback stays held until a later exact one, and does not admit", async (t) => {
  const s = await session(t, { harness: true });
  await s.direct("testFault", [{ kind: "get-fails", key: "/owners/" }]);
  assert.deepEqual([(await s.admit()).reason, effect(await s.status(), "slot").observed], ["unreadable", "unreadable"]);
  await s.direct("testFault", [null]);
  assert.equal(effect(await s.status(), "slot").state, "settled");
  assert.deepEqual(await s.admit(), { ok: true, admitted: false, disposition: "tracked", granted: false });
});

test("a restart before the admission is durable consumes nothing: the exact request is still admitted once", async (t) => {
  const s = await session(t, { harness: true });
  const fresh = await s.direct("testRows");
  for (const trap of [{ op: "head", key: "stop.json" }, { op: "digest" }]) {
    const { result } = await s.pausedAt(trap, () => s.admit());
    await s.direct("testAbort");
    assert.ok((await result).threw);
    assert.deepEqual(await s.direct("testRows"), fresh);
  }
  assert.equal((await s.admit()).admitted, true);
  assert.deepEqual(await s.admit(), { ok: true, admitted: false, disposition: "tracked", granted: true });
});

for (const [kind, key, part] of [["slot", SLOT, "/owners/"], ["marker", MARKER, "/running/"]]) {
  test(`restart with a late ${kind} PUT: a 404 stays held, the late write cannot admit and nothing reruns`, async (t) => {
    const s = await session(t, { harness: true });
    await s.direct("testFault", [{ kind: "in-network", key: part }]);
    const old = s.admit();
    await until(async () => (await s.network("held")) === 1, "the PUT to leave the authority");
    await s.direct("testAbort");
    assert.ok((await old).threw, "the old call dies with its instance");

    // A new instance, with no fault: the write is still in the network.
    for (let i = 0; i < 2; i += 1) {
      const e = effect(await s.status(), kind);
      assert.deepEqual([e.state, e.reason, e.observed], ["held", "instance_lost", "absent"]);
    }
    assert.deepEqual(await s.admit(), { ok: true, admitted: false, disposition: "tracked", granted: false });
    const stop = await s.install();
    assert.deepEqual([stop.ok, stop.unresolved], [true, [{ kind, state: "held", reason: "instance_lost" }]]);

    assert.equal(await s.network("land"), true, "the old instance's write lands late");
    const e = effect(await s.status(), kind);
    assert.deepEqual([e.state, e.resolution, e.version], ["settled", "readback", (await s.object(key)).version]);
    assert.equal((await s.admit()).admitted, false);
    assert.equal((await s.status()).admission.granted, false);
    assert.deepEqual(admissionPuts(await s.puts()), [], "the new instance dispatched nothing");
  });
}

test("STOP with a lost or absent physical record stays authoritative across restart and is not re-sent", async (t) => {
  const s = await session(t, { harness: true });
  await s.direct("testFault", [{ kind: "in-network", key: "stop.json" }]);
  const old = s.install();
  await until(async () => (await s.network("held")) === 1, "the STOP PUT to leave the authority");
  // Committed before its record exists: reads and admission already refuse.
  assert.deepEqual([(await s.stop()).status, (await s.admit()).error, await s.object(STOP)], [423, "stopped", null]);
  await s.direct("testAbort");
  assert.ok((await old).threw);
  assert.deepEqual([(await s.stop()).status, (await s.admit()).error], [423, "stopped"]);
  const replay = await s.install();
  assert.deepEqual([replay.ok, replay.replayed, replay.mirror], [true, true, { state: "held", reason: "instance_lost" }]);
  assert.equal(await s.network("land"), true);
  assert.equal(effect(await s.status(), "stop").resolution, "readback");
  assert.deepEqual((await s.install()).mirror, { state: "settled", reason: null });
  assert.deepEqual(await s.puts(), []);
});

test("an R2 call that never answers is bounded: STOP is acknowledged and the write stays held", async (t) => {
  const s = await session(t, { harness: true });
  await s.direct("testFault", [{ kind: "in-network" }]);
  const started = Date.now();
  const stop = await s.install();
  const elapsed = Date.now() - started;
  assert.deepEqual([stop.ok, stop.mirror], [true, { state: "held", reason: "acknowledgement_lost" }]);
  assert.ok(elapsed >= 4_500 && elapsed < 15_000, `the 5 s bound took ${elapsed} ms`);
  assert.equal((await s.stop()).status, 423);
});

// ---- STOP reads ----

test("STOP reads keep the existing contract: 204 clear, 423 stopped, 503 unknown, 404 for anything else", async (t) => {
  const s = await session(t, { harness: true });
  assert.equal((await s.admit()).admitted, true);
  assert.deepEqual(await s.stop(), { status: 204, root: SCOPE, cache: "no-store", body: "" });
  for (const [path, init] of [["/v1/status?x=1"], ["/v1/stop"], ["/"], ["/v1/status", { method: "POST", body: "x" }], ["/v1/status", { method: "DELETE" }]]) {
    assert.equal((await s.stop(path, init)).status, 404, path);
  }
  for (const kind of ["head-fails", "head-hangs"]) {
    await s.direct("testFault", [{ kind }]);
    const reply = await s.stop();
    assert.deepEqual([reply.status, JSON.parse(reply.body), reply.root], [503, { error: "stop_unknown" }, null], kind);
  }
  await s.direct("testFault", [null]);
  assert.equal((await s.stop()).status, 204);
  // A physical record the authority did not write still stops reads.
  await (await s.bucket()).put(STOP, "{}");
  assert.deepEqual(await s.stop(), { status: 423, root: SCOPE, cache: "no-store", body: "" });
});

test("admission refuses an unknown or present physical STOP and leaves SQLite unchanged", async (t) => {
  const s = await session(t, { harness: true });
  const fresh = await s.direct("testRows");
  await s.direct("testFault", [{ kind: "head-fails" }]);
  assert.equal((await s.admit()).error, "stop_unknown");
  await s.direct("testFault", [null]);
  await (await s.bucket()).put(STOP, "{}");
  assert.equal((await s.admit()).error, "stopped");
  assert.deepEqual(await s.puts(), []);
  assert.deepEqual(await s.direct("testRows"), fresh);
});

test("an unbound authority reads unknown: only the first admission or STOP binds the scope", async (t) => {
  const s = await session(t, { harness: true });
  assert.equal((await s.direct("testRows")).lifecycle[0].scope, null);
  assert.deepEqual([(await s.stop()).status, (await s.status()).scope_bound], [503, false]);
  assert.equal((await s.direct("testRows")).lifecycle[0].scope, null, "reads never bind");
  // A physical STOP is known without a bound scope.
  await (await s.bucket()).put(STOP, "{}");
  assert.equal((await s.stop()).status, 423);
  await (await s.bucket()).delete(STOP);
  assert.equal((await s.admit()).admitted, true);
  assert.equal((await s.direct("testRows")).lifecycle[0].scope, SCOPE);
  assert.deepEqual([(await s.stop()).status, (await s.status()).scope_bound], [204, true]);
});

test("a conflicting, missing or unreadable stored scope never reads clear, and a known STOP still wins", async (t) => {
  const s = await session(t, { harness: true });
  assert.equal((await s.admit()).admitted, true);
  assert.equal((await s.stop()).status, 204);
  const bucket = await s.bucket();
  const store = (scope, stopped = 0) => s.direct("testExec", ["UPDATE lifecycle SET scope = ?, stopped = ? WHERE id = 1", scope, stopped]);
  for (const scope of ["r2://axon-count-exchange/bench/other/", SCOPE.toUpperCase(), "", null]) {
    await store(scope);
    assert.equal((await s.stop()).status, 503, `scope ${scope}`);
    await store(scope, 1);
    assert.equal((await s.stop()).status, 423, `SQLite STOP, scope ${scope}`);
    await store(scope);
    await bucket.put(STOP, "{}");
    assert.equal((await s.stop()).status, 423, `physical STOP, scope ${scope}`);
    await bucket.delete(STOP);
  }
  await store("r2://axon-count-exchange/bench/other/");
  const [rows, puts] = [await s.direct("testRows"), await s.puts()];
  assert.equal((await s.admit()).error, "scope_mismatch");
  assert.equal((await s.install()).error, "scope_mismatch");
  assert.deepEqual([await s.direct("testRows"), await s.puts()], [rows, puts]);
  await store(SCOPE);
  assert.equal((await s.stop()).status, 204, "the compatible scope reads clear again");

  await s.direct("testExec", ["ALTER TABLE lifecycle RENAME TO lifecycle_gone"]);
  assert.equal((await s.stop()).status, 503);
  await bucket.put(STOP, "{}");
  assert.equal((await s.stop()).status, 423);
});

test("a STOP committed while a STOP read is in flight is not reported as clear", async (t) => {
  const s = await session(t, { harness: true });
  await s.direct("testFault", [{ kind: "in-network", key: "stop.json" }]);
  const { result } = await s.pausedAt({ op: "head", key: "stop.json" }, () => s.stop());
  const install = s.install();
  await until(async () => (await s.network("held")) === 1, "the STOP commit");
  await s.direct("testRelease");
  assert.equal((await result).status, 423);
  assert.equal((await install).mirror.state, "held"); // its record never got an answer
});

// ---- Mutation sensitivity: each guard removed from the source makes its scenario fail ----

const mutant = (from, to) => ({ harness: true, mutate: [{ file: AUTH, edit: [from, to] }] });

test("mutant without the final STOP check dispatches after STOP", async (t) => {
  const s = await session(t, mutant("if (!this.#mayDispatch(row)) {", "if (false) {"));
  const { result } = await s.pausedAt({ op: "sync" }, () => s.admit());
  await s.install();
  await s.direct("testRelease");
  await result;
  assert.equal(admissionPuts(await s.puts()).filter((p) => p.stopped === 1).length, 1);
});

test("mutant without the create-only condition overwrites an existing slot", async (t) => {
  const s = await session(t, mutant('onlyIf: { etagDoesNotMatch: "*" },', ""));
  await (await s.bucket()).put(SLOT, OWNER);
  const before = await s.object(SLOT);
  await s.admit();
  assert.notEqual((await s.object(SLOT)).version, before.version);
});

test("mutant without the version comparison admits over a same-byte replacement", async (t) => {
  const s = await session(t, mutant("object.version !== row.version", "false"));
  const { result } = await s.pausedAt({ op: "landed", key: "/owners/" }, () => s.admit());
  const slot = await s.object(SLOT);
  await (await s.bucket()).put(SLOT, slot.text, { customMetadata: { attempt: slot.attempt } });
  await s.direct("testRelease");
  assert.equal((await result).admitted, true);
});

test("mutant without the attempt comparison settles another writer's identical bytes", async (t) => {
  const s = await session(t, mutant("object.customMetadata?.attempt !== row.attempt_id", "false"));
  await (await s.bucket()).put(SLOT, OWNER);
  await s.admit();
  assert.equal(effect(await s.status(), "slot").state, "settled");
});

test("mutant without the grant-time STOP check admits after STOP", async (t) => {
  const s = await session(t, mutant('if (this.#stopped()) return refuse("stopped"); // grant', ""));
  const { result } = await s.pausedAt({ op: "digest", nth: 2 }, () => s.admit());
  await s.install();
  await s.direct("testRelease");
  assert.equal((await result).admitted, true);
});

test("mutant without the refusal rollback binds the scope on a refused STOP", async (t) => {
  const s = await session(t, mutant("if (!reply.ok) throw refused;", ""));
  assert.equal((await s.install({ epoch: 2 })).error, "future_epoch");
  assert.equal((await s.direct("testRows")).lifecycle[0].scope, SCOPE);
});

test("mutant without the stored scope comparison reads clear over a foreign scope", async (t) => {
  const s = await session(t, mutant('row.scope === config.scope ? "running" : "unknown"', '"running"'));
  assert.equal((await s.admit()).admitted, true);
  await s.direct("testExec", ["UPDATE lifecycle SET scope = 'r2://axon-count-exchange/bench/other/' WHERE id = 1"]);
  assert.equal((await s.stop()).status, 204);
});
