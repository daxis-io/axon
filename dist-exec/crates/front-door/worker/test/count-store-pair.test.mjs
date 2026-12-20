// Opt-in pairing of the merged startup handshake relay (count-store-egress.js and the Rust
// count-store-binding listener) with the REAL scoped Store Worker (#247, count-store-entry.js), in pinned
// Workerd. Ordinary runs skip every test here and need neither #247 nor a Rust binary. Select the paired
// mode with AXON_COUNT_STORE_PAIR=1; then every input below is required and nothing may skip:
//   AXON_COUNT_STORE_PAIR_SOURCE  the crates/front-door/worker directory of a verified #247 checkout
//                                 (its src/ must hash to the SOURCE_SHA256 pins below)
//   AXON_COUNT_BINDING_TEST_BIN   the Rust count-store-binding lib test executable
// The Store code is not replaced. Only its CONTROL/OUTPUT bucket bindings are counting doubles, which lets
// the test assert that the binding-only path performs zero bucket operations. Container DNS and TPROXY
// interception are simulated by a reqwest host->socket override and a host-dispatching Worker.
import assert from "node:assert/strict";
import { createHash, randomBytes } from "node:crypto";
import { spawn } from "node:child_process";
import { mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { request } from "node:http";
import { createRequire } from "node:module";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { createInterface } from "node:readline";
import { test } from "node:test";
import { startBoundedChild } from "../tools/bounded-child.mjs";
import { startDispatchSpy } from "../tools/dispatch-spy.mjs";

// Miniflare is loaded only in paired mode, so ordinary runs stay light.
const load = () => {
  const require = createRequire(process.env.AXON_COUNT_RUNTIME_PACKAGE ??
    new URL("../../../scan-leaf-worker/package.json", import.meta.url));
  return { require, ...require("miniflare") };
};

// Verified #247 head 239e58338ad329acca2726089ce5b34cfba4a987 (stacked on #238 7b52940adbe1e911296e5360b290cc5d7706e77f).
const SOURCE_SHA256 = {
  "count-store-entry.js": "85d63ac14a417db5f4639e575892756660f55956341947a8560b27302fb5b688",
  "count-store.js": "eafd389f1cda5321d72859fe46ab8b481bced70e8551490bfca08d3594250e2f",
  "lib.js": "f4ab2e819336aaf8b00e677fce6e9a0695b327b7147d3217bb0be5f5d97d8928",
};
const mode = process.env.AXON_COUNT_STORE_PAIR;
assert.ok(mode === undefined || mode === "" || mode === "1", "AXON_COUNT_STORE_PAIR must be unset or 1");
const paired = mode === "1";
const skip = !paired && "set AXON_COUNT_STORE_PAIR=1 with a verified #247 source to run the paired Store test";

const path = "/v1/count-store";
const probe = '{"op":"binding"}';
const host = role => `axon-count-store-${role}.invalid`;
const target = role => `http://${host(role)}${path}`;
const pins = {
  coordinator: { status: "bound", role: "coordinator", root: "coordinator/", execution_id: "query-c" },
  executor: { status: "bound", role: "executor", root: "executor/", execution_id: "query-e" },
};
const owner = char => char.repeat(64);
const post = (fetcher, url, body = probe, headers) =>
  fetcher(url, { method: "POST", body, headers, redirect: "manual" });
const common = { compatibilityDate: "2026-11-01", modules: true };

const rawReply = (base, rawPath, headers, body = probe) => new Promise((resolve, reject) => {
  const req = request(base, { method: "POST", path: rawPath, headers }, reply => {
    const chunks = [];
    reply.on("data", chunk => chunks.push(chunk));
    reply.on("end", () => resolve({ status: reply.statusCode, body: Buffer.concat(chunks).toString() }));
  });
  req.on("error", reject);
  req.end(body);
});

// Reads each allowlisted module exactly once, verifies those bytes, and returns them as strings. The
// fixture hands only these verified contents to Miniflare under virtual names, so nothing is reread from the
// filesystem after the hash check, and any import outside the allowlist cannot resolve.
async function verifiedModules() {
  assert.ok(paired);
  const dir = process.env.AXON_COUNT_STORE_PAIR_SOURCE;
  assert.ok(dir, "AXON_COUNT_STORE_PAIR_SOURCE is required in paired mode");
  const modules = [];
  for (const [name, expected] of Object.entries(SOURCE_SHA256)) {
    const bytes = await readFile(join(dir, "src", name));
    assert.equal(createHash("sha256").update(bytes).digest("hex"), expected, `${name} is not the verified #247 source`);
    const contents = new TextDecoder("utf-8", { fatal: true }).decode(bytes);
    assert.ok(Buffer.from(contents, "utf8").equals(bytes), `${name} is not byte-preserving UTF-8`);
    modules.push({ type: "ESModule", path: name, contents });
  }
  return modules;
}

// The module graph must close inside the allowlist: every relative `import ... from`, `export ... from` and
// side-effect `import "..."` resolves to an allowlisted file; dynamic import is refused. Returns the number
// of relative imports seen. The hashed module bytes, not this scan, are the provenance control.
function assertClosedGraph(modules) {
  const names = new Set(modules.map(m => m.path));
  let relative = 0;
  for (const { path: file, contents } of modules) {
    for (const match of contents.matchAll(/^\s*(?:import|export)\b[^'"\n]*?from\s+["']([^"']+)["']|^\s*import\s+["']([^"']+)["']/gm)) {
      const specifier = match[1] ?? match[2];
      if (specifier === "cloudflare:workers") continue;
      assert.ok(specifier.startsWith("./") && names.has(specifier.slice(2)), `${file} imports ${specifier} outside the allowlist`);
      relative++;
    }
    assert.ok(!/\bimport\s*\(/.test(contents), `${file} uses a dynamic import`);
  }
  return relative;
}

async function fixture(t) {
  const modules = await verifiedModules();
  assert.equal(assertClosedGraph(modules), 2, "entry -> count-store.js -> lib.js");
  const { require, Miniflare, convertV4MiniflareOptions } = load();
  assert.equal(require("miniflare/package.json").version, "5.20261127.1-beta");
  assert.equal(require("workerd/package.json").version, "1.20261127.1");
  const egressSource = await readFile(new URL("../src/count-store-egress.js", import.meta.url), "utf8");
  const bucketOps = [];
  const hits = []; // hostnames that reached the intercept Worker
  const store = (name, config) => ({
    compatibilityDate: common.compatibilityDate, name,
    modules: modules.map(m => ({ ...m })), // contents only; Miniflare never sees a filesystem path
    bindings: config,
    serviceBindings: {
      CONTROL: { name: "buckets", entrypoint: "ControlBucket" },
      OUTPUT: { name: "buckets", entrypoint: "OutputBucket" },
    },
  });
  const pin = (role, tag, ownerChar) => ({
    COUNT_STORE_ENABLED: "1", COUNT_STORE_ROOT: `${role}/`, COUNT_STORE_EXECUTION_ID: `query-${tag}`,
    COUNT_STORE_OWNER_SHA256: owner(ownerChar),
  });
  const egress = (name, bindings) => ({
    ...common, name, script: egressSource,
    serviceBindings: Object.fromEntries(Object.entries(bindings).map(([binding, [worker, entrypoint]]) =>
      [binding, { name: worker, entrypoint }])),
  });
  const routes = {
    coordinator: ["store-coordinator", "CountCoordinatorStore"],
    executor: ["store-executor", "CountExecutorStore"],
  };
  const both = { COUNT_COORDINATOR_STORE: routes.coordinator, COUNT_EXECUTOR_STORE: routes.executor };
  const executorOnly = binding => ({ COUNT_EXECUTOR_STORE: binding });
  const direct = entrypoint => ({ host: "127.0.0.1", port: 0, entrypoint });
  const variants = {
    "wrong-binding": executorOnly(["store-coordinator", "CountCoordinatorStore"]),
    "missing-binding": {},
    unpinned: executorOnly(["store-unpinned", "CountExecutorStore"]),
    "no-owner": executorOnly(["store-no-owner", "CountExecutorStore"]),
  };
  const mf = new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false },
    workers: [
      {
        ...common, name: "intercept",
        script: `export default { async fetch(req, env) {
          await env.HIT.fetch("http://hit/" + new URL(req.url).hostname);
          switch (new URL(req.url).hostname) {
            case "${host("coordinator")}": return env.COORDINATOR.fetch(req);
            case "${host("executor")}": return env.EXECUTOR.fetch(req);
            default: return new Response(null, { status: 404 });
          }
        } }`,
        serviceBindings: {
          COORDINATOR: { name: "egress", entrypoint: "CountCoordinatorStoreEgress" },
          EXECUTOR: { name: "egress", entrypoint: "CountExecutorStoreEgress" },
          HIT: async req => {
            hits.push(new URL(req.url).pathname.slice(1));
            return new Response(null, { status: 204 });
          },
        },
      },
      // Production shape: one module, both named bindings, distinct prebound routes.
      egress("egress", both),
      store("store-coordinator", pin("coordinator", "c", "a")),
      store("store-executor", pin("executor", "e", "b")),
      store("store-unpinned", { COUNT_STORE_ROOT: "executor/", COUNT_STORE_EXECUTION_ID: "query-e", COUNT_STORE_OWNER_SHA256: owner("c") }),
      store("store-no-owner", { COUNT_STORE_ENABLED: "1", COUNT_STORE_ROOT: "executor/", COUNT_STORE_EXECUTION_ID: "query-e" }),
      ...Object.entries(variants).map(([name, bindings]) => ({
        ...egress(`egress-${name}`, bindings),
        unsafeDirectSockets: [direct("CountExecutorStoreEgress")],
      })),
      {
        ...common, name: "buckets",
        script: `
          import { WorkerEntrypoint } from "cloudflare:workers";
          class Bucket extends WorkerEntrypoint {
            note(area, op, key) {
              return this.env.OBSERVE.fetch("http://observe/" + area + "/" + op + "?key=" + encodeURIComponent(key ?? ""));
            }
            async head(key) { await this.note(this.area, "head", key); return null; }
            async get(key) { await this.note(this.area, "get", key); return null; }
            async list(options) {
              await this.note(this.area, "list", options?.prefix);
              return { objects: [], truncated: false };
            }
            async put(key) { await this.note(this.area, "put", key); throw new Error("unexpected object write"); }
            async delete(key) { await this.note(this.area, "delete", key); throw new Error("unexpected object delete"); }
          }
          export class ControlBucket extends Bucket { area = "control"; }
          export class OutputBucket extends Bucket { area = "output"; }
          export default { fetch() { return new Response(null, { status: 404 }); } };
        `,
        serviceBindings: { OBSERVE: async req => {
          const url = new URL(req.url);
          bucketOps.push(url.pathname.slice(1));
          return new Response(null, { status: 204 });
        } },
      },
      {
        ...common, name: "probe",
        script: `export default { async fetch(req, env) {
          const { store, method, args } = await req.json();
          try { return Response.json({ ok: await env[store][method](...args) }); }
          catch (error) { return Response.json({ error: String(error?.message ?? error) }); }
        } }`,
        serviceBindings: {
          COORDINATOR: { name: "store-coordinator", entrypoint: "CountCoordinatorStore" },
          EXECUTOR: { name: "store-executor", entrypoint: "CountExecutorStore" },
        },
      },
    ],
  }));
  t.after(() => mf.dispose());
  await mf.ready;
  return { mf, bucketOps, hits, variants: Object.keys(variants) };
}

// ---- bounded child lifecycle (also exercised without Miniflare by the fault tests below) ----
// One monotonic clock for every harness deadline. `until` is an absolute `now()` value. An expired budget is
// rejected before any timer is created, and a result that settles after `until` is rejected too, even if the
// timer callback was delayed behind queued work.
const now = () => performance.now();
const after = ms => now() + ms;
const within = (promise, until, label) => new Promise((resolve, reject) => {
  const late = () => reject(new Error(`${label} timed out`));
  if (now() >= until) return late();
  const timer = setTimeout(late, until - now());
  promise.then(value => {
    clearTimeout(timer);
    if (now() >= until) late(); else resolve(value);
  }, error => {
    clearTimeout(timer);
    reject(error);
  });
});

// Spawns `bin` and registers cleanup at once. It observes `exit` (never `close`), and every wait takes an
// ABSOLUTE deadline (`until`, a `now()` value), so unrelated output can not restart a clock and a stdout
// stream held open by a descendant can not hang a wait.
function startChild(t, bin, args, env, { deadline = 10_000 } = {}) {
  const child = spawn(bin, args, { env, stdio: ["pipe", "pipe", "inherit"] });
  let expectedExit = false;
  let disposed = false;
  const problems = [];
  child.on("error", error => problems.push(`child error: ${error.message}`)); // never uncaught
  const exited = new Promise(resolve => {
    child.once("error", error => resolve({ error }));
    child.once("exit", (code, signal) => resolve({ code, signal }));
  });
  // Rejects on a spawn error or any exit we did not ask for, including one before the shutdown request.
  const failed = new Promise((_, reject) => {
    child.once("error", reject);
    child.once("exit", (code, signal) => {
      if (!expectedExit) reject(new Error(`the child exited early (code ${code}, signal ${signal})`));
    });
  });
  failed.catch(() => {});
  child.stdin.on("error", () => {}); // a dead child surfaces through `failed`/`exited`
  const lines = [];
  const waiting = [];
  let ended = false;
  const reader = createInterface({ input: child.stdout });
  reader.on("line", line => (waiting.shift() ?? (value => lines.push(value)))(line));
  reader.on("close", () => {
    ended = true;
    while (waiting.length) waiting.shift()(null);
  });
  const nextLine = (until = after(deadline)) => now() >= until
    ? Promise.reject(new Error("waiting for child output timed out")) // before taking any buffered line
    : within(Promise.race([
    new Promise(resolve => {
      if (lines.length) resolve(lines.shift());
      else if (ended) resolve(null);
      else waiting.push(resolve);
    }),
    failed,
  ]), until, "waiting for child output");
  const running = () => child.exitCode === null && child.signalCode === null && child.pid !== undefined;
  // Idempotent: marks itself disposed before killing, kills at most once, records a failed kill, releases
  // streams, and drops the process reference if exit is not confirmed within the budget.
  const dispose = () => {
    if (disposed) return;
    disposed = true;
    if (running()) {
      try {
        if (!child.kill("SIGKILL")) problems.push("kill(SIGKILL) returned false");
      } catch (error) {
        problems.push(`kill threw: ${error.message}`);
      }
      const giveUp = setTimeout(() => {
        if (running()) problems.push("exit not confirmed after kill");
        child.unref();
      }, deadline);
      giveUp.unref();
      child.once("exit", () => clearTimeout(giveUp));
    }
    reader.close();
    child.stdout.destroy();
    child.stdin.destroy();
    for (const problem of problems) console.error(`[count-store-pair] ${problem}`);
  };
  t.after(dispose);
  const expectExit = () => {
    assert.ok(running(), "the child was not running");
    expectedExit = true;
  };
  // Reads to stdout EOF by `until`; a timeout is a failure, never a stand-in for EOF.
  const drain = async until => {
    const seen = [];
    for (let line = await nextLine(until); line !== null; line = await nextLine(until)) seen.push(line);
    return seen;
  };
  // Sends a fresh per-run challenge and requires the exact acknowledgement plus exit code 0, no signal.
  const shutdown = async () => {
    const until = after(deadline); // one clock for the acknowledgement and the exit
    const challenge = randomBytes(16).toString("hex");
    const ack = `PAIR_DONE ${challenge}`;
    expectExit();
    child.stdin.end(`PAIR_SHUTDOWN ${challenge}\n`);
    const acknowledged = async () => {
      for (;;) {
        const line = await nextLine(until);
        assert.notEqual(line, null, "the child closed stdout without acknowledging the shutdown");
        if (line === ack) return;
        assert.ok(!line.startsWith("PAIR_DONE"), `unexpected acknowledgement: ${line}`);
      }
    };
    try {
      const [, outcome] = await Promise.all([acknowledged(), within(exited, until, "waiting for child exit")]);
      assert.deepEqual(outcome, { code: 0, signal: null }, "the child did not exit cleanly");
    } finally {
      dispose();
    }
  };
  // Sends `payload` instead of a valid shutdown. Requires the failing exit AND stdout EOF with no
  // PAIR_DONE anywhere; the two waits are independent, so neither can substitute for the other.
  const refuse = async (payload, status) => {
    const until = after(deadline);
    expectExit();
    child.stdin.end(payload);
    const [outcome, seen] = await Promise.all([within(exited, until, "waiting for the refusal exit"), drain(until)]);
    assert.ok(!seen.some(line => line.includes("PAIR_DONE")), `acknowledged an invalid shutdown: ${seen}`);
    assert.deepEqual(outcome, { code: status, signal: null });
    dispose();
  };
  return { child, nextLine, failed, exited, running, dispose, shutdown, refuse, problems };
}

// Reads listener lines until PAIR_RESULT under ONE absolute deadline.
async function waitReady(handle, ms = 20_000) {
  const until = after(ms);
  const listeners = new Map();
  for (;;) {
    const line = await handle.nextLine(until);
    assert.notEqual(line, null, "the Rust test closed stdout before PAIR_RESULT");
    if (line.startsWith("PAIR_LISTEN ")) {
      const [, name, address] = line.split(" ");
      listeners.set(name, `http://${address}`);
    } else if (line.startsWith("PAIR_RESULT ")) {
      assert.equal(line, "PAIR_RESULT accepted=2 refused=6 relays=9", "the Rust test did not run to completion");
      return listeners;
    }
  }
}

test("actual #247 coordinator and executor entrypoints answer their own pins and write nothing", { skip, timeout: 30_000 }, async t => {
  const { mf, bucketOps } = await fixture(t);
  const probeWorker = await mf.getWorker("probe");
  const call = async (store, method, ...args) =>
    (await post(probeWorker.fetch.bind(probeWorker), "http://probe/", JSON.stringify({ store, method, args }))).json();
  assert.deepEqual(await call("COORDINATOR", "binding"), { ok: pins.coordinator });
  assert.deepEqual(await call("EXECUTOR", "binding"), { ok: pins.executor });
  // Any caller-supplied selector is refused by the Store before it can alter the pinned answer.
  for (const store of ["COORDINATOR", "EXECUTOR"]) {
    for (const arg of [{ role: "executor" }, { root: "other/" }, { execution_id: "other" }, {}]) {
      assert.deepEqual(await call(store, "binding", arg), { ok: { status: "rejected", reason: "unsupported_option" } });
    }
  }
  assert.deepEqual(bucketOps, [], "binding() must not touch a bucket");
  // Writes stay disabled for both roles, before any bucket access.
  for (const [store, role, tag] of [["COORDINATOR", "coordinator", "c"], ["EXECUTOR", "executor", "e"]]) {
    const key = `x/query-${tag}/query-${tag}/part`;
    assert.deepEqual(await call(store, "create", { key, body: "x" }), { ok: { status: "rejected", reason: "durable_authority_required" } }, role);
  }
  const missingCas = await call("EXECUTOR", "cas", { key: "x", body: "x", etag: "0".repeat(32) });
  assert.match(missingCas.error, /cas/, "the executor entrypoint has no cas method");
  assert.ok(!("ok" in missingCas));
  assert.deepEqual(bucketOps, [], "refused writes must not touch a bucket");
  // Positive control: the counting doubles do observe a real read, so the zeros above are meaningful.
  assert.deepEqual(await call("COORDINATOR", "head", { key: "_ops/stop.json" }), { ok: { status: "absent" } });
  assert.deepEqual(bucketOps, ["control/head"]);
});

test("native relay and actual Store: pins accepted, cross-role and wiring negatives refused", { skip, timeout: 60_000 }, async t => {
  assert.ok(paired);
  const bin = process.env.AXON_COUNT_BINDING_TEST_BIN;
  assert.ok(bin, "AXON_COUNT_BINDING_TEST_BIN is required in paired mode");
  const { mf, bucketOps, hits, variants } = await fixture(t);
  const intercept = await mf.ready;
  const sockets = {};
  for (const name of variants) {
    const url = await mf.unsafeGetDirectURL(`egress-${name}`, "CountExecutorStoreEgress");
    sockets[name] = new URL(url).host;
  }
  // Upstream statuses the Rust relay is about to see, asserted exactly rather than as transport failures.
  const intercepted = (await mf.getWorker("intercept")).fetch.bind(await mf.getWorker("intercept"));
  const upstream = { "wrong-binding": 502, "missing-binding": 503, unpinned: 503, "no-owner": 503 };
  for (const name of variants) {
    const reply = await rawReply(`http://${sockets[name]}`, path, { host: host("executor") });
    assert.deepEqual(reply, { status: upstream[name], body: "" }, name);
  }
  assert.equal((await post(intercepted, `http://axon-count-store-foreign.invalid${path}`)).status, 404);
  assert.equal((await post(intercepted, target("coordinator"))).status, 200);
  assert.equal((await post(intercepted, target("executor"))).status, 200);
  assert.deepEqual(bucketOps, []);

  const rustArgs = ["tests::serve_with_paired_store_intercepts", "--ignored", "--exact", "--nocapture"];
  const rustEnv = {
    ...process.env, AXON_COUNT_TEST_INTERCEPT: intercept.host,
    AXON_COUNT_TEST_VARIANTS: Object.entries(sockets).map(([name, address]) => `${name}=${address}`).join(","),
  };
  const launch = () => startChild(t, bin, rustArgs, rustEnv);
  const rust = launch();
  const { child, failed } = rust;
  const listeners = await waitReady(rust);
  assert.deepEqual([...listeners.keys()].sort(), [
    host("coordinator"), host("executor"), "cross-coordinator-to-executor-host",
    "cross-executor-to-coordinator-host", "foreign-host", "missing-binding", "no-owner", "unpinned", "wrong-binding",
  ].sort());
  // Three Node-side direct hits above, then exactly the two good Rust handshakes.
  assert.deepEqual(hits, ["axon-count-store-foreign.invalid", host("coordinator"), host("executor"), host("coordinator"), host("executor")]);

  const phase = async () => {
  const raw = async (base, rawPath, headers) => (await rawReply(base, rawPath, headers)).status;
  // The good relays carry exactly the Store's prebound pin whatever the caller sends.
  for (const role of ["coordinator", "executor"]) {
    const base = listeners.get(host(role));
    const good = await post(fetch, base + path, probe, {
      "x-role": "other", "x-root": "other/", "x-execution": "other", "x-forwarded-host": host("coordinator"),
    });
    assert.equal(good.status, 200);
    assert.deepEqual(await good.json(), pins[role]);
    assert.equal((await post(fetch, base + path + "?role=other&root=other/")).status, 404);
    assert.equal((await post(fetch, base + "/v3/count")).status, 404);
    assert.equal((await post(fetch, base + path, '{"op":"binding","role":"coordinator","root":"other/"}')).status, 413);
    assert.equal((await post(fetch, base + path, '{"op":"get"}')).status, 400);
    assert.equal(await raw(base, path, { host: host("coordinator") }), 404);
    assert.equal((await fetch(base + path)).status, 404, "GET");
  }
  // Each relay refuses a request addressed to its own port but carrying the other good listener's real
  // 127.0.0.1:<port> authority, before any dispatch or store call.
  const portOf = base => new URL(base).port;
  const before = { hits: hits.length, ops: bucketOps.length };
  for (const [role, other] of [["coordinator", "executor"], ["executor", "coordinator"]]) {
    const base = listeners.get(host(role));
    const foreignAuthority = `127.0.0.1:${portOf(listeners.get(host(other)))}`;
    assert.notEqual(portOf(base), portOf(listeners.get(host(other))));
    const refusal = await rawReply(base, path, { host: foreignAuthority });
    assert.deepEqual(refusal, { status: 404, body: "" }, `${role} relay with ${other}'s authority`);
  }
  assert.equal(hits.length, before.hits, "a foreign authority must not reach the intercept");
  assert.equal(bucketOps.length, before.ops);
  // Wrong named binding, absent binding, absent pin, wrong or foreign intercept host: all refused at
  // the relay, never reaching the Rust client with a scope.
  for (const name of [
    "wrong-binding", "missing-binding", "unpinned", "no-owner", "foreign-host",
    "cross-executor-to-coordinator-host", "cross-coordinator-to-executor-host",
  ]) {
    const refused = await post(fetch, listeners.get(name) + path);
    assert.equal(refused.status, 502, name);
    assert.equal(await refused.text(), "", name);
  }
  };
  await Promise.race([phase(), failed]);
  assert.deepEqual(bucketOps, [], "the binding-only path must perform zero bucket operations");
  assert.ok(child.exitCode === null && child.signalCode === null, "the Rust test died before shutdown");
  await rust.shutdown();

  // The Rust driver refuses EOF and malformed shutdown requests with a failing exit and no acknowledgement.
  for (const payload of ["", "PAIR_SHUTDOWN not-a-challenge\n", "PAIR_SHUTDOWN " + "0".repeat(32), "PAIR_DONE\n"]) {
    const refused = launch();
    await waitReady(refused);
    await refused.refuse(payload, 101);
  }
  assert.deepEqual(bucketOps, [], "refusals must not touch a bucket");
});

// Fault checks for the lifecycle helper, with fake children (no Miniflare, no Rust). Automated.
const fake = body => ["-e", body];
const fakeStart = (t, body, deadline = 600) => startChild(t, process.execPath, fake(body), process.env, { deadline });
const readyThen = body => `console.log("READY"); const rl = require("readline").createInterface({ input: process.stdin }); ${body}`;
const ackFor = (suffix = "") => `rl.once("line", l => { console.log("PAIR_DONE " + l.split(" ")[1] + ${JSON.stringify(suffix)}); })`;

test("lifecycle helper: an exit right after the readiness marker is a failure", async t => {
  const handle = fakeStart(t, 'console.log("READY"); process.exit(0)');
  assert.equal(await handle.nextLine(), "READY");
  await assert.rejects(handle.failed, /exited early/);
  await assert.rejects(handle.shutdown(), /not running/);
  handle.dispose();
});

test("lifecycle helper: a missing, generic, wrong or buffered acknowledgement is rejected", async t => {
  for (const [name, body, pattern] of [
    ["none", readyThen('rl.once("line", () => process.exit(0))'), /without acknowledging/],
    ["generic", readyThen('rl.once("line", () => { console.log("PAIR_DONE"); })'), /unexpected acknowledgement/],
    ["stale challenge", readyThen('rl.once("line", () => { console.log("PAIR_DONE " + "0".repeat(32)); })'), /unexpected acknowledgement/],
    ["prebuffered", `console.log("PAIR_DONE"); ${readyThen('rl.once("line", () => process.exit(0))')}`, /unexpected acknowledgement|without acknowledging/],
    ["suffixed", readyThen(ackFor("x")), /unexpected acknowledgement/],
  ]) {
    const handle = fakeStart(t, body);
    await handle.nextLine();
    await assert.rejects(handle.shutdown(), pattern, name);
    await within(handle.exited, after(2_000), "child exit");
    assert.ok(!handle.running(), name);
  }
});

test("lifecycle helper: a nonzero exit or a hang after acknowledgement is bounded and killed", async t => {
  const bad = fakeStart(t, readyThen(`${ackFor()}; rl.once("line", () => {}); rl.on("close", () => process.exit(3))`));
  await bad.nextLine();
  await assert.rejects(bad.shutdown(), /did not exit cleanly/);
  await within(bad.exited, after(2_000), "child exit");
  assert.ok(!bad.running());
  const hang = fakeStart(t, readyThen(`${ackFor()}; setInterval(() => {}, 1000)`), 400);
  await hang.nextLine();
  const started = now();
  await assert.rejects(hang.shutdown(), /timed out/);
  assert.ok(now() - started < 3_000);
  await within(hang.exited, after(2_000), "kill after timeout");
  assert.ok(!hang.running());
});

test("lifecycle helper: a clean acknowledged exit passes, even if a grandchild holds stdout open", async t => {
  const plain = fakeStart(t, readyThen(`${ackFor()}; rl.on("close", () => process.exit(0))`));
  await plain.nextLine();
  await plain.shutdown();
  // The grandchild inherits stdout and outlives the child (it exits by itself after 2s), so `close` would lag.
  const held = fakeStart(t, `
    require("child_process").spawn("sleep", ["2"], { stdio: ["ignore", "inherit", "inherit"] }).unref();
    ${readyThen(`${ackFor()}; rl.on("close", () => process.exit(0))`)}`, 800);
  await held.nextLine();
  const started = now();
  await held.shutdown();
  assert.ok(now() - started < 1_500, "the exit and acknowledgement must not wait for stdout to close");
});

test("provenance guard closes the module graph over the allowlist", () => {
  const module = (path, contents) => ({ type: "ESModule", path, contents });
  const closed = [
    module("a.js", 'import { WorkerEntrypoint } from "cloudflare:workers";\nimport { b } from "./b.js";'),
    module("b.js", 'import { c } from "./c.js";'), module("c.js", "export const c = 1;"),
  ];
  assert.equal(assertClosedGraph(closed), 2);
  assert.throws(() => assertClosedGraph([module("e.js", 'import "./missing.js";')]), /outside the allowlist/);
  for (const bad of ['import x from "./other.js";', 'import "../escape.js";', 'export * from "node:fs";',
    'const m = await import("./c.js");']) {
    assert.throws(() => assertClosedGraph([...closed, module("d.js", bad)]), bad);
  }
});

test("lifecycle helper: unrelated output can not restart the readiness or acknowledgement clock", async t => {
  const noise = 'setInterval(() => console.log("noise"), 20);';
  const silent = fakeStart(t, noise, 400);
  let started = now();
  await assert.rejects(waitReady(silent, 400), /timed out/);
  assert.ok(now() - started < 1_500);
  const chatty = fakeStart(t, readyThen(`rl.once("line", () => { ${noise} })`), 400);
  await chatty.nextLine();
  started = now();
  await assert.rejects(chatty.shutdown(), /timed out/);
  assert.ok(now() - started < 1_500);
});

test("lifecycle helper: a refused shutdown needs failing exit, real stdout EOF and no acknowledgement", async t => {
  const refuses = body => fakeStart(t, readyThen(`rl.once("line", () => { ${body} })`), 500);
  const good = refuses("process.exit(101)");
  await good.nextLine();
  await good.refuse("bad\n", 101);
  const acked = refuses('console.log("PAIR_DONE " + "0".repeat(32)); process.exit(101)');
  await acked.nextLine();
  await assert.rejects(acked.refuse("bad\n", 101), /acknowledged an invalid shutdown/);
  const wrongExit = refuses("process.exit(0)");
  await wrongExit.nextLine();
  await assert.rejects(wrongExit.refuse("bad\n", 101), /code: 0/s);
  // The exit alone is not enough: a descendant keeps stdout open, so EOF never arrives and the wait fails.
  const open = fakeStart(t, `
    require("child_process").spawn("sleep", ["2"], { stdio: ["ignore", "inherit", "inherit"] }).unref();
    ${readyThen('rl.once("line", () => process.exit(101))')}`, 400);
  await open.nextLine();
  await assert.rejects(open.refuse("bad\n", 101), /timed out/);
});

test("lifecycle helper: disposal is idempotent and survives a dead or unkillable child", async t => {
  const handle = fakeStart(t, 'setInterval(() => {}, 1000)');
  handle.dispose();
  handle.dispose();
  await within(handle.exited, after(2_000), "kill");
  assert.deepEqual(handle.problems, []);
  const missing = startChild(t, "/nonexistent/axon-binary", [], process.env, { deadline: 300 });
  await assert.rejects(missing.failed);
  missing.dispose();
  missing.dispose();
});

test("lifecycle helper: an expired budget rejects before any buffered line or late result is used", async t => {
  const line = "PAIR_RESULT accepted=2 refused=6 relays=9";
  const buffered = fakeStart(t, `console.log("first"); console.log(${JSON.stringify(line)}); setInterval(() => {}, 1000)`);
  await new Promise(resolve => setTimeout(resolve, 250)); // both lines are now buffered
  await assert.rejects(waitReady(buffered, -1), /timed out/);
  await assert.rejects(buffered.nextLine(now() - 1), /timed out/);
  assert.equal(await buffered.nextLine(after(500)), "first", "an expired wait must not consume a buffered line");
  // Zero budget: the acknowledgement is buffered and the exit is clean, yet the wait has already expired.
  const expired = startChild(t, process.execPath, fake(readyThen(`${ackFor()}; rl.on("close", () => process.exit(0))`)), process.env, { deadline: 0 });
  await new Promise(resolve => setTimeout(resolve, 250));
  await assert.rejects(expired.shutdown(), /timed out/);
  // A result that settles after the deadline is refused even if the timer callback is delayed.
  const settled = within(Promise.resolve("late"), after(30), "late result");
  const stop = now() + 80;
  while (now() < stop); // hold the event loop past the deadline with the continuation already queued
  await assert.rejects(settled, /late result timed out/);
});

test("lifecycle helper: an acknowledgement timeout is distinct from a clean exit with a noisy descendant", async t => {
  const handle = fakeStart(t, `
    require("child_process").spawn("sh", ["-c", "i=0; while [ $i -lt 40 ]; do echo noise; sleep 0.05; i=$((i+1)); done"],
      { stdio: ["ignore", "inherit", "inherit"] }).unref();
    ${readyThen('rl.once("line", () => process.exit(0))')}`, 500);
  await handle.nextLine();
  await assert.rejects(handle.shutdown(), /waiting for child output timed out/);
  assert.deepEqual(await within(handle.exited, after(2_000), "exit"), { code: 0, signal: null });
});

const scopedMode = process.env.AXON_COUNT_SCOPED_PREFLIGHT;
assert.ok(scopedMode === undefined || scopedMode === "1", "AXON_COUNT_SCOPED_PREFLIGHT must be unset or 1");
assert.ok(!scopedMode || paired, "scoped preflight requires the verified Store source");
const scopedSkip = !scopedMode && "set AXON_COUNT_SCOPED_PREFLIGHT=1 to join the receiver and scoped Store";
const execution = "a".repeat(64);
const root = "receiver-qualification/";
const sha256 = value => createHash("sha256").update(value).digest("hex");
const stopKey = root + "_ops/stop.json";
const stopRead = '{"args":{"key":"_ops/stop.json"},"op":"get"}';
const ownerName = "local count owner";
const ownerSha = sha256(ownerName);
const reservationKey = root + `_ops/count-admission-v1/${ownerSha}/${execution}`;

async function scopedFixture(t) {
  const modules = await verifiedModules();
  assert.equal(assertClosedGraph(modules), 2);
  const { require, Miniflare, convertV4MiniflareOptions } = load();
  const runtime = { miniflare: require("miniflare/package.json").version, workerd: require("workerd/package.json").version };
  assert.deepEqual(runtime, { miniflare: "5.20261127.1-beta", workerd: "1.20261127.1" });
  const observations = [];
  const traffic = { loopbackRequests: 0, storeRpcs: [] };
  let failRead = false;
  let heldReply;
  const mf = new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false },
    workers: [
      {
        ...common, name: "bridge",
        modules: [
          { type: "ESModule", path: "observe-bridge.js", contents: `
            import bridge from "./count-scoped-preflight.js";
            export default {
              async fetch(request, env) {
                await env.OBSERVE.fetch("http://observe/request");
                const rpc = async (method, ...args) => {
                  await env.OBSERVE.fetch("http://observe/" + method);
                  return env.STORE[method](...args);
                };
                return bridge.fetch(request, { COUNT_COORDINATOR_STORE: {
                  binding: () => rpc("binding"),
                  head: args => rpc("head", args),
                  async get(args) {
                    const reply = await rpc("get", args);
                    await env.OBSERVE.fetch("http://observe/stop-reply");
                    return reply;
                  },
                } });
              },
            };
          ` },
          { type: "ESModule", path: "count-scoped-preflight.js",
            contents: await readFile(new URL("../src/count-scoped-preflight.js", import.meta.url), "utf8") },
        ],
        serviceBindings: {
          STORE: { name: "store", entrypoint: "CountCoordinatorStore" },
          OBSERVE: async req => {
            const event = new URL(req.url).pathname.slice(1);
            if (event === "request") {
              traffic.loopbackRequests++;
            } else if (event === "stop-reply") {
              if (heldReply) {
                heldReply.arrivals++;
                await heldReply.promise;
              }
            } else {
              traffic.storeRpcs.push(event);
            }
            return new Response(null, { status: 204 });
          },
        },
      },
      {
        ...common, name: "store", modules,
        bindings: { COUNT_STORE_ENABLED: "1", COUNT_STORE_ROOT: root,
          COUNT_STORE_EXECUTION_ID: execution, COUNT_STORE_OWNER_SHA256: ownerSha },
        serviceBindings: { CONTROL: { name: "buckets", entrypoint: "Control" } },
        r2Buckets: { OUTPUT: "count-output" },
      },
      {
        ...common, name: "buckets",
        script: `
          import { WorkerEntrypoint } from "cloudflare:workers";
          export class Control extends WorkerEntrypoint {
            async head(key) {
              await this.env.OBSERVE.fetch("http://observe/head", {method: "POST", body: key});
              const object = await this.env.CONTROL.head(key);
              return object === null ? null : { etag: object.etag, size: object.size };
            }
            async get(key) {
              const recorded = await this.env.OBSERVE.fetch("http://observe/get", {method: "POST", body: key});
              if (!recorded.ok) throw new Error("local CONTROL read unavailable");
              const object = await this.env.CONTROL.get(key);
              return object === null ? null : {
                etag: object.etag, size: object.size, arrayBuffer: () => object.arrayBuffer(),
              };
            }
          }
          export default { fetch: () => new Response(null, {status: 404}) };
        `,
        r2Buckets: { CONTROL: "count-control" },
        serviceBindings: { OBSERVE: async req => {
          observations.push([new URL(req.url).pathname.slice(1), await req.text()]);
          return new Response(null, { status: failRead && observations.at(-1)[0] === "get" ? 503 : 204 });
        } },
      },
    ],
  }));
  t.after(() => mf.dispose());
  const endpoint = new URL(path, await mf.ready).href;
  const control = await mf.getR2Bucket("CONTROL", "buckets");
  const output = await mf.getR2Bucket("OUTPUT", "store");
  return {
    endpoint, control, output, observations, runtime, traffic,
    failStopRead: (fail = true) => { failRead = fail; },
    holdStopReply() {
      heldReply = { ...Promise.withResolvers(), arrivals: 0 };
      return heldReply;
    },
  };
}

test("scoped preflight reads only the bound coordinator's owner reservation and STOP in local R2", {
  skip: scopedSkip, timeout: 30_000,
}, async t => {
  const { endpoint, control, output, observations, traffic } = await scopedFixture(t);
  const headers = { "x-axon-count-root": root, "x-axon-count-execution": execution, "x-axon-count-owner": ownerSha };
  const call = (body, extra = {}) => fetch(endpoint, {
    method: "POST", headers: { ...headers, ...extra }, body, signal: AbortSignal.timeout(3_000),
  });
  const bound = await call(probe);
  assert.equal(bound.status, 200);
  assert.deepEqual(await bound.json(), { status: "bound", role: "coordinator", root, execution_id: execution });
  for (const extra of [
    { "x-axon-count-root": "wrong/" },
    { "x-axon-count-execution": "b".repeat(64) },
    { "x-axon-count-owner": "c".repeat(64) },
  ]) assert.equal((await call(stopRead, extra)).status, 503);
  assert.equal((await call('{"op":"create","args":{}}')).status, 400);
  assert.deepEqual(traffic, { loopbackRequests: 5, storeRpcs: ["binding", "binding", "binding", "binding", "head"] });
  assert.deepEqual(observations, []);
  const absent = await call(stopRead);
  assert.equal(absent.status, 200);
  assert.deepEqual(await absent.json(), { status: "absent" });
  const record = "present even if malformed";
  await control.put(stopKey, record);
  const present = await call(stopRead);
  assert.equal(present.status, 200);
  const { status, size, body } = await present.json();
  assert.deepEqual({ status, size, body }, { status: "ok", size: record.length, body: Buffer.from(record).toString("hex") });
  assert.deepEqual(observations, [["head", reservationKey], ["get", stopKey], ["head", reservationKey], ["get", stopKey]]);
  assert.deepEqual((await control.list()).objects.map(o => o.key), [stopKey]);
  assert.deepEqual((await output.list()).objects, []);
});

test("native authorized COUNT joins the scoped Store and refuses before capture, claims or dispatch", {
  skip: scopedSkip, timeout: 45_000,
}, async t => {
  const bin = process.env.AXON_ORDERS_REVENUE_TEST_BIN;
  assert.ok(bin, "AXON_ORDERS_REVENUE_TEST_BIN must name the exact receiver build");
  const { endpoint, control, output, observations, runtime, traffic, failStopRead, holdStopReply } = await scopedFixture(t);
  const dir = await mkdtemp(join(tmpdir(), "axon-scoped-preflight-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  // Use the same two v0 objects and byte formula as the retained #231 joined harness.
  const fixture = new URL("../../../scan-leaf/tests/data/table-without-dv-small/", import.meta.url);
  const log = "_delta_log/00000000000000000000.json";
  const parquet = "part-00000-517f5d32-9c95-48e8-82b4-0229cc194867-c000.snappy.parquet";
  const manifest = await Promise.all([log, parquet].map(async path => {
    const data = await readFile(new URL(path, fixture));
    return { byte_size: data.length, path, sha256: sha256(data) };
  }));
  const manifestJson = JSON.stringify(manifest);
  const manifestSha = sha256(manifestJson);
  const binding = {
    execution_id: execution, enforcement_owner: ownerName, scope_id: "local-scope", policy_decision_id: "local-policy",
    resource: { connection_id: "local", provider_namespace: "tables", provider_object_id: "fixture" },
    table_uri: `r2://tables/synthetic-orders-v1/${manifestSha}/${"b".repeat(64)}/`,
    delta_version: 0,
    active_snapshot_sha256: sha256(JSON.stringify([0, [[parquet, manifest[1].byte_size, manifest[1].sha256]]])),
    manifest_sha256: manifestSha,
  };
  const bearer = owner("c");
  const cap = 16384 + 16384 + manifest[1].byte_size;
  assert.equal(cap, 33316);
  const profile = {
    port: 0, bearer_sha256: sha256(bearer), source_directory: join(dir, "absent-source"),
    manifest_json: manifestJson, binding, deadline_at_ms: Date.now() + 60_000,
    max_scan_bytes: cap, max_arrow_ipc_bytes: 4096,
    hosted: { plan: "one_wasm_scan_one_native_count_reducer", planning_read_bytes: 16384,
      output_root: `r2://exchange/${root}`, control_bucket: "control", read_only_store_endpoint: endpoint },
  };
  const bytes = JSON.stringify(profile);
  const file = join(dir, "profile.json");
  await writeFile(file, bytes, { mode: 0o600 });
  const dispatch = await startDispatchSpy(t);
  await dispatch.selfCheck();
  // No S3 configuration or credentials. The live task endpoints catch any dispatch.
  const child = startBoundedChild(t, bin, ["--authorized-handoff", file, sha256(bytes)], { env: {
    LEAF_ENDPOINTS: dispatch.endpoints.leaf, NATIVE_ENDPOINTS: dispatch.endpoints.native,
  } });
  const address = await child.announce(line => {
    assert.match(line, /^127\.0\.0\.1:[1-9][0-9]{0,4}$/);
    return line;
  }, 10_000);
  const query = async (max_scan_bytes, { token = bearer, wallMs = 8_000 } = {}) => {
    const reply = await fetch(`http://${address}/private/v1/authorized-count`, {
      method: "POST", headers: { authorization: `Bearer ${token}` },
      body: JSON.stringify({ binding, deadline_at_ms: Date.now() + wallMs, max_scan_bytes,
        sql: "SELECT COUNT(*) AS row_count FROM axon_table" }),
      signal: AbortSignal.timeout(9_000),
    });
    return [reply.status, (await reply.json()).error];
  };
  const check = async (scanCap, expected, options) => {
    const requests = traffic.loopbackRequests;
    const rpcs = traffic.storeRpcs.length;
    assert.deepEqual(await query(scanCap, options), expected);
    return { loopbackRequests: traffic.loopbackRequests - requests, storeRpcs: traffic.storeRpcs.slice(rpcs) };
  };
  const zeroTraffic = { loopbackRequests: 0, storeRpcs: [] };
  const stopTraffic = { loopbackRequests: 2, storeRpcs: ["binding", "binding", "head", "get"] };
  assert.deepEqual(await check(cap, [403, "access_denied"], { token: owner("d") }), zeroTraffic);
  const belowCap = await check(cap - 1, [413, "read_limit_exceeded"]);
  assert.deepEqual(belowCap, zeroTraffic);
  assert.deepEqual(observations, []);
  const atCap = await check(cap, [503, "durable_authority_required"]);
  assert.deepEqual(atCap, stopTraffic);
  assert.deepEqual(await check(cap, [503, "durable_authority_required"]), stopTraffic);
  assert.deepEqual((await control.list()).objects, []);
  await control.put(stopKey, JSON.stringify({ version: 1, stopped_by: ownerName, reason: "local qualification", at_ms: Date.now() }));
  assert.deepEqual(await check(cap, [503, "stopped"]), stopTraffic);
  failStopRead();
  assert.deepEqual(await check(cap, [502, "outcome_unknown"]), stopTraffic);
  failStopRead(false);

  // Hold the completed read's reply across the request deadline, below the client's two-second transport timeout.
  const held = holdStopReply();
  const deadlineResult = [504, "deadline_exceeded"];
  const deadlineMs = 1_000;
  try {
    assert.deepEqual(await check(cap, deadlineResult, { wallMs: deadlineMs }), stopTraffic);
    assert.equal(held.arrivals, 1, "the STOP reply must be held when the receiver answers 504");
  } finally {
    held.resolve();
  }
  assert.deepEqual(observations, Array.from({ length: 5 }, () => [["head", reservationKey], ["get", stopKey]]).flat());
  assert.equal(dispatch.total(), 0);
  assert.deepEqual((await control.list()).objects.map(o => o.key), [stopKey]);
  assert.deepEqual((await output.list()).objects, []);
  assert.deepEqual(await readdir(dir), ["profile.json"]);
  const stopped = await child.stop();
  assert.ok(stopped.confirmed && stopped.exited);
  t.diagnostic(JSON.stringify({ runtime, profileSha256: sha256(bytes), manifestSha256: manifestSha,
    fixture: manifest, cap, refusedCap: cap - 1,
    belowCap: { loopbackRequests: belowCap.loopbackRequests, storeRpcs: belowCap.storeRpcs.length },
    atCap: { loopbackRequests: atCap.loopbackRequests, storeRpcs: atCap.storeRpcs.length, rpcMethods: atCap.storeRpcs },
    deadline: { budgetMs: deadlineMs, status: deadlineResult[0], error: deadlineResult[1], heldStopReplies: held.arrivals },
    controlReads: observations, outputObjects: 0, dispatches: dispatch.total(),
    result: "stopped_before_capture_claims_or_dispatch", receiverExitConfirmed: stopped.confirmed }));
});
