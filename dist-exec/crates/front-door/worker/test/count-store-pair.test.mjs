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
import { createHash } from "node:crypto";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { readFile } from "node:fs/promises";
import { request } from "node:http";
import { createRequire } from "node:module";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { test } from "node:test";

const require = createRequire(process.env.AXON_COUNT_RUNTIME_PACKAGE ??
  new URL("../../../scan-leaf-worker/package.json", import.meta.url));
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");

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

async function sourceDir() {
  assert.ok(paired);
  const dir = process.env.AXON_COUNT_STORE_PAIR_SOURCE;
  assert.ok(dir, "AXON_COUNT_STORE_PAIR_SOURCE is required in paired mode");
  for (const [name, expected] of Object.entries(SOURCE_SHA256)) {
    const bytes = await readFile(join(dir, "src", name));
    assert.equal(createHash("sha256").update(bytes).digest("hex"), expected, `${name} is not the verified #247 source`);
  }
  return dir;
}

async function fixture(t) {
  const dir = await sourceDir();
  assert.equal(require("miniflare/package.json").version, "5.20261127.1-beta");
  assert.equal(require("workerd/package.json").version, "1.20261127.1");
  const egressSource = await readFile(new URL("../src/count-store-egress.js", import.meta.url), "utf8");
  const bucketOps = [];
  const store = (name, config) => ({
    compatibilityDate: common.compatibilityDate, name, modulesRoot: join(dir, "src"),
    modules: Object.keys(SOURCE_SHA256).map(file => ({ type: "ESModule", path: join(dir, "src", file) })),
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
        script: `export default { fetch(req, env) {
          switch (new URL(req.url).hostname) {
            case "${host("coordinator")}": return env.COORDINATOR.fetch(req);
            case "${host("executor")}": return env.EXECUTOR.fetch(req);
            default: return new Response(null, { status: 404 });
          }
        } }`,
        serviceBindings: {
          COORDINATOR: { name: "egress", entrypoint: "CountCoordinatorStoreEgress" },
          EXECUTOR: { name: "egress", entrypoint: "CountExecutorStoreEgress" },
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
  return { mf, bucketOps, variants: Object.keys(variants) };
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
  assert.ok((await call("EXECUTOR", "cas", { key: "x", body: "x", etag: "0".repeat(32) })).error, "the executor entrypoint has no cas");
  assert.deepEqual(bucketOps, [], "refused writes must not touch a bucket");
  // Positive control: the counting doubles do observe a real read, so the zeros above are meaningful.
  assert.deepEqual(await call("COORDINATOR", "head", { key: "_ops/stop.json" }), { ok: { status: "absent" } });
  assert.deepEqual(bucketOps, ["control/head"]);
});

test("native relay and actual Store: pins accepted, cross-role and wiring negatives refused", { skip, timeout: 60_000 }, async t => {
  assert.ok(paired);
  const bin = process.env.AXON_COUNT_BINDING_TEST_BIN;
  assert.ok(bin, "AXON_COUNT_BINDING_TEST_BIN is required in paired mode");
  const { mf, bucketOps, variants } = await fixture(t);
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

  const child = spawn(bin, ["tests::serve_with_paired_store_intercepts", "--ignored", "--exact", "--nocapture"], {
    env: {
      ...process.env, AXON_COUNT_TEST_INTERCEPT: intercept.host,
      AXON_COUNT_TEST_VARIANTS: Object.entries(sockets).map(([name, address]) => `${name}=${address}`).join(","),
    },
    stdio: ["ignore", "pipe", "inherit"],
  });
  const closed = once(child, "close");
  t.after(async () => {
    child.kill();
    await closed;
  });
  const listeners = new Map();
  let result;
  for await (const line of createInterface({ input: child.stdout })) {
    if (line.startsWith("PAIR_LISTEN ")) {
      const [, name, address] = line.split(" ");
      listeners.set(name, `http://${address}`);
    } else if (line.startsWith("PAIR_RESULT ")) {
      result = line;
      break;
    }
  }
  assert.equal(result, "PAIR_RESULT accepted=2 refused=6 relays=9", "the Rust test did not run to completion");
  assert.deepEqual([...listeners.keys()].sort(), [
    host("coordinator"), host("executor"), "cross-coordinator-to-executor-host",
    "cross-executor-to-coordinator-host", "foreign-host", "missing-binding", "no-owner", "unpinned", "wrong-binding",
  ].sort());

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
  }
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
  assert.deepEqual(bucketOps, [], "the binding-only path must perform zero bucket operations");
});
