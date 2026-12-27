// Opt-in COUNT receiver startup (src/count-receiver-startup.js), exercised in pinned Workerd through the real role
// registration, the real launch inspection and the real readiness verifier. Two tiers:
// - Stub tier (always runs): the provider stand-in records the start command and launches nothing. It proves the
//   order of effects, refusals before any effect, option validation, busy refusal, budget expiry, burned launch ids,
//   and that readiness refuses a launch with no live receiver.
// - Native tier (needs AXON_ORDERS_REVENUE_TEST_BIN; refused, not skipped, under GitHub Actions): the stand-in launches
//   the exact checkout binary with the start command's argv and env, so the real receiver answers the probe. A wrong
//   launch id is expected to draw the receiver's own 403 (scope mismatch), not a transport failure.
//
// Provider stand-in, both tiers. The Container API (interceptOutboundHttp, start, inspect, getTcpPort) is simulated
// inside the owner Durable Object, and each call is recorded in one ordered timeline by a Node-side stand-in. The
// start stand-in checks the exact command and the staged profile digest, then mounts the staged profile at the
// command's path on the host and runs the receiver binary with the start env. Env values are never recorded, only
// their keys. The stand-in does NOT validate profile bytes itself: the receiver does (Profile::load checks the SHA-256).
// Staging the file is the separate supervisor's job. Every spawned process is reaped, and an unconfirmed stop fails.
// The stand-in proves nothing about Cloudflare Containers, DNS, interception or network namespaces.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { chmod, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { startBoundedChild } from "../tools/bounded-child.mjs";
import { startDispatchSpy } from "../tools/dispatch-spy.mjs";
import { checkedAction, sha, snapshot } from "../tools/checkpoint.mjs";

const require = createRequire(process.env.AXON_COUNT_RUNTIME_PACKAGE ??
  new URL("../../../scan-leaf-worker/package.json", import.meta.url));
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");

const BIN = process.env.AXON_ORDERS_REVENUE_TEST_BIN;
if (!BIN && process.env.GITHUB_ACTIONS === "true") {
  throw new Error("AXON_ORDERS_REVENUE_TEST_BIN must name the checkout axon-orders-revenue binary in CI");
}
const SKIP = BIN ? false : "set AXON_ORDERS_REVENUE_TEST_BIN to the exact checkout axon-orders-revenue binary";

// Literal copies of the contract. The module's own constants are not imported, so a drift fails here.
const RECEIVER_BINARY = "axon-orders-revenue";
const RECEIVER_PATH = "/run/axon-count-receiver/profile.json";
const IMAGE = `registry.invalid/axon-count-receiver@sha256:${"a".repeat(64)}`;
const COORDINATOR = "coordinator-authority";
const EXECUTOR = "executor-authority";
const DISPATCH_HOST = "axon-count-dispatch.invalid";
const STORE_HOST = "axon-count-store-coordinator.invalid";
const LABEL = "axon-launch";
const READINESS_PATH = "/private/v1/count-readiness";
const READINESS_BEARER = "d".repeat(64);
const OTHER_BEARER = "e".repeat(64);
const QUERY_BEARER = "c".repeat(64);
const QUERY_MARKER = `.${sha(QUERY_BEARER)}.used`;
const NAMESPACE = "synthetic-orders-v1/";
const MAX_MANIFEST = 16384;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
const CONFIG_DIR = new URL("../../config/", import.meta.url);

const PINS = {
  COUNT_STAGING_ENABLED: "1",
  COUNT_RECEIVER_STARTUP_ENABLED: "1",
  COUNT_RECEIVER_IMAGE: IMAGE,
  COUNT_COORDINATOR_CONTAINER_AUTHORITY: COORDINATOR,
  COUNT_EXECUTOR_CONTAINER_AUTHORITY: EXECUTOR,
};
const RAW_ENV = { LEAF_ENDPOINTS: "http://127.0.0.1:9/leaf" };
const STUB_SHA = sha(Buffer.from("stub profile"));

const kinds = env => env.events.map(event => event.kind);
const ctxOf = env => ({ dir: env.dir, queryMarker: QUERY_MARKER, dispatchCount: env.dispatchCount });
const sleep = ms => new Promise(ok => setTimeout(ok, ms));

async function waitFor(condition, budgetMs = 3_000) {
  const deadline = performance.now() + budgetMs;
  while (!condition()) {
    if (performance.now() > deadline) throw new Error(`condition not met within ${budgetMs} ms`);
    await sleep(10);
  }
}

// Labels a bearer without echoing it into the timeline.
function bearerLabel(header) {
  if (header === undefined || header === null) return "none";
  if (!header.startsWith("Bearer ")) return "malformed";
  const value = header.slice(7);
  if (value === READINESS_BEARER) return "readiness";
  if (value === OTHER_BEARER) return "other";
  return "unrecognized";
}

function connectionCode(error) {
  for (let e = error; e; e = e.cause) if (typeof e.code === "string") return e.code;
  return undefined;
}

async function freePort() {
  const server = createServer();
  await new Promise((ok, fail) => server.once("error", fail).listen(0, "127.0.0.1", ok));
  const { port } = server.address();
  await new Promise(ok => server.close(ok));
  return port;
}

const parseAddress = line => {
  const match = /^127\.0\.0\.1:([1-9][0-9]{0,4})$/.exec(line);
  if (!match) throw new Error("receiver announced a malformed address");
  return Number(match[1]);
};

// Node-side provider stand-in. One ordered timeline (env.events) records intercepts, the start command, inspections,
// readiness probes, reaps and stops. Faults are armed one shot at a time, and a readiness hold can pause every probe.
function provider(t, { native, events, profiles }) {
  const records = new Map();
  const children = [];
  const faults = [];
  let readinessGate = null;
  let inspectHold = null;
  const send = (status, body) => Response.json(body, { status });
  const allowedHosts = new Set([DISPATCH_HOST, STORE_HOST]);

  // Arms the next matching provider call. `op` is "intercept", "start" or "inspect". Modes: `refuse` (reply 500 with no
  // effect), `ambiguous` (the effect happens, but the reply is 500), `missing` (inspect finds nothing), `delayMs`.
  const arm = fault => faults.push(fault);
  const take = (op, host) => {
    const index = faults.findIndex(f => f.op === op && (f.host === undefined || f.host === host));
    return index < 0 ? null : faults.splice(index, 1)[0];
  };

  async function spawnReceiver(args, env, port) {
    const child = startBoundedChild(t, BIN, args, { env: { ...env } });
    children.push(child);
    let announced;
    try {
      announced = await child.announce(parseAddress, 10_000);
    } catch (error) {
      // The helper has already stopped the child. Confirm it, and let an unconfirmed stop fail the test.
      const outcome = await child.stop();
      events.push({ kind: "reap", confirmed: outcome.confirmed, during: "announce" });
      throw error;
    }
    if (announced !== port) {
      const outcome = await child.stop();
      events.push({ kind: "reap", confirmed: outcome.confirmed, during: "port" });
      throw new Error("receiver bound an unexpected port");
    }
    return child;
  }

  async function intercept(body) {
    const fault = take("intercept", body.host);
    events.push({ kind: "intercept", host: body.host, entrypoint: body.entrypoint });
    if (fault?.delayMs) await sleep(fault.delayMs);
    if (fault?.mode === "refuse") return send(500, { error: "refused" });
    return send(allowedHosts.has(body.host) ? 200 : 409, { ok: allowedHosts.has(body.host) });
  }

  async function start({ handle, options }) {
    const env = options?.env ?? {};
    const labels = options?.labels ?? {};
    const argv = options?.entrypoint;
    events.push({
      kind: "start", image: options?.image, enableInternet: options?.enableInternet, entrypoint: argv,
      envKeys: Object.keys(env).sort(), labelKeys: Object.keys(labels).sort(),
    });
    const digest = Array.isArray(argv) ? argv[3] : undefined;
    // An absent command is the image's own entrypoint. The stub tier accepts it; the native tier runs only the receiver.
    const exact = argv === undefined ? !native : (Array.isArray(argv) && argv.length === 4 &&
      argv[0] === RECEIVER_BINARY && argv[1] === "--authorized-handoff" && argv[2] === RECEIVER_PATH &&
      typeof digest === "string");
    const label = labels[LABEL];
    if (options?.image !== IMAGE || options.enableInternet !== false || !exact ||
        Object.keys(labels).length !== 1 || typeof label !== "string" || !UUID.test(label) ||
        records.has(handle)) {
      return send(409, { error: "unexpected start" });
    }
    const fault = take("start");
    const record = { running: false, image: options.image, labels: { ...labels }, port: null, child: null };
    records.set(handle, record);
    if (native) {
      const staged = profiles.get(digest);
      if (!staged || sha(staged.bytes) !== digest) return send(409, { error: "profile not staged" });
      let port = null;
      try {
        port = JSON.parse(staged.bytes.toString("utf8")).port;
      } catch {
        port = null; // a malformed profile: the receiver refuses it before it announces
      }
      try {
        record.child = await spawnReceiver(["--authorized-handoff", staged.file, digest], env, port);
      } catch {
        return send(500, { error: "receiver did not start" });
      }
      Object.assign(record, { port, args: ["--authorized-handoff", staged.file, digest], env: { ...env } });
    }
    if (fault?.delayMs) await sleep(fault.delayMs);
    // Once launched, the record is running even when the reply is an ambiguous failure.
    record.running = true;
    if (fault?.mode === "ambiguous" || fault?.mode === "refuse") return send(500, { error: "start unconfirmed" });
    return send(200, { ok: true });
  }

  async function inspect({ handle }) {
    const fault = take("inspect");
    const record = records.get(handle);
    const found = Boolean(record?.running) && !fault?.mode;
    events.push({ kind: "inspect", found });
    const count = events.filter(event => event.kind === "inspect").length;
    if (inspectHold?.at === count) await inspectHold.gate;
    if (!found) return send(404, { error: "not running" });
    return send(200, { image: record.image, labels: { ...record.labels } });
  }

  const routes = { "/intercept": intercept, "/start": start, "/inspect": inspect };

  // The PROVIDER binding: the owner's simulated Container API calls land here.
  async function binding(request) {
    const route = routes[new URL(request.url).pathname];
    if (!route) return send(404, { error: "not routed" });
    return route(await request.json());
  }

  // The CONTAINER_TCP binding: the verifier's port fetch. Only the readiness path of the running launch's own port is
  // forwarded, and every attempt is recorded before the network is awaited.
  async function tcp(request) {
    const handle = request.headers.get("x-axon-test-handle");
    const port = Number(request.headers.get("x-axon-test-tcp-port"));
    const url = new URL(request.url);
    const entry = {
      kind: "probe", port, method: request.method, path: url.pathname,
      bearer: bearerLabel(request.headers.get("authorization")), status: "attempted", bootId: undefined,
    };
    events.push(entry);
    const gate = readinessGate;
    if (gate) await gate;
    const record = records.get(handle);
    if (!record?.running || record.port !== port || request.method !== "POST" || url.pathname !== READINESS_PATH) {
      entry.status = "refused-by-adapter";
      return new Response("refused by test adapter", { status: 404 });
    }
    const headers = new Headers(request.headers);
    for (const name of ["x-axon-test-handle", "x-axon-test-tcp-port", "content-length", "host"]) headers.delete(name);
    try {
      const body = await request.text();
      const response = await fetch(`http://127.0.0.1:${port}${url.pathname}${url.search}`, {
        method: "POST", headers, body, redirect: "manual", signal: AbortSignal.timeout(3_000),
      });
      const bytes = Buffer.from(await response.arrayBuffer());
      entry.status = response.status;
      if (response.status === 200) entry.bootId = JSON.parse(bytes.toString("utf8")).boot_id;
      return new Response(bytes, { status: response.status, headers: response.headers });
    } catch (error) {
      entry.status = `transport-failure:${connectionCode(error) ?? "unknown"}`;
      return new Response("transport error", { status: 502 });
    }
  }

  async function stop(handle) {
    const record = records.get(handle);
    if (!record) return null;
    record.running = false;
    const outcome = record.child ? await record.child.stop() : { confirmed: true };
    events.push({ kind: "stop", confirmed: outcome.confirmed });
    return outcome;
  }

  // Replaces the process behind a launch with a new one on the same port and profile.
  async function respawn(handle) {
    const record = records.get(handle);
    const outcome = await stop(handle);
    if (!outcome.confirmed) throw new Error("replaced process was not confirmed stopped");
    record.child = await spawnReceiver(record.args, record.env, record.port);
    record.running = true;
    events.push({ kind: "respawn" });
  }

  // Test-only provider drift: the provider now reports other labels for this handle.
  function setLabels(handle, labels) {
    records.get(handle).labels = { ...labels };
  }

  // Holds the inspection with absolute index `at` (1-based, counted across the fixture), until the returned release runs.
  function holdInspectAt(at) {
    let open;
    inspectHold = { at, gate: new Promise(ok => { open = ok; }) };
    return () => {
      inspectHold = null;
      open();
    };
  }

  // Holds every readiness call before it reaches the receiver, until the returned release runs.
  function holdReadiness() {
    let open;
    readinessGate = new Promise(ok => { open = ok; });
    return () => {
      readinessGate = null;
      open();
    };
  }

  // Every process ever spawned must be confirmed stopped. Returns the outcomes for the assertions.
  // Every child is attempted, even after another one fails. Each failure or unconfirmed exit is kept, and any of them
  // makes the call reject with all of them.
  async function reapAll() {
    const failures = [];
    const outcomes = [];
    for (const child of children) {
      try {
        const outcome = await child.stop();
        if (outcome?.confirmed !== true) failures.push(new Error("child exit was not confirmed stopped"));
        outcomes.push(outcome);
      } catch (error) {
        failures.push(error);
      }
    }
    if (failures.length > 0) throw new AggregateError(failures, `${failures.length} child teardown failure(s)`);
    return outcomes;
  }

  return { binding, tcp, stop, respawn, setLabels, holdReadiness, holdInspectAt, reapAll, arm, children };
}

// Owner Worker: one ReceiverOwner Durable Object with a simulated Container handle, plus stub store and dispatch
// entrypoints. The start and probe logic is the real module's. The handle, env and exports are the simulation.
const OWNER_SOURCE = `
import { DurableObject } from "cloudflare:workers";
import { createCountReceiverLauncher } from "./count-receiver-startup.js";
import { startCountRoleContainer } from "./count-role-bootstrap.js";
export { CountEgress } from "./count-egress.js";
export { CountCoordinatorStoreEgress } from "./count-store-egress.js";

const IMAGE = ${JSON.stringify(IMAGE)};
const COORDINATOR = ${JSON.stringify(COORDINATOR)};

export class ReceiverOwner extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    // The launcher reads ownership live through this reader, and it never trusts a ctx snapshot.
    this.live = null; // the handle this owner currently holds
    this.launcher = createCountReceiverLauncher({ ...JSON.parse(env.LAUNCHER_OPTIONS), liveHandle: () => this.live });
    this.imageBase = IMAGE; // the image the next handles report, set by each start
  }

  // A simulated single-use Container handle. Each call is forwarded to the provider stand-in.
  handle() {
    const owner = this;
    const id = crypto.randomUUID();
    const names = new Map([
      [this.ctx.exports.CountEgress, "CountEgress"],
      [this.ctx.exports.CountCoordinatorStoreEgress, "CountCoordinatorStoreEgress"],
    ]);
    const post = (path, body) => owner.env.PROVIDER.fetch("http://provider" + path, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ handle: id, ...body }),
    });
    return {
      id,
      images: { base: owner.imageBase },
      running: false,
      async interceptOutboundHttp(host, entrypoint) {
        const reply = await post("/intercept", { host, entrypoint: names.get(entrypoint) ?? "wrong" });
        if (!reply.ok) throw new Error("registration refused");
      },
      async start(options) {
        const reply = await post("/start", { options });
        if (!reply.ok) throw new Error("start refused");
        this.running = true;
      },
      async inspect() {
        const reply = await post("/inspect", {});
        return reply.ok ? reply.json() : null;
      },
      getTcpPort(port) {
        return {
          fetch: (url, init = {}) => owner.env.CONTAINER_TCP.fetch(url, {
            ...init,
            headers: { ...init.headers, "x-axon-test-handle": id, "x-axon-test-tcp-port": String(port) },
          }),
        };
      },
    };
  }

  ctxFor(container) {
    return {
      container,
      exports: { ...this.ctx.exports },
      id: { name: COORDINATOR },
      blockConcurrencyWhile: this.ctx.blockConcurrencyWhile.bind(this.ctx),
    };
  }

  bindings(config) {
    return { ...config, COUNT_DISPATCH: this.env.COUNT_DISPATCH, COUNT_COORDINATOR_STORE: this.env.COUNT_COORDINATOR_STORE };
  }

  async fetch(request) {
    const op = await request.json();
    const env = this.bindings(op.config ?? {});
    if (op.op === "start") {
      this.imageBase = op.image ?? IMAGE;
      const container = this.handle();
      // A start is admitted only while the launcher is idle, so a refused start never changes the owner live handle.
      if (this.launcher.busy()) return Response.json({ ok: false, handle: container.id });
      this.live = container;
      try {
        const bootId = await this.launcher.start(this.ctxFor(container), env, op.launch);
        return Response.json({ ok: true, bootId, handle: container.id });
      } catch {
        return Response.json({ ok: false, handle: container.id });
      }
    }
    if (op.op === "probe") {
      if (!this.live) return Response.json({ bootId: null });
      return Response.json({ bootId: await this.launcher.probe(this.ctxFor(this.live), env) });
    }
    if (op.op === "swap") {
      this.live = this.handle(); // the owner now holds a different handle than the one it published
      return Response.json({ handle: this.live.id });
    }
    if (op.op === "raw") {
      const container = this.handle();
      try {
        await startCountRoleContainer(this.ctxFor(container), env, "coordinator", op.receiverEnv, op.options);
        return Response.json({ ok: true, handle: container.id });
      } catch {
        return Response.json({ ok: false, handle: container.id });
      }
    }
    if (op.op === "exotic") {
      // Caller values that are read more than once or are sparse. Each builds in the owner, not via JSON.
      const container = this.handle();
      const reads = { argv: 0, env: 0 };
      const valid = ["axon-orders-revenue", "--authorized-handoff", "/run/axon-count-receiver/profile.json", "d".repeat(64)];
      let options;
      let receiverEnv = { LEAF_ENDPOINTS: "http://127.0.0.1:9/leaf" };
      if (op.kind === "sparse-argv") {
        const argv = [...valid];
        delete argv[1];
        options = { entrypoint: argv };
      } else if (op.kind === "getter-argv") {
        options = { get entrypoint() { reads.argv += 1; return reads.argv === 1 ? valid : ["bad"]; } };
      } else if (op.kind === "getter-env") {
        receiverEnv = { get LEAF_ENDPOINTS() { reads.env += 1; return reads.env === 1 ? "http://127.0.0.1:9/leaf" : 7; } };
      }
      try {
        await startCountRoleContainer(this.ctxFor(container), env, "coordinator", receiverEnv, options);
        return Response.json({ ok: true, reads });
      } catch {
        return Response.json({ ok: false, reads });
      }
    }
    return new Response("unknown op", { status: 400 });
  }
}

export default {
  fetch(request, env) {
    return env.OWNER.getByName(request.headers.get("x-owner")).fetch(request);
  },
};
`;

const STUB_SOURCE = `import { WorkerEntrypoint } from "cloudflare:workers";
export class Dispatch extends WorkerEntrypoint { fetch(request) { return this.env.SPY.fetch(request); } }
export class CoordinatorStore extends WorkerEntrypoint { binding() { return null; } }
export default { fetch() { throw new Error("wrong entrypoint"); } };`;

async function owner(t, prov, dispatches, launcher) {
  const read = async name => ({
    type: "ESModule", path: name, contents: await readFile(new URL("../src/" + name, import.meta.url), "utf8"),
  });
  assert.equal(require("miniflare/package.json").version, "5.20261127.1-beta");
  assert.equal(require("workerd/package.json").version, "1.20261127.1");
  const common = { compatibilityDate: "2026-11-01" };
  const stub = entrypoint => ({ name: "stub", entrypoint });
  const mf = new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false },
    workers: [
      {
        ...common, name: "owner",
        modules: [
          { type: "ESModule", path: "main.js", contents: OWNER_SOURCE },
          ...await Promise.all([
            "count-receiver-startup.js", "count-role-bootstrap.js", "count-authority-env.js", "count-receiver-readiness.js", "lib.js",
            "count-egress.js", "count-store-egress.js", "count-receiver-supervisor.js",
          ].map(read)),
        ],
        durableObjects: { OWNER: { className: "ReceiverOwner", useSQLite: true } },
        bindings: { LAUNCHER_OPTIONS: JSON.stringify(launcher) },
        serviceBindings: {
          PROVIDER: prov.binding,
          CONTAINER_TCP: prov.tcp,
          COUNT_DISPATCH: stub("Dispatch"),
          COUNT_COORDINATOR_STORE: stub("CoordinatorStore"),
        },
      },
      {
        ...common, name: "stub", modules: true, script: STUB_SOURCE,
        serviceBindings: {
          // Any COUNT dispatch the owner's intercepts would forward is recorded here and refused.
          SPY: async request => {
            dispatches.push(new URL(request.url).pathname);
            return new Response("refused by test stub", { status: 503 });
          },
        },
      },
    ],
  }));
  t.after(() => mf.dispose());
  const name = randomUUID();
  const send = async op => (await mf.dispatchFetch("http://owner.test/", {
    method: "POST", headers: { "content-type": "application/json", "x-owner": name }, body: JSON.stringify(op),
  })).json();
  return {
    start: (launch, config = {}, image = IMAGE) => send({ op: "start", image, launch, config: { ...PINS, ...config } }),
    raw: (options, config = {}) => send({ op: "raw", options, receiverEnv: RAW_ENV, config: { ...PINS, ...config } }),
    probe: (config = {}) => send({ op: "probe", config: { ...PINS, ...config } }).then(reply => reply.bootId),
    swap: () => send({ op: "swap" }),
    exotic: kind => send({ op: "exotic", kind, config: PINS }),
  };
}

// One fixture per test. `launcher` sets the owner's budget and burned-id capacity, both test-only.
async function fixture(t, { native, launcher = {} }) {
  const dir = await mkdtemp(join(tmpdir(), "axon-count-receiver-startup-"));
  await chmod(dir, 0o700);
  t.after(() => rm(dir, { recursive: true, force: true }));
  const spy = await startDispatchSpy(t);
  const events = [];
  const profiles = new Map();
  const dispatches = [];
  const prov = provider(t, { native, events, profiles });
  t.after(() => prov.reapAll());
  const env = {
    dir, events, profiles, spy, prov, native,
    dispatchCount: () => dispatches.length + spy.total(),
    owner: null,
  };
  env.owner = await owner(t, prov, dispatches, launcher);
  if (native) {
    t.diagnostic(`receiver binary sha256 ${sha(await readFile(BIN))}`);
    await writeFile(join(dir, "guard.json"), await readFile(new URL("spend-guard.local.json", CONFIG_DIR)), { mode: 0o600 });
    await writeFile(join(dir, "pricing.json"), await readFile(new URL("pricing.json", CONFIG_DIR)), { mode: 0o600 });
  }
  return env;
}

function receiverEnvFor(env) {
  const tableUri = `r2://tables/${NAMESPACE}${tables(env.dir).manifestSha}/${"b".repeat(64)}/`;
  return {
    TABLES: `orders=${tableUri}`, OUTPUT_URI_PREFIX: `file://${env.dir}/`, CONTROL_BUCKET: "control",
    ENABLE_TEST_LOCAL_STORE: "1", CONTROL_LOCAL_STORE_ROOT: env.dir,
    LEAF_ENDPOINTS: env.spy.endpoints.leaf, NATIVE_ENDPOINTS: env.spy.endpoints.native,
    LEAF_SHARED_SECRET: "test-secret", COUNT_DISPATCH_HMAC_KEY: "a".repeat(64),
    PRICING_CONFIG: join(env.dir, "pricing.json"), SPEND_GUARD_CONFIG: join(env.dir, "guard.json"),
  };
}

// Mirrors orders-revenue/tests/support/mod.rs hosted_fixture() and the readiness block of tests/count_readiness.rs.
function tables(dir) {
  const fileHash = sha(Buffer.from("x"));
  const manifestJson = JSON.stringify([
    { byte_size: 1, path: "_delta_log/00000000000000000000.json", sha256: fileHash },
    { byte_size: 1, path: "a.parquet", sha256: fileHash },
  ]);
  return { manifestJson, manifestSha: sha(manifestJson), fileHash, dir };
}

// Writes one mode-0600 profile for `launchId` and `port` and stages it by digest for the start stand-in.
async function stageLaunch(env, { launchId = randomUUID(), port }) {
  const { manifestJson, manifestSha, fileHash } = tables(env.dir);
  const tableUri = `r2://tables/${NAMESPACE}${manifestSha}/${"b".repeat(64)}/`;
  const profile = {
    port,
    bearer_sha256: sha(QUERY_BEARER),
    source_directory: join(env.dir, "missing-source"),
    manifest_json: manifestJson,
    binding: {
      execution_id: "a".repeat(64),
      enforcement_owner: "owner",
      scope_id: "scope",
      policy_decision_id: "policy",
      resource: { connection_id: "connection", provider_namespace: "tables", provider_object_id: "fixture" },
      table_uri: tableUri,
      delta_version: 0,
      active_snapshot_sha256: sha(JSON.stringify([0, [["a.parquet", 1, fileHash]]])),
      manifest_sha256: manifestSha,
    },
    deadline_at_ms: Date.now() + 60_000,
    max_scan_bytes: MAX_MANIFEST + 3,
    max_arrow_ipc_bytes: 4096,
    hosted: {
      plan: "one_wasm_scan_one_native_count_reducer",
      planning_read_bytes: 2,
      output_root: `file://${env.dir}/`,
      control_bucket: "control",
    },
    readiness: { launch_id: launchId, bearer_sha256: sha(READINESS_BEARER) },
  };
  return stageBytes(env, Buffer.from(JSON.stringify(profile)), launchId, port, launchId);
}

async function stageBytes(env, bytes, launchId, port, tag) {
  const file = join(env.dir, `profile-${tag}.json`);
  await writeFile(file, bytes, { mode: 0o600 });
  const digest = sha(bytes);
  env.profiles.set(digest, { file, bytes });
  return {
    sha: digest,
    launch: {
      launchId,
      profileSha256: digest,
      readinessBearer: READINESS_BEARER,
      port,
      receiverEnv: receiverEnvFor(env),
    },
  };
}

// Direct HTTP to the receiver, outside Workerd, recorded in the timeline before the network is awaited.
async function probeDirect(env, port, { bearer = READINESS_BEARER, launchId, role = "coordinator" } = {}) {
  const authorization = bearer === undefined ? undefined : `Bearer ${bearer}`;
  const entry = {
    kind: "direct", port, path: READINESS_PATH, bearer: bearerLabel(authorization), role, status: "attempted",
    bootId: undefined,
  };
  env.events.push(entry);
  let response;
  try {
    response = await fetch(`http://127.0.0.1:${port}${READINESS_PATH}`, {
      method: "POST",
      redirect: "manual",
      signal: AbortSignal.timeout(3_000),
      headers: { ...(authorization ? { authorization } : {}), "content-type": "application/json" },
      body: JSON.stringify({ role, launch_id: launchId }),
    });
  } catch (error) {
    entry.status = `transport-failure:${connectionCode(error) ?? "unknown"}`;
    throw error;
  }
  const text = await response.text();
  entry.status = response.status;
  const json = response.status === 200 ? JSON.parse(text) : null;
  entry.bootId = json?.boot_id;
  return { status: response.status, cacheControl: response.headers.get("cache-control"), json };
}

// Invariants (handoff directory, dispatch counts) run around the action. Its own error is then rethrown.
async function checked(env, label, run) {
  const settled = await checkedAction(ctxOf(env), label, run);
  if ("error" in settled) throw settled.error;
  return settled.value;
}

const stubLaunch = (overrides = {}) => ({
  launchId: randomUUID(),
  profileSha256: STUB_SHA,
  readinessBearer: READINESS_BEARER,
  port: 8443,
  receiverEnv: { LEAF_ENDPOINTS: "http://127.0.0.1:9/leaf", NATIVE_ENDPOINTS: "http://127.0.0.1:9/native" },
  ...overrides,
});

// ---- Stub tier: always runs. -------------------------------------------------------------------------------------

test("stub: both intercepts register before one exact start, then readiness refuses a launch with no receiver",
  async t => {
    const env = await fixture(t, { native: false });
    const result = await env.owner.start(stubLaunch());
    assert.equal(result.ok, false, "a launch with no live receiver must not pin a boot");
    assert.deepEqual(kinds(env), ["intercept", "intercept", "start", "inspect", "probe"]);
    const [dispatch, store, start, , probe] = env.events;
    assert.deepEqual(dispatch, { kind: "intercept", host: DISPATCH_HOST, entrypoint: "CountEgress" });
    assert.deepEqual(store, { kind: "intercept", host: STORE_HOST, entrypoint: "CountCoordinatorStoreEgress" });
    assert.equal(start.image, IMAGE);
    assert.equal(start.enableInternet, false);
    assert.deepEqual(start.entrypoint, [RECEIVER_BINARY, "--authorized-handoff", RECEIVER_PATH, STUB_SHA]);
    assert.deepEqual(start.envKeys, ["COUNT_STAGING_ENABLED", "LEAF_ENDPOINTS", "NATIVE_ENDPOINTS"]);
    assert.deepEqual(start.labelKeys, [LABEL]);
    assert.equal(probe.status, "refused-by-adapter");
    assert.equal(env.dispatchCount(), 0);
    assert.equal(await env.owner.probe(), null, "a refused start leaves no published launch");
  });

test("stub: every invalid pin or launch input refuses before the first provider call", async t => {
  const env = await fixture(t, { native: false });
  const badImages = [
    "registry.invalid/axon-count-receiver:latest",
    "axon-count-receiver@sha256:" + "a".repeat(64), // no domain
    "registry.invalid//axon@sha256:" + "a".repeat(64), // empty path segment
    "registry.invalid/Axon@sha256:" + "a".repeat(64), // uppercase path
    "registry.invalid/-axon@sha256:" + "a".repeat(64), // separator at the edge
    "registry.invalid/a..b@sha256:" + "a".repeat(64), // doubled separator
    "registry.invalid/a/@sha256:" + "a".repeat(64), // trailing slash
    "registry.invalid/" + "a".repeat(260) + "@sha256:" + "a".repeat(64), // over the length limit
  ];
  const cases = {
    "startup flag off": { config: { COUNT_RECEIVER_STARTUP_ENABLED: null } },
    "startup flag not exactly 1": { config: { COUNT_RECEIVER_STARTUP_ENABLED: "true" } },
    "staging off": { config: { COUNT_STAGING_ENABLED: "0" } },
    "pin differs from the handle image": { config: { COUNT_RECEIVER_IMAGE: `registry.invalid/other@sha256:${"b".repeat(64)}` } },
    "configured profile pin differs": { config: { COUNT_RECEIVER_PROFILE_SHA256: "c".repeat(64) } },
    "readiness bearer passed as env": { launch: { receiverEnv: { LEAK: READINESS_BEARER } } },
    "proxy variable set": { launch: { receiverEnv: { https_proxy: "http://127.0.0.1:9" } } },
    "non-string env value": { launch: { receiverEnv: { PORT_HINT: 8443 } } },
    "launch id not a v4 UUID": { launch: { launchId: "not-a-uuid" } },
    "profile digest not lowercase hex": { launch: { profileSha256: "A".repeat(64) } },
    "readiness bearer not a digest": { launch: { readinessBearer: "not-a-digest" } },
    "readiness bearer missing": { launch: { readinessBearer: undefined } },
    "port zero": { launch: { port: 0 } },
    "port above 65535": { launch: { port: 65536 } },
    "extra launch field": { launch: { extra: true } },
  };
  for (const [name, { config = {}, launch = {} }] of Object.entries(cases)) {
    env.events.length = 0;
    const result = await env.owner.start(stubLaunch(launch), config);
    assert.equal(result.ok, false, name);
    assert.deepEqual(env.events, [], `${name}: a provider call was made`);
  }
  // A malformed image is refused by the pin itself: the handle reports the same malformed reference.
  for (const image of badImages) {
    env.events.length = 0;
    const result = await env.owner.start(stubLaunch(), { COUNT_RECEIVER_IMAGE: image }, image);
    assert.equal(result.ok, false, image);
    assert.deepEqual(env.events, [], `${image}: a provider call was made`);
  }
  assert.equal(env.dispatchCount(), 0);
});

test("stub: a refused input does not burn its launch id, so the same id starts after the pin is fixed", async t => {
  const env = await fixture(t, { native: false });
  const launch = stubLaunch();
  assert.equal((await env.owner.start(launch, { COUNT_RECEIVER_STARTUP_ENABLED: null })).ok, false);
  assert.deepEqual(env.events, [], "the refused pin reached a provider");
  env.events.length = 0;
  assert.equal((await env.owner.start(launch)).ok, false, "readiness refuses the stub, as expected");
  assert.equal(kinds(env)[0], "intercept", "the fixed pin reached the provider");
});

test("stub: only a present entrypoint option is validated, and an absent one keeps the image's own command",
  async t => {
    const env = await fixture(t, { native: false });
    const malformed = [
      null,
      "entrypoint",
      { entrypoint: [] },
      { entrypoint: ["x"], extra: 1 },
      { entrypoint: [1] },
      { entrypoint: ["x".repeat(513)] },
      { entrypoint: Array(17).fill("x") },
      { entrypoint: ["a\u0000b"] },
    ];
    for (const options of malformed) {
      env.events.length = 0;
      const result = await env.owner.raw(options);
      assert.equal(result.ok, false, JSON.stringify(options));
      assert.deepEqual(env.events, [], `${JSON.stringify(options)}: a provider call was made`);
    }
    env.events.length = 0;
    const plain = await env.owner.raw(undefined);
    assert.equal(plain.ok, true);
    assert.deepEqual(kinds(env), ["intercept", "intercept", "start"]);
    assert.equal(env.events[2].entrypoint, undefined, "no entrypoint option means no command override");
  });

test("stub: caller values are read once, so a sparse argv or a getter cannot change the started command", async t => {
  const env = await fixture(t, { native: false });
  env.events.length = 0;
  const sparse = await env.owner.exotic("sparse-argv");
  assert.equal(sparse.ok, false, "a sparse argv must refuse");
  assert.deepEqual(env.events, [], "a sparse argv reached a provider");

  const argv = await env.owner.exotic("getter-argv");
  assert.equal(argv.ok, true);
  assert.equal(argv.reads.argv, 1, "the entrypoint getter was read more than once");
  const started = env.events.find(event => event.kind === "start");
  assert.deepEqual(started.entrypoint, [RECEIVER_BINARY, "--authorized-handoff", RECEIVER_PATH, "d".repeat(64)],
    "the started command is not the first read");

  env.events.length = 0;
  const receiverEnv = await env.owner.exotic("getter-env");
  assert.equal(receiverEnv.ok, true);
  assert.equal(receiverEnv.reads.env, 1, "the env getter was read more than once");
  assert.deepEqual(env.events.find(event => event.kind === "start").envKeys, ["COUNT_STAGING_ENABLED", "LEAF_ENDPOINTS"]);
});

test("stub: a second start is refused, with no effect, while a readiness check is in flight", async t => {
  const env = await fixture(t, { native: false });
  const release = env.prov.holdReadiness();
  const pendingA = env.owner.start(stubLaunch());
  await waitFor(() => env.events.some(event => event.kind === "probe"));
  assert.equal(await env.owner.probe(), null, "a probe answered during an unvalidated startup");
  const mark = env.events.length;
  const second = await env.owner.start(stubLaunch());
  assert.equal(second.ok, false);
  assert.equal(env.events.length, mark, "a busy start reached a provider");
  release();
  assert.equal((await pendingA).ok, false, "the stub receiver cannot ready");
  assert.equal(await env.owner.probe(), null);
});

test("stub: a budget expiry during an intercept stops every later provider effect", async t => {
  const env = await fixture(t, { native: false, launcher: { budgetMs: 300 } });
  env.prov.arm({ op: "intercept", delayMs: 800 });
  assert.equal((await env.owner.start(stubLaunch())).ok, false);
  assert.deepEqual(kinds(env), ["intercept"], "a provider call ran after the budget expired");
});

test("stub: a start whose reply arrives after the budget is refused, and nothing after it runs", async t => {
  const env = await fixture(t, { native: false, launcher: { budgetMs: 300 } });
  env.prov.arm({ op: "start", delayMs: 800 });
  assert.equal((await env.owner.start(stubLaunch())).ok, false);
  assert.deepEqual(kinds(env), ["intercept", "intercept", "start"], "a provider call ran after the start expired");
  env.events.length = 0;
  assert.equal((await env.owner.start(stubLaunch())).ok, false, "the readiness check still refuses");
  assert.equal(kinds(env)[0], "intercept", "the attempt did not release after the late reply settled");
});

test("stub: a same-launch restart is refused with zero provider calls after a refused readiness", async t => {
  const env = await fixture(t, { native: false });
  const launch = stubLaunch();
  assert.equal((await env.owner.start(launch)).ok, false, "readiness refuses the stub");
  env.events.length = 0;
  assert.equal((await env.owner.start(launch)).ok, false, "a same-launch restart must not be pinned");
  assert.deepEqual(env.events, [], "a burned launch id reached a provider");
});

test("stub: an ambiguous start burns its launch id, so a fresh handle cannot reopen it", async t => {
  const env = await fixture(t, { native: false });
  const launch = stubLaunch();
  env.prov.arm({ op: "start", mode: "ambiguous" });
  assert.equal((await env.owner.start(launch)).ok, false, "an ambiguous start must not pin");
  env.events.length = 0;
  assert.equal((await env.owner.start(launch)).ok, false);
  assert.deepEqual(env.events, [], "a burned launch id reached a provider with a fresh handle");
  assert.equal((await env.owner.start(stubLaunch())).ok, false, "a fresh launch id is still admitted");
  assert.ok(env.events.some(event => event.kind === "intercept"));
});

test("stub: an ambiguous registration and an inspection failure each burn their launch id", async t => {
  const env = await fixture(t, { native: false });
  const registration = stubLaunch();
  env.prov.arm({ op: "intercept", host: STORE_HOST, mode: "refuse" });
  assert.equal((await env.owner.start(registration)).ok, false);
  env.events.length = 0;
  assert.equal((await env.owner.start(registration)).ok, false);
  assert.deepEqual(env.events, [], "a lost registration was reopened");

  const inspection = stubLaunch();
  env.prov.arm({ op: "inspect", mode: "missing" });
  assert.equal((await env.owner.start(inspection)).ok, false);
  env.events.length = 0;
  assert.equal((await env.owner.start(inspection)).ok, false);
  assert.deepEqual(env.events, [], "a failed inspection was reopened");
});

test("stub: burned launch ids fail closed at capacity without any provider effect", async t => {
  const env = await fixture(t, { native: false, launcher: { maxBurned: 2 } });
  assert.equal((await env.owner.start(stubLaunch())).ok, false);
  assert.equal((await env.owner.start(stubLaunch())).ok, false);
  env.events.length = 0;
  assert.equal((await env.owner.start(stubLaunch())).ok, false);
  assert.deepEqual(env.events, [], "a start past the burn capacity reached a provider");
});

// ---- Native tier: needs AXON_ORDERS_REVENUE_TEST_BIN. ------------------------------------------------------------

test("native: the exact receiver command starts after both intercepts, and its pinned boot answers for this launch only",
  { skip: SKIP }, async t => {
    const env = await fixture(t, { native: true });
    const port = await freePort();
    const first = await stageLaunch(env, { port });
    const baseline = await snapshot(env.dir);
    const started = await env.owner.start(first.launch);
    assert.equal(started.ok, true, "startup refused");
    assert.match(started.bootId, UUID);
    // The first startup may create exactly the receiver's private control directory (as in the #272 receiver test).
    assert.deepEqual(await snapshot(env.dir), { ...baseline, "control/": "dir" }, "startup changed more than control/");
    assert.deepEqual(kinds(env), ["intercept", "intercept", "start", "inspect", "probe", "inspect"]);
    const [dispatch, store, start, , probe] = env.events;
    assert.deepEqual(dispatch, { kind: "intercept", host: DISPATCH_HOST, entrypoint: "CountEgress" });
    assert.deepEqual(store, { kind: "intercept", host: STORE_HOST, entrypoint: "CountCoordinatorStoreEgress" });
    assert.deepEqual(start.entrypoint, [RECEIVER_BINARY, "--authorized-handoff", RECEIVER_PATH, first.sha]);
    assert.equal(start.enableInternet, false);
    assert.deepEqual(start.envKeys, [...Object.keys(first.launch.receiverEnv), "COUNT_STAGING_ENABLED"].sort());
    assert.deepEqual(start.labelKeys, [LABEL]);
    assert.equal(probe.status, 200);
    assert.equal(probe.bootId, started.bootId, "the verifier pinned the receiver's own boot");

    const direct = await checked(env, "the direct readiness probe", () =>
      probeDirect(env, port, { launchId: first.launch.launchId }));
    assert.equal(direct.status, 200);
    assert.equal(direct.cacheControl, "no-store");
    assert.equal(direct.json.boot_id, started.bootId);
    assert.equal(direct.json.launch.launch_id, first.launch.launchId);
    assert.equal(direct.json.profile_sha256, first.sha);
    assert.equal(await checked(env, "the owner's pinned probe", () => env.owner.probe()), started.bootId);

    assert.equal(env.dispatchCount(), 0, "startup or readiness dispatched COUNT work");
    const timeline = JSON.stringify(env.events);
    assert.ok(!timeline.includes(READINESS_BEARER), "the readiness bearer reached the timeline");
    assert.ok(!timeline.includes("test-secret"), "a receiver env value reached the timeline");
    assert.equal((await env.prov.stop(started.handle)).confirmed, true);
  });

test("native: pinned readiness probes touch only the readiness path and leave the handoff directory unchanged",
  { skip: SKIP }, async t => {
    const env = await fixture(t, { native: true });
    const first = await stageLaunch(env, { port: await freePort() });
    const started = await env.owner.start(first.launch);
    assert.equal(started.ok, true, "startup refused");
    for (let i = 1; i <= 3; i += 1) {
      assert.equal(await checked(env, `pinned probe ${i}`, () => env.owner.probe()), started.bootId);
    }
    const probes = env.events.filter(event => event.kind === "probe");
    assert.equal(probes.length, 4, "one verification plus three pinned probes");
    assert.ok(probes.every(probe => probe.path === READINESS_PATH && probe.status === 200), "a probe left readiness");
    assert.ok(!env.events.some(event => event.path === "/private/v1/authorized-count"), "the query path was reached");
    assert.equal(env.dispatchCount(), 0);
    await env.prov.stop(started.handle);
  });

test("native: a wrong launch id draws the receiver's own scope refusal (403), not a transport failure",
  { skip: SKIP }, async t => {
    const env = await fixture(t, { native: true });
    const staged = await stageLaunch(env, { port: await freePort() });
    const refused = await env.owner.start({ ...staged.launch, launchId: randomUUID() });
    assert.equal(refused.ok, false);
    const probes = env.events.filter(event => event.kind === "probe");
    assert.equal(probes.length, 1, "the receiver was contacted once");
    assert.equal(probes[0].status, 403, "expected the receiver's scope mismatch");
    assert.equal(probes[0].bootId, undefined);
    assert.equal(await env.owner.probe(), null);
    assert.equal(env.dispatchCount(), 0);
  });

test("native: a same-launch restart is refused with zero provider calls, after its first process was stopped",
  { skip: SKIP }, async t => {
    const env = await fixture(t, { native: true });
    const staged = await stageLaunch(env, { port: await freePort() });
    const first = await env.owner.start(staged.launch);
    assert.equal(first.ok, true, "first startup refused");
    assert.equal((await env.prov.stop(first.handle)).confirmed, true);

    env.events.length = 0;
    // Same launch id and profile. The id is burned by the first start, so the launcher refuses before any provider call.
    const restart = await env.owner.start(staged.launch);
    assert.equal(restart.ok, false, "a same-launch restart must not be pinned");
    assert.deepEqual(env.events, [], "a burned launch id reached a provider");
    assert.equal(await env.owner.probe(), null);
    assert.equal(env.dispatchCount(), 0);
  });

test("native: a retired launch id is refused with no provider effect, even on a fresh handle", { skip: SKIP }, async t => {
  const env = await fixture(t, { native: true });
  const old = await stageLaunch(env, { port: await freePort() });
  const first = await env.owner.start(old.launch);
  assert.equal(first.ok, true, "first startup refused");
  assert.equal((await env.prov.stop(first.handle)).confirmed, true);

  const next = await stageLaunch(env, { port: await freePort() });
  const second = await env.owner.start(next.launch);
  assert.equal(second.ok, true, "the newer launch must pin");
  assert.notEqual(second.bootId, first.bootId);

  env.events.length = 0;
  const stale = await env.owner.start(old.launch); // the burned launch id, with its own profile
  assert.equal(stale.ok, false, "a burned launch must not be pinned again");
  assert.deepEqual(env.events, [], "the burned launch reached a provider");
  assert.equal(await env.owner.probe(), null, "a refused start closes the published launch");
  assert.equal(env.dispatchCount(), 0);
  assert.equal((await env.prov.stop(second.handle)).confirmed, true);
});

test("native: a start during an unvalidated startup is refused, and the first launch pins once validated",
  { skip: SKIP }, async t => {
    const env = await fixture(t, { native: true });
    const a = await stageLaunch(env, { port: await freePort() });
    const b = await stageLaunch(env, { port: await freePort() });
    const release = env.prov.holdReadiness();
    const pendingA = env.owner.start(a.launch);
    await waitFor(() => env.events.some(event => event.kind === "probe"));
    assert.equal(await env.owner.probe(), null, "a probe answered before the boot was validated");
    const mark = env.events.length;
    assert.equal((await env.owner.start(b.launch)).ok, false, "a second start was admitted");
    assert.equal(env.events.length, mark, "the refused start reached a provider");
    release();
    const first = await pendingA;
    assert.equal(first.ok, true, "the first launch must pin after its boot is validated");
    assert.equal(await env.owner.probe(), first.bootId);
    await env.prov.reapAll();
  });

test("native: an expired attempt is refused even when its readiness answer arrives late, and it never publishes",
  { skip: SKIP }, async t => {
    const env = await fixture(t, { native: true, launcher: { budgetMs: 400 } });
    const staged = await stageLaunch(env, { port: await freePort() });
    const release = env.prov.holdReadiness();
    const pending = env.owner.start(staged.launch);
    await waitFor(() => env.events.some(event => event.kind === "probe"));
    await sleep(600); // the budget passes while the readiness answer is held
    const inspectsBefore = env.events.filter(event => event.kind === "inspect").length;
    release();
    assert.equal((await pending).ok, false, "an expired attempt must refuse");
    assert.equal(env.events.filter(event => event.kind === "inspect").length, inspectsBefore,
      "a provider inspection ran after the budget expired");
    assert.equal(await env.owner.probe(), null, "an expired attempt published");
    await env.prov.reapAll();
  });

test("native: a launch whose provider report changes is closed at the next probe, with no readiness contact",
  { skip: SKIP }, async t => {
    const env = await fixture(t, { native: true });
    const staged = await stageLaunch(env, { port: await freePort() });
    const started = await env.owner.start(staged.launch);
    assert.equal(started.ok, true, "startup refused");
    env.prov.setLabels(started.handle, { [LABEL]: "another-claim" });
    const probesBefore = env.events.filter(event => event.kind === "probe").length;
    assert.equal(await env.owner.probe(), null, "a drifted provider report answered a probe");
    assert.equal(env.events.filter(event => event.kind === "probe").length, probesBefore, "readiness was contacted");
    assert.equal(await env.owner.probe(), null, "a closed launch answered a later probe");
    await env.prov.reapAll();
  });

test("native: the owner's handle changing after publication closes the launch before any readiness contact",
  { skip: SKIP }, async t => {
    const env = await fixture(t, { native: true });
    const staged = await stageLaunch(env, { port: await freePort() });
    const started = await env.owner.start(staged.launch);
    assert.equal(started.ok, true, "startup refused");
    await env.owner.swap();
    const probesBefore = env.events.filter(event => event.kind === "probe").length;
    assert.equal(await env.owner.probe(), null, "a probe answered for a handle the owner no longer holds");
    assert.equal(env.events.filter(event => event.kind === "probe").length, probesBefore, "readiness was contacted");
    assert.equal(await env.owner.probe(), null);
    await env.prov.reapAll();
  });

test("native: a same-port replacement process is refused by the pinned boot and never becomes the pin",
  { skip: SKIP }, async t => {
    const env = await fixture(t, { native: true });
    const staged = await stageLaunch(env, { port: await freePort() });
    const started = await env.owner.start(staged.launch);
    assert.equal(started.ok, true, "startup refused");
    await env.prov.respawn(started.handle);
    assert.equal(await env.owner.probe(), null, "a replaced process answered for the pinned launch");
    const last = env.events.filter(event => event.kind === "probe").at(-1);
    assert.equal(last.status, 200, "the replacement must be reached, then refused");
    assert.notEqual(last.bootId, started.bootId, "the replacement reported the pinned boot");
    assert.equal(await env.owner.probe(), null, "the replacement boot became the pin");
    await env.prov.reapAll();
  });

test("native: an announcement failure is reaped, and the attempt refuses with no inspection", { skip: SKIP }, async t => {
  const env = await fixture(t, { native: true });
  const port = await freePort();
  const garbage = Buffer.from("{ not a profile");
  const staged = await stageBytes(env, garbage, randomUUID(), port, "garbage");
  const result = await env.owner.start(staged.launch);
  assert.equal(result.ok, false, "a receiver that never announces must refuse");
  assert.ok(!env.events.some(event => event.kind === "inspect"), "an inspection ran after the announcement failed");
  const reaped = env.events.filter(event => event.kind === "reap");
  assert.equal(reaped.length, 1, "the failed announcement was not reaped");
  assert.equal(reaped[0].confirmed, true, "the failed receiver's exit was not confirmed");
  const outcomes = await env.prov.reapAll();
  assert.ok(outcomes.length >= 1 && outcomes.every(outcome => outcome.confirmed === true), "a process was left running");
});

test("stub: a teardown failure is reported, and the other child is still stopped", async t => {
  const env = await fixture(t, { native: false });
  const real = startBoundedChild(t, process.execPath, ["-e", "setInterval(() => {}, 1000)"], { env: {} });
  const injected = { stop: async () => { throw new Error("injected stop failure"); } };
  env.prov.children.push(injected, real);
  await assert.rejects(env.prov.reapAll(), error => {
    assert.ok(error instanceof AggregateError, "teardown failures must aggregate");
    assert.ok(error.errors.some(cause => /injected stop failure/.test(cause.message)), "the injected failure was dropped");
    return true;
  });
  assert.ok(real.exitStatus() !== undefined, "the other child was not stopped after an earlier failure");
  // The injected handle is not a real process; remove it so the fixture's own teardown sees only confirmed children.
  env.prov.children.splice(env.prov.children.indexOf(injected), 1);
});

test("native: an owner swap while readiness is held refuses the start, and no reply is published", { skip: SKIP },
  async t => {
    const env = await fixture(t, { native: true });
    const staged = await stageLaunch(env, { port: await freePort() });
    const release = env.prov.holdReadiness();
    const pending = env.owner.start(staged.launch);
    await waitFor(() => env.events.some(event => event.kind === "probe"));
    const mark = env.events.length;
    await env.owner.swap();
    release();
    const first = await pending;
    assert.equal(first.ok, false, "a swapped owner must not publish");
    assert.equal(env.events.slice(mark).some(event => event.kind === "inspect"), false, "an inspection ran after the swap");
    assert.equal(await env.owner.probe(), null, "a reply held across the swap was published");
    await env.prov.reapAll();
  });

test("native: an owner swap while the final inspection is held refuses the start, and readiness is not reopened",
  { skip: SKIP }, async t => {
    const env = await fixture(t, { native: true });
    const staged = await stageLaunch(env, { port: await freePort() });
    const release = env.prov.holdInspectAt(2); // 1 = before readiness, 2 = after the boot is validated
    const pending = env.owner.start(staged.launch);
    await waitFor(() => env.events.filter(event => event.kind === "inspect").length === 2);
    const mark = env.events.length;
    await env.owner.swap();
    release();
    const first = await pending;
    assert.equal(first.ok, false, "a swap during the final inspection must refuse");
    assert.equal(env.events.slice(mark).some(event => event.kind === "probe"), false, "readiness was reopened after the swap");
    assert.equal(await env.owner.probe(), null);
    await env.prov.reapAll();
  });

test("native: an owner swap while a probe's inspection is held closes the launch, with no readiness after the swap",
  { skip: SKIP }, async t => {
    const env = await fixture(t, { native: true });
    const staged = await stageLaunch(env, { port: await freePort() });
    const started = await env.owner.start(staged.launch);
    assert.equal(started.ok, true, "startup refused");
    const inspections = env.events.filter(event => event.kind === "inspect").length;
    const release = env.prov.holdInspectAt(inspections + 1);
    const pending = env.owner.probe();
    await waitFor(() => env.events.filter(event => event.kind === "inspect").length === inspections + 1);
    const mark = env.events.length;
    await env.owner.swap();
    release();
    assert.equal(await pending, null, "a probe must refuse after the owner swapped");
    assert.equal(env.events.slice(mark).some(event => event.kind === "probe"), false, "readiness ran after the swap");
    assert.equal(await env.owner.probe(), null, "the closed launch must stay closed");
    await env.prov.reapAll();
  });
