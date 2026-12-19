// Opt-in COUNT receiver startup (src/count-receiver-startup.js), exercised in pinned Workerd through the real role
// registration, the real launch inspection and the real readiness verifier. Two tiers:
// - Stub tier (always runs): the provider stand-in records the start command and launches nothing. It proves
//   registration order, the exact start command and env keys, refusals before any effect, that the start command is
//   unchanged when no entrypoint is given, and that readiness refuses a launch with no live receiver.
// - Native tier (needs AXON_ORDERS_REVENUE_TEST_BIN; refused, not skipped, under GitHub Actions): the stand-in launches
//   the exact checkout binary with the start command's argv and env, so the real receiver answers the probe.
//
// Provider stand-in, both tiers. The Container API (interceptOutboundHttp, start, inspect, getTcpPort) is simulated
// inside the owner Durable Object, and every call is recorded in one ordered timeline by a Node-side stand-in. The
// start stand-in checks the exact command and the staged profile digest, then mounts the staged profile at the
// command's path on the host and runs the receiver binary with the start env. The stand-in never prints env values.
// It proves nothing about Cloudflare Containers, DNS, interception or network namespaces.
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
const QUERY_PATH = "/private/v1/authorized-count";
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

// Node-side provider stand-in. One ordered timeline (env.events) records intercepts, the start command, inspections,
// readiness probes and stops. Env values are never recorded, only their keys.
function provider(t, { native, events, profiles }) {
  const records = new Map();
  const send = (status, body) => Response.json(body, { status });
  const allowedHosts = new Set([DISPATCH_HOST, STORE_HOST]);

  async function intercept(body) {
    events.push({ kind: "intercept", host: body.host, entrypoint: body.entrypoint });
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
    // An absent command is the image's own entrypoint. The stub tier accepts it; the native tier can run only the receiver.
    const exact = argv === undefined ? !native : (Array.isArray(argv) && argv.length === 4 &&
      argv[0] === RECEIVER_BINARY && argv[1] === "--authorized-handoff" && argv[2] === RECEIVER_PATH &&
      typeof digest === "string");
    const label = labels[LABEL];
    if (options?.image !== IMAGE || options.enableInternet !== false || !exact ||
        Object.keys(labels).length !== 1 || typeof label !== "string" || !UUID.test(label) ||
        records.has(handle)) {
      return send(409, { error: "unexpected start" });
    }
    const record = { running: false, image: options.image, labels: { ...labels }, port: null, child: null };
    records.set(handle, record);
    if (!native) {
      record.running = true;
      return send(200, { ok: true });
    }
    // Stand-in mount: the staged profile must have exactly the digest the start command names.
    const staged = profiles.get(digest);
    if (!staged || sha(staged.bytes) !== digest) return send(409, { error: "profile not staged" });
    const port = JSON.parse(staged.bytes.toString("utf8")).port;
    const child = startBoundedChild(t, BIN, ["--authorized-handoff", staged.file, digest], { env: { ...env } });
    let announced;
    try {
      announced = await child.announce(line => {
        const match = /^127\.0\.0\.1:([1-9][0-9]{0,4})$/.exec(line);
        if (!match) throw new Error("receiver announced a malformed address");
        return Number(match[1]);
      }, 10_000);
    } catch {
      return send(500, { error: "receiver did not start" });
    }
    if (announced !== port) {
      await child.stop();
      return send(500, { error: "receiver bound an unexpected port" });
    }
    Object.assign(record, { child, port, running: true });
    return send(200, { ok: true });
  }

  async function inspect({ handle }) {
    const record = records.get(handle);
    if (!record?.running) return send(404, { error: "not running" });
    events.push({ kind: "inspect" });
    return send(200, { image: record.image, labels: { ...record.labels } });
  }

  const routes = { "/intercept": intercept, "/start": start, "/inspect": inspect };

  // The PROVIDER binding: the owner's simulated Container API calls land here.
  async function binding(request) {
    const route = routes[new URL(request.url).pathname];
    if (!route) return send(404, { error: "not routed" });
    return route(await request.json());
  }

  // The CONTAINER_TCP binding: the verifier's port.fetch lands here. Only the readiness path of the running
  // launch's own port is forwarded, and every attempt is recorded before the network is awaited.
  async function tcp(request) {
    const handle = request.headers.get("x-axon-test-handle");
    const port = Number(request.headers.get("x-axon-test-tcp-port"));
    const url = new URL(request.url);
    const entry = {
      kind: "probe", port, method: request.method, path: url.pathname,
      bearer: bearerLabel(request.headers.get("authorization")), status: "attempted", bootId: undefined,
    };
    events.push(entry);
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

  // Test-side stop. A stopped launch refuses readiness and inspection from then on.
  async function stop(handle) {
    const record = records.get(handle);
    if (!record) return null;
    record.running = false;
    const outcome = record.child ? await record.child.stop() : { confirmed: true };
    events.push({ kind: "stop", confirmed: outcome.confirmed });
    return outcome;
  }

  async function stopAll() {
    for (const handle of records.keys()) await stop(handle);
  }

  return { binding, tcp, stop, stopAll };
}

// Owner Worker: one ReceiverOwner Durable Object with the simulated handle, plus stub store and dispatch entrypoints.
// The start and probe logic is the real module's; the handle is the simulated Container API.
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
    this.launcher = createCountReceiverLauncher();
  }

  // A simulated single-use Container handle. Each call is forwarded to the provider stand-in.
  handle(names) {
    const owner = this;
    const id = crypto.randomUUID();
    const post = (path, body) => owner.env.PROVIDER.fetch("http://provider" + path, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ handle: id, ...body }),
    });
    return {
      id,
      images: { base: IMAGE },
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

  ctxFor() {
    const exports = { ...this.ctx.exports };
    const names = new Map([
      [exports.CountEgress, "CountEgress"],
      [exports.CountCoordinatorStoreEgress, "CountCoordinatorStoreEgress"],
    ]);
    const container = this.handle(names);
    return {
      container, exports, id: { name: COORDINATOR },
      blockConcurrencyWhile: this.ctx.blockConcurrencyWhile.bind(this.ctx),
    };
  }

  bindings(config) {
    return { ...config, COUNT_DISPATCH: this.env.COUNT_DISPATCH, COUNT_COORDINATOR_STORE: this.env.COUNT_COORDINATOR_STORE };
  }

  async fetch(request) {
    const op = await request.json();
    const ctx = this.ctxFor();
    const env = this.bindings(op.config ?? {});
    if (op.op === "start") {
      try {
        const bootId = await this.launcher.start(ctx, env, op.launch);
        return Response.json({ ok: true, bootId, handle: ctx.container.id });
      } catch {
        return Response.json({ ok: false, handle: ctx.container.id });
      }
    }
    if (op.op === "raw") {
      try {
        await startCountRoleContainer(ctx, env, "coordinator", op.receiverEnv, op.options);
        return Response.json({ ok: true, handle: ctx.container.id });
      } catch {
        return Response.json({ ok: false, handle: ctx.container.id });
      }
    }
    if (op.op === "probe") return Response.json({ bootId: await this.launcher.probe() });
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

async function owner(t, prov, dispatches) {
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
            "count-receiver-startup.js", "count-role-bootstrap.js", "count-receiver-readiness.js", "lib.js",
            "count-egress.js", "count-store-egress.js",
          ].map(read)),
        ],
        durableObjects: { OWNER: { className: "ReceiverOwner", useSQLite: true } },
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
    start: (launch, config = {}) => send({ op: "start", launch, config: { ...PINS, ...config } }),
    raw: (options, config = {}) => send({ op: "raw", options, receiverEnv: RAW_ENV, config: { ...PINS, ...config } }),
    probe: async () => (await send({ op: "probe" })).bootId,
  };
}

async function fixture(t, { native }) {
  const dir = await mkdtemp(join(tmpdir(), "axon-count-receiver-startup-"));
  await chmod(dir, 0o700);
  t.after(() => rm(dir, { recursive: true, force: true }));
  const spy = await startDispatchSpy(t);
  const events = [];
  const profiles = new Map();
  const dispatches = [];
  const prov = provider(t, { native, events, profiles });
  t.after(() => prov.stopAll());
  const env = {
    dir, events, profiles, spy, prov,
    dispatchCount: () => dispatches.length + spy.total(),
    owner: null,
  };
  env.owner = await owner(t, prov, dispatches);
  if (native) {
    await writeFile(join(dir, "guard.json"), await readFile(new URL("spend-guard.local.json", CONFIG_DIR)), { mode: 0o600 });
    await writeFile(join(dir, "pricing.json"), await readFile(new URL("pricing.json", CONFIG_DIR)), { mode: 0o600 });
  }
  return env;
}

// Receiver env as the start command carries it. Dispatch and leaf endpoints are counting spies.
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

// Writes one mode-0600 profile for `launchId` and `port`, then stages it for the start stand-in by its digest.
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
  const bytes = Buffer.from(JSON.stringify(profile));
  const file = join(env.dir, `profile-${launchId}.json`);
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
  return {
    status: response.status,
    cacheControl: response.headers.get("cache-control"),
    json,
  };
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
    assert.equal(await env.owner.probe(), null, "a refused start leaves no live claim");
  });

test("stub: every invalid pin or launch input refuses before the first provider call", async t => {
  const env = await fixture(t, { native: false });
  const cases = {
    "startup flag off": { config: { COUNT_RECEIVER_STARTUP_ENABLED: null } },
    "startup flag not exactly 1": { config: { COUNT_RECEIVER_STARTUP_ENABLED: "true" } },
    "staging off": { config: { COUNT_STAGING_ENABLED: "0" } },
    "unpinned image tag": { config: { COUNT_RECEIVER_IMAGE: "registry.invalid/axon-count-receiver:latest" } },
    "pin differs from the handle image": { config: { COUNT_RECEIVER_IMAGE: `registry.invalid/other@sha256:${"b".repeat(64)}` } },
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
  assert.equal(env.dispatchCount(), 0);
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
    assert.deepEqual(kinds(env), ["intercept", "intercept", "start", "inspect", "probe"]);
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
    assert.ok(!env.events.some(event => event.path === QUERY_PATH), "the query path was reached");
    assert.equal(env.dispatchCount(), 0);
    await env.prov.stop(started.handle);
  });

test("native: a launch whose id differs from the receiver's profile is refused by readiness",
  { skip: SKIP }, async t => {
    const env = await fixture(t, { native: true });
    const staged = await stageLaunch(env, { port: await freePort() });
    const refused = await env.owner.start({ ...staged.launch, launchId: randomUUID() });
    assert.equal(refused.ok, false);
    const probes = env.events.filter(event => event.kind === "probe");
    assert.equal(probes.length, 1, "the receiver was contacted once");
    assert.notEqual(probes[0].status, 200);
    assert.equal(probes[0].bootId, undefined);
    assert.equal(await env.owner.probe(), null);
    assert.equal(env.dispatchCount(), 0);
  });

test("native: a same-launch replacement process is refused before any probe", { skip: SKIP }, async t => {
  const env = await fixture(t, { native: true });
  const staged = await stageLaunch(env, { port: await freePort() });
  const first = await env.owner.start(staged.launch);
  assert.equal(first.ok, true, "first startup refused");
  assert.equal(await env.prov.stop(first.handle).then(outcome => outcome.confirmed), true);

  env.events.length = 0;
  const replacement = await env.owner.start(staged.launch); // same launch id and profile, a new process
  assert.equal(replacement.ok, false, "a replacement must not be pinned");
  assert.deepEqual(kinds(env), ["intercept", "intercept", "start", "inspect"],
    "the replacement was probed, but a same-launch replacement must be refused before any probe");
  assert.equal(await env.owner.probe(), null);
  assert.equal(env.dispatchCount(), 0);
  assert.equal((await env.prov.stop(replacement.handle)).confirmed, true);
});

test("native: a retired launch id is refused after a newer launch is pinned", { skip: SKIP }, async t => {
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
  const stale = await env.owner.start(old.launch); // the retired launch id, with its own profile
  assert.equal(stale.ok, false, "a retired launch must not be pinned again");
  assert.ok(!env.events.some(event => event.kind === "probe"), "the retired launch was contacted");
  assert.equal(await env.owner.probe(), null, "a refused start closes the live claim");
  assert.equal(env.dispatchCount(), 0);
  await env.prov.stop(stale.handle);
  await env.prov.stop(second.handle);
});
