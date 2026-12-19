// Pinned Workerd runs the real count-receiver-readiness.js verifier against the real
// axon-orders-revenue --authorized-handoff process over loopback HTTP. The only test
// seam is the container port adapter (getTcpPort), which forwards to 127.0.0.1:<port>.
// Requires AXON_ORDERS_REVENUE_TEST_BIN=<exact checkout binary>; skipped locally without it.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { access, chmod, constants, mkdtemp, readFile, readdir, rm, stat, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { test } from "node:test";

const BIN = process.env.AXON_ORDERS_REVENUE_TEST_BIN;
if (!BIN && process.env.GITHUB_ACTIONS === "true") {
  throw new Error("AXON_ORDERS_REVENUE_TEST_BIN must name the checkout axon-orders-revenue binary in CI");
}
const SKIP = BIN ? false : "set AXON_ORDERS_REVENUE_TEST_BIN to the exact checkout axon-orders-revenue binary";

const READINESS_PATH = "/private/v1/count-readiness";
const MAX_MANIFEST = 16384; // synthetic::MAX_MANIFEST
const NAMESPACE = "synthetic-orders-v1/"; // synthetic::NAMESPACE
const READINESS_BEARER = "d".repeat(64);
const QUERY_BEARER = "c".repeat(64); // same bytes as support::QUERY_BEARER in orders-revenue tests
const OTHER_BEARER = "e".repeat(64);
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

const sha = bytes => createHash("sha256").update(bytes).digest("hex");
const configDir = new URL("../../config/", import.meta.url);

// Mirrors orders-revenue/tests/support/mod.rs hosted_fixture() plus the readiness block from
// count_readiness.rs. Returns the profile file path, its SHA-256, and the native env (env_clear semantics).
async function writeProfile(dir, launchId) {
  const guard = join(dir, "guard.json");
  const pricing = join(dir, "pricing.json");
  await writeFile(guard, await readFile(new URL("spend-guard.local.json", configDir)));
  await writeFile(pricing, await readFile(new URL("pricing.json", configDir)));
  const fileHash = sha(Buffer.from("x"));
  const manifestJson = JSON.stringify([
    { byte_size: 1, path: "_delta_log/00000000000000000000.json", sha256: fileHash },
    { byte_size: 1, path: "a.parquet", sha256: fileHash },
  ]);
  const manifestSha = sha(manifestJson);
  const tableUri = `r2://tables/${NAMESPACE}${manifestSha}/${"b".repeat(64)}/`;
  const outputRoot = `file://${dir}/`;
  const profile = {
    port: 0,
    bearer_sha256: sha(QUERY_BEARER),
    source_directory: join(dir, "missing-source"),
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
      output_root: outputRoot,
      control_bucket: "control",
    },
    readiness: { launch_id: launchId, bearer_sha256: sha(READINESS_BEARER) },
  };
  const bytes = Buffer.from(JSON.stringify(profile));
  const file = join(dir, "profile.json");
  await writeFile(file, bytes, { mode: 0o600 });
  const env = {
    TABLES: `orders=${tableUri}`,
    OUTPUT_URI_PREFIX: outputRoot,
    CONTROL_BUCKET: "control",
    ENABLE_TEST_LOCAL_STORE: "1",
    CONTROL_LOCAL_STORE_ROOT: dir,
    LEAF_ENDPOINTS: "http://127.0.0.1:9/leaf",
    NATIVE_ENDPOINTS: "http://127.0.0.1:9/native",
    LEAF_SHARED_SECRET: "test-secret",
    COUNT_DISPATCH_HMAC_KEY: "a".repeat(64),
    PRICING_CONFIG: pricing,
    SPEND_GUARD_CONFIG: guard,
  };
  return { file, sha: sha(bytes), env };
}

// Real native receiver: exact binary, env_clear semantics, bounded startup, first stdout line = loopback address.
async function launchReceiver(file, digest, env) {
  const child = spawn(BIN, ["--authorized-handoff", file, digest], {
    env, stdio: ["ignore", "pipe", "pipe"],
  });
  let stderr = "";
  child.stderr.on("data", chunk => { if (stderr.length < 8192) stderr += chunk; });
  const exited = new Promise(ok => child.once("exit", (code, signal) => ok({ code, signal })));
  exited.catch(() => {});
  const lines = createInterface({ input: child.stdout, signal: AbortSignal.timeout(10_000) });
  let address;
  try {
    for await (const line of lines) { address = line.trim(); break; }
  } catch (error) {
    child.kill("SIGKILL");
    throw new Error(`receiver did not announce an address: ${error.message}\n${stderr}`);
  } finally {
    lines.close();
  }
  const match = /^127\.0\.0\.1:([1-9][0-9]{0,4})$/.exec(address ?? "");
  assert.ok(match, `receiver address must be loopback, got ${address}\n${stderr}`);
  return { child, exited, port: Number(match[1]), stderr: () => stderr };
}

async function stopReceiver(receiver) {
  if (receiver.child.exitCode !== null || receiver.child.signalCode !== null) return receiver.exited;
  receiver.child.kill("SIGTERM");
  const timer = setTimeout(() => receiver.child.kill("SIGKILL"), 3_000);
  try { return await receiver.exited; } finally { clearTimeout(timer); }
}

// Independent real HTTP to the receiver, not through Workerd, to cross-check boot identity.
async function direct(port, { bearer, body, headers = {} }) {
  const auth = bearer === undefined ? {} : { authorization: `Bearer ${bearer}` };
  const response = await fetch(`http://127.0.0.1:${port}${READINESS_PATH}`, {
    method: "POST",
    redirect: "manual",
    signal: AbortSignal.timeout(3_000),
    headers: { ...auth, "content-type": "application/json", ...headers },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  const text = await response.text();
  return {
    status: response.status,
    cacheControl: response.headers.get("cache-control"),
    contentType: response.headers.get("content-type"),
    json: response.status === 200 ? JSON.parse(text) : null,
  };
}

// Worker side: the real verifier, given a frozen claim whose port is a getTcpPort-style fetcher.
const harness = `
import { createCountReceiverReadinessVerifier } from "./count-receiver-readiness.js";

let current = null;
let claim = null;
let verify = createCountReceiverReadinessVerifier(() => current);
const tcp = (env, port) => ({
  fetch(url, init) {
    const headers = new Headers(init.headers);
    headers.set("x-axon-test-tcp-port", String(port));
    return env.CONTAINER_TCP.fetch(url, { ...init, headers });
  },
});

export default {
  async fetch(request, env) {
    const op = await request.json();
    if (op.op === "reset") {
      current = null;
      claim = null;
      verify = createCountReceiverReadinessVerifier(() => current);
      return Response.json({ ok: true });
    }
    if (op.op === "claim") {
      const next = {
        launchId: op.launchId,
        profileSha256: op.profileSha256,
        readinessBearer: op.readinessBearer,
        port: tcp(env, op.tcpPort),
      };
      claim = op.frozen ? Object.freeze(next) : next;
      current = claim;
      return Response.json({ ok: true });
    }
    if (op.op === "probe") {
      const bootId = await verify(claim, op.expectedBootId ?? undefined);
      return Response.json({ bootId });
    }
    return new Response("unknown op", { status: 400 });
  },
};
`;

async function owner(t) {
  const require = createRequire(process.env.AXON_COUNT_RUNTIME_PACKAGE ??
    new URL("../../../scan-leaf-worker/package.json", import.meta.url));
  const { Miniflare, convertV4MiniflareOptions } = require("miniflare");
  assert.equal(require("miniflare/package.json").version, "5.20261127.1-beta");
  assert.equal(require("workerd/package.json").version, "1.20261127.1");
  const module = (path, contents) => ({ type: "ESModule", path, contents });
  const read = async name => module(name, await readFile(new URL("../src/" + name, import.meta.url), "utf8"));

  const ports = new Set();
  const calls = [];
  const mf = new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false },
    workers: [{
      name: "owner",
      compatibilityDate: "2026-11-01",
      modules: [module("main.js", harness), await read("count-receiver-readiness.js"), await read("lib.js")],
      serviceBindings: { CONTAINER_TCP: async request => {
        // Test getTcpPort adapter: only ports launched by this test are reachable, all others 502.
        const port = Number(request.headers.get("x-axon-test-tcp-port"));
        if (!ports.has(port)) return new Response("unknown tcp port", { status: 502 });
        const url = new URL(request.url);
        const headers = new Headers(request.headers);
        headers.delete("x-axon-test-tcp-port");
        headers.delete("content-length");
        headers.delete("host");
        const body = await request.text();
        const response = await fetch(`http://127.0.0.1:${port}${url.pathname}${url.search}`, {
          method: request.method,
          headers,
          body: body === "" ? undefined : body,
          redirect: "manual",
          signal: AbortSignal.timeout(3_000),
        });
        const bytes = Buffer.from(await response.arrayBuffer());
        const bootId = response.status === 200 ? JSON.parse(bytes.toString("utf8")).boot_id : undefined;
        calls.push({ method: request.method, path: url.pathname, authorization: headers.get("authorization"),
          body, status: response.status, bootId, port });
        return new Response(bytes, { status: response.status, headers: response.headers });
      } },
    }],
  }));
  t.after(() => mf.dispose());

  const send = async op => (await mf.dispatchFetch("http://owner.test/", {
    method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(op),
  })).json();
  return {
    calls,
    track: port => ports.add(port),
    reset: () => send({ op: "reset" }),
    claim: (fields) => send({ op: "claim", frozen: true, ...fields }),
    probe: expectedBootId => send({ op: "probe", expectedBootId: expectedBootId ?? null }).then(r => r.bootId),
  };
}

async function snapshot(dir) {
  const names = (await readdir(dir, { recursive: true })).sort();
  const entries = [];
  for (const name of names) {
    const info = await stat(join(dir, name));
    entries.push(info.isDirectory() ? `${name}/` : `${name}:${info.size}`);
  }
  return entries;
}

async function tempDir(t) {
  const dir = await mkdtemp(join(tmpdir(), "axon-count-readiness-"));
  await chmod(dir, 0o700);
  t.after(() => rm(dir, { recursive: true, force: true }));
  return dir;
}

test("pinned Workerd verifier binds the real #262 receiver to its launch, profile, and boot",
  { skip: SKIP }, async t => {
    await access(BIN, constants.X_OK);
    t.diagnostic(`binary sha256 ${sha(await readFile(BIN))}`);
    const dir = await tempDir(t);
    const launchId = randomUUID();
    const profile = await writeProfile(dir, launchId);
    const receiver = await launchReceiver(profile.file, profile.sha, profile.env);
    t.after(() => stopReceiver(receiver));
    const probe = await owner(t);
    probe.track(receiver.port);

    const direct0 = await direct(receiver.port, { bearer: READINESS_BEARER, body: { role: "coordinator", launch_id: launchId } });
    assert.equal(direct0.status, 200);
    assert.equal(direct0.cacheControl, "no-store");
    assert.equal(direct0.contentType, "application/json");
    assert.equal(direct0.json.launch.launch_id, launchId);
    assert.equal(direct0.json.profile_sha256, profile.sha);
    assert.match(direct0.json.boot_id, UUID);

    await probe.reset();
    await probe.claim({ launchId, profileSha256: profile.sha, readinessBearer: READINESS_BEARER, tcpPort: receiver.port });
    assert.equal(await probe.probe(), direct0.json.boot_id);
    assert.equal(await probe.probe(direct0.json.boot_id), direct0.json.boot_id);
    const before = probe.calls.length;
    assert.equal(await probe.probe(randomUUID()), null, "a different expected boot is refused before I/O");
    assert.equal(probe.calls.length, before);
    assert.equal(probe.calls.length, 2);
    for (const call of probe.calls) {
      assert.equal(call.method, "POST");
      assert.equal(call.path, READINESS_PATH);
      assert.equal(call.authorization, `Bearer ${READINESS_BEARER}`);
      assert.equal(call.body, JSON.stringify({ role: "coordinator", launch_id: launchId }));
      assert.equal(call.status, 200);
    }
  });

test("wrong auth, query bearer, launch, profile, and claim shape are refused by the real receiver",
  { skip: SKIP }, async t => {
    const dir = await tempDir(t);
    const launchId = randomUUID();
    const profile = await writeProfile(dir, launchId);
    const receiver = await launchReceiver(profile.file, profile.sha, profile.env);
    t.after(() => stopReceiver(receiver));
    const probe = await owner(t);
    probe.track(receiver.port);
    const claim = { launchId, profileSha256: profile.sha, readinessBearer: READINESS_BEARER, tcpPort: receiver.port };
    const cases = [
      ["wrong readiness bearer", { readinessBearer: OTHER_BEARER }, 1, 403],
      ["query bearer on readiness", { readinessBearer: QUERY_BEARER }, 1, 403],
      ["wrong launch id", { launchId: randomUUID() }, 1, 403],
      ["wrong profile digest", { profileSha256: sha(Buffer.from("other profile")) }, 1, 200],
      ["unfrozen claim", { frozen: false }, 0, undefined],
      ["malformed bearer", { readinessBearer: "not-a-digest" }, 0, undefined],
    ];
    for (const [name, change, expectedCalls, expectedStatus] of cases) {
      await probe.reset();
      probe.calls.length = 0;
      await probe.claim({ ...claim, ...change });
      assert.equal(await probe.probe(), null, name);
      assert.equal(probe.calls.length, expectedCalls, name);
      if (expectedStatus !== undefined) assert.equal(probe.calls[0].status, expectedStatus, name);
      assert.ok(probe.calls.every(call => call.path === READINESS_PATH), name);
    }
    // Role and auth refusals the verifier cannot send itself: exercised directly against the real receiver.
    const executor = await direct(receiver.port, { bearer: READINESS_BEARER, body: { role: "executor", launch_id: launchId } });
    assert.equal(executor.status, 422);
    const missingAuth = await direct(receiver.port, { body: { role: "coordinator", launch_id: launchId } });
    assert.equal(missingAuth.status, 403);
  });

test("same-launch replacement with a new boot is refused and probes have no query, storage, or task effects",
  { skip: SKIP }, async t => {
    const dir = await tempDir(t);
    const launchId = randomUUID();
    const profile = await writeProfile(dir, launchId);
    const first = await launchReceiver(profile.file, profile.sha, profile.env);
    t.after(() => stopReceiver(first));
    const probe = await owner(t);
    probe.track(first.port);
    await probe.reset();
    await probe.claim({ launchId, profileSha256: profile.sha, readinessBearer: READINESS_BEARER, tcpPort: first.port });
    const bootA = await probe.probe();
    assert.match(bootA, UUID);

    await stopReceiver(first);
    await assert.rejects(direct(first.port, { bearer: READINESS_BEARER, body: { role: "coordinator", launch_id: launchId } }));

    const second = await launchReceiver(profile.file, profile.sha, profile.env);
    t.after(() => stopReceiver(second));
    probe.track(second.port);
    const replacement = await direct(second.port, { bearer: READINESS_BEARER, body: { role: "coordinator", launch_id: launchId } });
    assert.equal(replacement.status, 200);
    assert.notEqual(replacement.json.boot_id, bootA);
    const baseline = await snapshot(dir);

    await probe.claim({ launchId, profileSha256: profile.sha, readinessBearer: READINESS_BEARER, tcpPort: second.port });
    const callsBefore = probe.calls.length;
    assert.equal(await probe.probe(), null, "replacement claim without the pinned boot is refused before I/O");
    assert.equal(probe.calls.length, callsBefore);
    assert.equal(await probe.probe(bootA), null, "replacement boot is contacted but refused");
    assert.equal(probe.calls.length, callsBefore + 1);
    assert.equal(probe.calls.at(-1).bootId, replacement.json.boot_id);
    assert.equal(await probe.probe(replacement.json.boot_id), null, "replacement boot never becomes the pin");

    assert.ok(probe.calls.every(call => call.path === READINESS_PATH && call.method === "POST"));
    assert.ok(probe.calls.every(call => call.authorization === `Bearer ${READINESS_BEARER}`));
    assert.deepEqual(await snapshot(dir), baseline, "probes wrote nothing under the handoff directory");
  });
