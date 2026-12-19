// Pinned Workerd runs the real count-receiver-readiness.js verifier against the real
// axon-orders-revenue --authorized-handoff process over loopback HTTP. The only test seam is the container port
// adapter (getTcpPort), which forwards only readiness probes to launched loopback ports and records every attempt
// before awaiting the network. Requires AXON_ORDERS_REVENUE_TEST_BIN=<exact checkout binary>; skipped locally
// without it, and refused (not skipped) under GitHub Actions.
//
// Claimed scope: observed loopback receiver attempts, dispatches to the leaf and reducer spies, and file paths and
// contents inside the handoff directory. Not claimed: object-store (S3) traffic, which is not configured here, and
// file access outside the handoff directory.
import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { chmod, lstat, mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { startBoundedChild, redact } from "../tools/bounded-child.mjs";
import { startDispatchSpy } from "../tools/dispatch-spy.mjs";

const BIN = process.env.AXON_ORDERS_REVENUE_TEST_BIN;
if (!BIN && process.env.GITHUB_ACTIONS === "true") {
  throw new Error("AXON_ORDERS_REVENUE_TEST_BIN must name the checkout axon-orders-revenue binary in CI");
}
const SKIP = BIN ? false : "set AXON_ORDERS_REVENUE_TEST_BIN to the exact checkout axon-orders-revenue binary";

const READINESS_PATH = "/private/v1/count-readiness";
const QUERY_PATH = "/private/v1/authorized-count";
const MAX_MANIFEST = 16384; // synthetic::MAX_MANIFEST
const NAMESPACE = "synthetic-orders-v1/"; // synthetic::NAMESPACE
const READINESS_BEARER = "d".repeat(64);
const QUERY_BEARER = "c".repeat(64); // same bytes as support::QUERY_BEARER in orders-revenue tests
const OTHER_BEARER = "e".repeat(64);
const SECRETS = [READINESS_BEARER, QUERY_BEARER, OTHER_BEARER];
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

const sha = bytes => createHash("sha256").update(bytes).digest("hex");
const configDir = new URL("../../config/", import.meta.url);

// Labels a bearer without ever echoing it into a record or message.
function bearerLabel(header) {
  if (header === undefined || header === null) return "none";
  if (!header.startsWith("Bearer ")) return "malformed";
  const value = header.slice(7);
  if (value === READINESS_BEARER) return "readiness";
  if (value === QUERY_BEARER) return "query";
  if (value === OTHER_BEARER) return "other-wrong";
  return "unrecognized";
}

// Mirrors orders-revenue/tests/support/mod.rs hosted_fixture() plus the readiness block from tests/count_readiness.rs.
// The leaf and reducer endpoints are counting spies (tools/dispatch-spy.mjs), not unobserved ports.
async function writeProfile(dir, launchId, endpoints) {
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
    LEAF_ENDPOINTS: endpoints.leaf,
    NATIVE_ENDPOINTS: endpoints.native,
    LEAF_SHARED_SECRET: "test-secret",
    COUNT_DISPATCH_HMAC_KEY: "a".repeat(64),
    PRICING_CONFIG: pricing,
    SPEND_GUARD_CONFIG: guard,
  };
  return { file, sha: sha(bytes), env };
}

// Native receiver: exact binary, env_clear semantics, bounded startup, loopback address required. Its teardown is
// registered by startBoundedChild and fails the test if exit is not confirmed.
async function launchReceiver(t, profile) {
  const child = startBoundedChild(t, BIN, ["--authorized-handoff", profile.file, profile.sha], { env: profile.env });
  let port;
  try {
    port = await child.announce(line => {
      const match = /^127\.0\.0\.1:([1-9][0-9]{0,4})$/.exec(line);
      if (!match) throw new Error(`receiver announced a malformed or non-loopback address (${line.length} bytes)`);
      return Number(match[1]);
    }, 10_000);
  } catch (error) {
    const stderr = redact(child.stderrText(), SECRETS);
    throw new Error(`${error.message}; receiver stderr: ${stderr}`, { cause: error });
  }
  return { port, stop: () => child.stop(), child };
}

// Miniflare owner: the real verifier plus a getTcpPort-style adapter. The adapter records each attempt before it
// awaits the network, and forwards only POST readiness probes to launched loopback ports.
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

async function owner(t, ledger, ports) {
  const require = createRequire(process.env.AXON_COUNT_RUNTIME_PACKAGE ??
    new URL("../../../scan-leaf-worker/package.json", import.meta.url));
  const { Miniflare, convertV4MiniflareOptions } = require("miniflare");
  assert.equal(require("miniflare/package.json").version, "5.20261127.1-beta");
  assert.equal(require("workerd/package.json").version, "1.20261127.1");
  const module = (path, contents) => ({ type: "ESModule", path, contents });
  const read = async name => module(name, await readFile(new URL("../src/" + name, import.meta.url), "utf8"));
  const mf = new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false },
    workers: [{
      name: "owner",
      compatibilityDate: "2026-11-01",
      modules: [module("main.js", harness), await read("count-receiver-readiness.js"), await read("lib.js")],
      serviceBindings: { CONTAINER_TCP: async request => {
        const port = Number(request.headers.get("x-axon-test-tcp-port"));
        const url = new URL(request.url);
        const entry = {
          channel: "verifier", method: request.method, path: url.pathname, port,
          bearer: bearerLabel(request.headers.get("authorization")), status: "attempted", bootId: undefined,
        };
        ledger.attempts.push(entry); // recorded before any await on the network
        if (!ports.has(port) || request.method !== "POST" || url.pathname !== READINESS_PATH) {
          entry.status = "refused-by-adapter";
          return new Response("refused by test adapter", { status: 404 });
        }
        try {
          const headers = new Headers(request.headers);
          headers.delete("x-axon-test-tcp-port");
          headers.delete("content-length");
          headers.delete("host");
          const body = await request.text();
          const response = await fetch(`http://127.0.0.1:${port}${url.pathname}${url.search}`, {
            method: "POST", headers, body, redirect: "manual", signal: AbortSignal.timeout(3_000),
          });
          const bytes = Buffer.from(await response.arrayBuffer());
          entry.status = response.status;
          if (response.status === 200) entry.bootId = JSON.parse(bytes.toString("utf8")).boot_id;
          return new Response(bytes, { status: response.status, headers: response.headers });
        } catch {
          entry.status = "transport-error";
          return new Response("transport error", { status: 502 });
        }
      } },
    }],
  }));
  t.after(() => mf.dispose());
  const send = async op => (await mf.dispatchFetch("http://owner.test/", {
    method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(op),
  })).json();
  return {
    reset: () => send({ op: "reset" }),
    claim: fields => send({ op: "claim", frozen: true, ...fields }),
    probe: expectedBootId => send({ op: "probe", expectedBootId: expectedBootId ?? null }).then(r => r.bootId),
  };
}

// Direct HTTP to the receiver, outside Workerd, recorded in the same ledger before awaiting the network.
async function direct(ledger, port, { bearer, role = "coordinator", launchId, body } = {}) {
  const authorization = bearer === undefined ? undefined : `Bearer ${bearer}`;
  const entry = {
    channel: "direct", method: "POST", path: READINESS_PATH, port, bearer: bearerLabel(authorization),
    role, status: "attempted", bootId: undefined,
  };
  ledger.attempts.push(entry);
  const response = await fetch(`http://127.0.0.1:${port}${READINESS_PATH}`, {
    method: "POST",
    redirect: "manual",
    signal: AbortSignal.timeout(3_000),
    headers: { ...(authorization ? { authorization } : {}), "content-type": "application/json" },
    body: body ?? JSON.stringify({ role, launch_id: launchId }),
  });
  const text = await response.text();
  entry.status = response.status;
  const json = response.status === 200 ? JSON.parse(text) : null;
  entry.bootId = json?.boot_id;
  return { status: response.status, cacheControl: response.headers.get("cache-control"),
    contentType: response.headers.get("content-type"), json };
}

// Path, size, and full content hash of every file and directory under the handoff directory.
async function snapshot(dir) {
  const out = {};
  for (const name of (await readdir(dir, { recursive: true })).sort()) {
    const info = await lstat(join(dir, name));
    if (info.isDirectory()) out[`${name}/`] = "dir";
    else if (info.isFile()) out[name] = `${info.size}:${sha(await readFile(join(dir, name)))}`;
    else out[name] = "non-regular";
  }
  return out;
}

// Probe phases: no change of any kind is allowed.
function assertNoChange(before, after, label) {
  assert.deepEqual(after, before, `${label} changed the handoff directory`);
}

// Startup phases: startup may add entries, for example its local control directory, but must not modify or remove
// any entry that existed before it. Kept separate from the probe checks so startup cannot mask a probe write.
function assertStartupOnlyAdds(before, after, label) {
  for (const [name, value] of Object.entries(before)) {
    assert.equal(after[name], value, `${label} modified or removed existing ${name}`);
  }
}

async function setup(t) {
  const dir = await mkdtemp(join(tmpdir(), "axon-count-readiness-"));
  await chmod(dir, 0o700);
  t.after(() => rm(dir, { recursive: true, force: true }));
  const stubs = await startDispatchSpy(t);
  const launchId = randomUUID();
  const profile = await writeProfile(dir, launchId, stubs.endpoints);
  const ledger = { attempts: [] };
  const ports = new Set();
  const ownerHandle = await owner(t, ledger, ports);
  return { dir, launchId, profile, stubs, ledger, ports, owner: ownerHandle };
}

const claimFor = (env, port, changes = {}) => ({
  launchId: env.launchId, profileSha256: env.profile.sha, readinessBearer: READINESS_BEARER, tcpPort: port, ...changes,
});

test("initial pinned probe, refusals, and cleanup leave no side effects",
  { skip: SKIP }, async t => {
    t.diagnostic(`binary sha256 ${sha(await readFile(BIN))}`);
    const env = await setup(t);
    const receiver = await launchReceiver(t, env.profile);
    env.ports.add(receiver.port);
    const baseline = await snapshot(env.dir); // after startup, before any probe
    await env.stubs.selfCheck();
    assert.equal(env.stubs.total(), 0);

    const first = await direct(env.ledger, receiver.port, { bearer: READINESS_BEARER, launchId: env.launchId });
    assert.equal(first.status, 200);
    assert.equal(first.cacheControl, "no-store");
    assert.equal(first.contentType, "application/json");
    assert.equal(first.json.launch.launch_id, env.launchId);
    assert.equal(first.json.profile_sha256, env.profile.sha);
    assert.match(first.json.boot_id, UUID);
    assertNoChange(baseline, await snapshot(env.dir), "a direct readiness probe");

    await env.owner.reset();
    await env.owner.claim(claimFor(env, receiver.port));
    const verified = await env.owner.probe();
    assert.equal(verified, first.json.boot_id, "the verifier must return the real receiver boot");
    assert.equal(await env.owner.probe(verified), verified);
    const beforeMismatch = env.ledger.attempts.length;
    assert.equal(await env.owner.probe(randomUUID()), null, "a different expected boot is refused before I/O");
    assert.equal(env.ledger.attempts.length, beforeMismatch);

    // Refusals through the verifier. Expected attempts are checked against the ledger, not inferred.
    const refusals = [
      ["wrong readiness bearer", { readinessBearer: OTHER_BEARER }, 1, 403, "other-wrong"],
      ["query bearer on readiness", { readinessBearer: QUERY_BEARER }, 1, 403, "query"],
      ["wrong launch id", { launchId: randomUUID() }, 1, 403, "readiness"],
      ["wrong profile digest", { profileSha256: sha(Buffer.from("other profile")) }, 1, 200, "readiness"],
      ["malformed bearer", { readinessBearer: "not-a-digest" }, 0, undefined, undefined],
      ["unfrozen claim", { frozen: false }, 0, undefined, undefined],
    ];
    for (const [name, change, expected, status, label] of refusals) {
      await env.owner.reset();
      const before = env.ledger.attempts.length;
      const snapBefore = await snapshot(env.dir);
      await env.owner.claim(claimFor(env, receiver.port, change));
      assert.equal(await env.owner.probe(), null, name);
      const attempts = env.ledger.attempts.slice(before);
      assert.equal(attempts.length, expected, name);
      for (const attempt of attempts) {
        assert.equal(attempt.path, READINESS_PATH, name);
        assert.equal(attempt.status, status, name);
        assert.equal(attempt.bearer, label, name);
      }
      assertNoChange(snapBefore, await snapshot(env.dir), name);
    }
    const executor = await direct(env.ledger, receiver.port, { bearer: READINESS_BEARER, role: "executor", launchId: env.launchId });
    assert.equal(executor.status, 422, "wrong role");
    const anonymous = await direct(env.ledger, receiver.port, { launchId: env.launchId });
    assert.equal(anonymous.status, 403, "missing auth");

    // End state: only readiness paths were attempted, no query path was touched, no dispatch reached a spy, and
    // no file under the handoff directory changed, including the query handoff marker.
    assert.ok(env.ledger.attempts.every(a => a.path === READINESS_PATH), "a non-readiness path was attempted");
    assert.ok(!env.ledger.attempts.some(a => a.path === QUERY_PATH));
    assert.equal(env.stubs.total(), 0, `dispatch spies observed: ${JSON.stringify(env.stubs.counts)}`);
    const end = await snapshot(env.dir);
    assertNoChange(baseline, end, "the end of the initial phase");
    assert.equal(end[`.${sha(QUERY_BEARER)}.used`], undefined, "the query handoff marker was written");

    const outcome = await receiver.stop();
    assert.equal(outcome.exited, true, "the receiver exit must be confirmed");
    assert.equal(outcome.signal, "SIGTERM");
    await assert.rejects(direct(env.ledger, receiver.port, { bearer: READINESS_BEARER, launchId: env.launchId }));
  });

test("same-launch replacement with a new boot is refused and probes leave no side effects",
  { skip: SKIP }, async t => {
    const env = await setup(t);
    const first = await launchReceiver(t, env.profile);
    env.ports.add(first.port);
    const startupBaseline = await snapshot(env.dir); // after first startup
    // Snapshot before the first Worker probe and immediately after it.
    const beforeFirstWorkerProbe = await snapshot(env.dir);
    await env.owner.reset();
    await env.owner.claim(claimFor(env, first.port));
    const bootA = await env.owner.probe();
    assert.match(bootA, UUID);
    const afterFirstWorkerProbe = await snapshot(env.dir);
    assertNoChange(beforeFirstWorkerProbe, afterFirstWorkerProbe, "the first Worker probe");
    assertStartupOnlyAdds(startupBaseline, afterFirstWorkerProbe, "first startup");

    const stopped = await first.stop();
    assert.equal(stopped.exited, true, "the first receiver's exit must be confirmed");
    await assert.rejects(direct(env.ledger, first.port, { bearer: READINESS_BEARER, launchId: env.launchId }));
    const afterFirstStop = await snapshot(env.dir);
    assertStartupOnlyAdds(afterFirstWorkerProbe, afterFirstStop, "first receiver shutdown");

    // Replacement startup: allowed to add entries, but must not modify the existing handoff state.
    const beforeReplacementStart = await snapshot(env.dir);
    const second = await launchReceiver(t, env.profile);
    env.ports.add(second.port);
    t.after(() => second.stop());
    const afterReplacementStart = await snapshot(env.dir);
    assertStartupOnlyAdds(beforeReplacementStart, afterReplacementStart, "replacement startup");

    // The replacement's first direct probe: snapshot before and immediately after.
    const beforeReplacementDirect = await snapshot(env.dir);
    const replacement = await direct(env.ledger, second.port, { bearer: READINESS_BEARER, launchId: env.launchId });
    const afterReplacementDirect = await snapshot(env.dir);
    assertNoChange(beforeReplacementDirect, afterReplacementDirect, "the replacement's first direct probe");
    assert.equal(replacement.status, 200);
    assert.notEqual(replacement.json.boot_id, bootA, "the replacement must hold a new boot");

    // Replacement Worker probes: snapshot before and immediately after.
    await env.owner.claim(claimFor(env, second.port));
    const beforeReplacementWorker = await snapshot(env.dir);
    const beforeReplacementProbes = env.ledger.attempts.length;
    assert.equal(await env.owner.probe(), null, "replacement claim without the pinned boot is refused before I/O");
    assert.equal(env.ledger.attempts.length, beforeReplacementProbes);
    assert.equal(await env.owner.probe(bootA), null, "replacement boot is contacted but refused");
    const contacted = env.ledger.attempts.slice(beforeReplacementProbes);
    assert.equal(contacted.length, 1);
    assert.equal(contacted[0].status, 200);
    assert.equal(contacted[0].bootId, replacement.json.boot_id, "the refused reply is the new boot");
    assert.equal(await env.owner.probe(replacement.json.boot_id), null, "the replacement boot never becomes the pin");
    const afterReplacementWorker = await snapshot(env.dir);
    assertNoChange(beforeReplacementWorker, afterReplacementWorker, "the replacement Worker probes");

    // End state.
    assert.ok(env.ledger.attempts.every(a => a.path === READINESS_PATH), "a non-readiness path was attempted");
    assert.equal(env.stubs.total(), 0, `dispatch spies observed: ${JSON.stringify(env.stubs.counts)}`);
    assertNoChange(afterReplacementStart, await snapshot(env.dir), "the end of the replacement phase");
    const outcome = await second.stop();
    assert.equal(outcome.exited, true, "the replacement receiver's exit must be confirmed");
  });
