// Pinned Workerd runs the real count-receiver-readiness.js verifier against the real
// axon-orders-revenue --authorized-handoff process over loopback HTTP. The only test seam is the container port
// adapter (getTcpPort), which forwards only readiness probes to launched loopback ports and records every attempt
// before awaiting the network. Requires AXON_ORDERS_REVENUE_TEST_BIN=<exact checkout binary>; skipped locally
// without it, and refused (not skipped) under GitHub Actions.
//
// Claimed scope: recorded loopback receiver attempts, dispatch counts on the leaf and reducer spies, and exact
// persistent checkpoints of the handoff directory (its tree and file contents), taken before launch and around every
// probe and every explicit stop. Transient mutations between checkpoints are not observed. Object-store (S3) traffic
// is not covered: no S3 endpoint is configured here.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { chmod, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { startBoundedChild, redact } from "../tools/bounded-child.mjs";
import { startDispatchSpy } from "../tools/dispatch-spy.mjs";
import { checkedAction, sha, snapshot } from "../tools/checkpoint.mjs";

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

// The exact query-bearer marker that an admitted query would create (orders-revenue handoff.rs:
// `.{bearer_sha256}.used`, created with create_new). It must never appear in these checkpoints.
const QUERY_MARKER = `.${sha(QUERY_BEARER)}.used`;
// The only path receiver startup creates. deploy.rs with_control() runs create_dir_all(CONTROL_LOCAL_STORE_ROOT/
// CONTROL_BUCKET) during HostedAdmission::configure, with CONTROL_BUCKET=control, and creates nothing else.
const FIRST_STARTUP_CREATES = { "control/": "dir" };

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

// First code found along a failure's cause chain, such as ECONNREFUSED from a refused loopback connection.
function connectionCode(error) {
  for (let e = error; e; e = e.cause) if (typeof e.code === "string") return e.code;
  return undefined;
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

// Direct HTTP to the receiver, outside Workerd, recorded in the same ledger before awaiting the network. A transport
// failure is recorded with its code and rethrown unchanged.
async function direct(ledger, port, { bearer, role = "coordinator", launchId, body } = {}) {
  const authorization = bearer === undefined ? undefined : `Bearer ${bearer}`;
  const entry = {
    channel: "direct", method: "POST", path: READINESS_PATH, port, bearer: bearerLabel(authorization),
    role, status: "attempted", bootId: undefined,
  };
  ledger.attempts.push(entry);
  let response;
  try {
    response = await fetch(`http://127.0.0.1:${port}${READINESS_PATH}`, {
      method: "POST",
      redirect: "manual",
      signal: AbortSignal.timeout(3_000),
      headers: { ...(authorization ? { authorization } : {}), "content-type": "application/json" },
      body: body ?? JSON.stringify({ role, launch_id: launchId }),
    });
  } catch (error) {
    entry.status = `transport-failure:${connectionCode(error) ?? "unknown"}`;
    throw error;
  }
  const text = await response.text();
  entry.status = response.status;
  const json = response.status === 200 ? JSON.parse(text) : null;
  entry.bootId = json?.boot_id;
  return { status: response.status, cacheControl: response.headers.get("cache-control"),
    contentType: response.headers.get("content-type"), json };
}

const ctxOf = env => ({ dir: env.dir, queryMarker: QUERY_MARKER, dispatchCount: () => env.stubs.total() });

// A probe whose action must succeed. Invariants run first, then a thrown action error is rethrown.
async function checkedProbe(env, label, run) {
  const settled = await checkedAction(ctxOf(env), label, run);
  if ("error" in settled) throw settled.error;
  return settled.value;
}

// A probe whose action must fail with a refused loopback connection. The invariants run before this check, so an
// expected rejection cannot skip them, and any other failure (including an assertion error) fails the test.
async function expectRefused(env, label, run) {
  const settled = await checkedAction(ctxOf(env), label, run);
  assert.ok("error" in settled, `${label}: the connection unexpectedly succeeded`);
  assert.equal(connectionCode(settled.error), "ECONNREFUSED", `${label}: expected ECONNREFUSED, got ${settled.error?.message}`);
  return settled;
}

// Startup: the baseline is the state captured before launch (or after the previous shutdown). The first startup may
// create exactly FIRST_STARTUP_CREATES; a replacement startup may create nothing.
async function launchChecked(t, env, baseline, { first }) {
  const receiver = await launchReceiver(t, env.profile);
  const after = await snapshot(env.dir);
  const expected = first ? { ...baseline, ...FIRST_STARTUP_CREATES } : baseline;
  assert.deepEqual(after, expected, `${first ? "first" : "replacement"} startup changed the handoff directory`);
  assert.equal(after[QUERY_MARKER], undefined, "startup: the query handoff marker exists");
  return { receiver, afterStartup: after };
}

// Explicit stop: invariants and dispatch counts are recorded before and after the stop, through checkedAction.
async function stopChecked(env, receiver, label) {
  const settled = await checkedAction(ctxOf(env), `${label} stop`, () => receiver.stop());
  if ("error" in settled) throw settled.error;
  assert.equal(settled.value.exited, true, `${label}: receiver exit not confirmed`);
  return {
    outcome: settled.value,
    after: settled.after,
    dispatchBefore: settled.dispatchBefore,
    dispatchAfter: settled.dispatchAfter,
  };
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
    const baseline = await snapshot(env.dir); // captured before launch
    const { receiver, afterStartup } = await launchChecked(t, env, baseline, { first: true });
    env.ports.add(receiver.port);
    await env.stubs.selfCheck();

    const first = await checkedProbe(env, "the initial direct readiness probe", () =>
      direct(env.ledger, receiver.port, { bearer: READINESS_BEARER, launchId: env.launchId }));
    assert.equal(first.status, 200);
    assert.equal(first.cacheControl, "no-store");
    assert.equal(first.contentType, "application/json");
    assert.equal(first.json.launch.launch_id, env.launchId);
    assert.equal(first.json.profile_sha256, env.profile.sha);
    assert.match(first.json.boot_id, UUID);

    await env.owner.reset();
    await env.owner.claim(claimFor(env, receiver.port));
    const verified = await checkedProbe(env, "the initial Worker probe", () => env.owner.probe());
    assert.equal(verified, first.json.boot_id, "the verifier must return the real receiver boot");
    assert.equal(await checkedProbe(env, "the Worker recheck with the pinned boot", () => env.owner.probe(verified)), verified);
    const beforeMismatch = env.ledger.attempts.length;
    assert.equal(await checkedProbe(env, "the Worker probe with a different expected boot", () =>
      env.owner.probe(randomUUID())), null, "a different expected boot is refused before I/O");
    assert.equal(env.ledger.attempts.length, beforeMismatch);

    // Refusals through the verifier. Each probe is checked individually, and its attempts are read from the ledger.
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
      await env.owner.claim(claimFor(env, receiver.port, change));
      assert.equal(await checkedProbe(env, `the refused Worker probe: ${name}`, () => env.owner.probe()), null, name);
      const attempts = env.ledger.attempts.slice(before);
      assert.equal(attempts.length, expected, name);
      for (const attempt of attempts) {
        assert.equal(attempt.path, READINESS_PATH, name);
        assert.equal(attempt.status, status, name);
        assert.equal(attempt.bearer, label, name);
      }
    }
    const executor = await checkedProbe(env, "the direct probe with the wrong role", () =>
      direct(env.ledger, receiver.port, { bearer: READINESS_BEARER, role: "executor", launchId: env.launchId }));
    assert.equal(executor.status, 422, "wrong role");
    const anonymous = await checkedProbe(env, "the direct probe with missing auth", () =>
      direct(env.ledger, receiver.port, { launchId: env.launchId }));
    assert.equal(anonymous.status, 403, "missing auth");

    assert.ok(env.ledger.attempts.every(a => a.path === READINESS_PATH), "a non-readiness path was attempted");
    assert.ok(!env.ledger.attempts.some(a => a.path === QUERY_PATH));
    assert.equal(env.stubs.total(), 0, `dispatch spies observed: ${JSON.stringify(env.stubs.counts)}`);

    const stopped = await stopChecked(env, receiver, "initial receiver");
    assert.equal(stopped.outcome.signal, "SIGTERM");
    assert.deepEqual(stopped.after, afterStartup, "the state after shutdown differs from the state after startup");
    assert.equal(stopped.dispatchBefore, 0, "dispatch count before the initial stop");
    assert.equal(stopped.dispatchAfter, 0, "dispatch count after the initial stop");

    // Final post-stop probe: the stopped receiver must refuse the connection, and no dispatch may have occurred.
    await expectRefused(env, "the direct probe after teardown", () =>
      direct(env.ledger, receiver.port, { bearer: READINESS_BEARER, launchId: env.launchId }));
    assert.equal(env.stubs.total(), 0, "absolute: no dispatch after the final post-stop probe");
  });

test("same-launch replacement with a new boot is refused and probes leave no side effects",
  { skip: SKIP }, async t => {
    const env = await setup(t);
    const baseline = await snapshot(env.dir); // captured before the first launch
    const first = await launchChecked(t, env, baseline, { first: true });
    env.ports.add(first.receiver.port);

    await env.owner.reset();
    await env.owner.claim(claimFor(env, first.receiver.port));
    const bootA = await checkedProbe(env, "the first Worker probe", () => env.owner.probe());
    assert.match(bootA, UUID);

    const stoppedFirst = await stopChecked(env, first.receiver, "first receiver");
    assert.equal(stoppedFirst.outcome.exited, true);
    await expectRefused(env, "the direct probe after the first teardown", () =>
      direct(env.ledger, first.receiver.port, { bearer: READINESS_BEARER, launchId: env.launchId }));

    // Replacement startup: exact equality with the state left by the first shutdown.
    const second = await launchChecked(t, env, stoppedFirst.after, { first: false });
    env.ports.add(second.receiver.port);

    const replacement = await checkedProbe(env, "the replacement's first direct probe", () =>
      direct(env.ledger, second.receiver.port, { bearer: READINESS_BEARER, launchId: env.launchId }));
    assert.equal(replacement.status, 200);
    assert.notEqual(replacement.json.boot_id, bootA, "the replacement must hold a new boot");

    await env.owner.claim(claimFor(env, second.receiver.port));
    const beforeReplacement = env.ledger.attempts.length;
    assert.equal(await checkedProbe(env, "the replacement Worker probe without the pinned boot", () =>
      env.owner.probe()), null, "replacement claim without the pinned boot is refused before I/O");
    assert.equal(env.ledger.attempts.length, beforeReplacement);
    assert.equal(await checkedProbe(env, "the replacement Worker probe with the pinned boot", () =>
      env.owner.probe(bootA)), null, "replacement boot is contacted but refused");
    const contacted = env.ledger.attempts.slice(beforeReplacement);
    assert.equal(contacted.length, 1);
    assert.equal(contacted[0].status, 200);
    assert.equal(contacted[0].bootId, replacement.json.boot_id, "the refused reply is the new boot");
    assert.equal(await checkedProbe(env, "the replacement Worker probe with the new boot", () =>
      env.owner.probe(replacement.json.boot_id)), null, "the replacement boot never becomes the pin");

    assert.ok(env.ledger.attempts.every(a => a.path === READINESS_PATH), "a non-readiness path was attempted");
    assert.equal(env.stubs.total(), 0, `dispatch spies observed: ${JSON.stringify(env.stubs.counts)}`);

    const stoppedSecond = await stopChecked(env, second.receiver, "replacement receiver");
    assert.equal(stoppedSecond.outcome.exited, true, "the replacement receiver's exit must be confirmed");
    assert.equal(stoppedSecond.dispatchBefore, 0, "dispatch count before the final stop");
    assert.equal(stoppedSecond.dispatchAfter, 0, "dispatch count after the final stop");

    // Final post-stop probe: the stopped replacement must refuse the connection, with no dispatch at all.
    await expectRefused(env, "the direct probe after the replacement's teardown", () =>
      direct(env.ledger, second.receiver.port, { bearer: READINESS_BEARER, launchId: env.launchId }));
    assert.equal(env.stubs.total(), 0, "absolute: no dispatch after the final post-stop probe");
  });
