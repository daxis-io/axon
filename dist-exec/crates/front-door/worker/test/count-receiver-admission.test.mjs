import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { createServer } from "node:http";
import { setTimeout as delay } from "node:timers/promises";
import { mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { startBoundedChild } from "../tools/bounded-child.mjs";
import { startDispatchSpy, waitUntil } from "../tools/dispatch-spy.mjs";

const bin = process.env.AXON_COUNT_ADMISSION_RECEIVER_BIN;
const defaultBin = process.env.AXON_COUNT_ADMISSION_DEFAULT_BIN;
const provenancePath = process.env.AXON_COUNT_ADMISSION_PROVENANCE;
const fixtureCommit = "38d1bc61fe2d29157341c344cb7467f9ac074e1c";
const receiptPath = process.env.AXON_COUNT_ADMISSION_RECEIPT;
const sha = bytes => createHash("sha256").update(bytes).digest("hex");
const worker = fileURLToPath(new URL("..", import.meta.url));
const qual = "qualification/count-admission-authority";
const pin = `${qual}/fixtures/count-scoped-preflight-38d1bc61.js`;
const pinDigest = "81cbbc76d7f1942f8345db357fbcab77a1513db3293e7b2bf3efed05f78cb962";
const root = "receiver-qualification/";
const execution = "a".repeat(64); // The native synthetic path requires a digest, as in #290.
const ownerName = "local count owner";
const owner = sha(ownerName);
const key = `_ops/count-admission-v1/${owner}/${execution}`;
const physical = root + key;
const stopKey = root + "_ops/stop.json";
const preflightOps = ["binding", "binding", "head", "get"];
const createOps = [...preflightOps, "binding", "get", "create"];
const bearer = "c".repeat(64);
const cap = 33316;

async function server(t, handle) {
  const listener = createServer((req, res) => {
    handle(req, res).catch(error => {
      res.writeHead(500);
      res.end(error.message);
    });
  });
  await new Promise((ok, fail) => listener.once("error", fail).listen(0, "127.0.0.1", ok));
  t.after(() => new Promise(ok => {
    listener.closeAllConnections();
    listener.close(ok);
  }));
  return `http://127.0.0.1:${listener.address().port}`;
}

async function bodyOf(req) {
  let body = "";
  req.setEncoding("utf8");
  for await (const chunk of req) {
    body += chunk;
    assert.ok(body.length <= 8192);
  }
  return body;
}

async function directS3(t) {
  const calls = [];
  const endpoint = await server(t, async (req, res) => {
    const call = { method: req.method, target: req.url, condition: req.headers["if-none-match"] ?? null };
    calls.push(call);
    call.body = await bodyOf(req);
    if (req.method === "GET" && req.url === `/control/${stopKey}`) {
      res.writeHead(404, { "content-type": "application/xml" });
      res.end("<Error><Code>NoSuchKey</Code><Message>absent</Message></Error>");
    } else if (req.method === "PUT" && req.url === `/control/${physical}` && call.condition === "*") {
      res.writeHead(200, { etag: '"0123456789abcdef0123456789abcdef"' });
      res.end();
    } else {
      res.writeHead(400);
      res.end();
    }
  });
  return { endpoint, calls };
}

// Mutate only the named request or binding response between the real binary and Workerd.
async function scopeRelay(t, target) {
  const replies = [];
  const relay = { replies, mutation: null };
  relay.endpoint = (await server(t, async (req, res) => {
    const body = JSON.parse(await bodyOf(req));
    const headers = Object.fromEntries(["root", "execution", "owner"].map(name =>
      [`x-axon-count-${name}`, req.headers[`x-axon-count-${name}`]]));
    headers["content-type"] = req.headers["content-type"];
    const { request, bound } = relay.mutation;
    if (body.op === "create") request?.(body.args, headers);
    const upstream = await fetch(target, {
      method: "POST", headers, body: JSON.stringify(body), signal: AbortSignal.timeout(2500),
    });
    let reply = await upstream.json();
    if (body.op === "binding" && bound) reply = { ...reply, ...bound };
    replies.push({ op: body.op, http: upstream.status, reply });
    res.writeHead(upstream.status, { "content-type": "application/json" });
    res.end(JSON.stringify(reply));
  })) + "/v1/count-store";
  return relay;
}

const refused = [503, "scoped_admission_refused"];
const mismatch = [403, "scope_mismatch"];
const refusals = [
  ["wrong-key", { request: args => { args.key += "-other"; } }, "bad_create", preflightOps, refused],
  ...Object.entries({ root: "other/", execution: "b".repeat(64), owner: "b".repeat(64) }).map(([name, value]) =>
    [`wrong-${name}`, { request: (_, headers) => { headers[`x-axon-count-${name}`] = value; } },
      "scope_mismatch", [...preflightOps, "binding"], mismatch]),
  ["executor-binding", { bound: { role: "executor" } }, null, ["binding"], mismatch],
  ["mismatched-binding", { bound: { root: "other/" } }, null, ["binding"], mismatch],
  ["malformed-receipt", { request: args => { args.body_hex = "7b"; } }, "bad_receipt", preflightOps, refused],
  ["oversized-body", { request: args => { args.body_hex = "61".repeat(1200); } }, "body_too_large", preflightOps, refused],
];

test("the preflight bridge is the exact reviewed #290 file", async () => {
  assert.equal(sha(await readFile(join(worker, pin))), pinDigest);
});

test("native authorized COUNT stops at one authoritative scoped claim", {
  skip: !bin && "set AXON_COUNT_ADMISSION_RECEIVER_BIN to the qualification-feature build",
  timeout: 90_000,
}, async t => {
  const require = createRequire(process.env.AXON_COUNT_RUNTIME_PACKAGE ??
    new URL("../../../scan-leaf-worker/package.json", import.meta.url));
  const { Miniflare, convertV4MiniflareOptions } = require("miniflare");
  const files = [
    `${qual}/receiver.mjs`, `${qual}/harness.mjs`, `${qual}/gate.js`, pin,
    ...["count-store.js", "lib.js", "count-store-entry.js"].map(name => `${qual}/fixtures/count-store-239e5833/${name}`),
    "src/count-lifecycle.js",
  ];
  const modules = await Promise.all(files.map(async rel => ({
    type: "ESModule", path: join(worker, rel), contents: await readFile(join(worker, rel)),
  })));
  const fixture = new URL("../../../scan-leaf/tests/data/table-without-dv-small/", import.meta.url);
  const parquet = "part-00000-517f5d32-9c95-48e8-82b4-0229cc194867-c000.snappy.parquet";
  const manifest = await Promise.all(["_delta_log/00000000000000000000.json", parquet].map(async path => {
    const bytes = await readFile(new URL(path, fixture));
    return { byte_size: bytes.length, path, sha256: sha(bytes) };
  }));
  assert.equal(2 * 16384 + manifest[1].byte_size, cap);
  const manifestJson = JSON.stringify(manifest);
  const manifestSha = sha(manifestJson);
  const binding = {
    execution_id: execution, enforcement_owner: ownerName, scope_id: "local-scope", policy_decision_id: "local-policy",
    resource: { connection_id: "local", provider_namespace: "tables", provider_object_id: "fixture" },
    table_uri: `r2://tables/synthetic-orders-v1/${manifestSha}/${"b".repeat(64)}/`,
    delta_version: 0,
    active_snapshot_sha256: sha(JSON.stringify([0, [[parquet, manifest[1].byte_size, manifest[1].sha256]]])),
    manifest_sha256: manifestSha,
  };

  const provenance = provenancePath ? JSON.parse(await readFile(provenancePath, "utf8")) : null;
  const sourceInputs = Object.fromEntries(files.map((file, i) => [file, sha(modules[i].contents)]));
  assert.equal(sourceInputs[pin], pinDigest);
  const executableSha256 = sha(await readFile(bin));
  const defaultExecutableSha256 = defaultBin ? sha(await readFile(defaultBin)) : null;
  if (provenance) {
    assert.equal(provenance.fixtureCommit, fixtureCommit);
    assert.equal(provenance.fixtureSha256, sourceInputs[pin]);
    assert.equal(provenance.scopedSha256, executableSha256);
    assert.equal(provenance.defaultSha256, defaultExecutableSha256);
    assert.notEqual(executableSha256, defaultExecutableSha256);
  }

  const results = {};
  const modes = ["normal", "collision", "store-stop", "lifecycle-stop", "lost-ack", "refusals", "preflight-timeout", "create-timeout"];
  if (defaultBin) modes.push("default");
  for (const mode of modes) {
    await t.test(mode, async st => {
      const dir = await mkdtemp(join(tmpdir(), "axon-receiver-admission-"));
      const profileDir = join(dir, "profile.json");
      const held = [];
      const barrier = Promise.withResolvers();
      const release = () => barrier.resolve();
      st.after(release);
      const mf = new Miniflare(convertV4MiniflareOptions({
        host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false },
        resourcePersistencePath: join(dir, "runtime"),
        workers: [{
          name: "receiver", modules, modulesRoot: worker, compatibilityDate: "2026-11-01",
          bindings: {
            COUNT_LIFECYCLE_SCOPE: "qualification/receiver-admission", COUNT_STORE_ENABLED: "1",
            COUNT_STORE_ROOT: root, COUNT_STORE_EXECUTION_ID: execution, COUNT_STORE_OWNER_SHA256: owner,
            COUNT_QUALIFICATION_FAULT: {
              "lost-ack": "lose-response-after-put",
              "preflight-timeout": "hold-preflight",
              "create-timeout": "hold-before-put",
            }[mode] ?? "",
          },
          r2Buckets: ["CONTROL", "OUTPUT"],
          durableObjects: { COUNT_LIFECYCLE: { className: "AdmissionLifecycle", useSQLite: true } },
          serviceBindings: {
            STORE_COORDINATOR: { name: "receiver", entrypoint: "CountCoordinatorStore" },
            HOLD: async request => {
              held.push(new URL(request.url).pathname);
              await barrier.promise;
              return new Response(null, { status: 204 });
            },
          },
        }],
      }));
      let disposal;
      const dispose = () => disposal ??= mf.dispose();
      st.after(async () => {
        release();
        await dispose();
        await rm(dir, { recursive: true, force: true });
      });
      const base = await mf.ready;
      const control = await mf.getR2Bucket("CONTROL", "receiver");
      const output = await mf.getR2Bucket("OUTPUT", "receiver");
      const admin = async (path, body) => {
        const response = await mf.dispatchFetch(new URL(path, base), {
          ...(body === undefined ? {} : { method: "POST", body: JSON.stringify(body) }),
          signal: AbortSignal.timeout(5000),
        });
        assert.equal(response.status, 200);
        return response.json();
      };
      const lc = (op, args) => admin(`/lc/${op}`, { args });
      const generation = await lc("acquireGeneration", { epoch: 1 });
      assert.equal(generation.ok, true, JSON.stringify(generation));
      assert.equal(generation.generation, 1);
      if (mode === "collision") await control.put(physical, "foreign receipt");
      if (mode === "store-stop") await control.put(stopKey, "present even if malformed");
      if (mode === "lifecycle-stop") {
        const stop = await lc("installStop", { epoch: 1, request_id: sha("receiver stop") });
        assert.equal(stop.ok, true, JSON.stringify(stop));
      }

      const profile = {
        port: 0, bearer_sha256: sha(bearer), source_directory: join(dir, "absent-source"),
        manifest_json: manifestJson, binding, deadline_at_ms: Date.now() + 60_000,
        max_scan_bytes: cap, max_arrow_ipc_bytes: 4096,
        hosted: { plan: "one_wasm_scan_one_native_count_reducer", planning_read_bytes: 16384,
          output_root: `r2://exchange/${root}`, control_bucket: "control" },
      };
      const bytes = JSON.stringify(profile);
      const profileSha = sha(bytes);
      await writeFile(profileDir, bytes, { mode: 0o600 });
      const spies = await startDispatchSpy(st, ["leaf", "native", "table"]);
      await spies.selfCheck();
      const s3 = await directS3(st);
      const endpoint = new URL("/v1/count-store", base).href;
      const relay = mode === "refusals" ? await scopeRelay(st, endpoint) : null;
      const config = fileURLToPath(new URL("../../config/", import.meta.url));
      const child = startBoundedChild(st, mode === "default" ? defaultBin : bin,
        ["--authorized-handoff", profileDir, profileSha], { env: {
          AXON_COUNT_QUALIFICATION_STORE_ENDPOINT: relay?.endpoint ?? endpoint,
          LEAF_ENDPOINTS: spies.endpoints.leaf, NATIVE_ENDPOINTS: spies.endpoints.native,
          TABLE_AWS_ENDPOINT: spies.endpoints.table,
          AWS_ENDPOINT_URL_S3: s3.endpoint, OUTPUT_AWS_ENDPOINT: s3.endpoint, CONTROL_AWS_ENDPOINT: s3.endpoint,
          AWS_ALLOW_HTTP: "true", AWS_ACCESS_KEY_ID: "local-access-key", AWS_SECRET_ACCESS_KEY: "local-test-key",
          AWS_REGION: "us-east-1", AWS_CONDITIONAL_PUT: "etag", AWS_VIRTUAL_HOSTED_STYLE_REQUEST: "false",
          TABLES: `orders=${binding.table_uri}`, OUTPUT_URI_PREFIX: profile.hosted.output_root, CONTROL_BUCKET: "control",
          LEAF_SHARED_SECRET: "local-task-secret", COUNT_DISPATCH_HMAC_KEY: "a".repeat(64),
          PRICING_CONFIG: join(config, "pricing.json"), SPEND_GUARD_CONFIG: join(config, "spend-guard.local.json"),
        } });
      const address = await child.announce(line => {
        assert.match(line, /^127\.0\.0\.1:[1-9][0-9]{0,4}$/);
        return line;
      });
      const deadline = Date.now() + 8000;
      const query = async (scanCap = cap, deadlineAtMs = deadline) => {
        const response = await fetch(`http://${address}/private/v1/authorized-count`, {
          method: "POST", headers: { authorization: `Bearer ${bearer}` },
          body: JSON.stringify({ binding, deadline_at_ms: deadlineAtMs, max_scan_bytes: scanCap,
            sql: "SELECT COUNT(*) AS row_count FROM axon_table" }),
          signal: AbortSignal.timeout(9000),
        });
        return [response.status, (await response.json()).error];
      };
      const evidence = () => admin("/receiver-evidence");
      const noWrites = { puts: 0, deletes: 0 };
      const empty = { arrivals: [], storeCalls: [], admissions: [], counts: noWrites, dispatches: 0 };
      const finish = async result => {
        assert.equal(spies.total(), 0);
        if (mode !== "default") assert.deepEqual(s3.calls, []);
        const controlKeys = (await control.list()).objects.map(object => object.key);
        assert.deepEqual((await output.list()).objects, []);
        assert.deepEqual((await readdir(dir)).sort(), ["profile.json", "runtime"]);
        const exit = await child.stop();
        assert.equal(exit.confirmed, true);
        assert.equal(exit.escalated, false);
        await dispose();
        for (const url of [`http://${address}/`, base]) {
          await assert.rejects(fetch(url, { signal: AbortSignal.timeout(2000) }), error => error.cause?.code === "ECONNREFUSED");
        }
        results[mode] = { ...result, controlKeys, outputKeys: [],
          externalArrivals: { s3: s3.calls.length, ...Object.fromEntries(
            Object.entries(spies.counts).map(([name, requests]) => [name, requests.length])) },
          receiverExit: exit, listenersClosed: true };
      };
      if (mode === "default") {
        const short = await query(cap - 1, Date.now() + 8000);
        assert.deepEqual(short, [413, "read_limit_exceeded"]);
        assert.deepEqual(s3.calls, []);
        const ordinary = await query(cap, Date.now() + 8000);
        assert.deepEqual(ordinary, [409, "snapshot_mismatch"]);
        assert.deepEqual(s3.calls.map(({ method, target, condition }) => [method, target, condition]), [
          ["GET", `/control/${stopKey}`, null], ["PUT", `/control/${physical}`, "*"],
        ]);
        assert.equal(JSON.parse(s3.calls[1].body).profile_sha256, profileSha);
        assert.equal(JSON.parse(s3.calls[1].body).reserved_table_read_bytes, cap);
        assert.deepEqual(await evidence(), empty);
        await finish({ short, ordinary, directS3: s3.calls, scoped: empty });
        return;
      }
      if (mode === "refusals") {
        const cases = [];
        for (const [name, mutation, reason, ops, expected] of refusals) {
          relay.mutation = mutation;
          const start = await evidence();
          const from = relay.replies.length;
          const response = await query(cap, Date.now() + 8000);
          assert.deepEqual(response, expected, name);
          const end = await evidence();
          const replies = relay.replies.slice(from);
          const arrivals = end.arrivals.slice(start.arrivals.length);
          assert.deepEqual(replies.map(r => r.op), reason ? ["binding", "get", "create"] : ["binding"], name);
          assert.equal(arrivals.length, replies.length, name);
          assert.ok(replies.every(r => r.http === 200), name);
          if (reason) assert.deepEqual(replies.at(-1).reply, { status: "rejected", reason }, name);
          else assert.deepEqual(replies[0].reply, { status: "bound", role: "coordinator", root,
            execution_id: execution, ...mutation.bound }, name);
          const storeCalls = end.storeCalls.slice(start.storeCalls.length);
          assert.deepEqual(storeCalls.map(call => call.op), ops, name);
          assert.deepEqual({ admissions: end.admissions, counts: end.counts, dispatches: end.dispatches },
            { admissions: [], counts: noWrites, dispatches: 0 }, name);
          assert.deepEqual(await admin("/r2/get", { key: physical }), { observed: "absent" }, name);
          cases.push({ name, response, replies, arrivals, storeCalls, counts: end.counts, dispatches: end.dispatches });
        }
        await finish({ cases });
        return;
      }
      if (mode.endsWith("-timeout")) {
        const effectful = mode === "create-timeout";
        const pending = query(cap, Date.now() + (effectful ? 1200 : 2400));
        await waitUntil(() => held.length === 1);
        const response = await pending;
        assert.deepEqual(response, effectful ? [502, "outcome_unknown"] : [504, "deadline_exceeded"]);
        const timedOut = await evidence();
        assert.equal(timedOut.arrivals.length, effectful ? 3 : 1);
        assert.deepEqual(timedOut.storeCalls.map(call => call.op), effectful ? createOps : ["binding"]);
        assert.deepEqual(timedOut.counts, noWrites);
        assert.equal(timedOut.dispatches, Number(effectful));
        assert.deepEqual(timedOut.admissions, []);
        const timedOutLifecycle = await lc("status");
        assert.deepEqual(timedOutLifecycle.operations, { pending: Number(effectful), settled: 0, blocked: 0 });
        assert.deepEqual(await admin("/r2/get", { key: physical }), { observed: "absent" });
        release();
        if (!effectful) {
          assert.deepEqual(held, ["/preflight"]);
          await finish({ response, timedOut, timedOutLifecycle, held });
          return;
        }
        let landed;
        const settleBy = performance.now() + 3000;
        do {
          landed = await evidence();
          if (landed.admissions.length) break;
          assert.ok(performance.now() < settleBy, "the held create must finish after native timeout");
          await delay(10);
        } while (true);
        const [claim] = landed.admissions;
        const readback = await admin("/r2/get", { key: physical });
        assert.deepEqual([claim.status, readback.provenance, readback.text],
          ["settled", claim.boundary.operation_id, claim.body]);
        const replay = await query(cap, Date.now() + 8000);
        assert.deepEqual(replay, [409, "execution_used"]);
        const after = await evidence();
        assert.equal(after.arrivals.length, 6);
        assert.deepEqual(after.storeCalls.map(call => call.op), [...createOps, ...createOps]);
        assert.equal(after.admissions[1].reason, "duplicate_action");
        assert.equal(after.dispatches, 1);
        assert.deepEqual(after.counts, { puts: 1, deletes: 0 });
        assert.deepEqual(held, ["/dispatch"]);
        assert.deepEqual(await admin("/r2/get", { key: physical }), readback);
        await finish({ response, timedOut, timedOutLifecycle, landed, replay, after, readback, held });
        return;
      }
      const queries = {};
      let beforeAdmission;
      if (mode === "normal") {
        for (const path of ["/admit", "/r2/put-if-absent"]) {
          const response = await mf.dispatchFetch(new URL(path, base), { method: "POST", body: "{}" });
          assert.equal(response.status, 404, path);
          await response.arrayBuffer();
        }
        queries.short = await query(cap - 1);
        assert.deepEqual(queries.short, [413, "read_limit_exceeded"]);
        queries.expired = await query(cap, Date.now() - 1);
        assert.deepEqual(queries.expired, [504, "deadline_exceeded"]);
        beforeAdmission = await evidence();
        assert.deepEqual(beforeAdmission, empty);
        assert.deepEqual(s3.calls, []);
        assert.equal(spies.total(), 0);
      }

      queries.first = await query();
      assert.deepEqual(queries.first, {
        normal: [503, "qualification_admission_settled"], collision: [409, "execution_used"],
        "store-stop": [503, "stopped"], "lifecycle-stop": [503, "stopped"], "lost-ack": [502, "outcome_unknown"],
      }[mode]);
      const first = await evidence();
      const storeStop = mode === "store-stop";
      assert.equal(first.arrivals.length, storeStop ? 2 : 3);
      assert.deepEqual(first.storeCalls.map(call => call.op), storeStop ? preflightOps : createOps);
      assert.equal(first.storeCalls[2].key, key);
      const puts = ["normal", "collision", "lost-ack"].includes(mode) ? 1 : 0;
      assert.deepEqual(first.counts, { puts, deletes: 0 });
      assert.equal(first.dispatches, puts);
      const [admission] = first.admissions;
      const readback = await admin("/r2/get", { key: physical });
      if (puts) {
        assert.deepEqual(JSON.parse(admission.body), {
          profile_sha256: profileSha, deadline_at_ms: deadline, reserved_table_read_bytes: cap,
          planning_read_bytes: 16384, leaf_read_bytes: cap - 16384,
        });
        assert.equal(admission.boundary.object_key, physical);
        assert.equal(admission.boundary.record_sha256, sha(admission.body));
        assert.equal(admission.boundary.state, "pending");
        assert.equal(admission.boundary.collision, false);
      }
      if (mode === "normal" || mode === "lost-ack") {
        assert.equal(readback.text, admission.body);
        assert.equal(readback.provenance, admission.boundary.operation_id);
        if (mode === "normal") assert.deepEqual(admission.receipt, {
          key: physical, sha256: sha(admission.body), bytes: readback.size, etag: readback.etag,
        });
        else assert.deepEqual([admission.status, admission.stage, admission.state], ["crashed", "after-put", "pending"]);
      } else if (mode === "collision") {
        assert.deepEqual([admission.status, admission.recorded, readback.text, readback.provenance],
          ["collision", true, "foreign receipt", null]);
      } else {
        assert.deepEqual(readback, { observed: "absent" });
      }

      queries.replay = await query();
      assert.deepEqual(queries.replay, mode === "normal" ? [409, "execution_used"] :
        mode === "collision" ? [502, "outcome_unknown"] : queries.first);
      const after = await evidence();
      assert.equal(after.arrivals.length, storeStop ? 4 : 6);
      assert.deepEqual(after.counts, { puts, deletes: 0 });
      assert.equal(after.dispatches, puts);
      assert.deepEqual(after.storeCalls.slice(first.storeCalls.length).map(call => call.op), storeStop ? preflightOps : createOps);
      if (!storeStop) assert.equal(after.admissions.length, 2);
      if (puts) assert.equal(after.admissions[1].status, "tracked");
      assert.deepEqual(await admin("/r2/get", { key: physical }), readback);
      const lifecycle = await lc("status");
      assert.deepEqual(lifecycle.operations, {
        settled: Number(mode === "normal"), blocked: Number(mode === "collision"), pending: Number(mode === "lost-ack"),
      });
      const controlKeys = (await control.list()).objects.map(object => object.key);
      assert.deepEqual(controlKeys, puts ? [physical] : storeStop ? [stopKey] : []);
      await finish({ queries, beforeAdmission, first, after, readback, lifecycle });
    });
  }
  assert.equal(Object.keys(results).length, modes.length);
  if (receiptPath) await writeFile(receiptPath, JSON.stringify({
    node: process.version, miniflare: require("miniflare/package.json").version, workerd: require("workerd/package.json").version,
    executableSha256, defaultExecutableSha256, provenance, sourceInputs,
    manifest, role: "coordinator", root, owner, execution, cap, results,
  }, null, 2) + "\n");
});
