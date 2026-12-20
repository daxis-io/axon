import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { startBoundedChild } from "../tools/bounded-child.mjs";
import { startDispatchSpy } from "../tools/dispatch-spy.mjs";

const bin = process.env.AXON_COUNT_ADMISSION_RECEIVER_BIN;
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

  const results = {};
  for (const mode of ["normal", "collision", "store-stop", "lifecycle-stop", "lost-ack"]) {
    await t.test(mode, async st => {
      const dir = await mkdtemp(join(tmpdir(), "axon-receiver-admission-"));
      const profileDir = join(dir, "profile.json");
      const mf = new Miniflare(convertV4MiniflareOptions({
        host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false },
        resourcePersistencePath: join(dir, "runtime"),
        workers: [{
          name: "receiver", modules, modulesRoot: worker, compatibilityDate: "2026-11-01",
          bindings: {
            COUNT_LIFECYCLE_SCOPE: "qualification/receiver-admission", COUNT_STORE_ENABLED: "1",
            COUNT_STORE_ROOT: root, COUNT_STORE_EXECUTION_ID: execution, COUNT_STORE_OWNER_SHA256: owner,
            COUNT_QUALIFICATION_FAULT: mode === "lost-ack" ? "lose-response-after-put" : "",
          },
          r2Buckets: ["CONTROL", "OUTPUT"],
          durableObjects: { COUNT_LIFECYCLE: { className: "AdmissionLifecycle", useSQLite: true } },
          serviceBindings: { STORE_COORDINATOR: { name: "receiver", entrypoint: "CountCoordinatorStore" } },
        }],
      }));
      let disposal;
      const dispose = () => disposal ??= mf.dispose();
      st.after(async () => {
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
      const spies = await startDispatchSpy(st, ["leaf", "native", "table", "s3"]);
      await spies.selfCheck();
      const child = startBoundedChild(st, bin, ["--authorized-handoff", profileDir, profileSha], { env: {
        AXON_COUNT_QUALIFICATION_STORE_ENDPOINT: new URL("/v1/count-store", base).href,
        LEAF_ENDPOINTS: spies.endpoints.leaf, NATIVE_ENDPOINTS: spies.endpoints.native,
        TABLE_AWS_ENDPOINT: spies.endpoints.table, AWS_ENDPOINT_URL_S3: spies.endpoints.s3,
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
      const queries = {};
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
        assert.deepEqual(await evidence(), { arrivals: [], storeCalls: [], admissions: [], counts: { puts: 0, deletes: 0 } });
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
      if (!storeStop) assert.equal(after.admissions.length, 2);
      assert.deepEqual(await admin("/r2/get", { key: physical }), readback);
      const lifecycle = await lc("status");
      assert.deepEqual(lifecycle.operations, {
        settled: Number(mode === "normal"), blocked: Number(mode === "collision"), pending: Number(mode === "lost-ack"),
      });
      const controlKeys = (await control.list()).objects.map(object => object.key);
      assert.deepEqual(controlKeys, puts ? [physical] : storeStop ? [stopKey] : []);
      assert.deepEqual((await output.list()).objects, []);
      assert.equal(spies.total(), 0);
      assert.deepEqual((await readdir(dir)).sort(), ["profile.json", "runtime"]);

      const exit = await child.stop();
      assert.equal(exit.confirmed, true);
      assert.equal(exit.escalated, false);
      await dispose();
      for (const url of [`http://${address}/`, base]) {
        await assert.rejects(fetch(url, { signal: AbortSignal.timeout(2000) }), error => error.cause?.code === "ECONNREFUSED");
      }
      results[mode] = { queries, first, after, readback, lifecycle, controlKeys, outputKeys: [],
        externalArrivals: Object.fromEntries(Object.entries(spies.counts).map(([name, requests]) => [name, requests.length])),
        receiverExit: exit, listenersClosed: true };
    });
  }
  assert.equal(Object.keys(results).length, 5);
  if (receiptPath) await writeFile(receiptPath, JSON.stringify({
    node: process.version, miniflare: require("miniflare/package.json").version, workerd: require("workerd/package.json").version,
    executableSha256: sha(await readFile(bin)), sourceInputs: Object.fromEntries(files.map((file, i) => [file, sha(modules[i].contents)])),
    manifest, role: "coordinator", root, owner, execution, cap, results,
  }, null, 2) + "\n");
});
