// The hosted qualification invokes this file explicitly with its native and WASM artifacts.
import assert from "node:assert/strict";
import { createHash, createHmac } from "node:crypto";
import { cp, mkdir, mkdtemp, readFile, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { createRequire } from "node:module";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { test, after } from "node:test";
import { startBoundedChild } from "../../tools/bounded-child.mjs";
import { startDispatchSpy } from "../../tools/dispatch-spy.mjs";

const worker = fileURLToPath(new URL("../..", import.meta.url));
const leafBuild = process.env.COUNT_CONTROL_LEAF_BUILD;
const receipts = process.env.COUNT_CONTROL_RECEIPTS;
const bin = process.env.COUNT_CONTROL_NATIVE;
const reducerBin = process.env.COUNT_PUBLICATION_REDUCER;
const loopbackBin = process.env.COUNT_PROVIDER_LOOPBACK;
const stock = process.env.COUNT_CONTROL_STOCK;
assert.ok(leafBuild && receipts && bin && stock, "exact native/WASM artifacts and receipt directory are required");
const require = createRequire(new URL("../../../../scan-leaf-worker/package.json", import.meta.url));
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");
const sha = value => createHash("sha256").update(value).digest("hex");
const qualify = "qualification/count-control-consumers";
const controlHarness = "qualification/count-control-authority";
const root = "count-control-qualification/";
const scope = "r2://exchange/" + root;
const execution = "a".repeat(64);
const owner = "local-count-control-owner";
const bearer = "c".repeat(64);
const dispatchKey = "d".repeat(64);
const allowance = 33316;
const slot = root + "_ops/owners/" + execution;
const marker = root + "_ops/running/" + execution + "~" + owner;
const stopKey = root + "_ops/stop.json";
const claim = root + "_ops/count-read-v1/" + execution;
const pin = { scope, execution_id: execution, owner, epoch: 1, generation: 1, slot_key: slot, marker_key: marker };
const fresh = { ok: true, admitted: true, disposition: "admitted", epoch: 1, generation: 1 };
const tracked = granted => ({ ok: true, admitted: false, disposition: "tracked", granted });
const used = [409, "execution_used"];
const stopped = [503, "stopped"];
const unknown = [502, "outcome_unknown"];
const observed = [503, "qualification_admission_settled"];

const fixture = new URL("../../../../scan-leaf/tests/data/table-without-dv-small/", import.meta.url);
const part = "part-00000-517f5d32-9c95-48e8-82b4-0229cc194867-c000.snappy.parquet";
const log0 = "_delta_log/00000000000000000000.json";
const log1 = "_delta_log/00000000000000000001.json";
const log = await readFile(new URL(log0, fixture));
const data = await readFile(new URL(part, fixture));
const { add } = JSON.parse(log.toString().split("\n").find(line => line.startsWith('{"add":')));
assert.equal(JSON.parse(add.stats).numRecords, 10);
const v1 = JSON.stringify({ add: { ...add, path: "new-data.parquet" } }) + "\n";
const manifest = JSON.stringify([[log0, log], [part, data]].map(([path, bytes]) =>
  ({ byte_size: bytes.length, path, sha256: sha(bytes) })));
assert.equal(sha(manifest), "1cb406ecc6ad702d4e95bcdc713c4b863dd3368ff54875caed45e7c699f2d646");
assert.equal(data.length + 16384, 16932);
const tablePrefix = `synthetic-orders-v1/${sha(manifest)}/${sha("count control v0")}/`;
const table = "r2://tables/" + tablePrefix;
const reads = [{ key: tablePrefix + "_fixture.json", requested: 16384, bytes: Buffer.byteLength(manifest) },
  { key: tablePrefix + part, requested: data.length, bytes: data.length }];
const binding = {
  execution_id: execution, enforcement_owner: owner, scope_id: "local-scope", policy_decision_id: "local-policy",
  resource: { connection_id: "local", provider_namespace: "tables", provider_object_id: "fixture" },
  table_uri: table, delta_version: 0, manifest_sha256: sha(manifest),
  active_snapshot_sha256: sha(JSON.stringify([0, [[part, data.length, sha(data)]]])),
};

const module = (path, contents) => ({ type: "ESModule", path, ...(contents && { contents }) });
const controlModules = [`${controlHarness}/harness.mjs`, "src/count-control-authority.js",
  "src/count-control-entry.js", "src/count-lifecycle.js", "src/lib.js"].map(path => module(join(worker, path)));
const leafModules = [
  module(join(leafBuild, "leaf.mjs"), await readFile(join(worker, qualify, "leaf.mjs"), "utf8")),
  module(join(leafBuild, "joined-tables.mjs"), await readFile(join(worker, "qualification/count-admission-authority/joined-tables.mjs"), "utf8")),
  module(join(leafBuild, "private-count.js"), await readFile(new URL("../../../../scan-leaf-worker/private-count.js", import.meta.url), "utf8")),
  module(join(leafBuild, "build/index.js")),
  { type: "CompiledWasm", path: join(leafBuild, "build/index_bg.wasm") },
];

const joined = "qualification/count-admission-authority";
const publicationModules = [module(join(worker, qualify, "publication.mjs")), ...controlModules,
  ...["gate.js", "execution-probe.mjs", "joined-dispatch.mjs", "joined-exchange.mjs",
    "fixtures/count-store-239e5833/count-store.js", "fixtures/count-store-239e5833/lib.js"]
    .map(path => module(join(worker, joined, path)))];
const publicationLeaf = [module(join(leafBuild, "joined-leaf.mjs"),
  await readFile(join(worker, joined, "joined-leaf.mjs"), "utf8")), ...leafModules.slice(1)];
const verifiedReads = reads.map((read, i) => ({ ...read, sha256: sha(i ? data : manifest) }));
const results = {};
after(async () => {
  await writeFile(join(receipts, "cases.json"), JSON.stringify({
    fixture: { binding, log0: sha(log), append: sha(v1), parquet: sha(data), v0Rows: 10, v1Rows: 20 },
    allowance: { planning: 16384, leaf: 16932, combined: allowance },
    artifacts: { ...(reducerBin && { reducer: sha(await readFile(reducerBin)) }), native: sha(await readFile(bin)), ...(loopbackBin && { loopback: sha(await readFile(loopbackBin)) }), stock: sha(await readFile(stock)),
      wasm: sha(await readFile(join(leafBuild, "build/index_bg.wasm"))) },
    results,
  }, null, 2));
});

async function serve(t, handler) {
  const server = createServer((req, res) => handler(req, res).catch(error => {
    res.writeHead(500).end(String(error.stack));
  }));
  await new Promise((resolve, reject) => server.once("error", reject).listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise(resolve => { server.closeAllConnections(); server.close(resolve); }));
  return "http://127.0.0.1:" + server.address().port;
}

async function boot(t, { admission = true, budget = false, profileCap = allowance,
  deploymentCap = allowance, variants = {}, publication = false, provider = false } = {}) {
  const name = t.name;
  const dir = await mkdtemp(join(receipts, "state-" + name + "-"));
  const source = join(dir, "source");
  await mkdir(join(source, "_delta_log"), { recursive: true });
  await Promise.all([[log0, log], [part, data], [log1, v1], ["new-data.parquet", data]].map(([file, body]) =>
    writeFile(join(source, file), body)));
  const profile = JSON.stringify({
    port: 0, bearer_sha256: sha(bearer), source_directory: source, manifest_json: manifest,
    binding, deadline_at_ms: Date.now() + 60_000, max_scan_bytes: profileCap, max_arrow_ipc_bytes: 4096,
    hosted: { plan: "one_wasm_scan_one_native_count_reducer", planning_read_bytes: 16384,
      output_root: scope, control_bucket: "control" },
  });
  const profilePath = join(dir, "profile.json");
  await writeFile(profilePath, profile, { mode: 0o600 });
  const service = (target, entrypoint) => ({ name: target, entrypoint });
  const reducerCaller = sha("local reducer " + name);
  const denials = [];
  const nativeCalls = [];
  const storeCalls = [];
  const trace = [];
  const calls = [];
  const storeArrivals = [];
  const faults = {};
  const config = { modulesRoot: worker, compatibilityDate: "2026-11-01" };
  const providerWorkers = [
    {
      ...config, name: "egress", modules: ["count-egress.js", "count-authority-env.js"].map(path => module(join(worker, "src", path))),
      bindings: { COUNT_STAGING_ENABLED: "1", COUNT_AUTHORITY_ADMISSION: "1" },
      serviceBindings: { COUNT_DISPATCH: service("dispatch", "CountDispatch"),
        COUNT_ADMISSION_AUTHORITY: service("authority", "CountControlCoordinator") },
    }, {
      ...config, name: "leaf-trace", modules: [module(join(worker, "provider-leaf.mjs"), `
        import { WorkerEntrypoint } from "cloudflare:workers";
        export class CountLeaf extends WorkerEntrypoint {
          async runCount(bytes, reservation) {
            await this.env.TRACE.fetch("http://trace/", { method: "POST", body: bytes });
            return this.env.LEAF.runCount(bytes, reservation);
          }
        }
      `)],
      serviceBindings: { LEAF: service("leaf", "CountLeaf"), TRACE: async request => {
        const wire = await request.text();
        trace.push({ wire, sha256: sha(wire), deadline: JSON.parse(wire).deadline_at_ms });
        return new Response(null, { status: 204 });
      } },
    },
  ];
  const dispatchServices = {
    COUNT_DISPATCH_AUTHORITY: service("authority", "CountControlDispatch"),
    STOP_STATUS: service("authority", "CountControlStop"), COUNT_LEAF: service(provider ? "leaf-trace" : "leaf", "CountLeaf"),
  };
  const dispatcher = (name, { bindings, omit, stop } = {}) => ({
    ...config, name,
    modules: ["src/count-dispatch.js", "src/lib.js"].map(path => module(join(worker, path))),
    bindings: { COUNT_DISPATCH_MODE: "authority-budget", OUTPUT_URI_PREFIX: scope,
      COUNT_OWNER_SHA256: sha(owner), COUNT_DISPATCH_HMAC_KEY: dispatchKey, ...bindings },
    serviceBindings: Object.fromEntries(Object.entries({ ...dispatchServices, ...(stop && { STOP_STATUS: stop }) })
      .filter(([key]) => key !== omit)),
  });
  const mf = new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false }, resourcePersistencePath: dir,
    workers: [{
      ...config, name: "bridge", modules: [module(join(worker, qualify, budget ? "budget-bridge.mjs" : "bridge.mjs"))],
      serviceBindings: { COORDINATOR: service("authority", "CountControlCoordinator"),
        STOP: service("authority", "CountControlStop"),
        ...(publication && { PUBLICATION: service("authority", "PublicationCoordinator"),
          REDUCER: service("authority", "PublicationReducer") }),
        ...(provider && { EGRESS: service("egress", "CountEgress") }),
        ...(budget ? { DISPATCH: service("dispatch", "CountDispatch"), ...Object.fromEntries(
          Object.keys(variants).map(name => ["TEST_" + name, service(name, "CountDispatch")])) }
          : { LEAF: service("leaf", "CountLeaf") }) },
    }, {
      ...config, name: "authority", modules: publication ? publicationModules : controlModules,
      bindings: { COUNT_CONTROL_ENABLED: "1", COUNT_CONTROL_ADMISSION: admission ? "1" : "0",
        COUNT_CONTROL_SCOPE: scope, COUNT_CONTROL_EXECUTION_ID: execution, COUNT_CONTROL_OWNER: owner,
        ...(publication && { COUNT_EXECUTION_PROBE: "1", COUNT_JOINED_DISPATCH: "1", COUNT_JOINED_EXCHANGE: "1",
          COUNT_STORE_ENABLED: "1", COUNT_STORE_ROOT: root, COUNT_STORE_EXECUTION_ID: execution, COUNT_STORE_OWNER_SHA256: sha(owner),
          COUNT_JOINED_TABLE_READS: JSON.stringify(verifiedReads), PROFILE: sha(profile), MANIFEST: sha(manifest),
          TABLE_URI: table, REDUCER_CALLER: reducerCaller, LEAF_SHARED_SECRET: "fixture-only" }),
        ...(budget && { COUNT_CONTROL_BUDGET_DISPATCH: "1", COUNT_CONTROL_BUDGET_MAX_BYTES: String(deploymentCap) }) },
      durableObjects: { COUNT_CONTROL_AUTHORITY: { className: "CountControlAuthority", useSQLite: true } },
      ...(publication && { serviceBindings: { PROBES: async request => {
        denials.push(await request.json());
        return new Response(null, { status: 204 });
      } } }),
      r2Buckets: { CONTROL: "control", ...(publication && { OUTPUT: "output" }) },
    }, {
      ...config, name: "operator", modules: [module(join(worker, controlHarness, "caller.mjs"))],
      serviceBindings: { OPERATOR: service("authority", "CountControlOperator") },
    }, {
      ...config, name: "leaf", modulesRoot: leafBuild, modules: provider ? leafModules.slice(2) : publication ? publicationLeaf : leafModules,
      bindings: { LEAF_SHARED_SECRET: "fixture-only", TABLE_URI_PREFIX: table,
        ...(publication && { COUNT_JOINED_EXCHANGE: "1", COUNT_TABLE_FIXTURE: JSON.stringify(reads),
          MAX_CONCURRENT_SCANS: "1", MAX_BUFFERED_BYTES: "16777216" }),
        OUTPUT_URI_PREFIX: scope, QUALIFICATION_READS: JSON.stringify(reads) },
      r2Buckets: { TABLES: "tables", ...(provider ? { OUTPUT: "claims" } : !publication && { CLAIMS: "claims" }) },
      serviceBindings: { STOP_STATUS: service("authority", "CountControlStop"),
        ...(publication && { AUTHORITY: service("authority", name === "publication-sealed-v0" ? "ProbedPublicationLeaf" : "PublicationLeaf") }),
        TRACE: async request => {
          const kind = new URL(request.url).pathname.slice(1);
          trace.push({ kind, ...await request.json() });
          if (kind === "invocation" && faults.stopAtClaim) await install();
          if (kind === "invocation" && faults.unknownAtClaim) await inspect("testFault", { kind: "head-fails", key: stopKey });
          if (kind === "table" && faults.stopAfterClaim && trace.filter(e => e.kind === "table").length === 2) {
            await install();
          }
          return new Response(null, { status: 204 });
        } },
    }, ...(provider ? providerWorkers : []), ...(budget ? [dispatcher("dispatch"), ...Object.entries(variants).map(([name, options]) => dispatcher(name, options))] : [])],
  }));
  t.after(() => mf.dispose());
  const tables = await mf.getR2Bucket("TABLES", "leaf");
  const claims = publication ? await mf.getR2Bucket("OUTPUT", "authority") : await mf.getR2Bucket(provider ? "OUTPUT" : "CLAIMS", "leaf");
  const control = await mf.getR2Bucket("CONTROL", "authority");
  await Promise.all([[log0, log], [part, data], [log1, v1], ["new-data.parquet", data], ["_fixture.json", manifest]]
    .map(([key, bytes]) => tables.put(tablePrefix + key, bytes)));
  const runtimes = await Promise.all(["bridge", "authority", "operator"].map(id => mf.getWorker(id)));
  const [bridge, authority, operator] = runtimes;
  const post = (target, body) => target.fetch("http://test.invalid/", { method: "POST", body: JSON.stringify(body) });
  const inspect = async (method, ...args) => (await post(authority, { method, args })).json();
  const install = async () => {
    const result = await (await post(operator, { target: "OPERATOR", method: "installStop", args: [{
      scope, epoch: 1, request_id: sha(name), stopped_by: "test operator", reason: name,
    }] })).json();
    assert.equal(result.ok, true, JSON.stringify(result));
    return result;
  };
  const stopStatus = async () => {
    const response = await bridge.fetch("http://test.invalid/stop");
    return [response.status, response.headers.get("x-axon-stop-root-v1")];
  };
  const taskHeaders = ["x-axon-count-signature-v1", "x-axon-count-profile-sha256", "x-axon-count-read-bytes",
    "x-axon-count-epoch", "x-axon-count-generation"];
  const sendDispatch = (body, headers, name = "dispatch") =>
    bridge.fetch("http://test.invalid/" + name, { method: "POST", body, headers });
  const readBody = async req => {
    const chunks = [];
    let length = 0;
    for await (const chunk of req) {
      length += chunk.length;
      assert.ok(length <= 64 * 1024);
      chunks.push(chunk);
    }
    return Buffer.concat(chunks);
  };
  const forwardStore = async (route, req, res, body) => {
    const wire = JSON.parse(body);
    const headers = Object.fromEntries(Object.entries(req.headers)
      .filter(([key]) => key === "x-leaf-shared-secret" || key.startsWith("x-axon-count-")));
    const entry = { route, op: wire.op, key: wire.args.key, task: headers["x-axon-count-reducer-task"] };
    if (wire.op === "publication_verified") entry.planningBytes = wire.args.planning_read_bytes;
    storeCalls.push(entry);
    if (faults.stopBeforePublish && wire.op === "cas" && wire.args.key.endsWith("/_execution.json") &&
        JSON.parse(Buffer.from(wire.args.body_hex, "hex")).state.Published) await install();
    const reply = await sendDispatch(body, headers, route);
    const result = await reply.text();
    entry.status = JSON.parse(result).status;
    res.writeHead(reply.status).end(result);
  };
  const authorize = body => sendDispatch(body, {}, "authorize");
  let reducer, address;
  if (publication) {
    const store = await serve(t, async (req, res) => {
      assert.equal(req.url, "/v1/count-store");
      assert.equal(req.method, "POST");
      await forwardStore("native", req, res, await readBody(req));
    });
    reducer = startBoundedChild(t, reducerBin, [], { env: {
      LEAF_SHARED_SECRET: "fixture-only", TABLE_URI_PREFIX: `file://${dir}/reducer-no-tables/`,
      OUTPUT_URI_PREFIX: scope, LISTEN_ADDR: "127.0.0.1:0", MAX_CONCURRENT_SCANS: "1",
      MAX_BUFFERED_BYTES: "16777216", STOP_CHECK_MS: "0", REQUEST_TIMEOUT_MS: "10000",
      SCRATCH_DIR: join(dir, "reducer-scratch"), AXON_COUNT_REDUCER_CALLER: reducerCaller,
      AXON_COUNT_REDUCER_EXECUTION: execution, AXON_COUNT_REDUCER_STORE_ENDPOINT: store + "/v1/count-store",
    } });
    address = await reducer.announce(line => {
      assert.match(line, /^127\.0\.0\.1:[1-9][0-9]{0,4}$/);
      return "http://" + line;
    }).catch(error => { throw new Error(reducer.stderrText(), { cause: error }); });
  }
  const relay = await serve(t, async (req, res) => {
    const path = req.url;
    const routes = budget ? ["admit", "bind", "dispatch"] : ["admit", "leaf"];
    const publicationRoute = publication && ({ "/v1/count-store": "coordinator", "/probe-leaf/v3/count": "dispatch",
      "/probe-native/v3/tasks": "authorize" })[path];
    if (provider) {
      const route = { "/v1/count-admit": "admit", "/v1/count-bind": "bind", "/v3/count": "dispatch" }[path];
      assert.ok(route, path);
      const wire = (await readBody(req)).toString();
      const headers = Object.fromEntries(taskHeaders.filter(key => req.headers[key]).map(key => [key, req.headers[key]]));
      const entry = { route, wire, body: JSON.parse(wire), headers, sha256: sha(wire) };
      calls.push(entry);
      await faults.beforeProvider?.(entry);
      const reply = await bridge.fetch("http://axon-count-dispatch.invalid" + path, { method: req.method, body: wire, headers });
      entry.status = reply.status;
      const result = await reply.text();
      entry.reply = JSON.parse(result);
      if (faults.dropProvider === route) return res.destroy();
      return res.writeHead(reply.status).end(result);
    }
    if (!publicationRoute && !routes.some(route => path === "/v1/control-qualification/" + route && !(publication && route === "dispatch"))) {
      storeArrivals.push(path);
      res.writeHead(404).end();
      return;
    }
    const route = publicationRoute || path.split("/").at(-1);
    assert.equal(req.method, "POST");
    const body = await readBody(req);
    if (route === "coordinator") return forwardStore(route, req, res, body);
    if (route === "authorize") {
      assert.equal(req.headers["x-leaf-shared-secret"], "fixture-only");
      const task = JSON.parse(body);
      const drift = structuredClone(task);
      drift.identity.invocation_id = "f1-i2";
      assert.equal((await authorize(JSON.stringify(drift))).status, 403);
      const permit = await authorize(body);
      if (permit.status !== 200 || await permit.json() !== true) return res.writeHead(403).end();
      if (faults.stopAtNative) await install();
      const entry = { task, bodySha256: sha(body), complete: false };
      nativeCalls.push(entry);
      const reply = await fetch(address + "/v3/tasks", { method: "POST", body, redirect: "error",
        headers: { "x-leaf-shared-secret": "fixture-only", "content-type": "application/json" },
        signal: AbortSignal.timeout(5000) });
      const result = await reply.text();
      Object.assign(entry, { complete: true, result: JSON.parse(result), status: reply.status });
      const metrics = reply.headers.get("x-axon-export-metrics");
      return res.writeHead(reply.status, { "content-type": "application/json",
        ...(metrics && { "x-axon-export-metrics": metrics }) }).end(result);
    }
    const entry = { route };
    calls.push(entry);
    entry.wire = body.toString();
    entry.body = JSON.parse(body);
    entry.sha256 = sha(body);
    if (route === "admit") {
      const { budget: proposed, ...identity } = entry.body;
      assert.deepEqual(identity, pin);
      assert.equal(proposed !== undefined, budget);
    }
    if (!publication && (route === "leaf" || route === "dispatch")) {
      entry.planningBytes = Number(req.headers["x-axon-qualification-planning-bytes"]);
      assert.ok(Number.isSafeInteger(entry.planningBytes) && entry.planningBytes >= log.length + data.length &&
        entry.planningBytes <= 16384);
    }
    if (route === "leaf" && faults.stopBeforeLeaf) await install();
    if (route === "leaf" && faults.unknownBeforeLeaf) {
      await inspect("testFault", { kind: "head-fails", key: stopKey });
    }
    let reply;
    if (route === "dispatch") {
      entry.headers = Object.fromEntries(taskHeaders.map(name => [name, req.headers[name]]));
      assert.ok(Object.values(entry.headers).every(value => typeof value === "string"));
      await faults.beforeDispatch?.(entry, sendDispatch);
      reply = await sendDispatch(body, entry.headers, faults.dispatchTarget);
    } else {
      reply = await bridge.fetch("http://test.invalid/" + route, { method: "POST", body });
    }
    entry.status = reply.status;
    const result = await reply.text();
    entry.reply = JSON.parse(result);
    if (publication && route === "dispatch") {
      const metrics = reply.headers.get("x-axon-export-metrics");
      return res.writeHead(reply.status, { "content-type": "application/json",
        ...(metrics && { "x-axon-export-metrics": metrics }) }).end(result);
    }
    if (route === "leaf" || route === "dispatch") {
      if (faults.dropDispatchReply) return res.destroy();
      return res.end(reply.status === 200 ? "observed" : reply.status === 503 && entry.reply.error === "stopped" ? "stopped" : "unknown");
    }
    if ((route === "admit" && faults.dropReply) || (route === "bind" && faults.dropBindReply)) return res.destroy();
    if (faults.timeoutReply) {
      await new Promise(resolve => res.once("close", resolve));
      return;
    }
    if (faults.malformedReply) return res.end('{"ok":true,"admitted":true,"disposition":"admitted","epoch":1,"generation":1,"extra":true}');
    res.end(JSON.stringify(entry.reply));
  });
  const forwarder = provider && startBoundedChild(t, loopbackBin,
    ["tests::serve_with_local_intercept", "--ignored", "--exact", "--nocapture"],
    { env: { COUNT_AUTHORITY_ADMISSION: "1", AXON_COUNT_TEST_INTERCEPT: new URL(relay).host } });
  let loopback;
  if (forwarder) {
    const lines = createInterface({ input: forwarder.child.stdout });
    const timer = setTimeout(() => lines.close(), 5000);
    try {
      for await (const line of lines) {
        if (/^COUNT_TEST_LISTEN=127\.0\.0\.1:[0-9]+$/.test(line)) {
          loopback = line.slice("COUNT_TEST_LISTEN=".length);
          break;
        }
      }
    } finally {
      clearTimeout(timer);
      lines.close();
    }
    assert.ok(loopback, forwarder.stderrText());
  }
  const spies = await startDispatchSpy(t, ["s3", "output", "table", "leaf", "native"]);
  const directControl = [];
  const controlEndpoint = await serve(t, async (req, res) => {
    directControl.push({ method: req.method, path: req.url });
    req.resume();
    res.writeHead(403, { "content-type": "application/xml" }).end("<Error><Code>AccessDenied</Code></Error>");
  });
  const selfCheck = await fetch(controlEndpoint + "/self-check");
  assert.equal(selfCheck.status, 403);
  await selfCheck.arrayBuffer();
  assert.deepEqual(directControl.splice(0), [{ method: "GET", path: "/self-check" }]);
  await spies.selfCheck();
  const children = [];
  const spawn = async (useStock = false) => {
    const target = provider || useStock ? stock : bin;
    const audit = join(dir, `native-${children.length}.strace`);
    const configDir = join(worker, "../config");
    const env = provider ? { COUNT_AUTHORITY_ADMISSION: "1", COUNT_LOOPBACK_LISTEN: loopback,
      LEAF_SHARED_SECRET: "fixture-only", COUNT_DISPATCH_HMAC_KEY: dispatchKey } : {
      AXON_COUNT_QUALIFICATION_CONTROL_ENDPOINT: relay,
      AWS_ENDPOINT_URL_S3: spies.endpoints.s3, CONTROL_AWS_ENDPOINT: controlEndpoint,
      OUTPUT_AWS_ENDPOINT: spies.endpoints.output, TABLE_AWS_ENDPOINT: spies.endpoints.table,
      LEAF_ENDPOINTS: spies.endpoints.leaf, NATIVE_ENDPOINTS: spies.endpoints.native,
      ...(budget && { AXON_COUNT_QUALIFICATION_BUDGET_DISPATCH: publication ? "publication" : "1",
        LEAF_SHARED_SECRET: "fixture-only", COUNT_DISPATCH_HMAC_KEY: dispatchKey }),
      ...(useStock && {
        AWS_ACCESS_KEY_ID: "stock-fixture-key", AWS_SECRET_ACCESS_KEY: "stock-fixture-secret",
        AWS_REGION: "us-east-1", AWS_ALLOW_HTTP: "true", AWS_CONDITIONAL_PUT: "etag",
        AWS_VIRTUAL_HOSTED_STYLE_REQUEST: "false", TABLES: "orders=" + table,
        OUTPUT_URI_PREFIX: scope, CONTROL_BUCKET: "control", LEAF_SHARED_SECRET: "fixture-only",
        COUNT_DISPATCH_HMAC_KEY: "d".repeat(64),
        PRICING_CONFIG: join(configDir, "pricing.json"), SPEND_GUARD_CONFIG: join(configDir, "spend-guard.local.json"),
      }),
    };
    const child = startBoundedChild(t, "/usr/bin/strace", ["-D", "-f", "-e", "trace=openat,openat2", "-o",
      audit, target, "--authorized-handoff", profilePath, sha(profile)], { env });
    children.push({ child, audit, credentialNames: Object.keys(env).filter(k => /ACCESS_KEY|SESSION_TOKEN/.test(k)).sort() });
    const addr = await child.announce(line => {
      assert.match(line, /^127\.0\.0\.1:[0-9]+$/);
      return line;
    }).catch(error => { throw new Error(child.stderrText(), { cause: error }); });
    return { child, query: async ({ cap = allowance, deadline = Date.now() + 8500, ask = binding } = {}) => {
      const reply = await fetch(`http://${addr}/private/v1/authorized-count`, {
        method: "POST", headers: { authorization: "Bearer " + bearer },
        body: JSON.stringify({ binding: ask, max_scan_bytes: cap, deadline_at_ms: deadline,
          sql: "SELECT COUNT(*) AS row_count FROM axon_table" }),
        signal: AbortSignal.timeout(12_000),
      });
      if (provider && reply.status === 202) return [202, await reply.text()];
      if (publication && reply.status === 200) {
        return [200, Buffer.from(await reply.arrayBuffer()), Object.fromEntries(reply.headers)];
      }
      return [reply.status, (await reply.json()).error];
    } };
  };
  const snapshot = async () => ({ rows: await inspect("testRows"), operations: await inspect("testLog"),
    keys: (await control.list()).objects.map(o => o.key).sort(), trace: structuredClone(trace),
    claims: (await claims.list()).objects.map(o => o.key) });
  const record = async (details, { localTableOpens = false, stockControl = false } = {}) => {
    if (publication) {
      const exit = await reducer.stop();
      assert.ok(exit.confirmed && !exit.escalated);
      Object.assign(details, { nativeCalls, storeCalls, reducerExit: exit });
    }
    const audits = [];
    for (const { child, audit, credentialNames } of children) {
      assert.equal((await child.stop()).confirmed, true);
      const lines = (await readFile(audit, "utf8")).split("\n");
      assert.ok(lines.some(line => line.includes(profilePath)), "the native open audit must see the profile");
      const tableOpens = lines.filter(line => [log0, log0.split("/").at(-1), log1.split("/").at(-1), part, "new-data.parquet"]
        .some(path => line.includes('"' + path + '"')));
      audits.push({ credentialNames, tableOpens });
    }
    assert.equal(audits.some(a => a.tableOpens.length > 0), localTableOpens, JSON.stringify(audits));
    assert.ok(audits.every(a => a.credentialNames.length === (stockControl ? 2 : 0)));
    assert.deepEqual(storeArrivals, []);
    assert.equal(spies.total(), 0, JSON.stringify(spies.counts));
    assert.deepEqual(directControl, stockControl ? [{ method: "GET", path: "/control/" + stopKey }] : []);
    const state = await snapshot();
    results[name] = { ...details, calls, nativeAudits: audits, direct: { ...spies.counts, control: directControl }, storeArrivals, ...state };
  };
  return { spawn, faults, calls, trace, loopback, inspect, install, denials, nativeCalls, storeCalls, authorize, source, stopStatus, snapshot, record, control, claims, sendDispatch,
    profileSha: sha(profile), async bridgeLeaf() {
      return (await bridge.fetch("http://test.invalid/leaf", { method: "POST", body: "{}" })).status;
    },
    async replay() {
      const sent = calls.find(call => call.route === (budget ? "dispatch" : "leaf"));
      const body = sent.wire;
      assert.equal(sha(body), sent.sha256);
      const reply = budget ? await sendDispatch(body, sent.headers)
        : await bridge.fetch("http://test.invalid/leaf", { method: "POST", body });
      return [reply.status, (await reply.json()).error];
    } };
}

function grants(state, expected) {
  assert.deepEqual(state.rows.control_admission.map(row => row.granted), expected);
}

function puts(state, keys) {
  assert.deepEqual(state.operations.filter(op => op.op === "put").map(op => op.key), keys);
  assert.equal(state.operations.filter(op => op.op === "delete").length, 0);
}

function noLeaf(s) {
  assert.deepEqual(s.trace, []);
  assert.equal(s.calls.filter(call => ["leaf", "dispatch"].includes(call.route)).length, 0);
}

test("budget-one-byte-short", async t => {
  const s = await boot(t);
  const { query } = await s.spawn();
  const before = await s.snapshot();
  assert.deepEqual(await query({ cap: allowance - 1 }), [413, "read_limit_exceeded"]);
  assert.deepEqual(await s.snapshot(), before);
  assert.deepEqual(s.calls, []);
  await s.record({ status: 413, requested: allowance - 1 });
});

test("wrong-request-identity", async t => {
  const s = await boot(t);
  const { query } = await s.spawn();
  const before = await s.snapshot();
  assert.deepEqual(await query({ ask: { ...binding, execution_id: "b".repeat(64) } }), [403, "scope_mismatch"]);
  assert.deepEqual(await query({ ask: { ...binding, delta_version: 1 } }), [409, "snapshot_mismatch"]);
  assert.deepEqual(await s.snapshot(), before);
  assert.deepEqual(s.calls, []);
  await s.record({ status: [403, 409] });
});

async function realV0(t, budget, dropDispatchReply = false) {
  const s = await boot(t, { budget });
  const { query } = await s.spawn();
  const before = await s.snapshot();
  const unbound = await s.stopStatus();
  assert.deepEqual(unbound, [503, null]);
  const afterUnbound = await s.snapshot();
  assert.deepEqual(afterUnbound.rows, before.rows);
  assert.deepEqual(afterUnbound.keys, []);
  puts(afterUnbound, []);
  noLeaf(s);
  const deadline = Date.now() + 8500;
  s.faults.dropDispatchReply = dropDispatchReply;
  assert.deepEqual(await query({ deadline }), dropDispatchReply ? unknown : observed, JSON.stringify({ calls: s.calls, trace: s.trace }));
  assert.deepEqual(s.calls.map(call => call.route), budget ? ["admit", "bind", "dispatch"] : ["admit", "leaf"]);
  assert.deepEqual(s.calls[0].reply, fresh);
  const clear = await s.stopStatus();
  assert.deepEqual(clear, [204, scope]);
  const state = await s.snapshot();
  grants(state, [1]);
  puts(state, [slot, marker]);
  assert.deepEqual(state.keys, [slot, marker].sort());
  for (const effect of state.rows.control_effects) {
    const object = await s.control.get(effect.object_key);
    assert.deepEqual([await object.text(), object.version, object.etag, object.customMetadata.attempt],
      [effect.body, effect.version, effect.etag, effect.attempt_id]);
  }
  assert.deepEqual(state.claims, [claim]);
  assert.deepEqual(s.trace.slice(0, 4).map(event => event.kind), ["invocation", "claim", "table", "table"]);
  const [invocation, claimed, manifestRead, partRead] = s.trace;
  // An R2 binding exception is ambiguous to the stock writer. Every repeat is refused
  // in the adapter before reaching R2. Neither the claim nor the leaf dispatch repeats.
  const [proposed, ...refusals] = s.trace.slice(4, -1);
  assert.equal(proposed.kind, "refused-part");
  assert.equal(refusals.length, 3);
  for (const refusal of refusals) assert.deepEqual(refusal, proposed);
  const wasm = s.trace.at(-1);
  assert.equal(wasm.kind, "wasm");
  const dispatched = s.calls.at(-1);
  const task = dispatched.body;
  const allocation = dispatched.sha256 + ":16932";
  assert.deepEqual(invocation, { kind: "invocation", allocation, identity: task.identity, deadline });
  assert.equal(task.deadline_at_ms, deadline);
  assert.deepEqual(claimed, { kind: "claim", key: claim, body: allocation, created: true });
  assert.equal(await (await s.claims.get(claim)).text(), allocation);
  assert.deepEqual([manifestRead, partRead], reads.map(({ key, requested, bytes }) => ({
    kind: "table", key, range: { offset: 0, length: requested }, requested, returned: bytes, status: "complete",
  })));
  assert.equal(manifestRead.requested + partRead.requested, 16932);
  assert.deepEqual(JSON.parse(proposed.body.split("\n")[1]), { keys: [], states: [{ Count: 10 }] });
  assert.equal(wasm.status, 200);
  assert.ok(JSON.parse(wasm.metrics).wasm_memory_bytes > 0);
  assert.deepEqual(wasm.body.identity, task.identity);
  assert.match(wasm.body.outcome.Err.message, /qualification_output_refused/);

  if (budget) {
    const [row] = state.rows.control_dispatch;
    assert.deepEqual(JSON.parse(row.receipt), {
      scope, execution_id: execution, owner, owner_sha256: sha(owner), epoch: 1, generation: 1,
      profile_sha256: s.profileSha, deadline_at_ms: deadline, reserved_table_read_bytes: 33316,
      planning_read_bytes: 16384, leaf_read_bytes: 16932,
    });
    assert.deepEqual([JSON.parse(row.task), row.spent], [{
      sha256: dispatched.sha256, bytes: Buffer.byteLength(dispatched.wire), identity: task.identity,
    }, 1]);
    assert.equal(await s.bridgeLeaf(), 404);
    await s.inspect("testAbort");
  }
  assert.deepEqual(await query(), used);
  assert.deepEqual(s.calls.at(-1).reply, tracked(true));
  assert.equal(s.calls.filter(call => call.route === (budget ? "dispatch" : "leaf")).length, 1);
  const replayStart = s.trace.length;
  const replay = await s.replay();
  if (budget) {
    assert.deepEqual(replay, [403, "count_dispatch_refused"]);
    assert.deepEqual(s.trace.slice(replayStart), []);
  } else {
    assert.deepEqual(replay, [409, "count_read_already_claimed"]);
    assert.deepEqual(s.trace.slice(replayStart).map(event => event.kind), ["invocation", "claim", "wasm"]);
    assert.deepEqual(s.trace[replayStart + 1], { ...claimed, created: false });
  }
  assert.equal(await (await s.claims.get(claim)).text(), allocation);
  await s.record({ unbound, afterUnbound, clear, replay, deadline, countState: 10 }, { localTableOpens: true });
}

test("unbound-clear-and-real-v0-leaf", t => realV0(t, false));

async function untilPaused(s) {
  const deadline = Date.now() + 4000;
  while (!await s.inspect("testPaused")) {
    assert.ok(Date.now() < deadline, "authority did not reach the held effect");
    await delay(10);
  }
}

test("concurrent-native-and-restart", async t => {
  const s = await boot(t);
  const { query, child } = await s.spawn();
  await s.inspect("testArm", { op: "sent", key: slot });
  const pending = query();
  await untilPaused(s);
  try {
    assert.deepEqual(await query(), used);
    assert.deepEqual(s.calls.find(call => call.reply)?.reply, tracked(false));
    noLeaf(s);
  } finally {
    await s.inspect("testRelease");
  }
  assert.deepEqual(await pending, observed, JSON.stringify(s.trace));
  const before = await s.snapshot();
  await s.inspect("testAbort");
  assert.equal((await child.stop()).confirmed, true);
  const next = await s.spawn();
  assert.deepEqual(await next.query(), used);
  assert.deepEqual(s.calls.at(-1).reply, tracked(true));
  const state = await s.snapshot();
  grants(state, [1]);
  puts(before, [slot, marker]);
  puts(state, []);
  assert.deepEqual(state.keys, before.keys);
  assert.deepEqual(state.trace, before.trace);
  assert.deepEqual(state.claims, [claim]);
  assert.equal(s.calls.filter(call => call.route === "leaf").length, 1);
  await s.record({ beforeRestart: before }, { localTableOpens: true });
});

test("definite-admit-refusal", async t => {
  const s = await boot(t, { admission: false });
  const { query } = await s.spawn();
  const before = await s.snapshot();
  assert.deepEqual(await query(), [503, "scoped_admission_refused"]);
  assert.equal(s.calls.length, 1);
  assert.deepEqual(s.calls[0].reply, { ok: false, admitted: false, error: "admission_disabled" });
  assert.deepEqual(await s.snapshot(), before);
  noLeaf(s);
  await s.record({});
});

test("timeout-during-slot-write", async t => {
  const s = await boot(t);
  const { query } = await s.spawn();
  await s.inspect("testArm", { op: "landed", key: slot });
  const pending = query({ deadline: Date.now() + 2400 });
  await untilPaused(s);
  try {
    assert.deepEqual(await pending, unknown);
    assert.deepEqual(s.calls.map(call => call.route), ["admit"]);
    const inFlight = await s.snapshot();
    grants(inFlight, [0]);
    puts(inFlight, [slot]);
    assert.deepEqual(inFlight.keys, [slot]);
  } finally {
    await s.inspect("testRelease");
  }
  const ends = Date.now() + 4000;
  while (s.calls[0].reply === undefined) {
    assert.ok(Date.now() < ends, "late admission never completed");
    await delay(10);
  }
  assert.deepEqual(s.calls[0].reply, fresh);
  assert.deepEqual(await query(), used);
  assert.deepEqual(s.calls[1].reply, tracked(true));
  const state = await s.snapshot();
  grants(state, [1]);
  puts(state, [slot, marker]);
  noLeaf(s);
  await s.record({});
});

test("unknown-stop-at-admit", async t => {
  const s = await boot(t);
  const { query } = await s.spawn();
  await s.inspect("testFault", { kind: "head-fails", key: stopKey });
  assert.deepEqual(await query(), unknown);
  assert.equal(s.calls[0].reply.error, "stop_unknown");
  const state = await s.snapshot();
  puts(state, []);
  grants(state, []);
  assert.deepEqual(state.keys, []);
  noLeaf(s);
  await s.record({});
});

test("physical-stop-before-admit", async t => {
  const s = await boot(t);
  const { query } = await s.spawn();
  await s.control.put(stopKey, "fixture: even a malformed physical STOP is present");
  assert.deepEqual(await query(), stopped);
  assert.deepEqual(await s.stopStatus(), [423, scope]);
  const state = await s.snapshot();
  grants(state, []);
  puts(state, []);
  assert.deepEqual(state.keys, [stopKey]);
  noLeaf(s);
  await s.record({});
});

test("stop-during-admit", async t => {
  const s = await boot(t);
  const { query } = await s.spawn();
  await s.inspect("testArm", { op: "landed", key: slot });
  const pending = query();
  await untilPaused(s);
  try {
    await s.install();
  } finally {
    await s.inspect("testRelease");
  }
  assert.deepEqual(await pending, stopped);
  const state = await s.snapshot();
  grants(state, [0]);
  puts(state, [slot, stopKey]);
  assert.deepEqual(state.keys, [slot, stopKey].sort());
  noLeaf(s);
  await s.record({});
});

test("ambiguous-slot-write", async t => {
  const s = await boot(t);
  const { query } = await s.spawn();
  await s.inspect("testFault", { kind: "ack-lost", key: slot });
  assert.deepEqual(await query(), unknown);
  assert.equal(s.calls.length, 1);
  assert.equal(s.calls[0].reply.error, "held");
  const held = await s.snapshot();
  assert.equal(held.rows.control_effects.find(row => row.kind === "slot").state, "held");
  assert.deepEqual(await query(), used);
  assert.deepEqual(s.calls[1].reply, tracked(false));
  const state = await s.snapshot();
  grants(state, [0]);
  puts(state, [slot]);
  assert.deepEqual(state.keys, [slot]);
  noLeaf(s);
  await s.record({ held });
});

for (const [name, fault] of [
  ["lost-admit-reply", "dropReply"], ["malformed-admit-reply", "malformedReply"], ["timeout-admit-reply", "timeoutReply"],
]) {
  test(name, async t => {
    const s = await boot(t);
    const { query } = await s.spawn();
    s.faults[fault] = true;
    assert.deepEqual(await query({ deadline: Date.now() + 2400 }), unknown);
    assert.equal(s.calls.length, 1);
    assert.deepEqual(s.calls[0].reply, fresh);
    s.faults[fault] = false;
    assert.deepEqual(await query(), used);
    assert.deepEqual(s.calls[1].reply, tracked(true));
    const state = await s.snapshot();
    grants(state, [1]);
    puts(state, [slot, marker]);
    noLeaf(s);
    await s.record({});
  });
}

for (const [name, fault, error] of [
  ["stop-before-leaf-claim", "stopBeforeLeaf", "stopped"],
  ["unknown-stop-before-leaf-claim", "unknownBeforeLeaf", "stop_unknown"],
]) {
  test(name, async t => {
    const s = await boot(t);
    const { query } = await s.spawn();
    s.faults[fault] = true;
    assert.deepEqual(await query(), error === "stopped" ? stopped : unknown, JSON.stringify(s.trace));
    assert.deepEqual(s.calls[0].reply, fresh);
    assert.deepEqual(s.trace.map(event => event.kind), ["invocation", "wasm"]);
    assert.deepEqual(s.trace[1].body, { error });
    const state = await s.snapshot();
    grants(state, [1]);
    puts(state, error === "stopped" ? [slot, marker, stopKey] : [slot, marker]);
    assert.deepEqual(state.claims, []);
    await s.record({}, { localTableOpens: true });
  });
}

test("stop-after-claim-prevents-part-write", async t => {
  const s = await boot(t);
  const { query } = await s.spawn();
  s.faults.stopAfterClaim = true;
  assert.deepEqual(await query(), observed, JSON.stringify(s.trace));
  assert.deepEqual(s.trace.map(event => event.kind), ["invocation", "claim", "table", "table", "wasm"]);
  assert.equal(s.trace[1].created, true);
  assert.match(s.trace.at(-1).body.outcome.Err.message, /stopped: no new writes/);
  const state = await s.snapshot();
  grants(state, [1]);
  puts(state, [slot, marker, stopKey]);
  assert.deepEqual(state.claims, [claim]);
  await s.record({}, { localTableOpens: true });
});

test("default-feature-negative", async t => {
  const s = await boot(t);
  const { query } = await s.spawn(true);
  assert.deepEqual(await query({ cap: allowance - 1 }), [413, "read_limit_exceeded"]);
  assert.deepEqual(await query(), stopped);
  assert.deepEqual(s.calls, []);
  const state = await s.snapshot();
  puts(state, []);
  grants(state, []);
  noLeaf(s);
  await s.record({ status: [413, 503] }, { stockControl: true });
});

if (process.env.COUNT_CONTROL_BUDGET_GATE === "1") {
  for (const [name, options, cap, expected] of [
    ["budget-dispatch-request-cap-and-v1", {}, 33315, [413, "read_limit_exceeded"]],
    ["budget-dispatch-profile-cap", { profileCap: 33315 }, 33316, [413, "read_limit_exceeded"]],
    ["budget-dispatch-deployment-cap", { deploymentCap: 33315 }, 33316, [503, "scoped_admission_refused"]],
  ]) {
    test(name, async t => {
      const s = await boot(t, { budget: true, ...options });
      const { query } = await s.spawn();
      const before = await s.snapshot();
      if (cap === 33315) {
        assert.deepEqual(await query({ ask: { ...binding, delta_version: 1 } }), [409, "snapshot_mismatch"]);
      }
      assert.deepEqual(await query({ cap }), expected);
      assert.deepEqual(await s.snapshot(), before);
      assert.deepEqual(s.calls.map(call => call.route), options.deploymentCap ? ["admit"] : []);
      await s.record({ cap, status: expected });
    });
  }

  test("budget-dispatch-real-v0-and-restart", t => realV0(t, true));
  test("budget-dispatch-native-reply-lost-after-leaf", t => realV0(t, true, true));

  test("budget-dispatch-refuses-drift-and-missing-services", async t => {
    const otherOwner = sha("another owner");
    const s = await boot(t, { budget: true, variants: {
      scope: { bindings: { OUTPUT_URI_PREFIX: "r2://exchange/foreign/" } },
      owner: { bindings: { COUNT_OWNER_SHA256: otherOwner } },
      "missing-authority": { omit: "COUNT_DISPATCH_AUTHORITY" },
      "missing-stop": { omit: "STOP_STATUS" },
      "missing-leaf": { omit: "COUNT_LEAF" },
    } });
    const { query } = await s.spawn();
    const refusals = {};
    s.faults.beforeDispatch = async (entry, send) => {
      const resign = (body, headers = {}, ownerSha = sha(owner)) => {
        const signed = { ...entry.headers, ...headers };
        signed["x-axon-count-signature-v1"] = createHmac("sha256", Buffer.from(dispatchKey, "hex"))
          .update(["axon-count-dispatch-v1", ownerSha, signed["x-axon-count-profile-sha256"],
            signed["x-axon-count-read-bytes"], ""].join("\n")).update(body).digest("hex");
        return signed;
      };
      const probe = async (name, expected, body = entry.wire, headers = entry.headers, worker) => {
        const reply = await send(body, headers, worker);
        const result = [reply.status, (await reply.json()).error];
        assert.deepEqual(result, expected, name);
        refusals[name] = result;
      };
      const denied = [403, "count_dispatch_refused"];
      await probe("tampered", [401, "unauthorized"], entry.wire + " ");
      await probe("resigned-same-json", denied, entry.wire + " ", resign(entry.wire + " "));
      for (const [name, mutate] of [
        ["different-execution", task => { task.identity.execution_id = "b".repeat(64); }],
        ["different-plan", task => { task.identity.plan_digest = "e".repeat(64); }],
        ["different-stage", task => { task.identity.stage_id += "b"; }],
        ["different-task", task => { task.identity.task_id += "b"; }],
        ["different-fence", task => { task.identity.fence++; }],
        ["different-attempt", task => { task.identity.invocation_id = "f1-i2"; }],
        ["different-deadline", task => { task.deadline_at_ms++; }],
        ["v1", task => { task.task.ScanToObjects.scan.table.snapshot_version = 1; }],
      ]) {
        const task = structuredClone(entry.body);
        mutate(task);
        const body = JSON.stringify(task);
        await probe(name, denied, body, resign(body));
      }
      for (const [name, header, value] of [
        ["different-profile", "x-axon-count-profile-sha256", "e".repeat(64)],
        ["different-cap", "x-axon-count-read-bytes", "16933"],
        ["different-epoch", "x-axon-count-epoch", "2"],
        ["different-generation", "x-axon-count-generation", "2"],
      ]) {
        await probe(name, denied, entry.wire, resign(entry.wire, { [header]: value }));
      }
      await probe("different-scope", denied, entry.wire, entry.headers, "scope");
      await probe("different-owner", denied, entry.wire, resign(entry.wire, {}, otherOwner), "owner");
      for (const worker of ["authority", "stop", "leaf"]) {
        await probe("missing-" + worker, [503, "count_dispatch_not_configured"], entry.wire, entry.headers, "missing-" + worker);
      }
      assert.deepEqual(s.trace, []);
      assert.equal((await s.snapshot()).rows.control_dispatch[0].spent, 0);
    };
    assert.deepEqual(await query(), observed);
    assert.equal((await s.snapshot()).rows.control_dispatch[0].spent, 1);
    assert.equal(s.trace.filter(event => event.kind === "claim").length, 1);
    await s.record({ refusals }, { localTableOpens: true });
  });

  for (const [phase, fault] of [["admit", "dropReply"], ["bind", "dropBindReply"]]) {
    test("budget-dispatch-lost-" + phase, async t => {
      const s = await boot(t, { budget: true });
      const { query } = await s.spawn();
      s.faults[fault] = true;
      assert.deepEqual(await query(), unknown);
      assert.deepEqual(s.calls.map(call => call.route), phase === "admit" ? ["admit"] : ["admit", "bind"]);
      const [receipt] = (await s.snapshot()).rows.control_dispatch;
      assert.equal(receipt.spent, 0);
      assert.equal(receipt.task === null, phase === "admit");
      await s.inspect("testAbort");
      s.faults[fault] = false;
      assert.deepEqual(await query(), used);
      noLeaf(s);
      await s.record({ receipt }, { localTableOpens: phase === "bind" });
    });
  }

  test("budget-dispatch-lost-spend-ack", async t => {
    const s = await boot(t, { budget: true });
    const { query } = await s.spawn();
    await s.inspect("testArm", { op: "spent" });
    const pending = query();
    await untilPaused(s);
    try {
      assert.deepEqual(await pending, unknown);
      assert.equal(s.calls.at(-1).reply.error, "count_dispatch_unknown");
      assert.equal((await s.snapshot()).rows.control_dispatch[0].spent, 1);
    } finally {
      await s.inspect("testRelease");
    }
    await s.inspect("testAbort");
    assert.deepEqual(await s.replay(), [403, "count_dispatch_refused"]);
    assert.deepEqual(await query(), used);
    assert.deepEqual(s.trace, []);
    assert.deepEqual((await s.snapshot()).claims, []);
    await s.record({}, { localTableOpens: true });
  });

  test("budget-dispatch-deadline-holds-sent-slot", async t => {
    const s = await boot(t, { budget: true });
    const { query } = await s.spawn();
    await s.inspect("testArm", { op: "sent", key: slot });
    const deadline = Date.now() + 2400;
    const pending = query({ deadline });
    await untilPaused(s);
    let held;
    try {
      assert.deepEqual(await pending, unknown);
      const ends = Date.now() + 2000;
      do {
        held = await s.snapshot();
        assert.ok(Date.now() < ends, "the sent slot must be held after the original deadline");
        if (held.rows.control_effects[0].state === "held") break;
        await delay(10);
      } while (true);
      grants(held, [0]);
      puts(held, [slot]);
      assert.deepEqual(held.keys, []);
    } finally {
      await s.inspect("testRelease");
    }
    const ends = Date.now() + 2000;
    while (!await s.control.head(slot)) {
      assert.ok(Date.now() < ends, "the originally sent write must be able to land");
      await delay(10);
    }
    await s.inspect("status");
    assert.deepEqual(await query(), used);
    const after = await s.snapshot();
    grants(after, [0]);
    puts(after, [slot]);
    assert.deepEqual(after.keys, [slot]);
    assert.equal(after.rows.control_effects[0].resolution, "readback");
    assert.deepEqual(after.rows.control_dispatch, held.rows.control_dispatch);
    noLeaf(s);
    await s.record({ deadline, held });
  });

  for (const [name, fault, expected, spent, leaf] of [
    ["durable-stop", s => s.install(), stopped, 0, false],
    ["unknown-stop", s => s.inspect("testFault", { kind: "head-fails", key: stopKey }), unknown, 1, false],
    ["stop-at-leaf", s => { s.faults.stopAtClaim = true; }, stopped, 1, true],
    ["unknown-at-leaf", s => { s.faults.unknownAtClaim = true; }, unknown, 1, true],
    ["foreign-stop-clear", s => { s.faults.dispatchTarget = "foreign-stop"; }, unknown, 1, false],
  ]) {
    test("budget-dispatch-" + name, async t => {
      const s = await boot(t, { budget: true, variants: name === "foreign-stop-clear" ? {
        "foreign-stop": { stop: () => new Response(null, {
          status: 204, headers: { "x-axon-stop-root-v1": "r2://exchange/foreign/" },
        }) },
      } : {} });
      const { query } = await s.spawn();
      s.faults.beforeDispatch = () => fault(s);
      assert.deepEqual(await query(), expected);
      if (name === "foreign-stop-clear") {
        assert.deepEqual([s.calls.at(-1).status, s.calls.at(-1).reply.error], [503, "stop_unknown"]);
      }
      const state = await s.snapshot();
      assert.equal(state.rows.control_dispatch[0].spent, spent);
      assert.deepEqual(state.claims, []);
      assert.deepEqual(s.trace.map(event => event.kind), leaf ? ["invocation", "wasm"] : []);
      await s.record({}, { localTableOpens: true });
    });
  }

  for (const [part, key, keys] of [["slot", slot, [slot]], ["marker", marker, [slot, marker]]]) {
    test("budget-dispatch-held-" + part, async t => {
      const s = await boot(t, { budget: true });
      const { query } = await s.spawn();
      await s.inspect("testFault", { kind: "ack-lost", key });
      assert.deepEqual(await query(), unknown);
      const held = await s.snapshot();
      grants(held, [0]);
      puts(held, keys);
      assert.equal(held.rows.control_effects.find(row => row.kind === part).state, "held");
      await s.inspect("testAbort");
      await s.inspect("status");
      assert.deepEqual(await query(), used);
      const after = await s.snapshot();
      grants(after, [0]);
      assert.equal(after.rows.control_effects.find(row => row.kind === part).resolution, "readback");
      assert.deepEqual(after.rows.control_dispatch, held.rows.control_dispatch);
      assert.equal(after.rows.control_dispatch[0].task, null);
      noLeaf(s);
      await s.record({ held });
    });
  }
}

if (reducerBin) {
  const start = t => boot(t, { budget: true, publication: true });

  test("publication-short-before-read", async t => {
    const s = await start(t);
    const { query } = await s.spawn();
    const before = await s.snapshot();
    const refused = await query({ cap: 33315 });
    assert.deepEqual(refused, [413, "read_limit_exceeded"]);
    assert.deepEqual(await s.snapshot(), before);
    assert.deepEqual([s.calls, s.nativeCalls, s.storeCalls, s.trace], [[], [], [], []]);
    await s.record({ cap: 33315, refused });
  });

  const decode = row => JSON.parse(Buffer.from(row.body_hex, "hex"));
  for (const [name, fault, effects] of [
    ["sealed-v0", null, 21],
    ["exchange-ack-lost", ".aggstate", 10],
    ["output-ack-lost", ".parquet", 16],
    ["stop-at-native", "stopAtNative", 15],
    ["stop-before-cas", "stopBeforePublish", 20],
  ]) {
    test("publication-" + name, async t => {
      const s = await start(t);
      const { query, child } = await s.spawn();
      const stop = fault?.startsWith("stop");
      if (stop) s.faults[fault] = true;
      else if (fault) await s.inspect("testFault", { kind: "ack-lost", key: fault });
      const deadline = Date.now() + 9500;
      const response = await query({ deadline });
      const before = await s.snapshot();
      const { rows } = before;
      const journal = { execution: rows.execution_effects, exchange: rows.joined_exchange[0],
        reads: rows.joined_table_reads, exchangeReads: rows.joined_exchange_reads };
      const proof = { journal, denials: s.denials, nativeCalls: s.nativeCalls, status: response[0], headers: response[2],
        transport: s.storeCalls, calls: s.calls, trace: s.trace, stderr: child.stderrText() };
      await writeFile(join(receipts, "publication-" + name + ".json"), JSON.stringify(proof, null, 2));
      const history = journal.execution;
      assert.equal(history.length, effects, JSON.stringify(proof).slice(-5000));
      assert.deepEqual(s.calls.map(c => c.route), ["admit", "bind", "dispatch"]);
      const [admit, bind, dispatch] = s.calls;
      assert.deepEqual(admit.reply, fresh);
      assert.deepEqual(bind.reply, { ok: true, bound: true });
      assert.equal(dispatch.body.task.ScanToObjects.scan.table.snapshot_version, 0);
      const [budget] = rows.control_dispatch;
      assert.deepEqual(JSON.parse(budget.receipt), { scope, execution_id: execution, owner, owner_sha256: sha(owner),
        epoch: 1, generation: 1, profile_sha256: s.profileSha, deadline_at_ms: deadline,
        planning_read_bytes: 16384, leaf_read_bytes: 16932, reserved_table_read_bytes: 33316 });
      assert.deepEqual(JSON.parse(budget.task), { identity: dispatch.body.identity, sha256: dispatch.sha256,
        bytes: Buffer.byteLength(dispatch.wire) });
      assert.equal(budget.spent, 1);
      const [attempt] = rows.joined_dispatch;
      assert.equal(attempt.attempt_operation, history[7].operation_id);
      assert.equal(attempt.allocation, dispatch.sha256 + ":16932");
      assert.equal(await (await s.claims.get(claim)).text(), attempt.allocation);
      assert.deepEqual(journal.reads, verifiedReads.map(({ key, requested, bytes, sha256 }) =>
        ({ key, requested, returned: bytes, sha256, state: "complete" })));
      assert.deepEqual(s.trace.map(e => e.kind), ["table", "table", "wasm"]);
      const wasm = s.trace.at(-1);
      assert.ok(JSON.parse(wasm.metrics).wasm_memory_bytes > 0);
      assert.deepEqual(JSON.parse(wasm.body).identity, dispatch.body.identity);
      const id = dispatch.body.identity;
      assert.equal(decode(history[1]).limits.max_bytes, 65536);
      assert.equal(decode(history[4]).limits.max_bytes, 4096);
      const exchangeKey = root + `x/${execution}/${execution}/partial/${id.task_id}/00000000000000000001/f1-i1/0000000000/00000000000000000000.aggstate`;
      assert.deepEqual([history[9].key, history[9].op, history[9].condition], [exchangeKey, "create", "*"]);
      const partBytes = Buffer.from(history[9].body_hex, "hex");
      assert.deepEqual(Buffer.from(await (await s.claims.get(exchangeKey)).arrayBuffer()), partBytes);
      assert.deepEqual(JSON.parse(partBytes.toString().split("\n")[1]), { keys: [], states: [{ Count: 10 }] });
      assert.equal(s.nativeCalls.length, effects < 15 ? 0 : 1);
      if (effects >= 15) {
        assert.equal(journal.exchange.native_task, s.nativeCalls[0].bodySha256);
        assert.equal(journal.exchange.native_grant, history[14].operation_id);
        assert.ok(s.nativeCalls[0].complete);
        assert.ok(s.storeCalls.filter(c => c.route === "native").every(c => c.task === journal.exchange.native_task));
      }
      assert.ok(history.every(r => r.bucket_attempted === 1 && r.identity === budget.receipt));
      const writes = before.operations.filter(e => e.op === "put");
      assert.deepEqual(writes.map(e => e.key), [slot, marker, ...history.map(r => r.key), ...(stop ? [stopKey] : [])]);
      assert.ok(writes.every(e => e.key === stopKey || e.stopped === 0));
      assert.ok(!before.operations.some(e => e.op === "delete"));
      const published = history.filter(r => r.key.endsWith("/_execution.json") && decode(r).state.Published);
      const physical = await (await s.control.get(history[0].key)).json();
      assert.equal(rows.lifecycle[0].active_generation, 1);
      assert.equal(rows.lifecycle[0].drained, 0);
      assert.deepEqual(rows.stop_ack, []);
      for (const key of [slot, marker]) {
        const effect = rows.control_effects.find(e => e.object_key === key);
        const object = await s.control.get(key);
        assert.deepEqual([await object.text(), object.version, object.etag, object.customMetadata.attempt],
          [effect.body, effect.version, effect.etag, effect.attempt_id]);
      }
      if (!fault) {
        const [status, arrow, headers] = response;
        assert.equal(status, 200);
        const denied = reason => ({ status: "rejected", reason });
        assert.deepEqual(s.denials, [{
          attempt: denied("exchange_key_or_size"), allocation: denied("leaf_write_scope"),
          overwrite: denied("leaf_write_scope"), size: denied("exchange_key_or_size"),
        }]);
        const verified = s.storeCalls.at(-1);
        assert.deepEqual([verified.op, verified.status], ["publication_verified", "ok"]);
        assert.ok(verified.planningBytes >= log.length + data.length && verified.planningBytes <= 16384);
        assert.equal(headers["content-type"], "application/vnd.apache.arrow.stream");
        for (const [field, expected] of Object.entries({ "snapshot-version": "0", "scan-bytes": "33316",
          "snapshot-files": "1", "leaf-invocations": "1", "native-invocations": "1",
          "execution-id": execution, "snapshot-manifest": sha(manifest) })) assert.equal(headers["x-axon-" + field], expected);
        assert.equal(published.length, 1);
        assert.equal(published[0].op, "cas");
        assert.equal(published[0].condition, history[5].etag);
        assert.deepEqual(physical, decode(published[0]));
        assert.ok(history.every(r => r.state === "settled"));
        assert.ok(s.nativeCalls[0].result.outcome.Ok);
        assert.deepEqual(journal.exchangeReads.filter(r => r.role === "native").map(r => r.key),
          [13, 11, 10, 9].map(i => history[i].key));
        assert.ok(journal.exchangeReads.every(r => r.state === "complete" && r.returned === r.requested));
        assert.equal(sha(arrow), "82db6865204309f5e22c7c4881791e3e20b7675d72128a28b514ebf925637024");
        await writeFile(join(receipts, "result.arrow"), arrow);
        await cp(s.source, join(receipts, "fixture"), { recursive: true });
        await writeFile(join(receipts, "capture-joined-exchange.json"), JSON.stringify(proof, null, 2));
      } else {
        assert.deepEqual(response, unknown);
        assert.deepEqual(published, []);
        assert.equal(physical.state, "Running");
        if (stop) {
          assert.equal(rows.lifecycle[0].stopped, 1);
          assert.ok(await s.control.head(stopKey));
          if (fault === "stopAtNative") assert.equal(s.nativeCalls[0].result.error, "stop_unknown");
        } else {
          const pending = history.at(-1);
          assert.equal(pending.state, "dispatched");
          assert.ok(pending.key.endsWith(fault));
          assert.equal((await s.claims.head(pending.key)).customMetadata.operation, pending.operation_id);
        }
      }
      const counts = [s.storeCalls.length, s.nativeCalls.length, s.trace.length];
      assert.equal((await child.stop()).confirmed, true);
      await s.inspect("testAbort");
      const next = await s.spawn();
      const replay = await next.query();
      assert.deepEqual(replay, stop ? stopped : used);
      const repeated = await s.replay();
      assert.deepEqual(repeated, stop ? stopped : [403, "count_dispatch_refused"]);
      if (s.nativeCalls.length) assert.equal((await s.authorize(JSON.stringify(s.nativeCalls[0].task))).status, 403);
      assert.deepEqual([s.storeCalls.length, s.nativeCalls.length, s.trace.length], counts);
      const after = await s.snapshot();
      puts(after, []);
      assert.deepEqual(after.rows, rows);
      assert.deepEqual(after.keys, before.keys);
      assert.deepEqual(after.claims, before.claims);
      await s.record({ replay, repeated, before, status: response[0] }, { localTableOpens: true });
    });
  }
}


if (loopbackBin) {
  const providerBoot = (t, options = {}) => boot(t, { provider: true, budget: true, ...options });

  test("provider-cap-and-identity-before-any-effects", async t => {
    const s = await providerBoot(t);
    const { query } = await s.spawn();
    const before = await s.snapshot();
    assert.deepEqual(await query({ cap: 33315 }), [413, "read_limit_exceeded"]);
    assert.deepEqual(await query({ ask: { ...binding, execution_id: "b".repeat(64) } }), [403, "scope_mismatch"]);
    assert.deepEqual(await s.snapshot(), before);
    assert.deepEqual(s.calls, []);
    await s.record({ cap: 33315 });
  });

  test("provider-exact-signed-leaf-once", async t => {
    const s = await providerBoot(t);
    const { query } = await s.spawn();
    const deadline = Date.now() + 8500;
    const initialGrant = entry => entry.headers["x-axon-count-epoch"] === "1" &&
      entry.headers["x-axon-count-generation"] === "1";
    s.faults.beforeProvider = async entry => {
      if (entry.route !== "dispatch" || !initialGrant(entry)) return;
      for (const [key, value, expected] of [
        ["x-axon-count-epoch", "", 401],
        ["x-axon-count-epoch", "2", 403],
        ["x-axon-count-generation", "02", 401],
        ["x-axon-count-generation", "2", 403],
      ]) {
        const reply = await fetch("http://" + s.loopback + "/v3/count", {
          method: "POST", body: entry.wire, headers: { ...entry.headers, [key]: value },
        });
        assert.equal(reply.status, expected, key);
        await reply.arrayBuffer();
      }
      assert.deepEqual(s.trace, []);
    };
    const response = await query({ deadline });
    assert.deepEqual(response, [202, '{"state":"leaf_completed"}'], JSON.stringify(s.calls));
    const [admit, bind, ...dispatches] = s.calls;
    const dispatch = dispatches.find(initialGrant);
    assert.deepEqual(admit.reply, fresh);
    assert.deepEqual(bind.reply, { ok: true, bound: true });
    assert.equal(bind.body.task_sha256, dispatch.sha256);
    assert.equal(bind.body.task_bytes, Buffer.byteLength(dispatch.wire));
    assert.deepEqual([admit.body.budget.deadline_at_ms, bind.body.deadline_at_ms, dispatch.body.deadline_at_ms], Array(3).fill(deadline));
    assert.deepEqual(s.trace, [{ wire: dispatch.wire, sha256: dispatch.sha256, deadline }]);
    const beforeRestart = await s.snapshot();
    assert.equal(beforeRestart.rows.control_dispatch[0].spent, 1);
    puts(beforeRestart, [slot, marker]);
    assert.deepEqual(beforeRestart.keys, [slot, marker].sort());

    const receipt = dispatch.reply.outcome.Ok.ObjectsWritten.receipt.receipt.key;
    assert.ok(receipt.startsWith(root + "x/" + execution + "/" + execution + "/partial/"));
    assert.ok(receipt.endsWith("/_receipt.json"));
    const partial = receipt.slice(0, -"_receipt.json".length);
    assert.deepEqual(beforeRestart.claims, [
      claim, partial + "0000000000/00000000000000000000.aggstate",
      partial + "_manifest/0000000000.json", receipt,
    ].sort());
    const versions = () => Promise.all([
      ...beforeRestart.keys.map(async key => (await s.control.head(key)).version),
      ...beforeRestart.claims.map(async key => (await s.claims.head(key)).version),
    ]);
    const originalVersions = await versions();

    const restart = await s.inspect("testAbort");
    assert.equal(typeof restart.threw, "string");
    assert.deepEqual(await s.inspect("testLog"), []);
    assert.deepEqual(await s.replay(), [403, "count_dispatch_refused"]);
    assert.deepEqual(await query(), used);
    const afterRestart = await s.snapshot();
    assert.deepEqual(afterRestart.rows, beforeRestart.rows);
    assert.deepEqual(afterRestart.keys, beforeRestart.keys);
    assert.deepEqual(afterRestart.claims, beforeRestart.claims);
    assert.deepEqual(afterRestart.trace, beforeRestart.trace);
    assert.deepEqual(await versions(), originalVersions);
    puts(afterRestart, []);
    await s.record({ cap: allowance, deadline, response,
      taskBytes: bind.body.task_bytes, taskSha256: bind.body.task_sha256,
      restart: "durable object restarted on persisted SQLite and R2 state",
      preRestartOperations: beforeRestart.operations,
    }, { localTableOpens: true });
  });

  test("provider-stop-between-bind-and-spend", async t => {
    const s = await providerBoot(t);
    const { query } = await s.spawn();
    s.faults.beforeProvider = entry => entry.route === "dispatch" && s.install();
    assert.deepEqual(await query(), stopped);
    assert.deepEqual(await query(), stopped);
    assert.deepEqual(s.trace, []);
    const state = await s.snapshot();
    assert.equal(state.rows.control_dispatch[0].spent, 0);
    assert.deepEqual(state.claims, []);
    puts(state, [slot, marker, stopKey]);
    await s.record({}, { localTableOpens: true });
  });

  test("provider-ambiguous-spend", async t => {
    const s = await providerBoot(t);
    const { query } = await s.spawn();
    await s.inspect("testArm", { op: "spent" });
    const pending = query();
    await untilPaused(s);
    try {
      assert.deepEqual(await pending, unknown);
      assert.equal(s.calls.at(-1).reply.error, "count_dispatch_unknown");
      assert.equal((await s.snapshot()).rows.control_dispatch[0].spent, 1);
    } finally {
      await s.inspect("testRelease");
    }
    assert.deepEqual(await s.replay(), [403, "count_dispatch_refused"]);
    assert.deepEqual(await query(), used);
    assert.deepEqual(s.trace, []);
    assert.deepEqual((await s.snapshot()).claims, []);
    await s.record({}, { localTableOpens: true });
  });

  for (const phase of ["admit", "bind", "dispatch"]) {
    test("provider-ambiguous-" + phase, async t => {
      const s = await providerBoot(t);
      const { query } = await s.spawn();
      s.faults.dropProvider = phase;
      assert.deepEqual(await query(), unknown);
      s.faults.dropProvider = undefined;
      assert.deepEqual(await query(), used);
      const phaseIndex = ["admit", "bind", "dispatch"].indexOf(phase);
      assert.deepEqual(s.calls.map(call => call.route), [...["admit", "bind", "dispatch"].slice(0, phaseIndex + 1), "admit"]);
      const [grant] = (await s.snapshot()).rows.control_dispatch;
      assert.equal(grant.spent, Number(phase === "dispatch"));
      assert.equal(s.trace.length, grant.spent);
      if (grant.spent) assert.deepEqual(await s.replay(), [403, "count_dispatch_refused"]);
      await s.record({}, { localTableOpens: phase !== "admit" });
    });
  }
}
