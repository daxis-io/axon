// The scoped COUNT store adapter. Logic and zero-call rejections run against a counting stand-in
// bucket (always); conditional create/CAS/ETag, STOP and claim survival run against the pinned
// Miniflare/workerd with real local R2 bindings and a real Service-binding RPC (skipped, with the
// reason, when the pinned tools are not installed: `npm ci` in crates/scan-leaf-worker, or point
// AXON_PINNED_TOOLS at a directory whose package.json installed miniflare and esbuild).
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { makeCountStore, MAX_BODY_BYTES, MAX_LIST } from "../src/count-store.js";

const worker = dirname(dirname(fileURLToPath(import.meta.url)));
const EXEC = "q-1";
const OWNER = "ab".repeat(32);
const ADMIT = `_ops/count-admission-v1/${OWNER}/${EXEC}`;
const ROOT = "bench/";
const enc = (s) => new TextEncoder().encode(s);
const baseEnv = (extra = {}) => ({ COUNT_STORE_ENABLED: "1", COUNT_STORE_ROOT: ROOT, COUNT_STORE_EXECUTION_ID: EXEC, COUNT_STORE_OWNER_SHA256: OWNER, ...extra });

// ---- stand-in bucket: counts every call, implements onlyIf like R2 (atomic, strong md5-ish etag) ----
function fakeBucket() {
  const objects = new Map();
  const calls = [];
  let n = 0;
  const view = (key, o) => o && ({ key, etag: o.etag, size: o.bytes.byteLength, customMetadata: o.meta, arrayBuffer: async () => o.bytes.buffer.slice(0) });
  return {
    objects, calls,
    head: async (k) => { calls.push(["head", k]); return view(k, objects.get(k)) ?? null; },
    get: async (k) => { calls.push(["get", k]); return view(k, objects.get(k)) ?? null; },
    put: async (k, bytes, opts) => {
      calls.push(["put", k]);
      const cur = objects.get(k);
      if (opts.onlyIf.etagDoesNotMatch === "*" && cur) return null;
      if (opts.onlyIf.etagMatches !== undefined && cur?.etag !== opts.onlyIf.etagMatches) return null;
      const o = { bytes: new Uint8Array(bytes), meta: opts.customMetadata, etag: String(++n).padStart(32, "0") };
      objects.set(k, o);
      return view(k, o);
    },
    delete: async (k) => { calls.push(["delete", k]); objects.delete(k); },
    list: async ({ prefix, limit, cursor }) => {
      calls.push(["list", prefix]);
      const all = [...objects].filter(([k]) => k.startsWith(prefix)).map(([k, o]) => view(k, o));
      const start = Number(cursor ?? 0);
      return { objects: all.slice(start, start + limit), truncated: all.length > start + limit, cursor: String(start + limit) };
    },
  };
}
function stores(extra) {
  const control = fakeBucket(), output = fakeBucket();
  const env = baseEnv({ CONTROL: control, OUTPUT: output, ...extra });
  return { control, output, coordinator: makeCountStore(env, "coordinator"), executor: makeCountStore(env, "executor") };
}
const calls = (s) => s.control.calls.length + s.output.calls.length;

test("off by default: placeholder or missing config rejects with zero R2 calls", async () => {
  for (const extra of [{ COUNT_STORE_ENABLED: "<SET_TO_1_IN_STAGING>" }, { COUNT_STORE_ENABLED: undefined },
    { COUNT_STORE_ROOT: "<AUTHORIZED_ROOT>/" }, { COUNT_STORE_ROOT: "../" }, { COUNT_STORE_ROOT: "bench/_ops/" }, { COUNT_STORE_ROOT: "_control/x/" }, { COUNT_STORE_EXECUTION_ID: "<EXECUTION_ID>" },
    { COUNT_STORE_EXECUTION_ID: "_ops" }, { COUNT_STORE_OWNER_SHA256: "<OWNER_SHA256>" }, { COUNT_STORE_OWNER_SHA256: "AB".repeat(32) }]) {
    const s = stores(extra);
    assert.equal((await s.coordinator.get({ key: "_ops/stop.json" })).status, "rejected");
    assert.equal((await s.coordinator.create({ key: `${EXEC}/part-0`, body: "x" })).status, "rejected");
    assert.equal(calls(s), 0);
  }
  assert.equal((await makeCountStore(baseEnv(), "coordinator").get({ key: `${EXEC}/a` })).reason, "count_store_binding_missing");
  assert.equal((await makeCountStore(baseEnv({ CONTROL: fakeBucket(), OUTPUT: fakeBucket() }), "admin").get({ key: `${EXEC}/a` })).reason, "role");
});

test("rejections make zero R2 calls: traversal, escapes, scope, role, options, bounds", async () => {
  const s = stores();
  const bad = [
    ["coordinator", "get", { key: `${EXEC}/../other/x` }, "out_of_scope"],
    ["coordinator", "get", { key: `${EXEC}/%2e%2e/x` }, "out_of_scope"],
    ["coordinator", "get", { key: `${EXEC}//x` }, "out_of_scope"],
    // reserved segments inside free-form tails alias another root's claim/STOP
    ["coordinator", "get", { key: `${EXEC}/_ops/count-read-v1/other` }, "out_of_scope"],
    ["coordinator", "create", { key: `${EXEC}/_ops/count-read-v1/other`, body: "x" }, "out_of_scope"],
    ["executor", "create", { key: `${EXEC}/_ops/count-read-v1/other`, body: "x" }, "out_of_scope"],
    ["executor", "head", { key: `${EXEC}/a/_control/x` }, "out_of_scope"],
    ["coordinator", "get", { key: `_control/${EXEC}/_ops/stop.json` }, "out_of_scope"],
    ["coordinator", "create", { key: `_control/${EXEC}/x/_control/y`, body: "x" }, "out_of_scope"],
    ["coordinator", "list", { prefix: `${EXEC}/_ops/` }, "out_of_scope"],
    ["coordinator", "list", { prefix: `_control/${EXEC}/_ops/` }, "out_of_scope"],
    ["coordinator", "get", { key: `/${EXEC}/x` }, "out_of_scope"],
    ["coordinator", "get", { key: `${EXEC}/a\\b` }, "out_of_scope"],
    ["coordinator", "get", { key: `${EXEC}/a\u0000b` }, "out_of_scope"],
    ["coordinator", "get", { key: `r2://bucket/bench/${EXEC}/x` }, "out_of_scope"],
    ["coordinator", "get", { key: `bench/${EXEC}/x` }, "out_of_scope"],
    ["coordinator", "get", { key: `other-exec/x` }, "out_of_scope"],
    ["coordinator", "get", { key: `_control/other-exec/x` }, "out_of_scope"],
    ["coordinator", "create", { key: "_ops/running/other-exec", body: "x" }, "out_of_scope"],
    ["coordinator", "get", { key: `${EXEC}/${"a".repeat(600)}` }, "out_of_scope"],
    ["coordinator", "get", { key: `${EXEC}` }, "out_of_scope"],
    ["coordinator", "get", { key: 7 }, "out_of_scope"],
    // admission reservation: exact pinned owner and execution, coordinator create/get/head only
    ["coordinator", "create", { key: `_ops/count-admission-v1/${"cd".repeat(32)}/${EXEC}`, body: "x" }, "out_of_scope"],
    ["coordinator", "create", { key: `_ops/count-admission-v1/${OWNER}/other-exec`, body: "x" }, "out_of_scope"],
    ["coordinator", "get", { key: `_ops/count-admission-v1/${OWNER}` }, "out_of_scope"],
    ["coordinator", "get", { key: `_ops/count-admission-v1/${OWNER}/${EXEC}/x` }, "out_of_scope"],
    ["coordinator", "get", { key: `_ops/count-admission-v1/%61b/${EXEC}` }, "out_of_scope"],
    ["coordinator", "cas", { key: ADMIT, body: "x", etag: "0".repeat(32) }, "role_denied"],
    ["coordinator", "remove", { key: ADMIT }, "role_denied"],
    ["executor", "get", { key: ADMIT }, "role_denied"],
    ["executor", "head", { key: ADMIT }, "role_denied"],
    ["executor", "create", { key: ADMIT, body: "x" }, "role_denied"],
    ["coordinator", "list", { prefix: `_ops/count-admission-v1/${OWNER}/` }, "out_of_scope"],
    // physical-area and role policy
    ["coordinator", "create", { key: "_ops/stop.json", body: "x" }, "role_denied"],
    ["coordinator", "cas", { key: "_ops/stop.json", body: "x", etag: "0".repeat(32) }, "role_denied"],
    ["coordinator", "remove", { key: "_ops/stop.json" }, "role_denied"],
    ["coordinator", "create", { key: `_ops/count-read-v1/${EXEC}`, body: "x" }, "role_denied"],
    ["coordinator", "cas", { key: `_ops/count-read-v1/${EXEC}`, body: "x", etag: "0".repeat(32) }, "role_denied"],
    ["coordinator", "remove", { key: `_ops/count-read-v1/${EXEC}` }, "role_denied"],
    ["coordinator", "remove", { key: `${EXEC}/part-0` }, "role_denied"],
    ["coordinator", "cas", { key: `${EXEC}/part-0`, body: "x", etag: "0".repeat(32) }, "role_denied"],
    ["executor", "create", { key: "_ops/ledger.json", body: "x" }, "role_denied"],
    ["executor", "get", { key: "_ops/ledger.json" }, "role_denied"],
    ["executor", "create", { key: `_control/${EXEC}/x`, body: "x" }, "role_denied"],
    ["executor", "cas", { key: `_control/${EXEC}/x`, body: "x", etag: "0".repeat(32) }, "role_denied"],
    ["executor", "create", { key: `_ops/running/${EXEC}`, body: "x" }, "role_denied"],
    ["executor", "remove", { key: `_ops/running/${EXEC}` }, "role_denied"],
    ["executor", "get", { key: `_ops/count-read-v1/${EXEC}` }, "role_denied"],
    ["executor", "cas", { key: `${EXEC}/part-0`, body: "x", etag: "0".repeat(32) }, "role_denied"],
    // unneeded verbs and request-selected bucket/root/role
    ["coordinator", "get", { key: `${EXEC}/a`, range: { offset: 0, length: 1 } }, "unsupported_option"],
    ["coordinator", "create", { key: `${EXEC}/a`, body: "x", multipart: true }, "unsupported_option"],
    ["coordinator", "create", { key: `${EXEC}/a`, body: "x", copySource: "y" }, "unsupported_option"],
    ["coordinator", "get", { key: `${EXEC}/a`, bucket: "other" }, "unsupported_option"],
    ["coordinator", "get", { key: `${EXEC}/a`, root: "evil/" }, "unsupported_option"],
    ["executor", "get", { key: `${EXEC}/a`, role: "coordinator" }, "unsupported_option"],
    ["coordinator", "list", { prefix: `${EXEC}/`, cursor: "c" }, "unsupported_option"],
    ["coordinator", "get", null, "bad_request"],
    // bounds
    ["coordinator", "create", { key: `${EXEC}/a`, body: new Uint8Array(MAX_BODY_BYTES + 1) }, "body_too_large"],
    ["coordinator", "create", { key: `${EXEC}/a`, body: "é".repeat(MAX_BODY_BYTES) }, "body_too_large"],
    ["coordinator", "create", { key: `${EXEC}/a`, body: 5 }, "bad_body"],
    ["coordinator", "cas", { key: "_ops/ledger.json", body: "x", etag: 'W/"abc"' }, "bad_etag"],
    ["coordinator", "cas", { key: "_ops/ledger.json", body: "x", etag: "*" }, "bad_etag"],
    ["coordinator", "list", { prefix: `${EXEC}/`, limit: MAX_LIST + 1 }, "bad_limit"],
    ["coordinator", "list", { prefix: `${EXEC}/`, limit: 0 }, "bad_limit"],
    ["coordinator", "list", { prefix: `${EXEC}` }, "bad_prefix"],
    ["coordinator", "list", { prefix: "" }, "bad_prefix"],
    ["coordinator", "list", { prefix: "_ops/" }, "out_of_scope"],
    ["coordinator", "list", { prefix: "/" }, "out_of_scope"],
    ["coordinator", "list", { prefix: "_ops/running/" }, "out_of_scope"],
  ];
  for (const [role, op, args, reason] of bad) {
    const out = await s[role][op](args);
    assert.deepEqual([out.status, out.reason], ["rejected", reason], `${role}.${op} ${JSON.stringify(args)?.slice(0, 80)}`);
  }
  assert.equal(calls(s), 0);
});

test("routing: control keys reach CONTROL, exchange keys reach OUTPUT, both under the pinned root", async () => {
  const s = stores();
  assert.equal((await s.coordinator.create({ key: "_ops/ledger.json", body: "{}" })).status, "created");
  assert.equal((await s.coordinator.create({ key: `_ops/running/${EXEC}`, body: "r" })).status, "created");
  assert.equal((await s.coordinator.create({ key: `_control/${EXEC}/admit.json`, body: "a" })).status, "created");
  assert.equal((await s.executor.create({ key: `${EXEC}/part-0.arrow`, body: new Uint8Array([1, 2]) })).status, "created");
  assert.deepEqual([...s.control.objects.keys()].sort(), [`bench/_control/${EXEC}/admit.json`, "bench/_ops/ledger.json", `bench/_ops/running/${EXEC}`]);
  assert.deepEqual([...s.output.objects.keys()], [`bench/${EXEC}/part-0.arrow`]);
  const read = await s.executor.get({ key: `_control/${EXEC}/admit.json` });
  assert.equal(new TextDecoder().decode(read.body), "a");
  const head = await s.executor.head({ key: "_ops/stop.json" });
  assert.equal(head.status, "absent");
});

test("admission reservation: create-only, immutable same-ID repeats, physical CONTROL key", async () => {
  const s = stores();
  const first = await s.coordinator.create({ key: ADMIT, body: '{"r":1}' });
  assert.equal(first.status, "created");
  assert.deepEqual([...s.control.objects.keys()], [`bench/_ops/count-admission-v1/${OWNER}/${EXEC}`]);
  assert.equal(s.output.calls.length, 0);
  const again = await s.coordinator.create({ key: ADMIT, body: '{"r":1}' });
  assert.deepEqual([again.status, again.etag], ["duplicate", first.etag]);
  const other = await s.coordinator.create({ key: ADMIT, body: '{"r":2}' });
  assert.deepEqual([other.status, other.etag], ["conflict", first.etag]);
  const got = await s.coordinator.get({ key: ADMIT });
  assert.deepEqual([new TextDecoder().decode(got.body), got.etag], ['{"r":1}', first.etag]);
  assert.equal((await s.coordinator.head({ key: ADMIT })).etag, first.etag);
  // A lost or ambiguous create is unknown, never retried, and leaves nothing to overwrite.
  const lost = stores();
  lost.control.put = async () => { lost.control.calls.push(["put"]); throw new Error("net"); };
  assert.equal((await lost.coordinator.create({ key: ADMIT, body: "x" })).status, "unknown");
  assert.equal(lost.control.calls.filter(([c]) => c === "put").length, 1);
  // STOP gates creation with zero writes.
  const stopped = stores();
  stopped.control.objects.set("bench/_ops/stop.json", { bytes: enc("{}"), meta: {}, etag: "e".repeat(32) });
  assert.equal((await stopped.coordinator.create({ key: ADMIT, body: "x" })).status, "stopped");
  assert.equal(stopped.control.calls.filter(([c]) => c === "put").length, 0);
});

test("list never exposes reserved, aliased or other-area keys and still pages legitimate results", async () => {
  const s = stores();
  const put = (bucket, key) => bucket.objects.set(`bench/${key}`, { bytes: enc("x"), meta: {}, etag: "a".repeat(32) });
  put(s.output, `${EXEC}/_ops/count-read-v1/other`); put(s.output, `${EXEC}/a/_control/x`);
  put(s.output, `${EXEC}/sub/_ops/y`); put(s.control, `_control/${EXEC}/_ops/stop.json`);
  for (let i = 0; i < 5; i++) put(s.output, `${EXEC}/part-${i}`);
  for (let i = 0; i < 3; i++) put(s.control, `_control/${EXEC}/c-${i}`);
  const all = (await s.executor.list({ prefix: `${EXEC}/` })).objects.map((o) => o.key);
  assert.deepEqual(all, [0, 1, 2, 3, 4].map((i) => `${EXEC}/part-${i}`));
  const two = await s.coordinator.list({ prefix: `${EXEC}/`, limit: 2 });
  assert.deepEqual([two.objects.length, two.truncated], [2, true]);
  assert.equal((await s.coordinator.list({ prefix: `${EXEC}/`, limit: 5 })).truncated, false);
  assert.deepEqual((await s.executor.list({ prefix: `_control/${EXEC}/` })).objects.map((o) => o.key), [0, 1, 2].map((i) => `_control/${EXEC}/c-${i}`));
  // Hidden keys filling whole pages do not hide the legitimate ones, and over-read stays bounded.
  const many = stores();
  for (let i = 0; i < 150; i++) put(many.output, `${EXEC}/_ops/z-${String(i).padStart(3, "0")}`);
  for (let i = 0; i < 3; i++) put(many.output, `${EXEC}/part-${i}`);
  const pages = await many.executor.list({ prefix: `${EXEC}/` });
  assert.deepEqual(pages.objects.map((o) => o.key), [0, 1, 2].map((i) => `${EXEC}/part-${i}`));
  assert.ok(many.output.calls.length <= 4);
});

test("create-only, same-ID duplicate vs conflict, CAS stale, strong etag, bounded get/list", async () => {
  const s = stores();
  const key = `${EXEC}/result.json`;
  const first = await s.executor.create({ key, body: "A" });
  assert.deepEqual([first.status, first.etag], ["created", "00000000000000000000000000000001"]);
  assert.equal((await s.executor.create({ key, body: "A" })).status, "duplicate");
  assert.equal((await s.executor.create({ key, body: "B" })).status, "conflict");
  assert.equal(new TextDecoder().decode((await s.executor.get({ key })).body), "A");

  const ledger = "_ops/ledger.json";
  const l1 = await s.coordinator.create({ key: ledger, body: "1" });
  assert.equal((await s.coordinator.cas({ key: ledger, body: "2", etag: l1.etag })).status, "swapped");
  assert.equal((await s.coordinator.cas({ key: ledger, body: "3", etag: l1.etag })).status, "stale");
  assert.equal((await s.coordinator.cas({ key: "_control/q-1/none", body: "3", etag: l1.etag })).status, "stale");
  assert.equal(new TextDecoder().decode((await s.coordinator.get({ key: ledger })).body), "2");

  for (let i = 0; i < 3; i++) await s.executor.create({ key: `${EXEC}/p-${i}`, body: "x" });
  const page = await s.executor.list({ prefix: `${EXEC}/`, limit: 2 });
  assert.deepEqual([page.objects.length, page.truncated, page.objects[0].key.startsWith(`${EXEC}/`)], [2, true, true]);

  s.output.objects.set(`bench/${EXEC}/big`, { bytes: new Uint8Array(MAX_BODY_BYTES + 1), meta: {}, etag: "f".repeat(32) });
  const before = s.output.calls.length;
  const big = await s.executor.get({ key: `${EXEC}/big` });
  assert.deepEqual([big.status, big.reason, big.body], ["rejected", "object_too_large", undefined]);
  assert.equal(s.output.calls.length, before + 1);
});

test("STOP blocks every mutable operation, fails closed when unreadable, and leaves reads and drain", async () => {
  const s = stores();
  await s.coordinator.create({ key: `_ops/running/${EXEC}`, body: "r" });
  const led = await s.coordinator.create({ key: "_ops/ledger.json", body: "1" });
  s.control.objects.set("bench/_ops/stop.json", { bytes: enc("{}"), meta: {}, etag: "e".repeat(32) });
  const writes = [
    s.coordinator.create({ key: "_ops/ledger.json", body: "x" }), s.coordinator.cas({ key: "_ops/ledger.json", body: "x", etag: led.etag }),
    s.coordinator.create({ key: `_control/${EXEC}/a`, body: "x" }), s.coordinator.create({ key: `${EXEC}/a`, body: "x" }),
    s.executor.create({ key: `${EXEC}/a`, body: "x" }),
  ];
  for (const out of await Promise.all(writes)) assert.equal(out.status, "stopped");
  assert.equal(s.output.calls.length, 0);
  assert.equal((await s.executor.head({ key: "_ops/stop.json" })).status, "ok");
  assert.equal((await s.coordinator.get({ key: "_ops/ledger.json" })).status, "ok");
  assert.equal((await s.coordinator.remove({ key: `_ops/running/${EXEC}` })).status, "removed");

  const broken = stores();
  broken.control.head = async () => { throw new Error("boom"); };
  assert.equal((await broken.executor.create({ key: `${EXEC}/a`, body: "x" })).status, "stop_unknown");
  assert.equal(broken.output.calls.length, 0);
});

test("a failed write is `unknown` and never retried; the claim key has no write path", async () => {
  const s = stores();
  s.output.put = async () => { s.output.calls.push(["put"]); throw new Error("network"); };
  const out = await s.executor.create({ key: `${EXEC}/a`, body: "x" });
  assert.deepEqual([out.status, out.attempted], ["unknown", true]);
  assert.equal(s.output.calls.filter(([c]) => c === "put").length, 1);

  const claim = `bench/_ops/count-read-v1/${EXEC}`;
  s.output.objects.set(claim, { bytes: enc("claimed"), meta: {}, etag: "c".repeat(32) });
  for (const role of ["coordinator", "executor"]) for (const op of ["create", "cas", "remove"]) {
    await s[role][op]({ key: `_ops/count-read-v1/${EXEC}`, body: "x", etag: "c".repeat(32) }).catch(() => {});
  }
  assert.equal(new TextDecoder().decode(s.output.objects.get(claim).bytes), "claimed");
  assert.equal((await s.coordinator.get({ key: `_ops/count-read-v1/${EXEC}` })).status, "ok");
});

test("wrangler.count-store.toml is private, off, placeholder-only and binds no TABLES", () => {
  const toml = readFileSync(join(worker, "wrangler.count-store.toml"), "utf8");
  const live = toml.split("\n").filter((l) => !l.trim().startsWith("#")).join("\n");
  assert.match(live, /workers_dev = false/);
  assert.match(live, /preview_urls = false/);
  assert.doesNotMatch(live, /\[\[routes\]\]|^routes\s*=|^route\s*=|\[triggers\]|TABLES|\[\[containers\]\]|\[\[durable_objects/m);
  assert.match(live, /COUNT_STORE_ENABLED = "<SET_TO_1_IN_STAGING>"/);
  assert.equal([...live.matchAll(/binding = "(\w+)"/g)].map((m) => m[1]).join(), "CONTROL,OUTPUT");
});

// ---- pinned Miniflare / workerd with real local R2 ----
function pinned() {
  const roots = [process.env.AXON_PINNED_TOOLS, join(worker, "../../scan-leaf-worker")].filter(Boolean);
  for (const root of roots) {
    try {
      const require = createRequire(join(root, "package.json"));
      return { ...require("miniflare"), build: require("esbuild").build };
    } catch { /* try the next */ }
  }
  return null;
}
const tools = pinned();
// In CI the pinned tools are installed by `npm ci` (dist-exec.yml); missing there is a failure.
const skip = tools || process.env.CI ? false : "pinned miniflare/esbuild not installed (npm ci in crates/scan-leaf-worker or set AXON_PINNED_TOOLS)";

async function miniflare(extraVars = {}) {
  assert.ok(tools, "pinned miniflare/esbuild must be installed in CI (npm ci in crates/scan-leaf-worker)");
  const { Miniflare, convertV4MiniflareOptions, build } = tools;
  const { outputFiles } = await build({
    absWorkingDir: worker, entryPoints: ["src/count-store-entry.js"], bundle: true,
    format: "esm", write: false, external: ["cloudflare:workers"],
  });
  const vars = { COUNT_STORE_ENABLED: "1", COUNT_STORE_ROOT: ROOT, COUNT_STORE_EXECUTION_ID: EXEC, COUNT_STORE_OWNER_SHA256: OWNER, ...extraVars };
  const store = { compatibilityDate: "2026-11-01", modules: true, script: outputFiles[0].text, bindings: vars, r2Buckets: ["CONTROL", "OUTPUT"] };
  const mf = new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", cf: false, telemetry: { enabled: false },
    workers: [
      {
        name: "caller", compatibilityDate: "2026-11-01", modules: true,
        // The trusted caller: one JSON command per request through the named bindings.
        script: `export default { async fetch(req, env) {
          const { role, op, args } = await req.json();
          const bind = role === "coordinator" ? env.COORDINATOR : env.EXECUTOR;
          const a = args && args.body && args.body.__bytes ? { ...args, body: new Uint8Array(args.body.__bytes) } : args;
          let out;
          try { out = await bind[op](a); } catch (e) { return Response.json({ status: "no_such_method", error: String(e).slice(0, 120) }); }
          return Response.json(out.body ? { ...out, body: Array.from(out.body) } : out);
        } }`,
        serviceBindings: {
          COORDINATOR: { name: "store", entrypoint: "CountCoordinatorStore" },
          EXECUTOR: { name: "store", entrypoint: "CountExecutorStore" },
        },
      },
      { name: "store", ...store },
    ],
  }));
  const call = async (role, op, args) => (await mf.dispatchFetch("http://caller/", { method: "POST", body: JSON.stringify({ role, op, args }) })).json();
  return { mf, call, control: await mf.getR2Bucket("CONTROL", "store"), output: await mf.getR2Bucket("OUTPUT", "store") };
}
const bytes = (a) => ({ __bytes: a });

test("pinned workerd: conditional create, same-ID duplicate, CAS and strong ETags on real R2", { skip }, async (t) => {
  const { mf, call, control, output } = await miniflare();
  t.after(() => mf.dispose());
  const created = await call("executor", "create", { key: `${EXEC}/result.json`, body: "A" });
  assert.equal(created.status, "created");
  const stored = await output.head(`${ROOT}${EXEC}/result.json`);
  assert.equal(created.etag, stored.etag);
  assert.match(created.etag, /^[0-9a-f]{32}$/);
  assert.equal((await call("executor", "create", { key: `${EXEC}/result.json`, body: "A" })).status, "duplicate");
  assert.equal((await call("coordinator", "create", { key: `${EXEC}/result.json`, body: "B" })).status, "conflict");
  assert.equal(await (await output.get(`${ROOT}${EXEC}/result.json`)).text(), "A");
  assert.equal(await control.head(`${ROOT}${EXEC}/result.json`), null);

  const l1 = await call("coordinator", "create", { key: "_ops/ledger.json", body: "v1" });
  const swapped = await call("coordinator", "cas", { key: "_ops/ledger.json", body: "v2", etag: l1.etag });
  assert.equal(swapped.status, "swapped");
  assert.notEqual(swapped.etag, l1.etag);
  assert.equal((await call("coordinator", "cas", { key: "_ops/ledger.json", body: "v3", etag: l1.etag })).status, "stale");
  assert.equal(await (await control.get(`${ROOT}_ops/ledger.json`)).text(), "v2");
  const got = await call("coordinator", "get", { key: "_ops/ledger.json" });
  assert.deepEqual([got.status, got.etag, String.fromCharCode(...got.body)], ["ok", swapped.etag, "v2"]);
  assert.equal((await call("coordinator", "get", { key: "_ops/running/" + EXEC })).status, "absent");
  assert.equal((await call("executor", "cas", { key: `${EXEC}/result.json`, body: "x", etag: created.etag })).status, "no_such_method");

  // Atomic under concurrency: of 8 racing creates and 8 racing CAS from one ETag, exactly one wins.
  const race = await Promise.all(Array.from({ length: 8 }, (_, i) => call("executor", "create", { key: `${EXEC}/race`, body: `w${i}` })));
  assert.equal(race.filter((r) => r.status === "created").length, 1);
  assert.equal(race.filter((r) => r.status === "conflict").length, 7);
  const base = (await call("coordinator", "get", { key: "_ops/ledger.json" })).etag;
  const cas = await Promise.all(Array.from({ length: 8 }, (_, i) => call("coordinator", "cas", { key: "_ops/ledger.json", body: `c${i}`, etag: base })));
  assert.equal(cas.filter((r) => r.status === "swapped").length, 1);
  assert.equal(cas.filter((r) => r.status === "stale").length, 7);

  // Bounded list and bounded body through the real binding.
  for (let i = 0; i < 3; i++) await call("executor", "create", { key: `${EXEC}/p-${i}`, body: "x" });
  const page = await call("coordinator", "list", { prefix: `${EXEC}/`, limit: 2 });
  assert.deepEqual([page.objects.length, page.truncated], [2, true]);
  const objectsBefore = (await output.list()).objects.length;
  const huge = await call("executor", "create", { key: `${EXEC}/huge`, body: bytes(Array.from({ length: MAX_BODY_BYTES + 1 }, () => 1)) });
  assert.deepEqual([huge.status, huge.reason], ["rejected", "body_too_large"]);
  assert.equal((await output.list()).objects.length, objectsBefore);
});

test("pinned workerd: admission reservation concurrent creates, immutable repeats, STOP zero writes", { skip }, async (t) => {
  const { mf, call, control, output } = await miniflare();
  t.after(() => mf.dispose());
  const physical = `${ROOT}_ops/count-admission-v1/${OWNER}/${EXEC}`;
  const race = await Promise.all(Array.from({ length: 8 }, () => call("coordinator", "create", { key: ADMIT, body: "receipt-A" })));
  assert.equal(race.filter((r) => r.status === "created").length, 1);
  assert.equal(race.filter((r) => r.status === "duplicate").length, 7);
  const stored = await control.head(physical);
  assert.equal(await (await control.get(physical)).text(), "receipt-A");
  assert.deepEqual([...new Set(race.map((r) => r.etag))], [stored.etag]);
  const mixed = await Promise.all(["receipt-B", "receipt-C", "receipt-A"].map((body) => call("coordinator", "create", { key: ADMIT, body })));
  assert.deepEqual(mixed.map((r) => r.status), ["conflict", "conflict", "duplicate"]);
  assert.equal((await control.head(physical)).etag, stored.etag);
  assert.equal(await (await control.get(physical)).text(), "receipt-A");
  assert.deepEqual((await output.list()).objects, []);
  for (const [role, op] of [["executor", "get"], ["executor", "create"], ["coordinator", "cas"], ["coordinator", "remove"]]) {
    assert.notEqual((await call(role, op, { key: ADMIT, body: "x", etag: stored.etag })).status, "created", `${role}.${op}`);
  }
  assert.equal((await control.head(physical)).etag, stored.etag);

  // STOP before the first create: zero writes.
  const stopped = await miniflare();
  t.after(() => stopped.mf.dispose());
  await stopped.control.put(`${ROOT}_ops/stop.json`, "{}");
  assert.equal((await stopped.call("coordinator", "create", { key: ADMIT, body: "x" })).status, "stopped");
  assert.deepEqual((await stopped.control.list()).objects.map((o) => o.key), [`${ROOT}_ops/stop.json`]);
});

test("pinned workerd: STOP, scope and role rejections reach no bucket, claims survive", { skip }, async (t) => {
  const { mf, call, control, output } = await miniflare();
  t.after(() => mf.dispose());
  const claim = `${ROOT}_ops/count-read-v1/${EXEC}`;
  await output.put(claim, "leaf-claim");
  // Another root's claim aliased below this one (root bench/q-1/, execution "other"), plus a nested control key.
  const alias = `${ROOT}${EXEC}/_ops/count-read-v1/other`;
  await output.put(alias, "other-root-claim");
  await control.put(`${ROOT}_control/${EXEC}/_ops/stop.json`, "nested-stop");
  const snapshot = async () => JSON.stringify([(await output.list()).objects.map((o) => [o.key, o.etag]), (await control.list()).objects.map((o) => [o.key, o.etag])]);
  const before = await snapshot();
  for (const [role, op, args] of [
    ["coordinator", "create", { key: `${EXEC}/_ops/count-read-v1/other`, body: "forged" }],
    ["executor", "create", { key: `${EXEC}/_ops/count-read-v1/other`, body: "forged" }],
    ["coordinator", "get", { key: `${EXEC}/_ops/count-read-v1/other` }],
    ["executor", "head", { key: `${EXEC}/_ops/count-read-v1/other` }],
    ["coordinator", "get", { key: `_control/${EXEC}/_ops/stop.json` }],
    ["coordinator", "list", { prefix: `${EXEC}/_ops/count-read-v1/` }],
  ]) assert.equal((await call(role, op, args)).status, "rejected", `${role}.${op}`);
  assert.equal(await snapshot(), before);
  await output.put(`${ROOT}${EXEC}/part-0`, "legit");
  const listed = await call("coordinator", "list", { prefix: `${EXEC}/` });
  assert.deepEqual(listed.objects.map((o) => o.key), [`${EXEC}/part-0`]);
  assert.ok(!JSON.stringify(listed).includes("count-read-v1"));
  assert.deepEqual((await call("executor", "list", { prefix: `_control/${EXEC}/` })).objects, []);
  await output.delete(`${ROOT}${EXEC}/part-0`);
  await control.delete(`${ROOT}_control/${EXEC}/_ops/stop.json`);
  await output.delete(alias);
  const claimEtag = (await output.head(claim)).etag;

  const rejected = [
    ["coordinator", "get", { key: `${EXEC}/../x` }], ["executor", "create", { key: "_ops/ledger.json", body: "x" }],
    ["executor", "create", { key: `_control/${EXEC}/x`, body: "x" }], ["coordinator", "create", { key: "_ops/stop.json", body: "x" }],
    ["coordinator", "create", { key: `_ops/count-read-v1/${EXEC}`, body: "x" }], ["coordinator", "remove", { key: `_ops/count-read-v1/${EXEC}` }],
    ["coordinator", "cas", { key: `_ops/count-read-v1/${EXEC}`, body: "x", etag: claimEtag }],
    ["executor", "get", { key: `${EXEC}/a`, bucket: "OTHER" }], ["coordinator", "list", { prefix: "" }],
    ["coordinator", "get", { key: `other/${EXEC}` }],
  ];
  for (const [role, op, args] of rejected) assert.equal((await call(role, op, args)).status, "rejected", `${role}.${op}`);
  assert.deepEqual((await control.list()).objects, []);
  assert.deepEqual((await output.list()).objects.map((o) => o.key), [claim]);

  await call("coordinator", "create", { key: `_ops/running/${EXEC}`, body: "r" });
  await control.put(`${ROOT}_ops/stop.json`, "{}");
  for (const [role, op, args] of [
    ["coordinator", "create", { key: "_ops/ledger.json", body: "x" }], ["coordinator", "create", { key: `_control/${EXEC}/a`, body: "x" }],
    ["executor", "create", { key: `${EXEC}/part-0`, body: "x" }], ["coordinator", "create", { key: `${EXEC}/seal`, body: "x" }],
  ]) assert.equal((await call(role, op, args)).status, "stopped", `${role}.${op}`);
  assert.equal((await output.list()).objects.length, 1);
  assert.equal((await call("executor", "head", { key: "_ops/stop.json" })).status, "ok");
  assert.equal((await call("coordinator", "remove", { key: `_ops/running/${EXEC}` })).status, "removed");
  assert.equal(await control.head(`${ROOT}_ops/running/${EXEC}`), null);
  const survivor = await call("coordinator", "get", { key: `_ops/count-read-v1/${EXEC}` });
  assert.deepEqual([survivor.status, survivor.etag, String.fromCharCode(...survivor.body)], ["ok", claimEtag, "leaf-claim"]);
  assert.equal(await (await output.get(claim)).text(), "leaf-claim");
});

test("pinned workerd: the disabled placeholder config touches no bucket and fetch serves nothing", { skip }, async (t) => {
  const { mf, call, control, output } = await miniflare({ COUNT_STORE_ENABLED: "<SET_TO_1_IN_STAGING>" });
  t.after(() => mf.dispose());
  const out = await call("coordinator", "create", { key: `${EXEC}/a`, body: "x" });
  assert.deepEqual([out.status, out.reason], ["rejected", "count_store_disabled"]);
  assert.deepEqual([(await control.list()).objects.length, (await output.list()).objects.length], [0, 0]);
  const direct = await (await mf.getWorker("store")).fetch("http://store/anything", { method: "POST", body: "{}" });
  assert.equal(direct.status, 404);
});
