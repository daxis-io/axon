// The scoped COUNT store adapter, preparatory slice. Logic and zero-call rejections run against a
// counting stand-in bucket (always); reads, STOP, generation and claim survival run against the pinned
// Miniflare/workerd with real local R2 bindings and a real Service-binding RPC (skipped, with the
// reason, when the pinned tools are not installed: `npm ci` in crates/scan-leaf-worker, or point
// AXON_PINNED_TOOLS at a directory whose package.json installed miniflare and esbuild).
//
// Every mutation is refused before any bucket access (`durable_authority_required`): these tests seed
// state directly in the stand-in or real buckets, the way an operator or the owning writer would.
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
const ROOT = "bench/";
const TOKEN = "t-1";
const REFUSED = "durable_authority_required";
// The production shapes (object-commit ops.rs, front door run.rs, orders-revenue handoff.rs, scan-leaf-worker).
const ADMIT = `_ops/count-admission-v1/${OWNER}/${EXEC}`;
const LEDGER = "_ops/ledger.json";
const SLOT = `_ops/owners/${EXEC}`;
const RUNNING = `_ops/running/${EXEC}~${TOKEN}`;
const LEGACY = `_ops/running/${EXEC}`;
const CLAIM = `_ops/count-read-v1/${EXEC}`;
const EXCH = `x/${EXEC}/${EXEC}/`;
const CTRL = `x/${EXEC}/_control/${EXEC}/`;
const enc = (s) => new TextEncoder().encode(s);
const dec = (b) => new TextDecoder("utf-8", { ignoreBOM: true }).decode(b);
const baseEnv = (extra = {}) => ({ COUNT_STORE_ENABLED: "1", COUNT_STORE_ROOT: ROOT, COUNT_STORE_EXECUTION_ID: EXEC, COUNT_STORE_OWNER_SHA256: OWNER, ...extra });
const rejected = (out) => [out.status, out.reason];
// SplitStore's inherited rule (object-commit ops.rs `is_control_key`), physical CONTROL keys only.
const splitStoreControl = (key) => key.split("/").some((seg) => seg === "_control" || seg === "_ops");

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
// Mutations that reached R2 (a put or a delete), on either bucket.
const mutations = (s) => [...s.control.calls, ...s.output.calls].filter(([c]) => c === "put" || c === "delete").length;
// Seed state directly, as the owning writer or an operator would (the adapter itself never writes).
const seed = (bucket, key, text, etag = "a".repeat(32)) => bucket.objects.set(`${ROOT}${key}`, { bytes: typeof text === "string" ? enc(text) : text, meta: {}, etag });

test("off by default: placeholder or missing config rejects with zero R2 calls", async () => {
  for (const extra of [{ COUNT_STORE_ENABLED: "<SET_TO_1_IN_STAGING>" }, { COUNT_STORE_ENABLED: undefined },
    { COUNT_STORE_ROOT: "<AUTHORIZED_ROOT>/" }, { COUNT_STORE_ROOT: "../" }, { COUNT_STORE_ROOT: "bench/_ops/" }, { COUNT_STORE_ROOT: "_control/x/" }, { COUNT_STORE_EXECUTION_ID: "<EXECUTION_ID>" },
    { COUNT_STORE_EXECUTION_ID: "_ops" }, { COUNT_STORE_EXECUTION_ID: `${EXEC}~${TOKEN}` }, { COUNT_STORE_OWNER_SHA256: "<OWNER_SHA256>" }, { COUNT_STORE_OWNER_SHA256: "AB".repeat(32) }]) {
    const s = stores(extra);
    assert.equal((await s.coordinator.get({ key: "_ops/stop.json" })).status, "rejected");
    assert.equal((await s.coordinator.create({ key: `${EXCH}a`, body: "x" })).status, "rejected");
    assert.equal(calls(s), 0);
  }
  assert.equal((await makeCountStore(baseEnv(), "coordinator").get({ key: `${EXCH}a` })).reason, "count_store_binding_missing");
  assert.equal((await makeCountStore(baseEnv({ CONTROL: fakeBucket(), OUTPUT: fakeBucket() }), "admin").get({ key: `${EXCH}a` })).reason, "role");
});

test("roots: a root holding a producer segment (x, _ops, _control) is refused, so pins cannot alias", async () => {
  for (const root of ["bench/x/", "x/", "bench/q/x/", "bench/x/q/", "bench/_ops/", "bench/_control/", "_ops/"]) {
    const s = stores({ COUNT_STORE_ROOT: root });
    assert.equal((await s.executor.get({ key: `${EXCH}a` })).reason, "count_store_root_invalid", root);
    assert.deepEqual(s.executor.binding(), { status: "unbound", reason: "count_store_root_invalid" }, root);
    assert.equal(calls(s), 0, root);
  }
  // The collision the rule closes: pin (bench/, execution x, relative x/x/part) and pin (bench/x/,
  // execution x, relative x/part) would both write the same physical key.
  const viaRootBench = "bench/" + "x/x/x/" + "x/part";
  const viaRootBenchX = "bench/x/" + "x/x/x/" + "part";
  assert.equal(viaRootBench, viaRootBenchX);
  // Legitimate roots, and the execution id `x` (a producer branch of its own), are accepted.
  for (const root of ["bench/", "bench/q-1/", "bench/a/b/"]) {
    assert.equal(stores({ COUNT_STORE_ROOT: root }).executor.binding().status, "bound", root);
  }
  const x = stores({ COUNT_STORE_EXECUTION_ID: "x" });
  seed(x.output, "x/x/x/part", "legit");
  assert.equal(dec((await x.executor.get({ key: "x/x/x/part" })).body), "legit");
  assert.equal(calls(x), 1);
});

test("pins with distinct roots never share a physical key (producer shapes under the root rule)", () => {
  // Every producer key under a root is one of these shapes; the first segment is always `x` or `_ops`.
  const shapes = (root, e) => [
    `${root}x/${e}/${e}/part`, `${root}x/${e}/_control/${e}/rec`, `${root}_ops/count-read-v1/${e}`,
    `${root}_ops/running/${e}~t-1`, `${root}_ops/owners/${e}`, `${root}_ops/running/${e}`,
    `${root}_ops/count-admission-v1/${OWNER}/${e}`, `${root}_ops/ledger.json`, `${root}_ops/stop.json`,
  ];
  // Pins the rule admits (no root segment is x, _ops or _control) and their executions.
  const pins = [["bench/", "q-1"], ["bench/", "x"], ["bench/q-1/", "q-1"], ["bench/a/b/", "x"], ["bench/q-1/", "x"]];
  // STOP and the ledger are per root by design (one STOP covers every execution under it), so pins
  // that share a root share those two keys; everything execution-scoped must be unique to its pin.
  const rootLevel = (k) => /_ops\/(ledger\.json|stop\.json)$/.test(k);
  const owners = new Map();
  for (const [root, e] of pins) for (const k of shapes(root, e).filter((k) => !rootLevel(k))) {
    const holder = owners.get(k);
    assert.equal(holder, undefined, `${k} is produced by ${holder} and ${root}/${e}`);
    owners.set(k, `${root}/${e}`);
  }
  for (const root of new Set(pins.map(([r]) => r))) {
    assert.equal(shapes(root, "q-1").filter(rootLevel).length, 2);
  }
});

test("binding: role, root and execution come only from the pinned config, with zero R2 calls", async () => {
  const s = stores();
  assert.deepEqual(await s.coordinator.binding(), { status: "bound", role: "coordinator", root: ROOT, execution_id: EXEC });
  assert.deepEqual(await s.executor.binding(), { status: "bound", role: "executor", root: ROOT, execution_id: EXEC });
  // A request cannot choose the scope: any argument is refused, never applied.
  for (const args of [{ root: "evil/" }, { role: "coordinator" }, { execution_id: "other" }, { key: LEDGER }]) {
    assert.deepEqual(rejected(s.executor.binding(args)), ["rejected", "unsupported_option"]);
  }
  // Disabled, placeholder or unbound: no answer that names a scope.
  assert.deepEqual(await stores({ COUNT_STORE_ENABLED: "<SET_TO_1_IN_STAGING>" }).coordinator.binding(), { status: "unbound", reason: "count_store_disabled" });
  assert.deepEqual(await makeCountStore(baseEnv({ CONTROL: fakeBucket(), OUTPUT: fakeBucket(), COUNT_STORE_ROOT: "<AUTHORIZED_ROOT>/" }), "executor").binding(), { status: "unbound", reason: "count_store_root_invalid" });
  assert.deepEqual(await makeCountStore(baseEnv({ CONTROL: fakeBucket(), OUTPUT: fakeBucket() }), "admin").binding(), { status: "unbound", reason: "role" });
  assert.equal(calls(s), 0);
});

test("rejections make zero R2 calls: traversal, escapes, aliases, scope, role, options, bounds", async () => {
  const s = stores();
  const bad = [
    // traversal, escapes and non-plain segments
    ["coordinator", "get", { key: `${EXCH}../x` }, "out_of_scope"],
    ["coordinator", "get", { key: `${EXCH}%2e%2e/x` }, "out_of_scope"],
    ["coordinator", "get", { key: `x/${EXEC}/${EXEC}//x` }, "out_of_scope"],
    ["coordinator", "get", { key: `/x/${EXEC}/${EXEC}/x` }, "out_of_scope"],
    ["coordinator", "get", { key: `${EXCH}a\\b` }, "out_of_scope"],
    ["coordinator", "get", { key: `${EXCH}a\u0000b` }, "out_of_scope"],
    ["coordinator", "get", { key: `r2://bucket/bench/${EXCH}x` }, "out_of_scope"],
    ["coordinator", "get", { key: `bench/${EXCH}x` }, "out_of_scope"],
    ["coordinator", "get", { key: `${EXCH}${"a".repeat(600)}` }, "out_of_scope"],
    ["coordinator", "get", { key: `x/${EXEC}` }, "out_of_scope"],
    ["coordinator", "get", { key: 7 }, "out_of_scope"],
    // reserved segments in a free-form tail: aliases of another root's claim, STOP or a control record
    ["coordinator", "get", { key: `${EXCH}_ops/count-read-v1/other` }, "out_of_scope"],
    ["executor", "create", { key: `${EXCH}_ops/count-read-v1/other`, body: "x" }, "out_of_scope"],
    ["executor", "head", { key: `${EXCH}a/_control/x` }, "out_of_scope"],
    ["coordinator", "get", { key: `${CTRL}_ops/stop.json` }, "out_of_scope"],
    ["coordinator", "create", { key: `${CTRL}x/_control/y`, body: "x" }, "out_of_scope"],
    ["coordinator", "list", { prefix: `${EXCH}_ops/` }, "out_of_scope"],
    ["coordinator", "list", { prefix: `${CTRL}_ops/` }, "out_of_scope"],
    // another execution, a flat (pre-nesting) form, or a missing nested segment
    ["coordinator", "get", { key: "x/other/other/a" }, "out_of_scope"],
    ["coordinator", "get", { key: `x/${EXEC}/other/a` }, "out_of_scope"],
    ["coordinator", "get", { key: `x/${EXEC}/_control/other/a` }, "out_of_scope"],
    ["coordinator", "get", { key: `x/other/_control/other/a` }, "out_of_scope"],
    ["coordinator", "get", { key: `x/${EXEC}/x/a` }, "out_of_scope"],
    ["coordinator", "get", { key: `x/${EXEC}/${EXEC}` }, "out_of_scope"],
    ["coordinator", "get", { key: `x/${EXEC}/_control/${EXEC}` }, "out_of_scope"],
    ["coordinator", "get", { key: `${EXEC}/a` }, "out_of_scope"],
    ["coordinator", "get", { key: `_control/${EXEC}/a` }, "out_of_scope"],
    ["coordinator", "get", { key: "other-exec/x" }, "out_of_scope"],
    ["coordinator", "list", { prefix: `${EXEC}/` }, "out_of_scope"],
    ["coordinator", "list", { prefix: `x/${EXEC}/` }, "out_of_scope"],
    // owner slot and running markers: the exact execution and the exact shape only
    ["coordinator", "create", { key: "_ops/owners/other", body: "x" }, "out_of_scope"],
    ["coordinator", "get", { key: `_ops/owners/${EXEC}/x` }, "out_of_scope"],
    ["coordinator", "create", { key: `_ops/running/other~${TOKEN}`, body: "x" }, "out_of_scope"],
    ["coordinator", "create", { key: `_ops/running/${EXEC}~`, body: "x" }, "out_of_scope"],
    ["coordinator", "create", { key: `_ops/running/${EXEC}~a~b`, body: "x" }, "out_of_scope"],
    ["coordinator", "create", { key: `_ops/running/${EXEC}~a b`, body: "x" }, "out_of_scope"],
    ["coordinator", "get", { key: `_ops/running/${EXEC}~a/b` }, "out_of_scope"],
    ["coordinator", "list", { prefix: "_ops/running/" }, "out_of_scope"],
    ["coordinator", "list", { prefix: "_ops/owners/" }, "out_of_scope"],
    // admission reservation: exact pinned owner and execution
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
    ["coordinator", "create", { key: CLAIM, body: "x" }, "role_denied"],
    ["coordinator", "cas", { key: CLAIM, body: "x", etag: "0".repeat(32) }, "role_denied"],
    ["coordinator", "remove", { key: CLAIM }, "role_denied"],
    ["executor", "get", { key: CLAIM }, "role_denied"],
    ["executor", "create", { key: CLAIM, body: "x" }, "role_denied"],
    ["coordinator", "remove", { key: `${EXCH}part-0` }, "role_denied"],
    ["coordinator", "cas", { key: `${EXCH}part-0`, body: "x", etag: "0".repeat(32) }, "role_denied"],
    ["executor", "create", { key: LEDGER, body: "x" }, "role_denied"],
    ["executor", "get", { key: LEDGER }, "role_denied"],
    ["executor", "create", { key: `${CTRL}x`, body: "x" }, "role_denied"],
    ["executor", "cas", { key: `${CTRL}x`, body: "x", etag: "0".repeat(32) }, "role_denied"],
    ["executor", "get", { key: SLOT }, "role_denied"],
    ["executor", "create", { key: SLOT, body: "x" }, "role_denied"],
    ["coordinator", "remove", { key: SLOT }, "role_denied"],
    ["executor", "get", { key: RUNNING }, "role_denied"],
    ["executor", "remove", { key: RUNNING }, "role_denied"],
    ["coordinator", "cas", { key: RUNNING, body: "x", etag: "0".repeat(32) }, "role_denied"],
    ["coordinator", "create", { key: LEGACY, body: "x" }, "role_denied"],
    ["coordinator", "remove", { key: LEGACY }, "role_denied"],
    ["executor", "cas", { key: `${EXCH}part-0`, body: "x", etag: "0".repeat(32) }, "role_denied"],
    // unneeded verbs and request-selected bucket/root/role
    ["coordinator", "get", { key: `${EXCH}a`, range: { offset: 0, length: 1 } }, "unsupported_option"],
    ["executor", "create", { key: `${EXCH}a`, body: "x", multipart: true }, "unsupported_option"],
    ["executor", "create", { key: `${EXCH}a`, body: "x", copySource: "y" }, "unsupported_option"],
    ["coordinator", "get", { key: `${EXCH}a`, bucket: "other" }, "unsupported_option"],
    ["coordinator", "get", { key: `${EXCH}a`, root: "evil/" }, "unsupported_option"],
    ["executor", "get", { key: `${EXCH}a`, role: "coordinator" }, "unsupported_option"],
    ["coordinator", "list", { prefix: EXCH, cursor: "c" }, "unsupported_option"],
    ["coordinator", "get", null, "bad_request"],
    // bounds (validation still answers before the refusal)
    ["executor", "create", { key: `${EXCH}a`, body: new Uint8Array(MAX_BODY_BYTES + 1) }, "body_too_large"],
    ["executor", "create", { key: `${EXCH}a`, body: "é".repeat(MAX_BODY_BYTES) }, "body_too_large"],
    ["executor", "create", { key: `${EXCH}a`, body: 5 }, "bad_body"],
    ["coordinator", "cas", { key: LEDGER, body: "x", etag: 'W/"abc"' }, "bad_etag"],
    ["coordinator", "cas", { key: LEDGER, body: "x", etag: "*" }, "bad_etag"],
    ["coordinator", "list", { prefix: EXCH, limit: MAX_LIST + 1 }, "bad_limit"],
    ["coordinator", "list", { prefix: EXCH, limit: 0 }, "bad_limit"],
    ["coordinator", "list", { prefix: `${EXCH.slice(0, -1)}` }, "bad_prefix"],
    ["coordinator", "list", { prefix: "" }, "bad_prefix"],
    ["coordinator", "list", { prefix: "_ops/" }, "out_of_scope"],
    ["coordinator", "list", { prefix: "/" }, "out_of_scope"],
  ];
  for (const [role, op, args, reason] of bad) {
    const out = await s[role][op](args);
    assert.deepEqual([out.status, out.reason], ["rejected", reason], `${role}.${op} ${JSON.stringify(args)?.slice(0, 80)}`);
  }
  assert.equal(calls(s), 0);
});

test("every mutation is refused before any bucket access, for every role, STOP set or not", async () => {
  const cases = [
    ["coordinator", "create", { key: LEDGER, body: "x" }], ["coordinator", "cas", { key: LEDGER, body: "x", etag: "0".repeat(32) }],
    ["coordinator", "create", { key: SLOT, body: TOKEN }], ["coordinator", "cas", { key: SLOT, body: `released:${TOKEN}`, etag: "0".repeat(32) }],
    ["coordinator", "create", { key: RUNNING, body: "r" }], ["coordinator", "remove", { key: RUNNING }],
    ["coordinator", "create", { key: ADMIT, body: "r" }], ["coordinator", "create", { key: `${CTRL}admit.json`, body: "a" }],
    ["coordinator", "create", { key: `${EXCH}part-0`, body: "x" }], ["executor", "create", { key: `${EXCH}part-0`, body: "x" }],
  ];
  for (const stopSet of [false, true]) {
    for (const [role, op, args] of cases) {
      const s = stores();
      if (stopSet) s.control.objects.set(`bench/_ops/stop.json`, { bytes: enc("{}"), meta: {}, etag: "e".repeat(32) });
      seed(s.control, SLOT, TOKEN);
      seed(s.control, RUNNING, "r");
      assert.deepEqual(rejected(await s[role][op](args)), ["rejected", REFUSED], `${role}.${op} stop=${stopSet}`);
      assert.equal(calls(s), 0, `${role}.${op}: no bucket access at all`);
    }
  }
  // A broken STOP read is not consulted either: the refusal does not depend on it.
  const broken = stores();
  broken.control.head = async () => { throw new Error("boom"); };
  assert.deepEqual(rejected(await broken.executor.create({ key: `${EXCH}a`, body: "x" })), ["rejected", REFUSED]);
  assert.equal(calls(broken), 0);
});

test("routing: reads reach the physical bucket the inherited SplitStore rule names; the claim is the one raw OUTPUT key", async () => {
  const s = stores();
  seed(s.control, LEDGER, "{}");
  seed(s.control, SLOT, TOKEN);
  seed(s.control, RUNNING, "r");
  seed(s.control, `${CTRL}admit.json`, "a");
  seed(s.output, `${EXCH}part-0.arrow`, new Uint8Array([1, 2]));
  seed(s.output, CLAIM, "leaf-claim");
  const control = [...s.control.objects.keys()].sort();
  assert.deepEqual(control, [`bench/${CTRL}admit.json`, `bench/${LEDGER}`, `bench/${RUNNING}`, `bench/${SLOT}`].sort());
  assert.deepEqual([...s.output.objects.keys()].sort(), [`bench/${CLAIM}`, `bench/${EXCH}part-0.arrow`].sort());
  // Every physical CONTROL key is one SplitStore routes to CONTROL; the exchange key is not.
  assert.ok(control.every((k) => splitStoreControl(k.slice(ROOT.length))));
  assert.ok(!splitStoreControl(`${EXCH}part-0.arrow`));
  assert.equal(dec((await s.executor.get({ key: `${CTRL}admit.json` })).body), "a");
  assert.equal(dec((await s.executor.get({ key: `${EXCH}part-0.arrow` })).body).length, 2);
  assert.equal((await s.executor.head({ key: "_ops/stop.json" })).status, "absent");
  // The claim is read from OUTPUT (where the leaf wrote it), and only by the coordinator.
  assert.equal(dec((await s.coordinator.get({ key: CLAIM })).body), "leaf-claim");
  assert.equal((await s.executor.get({ key: CLAIM })).reason, "role_denied");
});

test("admission reservation and ledger: reads are live, the reservation is never created or replaced here", async () => {
  const s = stores();
  seed(s.control, ADMIT, '{"r":1}', "f".repeat(32));
  const got = await s.coordinator.get({ key: ADMIT });
  assert.deepEqual([dec(got.body), got.etag], ['{"r":1}', "f".repeat(32)]);
  assert.equal((await s.coordinator.head({ key: ADMIT })).etag, "f".repeat(32));
  assert.deepEqual(rejected(await s.coordinator.create({ key: ADMIT, body: '{"r":2}' })), ["rejected", REFUSED]);
  assert.deepEqual(rejected(await s.coordinator.cas({ key: LEDGER, body: "2", etag: "f".repeat(32) })), ["rejected", REFUSED]);
  assert.equal(dec(s.control.objects.get(`bench/${ADMIT}`).bytes), '{"r":1}');
  assert.equal(mutations(s), 0);
});

test("list never exposes reserved, aliased or other-area keys and still pages legitimate results", async () => {
  const s = stores();
  const put = (bucket, key) => bucket.objects.set(`bench/${key}`, { bytes: enc("x"), meta: {}, etag: "a".repeat(32) });
  put(s.output, `${EXCH}_ops/count-read-v1/other`); put(s.output, `${EXCH}a/_control/x`);
  put(s.output, `${EXCH}sub/_ops/y`); put(s.output, `x/other/other/part-0`);
  put(s.control, `${CTRL}_ops/stop.json`);
  for (let i = 0; i < 5; i++) put(s.output, `${EXCH}part-${i}`);
  for (let i = 0; i < 3; i++) put(s.control, `${CTRL}c-${i}`);
  const all = (await s.executor.list({ prefix: EXCH })).objects.map((o) => o.key);
  assert.deepEqual(all, [0, 1, 2, 3, 4].map((i) => `${EXCH}part-${i}`));
  const two = await s.coordinator.list({ prefix: EXCH, limit: 2 });
  assert.deepEqual([two.objects.length, two.truncated], [2, true]);
  assert.equal((await s.coordinator.list({ prefix: EXCH, limit: 5 })).truncated, false);
  assert.deepEqual((await s.executor.list({ prefix: CTRL })).objects.map((o) => o.key), [0, 1, 2].map((i) => `${CTRL}c-${i}`));
  // Hidden keys filling whole pages do not hide the legitimate ones, and over-read stays bounded.
  const many = stores();
  for (let i = 0; i < 150; i++) put(many.output, `${EXCH}_ops/z-${String(i).padStart(3, "0")}`);
  for (let i = 0; i < 3; i++) put(many.output, `${EXCH}part-${i}`);
  const pages = await many.executor.list({ prefix: EXCH });
  assert.deepEqual(pages.objects.map((o) => o.key), [0, 1, 2].map((i) => `${EXCH}part-${i}`));
  assert.ok(many.output.calls.length <= 4);
});

test("bounded reads: strong ETags, get, list pages, object size, and no write path", async () => {
  const s = stores();
  seed(s.output, `${EXCH}result.json`, "A", "00000000000000000000000000000001");
  const got = await s.executor.get({ key: `${EXCH}result.json` });
  assert.deepEqual([dec(got.body), got.etag], ["A", "00000000000000000000000000000001"]);
  for (let i = 0; i < 3; i++) seed(s.output, `${EXCH}p-${i}`, "x");
  const page = await s.executor.list({ prefix: EXCH, limit: 2 });
  assert.deepEqual([page.objects.length, page.truncated, page.objects[0].key.startsWith(EXCH)], [2, true, true]);
  s.output.objects.set(`bench/${EXCH}big`, { bytes: new Uint8Array(MAX_BODY_BYTES + 1), meta: {}, etag: "f".repeat(32) });
  const before = s.output.calls.length;
  const big = await s.executor.get({ key: `${EXCH}big` });
  assert.deepEqual([big.status, big.reason, big.body], ["rejected", "object_too_large", undefined]);
  assert.equal(s.output.calls.length, before + 1);
  assert.deepEqual(rejected(await s.executor.create({ key: `${EXCH}result.json`, body: "B" })), ["rejected", REFUSED]);
  assert.equal(mutations(s), 0);
});

test("owner slot and running marker: reads are generation-bound and byte-exact; every write is refused", async () => {
  const s = stores();
  // No slot: a marker has no generation to belong to.
  seed(s.control, RUNNING, "r");
  assert.deepEqual(rejected(await s.coordinator.get({ key: RUNNING })), ["rejected", "generation_mismatch"]);
  seed(s.control, SLOT, TOKEN);
  assert.equal((await s.coordinator.get({ key: RUNNING })).status, "ok");
  assert.equal((await s.coordinator.head({ key: RUNNING })).status, "ok");
  // Another generation's token, against the same slot, refused even though its marker exists.
  seed(s.control, `_ops/running/${EXEC}~t-2`, "x");
  assert.deepEqual(rejected(await s.coordinator.get({ key: `_ops/running/${EXEC}~t-2` })), ["rejected", "generation_mismatch"]);
  assert.deepEqual(rejected(await s.coordinator.head({ key: `_ops/running/${EXEC}~t-2` })), ["rejected", "generation_mismatch"]);
  // A released slot no longer holds the generation.
  seed(s.control, SLOT, `released:${TOKEN}`);
  assert.deepEqual(rejected(await s.coordinator.get({ key: RUNNING })), ["rejected", "generation_mismatch"]);
  // Byte-exact: a BOM, a trailing newline or a different case is a different slot, not the token.
  for (const held of ["﻿" + TOKEN, TOKEN + "\n", TOKEN.toUpperCase(), " " + TOKEN]) {
    seed(s.control, SLOT, held);
    assert.deepEqual(rejected(await s.coordinator.get({ key: RUNNING })), ["rejected", "generation_mismatch"], JSON.stringify(held));
  }
  seed(s.control, SLOT, enc(TOKEN));
  assert.equal((await s.coordinator.get({ key: RUNNING })).status, "ok");
  // Absent, oversized or unreadable slots fail closed.
  seed(s.control, SLOT, "t".repeat(300));
  assert.deepEqual(rejected(await s.coordinator.get({ key: RUNNING })), ["rejected", "generation_mismatch"]);
  const broken = stores();
  broken.control.get = async () => { throw new Error("boom"); };
  seed(broken.control, SLOT, TOKEN);
  assert.deepEqual(rejected(await broken.coordinator.get({ key: RUNNING })), ["rejected", "generation_unknown"]);
  // Pre-upgrade marker: readable for detection, never created or removed here.
  assert.equal((await s.coordinator.get({ key: LEGACY })).status, "absent");
  assert.deepEqual(rejected(await s.coordinator.create({ key: LEGACY, body: "x" })), ["rejected", "role_denied"]);
  // Every write to the slot or a marker is refused before any bucket access.
  const writes = mutations(s);
  for (const [op, args] of [["create", { key: SLOT, body: "x" }], ["cas", { key: SLOT, body: "x", etag: "0".repeat(32) }], ["create", { key: RUNNING, body: "x" }], ["remove", { key: RUNNING }]]) {
    assert.deepEqual(rejected(await s.coordinator[op](args)), ["rejected", REFUSED], `${op} ${args.key}`);
  }
  assert.equal(mutations(s), writes);
});

test("STOP: reads stay live and STOP needs no write to be honored, because no write is made", async () => {
  const s = stores();
  seed(s.control, "_ops/stop.json", "{}");
  seed(s.control, LEDGER, "1");
  assert.equal((await s.executor.head({ key: "_ops/stop.json" })).status, "ok");
  assert.equal((await s.coordinator.get({ key: LEDGER })).status, "ok");
  for (const [role, op, args] of [
    ["coordinator", "create", { key: LEDGER, body: "x" }], ["coordinator", "cas", { key: LEDGER, body: "x", etag: "a".repeat(32) }],
    ["coordinator", "create", { key: `${CTRL}a`, body: "x" }], ["coordinator", "create", { key: `${EXCH}a`, body: "x" }],
    ["executor", "create", { key: `${EXCH}a`, body: "x" }], ["coordinator", "remove", { key: RUNNING }],
  ]) assert.deepEqual(rejected(await s[role][op](args)), ["rejected", REFUSED], `${role}.${op}`);
  assert.equal(mutations(s), 0);
});

test("a failed R2 read is observable as unknown, never a success; writes never reach R2 to fail", async () => {
  const s = stores();
  s.output.get = async () => { s.output.calls.push(["get"]); throw new Error("network"); };
  const out = await s.executor.get({ key: `${EXCH}a` });
  assert.deepEqual([out.status, out.attempted], ["unknown", true]);
  assert.equal(s.output.calls.filter(([c]) => c === "put").length, 0);
  assert.deepEqual(rejected(await s.executor.create({ key: `${EXCH}a`, body: "x" })), ["rejected", REFUSED]);
  assert.equal(s.output.calls.filter(([c]) => c === "put").length, 0);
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
const snapshot = async ({ control, output }) => JSON.stringify([(await control.list()).objects.map((o) => [o.key, o.etag]), (await output.list()).objects.map((o) => [o.key, o.etag])]);

test("pinned workerd: reads of seeded real R2 are scoped; every write is refused with zero R2 writes", { skip }, async (t) => {
  const { mf, call, control, output } = await miniflare();
  t.after(() => mf.dispose());
  await output.put(`${ROOT}${EXCH}result.json`, "A");
  await control.put(`${ROOT}${LEDGER}`, "v1");
  const got = await call("executor", "get", { key: `${EXCH}result.json` });
  assert.equal(got.status, "ok");
  assert.equal(String.fromCharCode(...got.body), "A");
  assert.equal((await call("coordinator", "get", { key: LEDGER })).status, "ok");
  assert.equal((await call("executor", "get", { key: LEDGER })).reason, "role_denied");
  const before = await snapshot({ control, output });
  for (const [role, op, args] of [
    ["executor", "create", { key: `${EXCH}result.json`, body: "B" }],
    ["coordinator", "create", { key: `${EXCH}new`, body: "B" }],
    ["coordinator", "cas", { key: LEDGER, body: "v2", etag: got.etag }],
    ["coordinator", "create", { key: SLOT, body: TOKEN }],
    ["coordinator", "remove", { key: RUNNING }],
  ]) assert.deepEqual(rejected(await call(role, op, args)), ["rejected", REFUSED], `${role}.${op}`);
  assert.equal(await snapshot({ control, output }), before);
  assert.equal(await (await output.get(`${ROOT}${EXCH}result.json`)).text(), "A");
});

test("pinned workerd: generation-bound marker reads on real R2 are byte-exact; writes refused", { skip }, async (t) => {
  const { mf, call, control, output } = await miniflare();
  t.after(() => mf.dispose());
  await control.put(`${ROOT}${RUNNING}`, "r");
  assert.deepEqual(rejected(await call("coordinator", "get", { key: RUNNING })), ["rejected", "generation_mismatch"]);
  await control.put(`${ROOT}${SLOT}`, "﻿" + TOKEN);
  assert.deepEqual(rejected(await call("coordinator", "get", { key: RUNNING })), ["rejected", "generation_mismatch"]);
  await control.put(`${ROOT}${SLOT}`, TOKEN);
  assert.equal(await (await call("coordinator", "get", { key: RUNNING })).status, "ok");
  assert.deepEqual(rejected(await call("coordinator", "create", { key: `_ops/running/${EXEC}~t-2`, body: "x" })), ["rejected", REFUSED]);
  assert.deepEqual(rejected(await call("coordinator", "cas", { key: SLOT, body: `released:${TOKEN}`, etag: "0".repeat(32) })), ["rejected", REFUSED]);
  assert.equal(await (await control.get(`${ROOT}${SLOT}`)).text(), TOKEN);
  assert.equal(await (await control.get(`${ROOT}${RUNNING}`)).text(), "r");
});

test("pinned workerd: STOP, scope, role and claim reads on real R2; claim survives; writes refused", { skip }, async (t) => {
  const { mf, call, control, output } = await miniflare();
  t.after(() => mf.dispose());
  await output.put(`${ROOT}${CLAIM}`, "leaf-claim");
  // Another root's claim aliased below this execution's commit root, and a nested control key.
  await output.put(`${ROOT}${EXCH}_ops/count-read-v1/other`, "other-root-claim");
  await control.put(`${ROOT}${CTRL}_ops/stop.json`, "nested-stop");
  await control.put(`${ROOT}_ops/stop.json`, "{}");
  const before = await snapshot({ control, output });
  for (const [role, op, args] of [
    ["coordinator", "get", { key: `${EXCH}_ops/count-read-v1/other` }],
    ["executor", "head", { key: `${EXCH}_ops/count-read-v1/other` }],
    ["coordinator", "get", { key: `${CTRL}_ops/stop.json` }],
    ["coordinator", "list", { prefix: `${EXCH}_ops/count-read-v1/` }],
    ["executor", "get", { key: CLAIM }],
    ["coordinator", "get", { key: `other/${EXEC}` }],
    ["executor", "get", { key: SLOT }],
  ]) assert.equal((await call(role, op, args)).status, "rejected", `${role}.${op}`);
  for (const [role, op, args] of [
    ["coordinator", "create", { key: LEDGER, body: "x" }], ["executor", "create", { key: `${EXCH}part-0`, body: "x" }],
    ["coordinator", "create", { key: `${EXCH}seal`, body: "x" }],
  ]) assert.deepEqual(rejected(await call(role, op, args)), ["rejected", REFUSED], `${role}.${op}`);
  // The leaf's claim is outside every role's write policy: no create, CAS or remove, whatever the state.
  for (const [op, args] of [["create", { key: CLAIM, body: "x" }], ["cas", { key: CLAIM, body: "x", etag: "0".repeat(32) }], ["remove", { key: CLAIM }]]) {
    assert.deepEqual(rejected(await call("coordinator", op, args)), ["rejected", "role_denied"], op);
  }
  assert.equal(await snapshot({ control, output }), before);
  const survivor = await call("coordinator", "get", { key: CLAIM });
  assert.equal(String.fromCharCode(...survivor.body), "leaf-claim");
  assert.equal(await (await output.get(`${ROOT}${CLAIM}`)).text(), "leaf-claim");
  assert.equal((await call("executor", "head", { key: "_ops/stop.json" })).status, "ok");
});

test("pinned workerd: binding answers per role from the pinned scope, refuses request scope, touches no bucket", { skip }, async (t) => {
  const { mf, call, control, output } = await miniflare();
  t.after(() => mf.dispose());
  assert.deepEqual(await call("coordinator", "binding"), { status: "bound", role: "coordinator", root: ROOT, execution_id: EXEC });
  assert.deepEqual(await call("executor", "binding"), { status: "bound", role: "executor", root: ROOT, execution_id: EXEC });
  assert.equal((await call("executor", "binding", { root: "evil/" })).reason, "unsupported_option");
  assert.deepEqual([(await control.list()).objects.length, (await output.list()).objects.length], [0, 0]);
  const off = await miniflare({ COUNT_STORE_ENABLED: "<SET_TO_1_IN_STAGING>" });
  t.after(() => off.mf.dispose());
  assert.deepEqual(await off.call("coordinator", "binding"), { status: "unbound", reason: "count_store_disabled" });
});

test("pinned workerd: the disabled placeholder config touches no bucket and fetch serves nothing", { skip }, async (t) => {
  const { mf, call, control, output } = await miniflare({ COUNT_STORE_ENABLED: "<SET_TO_1_IN_STAGING>" });
  t.after(() => mf.dispose());
  const out = await call("coordinator", "create", { key: `${EXCH}a`, body: "x" });
  assert.deepEqual([out.status, out.reason], ["rejected", "count_store_disabled"]);
  assert.deepEqual([(await control.list()).objects.length, (await output.list()).objects.length], [0, 0]);
  const direct = await (await mf.getWorker("store")).fetch("http://store/anything", { method: "POST", body: "{}" });
  assert.equal(direct.status, 404);
});
