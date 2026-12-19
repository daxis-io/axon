// The scoped COUNT store adapter. Logic and zero-call rejections run against a counting stand-in
// bucket (always); conditional create/CAS/ETag, STOP, generation and claim survival run against the
// pinned Miniflare/workerd with real local R2 bindings and a real Service-binding RPC (skipped, with
// the reason, when the pinned tools are not installed: `npm ci` in crates/scan-leaf-worker, or point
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
const ROOT = "bench/";
const TOKEN = "t-1";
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
const dec = (b) => new TextDecoder().decode(b);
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
const seed = (bucket, key, text, etag = "a".repeat(32)) => bucket.objects.set(`${ROOT}${key}`, { bytes: enc(text), meta: {}, etag });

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
    ["coordinator", "create", { key: `${EXCH}_ops/count-read-v1/other`, body: "x" }, "out_of_scope"],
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
    ["coordinator", "create", { key: `${EXCH}a`, body: "x", multipart: true }, "unsupported_option"],
    ["coordinator", "create", { key: `${EXCH}a`, body: "x", copySource: "y" }, "unsupported_option"],
    ["coordinator", "get", { key: `${EXCH}a`, bucket: "other" }, "unsupported_option"],
    ["coordinator", "get", { key: `${EXCH}a`, root: "evil/" }, "unsupported_option"],
    ["executor", "get", { key: `${EXCH}a`, role: "coordinator" }, "unsupported_option"],
    ["coordinator", "list", { prefix: EXCH, cursor: "c" }, "unsupported_option"],
    ["coordinator", "get", null, "bad_request"],
    // bounds
    ["coordinator", "create", { key: `${EXCH}a`, body: new Uint8Array(MAX_BODY_BYTES + 1) }, "body_too_large"],
    ["coordinator", "create", { key: `${EXCH}a`, body: "é".repeat(MAX_BODY_BYTES) }, "body_too_large"],
    ["coordinator", "create", { key: `${EXCH}a`, body: 5 }, "bad_body"],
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

test("routing: CONTROL and OUTPUT follow the inherited SplitStore rule; the claim is the one raw OUTPUT key", async () => {
  const s = stores();
  assert.equal((await s.coordinator.create({ key: LEDGER, body: "{}" })).status, "created");
  assert.equal((await s.coordinator.create({ key: SLOT, body: TOKEN })).status, "created");
  assert.equal((await s.coordinator.create({ key: RUNNING, body: "r" })).status, "created");
  assert.equal((await s.coordinator.create({ key: `${CTRL}admit.json`, body: "a" })).status, "created");
  assert.equal((await s.executor.create({ key: `${EXCH}part-0.arrow`, body: new Uint8Array([1, 2]) })).status, "created");
  const control = [...s.control.objects.keys()].sort();
  assert.deepEqual(control, [`bench/${CTRL}admit.json`, `bench/${LEDGER}`, `bench/${RUNNING}`, `bench/${SLOT}`].sort());
  assert.deepEqual([...s.output.objects.keys()], [`bench/${EXCH}part-0.arrow`]);
  // Every physical CONTROL key is one SplitStore routes to CONTROL, and no OUTPUT exchange key is.
  assert.ok(control.every((k) => splitStoreControl(k.slice(ROOT.length))));
  assert.ok(!splitStoreControl(`${EXCH}part-0.arrow`));
  const read = await s.executor.get({ key: `${CTRL}admit.json` });
  assert.equal(dec(read.body), "a");
  assert.equal((await s.executor.head({ key: "_ops/stop.json" })).status, "absent");
});

test("admission reservation: create-only, immutable same-ID repeats, physical CONTROL key", async () => {
  const s = stores();
  const first = await s.coordinator.create({ key: ADMIT, body: '{"r":1}' });
  assert.equal(first.status, "created");
  assert.deepEqual([...s.control.objects.keys()], [`bench/${ADMIT}`]);
  assert.equal(s.output.calls.length, 0);
  const again = await s.coordinator.create({ key: ADMIT, body: '{"r":1}' });
  assert.deepEqual([again.status, again.etag], ["duplicate", first.etag]);
  const other = await s.coordinator.create({ key: ADMIT, body: '{"r":2}' });
  assert.deepEqual([other.status, other.etag], ["conflict", first.etag]);
  const got = await s.coordinator.get({ key: ADMIT });
  assert.deepEqual([dec(got.body), got.etag], ['{"r":1}', first.etag]);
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

test("create-only, same-ID duplicate vs conflict, CAS stale, strong etag, bounded get/list", async () => {
  const s = stores();
  const key = `${EXCH}result.json`;
  const first = await s.executor.create({ key, body: "A" });
  assert.deepEqual([first.status, first.etag], ["created", "00000000000000000000000000000001"]);
  assert.equal((await s.executor.create({ key, body: "A" })).status, "duplicate");
  assert.equal((await s.executor.create({ key, body: "B" })).status, "conflict");
  assert.equal(dec((await s.executor.get({ key })).body), "A");

  const l1 = await s.coordinator.create({ key: LEDGER, body: "1" });
  assert.equal((await s.coordinator.cas({ key: LEDGER, body: "2", etag: l1.etag })).status, "swapped");
  assert.equal((await s.coordinator.cas({ key: LEDGER, body: "3", etag: l1.etag })).status, "stale");
  assert.equal((await s.coordinator.cas({ key: `${CTRL}none`, body: "3", etag: l1.etag })).status, "stale");
  assert.equal(dec((await s.coordinator.get({ key: LEDGER })).body), "2");

  for (let i = 0; i < 3; i++) await s.executor.create({ key: `${EXCH}p-${i}`, body: "x" });
  const page = await s.executor.list({ prefix: EXCH, limit: 2 });
  assert.deepEqual([page.objects.length, page.truncated, page.objects[0].key.startsWith(EXCH)], [2, true, true]);

  s.output.objects.set(`bench/${EXCH}big`, { bytes: new Uint8Array(MAX_BODY_BYTES + 1), meta: {}, etag: "f".repeat(32) });
  const before = s.output.calls.length;
  const big = await s.executor.get({ key: `${EXCH}big` });
  assert.deepEqual([big.status, big.reason, big.body], ["rejected", "object_too_large", undefined]);
  assert.equal(s.output.calls.length, before + 1);
});

test("owner slot and running marker bind the generation: create, read, remove and release fail closed", async () => {
  const s = stores();
  // A marker has no generation until its owner slot holds its token: refused with zero writes.
  assert.deepEqual(rejected(await s.coordinator.create({ key: RUNNING, body: "r" })), ["rejected", "generation_mismatch"]);
  assert.equal(mutations(s), 0);
  const slot = await s.coordinator.create({ key: SLOT, body: TOKEN });
  assert.equal(slot.status, "created");
  assert.equal((await s.coordinator.create({ key: RUNNING, body: "r" })).status, "created");
  assert.equal((await s.coordinator.get({ key: RUNNING })).status, "ok");
  // Another generation's token, against the same slot: refused, zero writes.
  const other = `_ops/running/${EXEC}~t-2`;
  const before = mutations(s);
  assert.deepEqual(rejected(await s.coordinator.create({ key: other, body: "x" })), ["rejected", "generation_mismatch"]);
  assert.deepEqual(rejected(await s.coordinator.get({ key: other })), ["rejected", "generation_mismatch"]);
  assert.deepEqual(rejected(await s.coordinator.remove({ key: other })), ["rejected", "generation_mismatch"]);
  assert.equal(mutations(s), before);
  // Its own generation clears the marker; the released slot then refuses the old generation.
  assert.equal((await s.coordinator.remove({ key: RUNNING })).status, "removed");
  assert.equal(s.control.objects.has(`bench/${RUNNING}`), false);
  const released = await s.coordinator.cas({ key: SLOT, body: `released:${TOKEN}`, etag: slot.etag });
  assert.equal(released.status, "swapped");
  assert.deepEqual(rejected(await s.coordinator.create({ key: RUNNING, body: "r" })), ["rejected", "generation_mismatch"]);
  // A successor acquires the slot with its own token; the old generation can no longer touch it.
  assert.equal((await s.coordinator.cas({ key: SLOT, body: "t-2", etag: released.etag })).status, "swapped");
  assert.equal((await s.coordinator.create({ key: other, body: "r2" })).status, "created");
  assert.deepEqual(rejected(await s.coordinator.remove({ key: RUNNING })), ["rejected", "generation_mismatch"]);
  assert.equal(s.control.objects.has(`bench/${other}`), true);
  // Pre-upgrade marker: readable for detection, never created or removed here.
  assert.equal((await s.coordinator.get({ key: LEGACY })).status, "absent");
  assert.equal(s.control.objects.has(`bench/${LEGACY}`), false);
  // An absent, oversized or unreadable slot fails closed before any write.
  const absent = stores();
  assert.equal((await absent.coordinator.create({ key: RUNNING, body: "r" })).reason, "generation_mismatch");
  const big = stores();
  seed(big.control, SLOT, "t".repeat(300));
  assert.equal((await big.coordinator.create({ key: `_ops/running/${EXEC}~${"t".repeat(300)}`, body: "r" })).reason, "out_of_scope");
  seed(big.control, SLOT, "t".repeat(300));
  assert.equal((await big.coordinator.create({ key: RUNNING, body: "r" })).reason, "generation_mismatch");
  const broken = stores();
  broken.control.get = async () => { throw new Error("boom"); };
  seed(broken.control, SLOT, TOKEN);
  assert.equal((await broken.coordinator.create({ key: RUNNING, body: "r" })).reason, "generation_unknown");
  assert.equal(mutations(broken), 0);
});

test("STOP blocks every mutable operation, fails closed when unreadable, and leaves reads and drain", async () => {
  const s = stores();
  seed(s.control, SLOT, TOKEN);
  seed(s.control, RUNNING, "r");
  const led = await s.coordinator.create({ key: LEDGER, body: "1" });
  s.control.objects.set("bench/_ops/stop.json", { bytes: enc("{}"), meta: {}, etag: "e".repeat(32) });
  const writes = [
    s.coordinator.create({ key: LEDGER, body: "x" }), s.coordinator.cas({ key: LEDGER, body: "x", etag: led.etag }),
    s.coordinator.create({ key: `${CTRL}a`, body: "x" }), s.coordinator.create({ key: `${EXCH}a`, body: "x" }),
    s.coordinator.cas({ key: SLOT, body: "x", etag: "0".repeat(32) }), s.coordinator.create({ key: `_ops/running/${EXEC}~t-2`, body: "x" }),
    s.executor.create({ key: `${EXCH}a`, body: "x" }),
  ];
  for (const out of await Promise.all(writes)) assert.equal(out.status, "stopped");
  assert.equal(s.output.calls.length, 0);
  assert.equal((await s.executor.head({ key: "_ops/stop.json" })).status, "ok");
  assert.equal((await s.coordinator.get({ key: LEDGER })).status, "ok");
  assert.equal((await s.coordinator.remove({ key: RUNNING })).status, "removed");

  const broken = stores();
  broken.control.head = async () => { throw new Error("boom"); };
  assert.equal((await broken.executor.create({ key: `${EXCH}a`, body: "x" })).status, "stop_unknown");
  assert.equal(broken.output.calls.length, 0);
});

test("a failed write is `unknown` and never retried; the claim key has no write path", async () => {
  const s = stores();
  s.output.put = async () => { s.output.calls.push(["put"]); throw new Error("network"); };
  const out = await s.executor.create({ key: `${EXCH}a`, body: "x" });
  assert.deepEqual([out.status, out.attempted], ["unknown", true]);
  assert.equal(s.output.calls.filter(([c]) => c === "put").length, 1);

  const claim = `bench/${CLAIM}`;
  s.output.objects.set(claim, { bytes: enc("claimed"), meta: {}, etag: "c".repeat(32) });
  for (const role of ["coordinator", "executor"]) for (const op of ["create", "cas", "remove"]) {
    await s[role][op]({ key: CLAIM, body: "x", etag: "c".repeat(32) }).catch(() => {});
  }
  assert.equal(dec(s.output.objects.get(claim).bytes), "claimed");
  assert.equal((await s.coordinator.get({ key: CLAIM })).status, "ok");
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
  const created = await call("executor", "create", { key: `${EXCH}result.json`, body: "A" });
  assert.equal(created.status, "created");
  const stored = await output.head(`${ROOT}${EXCH}result.json`);
  assert.equal(created.etag, stored.etag);
  assert.match(created.etag, /^[0-9a-f]{32}$/);
  assert.equal((await call("executor", "create", { key: `${EXCH}result.json`, body: "A" })).status, "duplicate");
  assert.equal((await call("coordinator", "create", { key: `${EXCH}result.json`, body: "B" })).status, "conflict");
  assert.equal(await (await output.get(`${ROOT}${EXCH}result.json`)).text(), "A");
  assert.equal(await control.head(`${ROOT}${EXCH}result.json`), null);

  const l1 = await call("coordinator", "create", { key: LEDGER, body: "v1" });
  const swapped = await call("coordinator", "cas", { key: LEDGER, body: "v2", etag: l1.etag });
  assert.equal(swapped.status, "swapped");
  assert.notEqual(swapped.etag, l1.etag);
  assert.equal((await call("coordinator", "cas", { key: LEDGER, body: "v3", etag: l1.etag })).status, "stale");
  assert.equal(await (await control.get(`${ROOT}${LEDGER}`)).text(), "v2");
  const got = await call("coordinator", "get", { key: LEDGER });
  assert.deepEqual([got.status, got.etag, String.fromCharCode(...got.body)], ["ok", swapped.etag, "v2"]);
  assert.equal((await call("executor", "cas", { key: `${EXCH}result.json`, body: "x", etag: created.etag })).status, "no_such_method");

  // Atomic under concurrency: of 8 racing creates and 8 racing CAS from one ETag, exactly one wins.
  const race = await Promise.all(Array.from({ length: 8 }, (_, i) => call("executor", "create", { key: `${EXCH}race`, body: `w${i}` })));
  assert.equal(race.filter((r) => r.status === "created").length, 1);
  assert.equal(race.filter((r) => r.status === "conflict").length, 7);
  const base = (await call("coordinator", "get", { key: LEDGER })).etag;
  const cas = await Promise.all(Array.from({ length: 8 }, (_, i) => call("coordinator", "cas", { key: LEDGER, body: `c${i}`, etag: base })));
  assert.equal(cas.filter((r) => r.status === "swapped").length, 1);
  assert.equal(cas.filter((r) => r.status === "stale").length, 7);

  // Bounded list and bounded body through the real binding.
  for (let i = 0; i < 3; i++) await call("executor", "create", { key: `${EXCH}p-${i}`, body: "x" });
  const page = await call("coordinator", "list", { prefix: EXCH, limit: 2 });
  assert.deepEqual([page.objects.length, page.truncated], [2, true]);
  const objectsBefore = (await output.list()).objects.length;
  const huge = await call("executor", "create", { key: `${EXCH}huge`, body: bytes(Array.from({ length: MAX_BODY_BYTES + 1 }, () => 1)) });
  assert.deepEqual([huge.status, huge.reason], ["rejected", "body_too_large"]);
  assert.equal((await output.list()).objects.length, objectsBefore);
});

test("pinned workerd: admission reservation concurrent creates, immutable repeats, STOP zero writes", { skip }, async (t) => {
  const { mf, call, control, output } = await miniflare();
  t.after(() => mf.dispose());
  const physical = `${ROOT}${ADMIT}`;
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

test("pinned workerd: owner slot and marker generation on real R2, release CAS, stale generation refused", { skip }, async (t) => {
  const { mf, call, control, output } = await miniflare();
  t.after(() => mf.dispose());
  assert.deepEqual(rejected(await call("coordinator", "create", { key: RUNNING, body: "r" })), ["rejected", "generation_mismatch"]);
  const slot = await call("coordinator", "create", { key: SLOT, body: TOKEN });
  assert.equal(slot.status, "created");
  assert.equal(await (await control.get(`${ROOT}${SLOT}`)).text(), TOKEN);
  assert.equal((await call("coordinator", "create", { key: RUNNING, body: "r" })).status, "created");
  assert.equal(await (await control.get(`${ROOT}${RUNNING}`)).text(), "r");
  assert.deepEqual(rejected(await call("coordinator", "create", { key: `_ops/running/${EXEC}~t-2`, body: "x" })), ["rejected", "generation_mismatch"]);
  assert.equal((await call("coordinator", "remove", { key: RUNNING })).status, "removed");
  assert.equal(await control.head(`${ROOT}${RUNNING}`), null);
  const released = await call("coordinator", "cas", { key: SLOT, body: `released:${TOKEN}`, etag: slot.etag });
  assert.equal(released.status, "swapped");
  assert.deepEqual(rejected(await call("coordinator", "create", { key: RUNNING, body: "r" })), ["rejected", "generation_mismatch"]);
  assert.equal((await call("coordinator", "cas", { key: SLOT, body: "t-2", etag: slot.etag })).status, "stale");
  assert.equal(await (await control.get(`${ROOT}${SLOT}`)).text(), `released:${TOKEN}`);
  // The leaf's claim is outside every coordinator and executor write path.
  await output.put(`${ROOT}${CLAIM}`, "leaf-claim");
  assert.equal((await call("coordinator", "remove", { key: CLAIM })).status, "rejected");
  assert.equal(await (await output.get(`${ROOT}${CLAIM}`)).text(), "leaf-claim");
});

test("pinned workerd: STOP, scope and role rejections reach no bucket, claims survive", { skip }, async (t) => {
  const { mf, call, control, output } = await miniflare();
  t.after(() => mf.dispose());
  await output.put(`${ROOT}${CLAIM}`, "leaf-claim");
  // Another root's claim aliased below this execution's commit root, and a nested control key.
  const alias = `${ROOT}${EXCH}_ops/count-read-v1/other`;
  await output.put(alias, "other-root-claim");
  await control.put(`${ROOT}${CTRL}_ops/stop.json`, "nested-stop");
  const snapshot = async () => JSON.stringify([(await output.list()).objects.map((o) => [o.key, o.etag]), (await control.list()).objects.map((o) => [o.key, o.etag])]);
  const before = await snapshot();
  for (const [role, op, args] of [
    ["coordinator", "create", { key: `${EXCH}_ops/count-read-v1/other`, body: "forged" }],
    ["executor", "create", { key: `${EXCH}_ops/count-read-v1/other`, body: "forged" }],
    ["coordinator", "get", { key: `${EXCH}_ops/count-read-v1/other` }],
    ["executor", "head", { key: `${EXCH}_ops/count-read-v1/other` }],
    ["coordinator", "get", { key: `${CTRL}_ops/stop.json` }],
    ["coordinator", "list", { prefix: `${EXCH}_ops/count-read-v1/` }],
  ]) assert.equal((await call(role, op, args)).status, "rejected", `${role}.${op}`);
  assert.equal(await snapshot(), before);
  await output.put(`${ROOT}${EXCH}part-0`, "legit");
  const listed = await call("coordinator", "list", { prefix: EXCH });
  assert.deepEqual(listed.objects.map((o) => o.key), [`${EXCH}part-0`]);
  assert.ok(!JSON.stringify(listed).includes("count-read-v1"));
  assert.deepEqual((await call("executor", "list", { prefix: CTRL })).objects, []);
  await output.delete(`${ROOT}${EXCH}part-0`);
  await control.delete(`${ROOT}${CTRL}_ops/stop.json`);
  await output.delete(alias);
  const claimEtag = (await output.head(`${ROOT}${CLAIM}`)).etag;

  const rejects = [
    ["coordinator", "get", { key: `${EXCH}../x` }], ["executor", "create", { key: LEDGER, body: "x" }],
    ["executor", "create", { key: `${CTRL}x`, body: "x" }], ["coordinator", "create", { key: "_ops/stop.json", body: "x" }],
    ["coordinator", "create", { key: CLAIM, body: "x" }], ["coordinator", "remove", { key: CLAIM }],
    ["coordinator", "cas", { key: CLAIM, body: "x", etag: claimEtag }],
    ["executor", "get", { key: `${EXCH}a`, bucket: "OTHER" }], ["coordinator", "list", { prefix: "" }],
    ["coordinator", "get", { key: `other/${EXEC}` }],
    ["executor", "get", { key: SLOT }], ["coordinator", "remove", { key: SLOT }],
  ];
  for (const [role, op, args] of rejects) assert.equal((await call(role, op, args)).status, "rejected", `${role}.${op}`);
  assert.deepEqual((await control.list()).objects, []);
  assert.deepEqual((await output.list()).objects.map((o) => o.key), [`${ROOT}${CLAIM}`]);

  await call("coordinator", "create", { key: SLOT, body: TOKEN });
  await call("coordinator", "create", { key: RUNNING, body: "r" });
  await control.put(`${ROOT}_ops/stop.json`, "{}");
  for (const [role, op, args] of [
    ["coordinator", "create", { key: LEDGER, body: "x" }], ["coordinator", "create", { key: `${CTRL}a`, body: "x" }],
    ["executor", "create", { key: `${EXCH}part-0`, body: "x" }], ["coordinator", "create", { key: `${EXCH}seal`, body: "x" }],
    ["coordinator", "cas", { key: SLOT, body: "released:t-1", etag: "0".repeat(32) }],
  ]) assert.equal((await call(role, op, args)).status, "stopped", `${role}.${op}`);
  assert.equal((await output.list()).objects.length, 1);
  assert.equal((await call("executor", "head", { key: "_ops/stop.json" })).status, "ok");
  assert.equal((await call("coordinator", "remove", { key: RUNNING })).status, "removed");
  assert.equal(await control.head(`${ROOT}${RUNNING}`), null);
  const survivor = await call("coordinator", "get", { key: CLAIM });
  assert.deepEqual([survivor.status, survivor.etag, String.fromCharCode(...survivor.body)], ["ok", claimEtag, "leaf-claim"]);
  assert.equal(await (await output.get(`${ROOT}${CLAIM}`)).text(), "leaf-claim");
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
