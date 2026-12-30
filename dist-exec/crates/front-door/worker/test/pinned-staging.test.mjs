import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import test from "node:test";
import { dispatchPinnedRead } from "../src/pinned-dispatch.js";
import { stagePinnedParquet } from "../src/pinned-staging.js";

const hash = data => createHash("sha256").update(data).digest("hex");
const stats = (lo, hi) => JSON.stringify({ minValues: { v: lo }, maxValues: { v: hi } });

function fixture(sizes = [4, 7], edit = () => {}) {
  const gets = [], data = new Map();
  const controller = new AbortController();
  const objects = sizes.map((byte_size, i) => {
    const path = "part=" + i + "/file.parquet";
    const bytes = Buffer.alloc(byte_size, i + 1);
    data.set("a/" + path, bytes);
    return { path, byte_size, sha256: hash(bytes) };
  });
  const commits = [objects.map(o => ({ add: { path: o.path, size: o.byte_size,
    tags: { "arco.content.sha256": o.sha256 }, stats: stats(42, 42) } }))];
  edit(commits);
  const logs = commits.map((actions, i) => {
    const path = "_delta_log/" + String(i).padStart(20, "0") + ".json";
    const bytes = Buffer.from(actions.map(x => JSON.stringify(x)).join("\n"));
    objects.push({ path, byte_size: bytes.length, sha256: hash(bytes) });
    return { tenant: "a", path, body: bytes.toString("base64") };
  });
  const bucket = { async get(key) {
    gets.push(key);
    const bytes = data.get(key);
    return { key, size: bytes.length, customMetadata: { tenant: "a" },
      checksums: { sha256: Buffer.from(hash(bytes), "hex") }, arrayBuffer: async () => bytes };
  } };
  const options = { grant: { ok: true, tenant: "a", prefix: "a/" }, objects, logs, column: "v",
    value: 42, bucket, authorize: () => true, signal: controller.signal };
  return { gets, options, controller };
}

test("integer equality uses inclusive bounds across two commits, without editing the manifest", async () => {
  const { options, gets } = fixture([3, 7, 11, 15], commits => {
    commits[0][0].add.stats = stats(-1, 41);
    commits[0][1].add.stats = stats(42, 50);
    commits[0][2].add.stats = stats(43, 99);
    commits[0][3].add.stats = stats(-99, 42);
    commits.push(commits[0].splice(2));
  });
  const before = structuredClone(options.objects);
  const result = await stagePinnedParquet(options);
  assert.deepEqual(result.map(o => o.path), [before[1].path, before[3].path]);
  assert.deepEqual(result.map(o => o.tenant), ["a", "a"]);
  assert.deepEqual(result.map(o => Buffer.from(o.body, "base64").length), [7, 15]);
  assert.deepEqual(gets, result.map(o => "a/" + o.path));
  assert.deepEqual(options.objects, before);
});

test("missing, malformed, reversed, non-integer and unsafe bounds do not cause speculative reads", async () => {
  for (const s of [undefined, "{", "null", stats(null, 42), stats("4", 42),
    stats(-1.1, 42), stats(43, 41), stats(0, 2 ** 53), stats(-(2 ** 53), 99)]) {
    const { options, gets } = fixture([7], c => { c[0][0].add.stats = s; });
    assert.deepEqual(await stagePinnedParquet(options), []);
    assert.deepEqual(gets, []);
  }
  const { options, gets } = fixture();
  assert.deepEqual(await stagePinnedParquet({ ...options, value: 2 ** 53 }), []);
  assert.deepEqual(await stagePinnedParquet({ ...options, column: "nested.v" }), []);
  assert.deepEqual(gets, []);
});

test("unsupported actions anywhere in the history disable staging, even after filling the budget", async () => {
  for (const change of [
    c => c.push([{ remove: { path: "part=0/file.parquet" } }]),
    c => c.push([c[0][0]]),
    c => { c[0][0].add.path = "../fold/file.parquet"; },
    c => c.push([{ protocol: { minReaderVersion: 3 } }]),
    c => c.push([{ metaData: { opaque: "a".repeat(8192) } }]),
    c => c.push([{ commitInfo: {} }], [{ commitInfo: {} }]),
  ]) {
    const { options, gets } = fixture([2, 5], change);
    assert.deepEqual(await stagePinnedParquet(options), []);
    assert.deepEqual(gets, []);
  }
});

test("64 KiB per object, 128 KiB total, at most two reads and configurable smaller limits", async () => {
  const { options, gets } = fixture([65537, 65536, 65536, 8]);
  const files = await stagePinnedParquet(options);
  assert.deepEqual(files.map(o => o.path), [options.objects[1].path, options.objects[2].path]);
  assert.equal(gets.length, 2);
  assert.equal((await stagePinnedParquet({ ...options, maxFiles: 1 })).length, 1);
  assert.deepEqual((await stagePinnedParquet({ ...options, maxBytes: 8 })).map(o => o.path), [options.objects[3].path]);
  assert.equal((await stagePinnedParquet({ ...options, maxBytes: 65543 })).length, 1);
  assert.deepEqual(await stagePinnedParquet({ ...options, maxFiles: 0 }), []);
  assert.deepEqual(await stagePinnedParquet({ ...options, maxBytes: 0 }), []);
  for (const over of [{ maxFiles: 3 }, { maxFiles: -1 }, { maxBytes: 131073 }, { maxBytes: NaN }]) {
    await assert.rejects(stagePinnedParquet({ ...options, ...over }), RangeError);
  }
  assert.equal(gets.length, 5);
});

test("all candidates require affirmative full-access decisions before issuing any GET", async () => {
  const { options, gets } = fixture();
  for (const answer of [false, undefined, 200, { ok: true }]) {
    const authorize = async o => o.path === options.objects[0].path ? true : answer;
    await assert.rejects(stagePinnedParquet({ ...options, authorize }), /denied/);
  }
  for (const grant of [{ ...options.grant, ok: false }, { ...options.grant, prefix: "../" }]) {
    await assert.rejects(stagePinnedParquet({ ...options, grant }), /scope/);
  }
  assert.deepEqual(gets, []);
});

test("bad log owner, hash, size, path membership or duplicated pins fail closed", async () => {
  for (const change of [
    o => { o.logs[0].tenant = "b"; },
    o => { o.logs[0].body = "AAAA" + o.logs[0].body.slice(4); },
    o => { o.objects[0].sha256 = "0".repeat(64); },
    o => { o.objects[0].byte_size++; },
    o => o.objects.shift(),
    o => o.objects.push(o.objects[1]),
  ]) {
    const { options, gets } = fixture();
    change(options);
    await assert.rejects(stagePinnedParquet(options), /invalid|ambiguous/);
    assert.deepEqual(gets, []);
  }
});

test("wrong R2 owner, key, checksum, missing file, resized and corrupted objects never become hints", async () => {
  const { options } = fixture([7]);
  for (const patch of [null, { key: "b/file" }, { customMetadata: { tenant: "b" } }, { size: 1 },
    { checksums: {} }, { checksums: { sha256: Buffer.alloc(32) } },
    { arrayBuffer: () => Buffer.alloc(7) }, { arrayBuffer: () => Buffer.alloc(0) }]) {
    const bucket = { async get(key) { return patch && { ...await options.bucket.get(key), ...patch }; } };
    await assert.rejects(stagePinnedParquet({ ...options, bucket }), /invalid staged/);
  }
});

test("abort before authorization, during authorization or in flight does not release data", async () => {
  for (const phase of ["before", "grant", "read"]) {
    const { controller, gets, options } = fixture([3]);
    if (phase === "before") controller.abort();
    const authorize = () => { if (phase === "grant") controller.abort(); return true; };
    const bucket = { async get(key) { const file = await options.bucket.get(key); controller.abort(); return file; } };
    await assert.rejects(stagePinnedParquet({ ...options, bucket, authorize }), { name: "AbortError" });
    assert.equal(gets.length, phase === "read" ? 1 : 0);
  }
});

test("staged envelopes still require a fresh disclosure check", async () => {
  const { options } = fixture();
  let verified = false;
  await assert.rejects(dispatchPinnedRead({
    catalogName: "tenant-a", catalog: { getByName: () => ({}) }, signal: options.signal,
    begin: async () => options.grant,
    prepare: async (grant, signal) => ({
      hints: await stagePinnedParquet({ ...options, grant, signal }),
    }),
    executor: { async fetch(_, init) {
      const data = await new Response(init.body).json();
      return Response.json({ count: data.hints.length });
    } },
    verify: result => { verified = result.count === 2; return { ok: verified, value: result }; },
    finish: () => false,
  }), /disclosure denied/);
  assert(verified);
});

test("binary staging returns the exact verified bodies and still requires log integrity", async () => {
  const { options, gets } = fixture();
  options.binary = true;
  await assert.rejects(stagePinnedParquet(options), /log length/);
  const log = options.logs[0];
  log.body = new Uint8Array(Buffer.from(log.body, "base64"));
  const result = await stagePinnedParquet(options);
  assert.deepEqual(result.map(x => x.body), [new Uint8Array(4).fill(1), new Uint8Array(7).fill(2)]);
  log.body[0] ^= 1;
  await assert.rejects(stagePinnedParquet(options), /log digest/);
  assert.equal(gets.length, 2);
});
