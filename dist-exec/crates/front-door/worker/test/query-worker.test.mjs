// The real engine in local workerd, behind a synthetic host. Needs
// AXON_QUERY_ENGINE_DIR=<output of poc/roeap-browser/size/cloudflare.mjs>;
// skipped locally without it, and refused (not skipped) under GitHub Actions.
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { after, before, describe, test } from "node:test";
import { fileURLToPath } from "node:url";
import { deltaTable, parquet } from "../qualification/query-worker/fixture.mjs";
import { authorizedReader, planQuery, queryExecutor, verifyQueryReply } from "../src/query-contract.js";
import { buildQueryWorker, MAX_WORKER_BYTES } from "../tools/build-query-worker.mjs";

const require = createRequire(new URL("../../../scan-leaf-worker/package.json", import.meta.url));
const { build } = require("esbuild");
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");
const ENGINE = process.env.AXON_QUERY_ENGINE_DIR;
if (!ENGINE && process.env.GITHUB_ACTIONS) throw new Error("AXON_QUERY_ENGINE_DIR must name the compact engine in CI");

const A = [[[1n, 42n], [2n, 7n], [3n, 42n]], [[10n, 42n], [20n, 41n]], [[-4n, 42n]]];
const B = [[[1000n, 42n]], [[2000n, 42n], [5n, 1n]]];
// Computed from the source rows with BigInt, independently of the engine.
function expected(files) {
  const ids = files.flat().filter(([, v]) => v === 42n).map(([id]) => id);
  return { columns: [{ name: "n", type: "int64" }, { name: "ids", type: "int64" }],
    rows: [[String(ids.length), String(ids.reduce((sum, id) => sum + id, 0n))]] };
}

test("a settled query's reader never reaches the host again", async () => {
  const controller = new AbortController();
  const paths = [];
  const { fetch } = queryExecutor({ execute: async (_, read) => read }, async path => {
    paths.push(path);
    if (path === "during") controller.abort();
    return path;
  });
  const read = await fetch("", { signal: controller.signal });
  assert.equal(await read("before"), "before");
  await assert.rejects(read("during"), { name: "AbortError" });
  await assert.rejects(read("after"), { name: "AbortError" });
  assert.deepEqual(paths, ["before", "during"]);
});

test("a blocked host read is released when its query settles", async () => {
  const controller = new AbortController();
  const { fetch } = queryExecutor({ execute: async (_, read) => read }, () => new Promise(() => {}));
  const read = await fetch("", { signal: controller.signal });
  setTimeout(() => controller.abort(), 20);
  const late = new Promise(resolve => setTimeout(resolve, 1000, "still blocked"));
  await assert.rejects(Promise.race([read("blocked"), late]), { name: "AbortError" });
});

test("the authorized reader stays inside its grant and never buffers a wrong-sized object", async () => {
  const keys = [];
  let allowed = true, cancelled = 0;
  const object = size => ({ size, body: { cancel: async () => { cancelled++; } },
    arrayBuffer: async () => { assert.equal(size, 3, "buffered a wrong-sized object"); return new ArrayBuffer(size); } });
  const read = authorizedReader({ prefix: "a/", authorize: async () => allowed,
    objects: [{ path: "x", byte_size: 3 }, { path: "large", byte_size: 3 }, { path: "gone", byte_size: 3 }],
    bucket: { async get(key) { keys.push(key); return key === "a/gone" ? null : object(key === "a/x" ? 3 : 2 ** 40); } } });
  const { signal } = new AbortController();
  for (const path of ["../b/x", "b/x", "y", "constructor"]) assert.equal(await read(path, signal), null);
  assert.deepEqual(keys, []);
  assert.equal((await read("x", signal)).byteLength, 3);
  await assert.rejects(read("large", signal), /does not match its pin/);
  await assert.rejects(read("gone", signal), /does not match its pin/);
  assert.equal(cancelled, 1);
  allowed = false;
  assert.equal(await read("x", signal), null);
  assert.equal(keys.length, 3);
});

test("the host accepts only canonical int64 text for the query it asked for", () => {
  const query = { name: "count-sum-v1", params: {} };
  const reply = ids => ({ ok: true, descriptor_sha256: "d", query, rows: [["1", ids]],
    columns: [{ name: "n", type: "int64" }, { name: "ids", type: "int64" }] });
  const verify = ids => verifyQueryReply(reply(ids), { descriptor_sha256: "d", query });
  for (const good of ["0", "-1", "9223372036854775807", "-9223372036854775808"]) {
    assert.equal(verify(good).value.rows[0][1], good);
  }
  for (const bad of ["1.5", "NaN", "", " 1", "01", "-0", "+1", "1e3", "0x1", "9223372036854775808", "-9223372036854775809", 1, null]) {
    assert.throws(() => verify(bad), { code: "engine_failed" }, String(bad));
  }
  assert.throws(() => planQuery({ name: ["count-sum-v1"], params: {} }), { code: "invalid_request" });
});

test("the sum is admitted only while its decimal total cannot wrap", () => {
  const { admit } = planQuery({ name: "count-sum-v1", params: {} });
  admit({ maxRows: 2n ** 63n - 1n });
  assert.throws(() => admit({ maxRows: 2n ** 63n }), { code: "resource_limit" });
});

describe("query Worker in local workerd", { skip: !ENGINE && "set AXON_QUERY_ENGINE_DIR", timeout: 120000 }, () => {
  let mf, bucket, bundle;
  const send = async (company, body = {}) => {
    const response = await mf.dispatchFetch("http://host/", {
      method: "POST", headers: { "x-company": company }, body: JSON.stringify(body) });
    return response.json();
  };
  // `edit` changes the table before it is pinned, `repin` the finished manifest.
  async function publish(company, files, edit, repin = () => {}) {
    const table = deltaTable(files, edit);
    repin(table.descriptor);
    for (const [path, bytes] of table.objects) await bucket.put(company + "/" + path, bytes);
    await send(company, { publish: table.descriptor });
  }
  async function refused(company, code, body) {
    const result = await send(company, body);
    assert.equal(result.error, code);
    assert.equal(result.value, undefined);
    assert.equal(result.finished, false);
    return result;
  }

  async function refusedTable(code, files, edit, repin) {
    await publish("bad", files, edit, repin);
    return refused("bad", code);
  }

  before(async () => {
    bundle = await buildQueryWorker(ENGINE);
    const host = await build({
      entryPoints: [fileURLToPath(new URL("../qualification/query-worker/host.js", import.meta.url))],
      bundle: true, format: "esm", write: false, external: ["cloudflare:workers"],
    });
    const common = { compatibilityDate: "2026-11-01" };
    mf = new Miniflare(convertV4MiniflareOptions({
      host: "127.0.0.1", cf: false, telemetry: { enabled: false },
      workers: [{ ...common, name: "host", modules: true, script: host.outputFiles[0].text, r2Buckets: ["DATA"],
        durableObjects: { CATALOG: { className: "Catalog", useSQLite: true } }, serviceBindings: { QUERY: "query" } },
      { ...common, name: "query", modulesRoot: "/", modules: [
        { type: "ESModule", path: "/worker.js", contents: bundle.script },
        { type: "CompiledWasm", path: "/engine.wasm", contents: bundle.wasm }] }],
    }));
    bucket = await mf.getR2Bucket("DATA", "host");
    await publish("a", A);
    await publish("b", B);
  });
  after(() => mf?.dispose());

  test("returns the exact answer over several files, reading only the manifest", async t => {
    const result = await send("a");
    assert.deepEqual(result.value, expected(A));
    assert.deepEqual(result.reads.toSorted(), [...deltaTable(A).objects.keys()].sort());
    t.diagnostic(`WASM memory at the end of the query (not peak isolate memory): ${result.wasmBytesAtEnd} bytes`);
  });

  test("the bundle carries the license texts this repository has", () => {
    assert.deepEqual(Object.keys(bundle.notices), ["LICENSE.axon", "LICENSE.delta_kernel", "NOTICE.delta_kernel", "LICENSE.flechette"]);
    for (const text of Object.values(bundle.notices)) assert(text.length > 100);
  });

  test("the complete bundle fits Cloudflare's uncompressed Worker limit", t => {
    t.diagnostic(`bundle ${bundle.bytes} bytes (limit ${MAX_WORKER_BYTES})`);
    assert(bundle.bytes <= MAX_WORKER_BYTES);
  });

  test("keeps values above 2^53 exact, through both int64 limits", async () => {
    const MAX = 2n ** 63n - 1n;
    for (const ids of [[2n ** 53n, 1n], [MAX, 0n], [-MAX - 1n, 0n], [MAX, 1n, -1n]]) {
      const files = ids.map(id => [[id, 42n]]);
      await publish("large", files);
      assert.deepEqual((await send("large")).value, expected(files));
    }
  });

  test("an overflowing sum is an error", async () => {
    for (const sign of [1n, -1n]) {
      await publish("overflow", [[[sign * (2n ** 63n - 1n), 42n]], [[sign * 2n, 42n]]]);
      await refused("overflow", "overflow");
    }
  });

  test("no match, an empty file and an empty snapshot are all zero", async () => {
    for (const files of [[[[1n, 1n]]], [[]], []]) {
      await publish("empty", files);
      assert.deepEqual((await send("empty")).value, expected(files));
    }
  });

  test("a null ID in a matching row is an error, other nulls do not match", async () => {
    await refusedTable("null_value", [[[null, 42n], [3n, 42n]]]);
    const files = [[[null, 7n], [3n, null], [4n, 42n]]];
    await publish("nulls", files);
    assert.deepEqual((await send("nulls")).value, expected(files));
  });

  test("a changed pin is refused before any read, or by the host if self-consistent", async () => {
    assert.deepEqual((await refused("a", "snapshot_mismatch", { fault: "pin" })).reads, []);
    const other = await send("a", { fault: "pin-consistent" });
    assert.equal(other.error, "snapshot_mismatch");
    assert.equal(other.value, undefined);
    assert.equal(other.finished, false);
  });

  test("changed file bytes of the same length are refused", async () => {
    await publish("changed", A);
    for (const path of ["part-1.parquet", "_delta_log/00000000000000000001.json"]) {
      const bytes = deltaTable(A).objects.get(path);
      bytes[30] ^= 1;
      await bucket.put("changed/" + path, bytes);
      await refused("changed", "object_changed");
      await publish("changed", A);
    }
  });

  // The engine skips part-1 because of these statistics. It must be verified anyway.
  const stats = JSON.stringify({ numRecords: 1, minValues: { id: 2, v: 7 }, maxValues: { id: 2, v: 7 }, nullCount: { id: 0, v: 0 } });
  const PRUNED = [[[1n, 42n]], [[2n, 7n]]];
  const prune = ({ commits }) => { commits[1][0].add.stats = stats; };
  const omit = path => descriptor => { descriptor.objects = descriptor.objects.filter(o => o.path !== path); };

  test("files the engine would skip are still required and verified", async () => {
    await publish("pruned", PRUNED, prune);
    const good = await send("pruned");
    assert.deepEqual(good.value, expected(PRUNED));
    assert(good.reads.includes("part-1.parquet"));
    await refused("pruned", "object_changed", { fault: "truncate" });
    const bytes = deltaTable(PRUNED).objects.get("part-1.parquet");
    bytes[30] ^= 1;
    await bucket.put("pruned/part-1.parquet", bytes);
    await refused("pruned", "object_changed");
    await bucket.delete("pruned/part-1.parquet");
    await refused("pruned", "read_failed");
    await refusedTable("manifest_mismatch", PRUNED, prune, omit("part-1.parquet"));
  });


  // test/query-snapshot.test.mjs covers the profile. These check that its refusals reach the host.
  test("snapshot refusals keep their type and release nothing", async () => {
    await refusedTable("unsupported_table", A, ({ commits }) => { commits[1].push({ remove: { path: "part-0.parquet" } }); });
    await refusedTable("resource_limit", A, undefined, d => { d.objects[0].byte_size = 17 * 2 ** 20; });
    const replaced = bytes => ({ commits, data }) => {
      data.set("part-0.parquet", bytes);
      commits[0][2].add.size = bytes.length;
    };
    // The engine alone would truncate 1.75.
    await refusedTable("schema_mismatch", A, replaced(parquet({ id: [1.75], v: [42n] }, { doubles: ["id"] })));
    await refusedTable("unsupported_file", A, replaced(Buffer.from("PAR1 not a file PAR1")));
  });



  // With `nullable`, both the Delta schema and the file agree unless `options` says otherwise.
  const single = (columns, options, nullable = true) => ({ commits, data }) => {
    const bytes = parquet(columns, options), { metaData } = commits[0][1];
    data.set("part-0.parquet", bytes);
    commits[0][2].add.size = bytes.length;
    metaData.schemaString = metaData.schemaString.replaceAll('"nullable":true', `"nullable":${nullable}`);
  };

  test("a nullable column relabelled as required is refused, not summed with its null markers", async () => {
    const rows = [[[5n, 42n], [null, 7n]]], columns = { id: [5n, null], v: [42n, 7n] };
    await publish("flip", rows, single(columns));
    assert.deepEqual((await send("flip")).value, expected(rows));
    const relabel = footer => { footer[1][2][1].find(([id]) => id === 3)[2] = 0; };
    await refusedTable("schema_mismatch", rows, single(columns, { edit: relabel }));
  });

  test("required columns and files without any pages are read", async () => {
    const rows = [[[5n, 42n], [6n, 7n]]];
    await publish("plain", rows, single({ id: [5n, 6n], v: [42n, 7n] }, { required: ["id", "v"] }, false));
    assert.deepEqual((await send("plain")).value, expected(rows));
    const bare = footer => footer[3][2][0][0][2].forEach(([, [, , fields]]) => {
      for (const field of fields) if (field[0] === 7 || field[0] === 9) field[2] = 0;
    });
    await publish("plain", [[]], single({ id: [], v: [] }, { edit: bare }));
    assert.deepEqual((await send("plain")).value, expected([[]]));
  });

  test("a denied read is typed", () => refused("a", "read_denied", { fault: "deny" }));


  test("a stored object larger than its pin is refused", async () => {
    await publish("grown", A);
    await bucket.put("grown/part-1.parquet", Buffer.alloc(1024 * 1024));
    await refused("grown", "read_failed");
  });

  test("revoked access or a replaced snapshot releases nothing at all", async () => {
    for (const fault of ["revoke", "replace"]) {
      await publish("revoked", A);
      const result = await send("revoked", { fault });
      assert.equal(result.error, "catalog disclosure denied", fault);
      assert.deepEqual(Object.keys(result).sort(), ["error", "finished", "name", "reads", "wasmBytesAtEnd"]);
    }
  });

  test("cancellation stops later reads and suppresses release", async () => {
    const result = await send("a", { fault: "cancel" });
    assert.equal(result.name, "AbortError");
    assert.equal(result.value, undefined);
    assert.equal(result.finished, false);
    assert.equal(result.reads.filter(path => path.endsWith(".parquet")).length, 1);
  });

  test("a query cancelled during a blocked read leaves the next company's query intact", async () => {
    const blocked = send("a", { fault: "block" });
    assert.deepEqual((await send("b")).value, expected(B));
    assert.equal((await blocked).name, "AbortError");
    assert.deepEqual((await send("b")).value, expected(B));
  });

  test("unknown queries, parameters, SQL text and identity are refused", async () => {
    for (const query of [{ name: ["count-sum-v1"], params: {} }, { name: "toString", params: {} }, { name: "count-sum-v1", params: { v: 7 } },
      { name: "count-sum-v1", params: {}, sql: "SELECT 1" }, null]) {
      await refused("a", "invalid_request", { query });
    }
    // The Worker refuses an envelope that names a company.
    await refused("a", "invalid_request", { fault: "identity" });
  });

  test("the executor has no HTTP handler", async () => {
    const worker = await mf.getWorker("query");
    await assert.rejects(worker.fetch("http://query/pipeline", { method: "POST", body: "{}" }), /fetch/);
  });

  // Every engine instance refuses a second transport, so any reuse would fail here.
  test("overlapping and repeated requests use separate companies and fresh instances", async () => {
    const companies = ["a", "b", "a", "b"];
    // A company named in the caller's body has no effect at the host.
    const results = await Promise.all(companies.map(c => send(c, { company: "b", tenant: "b", prefix: "b/" })));
    results.push(await send("a"), await send("b"));
    [...companies, "a", "b"].forEach((company, i) => {
      assert.deepEqual(results[i].value, expected(company === "a" ? A : B));
    });
    assert.equal(results[4].wasmBytesAtEnd, results[0].wasmBytesAtEnd);
  });
});
