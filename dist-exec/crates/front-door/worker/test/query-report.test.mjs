// The orders-revenue-v1 report on small synthetic tables. The workerd part needs
// AXON_QUERY_ENGINE_DIR, as in query-worker.test.mjs.
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { after, before, describe, test } from "node:test";
import { fileURLToPath } from "node:url";
import { brotliCompressSync, gzipSync, zstdCompressSync } from "node:zlib";
import { deltaTable, I32, I64, parquet, STRUCT, TEXT } from "../qualification/query-worker/fixture.mjs";
import { requireColumns } from "../src/parquet-footer.js";
import { MAX_ENVELOPE } from "../src/pinned-payload.js";
import { COLUMN_TYPES, planQuery, requireSendable, verifyQueryReply } from "../src/query-contract.js";
import { buildQueryWorker } from "../tools/build-query-worker.mjs";

const require = createRequire(new URL("../../../scan-leaf-worker/package.json", import.meta.url));
const { build } = require("esbuild");
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");
const ENGINE = process.env.AXON_QUERY_ENGINE_DIR;
if (!ENGINE && process.env.GITHUB_ACTIONS) throw new Error("AXON_QUERY_ENGINE_DIR must name the compact engine in CI");

const MAX = 2n ** 63n - 1n, MIN = -(2n ** 63n);
const COLUMNS = [["order_id", "string"], ["day", "date"], ["status", "string"], ["currency", "string"], ["amount_cents", "long"]]
  .map(([name, type]) => ({ name, type, nullable: false }));
const NULLABLE = COLUMNS.map(column => ({ ...column, nullable: true }));
const report = (start_date, end_date, status = "paid") => ({ name: "orders-revenue-v1", params: { start_date, end_date, status } });
const MAY = report("2031-05-01", "2031-06-01"), JUNE = report("2031-06-01", "2031-07-01");
const order = (id, day, amount, status = "paid", currency = "USD") => [id, day, status, currency, amount];
const GOOD = [[order("a", "2031-05-02", 70n)], [order("b", "2031-05-01", 30n)]];
const GOOD_ROWS = [["2031-05-01", "30", 1], ["2031-05-02", "70", 1]];

test("parameters are two real dates and a status, and nothing else", () => {
  for (const [start, end] of [["0001-01-01", "9999-12-31"], ["2028-02-29", "2028-02-29"], ["2031-06-01", "2031-05-01"]]) {
    planQuery(report(start, end));
  }
  planQuery(report("2031-05-01", "2031-06-01", ""));
  const { params } = MAY;
  const without = ({ status, ...rest }) => rest;
  const bad = [null, [], "x", {}, without(params), { ...params, company: "b" }, { ...params, status: null }, { ...params, status: 1 }, { ...params, status: ["paid"] }];
  for (const date of ["2031-02-29", "2031-13-01", "2031-00-01", "2031-05-00", "0000-01-01", "2031-5-1", "20310501", "2031-05-01T00:00:00Z", "2031-05-01\n",
    " 2031-05-01", "+002031-05-01", "10000-01-01", "", null, 20310501, ["2031-05-01"]]) {
    bad.push({ ...params, start_date: date }, { ...params, end_date: date });
  }
  for (const value of bad) {
    assert.throws(() => planQuery({ name: "orders-revenue-v1", params: value }), { code: "invalid_request" }, JSON.stringify(value));
  }
});

test("the host accepts only ascending days of the requested range, in canonical form", () => {
  const { columns } = planQuery(MAY);
  assert.deepEqual(columns, [{ name: "day", type: "date" }, { name: "total_cents", type: "int64" }, { name: "order_count", type: "count" }]);
  const verify = rows => verifyQueryReply({ ok: true, descriptor_sha256: "d", query: MAY, columns, rows }, { descriptor_sha256: "d", query: MAY });
  for (const rows of [[], GOOD_ROWS, [["2031-05-31", String(MIN), 2 ** 53 - 1]]]) assert.deepEqual(verify(rows).value, { columns, rows });
  const [first, second] = GOOD_ROWS;
  for (const rows of [[second, first], [first, first], [["2031-06-01", "1", 1]], [["2031-04-30", "1", 1]], [["2031-05-32", "1", 1]], [["2031-05-01", 30, 1]],
    [["2031-05-01", null, 1]], [["2031-05-01", String(MAX + 1n), 1]], [["2031-05-01", "1", 0]], [["2031-05-01", "1", "1"]],
    [["2031-05-01", "1", 1.5]], [["2031-05-01", "1", 2 ** 53]], [["2031-05-01", "1"]], null]) {
    assert.throws(() => verify(rows), { code: "engine_failed" }, JSON.stringify(rows));
  }
});

test("a count is a JSON integer only while that is exact", () => {
  assert.equal(COLUMN_TYPES.count.encode(2n ** 53n - 1n), 2 ** 53 - 1);
  assert.throws(() => COLUMN_TYPES.count.encode(2n ** 53n), { code: "overflow" });
  const { admit } = planQuery(MAY);
  admit({ maxRows: 2n ** 63n - 1n });
  assert.throws(() => admit({ maxRows: 2n ** 63n }), { code: "resource_limit" });
});

// Schema element fields: 1 type, 3 repetition, 4 name, 6 converted type, 10 logical type.
test("date and string columns need their exact physical type and annotation", () => {
  const types = { day: "date", status: "string" }, columns = COLUMNS.filter(({ name }) => name in types);
  const file = (at, ...fields) => parquet({ day: ["2031-05-01"], status: ["paid"] }, { types, required: ["day", "status"], edit: footer => {
    if (!fields.length) return;
    const replaced = new Set(fields.map(([id]) => id));
    footer[1][2][at] = [...footer[1][2][at].filter(([id]) => !replaced.has(id)), ...fields.filter(([, type]) => type)].sort(([a], [b]) => a - b);
  } });
  const logical = (...ids) => [10, STRUCT, ids.map(id => [id, STRUCT, []])];
  requireColumns(file(1), columns);
  for (const at of [1, 2]) for (const id of [6, 10]) requireColumns(file(at, [id]), columns);
  const bad = {
    "date as a plain int32": file(1, [6], [10]), "text as plain bytes": file(2, [6], [10]),
    "date as int64": file(1, [1, I32, 2]), "text as fixed bytes": file(2, [1, I32, 7]),
    "time": file(1, [6, I32, 7]), "enum": file(2, [6, I32, 4]), "JSON": file(2, [6, I32, 19]),
    "logical text on a date": file(1, logical(1)), "logical date on text": file(2, logical(6)),
    "logical enum": file(2, logical(4)), "two logical types": file(1, logical(1, 6)), "no logical member": file(1, logical()),
    "date relabelled as text": file(1, [6, I32, 0], logical(1)), "optional": file(1, [3, I32, 1]),
    "exchanged": parquet({ day: ["x"], status: ["2031-05-01"] }, { types: { day: "string", status: "date" }, required: ["day", "status"] }),
  };
  for (const [name, bytes] of Object.entries(bad)) assert.throws(() => requireColumns(bytes, columns), { code: "schema_mismatch" }, name);
  const chunkType = parquet({ day: ["2031-05-01"], status: ["paid"] }, { types, required: ["day", "status"],
    edit: footer => { footer[3][2][0][0][2][0][1][2][0][2] = 2; } });
  assert.throws(() => requireColumns(chunkType, columns), { code: "unsupported_file" });
});

const codec = (number, at = 0) => footer => { footer[3][2][0][0][2][at][1][2].find(([id]) => id === 4)[2] = number; };

test("a reply is measured in full, in bytes, before it is built", () => {
  const reply = (rows, status) => ({ ok: true, query: report("2031-05-01", "2031-06-01", status), rows, wasm_memory_bytes_at_end: 1 });
  for (const rows of [[], [["2031-05-01", "1", 1]], GOOD_ROWS]) for (const text of ["x", "\u00e9", '"']) {
    const unit = Buffer.byteLength(JSON.stringify(text)) - 2, room = MAX_ENVELOPE - Buffer.byteLength(JSON.stringify(reply(rows, "")));
    const fill = text.repeat(Math.floor(room / unit)) + "x".repeat(room % unit);
    assert.equal(Buffer.byteLength(JSON.stringify(reply(rows, fill))), MAX_ENVELOPE);
    requireSendable(reply(rows, fill));
    assert.throws(() => requireSendable(reply(rows, fill + "x")), { code: "resource_limit" });
  }
});

// Only the footer's codec number changes here: the pages stay uncompressed. The workerd
// test below reads and refuses really compressed pages.
test("compression the engine was built without is named in the refusal", () => {
  const file = (number, at) => parquet({ id: [1n], v: [2n] }, { edit: codec(number, at) });
  const columns = ["id", "v"].map(name => ({ name, type: "long", nullable: true }));
  for (const good of [0, 1, 2, 7]) requireColumns(file(good), columns);
  for (const bad of [-1, 3, 4, 5, 6, 8]) for (const at of [0, 1]) {
    assert.throws(() => requireColumns(file(bad, at), columns), { code: "unsupported_compression" }, `codec ${bad}`);
  }
});

describe("the report in local workerd", { skip: !ENGINE && "set AXON_QUERY_ENGINE_DIR", timeout: 240000 }, () => {
  let mf, bucket;
  const send = async (company, body) => (await mf.dispatchFetch("http://host/", {
    method: "POST", headers: { "x-company": company }, body: JSON.stringify(body) })).json();
  async function publish(company, files, edit, columns = COLUMNS) {
    const table = deltaTable(files, edit, columns);
    for (const [path, bytes] of table.objects) await bucket.put(company + "/" + path, bytes);
    await send(company, { publish: table.descriptor });
  }
  async function answers(company, query, rows, name) {
    const result = await send(company, { query });
    assert.deepEqual(result.value, { columns: planQuery(query).columns, rows }, name ?? result.error);
  }
  async function refused(company, code, query = MAY, name = code) {
    const result = await send(company, { query });
    assert.equal(result.error, code, name);
    assert.equal(result.value, undefined);
    assert.equal(result.finished, false);
    return result;
  }

  before(async () => {
    const { script, wasm } = await buildQueryWorker(ENGINE);
    const host = await build({ entryPoints: [fileURLToPath(new URL("../qualification/query-worker/host.js", import.meta.url))],
      bundle: true, format: "esm", write: false, external: ["cloudflare:workers"] });
    const common = { compatibilityDate: "2026-11-01" };
    mf = new Miniflare(convertV4MiniflareOptions({
      host: "127.0.0.1", cf: false, telemetry: { enabled: false },
      workers: [{ ...common, name: "host", modules: true, script: host.outputFiles[0].text, r2Buckets: ["DATA"],
        durableObjects: { CATALOG: { className: "Catalog", useSQLite: true } }, serviceBindings: { QUERY: "query" } },
      { ...common, name: "query", modulesRoot: "/", modules: [
        { type: "ESModule", path: "/worker.js", contents: script },
        { type: "CompiledWasm", path: "/engine.wasm", contents: wasm }] }],
    }));
    bucket = await mf.getR2Bucket("DATA", "host");
  });
  after(() => mf?.dispose());

  test("adds up each selected day over all files, earliest first", async () => {
    await publish("shop", [
      [order("a", "2031-05-31", 250n), order("b", "2031-05-01", 900n), order("c", "2031-05-01", 900n), order("d", "2031-04-30", 7n),
        order("e", "2031-05-03", 5n, "pending"), order("f", "2031-05-03", 6n, "Paid")],
      [order("g", "2031-06-01", 8n), order("h", "2031-05-01", -300n), order("i", "2031-05-10", 60n), order("j", "2031-05-10", -60n),
        order("k", "2031-05-11", -4n)]]);
    await answers("shop", MAY, [["2031-05-01", "1500", 3], ["2031-05-10", "0", 2], ["2031-05-11", "-4", 1], ["2031-05-31", "250", 1]]);
    await answers("shop", JUNE, [["2031-06-01", "8", 1]]);
    await answers("shop", report("2031-05-01", "2031-06-01", "pending"), [["2031-05-03", "5", 1]]);
    await answers("shop", report("2031-05-01", "2031-06-01", "Paid"), [["2031-05-03", "6", 1]]);
  });

  test("no selected order gives no rows", async () => {
    await publish("shop", GOOD);
    for (const query of [report("2031-05-01", "2031-05-01"), report("2031-06-01", "2031-05-01"), report("2032-01-01", "2033-01-01"),
      report("2031-05-01", "2031-06-01", "PAID"), report("2031-05-01", "2031-06-01", "' OR 1=1 --")]) await answers("shop", query, []);
    for (const files of [[], [[]], [[], []]]) {
      await publish("none", files);
      await answers("none", MAY, []);
    }
  });

  test("totals are exact up to both limits, whatever the order of rows", async () => {
    const amounts = [MAX, 1n, -1n];
    for (const turn of [0, 1, 2]) {
      const [x, y, z] = [...amounts.slice(turn), ...amounts.slice(0, turn)];
      await publish("large", [[order("a", "2031-05-01", x), order("b", "2031-05-01", y), order("c", "2031-05-02", 2n ** 53n + 1n)],
        [order("d", "2031-05-01", z), order("e", "2031-05-03", MIN)]]);
      await answers("large", MAY, [["2031-05-01", String(MAX), 3], ["2031-05-02", "9007199254740993", 1], ["2031-05-03", String(MIN), 1]]);
    }
  });

  test("text is compared byte for byte, including a leading byte order mark", async () => {
    const BOM = "\ufeff", ask = status => report("2031-05-01", "2031-06-01", status);
    const plain = order("a", "2031-05-01", 1n), marked = order("b", "2031-05-01", 2n, BOM + "paid");
    const one = [["2031-05-01", "1", 1]], two = [["2031-05-01", "2", 1]];
    for (const [rows, forPlain, forMarked] of [[[plain], one, []], [[marked], [], two], [[plain, marked], one, two]]) {
      await publish("text", [rows]);
      await answers("text", ask("paid"), forPlain);
      await answers("text", ask(BOM + "paid"), forMarked);
      await answers("text", ask(BOM + BOM + "paid"), []);
    }
    // It is not a paid order, so its total is checked only when it is selected.
    await publish("text", [[plain, order("b", "2031-05-02", MAX, BOM + "paid"), order("c", "2031-05-02", 1n, BOM + "paid")]]);
    await answers("text", ask("paid"), one);
    await refused("text", "overflow", ask(BOM + "paid"));
    // Nor is half of a surrogate pair the same as the replacement character.
    await publish("text", [[order("a", "2031-05-01", 1n, "\ufffd")]]);
    await answers("text", ask("\ud800"), []);
    await answers("text", ask("\ufffd"), one);
    // IDs that differ only by the mark are two IDs. A marked currency is another currency.
    await publish("text", [[plain, order(BOM + "a", "2031-05-01", 4n)]]);
    await answers("text", ask("paid"), [["2031-05-01", "5", 2]]);
    await publish("text", [[plain, order("b", "2031-06-01", 4n, "paid", BOM + "USD")]]);
    await refused("text", "invalid_source");
  });

  test("the earliest and latest days are kept exact", async () => {
    await publish("ends", [[order("a", "0001-01-01", 1n), order("b", "9999-12-30", 2n), order("c", "1969-12-31", 3n)]]);
    await answers("ends", report("0001-01-01", "9999-12-31"), [["0001-01-01", "1", 1], ["1969-12-31", "3", 1], ["9999-12-30", "2", 1]]);
  });

  // The bad row is in June and pending: no request below selects it.
  const bad = (...changes) => {
    const row = order("z", "2031-06-09", 5n, "pending");
    for (const [i, value] of changes) row[i] = value;
    return row;
  };

  test("one bad source row anywhere refuses the report", async () => {
    await publish("source", [[...GOOD[0], bad()], GOOD[1]], undefined, NULLABLE);
    await answers("source", MAY, GOOD_ROWS);
    const rows = { "null ID": bad([0, null]), "null day": bad([1, null]), "null status": bad([2, null]), "null currency": bad([3, null]), "null amount": bad([4, null]),
      "other currency": bad([3, "EUR"]), "currency in lower case": bad([3, "usd"]), "repeated ID in a file": bad([0, "a"]), "repeated ID across files": bad([0, "b"]),
      "year 0": bad([1, -719163]), "year 10000": bad([1, 2932897]) };
    for (const [name, row] of Object.entries(rows)) {
      await publish("source", [[...GOOD[0], row], GOOD[1]], undefined, NULLABLE);
      await refused("source", "invalid_source", MAY, name);
    }
    // A failed request leaves the next one intact.
    await publish("source", GOOD);
    await answers("source", MAY, GOOD_ROWS);
  });

  test("a file that allows nulls where the table does not is refused", async () => {
    await publish("source", GOOD, ({ commits, data }) => {
      const bytes = deltaTable([[bad([4, null])]], undefined, NULLABLE).objects.get("part-0.parquet");
      data.set("part-1.parquet", bytes);
      commits[1][0].add.size = bytes.length;
    });
    await refused("source", "schema_mismatch");
  });

  test("a total that does not fit refuses the report, never wraps", async () => {
    const pair = (amount, more, status) => [[order("a", "2031-05-01", amount, status), order("c", "2031-05-02", 1n)], [order("b", "2031-05-01", more, status)]];
    const pending = report("2031-05-01", "2031-06-01", "pending");
    for (const [amount, more] of [[MAX, 1n], [MIN, -1n], [MAX, MAX], [MIN, MIN]]) {
      await publish("over", pair(amount, more, "paid"));
      // A paid day is checked whatever the request selects.
      for (const query of [MAY, JUNE, pending]) await refused("over", "overflow", query);
    }
    await publish("over", pair(MAX, 1n, "pending"));
    await refused("over", "overflow", pending);
    await answers("over", MAY, [["2031-05-02", "1", 1]]);
    await answers("over", report("2031-06-01", "2031-07-01", "pending"), []);
  });

  test("a bad source row is reported before a total that does not fit", async () => {
    await publish("both", [[order("a", "2031-05-01", MAX), order("a", "2031-05-01", 1n)]]);
    await refused("both", "invalid_source");
  });

  test("wrong statistics in the log and the files change nothing", async () => {
    const values = { order_id: "a", day: "1999-01-01", status: "x", currency: "USD", amount_cents: 1 };
    const stats = JSON.stringify({ numRecords: 1, minValues: values, maxValues: values, nullCount: { order_id: 0, day: 1, status: 0, currency: 0, amount_cents: 1 } });
    const lie = footer => footer[3][2][0][0][2].forEach(([, [, , fields]], i) => {
      const size = [1, 4, 1, 3, 8][i], low = Buffer.alloc(size, 1);
      fields.push([12, STRUCT, [[3, I64, 1], [4, I64, 1], [5, TEXT, low], [6, TEXT, low]]]);
    });
    const edit = files => ({ commits, data }) => files.forEach((rows, i) => {
      const columns = Object.fromEntries(COLUMNS.map(({ name }, at) => [name, rows.map(row => row[at])]));
      const bytes = parquet(columns, { types: Object.fromEntries(COLUMNS.map(c => [c.name, c.type])), required: COLUMNS.map(c => c.name), edit: lie });
      data.set(`part-${i}.parquet`, bytes);
      Object.assign(commits[i].at(-1).add, { size: bytes.length, stats });
    });
    await publish("lie", GOOD, edit(GOOD));
    await answers("lie", MAY, GOOD_ROWS);
    const twice = [GOOD[0], [...GOOD[1], order("a", "2031-06-01", 1n)]];
    await publish("lie", twice, edit(twice));
    await refused("lie", "invalid_source");
  });

  test("bad parameters are refused before any read", async () => {
    await publish("shop", GOOD);
    for (const query of [report("2031-02-30", "2031-06-01"), { ...MAY, params: { ...MAY.params, company: "b" } }, { ...MAY, sql: "SELECT 1" }]) {
      assert.deepEqual((await refused("shop", "invalid_request", query)).reads, []);
    }
  });

  test("each query refuses the other's table, and unreadable compression is named", async () => {
    await publish("shop", GOOD);
    await refused("shop", "schema_mismatch", { name: "count-sum-v1", params: {} });
    const longs = ["id", "v"].map(name => ({ name, type: "long", nullable: true }));
    await publish("longs", [[[1n, 42n]]], undefined, longs);
    await refused("longs", "schema_mismatch");
    await publish("longs", [[[1n, 42n]]], ({ commits, data }) => {
      const bytes = parquet({ id: [1n], v: [42n] }, { edit: codec(6) });
      data.set("part-0.parquet", bytes);
      commits[0][2].add.size = bytes.length;
    }, longs);
    await refused("longs", "unsupported_compression", { name: "count-sum-v1", params: {} });
  });

  test("pages compressed with gzip are read, with Brotli and Zstandard refused", async () => {
    const compressed = codec => ({ commits, data }) => {
      const bytes = parquet({ order_id: ["a", "b"], day: ["2031-05-02", "2031-05-01"], status: ["paid", "paid"], currency: ["USD", "USD"], amount_cents: [70n, 30n] },
        { types: Object.fromEntries(COLUMNS.map(c => [c.name, c.type])), required: COLUMNS.map(c => c.name), codec });
      data.set("part-0.parquet", bytes);
      commits[0][2].add.size = bytes.length;
    };
    await publish("codec", [[]], compressed([2, gzipSync]));
    await answers("codec", MAY, GOOD_ROWS);
    for (const codec of [[4, brotliCompressSync], [6, zstdCompressSync]]) {
      await publish("codec", [[]], compressed(codec));
      await refused("codec", "unsupported_compression");
    }
  });

  const day = i => new Date(i * 86400000).toISOString().slice(0, 10);

  test("a reply of exactly the envelope limit is sent, and one byte more is a typed refusal", async () => {
    const query = report("1970-01-01", "9999-12-31"), { columns } = planQuery(query);
    // One order a day. The first two amounts pad the reply to the byte.
    const pad = size => ["1".repeat(1 + Math.min(size, 16)), "1".repeat(1 + Math.max(0, size - 16))];
    const rows = (count, size) => Array.from({ length: count }, (_, i) => [day(i), pad(size)[i] ?? "1", 1]);
    const reply = (...args) => Buffer.byteLength(JSON.stringify({ ok: true, descriptor_sha256: "0".repeat(64), query, columns, rows: rows(...args),
      wasm_memory_bytes_at_end: 10000000 }));
    const each = reply(2, 0) - reply(1, 0), count = Math.floor((MAX_ENVELOPE - reply(0, 0)) / each);
    const size = MAX_ENVELOPE - reply(count, 0);
    assert.equal(reply(count, size), MAX_ENVELOPE);
    for (const [extra, fits] of [[0, true], [1, false]]) {
      const wanted = rows(count, size + extra);
      await publish("days", [wanted.map(([date, amount], i) => order("o" + i, date, BigInt(amount)))]);
      if (fits) await answers("days", query, wanted);
      else await refused("days", "resource_limit", query);
    }
    await publish("days", [Array.from({ length: 13000 }, (_, i) => order("o" + i, day(i), 1n))]);
    await refused("days", "resource_limit", query);
  });

  // Groups that the request does not select count too. With 1,000-byte statuses the pinned engine
  // returns 4,194,248 bytes for the first table, just under 4 MiB. One more status passes it.
  test("too many groups of day and status are a typed refusal", async () => {
    const groups = count => [[order("a", "2031-05-01", 1n), ...Array.from({ length: count }, (_, i) =>
      order("o" + i, "2031-05-01", 1n, String(i).padStart(1000, "s")))]];
    await publish("groups", groups(3983));
    await answers("groups", MAY, [["2031-05-01", "1", 1]]);
    await publish("groups", groups(3984));
    await refused("groups", "resource_limit");
    await publish("groups", GOOD);
    await answers("groups", MAY, GOOD_ROWS);
  });

  test("a cancelled report releases nothing, and the next one is right", async () => {
    await publish("shop", GOOD);
    await publish("other", [[order("a", "2031-05-07", 9n)]]);
    for (const fault of ["cancel", "block"]) {
      const cancelled = send("shop", { query: MAY, fault });
      await answers("other", MAY, [["2031-05-07", "9", 1]]);
      const result = await cancelled;
      assert.equal(result.name, "AbortError", fault);
      assert.equal(result.value, undefined);
      assert.equal(result.finished, false);
      await answers("shop", MAY, GOOD_ROWS);
    }
  });
});
