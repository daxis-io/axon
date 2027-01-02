// Snapshot admission on generated Delta tables. No engine is needed.
import assert from "node:assert/strict";
import { test } from "node:test";
import { deltaTable, I32, I64, I8, LIST, parquet, STRUCT, TEXT, thrift, varint } from "../qualification/query-worker/fixture.mjs";
import { requireInt64File } from "../src/parquet-footer.js";
import { admitManifest, loadSnapshot } from "../src/query-snapshot.js";

const SCHEMA = [{ name: "id", type: "long" }, { name: "v", type: "long" }];
const FILES = [[[1n, 42n], [2n, null]], [[10n, 42n]], [[-4n, 42n]]];
const COLUMNS = { id: [1n], v: [42n] };
const BOTH = [{ name: "id", nullable: true }, { name: "v", nullable: true }];

// `edit` changes the table before it is pinned, `repin` the finished manifest.
async function admit({ files = FILES, edit, repin = () => {}, read } = {}) {
  const table = deltaTable(files, edit);
  repin(table.descriptor);
  const reads = [];
  try {
    const result = await loadSnapshot(admitManifest(table.descriptor), async path => {
      reads.push(path);
      return read ? read(path, table.objects) : table.objects.get(path);
    }, SCHEMA);
    return { ...result, reads };
  } catch (error) {
    return { code: error.code ?? error, reads };
  }
}
async function refused(code, options, name) {
  const result = await admit(options);
  assert.equal(result.code, code, name);
  return result;
}
const footerRefused = (code, bytes, name) => assert.throws(() => requireInt64File(bytes, BOTH), { code }, name);
// Insert raw field bytes before the footer's stop byte.
const appended = (...raw) => parquet(COLUMNS, { encode: b => Buffer.concat([b.subarray(0, -1), ...raw.map(r => Buffer.from(r)), Buffer.from([0])]) });
const field = type => [type, ...varint(99 * 2)]; // field 99, which the reader does not know

test("a supported snapshot is read in full, with a row bound", async () => {
  const { files, maxRows, reads } = await admit();
  const { objects } = deltaTable(FILES);
  assert.deepEqual(reads.toSorted(), [...objects.keys()].sort());
  assert.deepEqual([...files.keys()].sort(), reads.toSorted());
  const bytes = [...objects].filter(([path]) => path.endsWith(".parquet")).reduce((sum, [, b]) => sum + b.length, 0);
  assert.equal(maxRows, BigInt(bytes) * (2n ** 31n - 1n));
  assert.equal((await admit({ files: [] })).maxRows, 0n);
  assert.equal((await admit({ files: [[]] })).code, undefined);
});

test("the manifest must match the active files and the whole log exactly", async () => {
  const omit = path => d => { d.objects = d.objects.filter(o => o.path !== path); };
  for (const options of [{ repin: omit("part-1.parquet") }, { edit: ({ data }) => data.set("extra.parquet", Buffer.from("x")) },
    { edit: ({ data }) => data.set("_delta_log/_last_checkpoint", Buffer.from("{}")) },
    { edit: ({ commits }) => { commits[1][0].add.size++; } }]) {
    await refused("manifest_mismatch", options);
  }
  for (const repin of [omit("_delta_log/00000000000000000001.json"), d => { d.input_identity.delta_version--; },
    d => { d.objects.find(o => o.path.endsWith("1.json")).path = "_delta_log/00000000000000000003.json"; }]) {
    assert.deepEqual((await refused("manifest_mismatch", { repin })).reads, []);
  }
});

test("manifest shape, size and count are checked before any read", async () => {
  const declare = size => d => d.objects.forEach(o => { if (o.path.endsWith(".parquet")) o.byte_size = size; });
  for (const repin of [declare(17 * 2 ** 20), declare(6 * 2 ** 20), declare(Number.MAX_SAFE_INTEGER),
    d => { while (d.objects.length < 513) d.objects.push({ ...d.objects[0], path: "extra-" + d.objects.length }); }]) {
    assert.deepEqual((await refused("resource_limit", { repin })).reads, []);
  }
  for (const repin of [declare(0), declare(1.5), declare("9"), d => { d.objects.push(d.objects[0]); }, d => { d.objects[0].sha256 = "A"; },
    d => { d.input_identity.delta_version = -1; }, d => { delete d.objects; }, d => { d.objects.push(null); }]) {
    assert.deepEqual((await refused("invalid_request", { repin })).reads, []);
  }
});

test("denied, failed, truncated and changed reads are typed", async () => {
  const at = (path, fault) => (wanted, objects) => wanted === path ? fault(objects.get(path)) : objects.get(wanted);
  for (const path of ["part-1.parquet", "_delta_log/00000000000000000001.json"]) {
    await refused("read_denied", { read: at(path, () => null) });
    await refused("read_failed", { read: at(path, () => { throw new Error("private detail"); }) });
    await refused("read_failed", { read: at(path, () => "text") });
    await refused("object_changed", { read: at(path, bytes => bytes.subarray(1)) });
    await refused("object_changed", { read: at(path, bytes => Buffer.from(bytes.map((b, i) => i === 30 ? b ^ 1 : b))) });
  }
});

test("reads are limited to four at once and stop after a failure", async () => {
  const files = Array.from({ length: 12 }, (_, i) => [[BigInt(i), 42n]]);
  let active = 0, peak = 0;
  const slow = async (path, objects) => {
    peak = Math.max(peak, ++active);
    await new Promise(resolve => setTimeout(resolve, 2));
    active--;
    return objects.get(path);
  };
  assert.equal((await admit({ files, read: slow })).code, undefined);
  assert.equal(peak, 4);
  const result = await refused("read_denied", { files, read: async (path, objects) =>
    path === "part-0.parquet" ? null : slow(path, objects) });
  await new Promise(resolve => setTimeout(resolve, 20));
  assert.equal(result.reads.filter(path => path.endsWith(".parquet")).length, 4);
});

test("tables outside the supported profile are refused", async () => {
  const protocol = change => c => { Object.assign(c[0][0].protocol, change); };
  const metadata = change => c => { Object.assign(c[0][1].metaData, change); };
  const edits = {
    "deletion vector": c => { c[1][0].add.deletionVector = { storageType: "u", cardinality: 1 }; },
    "reader 0": protocol({ minReaderVersion: 0 }), "reader 2": protocol({ minReaderVersion: 2 }), "reader text": protocol({ minReaderVersion: "1" }),
    "writer 0": protocol({ minWriterVersion: 0 }), "writer 3": protocol({ minWriterVersion: 3 }), "writer 1.5": protocol({ minWriterVersion: 1.5 }),
    "writer null": protocol({ minWriterVersion: null }), "writer text": protocol({ minWriterVersion: "2" }),
    "reader features": protocol({ readerFeatures: [] }), "writer features": protocol({ writerFeatures: [] }),
    "mapping mode": metadata({ configuration: { "delta.columnMapping.mode": "name" } }),
    "mapping id": metadata({ configuration: { "delta.columnMapping.maxColumnId": "2" } }),
    "partitions": metadata({ partitionColumns: ["v"] }), "format": metadata({ format: { provider: "orc" } }),
    "schema text": metadata({ schemaString: "{" }),
    "removal": c => { c[1].push({ remove: { path: "part-0.parquet", dataChange: true } }); },
    "change data": c => { c[1].push({ cdc: { path: "part-9.parquet" } }); },
    "unknown action": c => { c[1].push({ future: {} }); },
    "two actions on a line": c => { c[1][0].commitInfo = {}; },
    "file added twice": c => { c[1].push(c[0][2]); },
    "second protocol": c => { c[0].push(c[0][0]); }, "late protocol": c => { c[1].push(c[0].shift()); },
    "second schema": c => { c[0].push(c[0][1]); }, "late schema": c => { c[1].push(...c[0].splice(1, 1)); },
    "no protocol": c => { c[0].shift(); }, "no metadata": c => { c[0].splice(1, 1); },
    "parent path": c => { c[1][0].add.path = "../b/part-1.parquet"; },
    "escaped path": c => { c[1][0].add.path = "part%2D1.parquet"; },
    "malformed action": c => { c[1].push(null); },
  };
  for (const [name, edit] of Object.entries(edits)) await refused("unsupported_table", { edit: ({ commits }) => edit(commits) }, name);
  const writer1 = ({ commits }) => { protocol({ minWriterVersion: 1 })(commits); commits[1].push({ commitInfo: {} }); };
  assert.equal((await admit({ edit: writer1 })).code, undefined);
});

test("the Delta schema must match exactly", async () => {
  const long = (name, metadata = {}) => ({ name, type: "long", nullable: true, metadata });
  for (const fields of [[{ ...long("id"), type: "decimal(38,0)" }, long("v")], [{ ...long("id"), type: "double" }, long("v")], [long("id")],
    [long("id"), long("v"), long("w")], [long("v"), long("id")], [long("id,v")], [long("ID"), long("v")],
    [long("id", { "delta.columnMapping.id": 1 }), long("v")], [long("id", { "delta.columnMapping.physicalName": "x" }), long("v")]]) {
    const schemaString = JSON.stringify({ type: "struct", fields });
    await refused("schema_mismatch", { edit: ({ commits }) => { commits[0][1].metaData.schemaString = schemaString; } }, schemaString);
  }
});

test("every file is checked, whatever the Delta schema says", async () => {
  const edit = ({ commits, data }) => {
    const bytes = parquet({ id: [1.75], v: [42n] }, { doubles: ["id"] });
    data.set("part-2.parquet", bytes);
    commits[2][0].add.size = bytes.length;
  };
  await refused("schema_mismatch", { edit });
});

test("repetition must match Delta nullability exactly", async () => {
  // As the engine would see it: (5, 42), (null, 7) with the null markers read as values.
  const replaced = (options, nullable = true) => ({ commits, data }) => {
    const bytes = parquet({ id: [5n, options.nulls ? null : 6n], v: [42n, 7n] }, options);
    data.set("part-0.parquet", bytes);
    commits[0][2].add.size = bytes.length;
    const schema = JSON.parse(commits[0][1].metaData.schemaString);
    schema.fields[0].nullable = nullable;
    commits[0][1].metaData.schemaString = JSON.stringify(schema);
  };
  const flip = { nulls: true, edit: footer => { footer[1][2][1].find(([id]) => id === 3)[2] = 0; } };
  const files = [[[1n, 42n]]];
  await refused("schema_mismatch", { files, edit: replaced(flip) });
  await refused("schema_mismatch", { files, edit: replaced({ required: ["id"] }) });
  await refused("schema_mismatch", { files, edit: replaced({}, false) });
  for (const nullable of [null, 1, "true"]) await refused("schema_mismatch", { files, edit: replaced({}, nullable) });
  assert.equal((await admit({ files, edit: replaced({ nulls: true }) })).code, undefined);
  assert.equal((await admit({ files, edit: replaced({ required: ["id"] }, false) })).code, undefined);
});

test("file columns must match by exact name and count", () => {
  for (const columns of [{ "id,v": [1n] }, { id: [1n] }, { id: [1n], w: [1n] }, { id: [1n], V: [1n] }, { id: [1n], v: [1n], w: [1n] },
    { "id,v": [1n], v: [1n] }, { "\ufeffid": [1n], v: [1n] }]) {
    footerRefused("schema_mismatch", parquet(columns), JSON.stringify(Object.keys(columns)));
  }
  requireInt64File(parquet({ v: [1n], id: [null] }), BOTH);
  const named = name => parquet(COLUMNS, { edit: footer => { footer[1][2][1][2][2] = name; } });
  footerRefused("schema_mismatch", named("v"), "duplicate");
  assert.throws(() => requireInt64File(named(Buffer.from([0xff])), [{ name: "\ufffd", nullable: true }, BOTH[1]]), { code: "schema_mismatch" });
});

test("columns must be unannotated or signed int64 leaves", () => {
  // Schema element fields: 1 type, 3 repetition, 4 name, 5 children, 6 converted type, 10 logical type.
  const leaf = (...fields) => {
    const replaced = new Set(fields.map(([id]) => id));
    return parquet(COLUMNS, { edit: footer => {
      const element = footer[1][2][1];
      footer[1][2][1] = [...element.filter(([id]) => !replaced.has(id)), ...fields.filter(([, type]) => type)].sort(([a], [b]) => a - b);
    } });
  };
  const integer = (bits, signed) => [10, STRUCT, [[1, I8, bits], [2, signed ? 1 : 2]]];
  const logical = (...members) => [10, STRUCT, members];
  for (const good of [leaf(), leaf([6, I32, 10]), leaf(logical(integer(64, true))), leaf([6, I32, 10], logical(integer(64, true)))]) {
    requireInt64File(good, BOTH);
  }
  const bad = {
    "int32": leaf([1, I32, 1]), "no type": leaf([1]), "no repetition": leaf([3]), "required": leaf([3, I32, 0]), "repeated": leaf([3, I32, 2]), "repetition 3": leaf([3, I32, 3]),
    "no name": leaf([4]), "children": leaf([5, I32, 1]), "zero children": leaf([5, I32, 0]), "group": leaf([1], [5, I32, 1]),
    "converted decimal": leaf([6, I32, 5]), "converted timestamp": leaf([6, I32, 9]), "converted unsigned": leaf([6, I32, 14]),
    "unsigned": leaf(logical(integer(64, false))), "narrow": leaf(logical(integer(32, true))), "no sign": leaf(logical([10, STRUCT, [[1, I8, 64]]])),
    "logical decimal": leaf(logical([5, STRUCT, [[1, I32, 0], [2, I32, 18]]])), "logical timestamp": leaf(logical([8, STRUCT, [[1, 1]]])),
    "empty union": leaf(logical()), "unknown member": leaf(logical([99, STRUCT, []])),
    "two members": leaf(logical([8, STRUCT, [[1, 1]]], integer(64, true))), "extra member": leaf(logical(integer(64, true), [14, STRUCT, []])),
  };
  for (const [name, bytes] of Object.entries(bad)) footerRefused("schema_mismatch", bytes, name);
});

test("malformed footers are refused with bounded work", () => {
  requireInt64File(appended(field(STRUCT), [0]), BOTH);
  requireInt64File(appended(field(I64), [...Array(9).fill(0xff), 1]), BOTH);
  const nested = depth => appended(field(STRUCT), Array(depth).fill(0x1c), Array(depth + 1).fill(0));
  requireInt64File(nested(11), BOTH);
  const bad = {
    "too deep": nested(12),
    "list beyond the element limit": appended(field(LIST), [0xf3], varint(4097), Buffer.alloc(4097)),
    "list beyond the footer": appended(field(LIST), [0xf3], varint(4000)),
    "boolean list": appended(field(LIST), [0x11]),
    "unterminated int64": appended(field(I64), Array(10).fill(0x80)),
    "int64 above 64 bits": appended(field(I64), Array(9).fill(0xff), [2]),
    "int32 above 32 bits": appended(field(I32), Array(4).fill(0xff), [0x10]),
    "field id above 15 bits": appended([I8], varint(2 ** 16), [1]),
    "field id step above 15 bits": appended([I8], varint((2 ** 15 - 1) * 2), [1], [0x13, 1]),
    "binary beyond the footer": appended(field(TEXT), varint(1000)),
    "double beyond the footer": appended(field(7), Buffer.alloc(6)),
    "set": appended(field(10), [0x03]), "map": appended(field(11), [0]), "wire type 13": appended(field(13), Buffer.alloc(16)),
    "wire type 0": appended([0x10]),
    "repeated field": appended(field(I8), [1], field(I8), [1]), "decreasing field": appended(field(I8), [1], [I8], varint(98 * 2), [1]),
    "trailing data": parquet(COLUMNS, { encode: b => Buffer.concat([b, Buffer.from([0])]) }),
    "no stop": parquet(COLUMNS, { encode: b => b.subarray(0, -1) }), "empty": parquet(COLUMNS, { encode: () => Buffer.alloc(0) }),
    "row count as text": parquet(COLUMNS, { edit: f => { f[2] = [3, TEXT, "1"]; } }),
    "annotation as int8": parquet(COLUMNS, { edit: f => { f[1][2][1].push([6, I8, 10]); } }),
    "schema of integers": parquet(COLUMNS, { edit: f => { f[1] = [2, LIST, [1], I32]; } }),
    "no schema": parquet(COLUMNS, { edit: f => { f.splice(1, 1); } }),
    "root with a type": parquet(COLUMNS, { edit: f => { f[1][2][0].unshift([1, I32, 2]); } }),
    "root child count": parquet(COLUMNS, { edit: f => { f[1][2][0][1][2] = 3; } }),
  };
  for (const [name, bytes] of Object.entries(bad)) footerRefused("unsupported_file", bytes, name);
  for (const at of [0, -1]) {
    const bytes = parquet(COLUMNS);
    bytes[at < 0 ? bytes.length - 1 : 0] ^= 1;
    footerRefused("unsupported_file", bytes, "magic");
  }
  const long = parquet(COLUMNS);
  long.writeUInt32LE(long.length - 11, long.length - 8);
  footerRefused("unsupported_file", long, "footer length beyond the file");
  for (const bytes of ["", "PAR1", "PAR1PAR1"].map(text => Buffer.from(text))) footerRefused("unsupported_file", bytes, "short");
  footerRefused("resource_limit", appended(field(TEXT), varint(2 ** 20), Buffer.alloc(2 ** 20)), "footer size");
});

test("column chunks must lie inside the file without overlapping", () => {
  // Footer fields: 3 rows, 4 groups. Group: 1 chunks, 3 rows. Chunk: 3 metadata, whose fields are
  // 1 type, 5 values, 7 size, 9 first data page, 11 dictionary page.
  const layout = change => parquet({ id: [1n, 2n], v: [3n, 4n] }, { edit: footer => change(footer, footer[3][2], footer[3][2][0][0][2]) });
  const set = (chunk, id, value) => {
    const fields = chunk.find(([key]) => key === 3)[2], old = fields.findIndex(([key]) => key === id);
    fields.splice(old < 0 ? fields.length : old, 1, [id, id === 1 ? I32 : I64, value]);
  };
  const start = chunk => chunk.find(([key]) => key === 3)[2].find(([key]) => key === 9)[2];
  requireInt64File(layout((_, __, [, second]) => set(second, 11, start(second))), BOTH);
  // An empty chunk as PyArrow writes it: a dictionary page and no data page.
  const empty = (size, rows = 0) => parquet({ id: [], v: [] }, { edit: footer => {
    const [group] = footer[3][2], [first] = group[0][2];
    set(first, 11, 4); set(first, 9, 0); set(first, 7, size);
    if (rows) { footer[2][2] = rows; group[2][2] = rows; group[0][2].forEach(chunk => set(chunk, 5, rows)); }
  } });
  requireInt64File(empty(5), BOTH);
  // And one with no pages at all, as PyArrow writes it without dictionaries.
  const bare = (rows, page = 0) => parquet({ id: [], v: [] }, { edit: footer => {
    for (const chunk of footer[3][2][0][0][2]) { set(chunk, 9, page); set(chunk, 7, 0); set(chunk, 5, rows); }
  } });
  requireInt64File(bare(0), BOTH);
  const bad = {
    "values without bytes": bare(1), "empty chunk before the file": bare(0, -1), "empty chunk beyond the file": bare(0, 10000),
    "rows without a data page": empty(5, 1),
    "row group used twice": layout((footer, groups) => { groups.push(groups[0]); footer[2][2] = 4; }),
    "overlap by a byte": layout((_, __, [, second]) => { set(second, 9, start(second) - 1); }),
    "before the data": layout((_, __, [first]) => set(first, 9, 3)), "zero dictionary offset": layout((_, __, [first]) => set(first, 11, 0)),
    "into the footer": layout((_, __, [, second]) => set(second, 7, 10000)), "no size": layout((_, __, [first]) => set(first, 7, 0)),
    "negative size": layout((_, __, [first]) => set(first, 7, -1)),
    "data page outside its chunk": layout((_, __, [first, second]) => { set(first, 9, start(second)); set(first, 11, 4); }),
    "data page before the dictionary": layout((_, __, [, second]) => { set(second, 11, start(second) + 1); set(second, 7, 10); }),
    "value count": layout((_, __, [first]) => set(first, 5, 3)), "file rows": layout(footer => { footer[2][2] = 3; }),
    "chunk type": layout((_, __, [first]) => set(first, 1, 5)), "missing chunk": layout((_, __, chunks) => { chunks.pop(); }),
    "external file": layout((_, __, [first]) => first.unshift([1, TEXT, "other.parquet"])),
    "no metadata": layout((_, __, [first]) => { first.pop(); }), "no groups": layout(footer => { footer.pop(); }),
    "negative rows": layout((footer, groups, chunks) => { footer[2][2] = -1; groups[0][2][2] = -1; chunks.forEach(c => set(c, 5, -1)); }),
  };
  for (const [name, bytes] of Object.entries(bad)) footerRefused("unsupported_file", bytes, name);
});

// Every footer field the reader uses. `missing` is the expected code, or null if optional.
// `bad` lists out-of-range values and values that disagree with another copy.
const META = footer => footer[3][2][0][0][2][0].find(([id]) => id === 3)[2];
const FILE = "unsupported_file", MISMATCH = "schema_mismatch";
const FIELDS = {
  "schema": { at: f => f, id: 2, missing: FILE, type: [LIST, [1], I32], bad: [[[], FILE]] },
  "file rows": { at: f => f, id: 3, missing: FILE, type: [I32, 2], bad: [[-1, FILE], [3, FILE], [0, FILE]] },
  "groups": { at: f => f, id: 4, missing: FILE, type: [LIST, [1], I32], bad: [[[], FILE]] },
  "root type": { at: f => f[1][2][0], id: 1, add: [I32, 2], code: FILE },
  "root children": { at: f => f[1][2][0], id: 5, missing: FILE, type: [I64, 2], bad: [[1, FILE], [3, FILE], [-2, FILE]] },
  "leaf type": { at: f => f[1][2][1], id: 1, missing: MISMATCH, type: [I64, 2], bad: [[1, MISMATCH], [99, MISMATCH]] },
  "repetition": { at: f => f[1][2][1], id: 3, missing: MISMATCH, type: [I8, 1], bad: [[-1, MISMATCH], [0, MISMATCH], [2, MISMATCH], [3, MISMATCH]] },
  "leaf name": { at: f => f[1][2][1], id: 4, missing: MISMATCH, type: [I32, 1], bad: [["", MISMATCH], ["v", MISMATCH], [Buffer.from([0xff]), MISMATCH]] },
  "leaf children": { at: f => f[1][2][1], id: 5, add: [I32, 0], code: MISMATCH },
  "converted type": { at: f => f[1][2][1], id: 6, missing: null, type: [I8, 10], bad: [[0, MISMATCH], [14, MISMATCH]] },
  "logical type": { at: f => f[1][2][1], id: 10, missing: null, type: [I32, 10], bad: [[[], MISMATCH], [[[8, STRUCT, []]], MISMATCH]] },
  "integer member": { at: f => f[1][2][1].at(-1)[2], id: 10, missing: MISMATCH, type: [I32, 1], bad: [[[], MISMATCH]] },
  "integer width": { at: f => f[1][2][1].at(-1)[2][0][2], id: 1, missing: MISMATCH, type: [I32, 64], bad: [[32, MISMATCH], [-64, MISMATCH]] },
  "integer sign": { at: f => f[1][2][1].at(-1)[2][0][2], id: 2, missing: MISMATCH, type: [I8, 1], other: [2, undefined, MISMATCH] },
  "chunks": { at: f => f[3][2][0], id: 1, missing: FILE, type: [LIST, [1, 2], I32], bad: [[[], FILE]] },
  "group rows": { at: f => f[3][2][0], id: 3, missing: FILE, type: [I32, 2], bad: [[-1, FILE], [1, FILE]] },
  "chunk file": { at: f => f[3][2][0][0][2][0], id: 1, add: [TEXT, "other"], code: FILE },
  "chunk metadata": { at: f => f[3][2][0][0][2][0], id: 3, missing: FILE, type: [I32, 1], bad: [[[], FILE]] },
  "chunk type": { at: META, id: 1, missing: FILE, type: [I64, 2], bad: [[1, FILE], [5, FILE]] },
  "chunk path": { at: META, id: 3, missing: FILE, type: [TEXT, "id"],
    bad: [[[], FILE], [["v"], FILE], [["other"], FILE], [["ID"], FILE], [["i"], FILE], [["id", "id"], FILE], [["g", "id"], FILE]] },
  "chunk values": { at: META, id: 5, missing: FILE, type: [I32, 2], bad: [[-1, FILE], [1, FILE], [3, FILE]] },
  "chunk size": { at: META, id: 7, missing: FILE, type: [I32, 20], bad: [[-1, FILE], [0, FILE], [2n ** 63n - 1n, FILE]] },
  "data page": { at: META, id: 9, missing: FILE, type: [I32, 4], bad: [[-1, FILE], [0, FILE], [3, FILE], [2n ** 63n - 1n, FILE]] },
  "dictionary page": { at: META, id: 11, missing: null, type: [I32, 4], bad: [[-1, FILE], [0, FILE], [3, FILE], [5, FILE]] },
};

test("every footer field is checked when missing, repeated, mistyped, out of range or inconsistent", () => {
  const order = ([a], [b]) => a - b;
  const build = (field, change) => parquet({ id: [1n, 2n], v: [3n, 4n] }, { edit: footer => {
    footer[1][2][1].push([6, I32, 10], [10, STRUCT, [[10, STRUCT, [[1, I8, 64], [2, 1]]]]]);
    META(footer).push([11, I64, 4]);
    if (!field) return;
    const fields = field.at(footer), index = fields.findIndex(([id]) => id === field.id);
    change(fields, index, fields[index]);
    fields.sort(order);
  } });
  requireInt64File(build(), BOTH);
  for (const [name, field] of Object.entries(FIELDS)) {
    if (field.add) {
      footerRefused(field.code, build(field, fields => fields.push([field.id, ...field.add])), name + " present");
      continue;
    }
    const without = build(field, (fields, index) => fields.splice(index, 1));
    if (field.missing) footerRefused(field.missing, without, name + " missing");
    else requireInt64File(without, BOTH);
    footerRefused(FILE, build(field, (fields, _, old) => fields.push(old)), name + " repeated");
    footerRefused(FILE, build(field, (fields, index) => { fields[index] = [field.id, ...field.type]; }), name + " mistyped");
    if (field.other) footerRefused(field.other[2], build(field, (fields, index) => { fields[index] = [field.id, field.other[0]]; }), name + " other");
    for (const [value, code] of field.bad ?? []) {
      footerRefused(code, build(field, (_, __, old) => { old[2] = value; }), `${name} = ${value}`);
    }
  }
});

test("chunk paths must name the schema's columns in order, in every row group", () => {
  const rename = (id, v) => footer => { footer[1][2][1][2][2] = id; footer[1][2][2][2][2] = v; };
  // Without the path check, readers exchange these two columns.
  footerRefused(FILE, parquet(COLUMNS, { edit: rename("v", "id") }));
  // A second, empty group takes the last five bytes of each of the first group's chunks.
  const twoGroups = path => parquet(COLUMNS, { edit: footer => {
    const chunks = footer[3][2][0][0][2];
    footer[3][2].push([[1, LIST, chunks.map(([, [, , fields]], i) => {
      const value = key => fields.find(([id]) => id === key);
      value(7)[2] -= 5;
      return [[3, STRUCT, [[1, I32, 2], [3, LIST, [i ? "v" : path], TEXT], [5, I64, 0], [7, I64, 5], [9, I64, 0],
        [11, I64, value(9)[2] + value(7)[2]]]]];
    }), STRUCT], [3, I64, 0]]);
  } });
  requireInt64File(twoGroups("id"), BOTH);
  footerRefused(FILE, twoGroups("v"));
  requireInt64File(parquet({ v: [42n], id: [1n] }), BOTH);
});

test("many small lists and impossible row counts are refused", () => {
  const groups = (count, chunks) => parquet(COLUMNS, { edit: footer => {
    const [, ...rest] = footer[3][2][0];
    footer[3][2] = Array.from({ length: count }, () => [chunks ?? footer[3][2][0][0], ...rest]);
  } });
  // 65,536 empty chunks, then 20,000 elements in lists that are each allowed.
  footerRefused(FILE, groups(16, [1, LIST, Array(4096).fill([]), STRUCT]), "wide chunk lists");
  footerRefused("resource_limit", groups(4000), "many groups");
  const rows = count => parquet(COLUMNS, { edit: footer => {
    footer[2][2] = count;
    footer[3][2][0][2][2] = count;
    for (const [, [, , fields]] of footer[3][2][0][0][2]) fields.find(([id]) => id === 5)[2] = count;
  } });
  footerRefused(FILE, rows(2n ** 62n), "2^62 rows");
});
