// Small Delta tables written without the engine under test: uncompressed PLAIN
// Parquet with one page per column, one commit per data file.
import { createHash } from "node:crypto";

export const I8 = 3, I32 = 5, I64 = 6, TEXT = 8, LIST = 9, STRUCT = 12;
export const varint = value => {
  const out = [];
  let n = BigInt(value);
  for (; n > 127n; n >>= 7n) out.push(Number(n & 127n) | 128);
  return Buffer.from([...out, Number(n)]);
};
// Thrift compact protocol. A struct is [[field id, type, value, element type?], ...].
// A boolean field is its wire type, 1 or 2, and has no value.
export function thrift(type, value, element) {
  if (type < I8) return Buffer.alloc(0);
  if (type === I8) return Buffer.from([value]);
  if (type === I32 || type === I64) return varint(value < 0 ? BigInt(value) * -2n - 1n : BigInt(value) * 2n);
  if (type === TEXT) return Buffer.concat([varint(Buffer.from(value).length), Buffer.from(value)]);
  if (type === LIST) {
    return Buffer.concat([value.length < 15 ? Buffer.from([value.length << 4 | element])
      : Buffer.concat([Buffer.from([0xf0 | element]), varint(value.length)]), ...value.map(v => thrift(element, v))]);
  }
  let last = 0;
  const fields = value.map(([id, kind, v, of]) => {
    const step = id - last;
    // A step outside 1 to 15, such as a repeated field, needs the long form.
    const head = step > 0 && step < 16 ? Buffer.from([step << 4 | kind]) : Buffer.concat([Buffer.from([kind]), thrift(I32, id)]);
    last = id;
    return Buffer.concat([head, thrift(kind, v, of)]);
  });
  return Buffer.concat([...fields, Buffer.from([0])]);
}

// Bit-packed definition levels: one bit per value, set when present.
function levels(values) {
  const packed = Buffer.alloc(Math.ceil(values.length / 8));
  values.forEach((value, i) => { if (value !== null) packed[i >> 3] |= 1 << (i & 7); });
  const body = Buffer.concat([varint(packed.length << 1 | 1), packed]);
  const size = Buffer.alloc(4);
  size.writeUInt32LE(body.length);
  return Buffer.concat([size, body]);
}

// Values are INT64, or DOUBLE for columns named in `doubles`. Columns are optional unless in `required`.
// `edit` may change the footer's fields before they are encoded, and `encode` its bytes.
export function parquet(columns, { doubles = [], required = [], edit = () => {}, encode = bytes => bytes } = {}) {
  const names = Object.keys(columns), count = columns[names[0]].length;
  const optional = name => !required.includes(name);
  const physical = name => doubles.includes(name) ? 5 : 2;
  const parts = [Buffer.from("PAR1")];
  let offset = 4;
  const chunks = names.map(name => {
    const values = columns[name].filter(value => value !== null);
    const plain = doubles.includes(name) ? Float64Array.from(values) : BigInt64Array.from(values);
    const data = Buffer.concat([optional(name) ? levels(columns[name]) : Buffer.alloc(0), Buffer.from(plain.buffer)]);
    const page = Buffer.concat([thrift(STRUCT, [[1, I32, 0], [2, I32, data.length], [3, I32, data.length],
      [5, STRUCT, [[1, I32, count], [2, I32, 0], [3, I32, 3], [4, I32, 3]]]]), data]);
    const start = offset;
    parts.push(page);
    offset += page.length;
    return [[2, I64, start], [3, STRUCT, [[1, I32, physical(name)], [2, LIST, [0], I32], [3, LIST, [name], TEXT], [4, I32, 0],
      [5, I64, count], [6, I64, page.length], [7, I64, page.length], [9, I64, start]]]];
  });
  const fields = [[1, I32, 1],
    [2, LIST, [[[4, TEXT, "schema"], [5, I32, names.length]],
      ...names.map(name => [[1, I32, physical(name)], [3, I32, Number(optional(name))], [4, TEXT, name]])], STRUCT],
    [3, I64, count], [4, LIST, [[[1, LIST, chunks, STRUCT], [2, I64, offset - 4], [3, I64, count]]], STRUCT]];
  edit(fields);
  const footer = encode(thrift(STRUCT, fields));
  const size = Buffer.alloc(4);
  size.writeUInt32LE(footer.length);
  return Buffer.concat([...parts, footer, size, Buffer.from("PAR1")]);
}

// files: one [[id, v], ...] array per data file, or none for an empty table.
// `edit({ commits, data })` may change the actions or file bytes before they are pinned.
export function deltaTable(files, edit = () => {}) {
  const field = name => ({ name, type: "long", nullable: true, metadata: {} });
  const commits = [[{ protocol: { minReaderVersion: 1, minWriterVersion: 2 } }, { metaData: {
    id: "00000000-0000-4000-8000-000000000001", format: { provider: "parquet", options: {} }, partitionColumns: [],
    configuration: {}, schemaString: JSON.stringify({ type: "struct", fields: [field("id"), field("v")] }) } }]];
  const data = new Map();
  files.forEach((rows, version) => {
    const path = `part-${version}.parquet`;
    const bytes = parquet({ id: rows.map(r => r[0]), v: rows.map(r => r[1]) });
    (commits[version] ??= []).push({ add: { path, size: bytes.length, partitionValues: {}, modificationTime: 0, dataChange: true } });
    data.set(path, bytes);
  });
  edit({ commits, data });
  const objects = new Map(data);
  commits.forEach((actions, version) => objects.set(`_delta_log/${String(version).padStart(20, "0")}.json`,
    Buffer.from(actions.map(action => JSON.stringify(action)).join("\n"))));
  const descriptor = {
    input_identity: { format: "delta", delta_version: commits.length - 1 },
    objects: [...objects].map(([path, bytes]) => ({ path, byte_size: bytes.length,
      sha256: createHash("sha256").update(bytes).digest("hex") })),
  };
  return { objects, descriptor };
}
