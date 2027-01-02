// A minimal, bounded reader for one question: does this Parquet file hold exactly the
// expected columns, in column chunks that do not overlap and that the engine can
// decompress? It keeps only the fields named in the shapes below. Other fields are skipped
// after checking their encoding only.
import { requireQuery } from "./query-common.js";

const MAX_FOOTER_BYTES = 1024 * 1024;
const MAX_DEPTH = 12;
const MAX_ELEMENTS = 4096;
// List elements kept in total. A row group of two columns takes five.
const MAX_RETAINED = 10000;
// The format counts a page's values in a signed 32-bit integer.
export const MAX_PAGE_VALUES = 2n ** 31n - 1n;

// Thrift compact wire types. A boolean field carries its value in the type.
const TRUE = 1, FALSE = 2, I8 = 3, I16 = 4, I32 = 5, I64 = 6, DOUBLE = 7, BINARY = 8, LIST = 9, STRUCT = 12;
// { field id: [wire type, shape of the struct or list element, exact list length] }
const INTEGER = { 1: [I8], 2: [TRUE] };
const ELEMENT = { 1: [I32], 3: [I32], 4: [BINARY], 5: [I32], 6: [I32], 10: [STRUCT, { 1: [STRUCT, {}], 6: [STRUCT, {}], 10: [STRUCT, INTEGER] }] };
const METADATA = { 1: [I32], 3: [LIST, [BINARY], 1], 4: [I32], 5: [I64], 7: [I64], 9: [I64], 11: [I64] };
const CHUNK = { 1: [BINARY], 3: [STRUCT, METADATA] };
const SCHEMA = { 2: [LIST, [STRUCT, ELEMENT]] };
const layout = columns => ({ 3: [I64], 4: [LIST, [STRUCT, { 1: [LIST, [STRUCT, CHUNK], columns], 3: [I64] }]] });
const REQUIRED = 0, OPTIONAL = 1;
// Delta type: [physical type, converted type, member of the logical type union].
const TYPES = { long: [2, 10, 10], date: [1, 6, 6], string: [6, 0, 1] };
// None, Snappy, gzip and raw LZ4. The engine is built without Zstandard and Brotli.
const CODECS = new Set([0, 1, 2, 7]);

const wellFormed = ok => requireQuery(ok, "unsupported_file");

// Every value takes at least one byte, so the work is linear in the capped footer size.
function parse(bytes, footerShape) {
  let position = 0, retained = 0;
  function take(length) {
    wellFormed(length <= bytes.length - position);
    position += length;
    return bytes.subarray(position - length, position);
  }
  function varint(bits) {
    let value = 0n;
    for (let shift = 0; shift < bits; shift += 7) {
      const [next] = take(1);
      value |= BigInt(next & 127) << BigInt(shift);
      if (next < 128) {
        wellFormed(value >> BigInt(bits) === 0n);
        return value;
      }
    }
    return wellFormed(false);
  }
  const signed = bits => { const n = varint(bits); return n >> 1n ^ -(n & 1n); };

  // Without a shape, a value is skipped. A struct with a shape also notes in `other`
  // whether it had fields outside it.
  function read(type, shape, depth, exact) {
    wellFormed(depth <= MAX_DEPTH);
    switch (type) {
      case TRUE: case FALSE: return type === TRUE;
      case I8: return take(1)[0] << 24 >> 24;
      case I16: return Number(signed(16));
      case I32: return Number(signed(32));
      case I64: return signed(64);
      case DOUBLE: return void take(8);
      case BINARY: return take(Number(varint(32)));
      case LIST: {
        const [head] = take(1), element = head & 15;
        const length = head >> 4 === 15 ? Number(varint(32)) : head >> 4;
        // No Parquet footer field is a list of booleans.
        wellFormed(length <= MAX_ELEMENTS && element > FALSE && (!shape || element === shape[0]));
        wellFormed(exact === undefined || length === exact);
        if (shape) requireQuery((retained += length) <= MAX_RETAINED, "resource_limit");
        const list = shape && [];
        for (let i = 0; i < length; i++) {
          const value = read(element, shape?.[1], depth + 1);
          list?.push(value);
        }
        return list;
      }
      case STRUCT: {
        const struct = shape && {};
        for (let id = 0, head; ([head] = take(1))[0] !== 0;) {
          const next = head >> 4 ? id + (head >> 4) : Number(signed(16));
          const wire = head & 15, field = shape?.[next];
          // Increasing ids also rule out a repeated field.
          wellFormed(next > id && next < 2 ** 15 && (!field || field[0] === (wire === FALSE ? TRUE : wire)));
          id = next;
          const value = read(wire, field?.[1], depth + 1, field?.[2]);
          if (field) struct[id] = value;
          else if (struct) struct.other = true;
        }
        return struct;
      }
      default: return wellFormed(false);
    }
  }
  const footer = read(STRUCT, footerShape, 0);
  wellFormed(position === bytes.length);
  return footer;
}

// Only int64 needs no annotation. Plain bytes and int32 are not text and dates.
function hasType(leaf, type) {
  const [physical, converted, member] = TYPES[type], logical = leaf[10];
  return leaf[1] === physical && !(5 in leaf) && (!(6 in leaf) || leaf[6] === converted) &&
    (!logical || Object.keys(logical).join() === String(member)) &&
    (type === "long" ? !logical || logical[10][1] === 64 && logical[10][2] === true : 6 in leaf || !!logical);
}

function columnName(leaf) {
  try {
    return new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(leaf[4]);
  } catch {
    return requireQuery(false, "schema_mismatch");
  }
}

const sameBytes = (a, b) => a.length === b.length && a.every((byte, i) => byte === b[i]);

// Disjoint chunks mean that no file byte is decoded twice. Chunks are matched to columns
// by position, so each must also carry the name of the schema column at that position.
function requireLayout({ 3: rows, 4: groups }, leaves, end) {
  const spans = [];
  let total = 0n;
  wellFormed(groups);
  for (const { 1: chunks, 3: count } of groups) {
    wellFormed(chunks && count >= 0n);
    total += count;
    for (const [i, { 1: otherFile, 3: metadata }] of chunks.entries()) {
      wellFormed(!otherFile && metadata);
      const { 1: type, 3: path, 4: codec, 5: values, 7: size, 9: page, 11: dictionary } = metadata;
      wellFormed(type === leaves[i][1] && path && sameBytes(path[0], leaves[i][4]) && [values, size, page].every(n => n !== undefined));
      requireQuery(codec === undefined || CODECS.has(codec), "unsupported_compression");
      const start = dictionary ?? page;
      // Some writers give an empty chunk a dictionary page and no data page, at offset 0.
      const paged = count === 0n && page === 0n || page >= start && page < start + size;
      // Others give it no bytes at all. Such a chunk has nothing to read or overlap.
      if (count === 0n && values === 0n && size === 0n && start >= 0n && start <= end) continue;
      wellFormed(values === count && start >= 4n && size > 0n && paged && start + size <= end &&
        count <= size * MAX_PAGE_VALUES);
      spans.push([start, start + size]);
    }
  }
  wellFormed(total === rows);
  spans.sort(([a], [b]) => a < b ? -1 : Number(a > b));
  wellFormed(spans.every(([start], i) => i === 0 || start >= spans[i - 1][1]));
}

// `columns` are { name, type, nullable } from the Delta schema. Repetition must agree with it: a
// reader that trusts a wrong REQUIRED takes the page's null markers for values.
export function requireColumns(bytes, columns) {
  const magic = offset => String.fromCharCode(...bytes.subarray(offset, offset + 4)) === "PAR1";
  wellFormed(bytes.length >= 12 && magic(0) && magic(bytes.length - 4));
  const end = bytes.length - 8;
  const length = new DataView(bytes.buffer, bytes.byteOffset, bytes.length).getUint32(end, true);
  wellFormed(length <= end - 4);
  requireQuery(length <= MAX_FOOTER_BYTES, "resource_limit");
  const footer = bytes.subarray(end - length, end);
  const [root, ...leaves] = parse(footer, SCHEMA)[2] ?? [];
  wellFormed(root && !(1 in root) && root[5] === leaves.length);
  requireQuery(leaves.length === columns.length, "schema_mismatch");
  const names = leaves.map(columnName);
  for (const { name, type, nullable } of columns) {
    const [leaf, ...others] = leaves.filter((_, i) => names[i] === name);
    requireQuery(leaf && !others.length && hasType(leaf, type) && leaf[3] === (nullable ? OPTIONAL : REQUIRED), "schema_mismatch");
  }
  requireLayout(parse(footer, layout(leaves.length)), leaves, BigInt(end - length));
}

// For columns that are all int64.
export const requireInt64File = (bytes, columns) => requireColumns(bytes, columns.map(column => ({ ...column, type: "long" })));
