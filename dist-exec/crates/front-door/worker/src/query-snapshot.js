// Shared admission for every query: nothing reaches the engine until the whole
// snapshot is inside a small supported profile and every byte is verified.
// Anything else is refused. See SNAPSHOT.md for the profile.
import { MAX_PAGE_VALUES, requireInt64File } from "./parquet-footer.js";
import { requireQuery, QueryError, sha256 } from "./query-common.js";

const MAX_OBJECTS = 512;
const MAX_BYTES = 16 * 1024 * 1024;
const LOG = "_delta_log/";
const MAX_CONCURRENT_READS = 4;
const MAPPING = "delta.columnMapping.";

// Checks that need no reads: entry shape, limits and a contiguous log from version 0.
export function admitManifest(descriptor) {
  const version = descriptor?.input_identity?.delta_version;
  const objects = descriptor?.objects;
  requireQuery(Number.isSafeInteger(version) && version >= 0 && Array.isArray(objects), "invalid_request");
  requireQuery(objects.length <= MAX_OBJECTS, "resource_limit");
  const manifest = new Map();
  let total = 0;
  for (const object of objects) {
    requireQuery(typeof object?.path === "string" && !manifest.has(object.path) && Number.isSafeInteger(object.byte_size) &&
      object.byte_size > 0 && /^[a-f0-9]{64}$/.test(object.sha256), "invalid_request");
    // Each addend and the running total stay far below the safe integer limit.
    requireQuery(object.byte_size <= MAX_BYTES && (total += object.byte_size) <= MAX_BYTES, "resource_limit");
    manifest.set(object.path, object);
  }
  const logs = [...manifest.values()].filter(o => o.path.startsWith(LOG));
  requireQuery(logs.length === version + 1, "manifest_mismatch");
  const ordered = logs.map((_, i) => manifest.get(LOG + String(i).padStart(20, "0") + ".json"));
  requireQuery(ordered.every(Boolean), "manifest_mismatch");
  return { version, manifest, logs: ordered };
}

async function loadFile({ path, byte_size, sha256: digest }, read) {
  let bytes;
  try {
    bytes = await read(path);
  } catch {
    throw new QueryError("read_failed");
  }
  requireQuery(bytes !== null, "read_denied");
  requireQuery(bytes instanceof Uint8Array, "read_failed");
  requireQuery(bytes.byteLength === byte_size && await sha256(bytes) === digest, "object_changed");
  return bytes;
}

async function load(objects, read, files) {
  const queue = [...objects];
  await Promise.all(Array.from({ length: MAX_CONCURRENT_READS }, async () => {
    for (let object; (object = queue.shift());) {
      try {
        files.set(object.path, await loadFile(object, read));
      } catch (error) {
        queue.length = 0; // Start no more reads after a failure.
        throw error;
      }
    }
  }));
}

const unmapped = properties => Object.keys(properties ?? {}).every(key => !key.startsWith(MAPPING));

export function requireSchema(actual, expected) {
  requireQuery(actual?.type === "struct" && Array.isArray(actual.fields) && actual.fields.length === expected.length &&
    expected.every(({ name, type }, i) => actual.fields[i]?.name === name && actual.fields[i].type === type &&
      typeof actual.fields[i].nullable === "boolean" && unmapped(actual.fields[i].metadata)), "schema_mismatch");
}

// Append-only history with one protocol and schema, both in version 0.
function activeFiles(logs, files, schema) {
  const active = new Map();
  let protocol, fields;
  const supported = ok => requireQuery(ok, "unsupported_table");
  for (const [version, { path }] of logs.entries()) {
    for (const line of new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(files.get(path)).trim().split("\n")) {
      const action = JSON.parse(line);
      const [kind, ...others] = Object.keys(action);
      const value = action[kind];
      supported(!others.length && value && typeof value === "object");
      if (kind === "commitInfo") continue;
      if (kind === "protocol") {
        supported(version === 0 && !protocol && value.minReaderVersion === 1 && [1, 2].includes(value.minWriterVersion) &&
          value.readerFeatures == null && value.writerFeatures == null);
        protocol = value;
      } else if (kind === "metaData") {
        supported(version === 0 && !fields && value.format?.provider === "parquet" && value.partitionColumns?.length === 0 &&
          unmapped(value.configuration));
        const actual = JSON.parse(value.schemaString);
        requireSchema(actual, schema);
        fields = actual.fields;
      } else {
        supported(kind === "add" && value.deletionVector == null && typeof value.path === "string" && !active.has(value.path) &&
          value.path.split("/").every(part => /^[a-zA-Z0-9_.=-]+$/.test(part) && part !== "." && part !== ".."));
        active.set(value.path, value);
      }
    }
  }
  supported(protocol && fields);
  return { active, fields };
}

// Reads and verifies every manifest file, including any the engine will skip.
export async function loadSnapshot({ manifest, logs }, read, schema) {
  const files = new Map();
  await load(logs, read, files);
  let active, fields;
  try {
    ({ active, fields } = activeFiles(logs, files, schema));
  } catch (error) {
    throw error instanceof QueryError ? error : new QueryError("unsupported_table");
  }
  requireQuery(active.size + logs.length === manifest.size &&
    [...active].every(([path, { size }]) => manifest.get(path)?.byte_size === size), "manifest_mismatch");
  const data = [...active.keys()].map(path => manifest.get(path));
  await load(data, read, files);
  // The engine casts other physical types and fills absent columns with nulls.
  requireQuery(schema.every(({ type }) => type === "long"), "schema_mismatch");
  for (const { path } of data) requireInt64File(files.get(path), fields);
  // A Parquet page has a limited value count and takes at least one byte. The files'
  // column chunks do not overlap, so no byte can supply more than one page.
  const dataBytes = data.reduce((sum, { byte_size }) => sum + byte_size, 0);
  return { files, maxRows: BigInt(dataBytes) * MAX_PAGE_VALUES };
}
