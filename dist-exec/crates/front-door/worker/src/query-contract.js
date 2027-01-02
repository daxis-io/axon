// Shared by the private query Worker and its trusted host. See QUERY.md.
import { MAX_ENVELOPE } from "./pinned-payload.js";
import { QueryError, requireQuery } from "./query-common.js";
import { isDay, planReport } from "./query-report.js";

const ERRORS = new Set(["invalid_request", "snapshot_mismatch", "manifest_mismatch", "unsupported_table", "unsupported_file",
  "unsupported_compression", "schema_mismatch", "object_changed", "read_denied", "read_failed", "resource_limit",
  "invalid_source", "null_value", "overflow", "engine_failed"]);

export function canonicalJson(value) {
  if (Array.isArray(value)) return "[" + value.map(canonicalJson).join(",") + "]";
  if (value && typeof value === "object") {
    return "{" + Object.keys(value).sort().map(k => JSON.stringify(k) + ":" + canonicalJson(value[k])).join(",") + "}";
  }
  return JSON.stringify(value);
}

// Snapshot admission is shared. Each query owns the rest: its typed parameters, the
// schema it needs, its SQL, checks before the engine runs (`admit`) and on the engine's
// BigInt rows (`finish`), the columns it returns, and a check on the returned rows
// (`validRows`). Callers never supply SQL.
const QUERIES = {
  "count-sum-v1": params => {
    requireQuery(canonicalJson(params) === "{}", "invalid_request");
    return {
      schema: [{ name: "id", type: "long" }, { name: "v", type: "long" }],
      sql: "SELECT COUNT(*) AS n, COUNT(*) - COUNT(id) AS null_ids, " +
        "COALESCE(SUM(CAST(id AS DECIMAL(38, 0))), CAST(0 AS DECIMAL(38, 0))) AS ids FROM fixture WHERE v = 42",
      engineColumns: ["n", "null_ids", "ids"],
      // The engine's sums wrap, BIGINT at 64 bits and decimal at 128. Fewer than 2^63
      // int64 values total less than 2^126, so this decimal sum is exact.
      admit: ({ maxRows }) => requireQuery(maxRows < 2n ** 63n, "resource_limit"),
      finish(rows) {
        // COUNT(*) includes a row that SUM would skip.
        requireQuery(rows.every(row => row.null_ids === 0n), "null_value");
        return rows;
      },
      columns: [{ name: "n", type: "int64" }, { name: "ids", type: "int64" }],
      validRows: rows => rows.length === 1,
    };
  },
  "orders-revenue-v1": planReport,
};

export function planQuery(query) {
  requireQuery(typeof query?.name === "string" && Object.hasOwn(QUERIES, query.name) &&
    Object.keys(query).sort().join() === "name,params", "invalid_request");
  return QUERIES[query.name](query.params);
}

// A bucket reader for one grant. Only the grant's pinned paths can become keys, and an
// object whose stored size differs from its pin is cancelled before it is buffered.
export function authorizedReader({ objects, bucket, prefix, authorize }) {
  const sizes = new Map(objects.map(({ path, byte_size }) => [path, byte_size]));
  return async (path, signal) => {
    if (!sizes.has(path) || await authorize(path, signal) !== true) return null;
    signal.throwIfAborted();
    const object = await bucket.get(prefix + path);
    if (signal.aborted || object?.size !== sizes.get(path)) {
      await object?.body.cancel().catch(() => {});
      signal.throwIfAborted();
      throw new Error("stored object does not match its pin");
    }
    return new Uint8Array(await object.arrayBuffer());
  };
}

// The `executor` argument of dispatchPinnedRead. `read(path, signal)` is the host's
// authorized reader for this one query: it resolves to bytes, or null when denied.
// The dispatcher aborts the signal when the query settles. That retires the reader and
// releases the Worker's wait for a pending read. It does not cancel a storage call
// that is already running: `read` receives the signal so that the host can.
export function queryExecutor(service, read) {
  return {
    fetch(_url, { body, signal }) {
      const aborted = new Promise((_, reject) => {
        signal.addEventListener("abort", () => reject(signal.reason), { once: true });
      });
      aborted.catch(() => {});
      return service.execute(body, async path => {
        signal.throwIfAborted();
        const bytes = await Promise.race([read(path, signal), aborted]);
        signal.throwIfAborted();
        return bytes;
      });
    },
  };
}

// Column encodings, shared by both sides. Values cross as canonical text, and counts as
// JSON integers that every reader keeps exact.
export const COLUMN_TYPES = {
  int64: {
    encode(value) {
      requireQuery(typeof value === "bigint", "engine_failed");
      requireQuery(BigInt.asIntN(64, value) === value, "overflow");
      return String(value);
    },
    valid: text => typeof text === "string" && /^(0|-?[1-9]\d{0,18})$/.test(text) &&
      BigInt.asIntN(64, BigInt(text)) === BigInt(text),
  },
  date: { encode: text => text, valid: isDay },
  count: {
    encode(value) {
      requireQuery(typeof value === "bigint", "engine_failed");
      requireQuery(value <= BigInt(Number.MAX_SAFE_INTEGER), "overflow");
      return Number(value);
    },
    valid: value => Number.isSafeInteger(value) && value > 0,
  },
};

// The dispatcher drops a longer reply without a code. Measures the whole reply, row by row,
// so that an oversized one is refused before it is built.
export function requireSendable(reply) {
  const bytes = value => new TextEncoder().encode(JSON.stringify(value)).length;
  let size = bytes({ ...reply, rows: [] });
  requireQuery(size <= MAX_ENVELOPE, "resource_limit");
  for (const [i, row] of reply.rows.entries()) {
    requireQuery((size += bytes(row) + (i ? 1 : 0)) <= MAX_ENVELOPE, "resource_limit");
  }
}

// For the dispatcher's `verify` callback. `expected` comes from the host's grant.
export function verifyQueryReply(reply, { descriptor_sha256, query }) {
  if (reply?.ok === false) throw new QueryError(ERRORS.has(reply.error) ? reply.error : "engine_failed");
  const { columns, validRows } = planQuery(query);
  requireQuery(reply?.ok === true && reply.descriptor_sha256 === descriptor_sha256 &&
    canonicalJson(reply.query) === canonicalJson(query), "snapshot_mismatch");
  requireQuery(canonicalJson(reply.columns) === canonicalJson(columns) && Array.isArray(reply.rows) &&
    reply.rows.every(row => Array.isArray(row) && row.length === columns.length &&
      row.every((value, i) => COLUMN_TYPES[columns[i].type].valid(value))) && validRows(reply.rows), "engine_failed");
  return { ok: true, value: { columns, rows: reply.rows } };
}
