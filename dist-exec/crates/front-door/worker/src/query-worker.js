// Private query executor. It has no HTTP handler, storage binding or credential:
// the host passes one request body and one authorized reader over a service binding.
import { WorkerEntrypoint } from "cloudflare:workers";
import { tableFromIPC } from "@uwdata/flechette";
import module from "./engine.wasm";
import { bind } from "axon-query-glue";
import { createPinnedExecutor } from "./pinned-executor.js";
import { QueryError, requireQuery, sha256 } from "./query-common.js";
import { canonicalJson, COLUMN_TYPES, planQuery, requireSendable } from "./query-contract.js";
import { admitManifest, loadSnapshot, requireSchema } from "./query-snapshot.js";

const ROOT = "https://delta.invalid/table/";
// The most Arrow data that one query may return to JavaScript.
const MAX_ENGINE_BYTES = 4 * 1024 * 1024;
const PROVIDER = "deltalake_core::delta_datafusion::table_provider::next::DeltaScan";

const take = createPinnedExecutor(() => {
  let transport;
  const api = bind(request => {
    if (!transport) throw new Error("engine is unbound");
    return transport(request);
  });
  const { memory } = api.initSync({ module });
  return {
    api, memory,
    connect(handler) {
      if (transport) throw new Error("engine instance was reused");
      transport = handler;
    },
  };
});

async function parseRequest(body) {
  let request;
  try {
    request = await new Response(body).json();
  } catch {
    throw new QueryError("invalid_request");
  }
  requireQuery(Object.keys(request ?? {}).sort().join() === "descriptor,descriptor_sha256,query", "invalid_request");
  const { descriptor, descriptor_sha256, query } = request;
  const plan = planQuery(query);
  requireQuery(await sha256(new TextEncoder().encode(canonicalJson(descriptor))) === descriptor_sha256, "snapshot_mismatch");
  return { descriptor_sha256, query, plan, snapshot: admitManifest(descriptor) };
}

// Serve the verified bytes to the engine. Nothing here can reach storage.
function respond(files, request) {
  const head = request.method === "HEAD";
  requireQuery(request.url.startsWith(ROOT) && (head || request.method === "GET"), "engine_failed");
  const path = decodeURIComponent(request.url.slice(ROOT.length));
  const reply = (body, status, headers) =>
    Object.defineProperty(new Response(body, { status, headers }), "url", { value: request.url });
  // Admission refuses checkpoints, so the optional pointer to one is always absent.
  if (path === "_delta_log/_last_checkpoint") return reply(null, 404);
  const bytes = files.get(path);
  requireQuery(bytes, "engine_failed");
  const size = bytes.length;
  const headers = { "content-length": String(size), etag: '"pinned"', "last-modified": new Date(0).toUTCString() };
  const range = request.headers.get("range");
  if (head || !range) return reply(head ? null : bytes, 200, headers);
  const match = /^bytes=(\d*)-(\d*)$/.exec(range);
  requireQuery(match && (match[1] || match[2]), "engine_failed");
  const start = match[1] ? Number(match[1]) : Math.max(0, size - Number(match[2]));
  const end = match[1] && match[2] ? Math.min(size, Number(match[2]) + 1) : size;
  requireQuery(start < end, "engine_failed");
  headers["content-range"] = `bytes ${start}-${end - 1}/${size}`;
  headers["content-length"] = String(end - start);
  return reply(bytes.subarray(start, end), 206, headers);
}

// Arrow int64 and scale-zero decimals decode to BigInt, never Number. Text must be selected
// as bytes: the Arrow reader's own decoder drops a leading byte order mark.
function decode(chunks, names) {
  const table = tableFromIPC(chunks, { useBigInt: true, useDecimalInt: true });
  const { fields } = table.schema;
  requireQuery(fields.map(f => f.name).join() === names.join() && fields.every(f => !f.type.scale), "engine_failed");
  const text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
  const columns = names.map(name => Array.from(table.getChild(name), value => value instanceof Uint8Array ? text.decode(value) : value));
  return Array.from({ length: table.numRows }, (_, row) => Object.fromEntries(names.map((name, i) => [name, columns[i][row]])));
}

async function run(body, read) {
  // The instance is obtained first. It sees no data until the snapshot is admitted.
  const { value: engine } = take();
  const { descriptor_sha256, query, plan, snapshot } = await parseRequest(body);
  const { files, maxRows } = await loadSnapshot(snapshot, read, plan.schema);
  plan.admit({ maxRows });
  // The engine might tolerate a transport fault. Never return a result after one.
  let faulted = false;
  engine.connect(async request => {
    try {
      return respond(files, request);
    } catch (error) {
      faulted = true;
      throw error;
    }
  });
  const logs = snapshot.logs.map(({ path, byte_size }) => ({ path, size: byte_size }));
  const chunks = [];
  let engineBytes = 0;
  const receipt = await engine.api.facade_query(ROOT, BigInt(snapshot.version), logs, plan.sql, batch => {
    if ((engineBytes += batch.length) > MAX_ENGINE_BYTES) throw new QueryError("resource_limit");
    chunks.push(batch);
  }).catch(error => {
    requireQuery(engineBytes <= MAX_ENGINE_BYTES, "resource_limit");
    throw error;
  });
  requireQuery(engineBytes <= MAX_ENGINE_BYTES, "resource_limit");
  requireQuery(!faulted && receipt.provider === PROVIDER && receipt.version === snapshot.version, "engine_failed");
  requireSchema(receipt.schema, plan.schema);
  const rows = plan.finish(decode(chunks, plan.engineColumns))
    .map(row => plan.columns.map(({ name, type }) => COLUMN_TYPES[type].encode(row[name])));
  requireQuery(plan.validRows(rows), "engine_failed");
  const reply = { ok: true, descriptor_sha256, query, columns: plan.columns, rows,
    wasm_memory_bytes_at_end: engine.memory.buffer.byteLength };
  requireSendable(reply);
  return reply;
}

export default class QueryWorker extends WorkerEntrypoint {
  // Failures use status 200 because the dispatcher discards other replies, and
  // the type must reach the host's verify callback. No engine text is returned.
  async execute(body, read) {
    try {
      return Response.json(await run(body, read));
    } catch (error) {
      return Response.json({ ok: false, error: error instanceof QueryError ? error.code : "engine_failed" });
    }
  }
}
