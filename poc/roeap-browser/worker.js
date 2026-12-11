import init, * as api from "./pkg/proof.js";

// Check the headers before FetchObjectStore hands the body to the Parquet reader.
function validateRead(request, response, tags) {
  if (!response.ok) return;
  const tag = response.headers.get("etag");
  if (tags.has(request.url) && tags.get(request.url) !== tag) {
    throw new Error("Object ETag changed during query");
  }
  tags.set(request.url, tag);
  const range = request.headers.get("range");
  if (!range) return;
  const requested = /^bytes=(\d*)-(\d*)$/.exec(range);
  const returned = /^bytes (\d+)-(\d+)\/(\d+)$/.exec(
    response.headers.get("content-range"),
  );
  if (response.status !== 206 || !returned || !requested)
    throw new Error("Expected a byte range");
  const start = Number(returned[1]);
  const end = Number(returned[2]);
  const total = Number(returned[3]);
  const [, lo, hi] = requested;
  const first = lo ? Number(lo) : Math.max(0, total - Number(hi));
  const last = lo && hi ? Math.min(Number(hi), total - 1) : total - 1;
  if (
    !Number.isSafeInteger(total) ||
    start !== first ||
    end !== last ||
    start > end ||
    Number(response.headers.get("content-length")) !== end - start + 1
  ) {
    throw new Error("Incomplete byte range");
  }
}

let active;
let unusable = false;
const acceptedIds = new Set();

function retire(event) {
  event.preventDefault();
  unusable = true;
  active?.finish({
    error: String(event.reason ?? event.message),
    unusable: true,
  });
}

self.addEventListener("error", retire);
self.addEventListener("unhandledrejection", retire);

self.onmessage = async ({ data }) => {
  const { id } = data;
  if (data.mode === "cancel") {
    if (id != null && active?.id === id) active.controller.abort();
    return;
  }
  // Rejected commands have no terminal id, including duplicates of the active id.
  let rejected;
  if (unusable) rejected = "unusable";
  else if (id != null && (typeof id !== "string" || !id.length))
    rejected = "invalid-id";
  else if (acceptedIds.has(id)) rejected = "id-reused";
  else if (active) rejected = "busy";
  if (rejected) {
    self.postMessage({
      rejected,
      requestedId: id,
      error: "Command rejected: " + rejected,
      unusable,
    });
    return;
  }
  if (id != null) acceptedIds.add(id);
  const controller = new AbortController();
  const fetch = self.fetch;
  let rustCall, readError;
  function finish(reply, transfers = []) {
    if (active?.finish !== finish) return;
    active = undefined;
    self.fetch = fetch;
    controller.abort();
    try {
      self.postMessage({ id, ...reply }, transfers);
    } catch (error) {
      self.postMessage({ id, error: String(error), rust_call: rustCall });
    }
  }
  active = { id, controller, finish };
  try {
    const { mode, url, version, manifest, sql } = data;
    const tags = new Map();
    self.fetch = async (input, init) => {
      const request = new Request(input, init);
      const signal = AbortSignal.any([request.signal, controller.signal]);
      const response = await fetch.call(self, request, { signal });
      if (id != null) {
        try {
          validateRead(request, response, tags);
        } catch (error) {
          // reqwest erases the fetch rejection message on WASM.
          readError ??= error;
          throw error;
        }
      }
      return response;
    };
    const wasm = await init({ module_or_path: data.module });
    controller.signal.throwIfAborted();
    rustCall = mode === "stock" ? "WasmDeltaTable.open" : "facade_query";
    if (mode === "bare") {
      rustCall = "facade_version";
      const actual = await api.facade_version(url, BigInt(version));
      controller.signal.throwIfAborted();
      finish({ version: Number(actual) });
      return;
    }
    const chunks = [];
    const buffers = new Set();
    const batch = (chunk) => {
      controller.signal.throwIfAborted();
      if (id != null) {
        if (
          !(chunk.buffer instanceof ArrayBuffer) ||
          chunk.byteLength !== chunk.buffer.byteLength ||
          chunk.buffer === wasm.memory?.buffer ||
          buffers.has(chunk.buffer)
        ) {
          chunk = new Uint8Array(chunk);
        }
        buffers.add(chunk.buffer);
      }
      chunks.push(chunk);
    };
    let actual, provider, schema;
    if (mode === "registered") {
      const result = await api.facade_query(
        url,
        version == null ? undefined : BigInt(version),
        manifest,
        sql,
        batch,
      );
      ({ version: actual, provider, schema } = result);
    } else {
      const table = await api.WasmDeltaTable.open(url, {
        manifest,
        ...(version == null ? {} : { version }),
      });
      try {
        controller.signal.throwIfAborted();
        actual = Number(table.version());
        schema = JSON.parse(table.schemaJson());
        rustCall = "WasmDeltaTable.query";
        await table.query(sql.replace(/\bfixture\b/, "delta"), batch);
      } finally {
        table.free();
      }
    }
    controller.signal.throwIfAborted();
    if (readError) throw readError;
    const receipt = { version: Number(actual), provider, schema };
    if (id != null) {
      finish({ ...receipt, chunks }, [...buffers]);
      return;
    }
    const bytes = new Uint8Array(
      chunks.reduce((sum, chunk) => sum + chunk.length, 0),
    );
    let offset = 0;
    for (const chunk of chunks) {
      bytes.set(chunk, offset);
      offset += chunk.length;
    }
    finish({ ...receipt, ipc: Array.from(bytes) });
  } catch (error) {
    if (error instanceof WebAssembly.RuntimeError) unusable = true;
    finish({
      error: String(readError ?? error),
      rust_call: rustCall,
      cancelled: controller.signal.aborted,
      unusable,
    });
  }
};
