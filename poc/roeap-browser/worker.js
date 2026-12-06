import init, * as api from "./pkg/proof.js";

self.addEventListener("unhandledrejection", (event) => {
  self.postMessage({ error: String(event.reason) });
});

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
self.onmessage = async ({ data }) => {
  const { id } = data;
  if (data.mode === "cancel") {
    if (id != null && active?.id === id) active.controller.abort();
    return;
  }
  if (active) {
    self.postMessage({ id, error: "Worker already has an active query" });
    return;
  }
  const controller = new AbortController();
  active = { id, controller };
  const fetch = self.fetch;
  let rustCall, readError;
  try {
    await init({ module_or_path: data.module });
    const { mode, url, version, manifest, sql } = data;
    // The retained FetchObjectStore creates its own Request and abort signal.
    if (id != null) {
      const tags = new Map();
      self.fetch = async (input, init) => {
        const request = new Request(input, init);
        const signal = AbortSignal.any([request.signal, controller.signal]);
        const response = await fetch.call(self, request, { signal });
        try {
          validateRead(request, response, tags);
        } catch (error) {
          // reqwest erases the fetch rejection message on WASM.
          readError ??= error;
          throw error;
        }
        return response;
      };
    }
    controller.signal.throwIfAborted();
    rustCall = mode === "stock" ? "WasmDeltaTable.open" : "facade_query";
    if (mode === "bare") {
      rustCall = "facade_version";
      const actual = await api.facade_version(url, BigInt(version));
      self.postMessage({ id, version: Number(actual) });
      return;
    }
    const chunks = [];
    const batch = (chunk) => chunks.push(chunk);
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
    const receipt = { id, version: Number(actual), provider, schema };
    if (id != null) {
      self.postMessage(
        { ...receipt, chunks },
        chunks.map((chunk) => chunk.buffer),
      );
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
    self.postMessage({ ...receipt, ipc: Array.from(bytes) });
  } catch (error) {
    self.postMessage({
      id,
      error: String(readError ?? error),
      rust_call: rustCall,
      cancelled: controller.signal.aborted,
    });
  } finally {
    controller.abort();
    self.fetch = fetch;
    active = undefined;
  }
};
