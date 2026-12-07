import init, * as api from "./pkg/proof.js";

self.addEventListener("unhandledrejection", (event) => {
  self.postMessage({ error: String(event.reason) });
});

self.onmessage = async ({ data }) => {
  let rustCall;
  try {
    await init({ module_or_path: data.module });
    const { mode, url, version, manifest, sql } = data;
    rustCall = mode === "stock" ? "WasmDeltaTable.open" : "facade_query";
    if (mode === "bare") {
      rustCall = "facade_version";
      const actual = await api.facade_version(url, BigInt(version));
      self.postMessage({ version: Number(actual) });
      return;
    }
    const chunks = [];
    const batch = (chunk) => chunks.push(new Uint8Array(chunk));
    let actual, provider, schema;
    if (mode === "registered") {
      const result = await api.facade_query(url, version == null ? undefined : BigInt(version), manifest, sql, batch);
      ({ version: actual, provider, schema } = result);
    } else {
      const table = await api.WasmDeltaTable.open(url, { manifest, ...(version == null ? {} : { version }) });
      try {
        actual = Number(table.version());
        schema = JSON.parse(table.schemaJson());
        rustCall = "WasmDeltaTable.query";
        await table.query(sql.replace(/\bfixture\b/, "delta"), batch);
      } finally {
        table.free();
      }
    }
    const bytes = new Uint8Array(chunks.reduce((sum, chunk) => sum + chunk.length, 0));
    let offset = 0;
    for (const chunk of chunks) {
      bytes.set(chunk, offset);
      offset += chunk.length;
    }
    self.postMessage({ version: Number(actual), provider, schema, ipc: Array.from(bytes) });
  } catch (error) {
    self.postMessage({ error: String(error), rust_call: rustCall });
  }
};
