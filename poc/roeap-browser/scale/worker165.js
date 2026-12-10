// #165 ordinary facade worker: the retained proof module, unchanged entry point and arguments.
// One worker serves the cold rep and every warm rep of a case, so warm reps reuse the instance.
import init, * as api from "./pkg/proof.js";

let instance;

function hex(buffer) {
  return Array.from(new Uint8Array(buffer), (b) => b.toString(16).padStart(2, "0")).join("");
}

self.onmessage = async ({ data }) => {
  const t = {};
  try {
    if (!instance) {
      t.init0 = performance.now();
      instance = await init({ module_or_path: data.module });
      t.init1 = performance.now();
    }
    const chunks = [];
    t.call0 = performance.now();
    const result = await api.facade_query(
      data.url,
      data.version == null ? undefined : BigInt(data.version),
      data.manifest,
      data.sql,
      (chunk) => {
        if (t.first === undefined) t.first = performance.now();
        chunks.push(new Uint8Array(chunk));
      },
    );
    t.done = performance.now();
    const bytes = new Uint8Array(chunks.reduce((sum, c) => sum + c.length, 0));
    let offset = 0;
    for (const chunk of chunks) {
      bytes.set(chunk, offset);
      offset += chunk.length;
    }
    const digest = hex(await crypto.subtle.digest("SHA-256", bytes));
    await fetch(`/__ipc/${data.run}`, { method: "POST", body: bytes });
    self.postMessage({
      ok: true,
      version: Number(result.version),
      provider: result.provider,
      ipc_sha256: digest,
      ipc_bytes: bytes.length,
      ipc_chunks: chunks.length,
      wasm_memory_bytes: instance.memory.buffer.byteLength,
      time_origin: performance.timeOrigin,
      t,
    });
  } catch (error) {
    self.postMessage({
      ok: false,
      error: String(error),
      wasm_memory_bytes: instance?.memory.buffer.byteLength,
      time_origin: performance.timeOrigin,
      t,
    });
  }
};
