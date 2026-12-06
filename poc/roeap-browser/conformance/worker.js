// Keep callback bytes even if the registered facade rejects after opening the table.
import init, { facade_query } from "./pkg/proof.js";

self.onmessage = async ({ data }) => {
  const ipc = [];
  const chunks = [];
  let call = "init";
  try {
    await init({ module_or_path: data.module });
    call = "facade_query";
    const result = await facade_query(
      data.url, data.version == null ? undefined : BigInt(data.version),
      data.manifest, data.sql, bytes => {
        chunks.push(bytes.length);
        for (const byte of bytes) ipc.push(byte);
      },
    );
    self.postMessage({ ...result, call, ipc, chunks });
  } catch (error) {
    self.postMessage({ error: String(error), call, ipc, chunks });
  }
};
