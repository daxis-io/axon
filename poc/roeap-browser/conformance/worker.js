// Keep callback bytes even if the registered facade rejects after opening the table.
import init, { facade_query } from "./pkg/proof.js";

self.onmessage = async ({ data }) => {
  const ipc = [];
  const chunks = [];
  try {
    await init({ module_or_path: data.module });
    const result = await facade_query(
      data.url, data.version == null ? undefined : BigInt(data.version),
      data.manifest, data.sql, bytes => {
        chunks.push(bytes.length);
        for (const byte of bytes) ipc.push(byte);
      },
    );
    self.postMessage({ ...result, ipc, chunks });
  } catch (error) {
    self.postMessage({ error: String(error), ipc, chunks });
  }
};
