// Harness around the actual worker. Both revisions use the same probes.
import init from "/pkg/proof.js";
import "/worker.js";

const read = self.fetch.bind(self);
let remote = [];
let lastSignal;
const observedRead = async (input, init) => {
  lastSignal = init?.signal;
  const response = await read(input, init);
  if (new URL(response.url).origin !== location.origin) {
    const headers = response.headers;
    const entry = {
      url: response.url,
      method: input.method,
      range: input.headers.get("Range"),
      status: response.status,
      length: headers.get("content-length"),
      content_range: headers.get("content-range"),
      etag: headers.get("etag"),
    };
    if (
      input.method === "GET" &&
      response.ok &&
      response.url.includes("/_delta_log/")
    ) {
      const hash = await crypto.subtle.digest(
        "SHA-256",
        await response.clone().arrayBuffer(),
      );
      entry.sha256 = Array.from(new Uint8Array(hash), (b) =>
        b.toString(16).padStart(2, "0"),
      ).join("");
    }
    remote.push(entry);
  }
  return response;
};

self.fetch = observedRead;
const run = self.onmessage;
const send = self.postMessage.bind(self);
let wasm, before, started;
self.onmessage = async (event) => {
  if (event.data.inject) {
    const type = event.data.inject;
    const signal =
      type === "error"
        ? new ErrorEvent(type, {
            message: "synthetic worker error",
            cancelable: true,
          })
        : Object.assign(new Event(type, { cancelable: true }), {
            reason: "synthetic rejection",
          });
    self.dispatchEvent(signal);
    return;
  }
  if (event.data.mode !== "cancel") {
    wasm = await init({ module_or_path: event.data.module });
    remote = [];
    lastSignal = undefined;
    before = wasm.memory.buffer.byteLength;
    started = performance.now();
  }
  await run(event);
};
self.postMessage = (reply, transfers = []) => {
  const bytes = transfers.map((buffer) => buffer.byteLength);
  const boxed = Array.isArray(reply.ipc) ? reply.ipc.length : 0;
  const end = wasm.memory.buffer.byteLength;
  const t = performance.now();
  send(reply, transfers);
  send({
    observation: {
      remote,
      fetch_restored: self.fetch === observedRead,
      fetch_aborted: lastSignal?.aborted,
      wasm_before: before,
      wasm_after: end,
      worker_ms: t - started,
      post_message_ms: performance.now() - t,
      boxed_elements: boxed,
      transferred_bytes: bytes,
      sender_bytes_after_post: transfers.map((b) => b.byteLength),
    },
  });
};
