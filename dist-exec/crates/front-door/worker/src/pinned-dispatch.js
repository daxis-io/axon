// Private service bindings only. The host supplies authenticated scope, a deadline
// signal and pin-specific validation. No grant, stub or bytes survive this call.
import { encodePinnedPayload, MAX_ENVELOPE, PINNED_BINARY } from "./pinned-payload.js";

async function collect(response) {
  if (response.status !== 200 || !response.body) {
    await response.body?.cancel().catch(() => {});
    throw new Error("pinned execution failed");
  }
  const reader = response.body.getReader();
  const decoder = new TextDecoder("utf-8", { fatal: true });
  let text = "";
  let size = 0;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      size += value.byteLength;
      if (size > MAX_ENVELOPE) throw new Error("pinned result exceeds limit");
      text += decoder.decode(value, { stream: true });
    }
    return JSON.parse(text + decoder.decode());
  } catch (error) {
    await reader.cancel().catch(() => {});
    throw error;
  } finally {
    reader.releaseLock();
  }
}

// Run once per admitted query. The body is delayed so that executor startup
// can overlap snapshot verification and authorized, bounded input staging.
export async function dispatchPinnedRead({
  catalog, catalogName, executor, signal, begin, prepare, verify, finish, binary = false,
}) {
  if (typeof binary !== "boolean" || !signal || typeof catalogName !== "string" || !catalogName) {
    throw new TypeError("missing pinned dispatch scope or cancellation signal");
  }
  signal.throwIfAborted();
  const stub = catalog.getByName(catalogName);
  const controller = new AbortController();
  const stop = controller.signal;
  let sink;
  const cancel = () => controller.abort(signal.reason);
  signal.addEventListener("abort", cancel, { once: true });
  const aborted = new Promise((_, reject) => {
    stop.addEventListener("abort", () => reject(stop.reason), { once: true });
  });

  async function execute() {
    const grant = await begin(stub, stop);
    stop.throwIfAborted();
    if (!grant || grant.ok !== true) throw new Error("catalog admission denied");

    const body = new ReadableStream({ start(stream) { sink = stream; } });
    const result = executor.fetch("https://axon.internal/pipeline", {
      method: "POST", redirect: "manual", signal: stop, body,
      headers: { "content-type": binary ? PINNED_BINARY : "application/json" },
    }).then(response => {
      if (sink) {
        response.body?.cancel().catch(() => {});
        throw new Error("executor returned before pin delivery");
      }
      return collect(response);
    });
    const deliver = async () => {
      const payload = await prepare(grant, stop);
      stop.throwIfAborted();
      const bytes = binary ? encodePinnedPayload(payload) : new TextEncoder().encode(JSON.stringify(payload));
      if (!bytes.length || bytes.length > MAX_ENVELOPE) throw new Error("invalid pinned envelope");
      sink.enqueue(bytes);
      sink.close();
      sink = undefined;
    };
    const [value] = await Promise.all([result, deliver()]);
    stop.throwIfAborted();
    const checked = await verify(value, grant, stop);
    if (checked?.ok !== true) throw new Error("invalid pinned result");
    stop.throwIfAborted();
    if (await finish(stub, grant, stop) !== true) throw new Error("catalog disclosure denied");
    stop.throwIfAborted();
    return checked.value;
  }

  try {
    return await Promise.race([execute(), aborted]);
  } finally {
    signal.removeEventListener("abort", cancel);
    controller.abort();
    sink?.error(stop.reason);
  }
}
