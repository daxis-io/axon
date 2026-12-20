// Local qualification bridge. Only binding and the fixed STOP read can reach the named Store.
const PATH = "/v1/count-store";
const STOP = "_ops/stop.json";
const DIGEST = /^[0-9a-f]{64}$/;
const BINDING = '{"op":"binding"}';
const GET_STOP = [
  '{"args":{"key":"_ops/stop.json"},"op":"get"}',
  '{"op":"get","args":{"key":"_ops/stop.json"}}',
];
const headers = { "cache-control": "no-store" };
const refuse = status => new Response(null, { status, headers });

async function operation(request) {
  const reader = request.body?.getReader();
  if (!reader) return null;
  const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
  let size = 0;
  let body = "";
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) return body + decoder.decode();
      size += value.byteLength;
      if (size > GET_STOP[0].length) return null;
      body += decoder.decode(value, { stream: true });
    }
  } finally {
    void reader.cancel().catch(() => {});
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (request.method !== "POST" || url.pathname !== PATH || url.search) return refuse(404);
    const root = request.headers.get("x-axon-count-root");
    const execution = request.headers.get("x-axon-count-execution");
    const owner = request.headers.get("x-axon-count-owner");
    if (!root || root.length >= 512 || !DIGEST.test(execution) || !DIGEST.test(owner)) return refuse(400);

    const store = env.COUNT_COORDINATOR_STORE;
    try {
      const body = await operation(request);
      if (body !== BINDING && !GET_STOP.includes(body)) return refuse(400);
      const binding = await store.binding();
      if (binding.status !== "bound" || binding.role !== "coordinator" ||
          binding.root !== root || binding.execution_id !== execution) return refuse(503);
      if (body === BINDING) return Response.json(binding, { headers });
      // Absence still proves that the named Store accepts this owner-scoped key.
      const reservation = await store.head({ key: `_ops/count-admission-v1/${owner}/${execution}` });
      if (reservation.status !== "absent" && reservation.status !== "ok") return refuse(503);
      const stop = await store.get({ key: STOP });
      if (stop.status !== "ok") return Response.json(stop, { headers });
      const { body: bytes, ...metadata } = stop;
      const bodyHex = Array.from(bytes, byte => byte.toString(16).padStart(2, "0")).join("");
      return Response.json({ ...metadata, body: bodyHex }, { headers });
    } catch {
      return refuse(503);
    }
  },
};
