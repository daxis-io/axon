const TARGET = "http://axon-count-dispatch.invalid/v3/count";
const EXPECTED_BODY = '{"error":"not_found"}';
const DEADLINE_MS = 3_000;
const encoder = new TextEncoder();

function reply(status, error) {
  return Response.json({ error }, { status, headers: { "cache-control": "no-store" } });
}

async function dispatch(binding, signal) {
  const response = await binding.fetch(TARGET, { method: "GET", redirect: "manual", signal });
  if (response.status !== 404 || !response.body ||
      response.headers.get("content-type")?.split(";")[0].trim().toLowerCase() !== "application/json") {
    return reply(502, "unexpected_dispatch_response");
  }

  // Match the pinned handler's bytes without buffering an arbitrary reply.
  let offset = 0;
  for await (const chunk of response.body) {
    for (const byte of chunk) {
      if (byte !== EXPECTED_BODY.charCodeAt(offset++)) {
        return reply(502, "unexpected_dispatch_response");
      }
    }
  }
  return offset === EXPECTED_BODY.length
    ? reply(404, "not_found")
    : reply(502, "unexpected_dispatch_response");
}

export default {
  async fetch(request, env) {
    const secret = env.COUNT_TRANSPORT_CAPABILITY;
    const bearer = request.headers.get("authorization");
    if (typeof secret !== "string" || secret.length !== 64 || !/^[0-9a-f]{64}$/.test(secret) ||
        !/^Bearer [0-9a-f]{64}$/.test(bearer ?? "") ||
        !crypto.subtle.timingSafeEqual(encoder.encode(secret), encoder.encode(bearer.slice(7)))) {
      return reply(401, "unauthorized");
    }

    const url = new URL(request.url);
    if (url.protocol !== "http:" || url.hostname !== "127.0.0.1" ||
        url.href !== `${url.origin}/v3/count`) {
      return reply(404, "unknown_operation");
    }
    if (request.method !== "GET") return reply(405, "method_not_allowed");
    if (request.body || request.headers.has("transfer-encoding") ||
        ![null, "0"].includes(request.headers.get("content-length"))) {
      return reply(400, "unexpected_body");
    }

    const controller = new AbortController();
    let timer;
    try {
      return await Promise.race([
        dispatch(env.COUNT_DISPATCH, controller.signal),
        new Promise(resolve => {
          timer = setTimeout(() => resolve(reply(504, "dispatch_deadline")), DEADLINE_MS);
        }),
      ]);
    } catch {
      return reply(502, "dispatch_failed");
    } finally {
      clearTimeout(timer);
      controller.abort();
    }
  },
};
