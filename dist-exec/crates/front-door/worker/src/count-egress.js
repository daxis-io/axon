import { WorkerEntrypoint } from "cloudflare:workers";

const HOST = "axon-count-dispatch.invalid";
const TARGET = `http://${HOST}/v3/count`;
const MAX_BODY = 1024 * 1024;
const MAX_REPLY = 64 * 1024;
// The receiver caps COUNT at 10s. Allow for clock skew across the Container boundary.
const MAX_DEADLINE_LEAD_MS = 30_000;
const SIGNATURE = "x-axon-count-signature-v1";
const PROFILE = "x-axon-count-profile-sha256";
const ALLOWANCE = "x-axon-count-read-bytes";

const reject = (status, error) => Response.json({ error }, {
  status, headers: { "cache-control": "no-store" },
});
const digest = (value) => value?.length === 64 && /^[0-9a-f]{64}$/.test(value);
const positive = (value) => Number.isSafeInteger(value) && value > 0;

async function readBounded(message, limit) {
  if (Number(message.headers.get("content-length")) > limit) return null;
  const chunks = [];
  let size = 0;
  for await (const chunk of message.body ?? []) {
    size += chunk.byteLength;
    if (size > limit) return null;
    chunks.push(chunk);
  }
  const bytes = new Uint8Array(size);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return bytes;
}

function configured(env) {
  return env.COUNT_STAGING_ENABLED === "1" && typeof env.COUNT_DISPATCH?.fetch === "function";
}

// Call from the opted-in receiver's Durable Object, before its first start.
export async function startCountContainer(ctx, env, receiverEnv) {
  if (typeof ctx?.blockConcurrencyWhile !== "function") {
    throw new Error("COUNT Container egress is unavailable");
  }
  const started = await ctx.blockConcurrencyWhile(async () => {
    try {
      const container = ctx.container;
      const handler = ctx.exports?.CountEgress;
      const image = container?.images?.base;
      const canStart = () => configured(env) && container?.running === false &&
        typeof container.interceptOutboundHttp === "function" && typeof container.start === "function";
      if (typeof handler?.fetch !== "function" || !image || !canStart()) return false;

      await container.interceptOutboundHttp(HOST, handler);
      if (!canStart()) return false;
      container.start({
        image, enableInternet: false, env: { ...receiverEnv, COUNT_STAGING_ENABLED: "1" },
      });
      return true;
    } catch {
      // Report startup failure outside the DO gate so a rejected intercept cannot reset the object.
      return false;
    }
  });
  if (!started) throw new Error("COUNT Container egress is unavailable");
}

export class CountEgress extends WorkerEntrypoint {
  async fetch(request) {
    if (request.method !== "POST" || request.url !== TARGET) {
      return reject(404, "not_found");
    }
    if (!configured(this.env)) return reject(503, "count_transport_unavailable");

    const signature = request.headers.get(SIGNATURE);
    const profile = request.headers.get(PROFILE);
    const allowance = request.headers.get(ALLOWANCE);
    if (!digest(signature) || !digest(profile) || !positive(Number(allowance)) ||
        String(Number(allowance)) !== allowance) {
      return reject(401, "unauthorized");
    }

    let body;
    let task;
    try {
      body = await readBounded(request, MAX_BODY);
      if (!body) return reject(413, "body_too_large");
      task = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(body));
    } catch {
      return reject(400, "invalid_task_json");
    }
    const deadline = task?.deadline_at_ms;
    if (task?.contract_version !== 3 || !digest(task?.identity?.execution_id) || !positive(deadline)) {
      return reject(400, "invalid_count_dispatch");
    }

    const controller = new AbortController();
    const remaining = deadline - Date.now();
    if (remaining <= 0) return reject(408, "count_expired");
    if (remaining > MAX_DEADLINE_LEAD_MS) return reject(400, "invalid_count_dispatch");
    let timer;
    try {
      const expired = new Promise((resolve) => {
        timer = setTimeout(() => {
          resolve(reject(408, "count_expired"));
          controller.abort();
        }, remaining);
      });
      const reply = await Promise.race([
        expired,
        dispatch(this.env.COUNT_DISPATCH, body, signature, profile, allowance, controller.signal),
      ]);
      return Date.now() >= deadline ? reject(408, "count_expired") : reply;
    } catch {
      return reject(502, "count_transport_failed");
    } finally {
      clearTimeout(timer);
    }
  }
}

async function dispatch(binding, body, signature, profile, allowance, signal) {
  const reply = await binding.fetch(TARGET, {
    method: "POST",
    redirect: "manual",
    headers: {
      "content-type": "application/json",
      [SIGNATURE]: signature,
      [PROFILE]: profile,
      [ALLOWANCE]: allowance,
    },
    body,
    signal,
  });
  if (reply.status !== 200 && (reply.status < 400 || reply.status >= 600)) {
    return reject(502, "count_transport_failed");
  }
  const bytes = await readBounded(reply, MAX_REPLY);
  if (!bytes) return reject(502, "count_transport_failed");
  const headers = new Headers({ "content-type": "application/json", "cache-control": "no-store" });
  for (const [name, max] of [["x-axon-export-metrics", 4096], ["retry-after", 10]]) {
    const value = reply.headers.get(name);
    if (value && value.length <= max) headers.set(name, value);
  }
  return new Response(bytes, { status: reply.status, headers });
}

export default { fetch: () => reject(404, "not_found") };
