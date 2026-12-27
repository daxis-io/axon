import { WorkerEntrypoint } from "cloudflare:workers";
import { snapshotAuthorityReceiverEnv } from "./count-authority-env.js";

const HOST = "axon-count-dispatch.invalid";
const TARGET = `http://${HOST}/v3/count`;
const ADMIT = `http://${HOST}/v1/count-admit`;
const BIND = `http://${HOST}/v1/count-bind`;
const MAX_OPERATION = 4096;
const GRANT_HEADERS = ["x-axon-count-epoch", "x-axon-count-generation"];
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
const decimal = (value) => positive(Number(value)) && String(Number(value)) === value;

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

function countAuthorityMode(env) {
  const mode = env.COUNT_AUTHORITY_ADMISSION;
  if (mode === undefined || mode === "0") return false;
  if (mode === "1" && env.CONTROL === undefined &&
      typeof env.COUNT_ADMISSION_AUTHORITY?.admit === "function" &&
      typeof env.COUNT_ADMISSION_AUTHORITY?.bindDispatch === "function") return true;
  throw new Error("COUNT admission authority is unavailable");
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
      const authority = countAuthorityMode(env);
      const coordinator = env.COUNT_ADMISSION_AUTHORITY;
      const inputs = authority ? snapshotAuthorityReceiverEnv(receiverEnv) : receiverEnv;
      const canStart = () => configured(env) && countAuthorityMode(env) === authority &&
        env.COUNT_ADMISSION_AUTHORITY === coordinator && container?.running === false &&
        typeof container.interceptOutboundHttp === "function" && typeof container.start === "function";
      if (receiverEnv?.COUNT_AUTHORITY_ADMISSION !== undefined) return false;
      if (typeof handler?.fetch !== "function" || !image || !canStart()) return false;

      await container.interceptOutboundHttp(HOST, handler);
      if (!canStart()) return false;
      container.start({
        image, enableInternet: false, env: { ...inputs, COUNT_STAGING_ENABLED: "1",
          ...(authority && { COUNT_AUTHORITY_ADMISSION: "1" }) },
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
    const admit = request.url === ADMIT;
    const operation = admit || request.url === BIND;
    if (request.method !== "POST" || (!operation && request.url !== TARGET)) {
      return reject(404, "not_found");
    }
    let authority;
    try { authority = countAuthorityMode(this.env); }
    catch { return reject(503, "count_transport_unavailable"); }
    if (operation && !authority) return reject(404, "not_found");
    if (!configured(this.env)) return reject(503, "count_transport_unavailable");

    const headers = new Headers({ "content-type": "application/json" });
    if (!operation) {
      const signature = request.headers.get(SIGNATURE);
      const profile = request.headers.get(PROFILE);
      const allowance = request.headers.get(ALLOWANCE);
      const grant = GRANT_HEADERS.map(name => request.headers.get(name));
      if (!digest(signature) || !digest(profile) || !decimal(allowance) ||
          (authority && !grant.every(decimal))) {
        return reject(401, "unauthorized");
      }
      headers.set(SIGNATURE, signature);
      headers.set(PROFILE, profile);
      headers.set(ALLOWANCE, allowance);
      if (authority) GRANT_HEADERS.forEach((name, i) => headers.set(name, grant[i]));
    }

    let body;
    let task;
    try {
      body = await readBounded(request, operation ? MAX_OPERATION : MAX_BODY);
      if (!body) return reject(413, "body_too_large");
      task = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(body));
    } catch {
      return reject(400, "invalid_task_json");
    }
    const deadline = admit ? task?.budget?.deadline_at_ms : task?.deadline_at_ms;
    if (!positive(deadline) ||
        (!operation && (task?.contract_version !== 3 || !digest(task?.identity?.execution_id)))) {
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
        operation
          ? relayOperation(this.env.COUNT_ADMISSION_AUTHORITY, admit, task)
          : dispatch(this.env.COUNT_DISPATCH, body, headers, controller.signal),
      ]);
      return Date.now() >= deadline ? reject(408, "count_expired") : reply;
    } catch {
      return reject(502, "count_transport_failed");
    } finally {
      clearTimeout(timer);
    }
  }
}

async function relayOperation(authority, admit, request) {
  const reply = await (admit ? authority.admit(request) : authority.bindDispatch(request));
  const wire = JSON.stringify(reply);
  if (!wire || new TextEncoder().encode(wire).byteLength > 1024) {
    return reject(502, "count_transport_failed");
  }
  return new Response(wire, {
    headers: { "content-type": "application/json", "cache-control": "no-store" },
  });
}

async function dispatch(binding, body, headers, signal) {
  const reply = await binding.fetch(TARGET, {
    method: "POST", redirect: "manual", headers, body, signal,
  });
  if (reply.status !== 200 && (reply.status < 400 || reply.status >= 600)) {
    return reject(502, "count_transport_failed");
  }
  const bytes = await readBounded(reply, MAX_REPLY);
  if (!bytes) return reject(502, "count_transport_failed");
  const replyHeaders = new Headers({ "content-type": "application/json", "cache-control": "no-store" });
  for (const [name, max] of [["x-axon-export-metrics", 4096], ["retry-after", 10]]) {
    const value = reply.headers.get(name);
    if (value && value.length <= max) replyHeaders.set(name, value);
  }
  return new Response(bytes, { status: reply.status, headers: replyHeaders });
}

export default { fetch: () => reject(404, "not_found") };
