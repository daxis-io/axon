// The strict-private M3 mode (src/index.private.js). Opt-in, never reachable from the guarded
// hosted entry (src/index.js). The coordinator container's two HTTP endpoints are two FIXED
// virtual hostnames. The container's outbound HTTP to exactly those hosts is intercepted by two
// WorkerEntrypoints that forward to one fixed target each: a `LEAF` service binding, and the
// door's own /native route. No other host is intercepted, nothing here accepts a target from a
// request, and every credential stays the caller's own (the leaf secret header is passed through,
// never injected). Anything missing fails closed with a 503 before any container starts.
import { LEAF_HEADER, authorized, hostedRefusal, readLimited, refuse } from "./lib.js";

export const LEAF_HOST = "axon-leaf.internal";
export const NATIVE_HOST = "axon-native.internal";
export const ENDPOINTS = { leaf: `http://${LEAF_HOST}`, native: `http://${NATIVE_HOST}` };
const MAX_TASK_BYTES = 16 * 1024 * 1024;

// Exactly what the coordinator's executor client sends (leaf-client: `POST {base}/scan`,
// `POST {base}/v3/tasks`, and `POST {base}/v3/count` for the private COUNT leaf only), plus the
// native executor's own liveness, answered by this Worker. No other method+path pair is relayed.
const LEAF_ROUTES = new Set(["POST /scan", "POST /v3/tasks", "POST /v3/count"]);
const NATIVE_ROUTES = new Set(["POST /scan", "POST /v3/tasks"]);

// The tier/catalog and capacity contracts the hosted native startup enforces (tests/hosted_env):
// a tier prefix under a bucket (never the root) that holds every catalog table, a prefix-shaped
// exchange root, and positive integer capacity settings.
// Canonical ASCII decimal only (no sign, whitespace, exponent, fraction or leading zero), in range.
function positive(value, fallback, max, min = 1) {
  const text = value ?? fallback;
  if (typeof text !== "string" || !/^(?:0|[1-9][0-9]{0,5})$/.test(text)) return false;
  const n = Number(text);
  return n >= min && n <= max;
}

function misconfigured(env) {
  const prefix = env.TABLE_URI_PREFIX;
  const rooted = typeof prefix === "string" && /^(?:s3|r2):\/\/[^/]+\/[^/]+(?:\/[^/]+)*\/$/.test(prefix);
  const entries = (env.TABLES_CATALOG ?? "").split(",").map((e) => e.split("=")[1]);
  const catalog = entries.length > 0 && entries.every((uri) => typeof uri === "string" && rooted && uri.startsWith(prefix));
  const output = typeof env.OUTPUT_URI_PREFIX === "string" && /^(?:s3|r2):\/\/[^/]+\/(?:[^/]+\/)*$/.test(env.OUTPUT_URI_PREFIX);
  const capacity = positive(env.NATIVE_INSTANCES, "1", 16)
    && positive(env.NATIVE_MAX_CONCURRENT_SCANS, "2", 64)
    && positive(env.NATIVE_MAX_QUEUED_TASKS, "4", 1024, 0);
  return !(catalog && output && capacity);
}

// The hosted authorization plus the private opt-in, the leaf binding and the tier/capacity contract.
export function privateRefusal(env) {
  const hosted = hostedRefusal(env);
  if (hosted) return hosted;
  if (env.PRIVATE_M3 !== "1") return refuse(503, "private_not_enabled");
  if (typeof env.LEAF?.fetch !== "function") return refuse(503, "private_binding_missing");
  if (misconfigured(env)) return refuse(503, "private_configuration_invalid");
  return null;
}

// null when the intercepted request is one the target's table lists; checked before any binding.
function admit(request, host, routes) {
  const url = new URL(request.url);
  if (url.protocol !== "http:" || url.hostname !== host || url.port !== "" || url.username || url.password) {
    return refuse(403, "private_target_refused");
  }
  if (!routes.has(`${request.method} ${url.pathname}`)) {
    const known = [...routes].some((r) => r.endsWith(` ${url.pathname}`)) || (host === NATIVE_HOST && url.pathname === "/healthz");
    return known ? refuse(405, "method_not_allowed", { allow: host === NATIVE_HOST && url.pathname === "/healthz" ? "GET" : "POST" }) : refuse(404, "not_found");
  }
  return null;
}

async function relayTask(request, url, send) {
  if (url.search || url.hash) return refuse(404, "not_found");
  const mediaType = request.headers.get("content-type")?.split(";")[0].trim().toLowerCase();
  if (mediaType !== "application/json") return refuse(415, "unsupported_media_type");
  const body = await readLimited(request, MAX_TASK_BYTES);
  if (body === null) return refuse(413, "body_too_large");
  return rejectTaskRedirect(await send(new Request(url, {
    method: "POST",
    headers: { "content-type": "application/json", [LEAF_HEADER]: request.headers.get(LEAF_HEADER) },
    body,
    signal: request.signal,
    redirect: "manual",
  })));
}

function rejectTaskRedirect(response) {
  if (response.status < 300 || response.status >= 400) return response;
  response.body?.cancel().catch(() => {});
  return refuse(502, "task_redirect");
}

// COUNT keeps its existing wire contract. Scan/task requests use the bounded JSON relay.
export async function relayLeaf(request, env) {
  const refused = admit(request, LEAF_HOST, LEAF_ROUTES);
  if (refused) return refused;
  const gate = privateRefusal(env);
  if (gate) return gate;
  const url = new URL(request.url);
  if (url.pathname === "/v3/count") {
    const forwarded = new Request(`https://leaf.internal${url.pathname}${url.search}`, request);
    return rejectTaskRedirect(await env.LEAF.fetch(forwarded, { redirect: "manual" }));
  }
  if (!authorized(request, env.LEAF_SHARED_SECRET, LEAF_HEADER)) return refuse(401, "unauthorized");
  const destination = new URL(`https://leaf.internal${url.pathname}${url.search}${url.hash}`);
  return relayTask(request, destination, (forwarded) => env.LEAF.fetch(forwarded));
}

// Intercepted request to the native host -> the door's /native route (leaf secret, hosted gate,
// NativeExecutor DO: the same function the public-shaped path uses). `route` is routeNative.
// `GET /healthz` stays at the Worker (after the leaf secret and the private gate): no DO, no container.
export async function relayNative(request, env, route) {
  const url = new URL(request.url);
  const health = request.method === "GET" && url.pathname === "/healthz";
  const refused = admit(request, NATIVE_HOST, health ? new Set(["GET /healthz"]) : NATIVE_ROUTES);
  if (refused) return refused;
  if (health && !authorized(request, env.LEAF_SHARED_SECRET, LEAF_HEADER)) return refuse(401, "unauthorized");
  const gate = privateRefusal(env);
  if (gate) return gate;
  if (health) return new Response("ok");
  if (!authorized(request, env.LEAF_SHARED_SECRET, LEAF_HEADER)) return refuse(401, "unauthorized");
  const destination = new URL(`https://door.internal/native${url.pathname}${url.search}${url.hash}`);
  return relayTask(request, destination, (forwarded) => route(forwarded, env));
}

export function coordinatorInterceptRefusal(ctx, env) {
  if (typeof ctx.container?.interceptOutboundHttp !== "function" || !ctx.exports?.LeafOutbound || !ctx.exports?.NativeOutbound
      || typeof env.NATIVE_EXECUTOR?.idFromName !== "function" || typeof env.NATIVE_EXECUTOR?.get !== "function") {
    return refuse(503, "private_intercept_unavailable");
  }
  return null;
}

// Registered before every coordinator start; fails closed when the provider API or either
// entrypoint is absent. Only these two hostnames are intercepted (no wildcard, no HTTPS).
export async function prepareContainer(role, ctx, env) {
  if (role !== "coordinator") return null;
  const gate = privateRefusal(env) ?? coordinatorInterceptRefusal(ctx, env);
  if (gate) return gate;
  const container = ctx.container;
  const exports = ctx.exports;
  try {
    await container.interceptOutboundHttp(LEAF_HOST, exports.LeafOutbound);
    await container.interceptOutboundHttp(NATIVE_HOST, exports.NativeOutbound);
  } catch {
    // Partial registration never starts a container; a retry registers both again (replacing).
    return refuse(503, "private_intercept_failed", { "retry-after": "5" });
  }
  return null;
}
