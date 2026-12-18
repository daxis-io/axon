// The strict-private M3 mode (src/index.private.js). Opt-in, never reachable from the guarded
// hosted entry (src/index.js). The coordinator container's two HTTP endpoints are two FIXED
// virtual hostnames. The container's outbound HTTP to exactly those hosts is intercepted by two
// WorkerEntrypoints that forward to one fixed target each: a `LEAF` service binding, and the
// door's own /native route. No other host is intercepted, nothing here accepts a target from a
// request, and every credential stays the caller's own (the leaf secret header is passed through,
// never injected). Anything missing fails closed with a 503 before any container starts.
import { hostedRefusal, refuse } from "./lib.js";

export const LEAF_HOST = "axon-leaf.internal";
export const NATIVE_HOST = "axon-native.internal";
export const ENDPOINTS = { leaf: `http://${LEAF_HOST}`, native: `http://${NATIVE_HOST}` };

const METHODS = new Set(["GET", "POST"]);
// What the coordinator's executor clients send (scan leaf and native executor): liveness, the
// legacy scan, metrics and the v3 task/count calls.
const PATH = /^\/(?:healthz|scan|v1\/metrics|v3\/[A-Za-z0-9_-]{1,32})$/;

// The hosted authorization plus the private opt-in and the leaf binding.
export function privateRefusal(env) {
  const hosted = hostedRefusal(env);
  if (hosted) return hosted;
  if (env.PRIVATE_M3 !== "1") return refuse(503, "private_not_enabled");
  if (typeof env.LEAF?.fetch !== "function") return refuse(503, "private_binding_missing");
  return null;
}

// null when the intercepted request is one the adapters may forward.
function admit(request, host) {
  const url = new URL(request.url);
  if (url.protocol !== "http:" || url.hostname !== host || url.port !== "" || url.username || url.password) {
    return refuse(403, "private_target_refused");
  }
  if (!METHODS.has(request.method)) return refuse(405, "method_not_allowed", { allow: "GET, POST" });
  if (!PATH.test(url.pathname)) return refuse(404, "not_found");
  return null;
}

// Intercepted request to the leaf host -> the LEAF binding, same method, path, query, headers, body.
export async function relayLeaf(request, env) {
  const refused = admit(request, LEAF_HOST);
  if (refused) return refused;
  const gate = privateRefusal(env);
  if (gate) return gate;
  const url = new URL(request.url);
  return env.LEAF.fetch(new Request(`https://leaf.internal${url.pathname}${url.search}`, request));
}

// Intercepted request to the native host -> the door's /native route (leaf secret, hosted gate,
// NativeExecutor DO: the same function the public-shaped path uses). `route` is routeNative.
export async function relayNative(request, env, route) {
  const refused = admit(request, NATIVE_HOST);
  if (refused) return refused;
  const gate = privateRefusal(env);
  if (gate) return gate;
  const url = new URL(request.url);
  return route(new Request(`https://door.internal/native${url.pathname}${url.search}`, request), env);
}

// Registered before every coordinator start; fails closed when the provider API or either
// entrypoint is absent. Only these two hostnames are intercepted (no wildcard, no HTTPS).
export async function prepareContainer(role, ctx, env) {
  if (role !== "coordinator") return null;
  const gate = privateRefusal(env);
  if (gate) return gate;
  const container = ctx.container;
  const exports = ctx.exports;
  if (typeof container?.interceptOutboundHttp !== "function" || !exports?.LeafOutbound || !exports?.NativeOutbound) {
    return refuse(503, "private_intercept_unavailable");
  }
  await container.interceptOutboundHttp(LEAF_HOST, exports.LeafOutbound);
  await container.interceptOutboundHttp(NATIVE_HOST, exports.NativeOutbound);
  return null;
}
