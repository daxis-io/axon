// The private task bridge: how the coordinator Container's HTTP task client reaches the leaf
// Worker (a Service binding) and the native executor (its Durable Object) without any public or
// private-network URL.
//
// Cloudflare Containers can route a Container's outbound HTTP for a chosen virtual hostname to a
// Worker entrypoint (`ctx.container.interceptOutboundHttp(addr, binding)`; docs:
// developers.cloudflare.com/containers/configuration/workers-connections). The coordinator's
// LEAF_ENDPOINTS / NATIVE_ENDPOINTS are then two fixed virtual origins, and nothing else leaves
// through the bridge:
//
//   coordinator ──POST http://axon-leaf.task.internal/{scan,v3/tasks}──▶ TaskBridge{leaf}
//                                                        ──▶ env.LEAF_TASKS (Service binding)
//   coordinator ──POST http://axon-native.task.internal/{scan,v3/tasks}─▶ TaskBridge{native}
//                                                        ──▶ the NativeExecutor Durable Object
//
// Only those two exact hosts, the two task paths and POST are accepted, with a bounded JSON body.
// The bridge adds no credential: the coordinator's `x-leaf-shared-secret` is forwarded unchanged
// (the leaf and the native executor still verify it), the response (status, retry-after, metrics
// header, body) is returned untouched (except that any 3xx is refused as 502 task_redirect: a
// task destination never redirects, and a redirect is never relayed to the coordinator), and the
// hosted gate applies as it does to `/native/*`. It
// is off unless TASK_BRIDGE = "1", and then refuses (503) rather than falling back when its
// bindings are absent. Hostname intercepts only: never interceptAllOutboundHttp.
import { LEAF_HEADER, authorized, readLimited, refuse } from "./lib.js";

export const TASK_BRIDGE_HOSTS = { leaf: "axon-leaf.task.internal", native: "axon-native.task.internal" };
// Plain HTTP (port 80) is what interceptOutboundHttp covers; the traffic never leaves the host.
export const TASK_BRIDGE_ENDPOINTS = {
  leaf: `http://${TASK_BRIDGE_HOSTS.leaf}`,
  native: `http://${TASK_BRIDGE_HOSTS.native}`,
};
// Hostname rules are registered by bare hostname (docs: "my.kv"); `host:port` is the IP-rule form.
export const TASK_BRIDGE_ADDRESSES = { leaf: TASK_BRIDGE_HOSTS.leaf, native: TASK_BRIDGE_HOSTS.native };
export const TASK_PATHS = ["/scan", "/v3/tasks"];
export const MAX_TASK_BYTES = 16 * 1024 * 1024;

export function taskBridgeConfigured(env) {
  return typeof env.LEAF_TASKS?.fetch === "function" && typeof env.NATIVE_EXECUTOR?.get === "function";
}

export async function handleTaskBridge(target, request, env, { gate, native }) {
  if (target !== "leaf" && target !== "native") return refuse(404, "not_found");
  if (env.TASK_BRIDGE !== "1" || !taskBridgeConfigured(env)) return refuse(503, "task_bridge_unconfigured");
  const url = new URL(request.url);
  if (url.protocol !== "http:" || url.hostname !== TASK_BRIDGE_HOSTS[target] || (url.port !== "" && url.port !== "80")
      || url.username || url.password || url.search || url.hash || !TASK_PATHS.includes(url.pathname)) {
    return refuse(404, "not_found");
  }
  if (request.method !== "POST") return refuse(405, "method_not_allowed", { allow: "POST" });
  // Exactly application/json, parameters (charset) allowed; not application/jsonx, not text/*.
  if ((request.headers.get("content-type") ?? "").split(";")[0].trim().toLowerCase() !== "application/json") {
    return refuse(415, "unsupported_media_type");
  }
  const secret = request.headers.get(LEAF_HEADER) ?? "";
  if (!secret) return refuse(401, "unauthorized");
  if (target === "native" && !authorized(request, env.LEAF_SHARED_SECRET, LEAF_HEADER)) {
    return refuse(401, "unauthorized");
  }
  const refused = gate();
  if (refused) return refused;
  const body = await readLimited(request, MAX_TASK_BYTES);
  if (body === null) return refuse(413, "body_too_large");
  // Forward only these two headers (the secret as supplied, never a different one).
  const init = {
    method: "POST",
    headers: { "content-type": "application/json", [LEAF_HEADER]: secret },
    body,
    signal: request.signal,
    redirect: "manual",
  };
  const response = target === "leaf"
    ? await env.LEAF_TASKS.fetch(new Request(`https://leaf.task.internal${url.pathname}`, init))
    : await native(url.pathname, new Request(`https://native.task.internal${url.pathname}`, init));
  return response.status >= 300 && response.status < 400 ? refuse(502, "task_redirect") : response;
}
