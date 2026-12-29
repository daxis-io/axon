// The deployment configures credentials and reservations. Tenant ID, quota
// and fan-out are never taken from a caller-provided identity header. Repeat
// these checks at each Worker hop, including before any receipt lookup.
import { COORDINATOR_HEADER, authorized, secretEquals, validExecutionId } from "./lib.js";

function policies(env) {
  const raw = env.AXON_TENANTS;
  if (typeof raw !== "string" || new TextEncoder().encode(raw).length > 65536 ||
      !env.COORDINATOR_SECRET || !env.LEAF_SHARED_SECRET) return null;
  let entries;
  try {
    entries = JSON.parse(raw);
  } catch {
    return null;
  }
  if (!Array.isArray(entries) || !entries.length || entries.length > 256) return null;
  const ids = new Set();
  const secrets = new Set([env.COORDINATOR_SECRET, env.LEAF_SHARED_SECRET]);
  const positive = (n) => Number.isSafeInteger(n) && n > 0;
  let outstanding = 0, slots = 0;
  for (const entry of entries) {
    if (!entry || typeof entry.id !== "string" || !/^[A-Za-z0-9-]{1,32}$/.test(entry.id) ||
        typeof entry.secret !== "string" || !/^[A-Za-z0-9_-]{32,128}$/.test(entry.secret) ||
        Object.keys(entry).length !== 5 || !positive(entry.max_outstanding) ||
        !positive(entry.max_cpu_slots) || !positive(entry.max_memory_bytes) ||
        ids.has(entry.id) || secrets.has(entry.secret)) return null;
    ids.add(entry.id);
    secrets.add(entry.secret);
    outstanding += entry.max_outstanding;
    slots += entry.max_cpu_slots;
  }
  const planning = Number(env.MAX_PLANNING ?? 4);
  const running = Number(env.MAX_CONCURRENT_EXECUTIONS ?? 4);
  if (!positive(planning) || !positive(running) || outstanding > Math.min(planning, running)) return null;
  // Locally the Rust coordinator owns the client settings. A hosted
  // Worker also knows the endpoint lists and can refuse before a DO wakes.
  for (const [urls, perHost] of [[env.LEAF_ENDPOINTS, env.LEAF_CONCURRENCY ?? 1],
                                [env.NATIVE_ENDPOINTS, env.NATIVE_CONCURRENCY ?? 2]]) {
    if (urls === undefined) continue;
    if (typeof urls !== "string" || !positive(Number(perHost))) return null;
    const hosts = urls.split(",").map(url => url.trim()).filter(Boolean);
    if (slots > Number(perHost) * hosts.length) return null;
  }
  return entries;
}

export function validTenantPolicy(env) {
  return policies(env) !== null;
}

export function owns(principal, id) {
  return principal.id === null || (validExecutionId(id) && id.startsWith(principal.id + "_") && id.length > principal.id.length + 1);
}

export function principal(request, env) {
  const path = new URL(request.url).pathname;
  if (env.AXON_TENANTS === undefined || path === "/v1/metrics") {
    return authorized(request, env.COORDINATOR_SECRET, COORDINATOR_HEADER)
      ? { id: null, secret: env.COORDINATOR_SECRET } : null;
  }
  const control = /^\/v1\/queries\/([A-Za-z0-9_-]{1,64})(?:\/cancel)?$/.exec(path);
  if (!control && path !== "/v1/queries" && path !== "/v1/estimates") return null;
  const supplied = request.headers.get(COORDINATOR_HEADER);
  let found = null;
  for (const entry of policies(env) ?? []) {
    if (secretEquals(entry.secret, supplied)) found = entry;
  }
  return found && (!control || owns(found, control[1])) ? found : null;
}

// Lookup current credentials at alarm time. Never persist a secret alongside
// the scheduled cancellation, and never fall back to a shared credential.
export function alarmCredential(env, id, tenantId) {
  if (env.AXON_TENANTS === undefined) return tenantId == null ? env.COORDINATOR_SECRET : undefined;
  return policies(env)?.find(entry => entry.id === tenantId && owns(entry, id))?.secret;
}

// ':' cannot occur in a legacy execution ID. Mode changes never adopt a
// receipt, pending request or alarm from the old namespace.
export function executionKey(caller, id) {
  return caller.id === null ? id : "tenant:" + id;
}
