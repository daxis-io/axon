// Helpers of the front door Worker (src/index.js), kept out of the Worker's entry module:
// workerd treats every export of the entry module as an entrypoint.

export const COORDINATOR_HEADER = "x-axon-coordinator-secret";
export const LEAF_HEADER = "x-leaf-shared-secret";
export const MAX_QUERY_BYTES = 64 * 1024;

export function json(value, status = 200, headers = {}) {
  return new Response(JSON.stringify(value), {
    status,
    headers: { "content-type": "application/json", ...headers },
  });
}

export function refuse(status, error, headers = {}) {
  return json({ error }, status, headers);
}

// Constant-time comparison of two strings (as UTF-8 bytes).
export function secretEquals(expected, supplied) {
  if (typeof expected !== "string" || typeof supplied !== "string") return false;
  if (expected.length === 0 || supplied.length === 0) return false;
  const a = new TextEncoder().encode(expected);
  const b = new TextEncoder().encode(supplied);
  let diff = a.length ^ b.length;
  for (let i = 0; i < Math.max(a.length, b.length); i++) {
    diff |= (a[i % a.length] ?? 0) ^ (b[i % b.length] ?? 0);
  }
  return diff === 0;
}

export function authorized(request, secret, header) {
  return secretEquals(secret, request.headers.get(header) ?? "");
}

// `<OUTPUT_URI_PREFIX>_ops/stop.json` as a bucket key (the Rust `stop_record_key`).
export function stopRecordKey(outputPrefix) {
  if (typeof outputPrefix !== "string" || !outputPrefix.endsWith("/")) return null;
  const match = outputPrefix.match(/^(?:s3|r2):\/\/[^/]+\/(.*)$/);
  if (!match) return null;
  return `${match[1]}_ops/stop.json`;
}

// null when running; a refusal Response when stopped or unknown.
export async function stopRefusal(env) {
  if (!env.CONTROL) return null;
  const key = stopRecordKey(env.OUTPUT_URI_PREFIX);
  if (key === null) return refuse(503, "stop_unknown", { "retry-after": "5" });
  try {
    const head = await env.CONTROL.head(key);
    return head ? refuse(503, "stopped", { "retry-after": "5" }) : null;
  } catch {
    return refuse(503, "stop_unknown", { "retry-after": "5" });
  }
}

export function validExecutionId(id) {
  return typeof id === "string" && /^[A-Za-z0-9_-]{1,64}$/.test(id) && !id.startsWith("_");
}

export function isLoopback(url) {
  try {
    const host = new URL(url).hostname;
    return host === "localhost" || host === "[::1]" || /^127\.\d+\.\d+\.\d+$/.test(host);
  } catch {
    return false;
  }
}

