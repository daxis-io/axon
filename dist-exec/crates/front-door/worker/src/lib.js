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

// null when running; a refusal Response when stopped or unknown. Fails closed: without a CONTROL
// binding the record cannot be read, so the answer is 503 stop_unknown.
export async function stopRefusal(env) {
  if (!env.CONTROL || typeof env.CONTROL.head !== "function") {
    return refuse(503, "stop_unknown", { "retry-after": "5" });
  }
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


// The bucket of an s3:// or r2:// URI (null otherwise).
export function bucketOf(uri) {
  const match = typeof uri === "string" ? uri.match(/^(?:s3|r2):\/\/([^/]+)/) : null;
  return match ? match[1] : null;
}

// The hosted authorization the Worker needs before anything billable (a Durable Object or
// container call, an R2 read): the CLI's hosted guard, from the deployment's vars and secrets.
// ALLOW_HOSTED = "1", an explicit positive SPEND_CAP_USD (no default), a STOP_OWNER, the
// CLOUDFLARE_ACCOUNT_ID secret (32 hex) and a BUCKET_ALLOWLIST covering every bucket configured.
// Locally (LOCAL_CONTAINER_STUBS = "1", wrangler dev) nothing is billable and nothing is needed.
// Returns the names of what is missing (never their values).
export function hostedMissing(env) {
  if (env.LOCAL_CONTAINER_STUBS === "1") return [];
  const missing = [];
  if (env.ALLOW_HOSTED !== "1") missing.push("ALLOW_HOSTED");
  const cap = Number(env.SPEND_CAP_USD);
  if (typeof env.SPEND_CAP_USD !== "string" || !(Number.isFinite(cap) && cap > 0)) missing.push("SPEND_CAP_USD");
  const owner = typeof env.STOP_OWNER === "string" ? env.STOP_OWNER.trim() : "";
  // eslint-disable-next-line no-control-regex
  if (!owner || owner.length > 128 || /[\u0000-\u001f\u007f]/.test(owner) || owner.includes("<")) {
    missing.push("STOP_OWNER");
  }
  if (!/^[0-9a-f]{32}$/.test(env.CLOUDFLARE_ACCOUNT_ID ?? "")) missing.push("CLOUDFLARE_ACCOUNT_ID");
  const allow = (env.BUCKET_ALLOWLIST ?? "").split(",").map((b) => b.trim()).filter(Boolean);
  const used = [env.CONTROL_BUCKET, bucketOf(env.OUTPUT_URI_PREFIX), bucketOf(env.TABLE_URI_PREFIX)];
  for (const entry of (env.TABLES_CATALOG ?? "").split(",")) used.push(bucketOf(entry.split("=")[1]));
  if (allow.length === 0 || used.some((b) => b && !allow.includes(b))) missing.push("BUCKET_ALLOWLIST");
  return missing;
}

// null when authorized; otherwise the 503 refusal (names only).
export function hostedRefusal(env) {
  const missing = hostedMissing(env);
  return missing.length ? json({ error: "hosted_not_authorized", missing }, 503) : null;
}

// The request body as text, refused once it passes `max` UTF-8 bytes while it streams (never
// buffered past the limit). null when too large.
export async function readLimited(request, max) {
  const declared = Number.parseInt(request.headers.get("content-length") ?? "", 10);
  if (Number.isSafeInteger(declared) && declared > max) return null;
  if (!request.body) return "";
  const reader = request.body.getReader();
  const chunks = [];
  let total = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    total += value.byteLength;
    if (total > max) {
      await reader.cancel().catch(() => {});
      return null;
    }
    chunks.push(value);
  }
  const bytes = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return new TextDecoder().decode(bytes);
}
