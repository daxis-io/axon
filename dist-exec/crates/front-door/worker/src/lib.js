// Helpers of the front door Worker (src/index.js), kept out of the Worker's entry module:
// workerd treats every export of the entry module as an entrypoint.

export const PRIVATE_EXPORT_ARRIVED_HEADER = "x-axon-private-export-arrived-at";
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

// Match the Rust object key: validate the URL prefix and decode each path segment once.
export function stopRecordAddress(outputPrefix) {
  const match = typeof outputPrefix === "string" && /^(s3|r2):\/\/([a-z0-9][a-z0-9.-]{1,61}[a-z0-9])\/((?:[^/]+\/)*)$/.exec(outputPrefix);
  if (!match) return null;
  const [spelling, scheme, bucket, suffix] = match;
  if (spelling !== outputPrefix || bucket.includes("..") || (scheme === "r2" && bucket.includes("."))) return null;
  try {
    const segments = suffix ? suffix.slice(0, -1).split("/").map(decodeURIComponent) : [];
    if (segments.some((s) => !s || s === "." || s === ".." || /[\/\\?#\u0000-\u001f\u007f]/.test(s))) return null;
    const key = [...segments, "_ops", "stop.json"].join("/");
    if (new TextEncoder().encode(key).length > 1024) return null;
    // encodeURIComponent leaves a smaller unescaped set than Rust's RFC 3986 pchar.
    const path = segments.map((s) => encodeURIComponent(s).replace(
      /%(?:24|26|2B|2C|3A|3B|3D|40)/g,
      (escape) => String.fromCharCode(Number.parseInt(escape.slice(1), 16)),
    ) + "/").join("");
    return { key, prefix: segments.length ? segments.join("/") + "/" : "", root: `${scheme}://${bucket}/${path}` };
  } catch {
    return null;
  }
}

async function stopPresence(env, address) {
  if (address === null || typeof env.CONTROL?.head !== "function") return "unknown";
  try {
    const head = await env.CONTROL.head(address.key);
    if (head === null) return "running"; // R2 returned definitive absence under this binding.
    if (head && typeof head === "object") return "stopped";
  } catch {
    // An access error is not evidence of absence.
  }
  return "unknown";
}

export async function stopRefusal(env) {
  const status = await stopPresence(env, stopRecordAddress(env.OUTPUT_URI_PREFIX));
  return status === "running" ? null : refuse(503, status === "stopped" ? "stopped" : "stop_unknown", { "retry-after": "5" });
}

const STOP_HEAD_WAIT_MS = 750;

// The dedicated service binding sends no credentials or keys. This helper is not a public route.
export async function stopStatus(request, env) {
  const url = new URL(request.url);
  const noStore = { "cache-control": "no-store" };
  if (request.method !== "GET" || url.pathname !== "/v1/status" || url.search || request.body) {
    return refuse(404, "not_found", noStore);
  }
  if (hostedRefusal(env) || !env.CONTROL_BUCKET) return refuse(503, "stop_unknown", noStore);
  const address = stopRecordAddress(env.OUTPUT_URI_PREFIX);
  if (!address) return refuse(503, "stop_unknown", noStore);

  let timer;
  const started = Date.now();
  try {
    const status = await Promise.race([
      new Promise((resolve) => { timer = setTimeout(() => resolve("unknown"), STOP_HEAD_WAIT_MS); }),
      stopPresence(env, address),
    ]);
    const elapsed = Date.now() - started;
    if (status === "unknown" || elapsed < 0 || elapsed >= STOP_HEAD_WAIT_MS) {
      return refuse(503, "stop_unknown", noStore);
    }
    return new Response(null, {
      status: status === "running" ? 204 : 423,
      headers: { ...noStore, "x-axon-stop-root-v1": address.root },
    });
  } finally {
    clearTimeout(timer);
  }
}

export function validExecutionId(id) {
  return typeof id === "string" && /^[A-Za-z0-9_-]{1,64}$/.test(id) && !id.startsWith("_");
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
// Returns the names of what is missing (never their values). There is no local exception here:
// the local entry (src/local.js) uses its own gate, and the hosted entry always uses this one.
export function hostedMissing(env) {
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
  const bytes = await readLimitedBytes(request, max);
  return bytes === null ? null : new TextDecoder().decode(bytes);
}

export async function readLimitedBytes(message, max, signal) {
  const declared = Number.parseInt(message.headers.get("content-length") ?? "", 10);
  if (Number.isSafeInteger(declared) && declared > max) {
    if (signal) void message.body?.cancel().catch(() => {});
    return null;
  }
  if (!message.body) return new Uint8Array();
  const reader = message.body.getReader();
  const cancel = () => { void reader.cancel().catch(() => {}); };
  signal?.addEventListener("abort", cancel, { once: true });
  const chunks = [];
  let total = 0;
  try {
    while (!signal?.aborted) {
      const { done, value } = await reader.read();
      if (done) break;
      total += value.byteLength;
      if (total > max) {
        await reader.cancel().catch(() => {});
        return null;
      }
      chunks.push(value);
    }
    if (signal?.aborted) return null;
  } finally {
    signal?.removeEventListener("abort", cancel);
  }
  const bytes = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return bytes;
}
