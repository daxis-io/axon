import { WorkerEntrypoint } from "cloudflare:workers";
import { MAX_PART_BYTES, checksum, partCount, partNumber, string, storePart, totalSize, withUpload } from "./results.js";

export const SCAN_BYTES = 1024 * 1024;
const ROOT_HEADER = "x-axon-stop-root-v1";
const text = string(256);
const id = (value) => text(value) && !value.includes(",");
const keyString = string(1024);
const scanUrl = "https://scan.internal/v1/scan-stream";

function error(code, status) {
  return Response.json({ error: code }, { status });
}

// Set protocol and operation last so caller data cannot select a different operation.
const ask = (env, op, args) => env.AUTHORITY.getByName("authority").request({ ...args, protocol: 1, op });

export class Operator extends WorkerEntrypoint {
  open(generation, allowance) { return ask(this.env, "open", { generation, allowance }); }
  stop(requestId, name, reason) { return ask(this.env, "stop", { requestId, name, reason }); }
  overview() { return ask(this.env, "overview"); }
}

export class Runner extends WorkerEntrypoint {
  async submit(args) {
    if (!args || Object.getPrototypeOf(args) !== Object.prototype || Object.hasOwn(args, "op")
      || Object.hasOwn(args, "protocol")) return { ok: false, error: "invalid_request" };
    try {
      return await this.env.RUNNER_RECONCILER.getByName("reconcile").submit(args);
    } catch {
      return { ok: false, error: "unavailable" };
    }
  }
  launch(job, token, sql, tables) {
    if (!id(job) || !id(token)) return { ok: false, error: "invalid_request" };
    return this.env.JOB_RUNNERS.getByName(job).launch(job, token, sql, tables);
  }
  status(tenant, principal, job) { return ask(this.env, "status", { tenant, principal, job }); }
  cancel(tenant, principal, job) { return ask(this.env, "cancel", { tenant, principal, job }); }
  fail(job, token, reason, boot) {
    return ask(this.env, "fail", { job, token, reason, ...(boot === undefined ? {} : { boot }) });
  }
  overview() { return ask(this.env, "overview"); }
}

export class StopStatus extends WorkerEntrypoint {
  async fetch(request) {
    const headers = new Headers({ "cache-control": "no-store" });
    if (request.method !== "GET" || request.url !== "https://stop.internal/v1/status") {
      return new Response(null, { status: 404, headers });
    }
    let timer;
    try {
      const result = await Promise.race([
        ask(this.env, "scanStatus"),
        new Promise((resolve) => { timer = setTimeout(() => resolve(null), 750); }),
      ]);
      if (result?.ok && this.env.STOP_ROOT && typeof result.allowed === "boolean") {
        headers.set(ROOT_HEADER, this.env.STOP_ROOT);
        return new Response(null, { status: result.allowed ? 204 : 423, headers });
      }
    } catch {
      // A missing authoritative answer must stop the scan.
    } finally {
      clearTimeout(timer);
    }
    return new Response(null, { status: 503, headers });
  }
}

async function readBody(request, limit, signal) {
  const length = request.headers.get("content-length");
  if (length !== null && !/^\d+$/.test(length)) return null;
  const capacity = length === null ? limit : Number(length);
  if (capacity > limit) return null;
  const bytes = new Uint8Array(capacity);
  if (!request.body) return length === null || capacity === 0 ? bytes.subarray(0, 0) : null;
  const reader = request.body.getReader();
  const cancel = () => { void reader.cancel().catch(() => {}); };
  signal?.addEventListener("abort", cancel, { once: true });
  let used = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) return length === null || used === capacity ? bytes.subarray(0, used) : null;
      if (used + value.byteLength > capacity) {
        void reader.cancel().catch(() => {});
        return null;
      }
      bytes.set(value, used);
      used += value.byteLength;
    }
  } catch {
    return null;
  } finally {
    signal?.removeEventListener("abort", cancel);
    reader.releaseLock();
  }
}

function response(result, upload = false) {
  if (result.ok) return Response.json(result);
  if (upload && result.error === "busy") return error("busy", 503);
  if (upload && result.error === "invalid_request") return error("invalid_request", 400);
  if (result.error === "unknown") return error("upstream_unavailable", 502);
  return error(result.error, 409);
}

async function scan(env, request, attempt) {
  if (!env.SCAN || !env.LEAF_SHARED_SECRET) return error("invalid_config", 503);
  let scanHeaders;
  try {
    scanHeaders = new Headers({ "content-type": "application/json", "x-leaf-shared-secret": env.LEAF_SHARED_SECRET });
  } catch {
    return error("invalid_config", 503);
  }
  const bytes = await readBody(request, SCAN_BYTES);
  if (!bytes?.length || request.signal.aborted) return error("invalid_request", 400);
  const debit = await ask(env, "debit", { ...attempt, kind: "scan", units: 1 });
  if (!debit.ok) return error(debit.error, 409);
  const upstream = await env.SCAN.fetch(scanUrl, {
    method: "POST", body: bytes, signal: request.signal, redirect: "manual",
    headers: scanHeaders,
  });
  const headers = new Headers({ "x-axon-debited": "1" });
  const type = upstream.headers.get("content-type");
  if (type !== null) headers.set("content-type", type);
  return new Response(upstream.body, { status: upstream.status, headers });
}

function safeSegment(segment) {
  for (;;) {
    const normalized = segment.normalize("NFKC");
    if (!normalized || normalized === "." || normalized === ".." || /[\/\\\u0000-\u001f\u007f\ufffd]/u.test(normalized)) {
      return false;
    }
    if (!/%[0-9a-f]{2}/i.test(segment)) return true;
    try { segment = decodeURIComponent(segment); }
    catch { return false; }
  }
}

const segments = (key) => key.split("/").every(safeSegment);

// Match scan-leaf-worker Prefix and TableRoot before a URL parser can collapse dot segments.
function tableRoot(uri) {
  if (typeof uri !== "string" || !uri.isWellFormed() || !uri.endsWith("/")) return null;
  const match = /^((?:s3|r2):\/\/[^/@:%?#\\\s\p{Cc}]+)(\/.*)$/su.exec(uri);
  if (!match) return null;
  let parts;
  try {
    parts = match[2].split("/").slice(1, -1).map(decodeURIComponent);
  } catch {
    return null;
  }
  if (parts.some((part) => !part || part === "." || part === ".." || /[/\\?#\x00-\x1f\x7f]/.test(part))) return null;
  return { store: match[1], path: parts.length ? parts.join("/") + "/" : "" };
}

function tablePrefixes(env) {
  const roots = env.TABLE_ROOTS;
  const prefix = tableRoot(env.TABLE_URI_PREFIX);
  if (!env.METADATA || !prefix || !roots || Object.getPrototypeOf(roots) !== Object.prototype) return null;
  const entries = Object.entries(roots);
  if (entries.length < 1 || entries.length > 8) return null;
  const paths = [];
  for (const [name, uri] of entries) {
    const root = tableRoot(uri);
    if (!text(name) || !name.trim() || root?.store !== prefix.store || !keyString(root.path)
      || !root.path.startsWith(prefix.path) || root.path === prefix.path
      || paths.some((path) => path.startsWith(root.path) || root.path.startsWith(path))) return null;
    paths.push(root.path);
  }
  return paths;
}

async function metadata(env, request, url, attempt, prefixes) {
  const list = url.pathname.endsWith("/list");
  const folders = prefixes.map((path) => path + "_delta_log/");
  const fields = list ? ["prefix", "cursor"] : ["key"];
  if ([...url.searchParams].some(([key]) => !fields.includes(key) || url.searchParams.getAll(key).length !== 1)) {
    return error("invalid_request", 400);
  }
  const key = url.searchParams.get(list ? "prefix" : "key");
  const cursor = url.searchParams.get("cursor");
  const permitted = (name) => keyString(name)
    && prefixes.some((path) => name.startsWith(path) && segments(name.slice(path.length)));
  if (list ? !folders.includes(key) || (cursor !== null && !string(4096)(cursor)) : !permitted(key)) {
    return error("invalid_request", 400);
  }
  const rangeHeader = request.headers.get("range");
  let range;
  if (rangeHeader !== null) {
    const match = /^bytes=(\d+)-(\d+)$/.exec(rangeHeader);
    if (list || !match) return error("invalid_request", 400);
    const [offset, end] = match.slice(1).map(Number);
    const length = end - offset + 1;
    if (!Number.isSafeInteger(end) || !Number.isSafeInteger(offset) || !Number.isSafeInteger(length)
      || length < 1 || length > MAX_PART_BYTES) return error("invalid_request", 400);
    range = { offset, length };
  }
  if (!list && !folders.some((folder) => key.startsWith(folder))
    && (!range || range.length > SCAN_BYTES)) return error("invalid_request", 400);
  const debit = await ask(env, "debit", { ...attempt, kind: "metadata", units: 1 });
  if (!debit.ok) return error(debit.error, 409);
  if (list) {
    const folder = key;
    const page = await env.METADATA.list({ prefix: folder, delimiter: "/", limit: 1000, cursor: cursor ?? undefined });
    return Response.json({
      objects: page.objects.filter(({ key }) => permitted(key) && key.startsWith(folder))
        .map(({ key, size, uploaded }) => ({ key, size, uploaded: uploaded.toISOString() })),
      ...(page.truncated ? { cursor: page.cursor } : {}),
    });
  }
  let object;
  try {
    object = await env.METADATA.get(key, range ? { range } : undefined);
  } catch (cause) {
    if (range && /\(10039\)$/.test(cause.message ?? "")) return error("invalid_request", 400);
    throw cause;
  }
  if (!object) return error("not_found", 404);
  const size = range ? object.range?.length : object.size;
  if (!Number.isSafeInteger(size) || size < 0 || size > MAX_PART_BYTES) {
    await object.body.cancel();
    return error("invalid_request", 400);
  }
  const headers = { "content-type": "application/octet-stream", "accept-ranges": "bytes" };
  if (range) headers["content-range"] = `bytes ${range.offset}-${range.offset + size - 1}/${object.size}`;
  return new Response(object.body, { status: range ? 206 : 200, headers });
}

export class GuestGate extends WorkerEntrypoint {
  async fetch(request) {
    const url = new URL(request.url);
    const route = `${request.method} ${url.pathname}`;
    const upload = request.method === "PUT" && /^\/v1\/parts\/(0|[1-9]\d*)$/.exec(url.pathname);
    if (!upload && !["POST /v1/bind", "POST /v1/scan-stream", "GET /v1/metadata/object", "GET /v1/metadata/list",
      "POST /v1/publish", "POST /v1/fail"].includes(route)) return error("not_found", 404);
    const attempt = {
      job: request.headers.get("x-axon-job"), token: request.headers.get("x-axon-attempt"), boot: request.headers.get("x-axon-boot"),
    };
    if (!Object.values(attempt).every(id)) return error("invalid_request", 400);
    if (url.search && !route.startsWith("GET /v1/metadata/")) return error("invalid_request", 400);
    try {
      const prefixes = tablePrefixes(this.env);
      if (!prefixes && route !== "POST /v1/fail") return error("invalid_config", 503);
      if (route === "POST /v1/scan-stream") return await scan(this.env, request, attempt);
      if (route.startsWith("GET /v1/metadata/")) return await metadata(this.env, request, url, attempt, prefixes);
      if (upload) {
        const number = Number(upload[1]);
        const sha256 = request.headers.get("x-axon-sha256");
        if (!partNumber(number) || !checksum(sha256)) return error("invalid_request", 400);
        return response(await withUpload(async (lease) => {
          const bytes = await readBody(request, MAX_PART_BYTES, lease.signal);
          return storePart(this.env, attempt, number, sha256, bytes, lease);
        }), true);
      }
      const bytes = await readBody(request, 1024);
      if (!bytes) return error("invalid_request", 400);
      if (route === "POST /v1/bind") {
        if (bytes.length) return error("invalid_request", 400);
        const result = await ask(this.env, "bind", attempt);
        return result.ok ? Response.json({ ...result, roots: this.env.TABLE_ROOTS }) : response(result);
      }
      let args;
      try { args = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes)); }
      catch { return error("invalid_request", 400); }
      if (!args || Object.getPrototypeOf(args) !== Object.prototype) return error("invalid_request", 400);
      if (route === "POST /v1/publish") {
        if (Object.keys(args).length !== 2 || !partCount(args.count) || !totalSize(args.totalBytes)) {
          return error("invalid_request", 400);
        }
        return response(await ask(this.env, "publish", { ...attempt, ...args }));
      }
      if (Object.keys(args).length !== 1 || !Object.hasOwn(args, "reason")) return error("invalid_request", 400);
      return response(await ask(this.env, "fail", { ...attempt, reason: args.reason }));
    } catch {
      return error("upstream_unavailable", 502);
    }
  }
}
