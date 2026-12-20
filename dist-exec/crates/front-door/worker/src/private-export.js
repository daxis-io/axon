import { COORDINATOR_HEADER, json, readLimited, refuse, validExecutionId, MAX_QUERY_BYTES } from "./lib.js";

const CLAIM = "private-export-launch";
const STOP = "private-export-stop";
const INACTIVE = "private-export-inactive";
const LEAF_URL = "http://axon-leaf.internal/v3/tasks";
const STOP_PATH = "/v1/private-export/stop";
const RECEIPT_PATH = "/v1/private-export/receipt";
const TAIL_MS = 60_000;

export const boundedExport = env => env.PRIVATE_EXPORT_BOUND === "1";
export const exportControlPath = path => path === STOP_PATH || path === RECEIPT_PATH;

function scopedRoot(uri) {
  const match = /^r2:\/\/([a-z0-9-]+)\/((?:[A-Za-z0-9._=-]+\/)+)$/.exec(uri ?? "");
  if (!match || match[2].split("/").some(s => s === "." || s === "..")) return null;
  return { bucket: match[1], prefix: match[2] };
}

export function exportSettings(env) {
  const table = scopedRoot(env.TABLE_URI_PREFIX);
  const output = scopedRoot(env.OUTPUT_URI_PREFIX);
  const control = env.CONTROL_BUCKET;
  const host = `${env.CLOUDFLARE_ACCOUNT_ID}.r2.cloudflarestorage.com`;
  const deadline = Number(env.PRIVATE_EXPORT_DEADLINE_MS);
  const id = env.PRIVATE_EXPORT_EXECUTION_ID;
  if (!boundedExport(env) || !table || !output || !/^[a-z0-9-]+$/.test(control ?? "") ||
      new Set([table.bucket, output.bucket, control]).size !== 3 ||
      !/^[0-9a-f]{32}$/.test(env.CLOUDFLARE_ACCOUNT_ID ?? "") ||
      env.TABLES_S3_ENDPOINT !== `https://${host}` || env.OUTPUT_S3_ENDPOINT !== `https://${host}` ||
      !validExecutionId(id) || !/^[0-9]{13}$/.test(env.PRIVATE_EXPORT_DEADLINE_MS ?? "") ||
      !Number.isSafeInteger(deadline) || deadline > Date.now() + 900_000) return null;
  return { table, output, control, host, deadline, id };
}

const reject = () => refuse(503, "private_export_unavailable");

function permittedObject(request, url, config) {
  const { output, table, control, id } = config;
  const segments = url.pathname.slice(1).split("/");
  const bucket = segments.shift();
  let key;
  try {
    const decoded = segments.map(decodeURIComponent);
    if (decoded.some(s => s === "." || s === ".." || !/^[A-Za-z0-9._=~+-]+$/.test(s))) return false;
    key = decoded.join("/");
  } catch {
    return false;
  }
  const read = request.method === "GET" || request.method === "HEAD";
  if (request.headers.has("x-amz-copy-source")) return false;
  if (url.search) {
    if (request.method !== "GET" || key) return false;
    const entries = [...url.searchParams];
    const keys = entries.map(([name]) => name);
    if (keys.length !== new Set(keys).size ||
        keys.some(name => !["list-type", "prefix", "continuation-token", "max-keys", "delimiter"].includes(name)) ||
        url.searchParams.get("list-type") !== "2") return false;
    const listed = url.searchParams.get("prefix");
    return (bucket === table.bucket && listed?.startsWith(table.prefix)) ||
      (bucket === control && listed === `${output.prefix}_ops/running/`);
  }
  if (bucket === table.bucket) return read && key.startsWith(table.prefix);
  if (bucket === output.bucket) return (read || request.method === "PUT") && key.startsWith(`${output.prefix}x/${id}/`);
  if (bucket !== control || (!read && !["PUT", "DELETE"].includes(request.method))) return false;
  const scoped = key.slice(output.prefix.length);
  return key.startsWith(output.prefix) && (
    scoped === "_ops/stop.json" || scoped === "_ops/ledger.json" ||
    scoped.startsWith(`x/${id}/_control/${id}/`) ||
    scoped === `_ops/owners/${id}` || scoped.startsWith(`_ops/owners/${id}~`) ||
    scoped.startsWith(`_ops/running/${id}~`) || scoped === `_ops/running/${id}`
  );
}

export function relayExportR2(request, env, send = fetch) {
  const config = exportSettings(env);
  if (!config || Date.now() >= config.deadline) return reject();
  const url = new URL(request.url);
  const host = request.headers.get("host");
  if (url.origin !== `https://${config.host}` || url.username || url.password || url.hash ||
      (host !== null && host !== config.host) || !permittedObject(request, url, config)) {
    return refuse(403, "private_export_r2_route_refused");
  }
  // Keep the URL and the signed headers/body together. Never follow an S3 redirect.
  return send(new Request(request, { redirect: "manual", cache: "no-store" }));
}

export function relayExportLeaf(request, env) {
  const config = exportSettings(env);
  if (!config || Date.now() >= config.deadline - TAIL_MS) return reject();
  if (request.method !== "POST" || request.url !== LEAF_URL) return refuse(403, "private_export_leaf_route_refused");
  return env.LEAF.fetch(new Request("https://leaf.internal/v3/tasks", request));
}

export class ExportLaunch {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
    this.active = false;
    this.calls = new Map();
  }

  async prepare() {
    const config = exportSettings(this.env);
    const { container, storage, exports } = this.ctx;
    if (!config || !container || Date.now() >= config.deadline - TAIL_MS || container.running ||
        typeof container.interceptOutboundHttp !== "function" ||
        typeof container.interceptOutboundHttps !== "function" ||
        typeof container.destroy !== "function" ||
        typeof container.setInactivityTimeout !== "function" ||
        !exports?.ExportLeafOutbound || !exports?.ExportR2Outbound) return reject();

    const label = crypto.randomUUID();
    const claimed = await storage.transaction(async tx => {
      if (await tx.get(CLAIM)) return false;
      await tx.put(CLAIM, { label, execution_id: config.id, deadline: config.deadline, reserved_at: Date.now() });
      return true;
    });
    if (!claimed) return reject();
    await storage.setAlarm(config.deadline - TAIL_MS);
    if ((await container.interceptOutboundHttp("axon-leaf.internal", exports.ExportLeafOutbound)) === false ||
        (await container.interceptOutboundHttps(config.host, exports.ExportR2Outbound)) === false ||
        container.running || this.retired || Date.now() >= config.deadline - TAIL_MS) return reject();
    this.label = label;
    return null;
  }

  start(options) {
    const config = exportSettings(this.env);
    const { container } = this.ctx;
    if (!config || !this.label || this.active || this.retired || container.running || Date.now() >= config.deadline - TAIL_MS) {
      throw new Error("private export launch refused");
    }
    const result = container.start({
      ...options,
      enableInternet: false,
      entrypoint: [...options.entrypoint, "--private-export-bound"],
      labels: { axon_w2_launch: this.label },
      env: {
        ...options.env,
        NATIVE_ENDPOINTS: "",
        PRIVATE_EXPORT_DEADLINE_MS: String(config.deadline),
        PRIVATE_EXPORT_EXECUTION_ID: config.id,
      },
    });
    if (result === false) throw new Error("private export start refused");
    this.active = true;
    return result;
  }

  canForward() {
    const config = exportSettings(this.env);
    return this.active && !this.retired && config && Date.now() < config.deadline - TAIL_MS;
  }

  async forward(request, process) {
    const config = exportSettings(this.env);
    if (!config || !this.ctx.container ||
        this.ctx.id?.toString() !== this.env.COORDINATOR.idFromName("private-export").toString()) return reject();
    const url = new URL(request.url);
    if (url.search || url.hash) return refuse(404, "not_found");
    if (url.pathname === RECEIPT_PATH && request.method === "GET") return this.receipt();
    if (url.pathname === STOP_PATH && request.method === "POST") return this.stop();
    if (Date.now() >= config.deadline - TAIL_MS) return reject();

    const route = `${request.method} ${url.pathname}`;
    const submit = route === "POST /v1/queries" || route === "POST /v1/estimates";
    const allowance = submit ? 1 : ({
      "GET /v1/metrics": 8,
      [`GET /v1/queries/${config.id}`]: 8,
      [`POST /v1/queries/${config.id}/cancel`]: 1,
    })[route];
    if (!allowance) return refuse(404, "not_found");
    let body;
    if (submit) {
      body = await readLimited(request, MAX_QUERY_BYTES);
      let parsed;
      try { parsed = JSON.parse(body); } catch { return refuse(400, "invalid_request"); }
      if (body === null || parsed?.execution_id !== config.id ||
          parsed?.expected_fixture_root !== this.env.TABLE_URI_PREFIX ||
          parsed?.query?.kind !== "export" || parsed.query.spec?.input?.snapshot_version !== 0 ||
          parsed.query.spec?.partitioning?.scheme !== "single" ||
          !Number.isSafeInteger(parsed.deadline_ms) || parsed.deadline_ms <= 0 || parsed.deadline_ms > 600_000 ||
          parsed.deadline_ms > config.deadline - TAIL_MS - Date.now()) {
        return refuse(409, "private_export_request_refused");
      }
    }
    if (Date.now() >= config.deadline - TAIL_MS || this.retired ||
        (this.ctx.container.running && !this.active) ||
        (!this.ctx.container.running && this.active)) return reject();
    const count = this.calls.get(route) ?? 0;
    if (count >= allowance) return refuse(409, "private_export_route_spent");
    this.calls.set(route, count + 1);
    return process.forward(new Request(url, {
      method: request.method,
      signal: request.signal,
      headers: { [COORDINATOR_HEADER]: this.env.COORDINATOR_SECRET, "content-type": "application/json" },
      body,
    }), url.pathname);
  }

  async receipt() {
    const { storage, container } = this.ctx;
    return json({
      launch: await storage.get(CLAIM) ?? null,
      stop: await storage.get(STOP) ?? null,
      inactivity: await storage.get(INACTIVE) ?? null,
      running: container.running,
    }, 200, { "cache-control": "no-store" });
  }

  async stop() {
    this.retired = true;
    const { storage, container } = this.ctx;
    const claim = await storage.get(CLAIM);
    if (!claim || !container.running || Date.now() >= claim.deadline) return reject();
    const claimed = await storage.transaction(async tx => {
      if (await tx.get(STOP)) return false;
      await tx.put(STOP, { dispatched_at: Date.now() });
      return true;
    });
    if (!claimed) return reject();
    try {
      const response = await container.getTcpPort(8090).fetch(`http://container${STOP_PATH}`, {
        method: "POST",
        headers: { [COORDINATOR_HEADER]: this.env.COORDINATOR_SECRET },
        signal: AbortSignal.timeout(50_000),
      });
      const body = await readLimited(response, 1 << 20);
      if (body === null) return reject();
      await storage.put(STOP, { status: response.status, receipt: JSON.parse(body), received_at: Date.now() });
      return new Response(body, { status: response.status, headers: { "content-type": "application/json" } });
    } catch {
      return reject();
    }
  }

  async alarm() {
    const { storage, container } = this.ctx;
    const claim = await storage.get(CLAIM);
    if (!claim) return;
    this.retired = true;
    if (Date.now() < claim.deadline) {
      await storage.setAlarm(claim.deadline);
      // Attempt the independent fence before the hard process/instance deadline.
      await this.stop();
      return;
    }
    if (await storage.get(INACTIVE)) return;
    // Persist the ambiguous outcome before the single destroy attempt.
    await storage.put(INACTIVE, { attempted_at: Date.now(), observed_inactive: false });
    if (container.running) await container.destroy();
    await storage.put(INACTIVE, { checked_at: Date.now(), observed_inactive: !container.running });
  }
}
