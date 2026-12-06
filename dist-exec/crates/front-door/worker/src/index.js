// The coordinator front door Worker (dist-exec Milestone 3, PR 7).
//
//   client ──x-axon-coordinator-secret──▶ this Worker (fetch)
//     ├─ POST /v1/queries ──▶ Execution DO, one per execution (idFromName(execution_id))
//     │                        ──▶ CoordinatorContainer DO ──▶ coordinator (`axon-front-door serve`)
//     ├─ GET  /v1/queries/:id, POST /v1/queries/:id/cancel ──▶ the same Execution DO
//     ├─ GET  /v1/metrics ──▶ CoordinatorContainer DO
//     └─ /native/* ──x-leaf-shared-secret──▶ NativeExecutor DO (one of NATIVE_INSTANCES)
//                                             ──▶ native executor (`axon-native-executor`)
//
// Every hop checks its credential again: the Worker, each Durable Object and the process behind
// it (the coordinator checks COORDINATOR_SECRET, the native executor LEAF_SHARED_SECRET).
// Secrets come from Worker secrets and are never logged or echoed.
//
// HOSTED: CoordinatorContainer and NativeExecutor are Cloudflare Containers classes; their
// `ctx.container` runs the images built from crates/front-door/Dockerfile and
// crates/native-executor/Dockerfile. LOCAL (wrangler dev, this PR's dry run): there is no
// container runtime, so with LOCAL_CONTAINER_STUBS = "1" each class forwards to a loopback HTTP
// target instead (COORDINATOR_URL, NATIVE_EXECUTOR_URL): the same interface, stubbed. A stub
// refuses any non-loopback target.
//
// STOP: before forwarding a query, the Worker reads `<OUTPUT_URI_PREFIX>_ops/stop.json` through
// its CONTROL R2 binding (when bound): present means 503 stopped; unreadable means 503
// stop_unknown (fail closed). The coordinator and every executor check the same record.

export const COORDINATOR_HEADER = "x-axon-coordinator-secret";
export const LEAF_HEADER = "x-leaf-shared-secret";
const MAX_QUERY_BYTES = 64 * 1024;

export function json(value, status = 200, headers = {}) {
  return new Response(JSON.stringify(value), {
    status,
    headers: { "content-type": "application/json", ...headers },
  });
}

function refuse(status, error, headers = {}) {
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

function authorized(request, secret, header) {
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

function isLoopback(url) {
  try {
    const host = new URL(url).hostname;
    return host === "localhost" || host === "[::1]" || /^127\.\d+\.\d+\.\d+$/.test(host);
  } catch {
    return false;
  }
}

// Forwards `request` to the process behind a Containers class: the container's port when the
// runtime provides one (hosted), else a loopback stub target (local dry run only).
async function forwardToContainer(ctx, env, request, { port, stubUrl, path, startEnv }) {
  const init = {
    method: request.method,
    headers: request.headers,
    body: request.method === "GET" || request.method === "HEAD" ? undefined : await request.arrayBuffer(),
  };
  if (ctx && ctx.container) {
    // Hosted Cloudflare Containers. Not exercised in this PR.
    if (!ctx.container.running) {
      ctx.container.start({ env: startEnv(env), enableInternet: true });
    }
    return ctx.container.getTcpPort(port).fetch(`http://container${path}`, init);
  }
  if (env.LOCAL_CONTAINER_STUBS !== "1" || !stubUrl || !isLoopback(stubUrl)) {
    return refuse(503, "container_unavailable");
  }
  return fetch(`${stubUrl.replace(/\/$/, "")}${path}`, init);
}

// The coordinator process: `axon-front-door serve` (hosted: a container started with the
// deployment's secrets; local: COORDINATOR_URL).
export class CoordinatorContainer {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
  }

  async fetch(request) {
    if (!authorized(request, this.env.COORDINATOR_SECRET, COORDINATOR_HEADER)) {
      return refuse(401, "unauthorized");
    }
    const url = new URL(request.url);
    return forwardToContainer(this.ctx, this.env, request, {
      port: 8090,
      stubUrl: this.env.COORDINATOR_URL,
      path: url.pathname,
      startEnv: (env) => ({
        COORDINATOR_SECRET: env.COORDINATOR_SECRET,
        LEAF_SHARED_SECRET: env.LEAF_SHARED_SECRET,
        TABLES: env.TABLES_CATALOG,
        OUTPUT_URI_PREFIX: env.OUTPUT_URI_PREFIX,
        LEAF_ENDPOINTS: env.LEAF_ENDPOINTS,
        NATIVE_ENDPOINTS: env.NATIVE_ENDPOINTS,
        AWS_ENDPOINT: env.TABLES_S3_ENDPOINT,
        AWS_REGION: "auto",
        AWS_ACCESS_KEY_ID: env.TABLES_READ_ACCESS_KEY_ID,
        AWS_SECRET_ACCESS_KEY: env.TABLES_READ_SECRET_ACCESS_KEY,
        OUTPUT_AWS_ENDPOINT: env.OUTPUT_S3_ENDPOINT,
        OUTPUT_AWS_REGION: "auto",
        OUTPUT_AWS_ACCESS_KEY_ID: env.OUTPUT_ACCESS_KEY_ID,
        OUTPUT_AWS_SECRET_ACCESS_KEY: env.OUTPUT_SECRET_ACCESS_KEY,
      }),
    });
  }
}

// A native executor instance: `axon-native-executor` (hosted: a container; local:
// NATIVE_EXECUTOR_URL). The Worker strips the `/native` prefix.
export class NativeExecutor {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
  }

  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname !== "/healthz" && !authorized(request, this.env.LEAF_SHARED_SECRET, LEAF_HEADER)) {
      return refuse(401, "unauthorized");
    }
    return forwardToContainer(this.ctx, this.env, request, {
      port: 8080,
      stubUrl: this.env.NATIVE_EXECUTOR_URL,
      path: url.pathname,
      startEnv: (env) => ({
        LEAF_SHARED_SECRET: env.LEAF_SHARED_SECRET,
        TABLE_URI_PREFIX: env.TABLE_URI_PREFIX,
        OUTPUT_URI_PREFIX: env.OUTPUT_URI_PREFIX,
        AWS_ENDPOINT: env.TABLES_S3_ENDPOINT,
        AWS_REGION: "auto",
        AWS_ACCESS_KEY_ID: env.TABLES_READ_ACCESS_KEY_ID,
        AWS_SECRET_ACCESS_KEY: env.TABLES_READ_SECRET_ACCESS_KEY,
        OUTPUT_AWS_ENDPOINT: env.OUTPUT_S3_ENDPOINT,
        OUTPUT_AWS_REGION: "auto",
        OUTPUT_AWS_ACCESS_KEY_ID: env.OUTPUT_ACCESS_KEY_ID,
        OUTPUT_AWS_SECRET_ACCESS_KEY: env.OUTPUT_SECRET_ACCESS_KEY,
        MAX_CONCURRENT_SCANS: env.NATIVE_MAX_CONCURRENT_SCANS ?? "2",
        MAX_QUEUED_TASKS: env.NATIVE_MAX_QUEUED_TASKS ?? "4",
      }),
    });
  }
}

function coordinator(env) {
  return env.COORDINATOR.get(env.COORDINATOR.idFromName("coordinator"));
}

// One Durable Object per execution: the execution's durable record (its final answer, replayed
// for a re-sent id), its deadline alarm (a backstop cancel when the deadline passes) and the
// authenticated hop to the coordinator.
export class Execution {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
  }

  async fetch(request) {
    if (!authorized(request, this.env.COORDINATOR_SECRET, COORDINATOR_HEADER)) {
      return refuse(401, "unauthorized");
    }
    const url = new URL(request.url);
    const storage = this.ctx.storage;
    if (request.method === "POST" && url.pathname === "/v1/queries") {
      const finished = await storage.get("answer");
      if (finished) return json(finished.body, finished.status);
      const body = await request.text();
      let parsed;
      try {
        parsed = JSON.parse(body);
      } catch {
        return refuse(400, "invalid_request");
      }
      await storage.put("execution_id", parsed.execution_id);
      if (Number.isSafeInteger(parsed.deadline_ms) && parsed.deadline_ms > 0 && storage.setAlarm) {
        // A backstop: the coordinator enforces the deadline itself; this cancels if it could not.
        await storage.setAlarm(Date.now() + parsed.deadline_ms + 5000);
      }
      const response = await coordinator(this.env).fetch(
        new Request("https://coordinator/v1/queries", {
          method: "POST",
          headers: {
            "content-type": "application/json",
            [COORDINATOR_HEADER]: this.env.COORDINATOR_SECRET,
          },
          body,
        }),
      );
      const text = await response.text();
      let answer;
      try {
        answer = JSON.parse(text);
      } catch {
        answer = { error: "invalid_coordinator_answer" };
      }
      // Finished answers (published or a typed failure) are kept; refusals before admission
      // (busy, stopped, budget) are not, so the id can be sent again.
      if (response.status === 200 || ![401, 404, 409, 413, 422, 429, 503].includes(response.status)) {
        await storage.put("answer", { status: response.status, body: answer });
      }
      return json(answer, response.status, response.headers.get("retry-after") ? { "retry-after": response.headers.get("retry-after") } : {});
    }
    return coordinator(this.env).fetch(
      new Request(`https://coordinator${url.pathname}`, {
        method: request.method,
        headers: { [COORDINATOR_HEADER]: this.env.COORDINATOR_SECRET },
      }),
    );
  }

  async alarm() {
    const id = await this.ctx.storage.get("execution_id");
    if (!id || (await this.ctx.storage.get("answer"))) return;
    await coordinator(this.env).fetch(
      new Request(`https://coordinator/v1/queries/${id}/cancel`, {
        method: "POST",
        headers: { [COORDINATOR_HEADER]: this.env.COORDINATOR_SECRET },
      }),
    );
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const path = url.pathname;
    if (path === "/healthz") return new Response("ok");
    if (path.startsWith("/native/")) {
      const inner = path.slice("/native".length);
      if (inner !== "/healthz" && !authorized(request, env.LEAF_SHARED_SECRET, LEAF_HEADER)) {
        return refuse(401, "unauthorized");
      }
      const n = Math.max(1, Number.parseInt(env.NATIVE_INSTANCES ?? "1", 10) || 1);
      const instance = Math.floor(Math.random() * n);
      const stub = env.NATIVE_EXECUTOR.get(env.NATIVE_EXECUTOR.idFromName(`native-${instance}`));
      const forwarded = new URL(request.url);
      forwarded.pathname = inner;
      return stub.fetch(new Request(forwarded, request));
    }
    if (!path.startsWith("/v1/")) return refuse(404, "not_found");
    if (!authorized(request, env.COORDINATOR_SECRET, COORDINATOR_HEADER)) {
      return refuse(401, "unauthorized");
    }
    if (path === "/v1/metrics") {
      return coordinator(env).fetch(new Request("https://coordinator/v1/metrics", request));
    }
    if (path === "/v1/queries") {
      if (request.method !== "POST") return refuse(405, "method_not_allowed", { allow: "POST" });
      const stopped = await stopRefusal(env);
      if (stopped) return stopped;
      const length = Number.parseInt(request.headers.get("content-length") ?? "0", 10);
      if (length > MAX_QUERY_BYTES) return refuse(413, "body_too_large");
      const body = await request.text();
      if (body.length > MAX_QUERY_BYTES) return refuse(413, "body_too_large");
      let id;
      try {
        id = JSON.parse(body).execution_id;
      } catch {
        return refuse(400, "invalid_request");
      }
      if (!validExecutionId(id)) return refuse(400, "invalid_execution_id");
      const execution = env.EXECUTION.get(env.EXECUTION.idFromName(id));
      return execution.fetch(
        new Request("https://execution/v1/queries", {
          method: "POST",
          headers: request.headers,
          body,
        }),
      );
    }
    const match = path.match(/^\/v1\/queries\/([A-Za-z0-9_-]{1,64})(\/cancel)?$/);
    if (match && validExecutionId(match[1])) {
      const execution = env.EXECUTION.get(env.EXECUTION.idFromName(match[1]));
      return execution.fetch(new Request(`https://execution${path}`, request));
    }
    return refuse(404, "not_found");
  },
};
