// The coordinator front door Worker's code, shared by its two entries (dist-exec M3, PR 7):
//
//   src/index.js  the HOSTED entry (wrangler.hosted.toml): every billable path needs the full
//                 hosted authorization; there is no stand-in for a container at all.
//   src/local.js  the LOCAL entry (wrangler dev only: the dry run, e2e): no hosted authorization,
//                 but it refuses a real container and any hosted setting, and holds the only code
//                 that forwards to loopback processes.
//
// `makeFrontDoor(mode)` builds the Durable Object classes and the fetch handler of one entry:
//   mode.gate(env)   null when a request may proceed, else the refusal Response
//   mode.local       true for the local entry (a real container is then refused)
//   mode.standIn     (role, env, path, init) => Response: the local entry's container stand-in
//                    (absent in the hosted entry)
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
// it. Secrets come from Worker secrets and are never logged or echoed. `/healthz` and
// `/native/healthz` are answered by the Worker itself; every other path checks its secret and
// then the gate before any R2 read or Durable Object call; a container starts only past both,
// and the Execution alarm's backstop cancel passes the gate too.

import {
  COORDINATOR_HEADER,
  LEAF_HEADER,
  MAX_QUERY_BYTES,
  authorized,
  json,
  readLimited,
  refuse,
  stopRefusal,
  validExecutionId,
} from "./lib.js";
import { TASK_BRIDGE_ADDRESSES, TASK_BRIDGE_ENDPOINTS, handleTaskBridge, taskBridgeConfigured } from "./task-bridge.js";

export function makeFrontDoor(mode) {
  // A Containers class's process: hosted, the container's port (started on first use with the
  // deployment's settings; it sleeps after CONTAINER_IDLE_TIMEOUT_MS of inactivity
  // (setInactivityTimeout), and an alarm destroys it if it is still running with nothing in flight,
  // so idle instances scale to zero); in the local entry only, the mode's loopback stand-in. The
  // hosted path is not exercised in this PR.
  class ContainerProcess {
    constructor(ctx, env, { port, role, entrypoint, startEnv, prepare, prerequisites, fingerprint, legacyDirect, controlPath }) {
      this.ctx = ctx;
      this.prepare = prepare;
      this.prerequisites = prerequisites;
      this.fingerprint = fingerprint;
      this.legacyDirect = legacyDirect;
      this.controlPath = controlPath;
      this.activating = null;
      this.env = env;
      this.port = port;
      this.role = role;
      this.entrypoint = entrypoint;
      this.startEnv = startEnv;
      this.inflight = 0;
    }

    idleTimeoutMs() {
      const ms = Number.parseInt(this.env.CONTAINER_IDLE_TIMEOUT_MS ?? "60000", 10);
      return Number.isSafeInteger(ms) && ms > 0 && ms <= 6 * 3600 * 1000 ? ms : 60000;
    }

    // The configuration a started container was given, as a non-secret string (null: not tracked).
    fingerprintNow() {
      return this.fingerprint ? this.fingerprint(this.env) : null;
    }

    // Bring the container to a state that matches the current configuration, once for all
    // concurrent callers (single flight: prerequisites, registration, the pending record, start
    // and commit are one critical section; every waiter gets the same refusal or failure, and a
    // failure clears the flight so the next call starts afresh). Returns null when the container
    // may be used, else the refusal Response (callers copy it with clone()).
    activate(container, request) {
      if (!this.activating) {
        this.activating = this.activateOnce(container, request).finally(() => { this.activating = null; });
      }
      return this.activating;
    }

    async activateOnce(container, request) {
      const want = this.fingerprintNow();
      // Status and cancel of an already-running coordinator never need the bridge configuration
      // (neither dispatches a task, and the caller was authenticated by the class): they use the
      // warm process as it is, with no registration, start or record write.
      if (container.running && this.controlPath && request && this.controlPath(request)) return null;
      // Non-mutating prerequisites, checked before any new task or query admission (cold or
      // warm): an absent binding, entrypoint or intercept API fails here, before the task client.
      if (this.prerequisites) {
        const refused = this.prerequisites(container);
        if (refused) return refused;
      }
      if (container.running) {
        if (want === null) return null;
        // The start record (Durable Object storage, non-secret) survives eviction. Only a
        // committed record equal to the current settings admits work. A different or pending
        // record, or a missing one in a mode that is not the legacy direct mode, is stale: no
        // task-dispatching request reaches the process and nothing is stopped here (the old
        // process may still serve admitted work; a stop needs operator-verified quiescence).
        const record = await this.ctx.storage.get("start_state");
        if (record === undefined && this.legacyDirect && this.legacyDirect(this.env)) return null;
        if (record?.state === "committed" && record.fingerprint === want) return null;
        return refuse(503, "container_config_stale", { "retry-after": "5" });
      }
      // Cold start. Egress intercepts last only until the container stops: (re-)register them
      // before every start, and refuse the start when a configured bridge cannot be registered.
      if (this.prepare) {
        const refused = await this.prepare(container);
        if (refused) return refused;
      }
      // Invalidate any earlier committed record BEFORE the start, so that a start that fails or is
      // interrupted (reset, inactivity-timeout error) can never leave a previous record
      // authorizing the live process. Only the commit below, after a complete start, admits work.
      if (want !== null) {
        // The pending record must be durable before the start: flush it (SQLite-backed Durable
        // Object storage) and fail closed, without starting, if the flush is unavailable or fails.
        const storage = this.ctx.storage;
        try {
          if (typeof storage?.sync !== "function") throw new Error("storage.sync unavailable");
          await storage.put("start_state", { state: "pending" });
          await storage.sync();
        } catch {
          return refuse(503, "start_record_unavailable", { "retry-after": "5" });
        }
      }
      container.start({ entrypoint: this.entrypoint(this.env), env: this.startEnv(this.env), enableInternet: true });
      // Sleep after this long without activity (the documented inactivity timeout).
      if (typeof container.setInactivityTimeout === "function") {
        await container.setInactivityTimeout(this.idleTimeoutMs());
      }
      if (want !== null) await this.ctx.storage.put("start_state", { state: "committed", fingerprint: want });
      return null;
    }

    async forward(request, path) {
      const init = {
        method: request.method,
        headers: request.headers,
        body: request.method === "GET" || request.method === "HEAD" ? undefined : await request.arrayBuffer(),
      };
      // Never start (or reach) a container, or its stand-in, without the mode's authorization.
      const unauthorized = mode.gate(this.env);
      if (unauthorized) return unauthorized;
      const container = this.ctx && this.ctx.container;
      if (container) {
        // A real container is never driven by the local entry.
        if (mode.local) return refuse(503, "container_in_local_entry");
        const refused = await this.activate(container, { method: request.method, path });
        // Waiters share one flight's outcome; each gets its own copy of a refusal's body.
        if (refused) return refused.clone();
        this.inflight++;
        try {
          return await container.getTcpPort(this.port).fetch(`http://container${path}`, init);
        } finally {
          this.inflight--;
          await this.ctx.storage.setAlarm(Date.now() + this.idleTimeoutMs());
        }
      }
      // No container: only the local entry has a stand-in (the hosted entry has none at all).
      if (!mode.standIn) return refuse(503, "container_unavailable");
      return mode.standIn(this.role, this.env, path, init);
    }

    // The idle alarm: stop the container when nothing is in flight, else look again later.
    async alarm() {
      const container = this.ctx && this.ctx.container;
      if (!container || !container.running) return;
      if (this.inflight > 0) {
        await this.ctx.storage.setAlarm(Date.now() + this.idleTimeoutMs());
        return;
      }
      await container.destroy();
    }
  }

  // Store settings of both containers: read-only fixtures keys, exchange keys and control keys
  // (read-write for the coordinator alone: it writes the control records and the spend ledger;
  // read-only for the native executors, which only read the STOP record).
  function storeEnv(env, control) {
    return {
      OUTPUT_URI_PREFIX: env.OUTPUT_URI_PREFIX,
      CONTROL_BUCKET: env.CONTROL_BUCKET,
      AWS_ENDPOINT: env.TABLES_S3_ENDPOINT,
      AWS_REGION: "auto",
      AWS_ACCESS_KEY_ID: env.TABLES_READ_ACCESS_KEY_ID,
      AWS_SECRET_ACCESS_KEY: env.TABLES_READ_SECRET_ACCESS_KEY,
      OUTPUT_AWS_ENDPOINT: env.OUTPUT_S3_ENDPOINT,
      OUTPUT_AWS_REGION: "auto",
      OUTPUT_AWS_ACCESS_KEY_ID: env.OUTPUT_ACCESS_KEY_ID,
      OUTPUT_AWS_SECRET_ACCESS_KEY: env.OUTPUT_SECRET_ACCESS_KEY,
      CONTROL_AWS_ACCESS_KEY_ID: control.accessKeyId,
      CONTROL_AWS_SECRET_ACCESS_KEY: control.secretAccessKey,
    };
  }

  // The coordinator process: `axon-front-door serve` (hosted: a container started with the
  // deployment's secrets and every hosted guard; local entry: its loopback stand-in).
  class CoordinatorContainer {
    constructor(ctx, env) {
      this.process = new ContainerProcess(ctx, env, {
        port: 8090,
        role: "coordinator",
        entrypoint: (env) => [
          "axon-front-door", "serve", "--allow-hosted", "--hosted-target", "cloudflare",
          // Explicit values only (hostedMissing refused a start without them): no default cap.
          "--spend-cap-usd", env.SPEND_CAP_USD, "--stop-owner", env.STOP_OWNER,
          "--bucket-allowlist", env.BUCKET_ALLOWLIST,
        ],
        startEnv: (env) => ({
          ...storeEnv(env, { accessKeyId: env.CONTROL_ACCESS_KEY_ID, secretAccessKey: env.CONTROL_SECRET_ACCESS_KEY }),
          COORDINATOR_SECRET: env.COORDINATOR_SECRET,
          LEAF_SHARED_SECRET: env.LEAF_SHARED_SECRET,
          CLOUDFLARE_ACCOUNT_ID: env.CLOUDFLARE_ACCOUNT_ID,
          TABLES: env.TABLES_CATALOG,
          // With the private task bridge on, the task destinations are the two fixed virtual
          // hosts that only the bridge answers; otherwise the deployment's own endpoints.
          LEAF_ENDPOINTS: env.TASK_BRIDGE === "1" ? TASK_BRIDGE_ENDPOINTS.leaf : env.LEAF_ENDPOINTS,
          NATIVE_ENDPOINTS: env.TASK_BRIDGE === "1" ? TASK_BRIDGE_ENDPOINTS.native : env.NATIVE_ENDPOINTS,
        }),
        // What the running coordinator was started with (the task destinations; no secret).
        fingerprint: (env) => env.TASK_BRIDGE === "1"
          ? `bridge|${TASK_BRIDGE_ENDPOINTS.leaf}|${TASK_BRIDGE_ENDPOINTS.native}`
          : `direct|${env.LEAF_ENDPOINTS}|${env.NATIVE_ENDPOINTS}`,
        // A coordinator running without any start record predates the records; with the bridge off
        // it is still served exactly as before (no stop, no restart).
        legacyDirect: (env) => env.TASK_BRIDGE !== "1",
        // Already-admitted work keeps its status and cancel paths on a stale process (neither
        // dispatches a task). Everything else, including new queries, is refused.
        controlPath: ({ method, path }) =>
          (method === "GET" && /^\/v1\/queries\/[A-Za-z0-9_-]{1,64}$/.test(path))
          || (method === "POST" && /^\/v1\/queries\/[A-Za-z0-9_-]{1,64}\/cancel$/.test(path)),
        prerequisites: (container) => {
          if (env.TASK_BRIDGE !== "1") return null;
          // The bridge is hosted-only and never reached without its bindings (fail closed).
          if (mode.local) return refuse(503, "task_bridge_in_local_entry");
          if (!taskBridgeConfigured(env) || typeof ctx.exports?.TaskBridge !== "function"
              || typeof container.interceptOutboundHttp !== "function") {
            return refuse(503, "task_bridge_unconfigured");
          }
          return null;
        },
        prepare: async (container) => {
          if (env.TASK_BRIDGE !== "1") return null;
          // Bare hostnames (the documented form for hostname HTTP rules; ports are for IP rules),
          // never interceptAllOutboundHttp. Port and origin are enforced again by the bridge.
          const bridge = ctx.exports.TaskBridge;
          await container.interceptOutboundHttp(TASK_BRIDGE_ADDRESSES.leaf, bridge({ props: { target: "leaf" } }));
          await container.interceptOutboundHttp(TASK_BRIDGE_ADDRESSES.native, bridge({ props: { target: "native" } }));
          return null;
        },
      });
      this.env = env;
    }

    async fetch(request) {
      if (!authorized(request, this.env.COORDINATOR_SECRET, COORDINATOR_HEADER)) {
        return refuse(401, "unauthorized");
      }
      return this.process.forward(request, new URL(request.url).pathname);
    }

    async alarm() {
      return this.process.alarm();
    }
  }

  // A native executor instance: `axon-native-executor` (hosted: a container; local entry: its
  // loopback stand-in). The Worker strips the `/native` prefix.
  class NativeExecutor {
    constructor(ctx, env) {
      this.process = new ContainerProcess(ctx, env, {
        port: 8080,
        role: "native",
        entrypoint: () => ["axon-native-executor"],
        startEnv: (env) => ({
          ...storeEnv(env, { accessKeyId: env.CONTROL_READ_ACCESS_KEY_ID, secretAccessKey: env.CONTROL_READ_SECRET_ACCESS_KEY }),
          LEAF_SHARED_SECRET: env.LEAF_SHARED_SECRET,
          TABLE_URI_PREFIX: env.TABLE_URI_PREFIX,
          MAX_CONCURRENT_SCANS: env.NATIVE_MAX_CONCURRENT_SCANS ?? "2",
          MAX_QUEUED_TASKS: env.NATIVE_MAX_QUEUED_TASKS ?? "4",
        }),
      });
      this.env = env;
    }

    // Every path needs the leaf secret (public liveness is the Worker's own /native/healthz).
    async fetch(request) {
      const url = new URL(request.url);
      if (!authorized(request, this.env.LEAF_SHARED_SECRET, LEAF_HEADER)) {
        return refuse(401, "unauthorized");
      }
      return this.process.forward(request, url.pathname);
    }

    async alarm() {
      return this.process.alarm();
    }
  }

  function coordinator(env) {
    return env.COORDINATOR.get(env.COORDINATOR.idFromName("coordinator"));
  }

  // One Durable Object per execution: the execution's durable record (its final answer, replayed
  // for a re-sent id), its deadline alarm (a backstop cancel when the deadline passes) and the
  // authenticated hop to the coordinator.
  class Execution {
    constructor(ctx, env) {
      this.ctx = ctx;
      this.env = env;
    }

    async fetch(request) {
      if (!authorized(request, this.env.COORDINATOR_SECRET, COORDINATOR_HEADER)) {
        return refuse(401, "unauthorized");
      }
      const unauthorized = mode.gate(this.env);
      if (unauthorized) return unauthorized;
      const url = new URL(request.url);
      const storage = this.ctx.storage;
      if (request.method === "POST" && url.pathname === "/v1/queries") {
        const body = await request.text();
        let parsed;
        try {
          parsed = JSON.parse(body);
        } catch {
          return refuse(400, "invalid_request");
        }
        const fixtureRoot = parsed?.expected_fixture_root;
        const finished = await storage.get("answer");
        if (finished) {
          if (fixtureRoot != null && finished.fixtureRoot !== fixtureRoot) {
            return refuse(409, "fixture_binding_mismatch");
          }
          return json(finished.body, finished.status);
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
          await storage.put("answer", { status: response.status, body: answer, fixtureRoot: fixtureRoot ?? null });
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
      // The backstop cancel reaches the coordinator only past the mode's gate (hosted: the full
      // hosted authorization), like every other path.
      if (mode.gate(this.env)) return;
      await coordinator(this.env).fetch(
        new Request(`https://coordinator/v1/queries/${id}/cancel`, {
          method: "POST",
          headers: { [COORDINATOR_HEADER]: this.env.COORDINATOR_SECRET },
        }),
      );
    }
  }

  // One native executor instance (chosen at random among NATIVE_INSTANCES) at `innerPath`.
  function dispatchNative(env, innerPath, request) {
    const n = Math.max(1, Number.parseInt(env.NATIVE_INSTANCES ?? "1", 10) || 1);
    const instance = Math.floor(Math.random() * n);
    const stub = env.NATIVE_EXECUTOR.get(env.NATIVE_EXECUTOR.idFromName(`native-${instance}`));
    const forwarded = new URL(request.url);
    forwarded.pathname = innerPath;
    return stub.fetch(new Request(forwarded, request));
  }

  // The private task bridge (TaskBridge entrypoint): see task-bridge.js.
  function taskBridge(target, request, env) {
    return handleTaskBridge(target, request, env, {
      gate: () => mode.gate(env),
      native: (inner, forwarded) => dispatchNative(env, inner, forwarded),
    });
  }

  const handler = {
    async fetch(request, env) {
      const url = new URL(request.url);
      const path = url.pathname;
      // Public liveness: this Worker answers it itself (nothing billable behind it).
      if (path === "/healthz" || path === "/native/healthz") return new Response("ok");
      if (path.startsWith("/native/")) {
        const inner = path.slice("/native".length);
        if (!authorized(request, env.LEAF_SHARED_SECRET, LEAF_HEADER)) {
          return refuse(401, "unauthorized");
        }
        const unauthorized = mode.gate(env);
        if (unauthorized) return unauthorized;
        return dispatchNative(env, inner, request);
      }
      if (!path.startsWith("/v1/")) return refuse(404, "not_found");
      if (!authorized(request, env.COORDINATOR_SECRET, COORDINATOR_HEADER)) {
        return refuse(401, "unauthorized");
      }
      const unauthorized = mode.gate(env);
      if (unauthorized) return unauthorized;
      if (path === "/v1/metrics") {
        return coordinator(env).fetch(new Request(`https://coordinator${path}`, request));
      }
      if (path === "/v1/queries" || path === "/v1/estimates") {
        const estimating = path === "/v1/estimates";
        if (request.method !== "POST") return refuse(405, "method_not_allowed", { allow: "POST" });
        if (!estimating) {
          const stopped = await stopRefusal(env);
          if (stopped) return stopped;
        }
        // The limit is in UTF-8 bytes and enforced while the body streams.
        const body = await readLimited(request, MAX_QUERY_BYTES);
        if (body === null) return refuse(413, "body_too_large");
        let parsed;
        try {
          parsed = JSON.parse(body);
        } catch {
          return refuse(400, "invalid_request");
        }
        const root = parsed?.expected_fixture_root;
        // Do not let an assertion select where any container reads.
        if (root != null && (mode.local || typeof root !== "string" || root.length === 0 || root !== env.TABLE_URI_PREFIX)) {
          return refuse(409, "fixture_binding_mismatch");
        }
        if (estimating) {
          const response = await coordinator(env).fetch(new Request("https://coordinator/v1/estimates", {
            method: "POST", headers: request.headers, body,
          }));
          if (root == null || !response.ok) return response;
          const headers = new Headers(response.headers);
          headers.set("x-axon-benchmark-worker-root", env.TABLE_URI_PREFIX);
          return new Response(response.body, { status: response.status, headers });
        }
        const id = parsed?.execution_id;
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

  return { ContainerProcess, CoordinatorContainer, NativeExecutor, Execution, handler, taskBridge };
}
