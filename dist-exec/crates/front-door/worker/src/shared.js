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
//   mode.standIn     (role, env, path, init, index) => Response: the local entry's container stand-in
//                    (absent in the hosted entry)
//
//   client ──x-axon-coordinator-secret──▶ this Worker (fetch)
//     ├─ POST /v1/queries ──▶ Execution DO, one per execution (idFromName(executionKey(caller, id)))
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

import { principal, owns, alarmCredential, executionKey, validTenantPolicy } from "./tenant.js";
import { createReadinessGate } from "./readiness.js";
import {
  COORDINATOR_HEADER,
  PRIVATE_EXPORT_ARRIVED_HEADER,
  LEAF_HEADER,
  MAX_QUERY_BYTES,
  authorized,
  json,
  readLimitedBytes,
  refuse,
  stopRefusal,
  validExecutionId,
} from "./lib.js";

// `mode.readiness` (opt-in, the private door only; see readiness.js): when set, a container is forwarded to
// only through a live, probed generation. Without it the behavior is exactly the public/default one.
// Streams an upstream body through unchanged: status, statusText and headers are copied as they are, and chunks
// move on demand (no read-ahead), so backpressure reaches the upstream body. `onDone` runs exactly once, at EOF,
// on a read error, or when the consumer cancels. Null-body statuses carry no body, so their upstream body is
// cancelled and `onDone` runs at once.
const NULL_BODY_STATUS = new Set([204, 205, 304]);
function leaseBody(response, onDone) {
  if (NULL_BODY_STATUS.has(response.status)) {
    response.body.cancel().catch(() => {});
    onDone(); // released at once: an upstream cancel that never settles must not hold admission
    return new Response(null, { status: response.status, statusText: response.statusText, headers: response.headers });
  }
  const reader = response.body.getReader();
  let done = false;
  const finish = () => {
    if (done) return;
    done = true;
    onDone();
  };
  const body = new ReadableStream({
    async pull(controller) {
      try {
        const chunk = await reader.read();
        if (chunk.done) {
          controller.close();
          finish();
          return;
        }
        controller.enqueue(chunk.value);
      } catch (error) {
        controller.error(error);
        finish();
      }
    },
    cancel(reason) {
      // The consumer is gone: release the lease now, without waiting for the upstream. A cancel that never settles
      // must not hold admission. The cancellation still propagates, and any rejection is observed, not left
      // unhandled.
      finish();
      return reader.cancel(reason).catch(() => {});
    },
  }, { highWaterMark: 0 });
  return new Response(body, { status: response.status, statusText: response.statusText, headers: response.headers });
}

// Execution IDs are already restricted to ASCII. Select *only* on first
// submission. The index in the Execution DO, not the current ring width,
// owns retries and control operations after that point.
function candidates(id, width) {
  let h = 2166136261;
  for (const c of id) h = Math.imul(h ^ c.charCodeAt(0), 16777619);
  const first = (h >>> 0) % width;
  const second = width === 1 ? first : (first + 1 + ((h >>> 8) % (width - 1))) % width;
  return [first, second];
}

const coordinatorName = i => i === 0 ? "coordinator" : "coordinator-" + i;
const width = env => Number(env.COORDINATOR_INSTANCES ?? "1");

// A hint is never a query, an admission permit or the durable owner. A
// restarted object starts empty. A lost reply or release leaves at most a
// short-lived overcount. The hint service sees no table, execution ID or query.
const HINT_BUDGET_MS = 50;
const MIN_HINT_REMAINING_MS = 100;
const HINT_TTL_MS = 10_000;
const MAX_HINTS = 64;
const adaptive = env => env.COORDINATOR_PLACEMENT === "two-choice" && width(env) > 1;

function hintRequest(env, action, token, headers = {}) {
  return new Request(`https://placement/${action}`, {
    method: "POST",
    headers: { [COORDINATOR_HEADER]: env.COORDINATOR_SECRET, "x-axon-lease": token, ...headers },
  });
}

async function hintFetch(stub, request, budgetMs = HINT_BUDGET_MS) {
  // A delayed, disconnected or overloaded hint object cannot block admission.
  let timer;
  try {
    return await Promise.race([
      stub.fetch(request),
      new Promise(resolve => { timer = setTimeout(() => resolve(null), budgetMs); }),
    ]);
  } catch {
    return null;
  } finally {
    clearTimeout(timer);
  }
}

// The coordinator takes the earlier of its receipt + deadline_ms and
// deadline_at_ms. Keep the original duration for budget validation and query
// identity. Never rewrite a caller-supplied absolute deadline (it may be pinned).
function hintWindow({ received, duration, absolute, body }) {
  if (!Number.isSafeInteger(duration) || duration <= 0) return null;
  const relativeCutoff = received + duration;
  if (!Number.isSafeInteger(relativeCutoff)) return null;
  if (absolute !== undefined && (!Number.isSafeInteger(absolute) || absolute > relativeCutoff)) return null;
  const cutoff = absolute ?? relativeCutoff;
  const remaining = cutoff - Date.now();
  if (remaining < MIN_HINT_REMAINING_MS) return null;
  if (absolute === undefined) {
    // The input is a valid nonempty JSON object. Insert only the new field.
    // Stringifying the parsed query would round large integer literals.
    body = body.replace("{", `{"deadline_at_ms":${cutoff},`);
    if (new TextEncoder().encode(body).length > MAX_QUERY_BYTES) return null;
  }
  return { cutoff, body };
}

async function choose(env, first, second, submission) {
  const primary = { index: first, primary_load: null, secondary_load: null };
  const window = hintWindow(submission);
  if (!window) return primary;
  const now = Date.now();
  const remaining = window.cutoff - now;
  if (remaining < MIN_HINT_REMAINING_MS) return primary;
  submission.window = window;
  const budgetMs = Math.min(HINT_BUDGET_MS, Math.floor(remaining / 10));
  const expires = Math.min(window.cutoff, now + HINT_TTL_MS);
  try {
    const token = crypto.randomUUID();
    const pool = env.PLACEMENT_HINTS;
    const stub = pool.get(pool.idFromName(`coordinators-v1-${width(env)}`));
    const response = await hintFetch(stub, hintRequest(env, "choose", token, {
      "x-axon-first": String(first), "x-axon-second": String(second), "x-axon-expires": String(expires),
    }), budgetMs);
    if (response?.status === 204 && Date.now() < now + budgetMs) {
      const a = response.headers.get("x-axon-first-load");
      const b = response.headers.get("x-axon-second-load");
      if ([a, b].every(v => /^(0|[1-9][0-9]?)$/.test(v)) && Number(a) + Number(b) < MAX_HINTS) {
        const index = Number(a) > Number(b) ? second : first;
        if (response.headers.get("x-axon-choice") === String(index)) {
          return { index, primary_load: Number(a), secondary_load: Number(b),
            release: () => hintFetch(stub, hintRequest(env, "release", token)) };
        }
      }
    }
  } catch {
    // Hints are optional. No coordinator request has been made at this point.
  }
  return primary;
}

const poolLimits = {
  MAX_CONCURRENT_EXECUTIONS: "1",
  MAX_QUEUED_EXECUTIONS: "2",
  MAX_PLANNING: "1",
};

export function makeFrontDoor(mode) {
  function gate(env) {
    const refusal = mode.gate(env);
    if (refusal) return refusal;
    const count = env.COORDINATOR_INSTANCES;
    // Only the local entry can exercise eight independent loopback stand-ins.
    // A hosted pool must fit the existing aggregate 4/8/4 container limits.
    const localEight = mode.local === true && count === "8";
    if (count !== undefined && !localEight && !["1", "2", "3", "4"].includes(count)) {
      return refuse(503, "invalid_coordinator_pool");
    }
    // Private and bounded export have their own fixed endpoints and one owner.
    if (width(env) > 1) {
      const origins = mode.coordinatorOrigins?.(env, width(env));
      if (!origins) return refuse(503, "invalid_coordinator_pool");
      // Each hosted coordinator gets the same limits and exactly one scan origin.
      // Validate against that partition before using R2 or starting a container.
      if (!mode.local && env.AXON_TENANTS !== undefined &&
          !validTenantPolicy({ ...env, ...poolLimits, LEAF_ENDPOINTS: origins[0] })) {
        return refuse(503, "invalid_coordinator_pool");
      }
    }
    const policy = env.COORDINATOR_PLACEMENT;
    if (policy !== undefined && policy !== "hash" && policy !== "two-choice") return refuse(503, "invalid_coordinator_pool");
    return null;
  }

  // One advisory object per bounded pool. The synchronous critical section
  // includes choosing AND incrementing so simultaneous arrivals see each other.
  class PlacementHints {
    constructor(ctx, env) {
      this.env = env;
      this.leases = new Map();
    }

    async fetch(request) {
      if (!authorized(request, this.env.COORDINATOR_SECRET, COORDINATOR_HEADER)) return refuse(401, "unauthorized");
      const unauthorized = gate(this.env);
      if (unauthorized) return unauthorized;
      if (!adaptive(this.env) || request.method !== "POST") return refuse(404, "not_found");
      const token = request.headers.get("x-axon-lease");
      if (!token || !/^[0-9a-f-]{36}$/.test(token)) return refuse(400, "invalid_hint");
      const path = new URL(request.url).pathname;
      if (path === "/release") {
        this.leases.delete(token);
        return new Response(null, { status: 204 });
      }
      if (path !== "/choose") return refuse(404, "not_found");
      const first = request.headers.get("x-axon-first");
      const second = request.headers.get("x-axon-second");
      const expires = Number(request.headers.get("x-axon-expires"));
      const now = Date.now();
      if (![first, second].every(v => /^[0-9]$/.test(v) && Number(v) < width(this.env)) || first === second
          || !Number.isSafeInteger(expires) || expires <= now || expires > now + HINT_TTL_MS) {
        return refuse(400, "invalid_hint");
      }
      let a = 0, b = 0;
      for (const [key, lease] of this.leases) {
        if (lease.expires <= now) this.leases.delete(key);
        else if (lease.index === first) a++;
        else if (lease.index === second) b++;
      }
      if (this.leases.has(token)) return refuse(409, "duplicate_hint");
      if (this.leases.size >= MAX_HINTS) return refuse(503, "hints_busy");
      const index = a > b ? second : first;
      this.leases.set(token, { index, expires });
      return new Response(null, { status: 204, headers: {
        "x-axon-choice": index, "x-axon-first-load": String(a), "x-axon-second-load": String(b),
      } });
    }
  }

  // A Containers class's process: hosted, the container's port (started on first use with the
  // deployment's settings; it sleeps after CONTAINER_IDLE_TIMEOUT_MS of inactivity
  // (setInactivityTimeout), and an alarm destroys it if it is still running with nothing in flight,
  // so idle instances scale to zero); in the local entry only, the mode's loopback stand-in. The
  // hosted path is not exercised in this PR.
  class ContainerProcess {
    constructor(ctx, env, { port, role, entrypoint, startEnv, exportLaunch }) {
      this.ctx = ctx;
      this.env = env;
      this.port = port;
      this.role = role;
      this.entrypoint = entrypoint;
      this.startEnv = startEnv;
      this.exportLaunch = exportLaunch;
      this.inflight = 0;
      this.gate = null; // created on first use, only when mode.readiness is set
    }

    idleTimeoutMs() {
      const ms = Number.parseInt(this.env.CONTAINER_IDLE_TIMEOUT_MS ?? "60000", 10);
      return Number.isSafeInteger(ms) && ms > 0 && ms <= 6 * 3600 * 1000 ? ms : 60000;
    }

    async forward(request, path, deadlineAtMs) {
      const init = {
        method: request.method,
        headers: request.headers,
        body: request.method === "GET" || request.method === "HEAD" ? undefined : await request.arrayBuffer(),
      };
      if (mode.internalNativeOnly) init.redirect = "manual";
      // Never start (or reach) a container, or its stand-in, without the mode's authorization.
      const unauthorized = gate(this.env);
      if (unauthorized) return unauthorized;
      let index = 0;
      if (this.role === "coordinator" && width(this.env) > 1) {
        // Identity comes from the Durable Object binding, never client headers.
        const id = this.ctx.id;
        const namespace = this.env.COORDINATOR;
        if (typeof id?.equals !== "function") return refuse(503, "coordinator_unavailable");
        while (index < width(this.env) && !id.equals(namespace.idFromName(coordinatorName(index)))) index++;
        if (index === width(this.env)) return refuse(503, "coordinator_unavailable");
      }
      const container = this.ctx && this.ctx.container;
      if (container) {
        // A real container is never driven by the local entry.
        if (mode.local) return refuse(503, "container_in_local_entry");
        if (mode.readiness) return this.forwardWhenReady(container, request, path, init, deadlineAtMs);
        if (this.role === "coordinator" && mode.pinCoordinator) {
          const refused = await mode.pinCoordinator(this.ctx, this.env, index);
          if (refused) return refused;
        }
        if (!container.running) {
          // Serialize cold starts across awaits, including the inactivity timeout.
          const begin = async () => {
            // The private mode registers its fixed outbound intercepts first and fails closed.
            const refused = mode.prepareContainer ? await mode.prepareContainer(this.role, this.ctx, this.env) : null;
            if (refused) return refused;
            container.start({ entrypoint: this.entrypoint(this.env), env: this.startEnv(this.env, index), enableInternet: true });
            // Sleep after this long without activity (the documented inactivity timeout).
            if (typeof container.setInactivityTimeout === "function") {
              await container.setInactivityTimeout(this.idleTimeoutMs());
            }
            return null;
          };
          this.starting ??= begin().finally(() => { this.starting = null; });
          const refused = await this.starting;
          if (refused) return refused.clone();
        }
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
      return mode.standIn(this.role, this.env, path, init, index);
    }

    // Opt-in readiness (mode.readiness; see readiness.js). Admission, the shared setup, retirement and every
    // bound live in the gate. The original request is forwarded at most once, and only through an eligible
    // generation of this container.
    gateFor(container) {
      this.gate ??= createReadinessGate({
        container,
        port: this.port,
        path: mode.readiness.path,
        settings: mode.readiness,
        expectedHealthBody: this.exportLaunch ? "axon-private-export-v1" : undefined,
        prepare: () => this.exportLaunch
          ? this.exportLaunch.prepare()
          : (mode.prepareContainer ? mode.prepareContainer(this.role, this.ctx, this.env) : null),
        startContainer: () => {
          const options = { entrypoint: this.entrypoint(this.env), env: this.startEnv(this.env), enableInternet: true };
          return this.exportLaunch ? this.exportLaunch.start(options) : container.start(options);
        },
        idleTimeoutMs: this.idleTimeoutMs(),
        startRecord: this.role === "coordinator" && !this.exportLaunch && mode.coordinatorStartFingerprint
          ? { storage: this.ctx.storage, fingerprint: mode.coordinatorStartFingerprint }
          : null,
        diagnose: mode.readinessDiagnostics?.(this.env, this.role),
      });
      return this.gate;
    }

    async forwardWhenReady(container, request, path, init, deadlineAtMs) {
      const controlPath = !this.exportLaunch && /^\/v1\/queries\/([A-Za-z0-9_-]{1,64})(\/cancel)?$/.exec(path);
      const control = this.role === "coordinator" && controlPath && validExecutionId(controlPath[1])
        && request.method === (controlPath[2] ? "POST" : "GET");
      if (this.role === "coordinator" && !this.exportLaunch && !(control && container.running)) {
        const refused = mode.coordinatorInterceptRefusal?.(this.ctx, this.env);
        if (refused) return refused;
      }
      const gate = this.gateFor(container);
      const ticket = gate.enter(request.signal, control);
      // The admission lease and the dispatched generation's in-flight lease are released exactly once: at the
      // body's EOF, read error or cancel for a streamed response, or at once for a bodyless or undispatched one.
      let dispatched = null;
      let handedOff = false;
      let released = false;
      const releaseLease = () => {
        if (released) return;
        released = true;
        if (dispatched) gate.endForward(dispatched);
        gate.leave();
      };
      const refreshAlarm = async () => {
        if (!this.exportLaunch) await this.ctx.storage.setAlarm(Date.now() + this.idleTimeoutMs());
      };
      try {
        const admitted = await gate.admit(ticket);
        if (admitted.refusal) return admitted.refusal;
        const generation = admitted.generation;
        if (deadlineAtMs !== undefined && Date.now() >= deadlineAtMs) return refuse(504, "deadline_exceeded");
        if (this.exportLaunch && !this.exportLaunch.canForward()) return refuse(503, "private_export_unavailable");
        // Final synchronous check, then the dispatch: no await between them.
        const refusal = gate.beginForward(ticket, generation);
        if (refusal) return refusal;
        dispatched = generation;
        let response;
        try {
          response = await container.getTcpPort(this.port).fetch(`http://container${path}`, init);
        } catch (error) {
          // Dispatched: the error is surfaced as before (never replayed); readiness is invalidated only by a
          // port failure the caller did not cause.
          gate.forwardFailed(ticket, generation, request.signal?.aborted === true);
          throw error;
        }
        if (init.redirect === "manual" && this.role === "coordinator" && response.status >= 300 && response.status < 400) {
          response.body?.cancel().catch(() => {});
          return refuse(502, "container_redirect");
        }
        if (response.body === null) return response;
        handedOff = true;
        return leaseBody(response, () => {
          releaseLease();
          // Advisory: the idle alarm is also refreshed by the busy path, so a lost refresh only delays it.
          refreshAlarm().catch(() => {});
        });
      } finally {
        if (!handedOff) {
          releaseLease();
          await refreshAlarm();
        }
      }
    }

    // The idle alarm: stop the container when nothing is in flight, else look again later.
    async alarm() {
      if (mode.readiness) {
        const container = this.ctx && this.ctx.container;
        if (!container) return;
        if ((await this.gateFor(container).alarm()) === "busy") {
          await this.ctx.storage.setAlarm(Date.now() + this.idleTimeoutMs());
        }
        return;
      }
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
      this.exportLaunch = mode.exportLaunch?.(ctx, env);
      this.process = new ContainerProcess(ctx, env, {
        exportLaunch: this.exportLaunch,
        port: 8090,
        role: "coordinator",
        entrypoint: (env) => [
          "axon-front-door", "serve", "--allow-hosted", "--hosted-target", "cloudflare",
          // Explicit values only (hostedMissing refused a start without them): no default cap.
          "--spend-cap-usd", env.SPEND_CAP_USD, "--stop-owner", env.STOP_OWNER,
          "--bucket-allowlist", env.BUCKET_ALLOWLIST,
        ],
        startEnv: (env, index) => ({
          ...storeEnv(env, { accessKeyId: env.CONTROL_ACCESS_KEY_ID, secretAccessKey: env.CONTROL_SECRET_ACCESS_KEY }),
          COORDINATOR_SECRET: env.COORDINATOR_SECRET,
          ...Object.fromEntries([
            "AXON_TENANTS", "MAX_OUTSTANDING_PER_TABLE", "MAX_PLANNING",
            "MAX_CONCURRENT_EXECUTIONS", "MAX_TASKS_IN_FLIGHT", "MAX_NATIVE_TASKS_IN_FLIGHT",
            "LEAF_MAX_BUFFERED_BYTES", "LEAF_CONCURRENCY", "NATIVE_CONCURRENCY",
          ].filter(key => env[key] !== undefined).map(key => [key, env[key]])),
          // The coordinator setting is a per-task floor. Native containers
          // interpret MAX_BUFFERED_BYTES as a total over concurrent slots.
          ...(env.NATIVE_TASK_BUFFER_FLOOR_BYTES === undefined ? {} :
            { NATIVE_MAX_BUFFERED_BYTES: env.NATIVE_TASK_BUFFER_FLOOR_BYTES }),
          LEAF_SHARED_SECRET: env.LEAF_SHARED_SECRET,
          CLOUDFLARE_ACCOUNT_ID: env.CLOUDFLARE_ACCOUNT_ID,
          TABLES: env.TABLES_CATALOG,
          // The private mode pins both to its fixed virtual hostnames, never a deployment var.
          NATIVE_ENDPOINTS: mode.endpoints?.native ?? env.NATIVE_ENDPOINTS,
          // Preserve the Rust singleton's aggregate 4/8/4 ceilings even at
          // width four. These are static partitions, not a cross-DO queue.
          ...(width(env) > 1 ? {
            LEAF_ENDPOINTS: mode.coordinatorOrigins(env, width(env))[index],
            ...poolLimits,
          } : { LEAF_ENDPOINTS: mode.endpoints?.leaf ?? env.LEAF_ENDPOINTS }),
        }),
      });
      this.env = env;
    }

    async fetch(request) {
      if (!principal(request, this.env)) {
        return refuse(401, "unauthorized");
      }
      if (this.exportLaunch) {
        const refused = gate(this.env);
        if (refused) return refused;
        return this.exportLaunch.forward(request, this.process);
      }
      return this.process.forward(request, new URL(request.url).pathname);
    }

    async alarm() {
      if (this.exportLaunch) return this.exportLaunch.alarm();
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
      if (mode.boundedExport?.(this.env)) return refuse(404, "not_found");
      return this.process.forward(request, url.pathname);
    }

    async alarm() {
      return this.process.alarm();
    }
  }

  function coordinator(env, index = 0) {
    return env.COORDINATOR.get(env.COORDINATOR.idFromName(mode.boundedExport?.(env) ? "private-export" : coordinatorName(index)));
  }

  // A request binding is per execution, not per coordinator process. Hash the exact wire
  // body instead of reserializing JSON: u64 snapshot pins can exceed JS integer precision.
  async function digest(text) {
    const bytes = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(text));
    return Array.from(new Uint8Array(bytes), byte => byte.toString(16).padStart(2, "0")).join("");
  }

  // Reject malformed UTF-8 rather than collapsing different byte sequences
  // to a replacement character before binding or forwarding the request.
  async function parseSubmission(request) {
    const bytes = await readLimitedBytes(request, MAX_QUERY_BYTES);
    if (bytes === null) return { error: refuse(413, "body_too_large") };
    try {
      const body = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
      return { body, parsed: JSON.parse(body) };
    } catch {
      return { error: refuse(400, "invalid_request") };
    }
  }

  async function binding(body, parsed, env, tenantId) {
    const scope = JSON.stringify([
      mode.local, env.TABLES_CATALOG, env.TABLE_URI_PREFIX, env.OUTPUT_URI_PREFIX, env.CONTROL_BUCKET,
      env.SYNTHETIC_PROFILE_SHA256,
    ]);
    const [request, profile] = await Promise.all([digest(body), digest(scope)]);
    // Turntable's local orders adapter re-runs preflight and sends its remaining time.
    // Only an already published *local* answer may ignore this one relative timer.
    // Require a lossless JSON round trip before deriving that secondary comparison.
    let completed = request;
    const input = parsed.query?.spec?.input;
    if (mode.local && parsed.query?.kind === "aggregate" && /^[0-9a-f]{64}$/.test(parsed.execution_id) &&
        typeof input?.table === "string" && /^[0-9a-f]{64}$/.test(input.table) &&
        Number.isSafeInteger(input.snapshot_version) && input.snapshot_version >= 0 &&
        parsed.deadline_at_ms === undefined && JSON.stringify(parsed) === body) {
      completed = await digest(JSON.stringify({ ...parsed, deadline_ms: null }));
    }
    return { request, profile, completed, ...(tenantId === null ? {} : { tenantId }) };
  }

  // Only explicit pre-dispatch refusals allow a fresh send. For instance, 503 stopped
  // can also be a settled cancellation, and a transport failure proves nothing.
  function beforeStart(status, answer, retryAfter) {
    if (status === 429 && ["global_budget_exhausted", "tenant_busy"].includes(answer?.error)) return true;
    if (status !== 503) return false;
    // Older coordinators also used ledger_unavailable with Retry-After for a possible charge.
    if (answer.error === "ledger_unavailable") return answer.detail?.retryable === true;
    if (answer.error === "stopped") {
      return retryAfter && (answer.detail?.retryable === true || answer.detail?.stopped_by);
    }
    return [
      "busy", "stop_unknown", "control_unavailable", "tenant_admission_unavailable",
      // Container and mode gates refuse before forwarding the coordinator POST.
      "coordinator_unavailable", "coordinator_drain_required", "container_unavailable",
      "container_in_local_entry", "container_not_ready", "start_record_unavailable", "container_config_stale",
      "private_intercept_failed", "private_intercept_unavailable", "private_export_unavailable",
      "private_not_enabled", "private_binding_missing", "private_configuration_invalid", "hosted_not_authorized",
      "invalid_coordinator_pool", "not_a_local_deployment", "hosted_settings_in_local_entry",
    ].includes(answer.error);
  }

  // One Durable Object per execution. The claim and alarm must commit before the first
  // coordinator POST. Unknown delivery is resolved by authenticated GET, never another POST.
  class Execution {
    constructor(ctx, env) {
      this.ctx = ctx;
      this.env = env;
    }

    async owner(id) {
      const store = this.ctx.storage;
      const [previous, saved] = await Promise.all([store.get("execution_id"), store.get("coordinator_index")]);
      if (previous !== undefined && previous !== id) return null;
      // Never guess a two-choice owner while the first placement is in flight.
      if (previous === undefined && (saved !== undefined || adaptive(this.env))) return null;
      const index = saved !== undefined ? saved : previous !== undefined ? 0 : candidates(id, width(this.env))[0];
      if (!Number.isInteger(index) || index < 0 || index >= width(this.env)) return null;
      return coordinator(this.env, index);
    }

    async claim(parsed, intent, submission) {
      const id = parsed.execution_id;
      const [first, second] = candidates(id, width(this.env));
      let decision;
      // External hints must never be issued from a retryable storage transaction.
      if (adaptive(this.env) && await this.ctx.storage.get("execution_id") === undefined) {
        const choice = await choose(this.env, first, second, submission);
        submission.release = choice.release;
        decision = { primary: first, secondary: second, choice: choice.index,
          primary_load: choice.primary_load, secondary_load: choice.secondary_load };
      }
      // Replays bind to the caller's exact bytes. A status repair must match what
      // the coordinator actually received, including any deadline added by choose().
      const wireRequest = submission.window && submission.window.body !== submission.body
        ? await digest(submission.window.body) : intent.request;
      return this.ctx.storage.transaction(async tx => {
        const saved = await tx.get(["execution_id", "coordinator_index", "request_v1", "answer"]);
        const previous = saved.get("request_v1");
        const finished = saved.get("answer");
        if (saved.size) {
          // Legacy ids and replies lack a request binding. Do not adopt them on first replay.
          if (!previous || saved.get("execution_id") !== id ||
              (finished && finished.request !== previous.request)) return { error: "execution_unbound" };
          if (previous.tenantId !== intent.tenantId) return { error: "execution_conflict" };
          if (finished && parsed.expected_fixture_root != null && finished.fixtureRoot !== parsed.expected_fixture_root) {
            return { error: "fixture_binding_mismatch" };
          }
          if (previous.profile !== intent.profile || (previous.request !== intent.request &&
              !(finished?.status === 200 && previous.completed === intent.completed))) {
            return { error: "execution_conflict" };
          }
          if (finished) return { finished };
        }
        // Bound executions created before the pool belong to coordinator zero.
        const index = saved.has("coordinator_index") ? saved.get("coordinator_index")
          : previous ? 0 : decision?.choice ?? first;
        if (!Number.isInteger(index) || index < 0 || index >= width(this.env)) return { unavailable: true };
        if (previous && !previous.retryable) return { pending: previous, index };
        const deadline = submission.window?.cutoff ?? Math.min(Date.now() + parsed.deadline_ms, parsed.deadline_at_ms ?? Infinity);
        const claim = { ...intent, wireRequest, attempt: (previous?.attempt ?? 0) + 1, cancelAt: deadline + 5000 };
        await tx.put({ execution_id: id, coordinator_index: index, request_v1: claim,
          ...(decision && { placement_decision: decision }) });
        await tx.setAlarm(claim.cancelAt);
        return { claim, index };
      });
    }

    async settle(claim, parsed, status, answer, retryAfter) {
      if (status === 200 ? answer?.state !== "published" || answer.execution_id !== parsed.execution_id
        : !Number.isInteger(status) || status < 400 || status > 599 || typeof answer?.error !== "string") {
        return refuse(500, "outcome_unknown");
      }
      // An uncertain outcome must not turn off the cancellation backstop.
      if (!["execution_in_progress", "execution_conflict", "outcome_unknown"].includes(answer.error)) {
        await this.ctx.storage.transaction(async tx => {
          const current = await tx.get("request_v1");
          if (current?.attempt !== claim.attempt || current.retryable || await tx.get("answer")) return;
          if (beforeStart(status, answer, retryAfter)) {
            await tx.put("request_v1", { ...claim, retryable: true });
            await tx.deleteAlarm();
          } else {
            await tx.put("answer", {
              status, body: answer, fixtureRoot: parsed.expected_fixture_root ?? null, request: claim.request,
            });
          }
        });
      }
      return json(answer, status, retryAfter ? { "retry-after": retryAfter } : {});
    }

    async fetch(request) {
      const caller = principal(request, this.env);
      if (!caller) {
        return refuse(401, "unauthorized");
      }
      const unauthorized = gate(this.env);
      if (unauthorized) return unauthorized;
      const url = new URL(request.url);
      if (request.method === "POST" && url.pathname === "/v1/queries") {
        const received = Date.now();
        const { body, parsed, error } = await parseSubmission(request);
        if (error) return error;
        return this.submit(body, parsed, caller, received);
      }
      const id = url.pathname.split("/")[3];
      if (!validExecutionId(id)) return refuse(400, "invalid_execution_id");
      const owner = await this.owner(id);
      if (!owner) return refuse(503, "coordinator_unavailable");
      return owner.fetch(
        new Request(`https://coordinator${url.pathname}`, {
          method: request.method,
          headers: { [COORDINATOR_HEADER]: caller.secret },
        }),
      );
    }

    async submit(body, parsed, caller, received) {
      if (!validExecutionId(parsed?.execution_id)) return refuse(400, "invalid_execution_id");
      if (!owns(caller, parsed.execution_id)) return refuse(403, "execution_scope");
      if (!Number.isSafeInteger(parsed.deadline_ms) || parsed.deadline_ms <= 0 ||
          !Number.isSafeInteger(Date.now() + parsed.deadline_ms + 5000) ||
          (parsed.deadline_at_ms != null && (!Number.isSafeInteger(parsed.deadline_at_ms) || parsed.deadline_at_ms < 0))) {
        return refuse(400, "invalid_deadline");
      }
      const intent = await binding(body, parsed, this.env, caller.id);
      // DO fetches can interleave during a hint lookup. Compare the complete
      // binding on overlap while leaving status, cancel and alarms available.
      if (this.submitting) {
        const same = this.submitting.request === intent.request && this.submitting.profile === intent.profile &&
          this.submitting.tenantId === intent.tenantId;
        return refuse(409, same ? "execution_in_progress" : "execution_conflict");
      }
      this.submitting = intent;
      const submission = { received, duration: parsed.deadline_ms, absolute: parsed.deadline_at_ms, body };
      try {
        return await this.dispatch(parsed, intent, submission, caller);
      } finally {
        this.submitting = null;
        if (submission.release) {
          // Best effort only. A slow release must never hold up the result.
          const released = submission.release();
          this.ctx.waitUntil?.(released);
        }
      }
    }

    async dispatch(parsed, intent, submission, caller) {
      const { error, finished, pending, claim, index, unavailable } = await this.claim(parsed, intent, submission);
      if (unavailable) return refuse(503, "coordinator_unavailable");
      if (error) return refuse(409, error);
      if (finished) return json(finished.body, finished.status);
      const headers = { [COORDINATOR_HEADER]: caller.secret };
      if (pending) {
        const response = await coordinator(this.env, index).fetch(
          new Request(`https://coordinator/v1/queries/${parsed.execution_id}`, { headers }),
        ).catch(() => null);
        if (response?.status !== 200 || response.headers.get("x-axon-query-sha256") !== (pending.wireRequest ?? pending.request)) {
          response?.body?.cancel().catch(() => {});
          return refuse(500, "outcome_unknown");
        }
        const result = await response.json().catch(() => null);
        if (["planning", "running", "cancelling"].includes(result?.state)) return refuse(409, "execution_in_progress");
        if (result?.state !== "finished") return refuse(500, "outcome_unknown");
        return this.settle(pending, parsed, result.status, result.answer);
      }
      if (submission.window && Date.now() >= submission.window.cutoff) {
        // No POST has left this object. Keep the binding and owner, but allow
        // another attempt and disarm the backstop for this unused claim.
        await this.ctx.storage.transaction(async tx => {
          const current = await tx.get("request_v1");
          if (current?.attempt !== claim.attempt || await tx.get("answer")) return;
          await tx.put("request_v1", { ...claim, retryable: true });
          await tx.deleteAlarm();
        });
        return refuse(504, "deadline_exceeded");
      }
      const body = submission.window?.body ?? submission.body;
      const response = await coordinator(this.env, index).fetch(
        new Request("https://coordinator/v1/queries", {
          method: "POST", headers: { ...headers, "content-type": "application/json" }, body,
        }),
      ).catch(() => null);
      if (!response) return refuse(500, "outcome_unknown");
      const answer = await response.json().catch(() => null);
      return await this.settle(claim, parsed, response.status, answer, response.headers.get("retry-after"));
    }

    async alarm() {
      const id = await this.ctx.storage.get("execution_id");
      if (!validExecutionId(id) || (await this.ctx.storage.get("answer"))) return;
      // The backstop cancel reaches the coordinator only past the mode's gate (hosted: the full
      // hosted authorization), like every other path.
      if (gate(this.env)) return;
      const owner = await this.owner(id);
      if (!owner) return;
      // A duplicate alarm from a refused attempt must not cancel a later admission.
      const intent = await this.ctx.storage.get("request_v1");
      if (intent?.retryable || intent?.cancelAt > Date.now()) return;
      const credential = alarmCredential(this.env, id, intent?.tenantId);
      if (!credential) return;
      await owner.fetch(
        new Request(`https://coordinator/v1/queries/${id}/cancel`, {
          method: "POST",
          headers: { [COORDINATOR_HEADER]: credential },
        }),
      );
    }
  }

  // The native executor route: the leaf secret, the mode's gate, then one NativeExecutor DO. The
  // private outbound adapter reuses this exact function, so it adds no second path to a container.
  async function routeNative(request, env) {
    const inner = new URL(request.url).pathname.slice("/native".length);
    if (!authorized(request, env.LEAF_SHARED_SECRET, LEAF_HEADER)) {
      return refuse(401, "unauthorized");
    }
    const unauthorized = gate(env);
    if (unauthorized) return unauthorized;
    const n = Math.max(1, Number.parseInt(env.NATIVE_INSTANCES ?? "1", 10) || 1);
    const instance = Math.floor(Math.random() * n);
    if (mode.boundedExport?.(env)) return refuse(404, "not_found");
    const stub = env.NATIVE_EXECUTOR.get(env.NATIVE_EXECUTOR.idFromName(`native-${instance}`));
    const forwarded = new URL(request.url);
    forwarded.pathname = inner;
    return stub.fetch(new Request(forwarded, request));
  }

  const handler = {
    async fetch(request, env) {
      const url = new URL(request.url);
      const path = url.pathname;
      // Public liveness: this Worker answers it itself (nothing billable behind it).
      // The private mode has no client-facing /native: only the internal NativeOutbound adapter
      // reaches routeNative. Rejected before any secret, gate or Durable Object lookup.
      if (mode.internalNativeOnly && (path === "/native" || path.startsWith("/native/"))) return refuse(404, "not_found");
      if (path === "/healthz" || path === "/native/healthz") return new Response("ok");
      if (path.startsWith("/native/")) return routeNative(request, env);
      if (!path.startsWith("/v1/")) return refuse(404, "not_found");
      const caller = principal(request, env);
      if (!caller || (mode.internalNativeOnly && env.AXON_TENANTS !== undefined)) {
        return refuse(401, "unauthorized");
      }
      const unauthorized = gate(env);
      if (unauthorized) return unauthorized;
      const bounded = mode.boundedExport?.(env);
      if (bounded && url.search) return refuse(404, "not_found");
      if (bounded && mode.exportControlPath(path)) return coordinator(env).fetch(request);
      if (path === "/v1/metrics") {
        const response = await coordinator(env).fetch(new Request(`https://coordinator${path}`, request));
        if (width(env) === 1) return response;
        const scoped = new Response(response.body, response);
        scoped.headers.set("x-axon-coordinator-index", "0");
        scoped.headers.set("x-axon-coordinator-instances", String(width(env)));
        return scoped;
      }
      if (path === "/v1/queries" || path === "/v1/estimates") {
        const estimating = path === "/v1/estimates";
        if (request.method !== "POST") return refuse(405, "method_not_allowed", { allow: "POST" });
        if (!estimating && !bounded) {
          const stopped = await stopRefusal(env);
          if (stopped) return stopped;
        }
        let requestHeaders = request.headers;
        if (bounded) {
          requestHeaders = new Headers(requestHeaders);
          requestHeaders.set(PRIVATE_EXPORT_ARRIVED_HEADER, String(Date.now()));
        }
        const { body, parsed, error } = await parseSubmission(request);
        if (error) return error;
        if (!owns(caller, parsed?.execution_id)) return refuse(403, "execution_scope");
        const root = parsed?.expected_fixture_root;
        // Do not let an assertion select where any container reads.
        if (root != null && (mode.local || typeof root !== "string" || root.length === 0 || root !== env.TABLE_URI_PREFIX)) {
          return refuse(409, "fixture_binding_mismatch");
        }
        if (estimating) {
          const response = await coordinator(env).fetch(new Request("https://coordinator/v1/estimates", {
            method: "POST", headers: requestHeaders, body,
          }));
          if (root == null || !response.ok) return response;
          const headers = new Headers(response.headers);
          headers.set("x-axon-benchmark-worker-root", env.TABLE_URI_PREFIX);
          return new Response(response.body, { status: response.status, headers });
        }
        const id = parsed?.execution_id;
        if (!validExecutionId(id)) return refuse(400, "invalid_execution_id");
        if (bounded) {
          return coordinator(env).fetch(new Request("https://coordinator/v1/queries", {
            method: "POST", headers: requestHeaders, body,
          }));
        }
        const execution = env.EXECUTION.get(env.EXECUTION.idFromName(executionKey(caller, id)));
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
        if (bounded) return coordinator(env).fetch(request);
        const execution = env.EXECUTION.get(env.EXECUTION.idFromName(executionKey(caller, match[1])));
        return execution.fetch(new Request(`https://execution${path}`, request));
      }
      return refuse(404, "not_found");
    },
  };

  return { ContainerProcess, CoordinatorContainer, NativeExecutor, Execution, PlacementHints, handler, routeNative };
}
