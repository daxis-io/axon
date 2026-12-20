// Local qualification entry. The read bridge is the exact reviewed #290 input.
import preflight from "./fixtures/count-scoped-preflight-38d1bc61.js";
import harness from "./harness.mjs";
import { admit, reservationKey } from "./gate.js";

export { AdmissionLifecycle, CountCoordinatorStore } from "./harness.mjs";

const counts = { puts: 0, deletes: 0 };
const arrivals = [];
const storeCalls = [];
const admissions = [];
const admin = new Set(["/lc/status", "/lc/acquireGeneration", "/lc/installStop", "/r2/get"]);
const digest = /^[0-9a-f]{64}$/;
const reply = value => Response.json(value, { headers: { "cache-control": "no-store" } });

async function create(env, store, request, text) {
  const key = reservationKey(env);
  const fields = ["deadline_at_ms", "leaf_read_bytes", "planning_read_bytes", "profile_sha256", "reserved_table_read_bytes"];
  const { op, args, ...extra } = JSON.parse(text);
  if (op !== "create" || !args || args.key !== key ||
      typeof args.body_hex !== "string" || !/^(?:[0-9a-f]{2})+$/.test(args.body_hex) ||
      Object.keys(extra).length || Object.keys(args).sort().join() !== "body_hex,key") return reply({ status: "rejected", reason: "bad_create" });
  const bytes = Uint8Array.from(args.body_hex.match(/../g), byte => Number.parseInt(byte, 16));
  const body = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
  const receipt = JSON.parse(body);
  if (!receipt || Object.keys(receipt).sort().join() !== fields.join() ||
      typeof receipt.profile_sha256 !== "string" || !digest.test(receipt.profile_sha256) ||
      !fields.filter(field => field !== "profile_sha256").every(field => Number.isSafeInteger(receipt[field]) && receipt[field] > 0) ||
      receipt.reserved_table_read_bytes !== receipt.planning_read_bytes + receipt.leaf_read_bytes) {
    return reply({ status: "rejected", reason: "bad_receipt" });
  }
  const bound = await store.binding();
  if (bound.status !== "bound" || bound.role !== "coordinator" || bound.root !== env.COUNT_STORE_ROOT ||
      bound.execution_id !== env.COUNT_STORE_EXECUTION_ID ||
      request.headers.get("x-axon-count-root") !== bound.root ||
      request.headers.get("x-axon-count-execution") !== bound.execution_id ||
      request.headers.get("x-axon-count-owner") !== env.COUNT_STORE_OWNER_SHA256) {
    return reply({ status: "rejected", reason: "scope_mismatch" });
  }

  // The create can only follow a clear STOP read. Recheck for callers of the create route itself.
  const stop = await store.get({ key: "_ops/stop.json" });
  if (stop.status !== "absent") return reply({ status: stop.status === "ok" ? "stopped" : "stop_unknown" });
  if (Date.now() >= receipt.deadline_at_ms) return reply({ status: "rejected", reason: "deadline" });

  storeCalls.push({ op: "create", key });
  const outcome = await admit(env, counts, {
    key, body, epoch: 1, generation: 1,
    fault: env.COUNT_QUALIFICATION_FAULT || null,
  });
  admissions.push({ body, ...outcome });
  if (outcome.status === "crashed" && outcome.stage === "after-put") {
    return new Response("{", { headers: { "content-type": "application/json" } });
  }
  if (outcome.status === "settled" && outcome.created && outcome.disposition === "settled") {
    return reply({ status: "created", etag: outcome.receipt.etag, size: outcome.receipt.bytes });
  }
  if (outcome.reason === "stopped") return reply({ status: "stopped" });
  if (outcome.status === "collision" || outcome.reason === "duplicate_action" ||
      (outcome.status === "tracked" && outcome.state === "settled")) return reply({ status: "conflict" });
  return reply({ status: "unknown", attempted: true });
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/receiver-evidence" && request.method === "GET") {
      return reply({ arrivals, storeCalls, admissions, counts });
    }
    if (url.pathname !== "/v1/count-store") {
      return request.method === "POST" && !url.search && admin.has(url.pathname)
        ? harness.fetch(request, env) : new Response(null, { status: 404 });
    }
    arrivals.push(request.method);
    if (request.method !== "POST" || url.search) return new Response(null, { status: 404 });
    const store = Object.fromEntries(["binding", "head", "get"].map(op => [op, (...args) => {
      storeCalls.push({ op, key: args[0]?.key ?? null });
      return env.STORE_COORDINATOR[op](...args);
    }]));
    try {
      // The preflight already bounds reads. Bound the one extra wire request before parsing it.
      const reader = request.body?.getReader();
      if (!reader) return new Response(null, { status: 400 });
      const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
      let size = 0;
      let text = "";
      try {
        for (;;) {
          const { done, value } = await reader.read();
          if (done) break;
          size += value.byteLength;
          if (size > 2048) return new Response(null, { status: 413 });
          text += decoder.decode(value, { stream: true });
        }
        text += decoder.decode();
      } finally {
        void reader.cancel().catch(() => {});
      }
      if (text === '{"op":"binding"}' || JSON.parse(text)?.op === "get") {
        return preflight.fetch(new Request(request.url, { method: "POST", headers: request.headers, body: text }),
          { COUNT_COORDINATOR_STORE: store });
      }
      return await create(env, store, request, text);
    } catch {
      return new Response(null, { status: 503 });
    }
  },
};
