import { WorkerEntrypoint } from "cloudflare:workers";
// Local qualification entry. The read bridge is the exact reviewed #290 input.
import preflight from "./fixtures/count-scoped-preflight-38d1bc61.js";
import harness from "./harness.mjs";
import { MarkerAdmissionLifecycle, markerScope, releaseEnabled, fullSuccessorEnabled } from "./marker-lifecycle.mjs";
import { admit, lifecycleStub, reservationKey, sha256Hex } from "./gate.js";

import { exchangeEnabled, fields, same } from "./joined-exchange.mjs";
import { settlementEnabled } from "./joined-stop.mjs";

import { observeWriter, writerEnabled } from "./joined-writer.mjs";

export { MarkerAdmissionLifecycle };
export { CountDispatch } from "../../src/count-dispatch.js";

function lifecycle(env, method, ...args) {
  const stub = lifecycleStub(env);
  return fullSuccessorEnabled(env) ? stub.successorCall(method, ...args) : stub[method](...args);
}

export class JoinedLeafAuthority extends WorkerEntrypoint {
  authorize(body, allocation) {
    return lifecycle(this.env, "joinedLeaf", "authorize", body, allocation);
  }
  table(allocation, event) {
    return lifecycle(this.env, "joinedLeaf", "table", allocation, event);
  }
  put(key, body, options, allocation) {
    return lifecycle(this.env, "joinedLeaf", "put", key, body, options, allocation);
  }
  async fetch(request) {
    const url = new URL(request.url);
    if (request.method !== "GET" || url.pathname !== "/v1/status" || url.search) {
      return new Response(null, { status: 404 });
    }
    return new Response(null, {
      status: await lifecycle(this.env, "joinedStopStatus"),
      headers: { "x-axon-stop-root-v1": this.env.COUNT_MARKER_OUTPUT_ROOT, "cache-control": "no-store" },
    });
  }
}
export { AdmissionLifecycle, CountCoordinatorStore } from "./harness.mjs";

const counts = { puts: 0, deletes: 0 };
const arrivals = [];
const storeCalls = [];
const admissions = [];
let admissionDispatches = 0;
const captureCalls = [];
const admin = new Set(["/lc/status", "/lc/stopAck", "/lc/stopAckRows", "/lc/writeCount", "/lc/driftForTest", "/lc/acquireGeneration", "/lc/installStop", "/r2/get"]);
const digest = /^[0-9a-f]{64}$/;
const reply = (value, status = 200) => Response.json(value, { status, headers: { "cache-control": "no-store" } });

async function boundedBytes(request, cap) {
  const chunks = [];
  let size = 0;
  for await (const chunk of request.body ?? []) {
    size += chunk.byteLength;
    if (size > cap) throw new Error("receiver_body_limit");
    chunks.push(chunk);
  }
  const bytes = new Uint8Array(size);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return bytes;
}

async function create(env, store, request, text, writer) {
  const key = reservationKey(env);
  const fields = ["deadline_at_ms", "leaf_read_bytes", "planning_read_bytes", "profile_sha256", "reserved_table_read_bytes"];
  const { op, args, ...extra } = JSON.parse(text);
  if (op !== "create" || !args || args.key !== key ||
      typeof args.body_hex !== "string" || !/^(?:[0-9a-f]{2})+$/.test(args.body_hex) ||
      Object.keys(extra).length || Object.keys(args).sort().join() !== "body_hex,key") return reply({ status: "rejected", reason: "bad_create" });
  const bytes = Uint8Array.from(args.body_hex.match(/../g), byte => Number.parseInt(byte, 16));
  let body;
  let receipt;
  try {
    body = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
    receipt = JSON.parse(body);
  } catch {
    return reply({ status: "rejected", reason: "bad_receipt" });
  }
  if (!receipt || Object.keys(receipt).sort().join() !== fields.join() ||
      typeof receipt.profile_sha256 !== "string" || !digest.test(receipt.profile_sha256) ||
      !fields.filter(field => field !== "profile_sha256").every(field => Number.isSafeInteger(receipt[field]) && receipt[field] > 0) ||
      receipt.reserved_table_read_bytes !== receipt.planning_read_bytes + receipt.leaf_read_bytes) {
    return reply({ status: "rejected", reason: "bad_receipt" });
  }
  if (env.COUNT_CAPTURE_IDENTITY) {
    const pin = JSON.parse(env.COUNT_CAPTURE_IDENTITY);
    if (receipt.deadline_at_ms !== pin.deadline_at_ms || await sha256Hex(bytes) !== pin.receipt_sha256) {
      return reply({ status: "rejected", reason: "capture_identity" });
    }
  }
  if (writer && receipt.profile_sha256 !== writer.profile_sha256) {
    return reply({ status: "rejected", reason: "writer_profile" });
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
  const successor = env.COUNT_RELEASE_RESERVATION_ONLY === "1" || fullSuccessorEnabled(env);
  if (successor && env.COUNT_QUALIFICATION_FAULT === "stop-before-successor-authority") {
    await (await env.HOLD.fetch("http://hold/successor-admission")).arrayBuffer();
  }
  const outcome = successor ? await lifecycleStub(env).admitSuccessor({ key, body }, writer) : await admit(env, counts, {
    key, body, epoch: 1, generation: 1, writer,
    fault: env.COUNT_QUALIFICATION_FAULT || null,
    beforePut: async () => {
      admissionDispatches++;
      if (env.COUNT_QUALIFICATION_FAULT === "hold-before-put") {
        await (await env.HOLD.fetch("http://hold/dispatch")).arrayBuffer();
      }
    },
  });
  if (successor) {
    counts.puts += outcome.writes;
    admissionDispatches += outcome.dispatches;
  }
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
  if (outcome.status === "refused" && ["scope", "authority", "boundary"].includes(outcome.stage)) {
    return reply({ status: "rejected", reason: outcome.reason });
  }
  return reply({ status: "unknown", attempted: true });
}

function markerHeaders(env, headers) {
  return headers.get("x-axon-count-root") === env.COUNT_STORE_ROOT &&
    headers.get("x-axon-count-execution") === env.COUNT_STORE_EXECUTION_ID &&
    headers.get("x-axon-count-owner") === env.COUNT_STORE_OWNER_SHA256 &&
    headers.get("x-axon-count-marker-owner") === env.COUNT_MARKER_OWNER &&
    headers.get("x-axon-count-output-root") === env.COUNT_MARKER_OUTPUT_ROOT &&
    headers.get("x-axon-count-control") === env.COUNT_MARKER_CONTROL;
}

async function markerCall(env, store, { op, args, ...extra }) {
  const { legacy, marker, slot } = markerScope(env);
  if (!args || Object.keys(extra).length) return reply({ status: "rejected", reason: "bad_marker_request" });
  const fields = Object.keys(args).sort().join();
  if (op === "get" && fields === "key" && [legacy, marker, slot].includes(args.key)) {
    const result = await store.get(args);
    if (result.status !== "ok") return reply(result);
    const { body, ...metadata } = result;
    return reply({ ...metadata, body: Array.from(body, b => b.toString(16).padStart(2, "0")).join("") });
  }
  const allowed = args.key === marker ? ["create", "remove"] : args.key === slot ? ["create", "cas"] : [];
  if (!allowed.includes(op)) return reply({ status: "rejected", reason: "out_of_scope" });
  const expected = { create: "body_hex,key", cas: "body_hex,etag,key", remove: "key" };
  if (!Object.hasOwn(expected, op) || fields !== expected[op] ||
      (op !== "remove" && (typeof args.body_hex !== "string" || !/^(?:[0-9a-f]{2})+$/.test(args.body_hex)))) {
    return reply({ status: "rejected", reason: "bad_marker_request" });
  }
  const bound = await store.binding();
  if (bound.status !== "bound" || bound.role !== "coordinator" || bound.root !== env.COUNT_STORE_ROOT ||
      bound.execution_id !== env.COUNT_STORE_EXECUTION_ID) return reply({ status: "rejected", reason: "scope_mismatch" });
  storeCalls.push({ op, key: args.key });
  return reply(await lifecycle(env, "markerEffect", { op, ...args }));
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const successor = env.COUNT_RELEASE_RESERVATION_ONLY === "1";
    if (successor && (!releaseEnabled(env) || url.pathname !== "/v1/count-store" && url.pathname !== "/receiver-evidence")) {
      return new Response(null, { status: 404 });
    }
    if (exchangeEnabled(env) && request.method === "POST" && !url.search) {
      if (url.pathname === "/probe-native/v3/tasks" && env.COUNT_NATIVE && env.LEAF_SHARED_SECRET &&
          request.headers.get("x-leaf-shared-secret") === env.LEAF_SHARED_SECRET) {
        try {
          const bytes = await boundedBytes(request, 8192);
          if (await lifecycle(env, "joinedNative", "authorize", bytes) !== true) return reply({ error: "native_grant" }, 403);
          const native = env.COUNT_NATIVE.fetch("http://native/v3/tasks", { method: "POST",
            headers: { "content-type": "application/json", "x-leaf-shared-secret": env.LEAF_SHARED_SECRET },
            body: bytes });
          if (!settlementEnabled(env)) return native;
          const drained = (async () => {
            const response = await native;
            const body = await boundedBytes(response, 8192);
            if (response.status === 200) {
              const decoder = new TextDecoder("utf-8", { fatal: true });
              const result = JSON.parse(decoder.decode(body));
              const task = JSON.parse(decoder.decode(bytes));
              // Only a terminal v3 reply for this dispatch proves drain. An HTTP bridge error or
              // a transport timeout can arrive while the native process still has work in flight.
              if (fields(result, "contract_version,identity,outcome") && result.contract_version === 3 &&
                  same(result.identity, task.identity) &&
                  (fields(result.outcome, "Ok") || fields(result.outcome, "Err"))) {
                await lifecycle(env, "recordNativeDrain", await sha256Hex(bytes),
                  writerEnabled(env) ? await sha256Hex(body) : undefined);
              }
            }
            return new Response(body, { status: response.status, headers: response.headers });
          })();
          ctx.waitUntil(drained.then(() => {}, () => {}));
          return await drained;
        } catch {
          return reply({ error: "native_ack_unknown" }, 503);
        }
      }
      if (url.pathname === "/reducer/v1/count-store") {
        const task = request.headers.get("x-axon-count-reducer-task");
        if (!digest.test(task ?? "") || !digest.test(env.COUNT_REDUCER_CALLER ?? "") ||
            request.headers.get("x-axon-count-reducer-caller") !== env.COUNT_REDUCER_CALLER ||
            request.headers.get("x-axon-count-root") !== env.COUNT_STORE_ROOT ||
            request.headers.get("x-axon-count-execution") !== env.COUNT_STORE_EXECUTION_ID) {
          return reply({ status: "rejected", reason: "native_caller" });
        }
        try {
          const body = await boundedBytes(request, 9216);
          const effect = lifecycle(env, "joinedNative", "store", JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(body)), task);
          ctx.waitUntil(effect.then(() => {}, () => {}));
          return reply(await effect);
        } catch {
          return reply({ status: "unknown", attempted: true });
        }
      }
    }
    if (env.COUNT_EXECUTION_PROBE === "1" &&
        ["/probe-leaf/v3/count", "/probe-native/v3/tasks"].includes(url.pathname)) {
      const role = url.pathname.startsWith("/probe-leaf/") ? "leaf" : "native";
      if (env.COUNT_JOINED_DISPATCH === "1" && role === "leaf" && request.method === "POST" && !url.search) {
        return env.COUNT_DISPATCH.fetch(new Request(new URL("/v3/count", url), request));
      }
      await lifecycleStub(env).taskArrival(role);
      return reply({ status: "rejected", reason: "execution_dispatch_prohibited" }, 403);
    }
    if (url.pathname === "/receiver-evidence" && request.method === "GET") {
      return reply({ arrivals, storeCalls, admissions, counts, admissionDispatches });
    }
    if (url.pathname !== "/v1/count-store") {
      if (fullSuccessorEnabled(env)) {
        return url.pathname === "/marker-journal" && request.method === "POST" && !url.search
          ? reply(await lifecycle(env, "markerJournal")) : new Response(null, { status: 404 });
      }
      if (env.COUNT_MARKER_OWNER && request.method === "POST" && !url.search) {
        const stub = lifecycleStub(env);
        if (url.pathname === "/capture-evidence") return reply(captureCalls);
        if (url.pathname === "/marker-journal") return reply(await stub.markerJournal());
        if (url.pathname === "/lc/settleJoinedStop" && settlementEnabled(env)) {
          try {
            const body = await boundedBytes(request, 256);
            return reply(await stub.settleJoinedStop(JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(body))));
          } catch {
            return reply({ status: "unknown", attempted: true });
          }
        }
        if (url.pathname === "/lc/stopAck" && releaseEnabled(env)) return reply(await stub.verifiedJoinedStopAck());
        if (url.pathname === "/lc/releaseJoinedStop" && releaseEnabled(env)) {
          try {
            const body = await boundedBytes(request, 256);
            return reply(await stub.releaseJoinedStop(JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(body))));
          } catch {
            return reply({ status: "unknown", attempted: true });
          }
        }
        if (url.pathname === "/lc/joinedWriterProof" && writerEnabled(env)) return reply(await stub.joinedWriterProof());
        if (url.pathname === "/lc/releaseGeneration") return reply(await stub.releaseGeneration(await request.json()));
      }
      return request.method === "POST" && !url.search && admin.has(url.pathname)
        ? harness.fetch(request, env) : new Response(null, { status: 404 });
    }
    arrivals.push(request.method);
    if (request.method !== "POST" || url.search) return new Response(null, { status: 404 });
    if ((request.headers.get("x-axon-count-capture") === "1") !== Boolean(env.COUNT_CAPTURE_IDENTITY)) {
      return reply({ status: "rejected", reason: "capture_pin_required" });
    }
    if (env.COUNT_CAPTURE_IDENTITY) {
      const pin = JSON.parse(env.COUNT_CAPTURE_IDENTITY);
      if (!digest.test(pin.receipt_sha256) || !digest.test(pin.manifest_sha256) ||
          !Number.isSafeInteger(pin.deadline_at_ms) || pin.deadline_at_ms <= 0 ||
          request.headers.get("x-axon-count-capture-manifest") !== pin.manifest_sha256) {
        return reply({ status: "rejected", reason: "capture_identity" });
      }
    }
    const store = Object.fromEntries(["binding", "head", "get"].map(op => [op, (...args) => {
      storeCalls.push({ op, key: args[0]?.key ?? null });
      return env.STORE_COORDINATOR[op](...args);
    }]));
    try {
      const verifyWriter = writerEnabled(env);
      if (!verifyWriter && (env.COUNT_JOINED_WRITER === "1" || request.headers.has("x-axon-count-writer-token") ||
          request.headers.has("x-axon-count-writer-boot"))) {
        return reply({ status: "rejected", reason: "writer_disabled" });
      }
      const writer = verifyWriter ? await observeWriter(env, request.headers) : null;
      if (verifyWriter && !writer) return reply({ status: "rejected", reason: "writer_unverified" });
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
          if (size > (env.COUNT_MARKER_OWNER ? 9216 : 2048)) return reply({ status: "rejected", reason: "body_too_large" });
          text += decoder.decode(value, { stream: true });
        }
        text += decoder.decode();
      } finally {
        void reader.cancel().catch(() => {});
      }
      const wire = JSON.parse(text);
      if (env.COUNT_MARKER_OWNER && !markerHeaders(env, request.headers)) {
        return reply({ status: "rejected", reason: "scope_mismatch" });
      }
      if (text === '{"op":"binding"}' ||
          (wire?.op === "get" && (!env.COUNT_MARKER_OWNER || wire.args?.key === "_ops/stop.json"))) {
        const response = await preflight.fetch(new Request(request.url, { method: "POST", headers: request.headers, body: text }),
          { COUNT_COORDINATOR_STORE: store });
        if (env.COUNT_QUALIFICATION_FAULT === "hold-preflight") {
          await (await env.HOLD.fetch("http://hold/preflight")).arrayBuffer();
        }
        return response;
      }
      if (wire?.op === "capture_lane" && exchangeEnabled(env) && fields(wire, "args,op") && fields(wire.args, "")) {
        return reply(await lifecycleStub(env).exchangeLane(writer, successor || fullSuccessorEnabled(env)));
      }
      if (successor && (wire?.op !== "create" || wire.args?.key !== reservationKey(env))) {
        return reply({ status: "rejected", reason: "successor_reservation_only" });
      }
      const nonce = request.headers.get("x-axon-count-execution-nonce");
      if (nonce !== null) {
        if (env.COUNT_EXECUTION_PROBE !== "1" || !/^[0-9a-f]{32}$/.test(nonce)) {
          return reply({ status: "rejected", reason: "execution_probe_disabled" });
        }
        if (env.COUNT_JOINED_DISPATCH === "1" && (!env.LEAF_SHARED_SECRET ||
            request.headers.get("x-leaf-shared-secret") !== env.LEAF_SHARED_SECRET)) {
          return reply({ status: "rejected", reason: "execution_transport" });
        }
        const effect = lifecycle(env, "executionCall", nonce, wire);
        ctx.waitUntil(effect.then(() => {}, () => {}));
        const result = await effect;
        storeCalls.push({ op: wire.op, key: wire.args?.key ?? null, status: result.status, reason: result.reason });
        return reply(result);
      }
      if (env.COUNT_MARKER_OWNER && ["capture_begin", "capture_abandon", "capture_check", "capture_prove", "capture_finish", "capture_release"].includes(wire?.op) &&
          Object.keys(wire).sort().join() === "args,op") {
        const effect = (async () => {
          const fault = env.COUNT_QUALIFICATION_FAULT;
          if (wire.op === "capture_check" && fault === "hold-capture-check" &&
              captureCalls.some(call => call.op === "capture_check")) {
            await (await env.HOLD.fetch("http://hold/capture-check")).arrayBuffer();
          }
          if (wire.op === "capture_finish" && fault === "lose-finish-before-do") {
            captureCalls.push({ op: wire.op, status: "lost_before_authority", at_ms: Date.now() });
            return new Response("{");
          }
          const result = await lifecycle(env, "capturePhase", wire.op, wire.args, writer);
          captureCalls.push({ op: wire.op, status: result.status, reason: result.reason, at_ms: Date.now() });
          if (result.status === "ok" && wire.op === "capture_begin" && fault === "hold-capture-ack") {
            await (await env.HOLD.fetch("http://hold/capture-ack")).arrayBuffer();
          }
          if (result.status === "ok" && wire.op === "capture_finish" && fault === "hold-finish-ack") {
            await (await env.HOLD.fetch("http://hold/finish-ack")).arrayBuffer();
          }
          if (result.status === "ok" && wire.op === "capture_finish" && fault === "lose-finish-ack") {
            return new Response("{");
          }
          return reply(result);
        })();
        ctx.waitUntil(effect.then(() => {}, () => {}));
        return await effect;
      }
      if (env.COUNT_MARKER_OWNER && (wire.op !== "create" || wire.args?.key !== reservationKey(env))) {
        const effect = markerCall(env, store, wire);
        ctx.waitUntil(effect.then(() => {}, () => {}));
        return await effect;
      }
      const effect = create(env, store, request, text, writer);
      if (env.COUNT_QUALIFICATION_FAULT === "hold-before-put") {
        // Keep the dispatched fixture write alive when the native HTTP client times out.
        ctx.waitUntil(effect.then(() => {}, () => {}));
      }
      return await effect;
    } catch {
      return new Response(null, { status: 503 });
    }
  },
};
