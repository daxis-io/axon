import { WorkerEntrypoint } from "cloudflare:workers";
import { refuse, stopRecordAddress, stopRefusal } from "./lib.js";

// Match the normal-build WASM leaf's request limit.
const MAX_BODY = 1024 * 1024;
const MAX_RECEIPT = 1024;
const encoder = new TextEncoder();
const digest = (value) => typeof value === "string" && value.length === 64 && /^[0-9a-f]{64}$/.test(value);
const positive = (value) => Number.isSafeInteger(value) && value > 0;
const hashTask = async (body) => Array.from(new Uint8Array(await crypto.subtle.digest("SHA-256", body)),
  byte => byte.toString(16).padStart(2, "0")).join("");

function decodeDigest(value) {
  if (!digest(value)) return null;
  const bytes = new Uint8Array(32);
  for (let i = 0; i < bytes.length; i++) {
    bytes[i] = Number.parseInt(value.slice(2 * i, 2 * i + 2), 16);
  }
  return bytes;
}

async function readBody(request) {
  if (Number(request.headers.get("content-length")) > MAX_BODY) return null;
  const chunks = [];
  let size = 0;
  for await (const chunk of request.body ?? []) {
    size += chunk.byteLength;
    if (size > MAX_BODY) return null;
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

export class CountDispatch extends WorkerEntrypoint {
  async fetch(request) {
    const url = new URL(request.url);
    if (request.method !== "POST" || url.pathname !== "/v3/count" || url.search) {
      return refuse(404, "not_found");
    }
    const env = this.env;
    const owner = env.COUNT_OWNER_SHA256;
    const signingKey = decodeDigest(env.COUNT_DISPATCH_HMAC_KEY);
    const address = stopRecordAddress(env.OUTPUT_URI_PREFIX);
    const route = env.COUNT_DISPATCH_MODE;
    const budget = route === "authority-budget";
    if (!digest(owner) || !signingKey || !address || address.root !== env.OUTPUT_URI_PREFIX ||
        !env.COUNT_LEAF || (budget
          ? env.CONTROL !== undefined || typeof env.COUNT_LEAF.runCount !== "function" ||
            typeof env.COUNT_DISPATCH_AUTHORITY?.spendDispatch !== "function" ||
            typeof env.STOP_STATUS?.fetch !== "function"
          : route !== undefined || !env.CONTROL)) {
      return refuse(503, "count_dispatch_not_configured");
    }
    if (!budget && ["x-axon-count-epoch", "x-axon-count-generation"].some(name => request.headers.has(name))) {
      return refuse(503, "count_dispatch_not_configured");
    }
    const signature = decodeDigest(request.headers.get("x-axon-count-signature-v1"));
    const profile = request.headers.get("x-axon-count-profile-sha256");
    const claimed = request.headers.get("x-axon-count-read-bytes");
    const allowance = Number(claimed);
    if (!signature || !digest(profile) || !positive(allowance) || String(allowance) !== claimed) {
      return refuse(401, "unauthorized");
    }

    let body;
    try {
      body = await readBody(request);
    } catch {
      return refuse(400, "invalid_task_json");
    }
    if (!body) return refuse(413, "body_too_large");
    // The coordinator signs its serialized request. The exact bytes include execution and deadline.
    const prefix = encoder.encode(`axon-count-dispatch-v1\n${owner}\n${profile}\n${claimed}\n`);
    const signed = new Uint8Array(prefix.byteLength + body.byteLength);
    signed.set(prefix);
    signed.set(body, prefix.byteLength);
    const key = await crypto.subtle.importKey("raw", signingKey,
      { name: "HMAC", hash: "SHA-256" }, false, ["verify"]);
    if (!await crypto.subtle.verify("HMAC", key, signature, signed)) {
      return refuse(401, "unauthorized");
    }

    let task;
    try {
      task = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(body));
    } catch {
      return refuse(400, "invalid_task_json");
    }
    const execution = task?.identity?.execution_id;
    const deadline = task?.deadline_at_ms;
    if (task?.contract_version !== 3 || !digest(execution) || !positive(deadline)) {
      return refuse(400, "invalid_count_dispatch");
    }
    if (Date.now() >= deadline) return refuse(408, "count_expired");

    if (budget) {
      const epoch = request.headers.get("x-axon-count-epoch");
      const generation = request.headers.get("x-axon-count-generation");
      if (![epoch, generation].every(value => positive(Number(value)) && String(Number(value)) === value)) {
        return refuse(400, "invalid_count_dispatch");
      }
      const taskHash = await hashTask(body);
      const refusal = await this.#authorize({
        scope: address.root, epoch: Number(epoch), generation: Number(generation),
        owner_sha256: owner, profile_sha256: profile, leaf_read_bytes: allowance, deadline_at_ms: deadline,
        task_sha256: taskHash, task_bytes: body.byteLength, identity: task.identity,
      });
      if (refusal) return refusal;
      if (Date.now() >= deadline) return refuse(408, "count_expired");
      return env.COUNT_LEAF.runCount(body, `${taskHash}:${allowance}`);
    }

    const receiptKey = `${address.prefix}_ops/count-admission-v1/${owner}/${execution}`;
    if (encoder.encode(receiptKey).byteLength > 1024) return refuse(503, "count_dispatch_not_configured");
    let receipt;
    try {
      const object = await env.CONTROL.get(receiptKey);
      if (object === null) return refuse(403, "count_admission_missing");
      if (object.size > MAX_RECEIPT) return refuse(403, "count_admission_invalid");
      receipt = await object.json();
    } catch {
      return refuse(503, "count_admission_unknown");
    }
    const leafBytes = receipt?.leaf_read_bytes;
    const planningBytes = receipt?.planning_read_bytes;
    const reserved = receipt?.reserved_table_read_bytes;
    if (receipt?.profile_sha256 !== profile || !positive(leafBytes) || !positive(planningBytes) ||
        !positive(reserved) || reserved - planningBytes !== leafBytes) {
      return refuse(403, "count_admission_invalid");
    }
    if (receipt.deadline_at_ms !== deadline) return refuse(403, "count_deadline_mismatch");
    if (leafBytes !== allowance) return refuse(403, "count_allowance_mismatch");

    const stopped = await stopRefusal(env);
    if (stopped) return stopped;
    const hashHex = await hashTask(body);
    if (Date.now() >= deadline) return refuse(408, "count_expired");
    return env.COUNT_LEAF.runCount(body, `${hashHex}:${leafBytes}`);
  }

  async #authorize(proof) {
    const remaining = proof.deadline_at_ms - Date.now();
    if (remaining <= 0) return refuse(408, "count_expired");
    const unknown = refuse(503, "count_dispatch_unknown");
    const until = Date.now() + Math.min(750, remaining);
    let timer;
    try {
      return await Promise.race([
        new Promise(resolve => { timer = setTimeout(() => resolve(unknown), Math.min(750, remaining)); }),
        (async () => {
          const ack = await this.env.COUNT_DISPATCH_AUTHORITY.spendDispatch(proof);
          if (Date.now() >= until) return unknown;
          if (ack?.ok !== true || ack.spent !== true || Object.keys(ack).length !== 2) {
            if (ack?.ok === false && ack.error === "stopped") return refuse(503, "stopped");
            if (ack?.ok === false && ack.error === "deadline") return refuse(408, "count_expired");
            return refuse(403, "count_dispatch_refused");
          }
          const stop = await this.env.STOP_STATUS.fetch("https://stop.internal/v1/status");
          if (Date.now() >= until || stop.headers.get("x-axon-stop-root-v1") !== proof.scope ||
              stop.headers.get("x-axon-count-owner") !== proof.owner_sha256 ||
              stop.headers.get("x-axon-count-execution") !== proof.identity.execution_id) {
            return refuse(503, "stop_unknown");
          }
          if (stop.status === 204) return null;
          return refuse(503, stop.status === 423 ? "stopped" : "stop_unknown");
        })(),
      ]);
    } catch {
      return unknown;
    } finally {
      clearTimeout(timer);
    }
  }
}

export default { fetch: () => refuse(404, "not_found") };
