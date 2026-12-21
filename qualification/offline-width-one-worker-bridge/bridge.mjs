import {canonical, OUTPUT_ROOT, STOP_URL} from "./wire.mjs";

const jsonError = (status, error) => Response.json({error}, {status});
const decoder = new TextDecoder("utf-8", {fatal: true, ignoreBOM: true});

async function limitedBody(message, limit, signal) {
  const reader = message.body?.getReader();
  if (!reader) return new Uint8Array();
  const cancel = () => { void reader.cancel().catch(() => {}); };
  signal?.addEventListener("abort", cancel, {once: true});
  try {
    if (signal?.aborted) {
      cancel();
      return null;
    }
    const chunks = [];
    let size = 0;
    for (;;) {
      const {value, done} = await reader.read();
      if (signal?.aborted) return null;
      if (done) break;
      size += value.byteLength;
      if (size > limit) {
        cancel();
        return null;
      }
      chunks.push(value);
    }
    const bytes = new Uint8Array(size);
    let offset = 0;
    for (const chunk of chunks) {
      bytes.set(chunk, offset);
      offset += chunk.byteLength;
    }
    return bytes;
  } finally {
    signal?.removeEventListener("abort", cancel);
    reader.releaseLock();
  }
}

async function leafReply(env, bytes, record, task, signal) {
  const leaf = await env.LEAF.fetch("https://leaf.internal/scan", {
    method: "POST",
    redirect: "manual",
    headers: {"content-type": "application/json", "x-leaf-shared-secret": env.LEAF_CREDENTIAL},
    body: bytes,
    signal,
  });
  if (signal.aborted || leaf.status !== 200) {
    if (leaf.body) void leaf.body.cancel().catch(() => {});
    return jsonError(502, "leaf_refused");
  }
  const result = await limitedBody(leaf, 72 * 1024, signal);
  if (result === null) return jsonError(502, "leaf_response_too_large");
  const reply = JSON.parse(decoder.decode(result));
  const ipc = reply?.outcome?.Ok?.ArrowIpc?.base64;
  if (reply?.contract_version !== 1 || reply.query_id !== record.query_id ||
      reply.task_id !== task.task_id || reply.attempt !== task.attempt ||
      typeof ipc !== "string" || ipc.length === 0 || ipc.length > 65536 ||
      Object.keys(reply.outcome).length !== 1) {
    return jsonError(502, "invalid_leaf_reply");
  }
  return new Response(result, {headers: {"content-type": "application/json", "cache-control": "no-store"}});
}

async function withinAssignment(env, bytes, record, task) {
  const controller = new AbortController();
  const remaining = () => record.expires_at_ms - Date.now();
  const deadline = () => jsonError(408, "assignment_deadline");
  if (remaining() <= 0) return deadline();

  let timer;
  const timeout = new Promise(resolve => {
    function check() {
      const ms = remaining();
      if (ms > 0) {
        timer = setTimeout(check, Math.min(ms, 2_147_483_647));
        return;
      }
      resolve(deadline());
      controller.abort();
    }
    check();
  });
  try {
    const result = await Promise.race([
      timeout,
      leafReply(env, bytes, record, task, controller.signal),
    ]);
    return remaining() <= 0 ? deadline() : result;
  } catch {
    return remaining() <= 0 ? deadline() : jsonError(502, "invalid_leaf_reply");
  } finally {
    clearTimeout(timer);
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (request.method !== "POST" || url.pathname !== "/scan" || request.url !== url.origin + "/scan") {
      return jsonError(404, "not_found");
    }

    let bytes, body, requestText;
    try {
      bytes = await limitedBody(request, 1024 * 1024);
      if (bytes === null) return jsonError(413, "body_too_large");
      requestText = decoder.decode(bytes);
      body = JSON.parse(requestText);
    } catch {
      return jsonError(400, "invalid_task_json");
    }

    let record;
    try {
      const reply = await env.ASSIGNMENTS.fetch("https://assignments.internal/current");
      if (reply.status === 200) record = await reply.json();
    } catch {
      // Missing or unreadable assignment authority fails closed.
    }
    if (!record) return jsonError(503, "assignments_unavailable");
    const [task] = record.tasks;
    if (task.task_id !== body?.task_id || task.attempt !== body?.attempt || record.query_id !== body?.query_id) {
      return jsonError(403, "unassigned");
    }
    const template = env.TEMPLATES[task.partition];
    const expected = {...template, query_id: record.query_id, task_id: task.task_id, attempt: task.attempt};
    // The retained serde_json ABI sorts object keys and supplies the fixed relative budget.
    if (requestText !== canonical(expected)) return jsonError(403, "template_mismatch");

    const hasBudget = () => record.expires_at_ms - Date.now() >= template.limits.deadline_ms;
    if (!hasBudget()) return jsonError(408, "assignment_deadline");

    let stop, timer;
    const started = Date.now();
    try {
      stop = await Promise.race([
        env.STOP_STATUS.fetch(STOP_URL, {redirect: "manual", cache: "no-store"}),
        new Promise(resolve => { timer = setTimeout(resolve, 1000); }),
      ]);
    } catch {
      return jsonError(503, "stop_unknown");
    } finally {
      clearTimeout(timer);
    }
    const elapsed = Date.now() - started;
    if (elapsed < 0 || elapsed >= 1000 || stop?.headers.get("x-axon-stop-root-v1") !== OUTPUT_ROOT) {
      return jsonError(503, "stop_unknown");
    }
    if (stop.status === 423) return jsonError(503, "stopped");
    if (stop.status !== 204) return jsonError(503, "stop_unknown");
    if (!hasBudget()) return jsonError(408, "assignment_deadline");
    if (!env.LEAF_CREDENTIAL) return jsonError(503, "leaf_unavailable");

    return withinAssignment(env, bytes, record, task);
  },
};
