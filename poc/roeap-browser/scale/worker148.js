// #148 worker: the retained 8d52f15 module driven through its staged checkpoint authority.
// stage() transcribes openCanonicalCheckpointTable and boundedCheckpointBody from
// apps/axon-web/src/sandbox-query-child-worker.ts@8d52f15 (lines 235-351, 368-398) and the
// limits in checkpoint-staging.ts. Abort signals are omitted: every case runs to completion.
// The SQL request applies the child worker's browser-safe defaults (lines 960-1040).
import init, { SandboxQuerySession } from "./pkg/axon_web_wasm.js";

const MAX_CHECKPOINT_STAGED_BYTES = 7 * 1024 * 1024;
const MAX_REQUEST_JSON_BYTES = 32 * 1024 * 1024;
const QUERY_PREVIEW_LIMIT = 501;
const MEMORY_PROFILE_MIB = 128;

let instance;
let session;

function hex(buffer) {
  return Array.from(new Uint8Array(buffer), (b) => b.toString(16).padStart(2, "0")).join("");
}

async function boundedCheckpointBody(response, limit) {
  if (!response.ok || !response.body || !Number.isSafeInteger(limit) || limit < 0) {
    throw new Error("checkpoint authority response is unavailable");
  }
  const reader = response.body.getReader();
  const chunks = [];
  let length = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      length += value.byteLength;
      if (length > limit) throw new Error("checkpoint authority exceeded byte limit");
      chunks.push(value);
    }
  } finally {
    await reader.cancel();
    reader.releaseLock();
  }
  const bytes = new Uint8Array(length);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return bytes;
}

async function stage(root) {
  const response = await fetch(new URL("fixture-manifest.json", root), {
    credentials: "omit",
    redirect: "error",
  });
  const manifest = JSON.parse(
    new TextDecoder().decode(await boundedCheckpointBody(response, 128 * 1024)),
  );
  if (
    !Array.isArray(manifest.objects) ||
    manifest.objects.length === 0 ||
    manifest.objects.length > 64
  ) {
    throw new Error("checkpoint manifest object count is invalid");
  }
  let total = 0;
  const seen = new Set();
  const staged = [];
  for (const object of manifest.objects) {
    if (
      typeof object.relative_path !== "string" ||
      object.relative_path.split("/").some((part) => !part || part === "." || part === "..") ||
      /[?#\\]/.test(object.relative_path) ||
      seen.has(object.relative_path) ||
      !Number.isSafeInteger(object.size_bytes) ||
      object.size_bytes < 0 ||
      !object.sha256 ||
      !/^[a-f0-9]{64}$/.test(object.sha256) ||
      object.url !== undefined ||
      object.etag !== undefined
    ) {
      throw new Error("checkpoint manifest object is invalid");
    }
    seen.add(object.relative_path);
    total += object.size_bytes;
    if (total > MAX_CHECKPOINT_STAGED_BYTES)
      throw new Error("checkpoint fixture exceeds its byte limit");
    const encoded = object.relative_path.split("/").map(encodeURIComponent).join("/");
    const response = await fetch(new URL(encoded, root), {
      credentials: "omit",
      redirect: "error",
    });
    const bytes = await boundedCheckpointBody(response, object.size_bytes);
    const digest = hex(await crypto.subtle.digest("SHA-256", bytes.slice().buffer));
    if (digest !== object.sha256) throw new Error("checkpoint object failed its pinned digest");
    if (bytes.byteLength !== object.size_bytes) {
      throw new Error("checkpoint object changed during its admitted read");
    }
    const modified = Date.parse(response.headers.get("last-modified") ?? "");
    if (!Number.isSafeInteger(modified))
      throw new Error("checkpoint object lacks modification time");
    staged.push({
      relative_path: object.relative_path,
      size_bytes: object.size_bytes,
      sha256: digest,
      last_modified_ms: modified,
      bytes: Array.from(bytes),
    });
  }
  const encoded = JSON.stringify(staged);
  if (new TextEncoder().encode(encoded).byteLength > MAX_REQUEST_JSON_BYTES) {
    throw new Error("checkpoint request exceeds its encoded byte limit");
  }
  return { encoded, total };
}

function plain(value) {
  return JSON.parse(JSON.stringify(value, (_, v) => (typeof v === "bigint" ? v.toString() : v)));
}

async function query(tableUri, version, sql, t) {
  const request = {
    table_uri: tableUri,
    snapshot_version: version,
    sql,
    preferred_target: "browser_wasm",
    options: {
      include_explain: false,
      collect_metrics: true,
      result_page: { limit: 501, offset: 0 },
      runtime_limits: {
        max_result_rows: 501,
        max_arrow_ipc_bytes: 8 * 1024 * 1024,
        max_preview_string_bytes: 256 * 1024,
      },
    },
  };
  t.query0 = performance.now();
  const stream = await session.start_sql_stream(
    "fixture",
    JSON.stringify(request),
    QUERY_PREVIEW_LIMIT,
  );
  t.stream = performance.now();
  const chunks = [];
  let terminal;
  try {
    for (;;) {
      const item = await stream.next();
      if (item === null || item === undefined) break;
      if (item.chunk) {
        if (t.schema === undefined) t.schema = performance.now();
        if (t.first === undefined && item.chunk.phase === "data") t.first = performance.now();
        chunks.push(new Uint8Array(item.chunk.bytes));
      } else {
        const raw = item.terminal ?? item;
        terminal =
          typeof raw.metadata_json === "string" ? JSON.parse(raw.metadata_json) : plain(raw);
        break;
      }
    }
  } finally {
    await stream.close();
    stream.free();
  }
  t.done = performance.now();
  if (!terminal || terminal.status !== "succeeded") {
    throw new Error(`query terminal: ${JSON.stringify(terminal?.error ?? terminal)}`);
  }
  const bytes = new Uint8Array(chunks.reduce((sum, c) => sum + c.length, 0));
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.length;
  }
  return { bytes, chunks: chunks.length, terminal };
}

self.onmessage = async ({ data }) => {
  const t = {};
  let phase = "init";
  try {
    if (!instance) {
      t.init0 = performance.now();
      instance = await init({ module_or_path: data.module });
      session = new SandboxQuerySession(MEMORY_PROFILE_MIB);
      t.init1 = performance.now();
    }
    const tableUri = data.table_uri;
    let staged_bytes;
    if (!data.reuse_open) {
      phase = "stage";
      if (data.reopen) session.dispose_table("fixture");
      t.call0 = performance.now();
      const { encoded, total } = await stage(data.url);
      staged_bytes = total;
      t.staged = performance.now();
      phase = "open";
      await session.open_canonical_checkpoint_table(
        "fixture",
        tableUri,
        BigInt(data.version ?? -1),
        encoded,
        () => false,
      );
      t.opened = performance.now();
    } else {
      t.call0 = performance.now();
    }
    phase = "query";
    const { bytes, chunks, terminal } = await query(tableUri, data.version, data.sql, t);
    const digest = hex(await crypto.subtle.digest("SHA-256", bytes));
    await fetch(`/__ipc/${data.run}`, { method: "POST", body: bytes });
    self.postMessage({
      ok: true,
      version: data.version,
      ipc_sha256: digest,
      ipc_bytes: bytes.length,
      ipc_chunks: chunks,
      staged_bytes,
      terminal_rows: terminal.row_count,
      metrics: terminal.response?.metrics,
      wasm_memory_bytes: instance.memory.buffer.byteLength,
      time_origin: performance.timeOrigin,
      t,
    });
  } catch (error) {
    self.postMessage({
      ok: false,
      phase,
      error: typeof error === "string" ? error : String(error?.message ?? error),
      error_detail: typeof error === "object" ? plain(error) : undefined,
      wasm_memory_bytes: instance?.memory.buffer.byteLength,
      time_origin: performance.timeOrigin,
      t,
    });
  }
};
