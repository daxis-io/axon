import {
  authorized,
  refuse,
  readLimitedBytes,
  validExecutionId,
} from "../../dist-exec/crates/front-door/worker/src/lib.js";
import {
  canonical,
  STOP_URL,
} from "../offline-width-one-worker-bridge/wire.mjs";
import templates from "../ballista-width-one-bridge/setup/bindings.json" with { type: "json" };
import expected from "../ballista-width-one-bridge/setup/Expected.json" with { type: "json" };

export const DOOR_ORIGIN = "https://door.internal";
export const DOOR_PATH = "/v1/query";
export const DOOR_HEADER = "x-axon-door-secret";
export const ID_HEADER = "x-axon-execution-id";
export const MAX_SCAN = 72 * 1024;
export const expectedAnswer = expected.output;

export async function doorRequest(request, env) {
  const host = request.headers.get("host")?.toLowerCase();
  if (
    (host !== undefined &&
      host !== "door.internal" &&
      host !== "door.internal:443") ||
    request.url !== DOOR_ORIGIN + DOOR_PATH ||
    !["GET", "POST"].includes(request.method) ||
    [...request.headers].some(([name]) =>
      /^(?:upgrade|forwarded|via|te|trailer|transfer-encoding|proxy-.*|x-forwarded.*|x-original.*|x-rewrite.*|x-real-ip|x-host|x-http-method-override)$/.test(
        name,
      ),
    ) ||
    /\bupgrade\b/i.test(request.headers.get("connection") ?? "") ||
    !["", "0"].includes(request.headers.get("content-length") ?? "")
  )
    return refuse(400, "request_refused");

  if (!authorized(request, env.DOOR_SECRET, DOOR_HEADER))
    return refuse(401, "unauthorized");
  if (request.body) {
    try {
      const bytes = await readLimitedBytes(
        request,
        0,
        AbortSignal.timeout(1_000),
      );
      if (bytes === null) return refuse(400, "request_refused");
    } catch {
      return refuse(400, "request_refused");
    }
  }
  const id = request.headers.get(ID_HEADER);
  return validExecutionId(id) ? id : refuse(400, "request_refused");
}

export function scanTask(text) {
  const task = JSON.parse(text);
  const part = /^p([01])-s[0-9]{1,10}-0-t[0-9]{1,10}$/.exec(
    task?.task_id ?? "",
  );
  if (
    !part ||
    typeof task.task_id !== "string" ||
    typeof task.query_id !== "string" ||
    !/^[A-Za-z0-9]{1,32}$/.test(task.query_id) ||
    task.attempt !== 0
  )
    return null;
  const partition = Number(part[1]);
  const { query_id, task_id, attempt } = task;
  const pinned = { ...templates[partition], query_id, task_id, attempt };
  return text === canonical(pinned)
    ? { partition, query_id, task_id, attempt }
    : null;
}

export function typedAnswer(body) {
  return canonical(body) === canonical(expectedAnswer);
}

export async function stopError(env) {
  const root = env.OUTPUT_URI_PREFIX;
  if (!root || !env.STOP_STATUS) return "stop_unknown";
  const signal = AbortSignal.timeout(1_000);
  let timer;
  try {
    const response = await Promise.race([
      env.STOP_STATUS.fetch(STOP_URL, {
        redirect: "manual",
        cache: "no-store",
        signal,
      }),
      new Promise((resolve) => {
        timer = setTimeout(resolve, 1_000);
      }),
    ]);
    if (signal.aborted || response?.headers.get("x-axon-stop-root-v1") !== root)
      return "stop_unknown";
    if (response.status === 423) return "stopped";
    if (response.status === 204) return null;
  } catch {
    // Transport failure is not evidence that STOP is absent.
  } finally {
    clearTimeout(timer);
  }
  return "stop_unknown";
}
