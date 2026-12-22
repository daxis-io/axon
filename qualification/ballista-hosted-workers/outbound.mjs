import { WorkerEntrypoint } from "cloudflare:workers";
import {
  LEAF_HEADER,
  readLimited,
  refuse,
} from "../../dist-exec/crates/front-door/worker/src/lib.js";
import { LEAF_HOST } from "../../dist-exec/crates/front-door/worker/src/private-core.js";
import { MAX_SCAN, scanTask } from "./contract.mjs";

export { LEAF_HOST };
const LEAF_URL = "https://leaf.internal/scan";

function metric(headers, name) {
  const value = headers.get(name);
  return value !== null && /^\d{1,10}$/.test(value) ? Number(value) : null;
}

export class ScanOutbound extends WorkerEntrypoint {
  async fetch(request) {
    const started = Date.now();
    if (
      request.method !== "POST" ||
      request.url !== `http://${LEAF_HOST}/scan` ||
      request.headers.get("content-type") !== "application/json"
    ) {
      return refuse(403, "scan_route_refused");
    }
    const signal = AbortSignal.timeout(10_250);
    let text, task;
    try {
      text = await readLimited(request, MAX_SCAN);
      task = text === null ? null : scanTask(text);
    } catch {
      return refuse(403, "template_mismatch");
    }
    if (!task) return refuse(403, "template_mismatch");
    const credential = this.env.LEAF_SHARED_SECRET;
    if (!credential) return refuse(503, "leaf_unavailable");

    const door = this.env.DOOR.get(
      this.env.DOOR.idFromString(this.ctx.props.door),
    );
    const refused = await door.admitScan(task);
    if (refused) return refuse(409, refused);

    let status = 0,
      leafMs = null,
      r2Gets = null,
      bytesFetched = null,
      reply = null;
    try {
      const response = await this.env.LEAF.fetch(LEAF_URL, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          [LEAF_HEADER]: credential,
        },
        body: text,
        redirect: "manual",
        signal,
      });
      status = response.status;
      leafMs = metric(response.headers, "x-axon-leaf-ms");
      r2Gets = metric(response.headers, "x-axon-table-gets");
      if (status === 200) {
        const body = await readLimited(response, MAX_SCAN);
        const result = body === null ? null : JSON.parse(body);
        const ipc = result?.outcome?.Ok?.ArrowIpc?.base64;
        const fetched = result?.metrics?.bytes_fetched;
        if (Number.isSafeInteger(fetched) && fetched >= 0)
          bytesFetched = fetched;
        if (
          result?.contract_version === 1 &&
          result.query_id === task.query_id &&
          result.task_id === task.task_id &&
          result.attempt === task.attempt &&
          typeof ipc === "string" &&
          ipc.length > 0 &&
          ipc.length <= 65536 &&
          Object.keys(result.outcome).length === 1 &&
          r2Gets > 0 &&
          leafMs !== null &&
          bytesFetched > 0 &&
          !signal.aborted
        )
          reply = body;
      } else {
        await response.body?.cancel();
      }
    } catch {
      // No upstream exception, credential or body is included in the receipt.
    }
    await door.finishScan(task.partition, {
      status,
      r2Gets,
      bytesFetched,
      leafMs,
      handlerMs: Date.now() - started,
      ok: reply !== null,
    });
    return reply === null
      ? refuse(502, "scan_failed")
      : new Response(reply, {
          headers: { "content-type": "application/json" },
        });
  }
}
