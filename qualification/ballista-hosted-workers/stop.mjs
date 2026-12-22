import { WorkerEntrypoint } from "cloudflare:workers";
import {
  stopRecordAddress,
  stopRefusal,
} from "../../dist-exec/crates/front-door/worker/src/lib.js";
import { STOP_URL } from "../offline-width-one-worker-bridge/wire.mjs";

export class StopStatus extends WorkerEntrypoint {
  async fetch(request) {
    if (request.method !== "GET" || request.url !== STOP_URL || request.body) {
      return new Response(null, { status: 404 });
    }
    const address = stopRecordAddress(this.env.OUTPUT_URI_PREFIX);
    const refusal = await stopRefusal(this.env);
    const status = refusal
      ? (await refusal.json()).error === "stopped"
        ? 423
        : 503
      : 204;
    return new Response(null, {
      status,
      headers: {
        "cache-control": "no-store",
        "x-axon-stop-root-v1": address?.root ?? "",
      },
    });
  }
}

export default { fetch: () => new Response(null, { status: 404 }) };
