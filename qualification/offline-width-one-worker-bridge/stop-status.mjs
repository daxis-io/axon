import {WorkerEntrypoint} from "cloudflare:workers";
import {STOP_URL} from "./wire.mjs";

export class StopStatus extends WorkerEntrypoint {
  async fetch(request) {
    if (request.method !== "GET" || request.url !== STOP_URL) return new Response(null, {status: 404});
    const status = (await this.env.CONTROL.fetch("https://control.internal/stop")).status;
    return new Response(null, {
      status,
      headers: {"cache-control": "no-store", "x-axon-stop-root-v1": this.env.STOP_ROOT},
    });
  }
}
