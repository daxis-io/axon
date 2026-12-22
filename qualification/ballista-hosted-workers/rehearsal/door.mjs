import { WorkerEntrypoint } from "cloudflare:workers";
import app, { Door, ScanOutbound } from "../door.mjs";
import { DOOR_ORIGIN } from "../contract.mjs";
import { stopRecordAddress } from "../../../dist-exec/crates/front-door/worker/src/lib.js";

export { ScanOutbound };

export class RunnerDoor extends Door {
  constructor(ctx, env) {
    super(
      ctx,
      ctx.id.name === "slow"
        ? Object.create(env, { OBSERVE_BALLISTA_PORTS: { value: "0" } })
        : env,
    );
    if (ctx.id.name === "alarm-hung") this.hardStopMs = 18_000;
  }

  async submit(container, deadline) {
    if (this.ctx.id.name === "stop-before-scan") {
      const stop = stopRecordAddress(this.env.OUTPUT_URI_PREFIX).key;
      await this.env.CONTROL.put(stop, "{}");
    }
    return super.submit(container, deadline);
  }

  observation() {
    return this.ctx.storage.get("port-observation");
  }

  async armScanTest() {
    this.running = true;
    const now = Date.now();
    await this.ctx.storage.put("run", {
      id: "scan-gate",
      claimedAt: now,
      queryAt: now,
      hardStopAt: now + 30_000,
      scans: [],
    });
  }
}

export class LateDoor extends RunnerDoor {}

export class BoundDoor extends WorkerEntrypoint {
  fetch(request) {
    const { scenario } = this.ctx.props;
    const stub = this.env.DOOR.getByName(scenario);
    return app.fetch(request, { ...this.env, DOOR: { getByName: () => stub } });
  }
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const [, scenario, ...segments] = url.pathname.split("/");
    const path = "/" + segments.join("/");
    if (url.pathname === "/runner-health")
      return new Response(null, { status: 204 });
    if (!/^[a-z-]+$/.test(scenario)) return new Response(null, { status: 404 });
    const namespace = ["late", "alarm-hung", "restart-ready"].includes(scenario)
      ? env.LATE_DOOR
      : env.DOOR;
    const stub = namespace.getByName(scenario);

    if (path.startsWith("/_runner/")) {
      const stop = stopRecordAddress(env.OUTPUT_URI_PREFIX).key;
      switch (path) {
        case "/_runner/stop":
          if (request.method === "DELETE") await env.CONTROL.delete(stop);
          else await env.CONTROL.put(stop, "{}");
          break;
        case "/_runner/mode":
          await env.CONTROL.put("rehearsal-mode", await request.text());
          break;
        case "/_runner/table":
          if (request.method === "DELETE")
            await env.TABLES.delete(url.searchParams.get("key"));
          else
            await env.TABLES.put(
              url.searchParams.get("key"),
              await request.arrayBuffer(),
            );
          break;
        case "/_runner/observation":
          return Response.json((await stub.observation()) ?? null);
        case "/_runner/arm-scan":
          await stub.armScanTest();
          break;
        case "/_runner/scan":
          return ctx.exports
            .ScanOutbound({ props: { door: stub.id.toString() } })
            .fetch(
              new Request(
                url.searchParams.get("target") ??
                  "http://axon-leaf.internal/scan",
                request,
              ),
            );
        case "/_runner/bound-door": {
          const headers = new Headers({
            "x-axon-execution-id": scenario,
            "x-axon-door-secret": env.DOOR_SECRET,
          });
          if (url.searchParams.has("host"))
            headers.set("Host", url.searchParams.get("host"));
          return ctx.exports.BoundDoor({ props: { scenario } }).fetch(
            new Request(DOOR_ORIGIN + "/v1/query", {
              method: request.method,
              headers,
            }),
          );
        }
        default:
          return new Response(null, { status: 404 });
      }
      return new Response(null, { status: 204 });
    }

    // Local Wrangler's HTTP listener supplies Host. A different explicit Host stays in the envelope.
    const headers = new Headers(request.headers);
    if (headers.get("host") === "127.0.0.1:18787") headers.delete("host");
    const target = DOOR_ORIGIN + path + url.search;
    return app.fetch(
      new Request(target, {
        method: request.method,
        headers,
        body: request.body,
      }),
      { ...env, DOOR: { getByName: () => stub } },
    );
  },
};
