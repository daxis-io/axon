// Loaded only by the qualification's Workerd. The named DO owns the real SQLite fence.
import { DurableObject } from "cloudflare:workers";
import { createDurableCountReceiverSupervisorLauncher } from "./count-receiver-startup.js";

export class Owner extends DurableObject {
  instance = crypto.randomUUID();
  traffic = 0;
  deny = () => {
    this.traffic++;
    throw new Error("unexpected COUNT traffic");
  };
  egress = { fetch: this.deny };

  async control(path, body) {
    const response = await this.env.DOCKER.fetch("http://adapter.invalid/" + path, { method: "POST", body });
    if (!response.ok) throw new Error("Docker control operation failed");
    return response;
  }

  container = {
    images: { base: this.env.IMAGE },
    running: false,
    interceptOutboundHttp: async (host, handler) => {
      if (handler !== this.egress) throw new Error("unexpected egress handler");
      await this.control("register", host);
    },
    start: async options => {
      await this.control("start", JSON.stringify(options));
      this.container.running = true;
    },
    inspect: async () => (await this.control("inspect")).json(),
    exec: async (argv, options) => {
      const { kind } = await (await this.control("exec", JSON.stringify({ argv, options }))).json();
      const finished = Promise.withResolvers();
      const chunks = [];
      return {
        isPty: false,
        stdin: new WritableStream({
          write(bytes) { chunks.push(bytes); },
          close: async () => {
            try {
              finished.resolve(await this.control("stdin/" + kind, new Blob(chunks)));
            } catch (error) {
              finished.reject(error);
              throw error;
            }
          },
          abort: reason => finished.reject(reason),
        }),
        stdout: new ReadableStream({
          async start(controller) {
            const response = await finished.promise;
            controller.enqueue(new Uint8Array(await response.arrayBuffer()));
            controller.close();
          },
        }),
        exitCode: finished.promise.then(response => Number(response.headers.get("x-exit-code"))),
      };
    },
    getTcpPort: this.deny,
    destroy: this.deny,
    stop: this.deny,
  };

  launcher = createDurableCountReceiverSupervisorLauncher({
    id: this.ctx.id,
    storage: this.ctx.storage,
    container: this.container,
    blockConcurrencyWhile: fn => this.ctx.blockConcurrencyWhile(fn),
    exports: { CountEgress: this.egress, CountCoordinatorStoreEgress: this.egress },
  }, { liveHandle: () => this.container });

  async fetch(request) {
    if (request.method === "GET") {
      return Response.json({
        instance: this.instance,
        ownerId: this.ctx.id.toString(),
        traffic: this.traffic,
        rows: Object.fromEntries(await this.ctx.storage.list()),
      });
    }
    const { launch, raw } = await request.json();
    try {
      const bootId = await this.launcher.start({
        COUNT_RECEIVER_STARTUP_ENABLED: "1",
        COUNT_STAGING_ENABLED: "1",
        COUNT_RECEIVER_IMAGE: this.env.IMAGE,
        COUNT_RECEIVER_PROFILE_SHA256: launch.profileSha256,
        COUNT_COORDINATOR_CONTAINER_AUTHORITY: "coordinator",
        COUNT_EXECUTOR_CONTAINER_AUTHORITY: "executor",
        COUNT_DISPATCH: { fetch: this.deny },
        COUNT_COORDINATOR_STORE: { binding: this.deny },
      }, launch, new Blob([raw]));
      return Response.json({ bootId });
    } catch (error) {
      if (error.message !== "COUNT receiver launch is unavailable") throw error;
      return Response.json({ refused: true });
    }
  }
}

export default {
  fetch(request, env) {
    return env.OWNER.getByName("coordinator").fetch(request);
  },
};
