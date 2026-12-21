// Loaded only by the qualification's Workerd. The named DO owns the real SQLite fence.
import { CLAIM_KEY, LaunchDrainLifecycle } from "./drain.mjs";
import { createDurableCountReceiverSupervisorLauncher } from "./count-receiver-startup.js";

export class Owner extends LaunchDrainLifecycle {
  instance = crypto.randomUUID();
  traffic = { intercept: 0, dispatch: 0, coordinatorStore: 0, tcpPort: 0, destroy: 0, stop: 0 };
  deny = source => () => {
    this.traffic[source]++;
    throw new Error("unexpected COUNT traffic");
  };
  egress = { fetch: this.deny("intercept") };
  claimEvents = [];
  launching = false;

  async control(path, body) {
    if (path !== "shutdown" && path !== "contain-start" && this.status().stop.installed) {
      throw new Error("COUNT receiver launch is unavailable");
    }
    const response = await this.env.DOCKER.fetch("http://adapter.invalid/" + path, { method: "POST", body });
    if (!response.ok) throw new Error("Docker control operation failed");
    return response;
  }

  async observe(operation, payload) {
    return (await this.control(operation, JSON.stringify(payload))).json();
  }

  container = {
    images: { base: this.env.IMAGE },
    running: false,
    interceptOutboundHttp: async (host, handler) => {
      if (handler !== this.egress) throw new Error("unexpected egress handler");
      await this.control("register", host);
    },
    start: async options => {
      const pin = await this.observe("start", options);
      this.container.running = true;
      await this.recordStarted(pin);
      if (this.snapshot().containment?.state === "contained") this.container.running = false;
      if (this.status().stop.installed) throw new Error("COUNT receiver launch is unavailable");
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
        exitCode: finished.promise.then(response => {
          const code = response.headers.get("x-exit-code");
          if (code === null || !/^(?:0|[1-9][0-9]{0,2})$/.test(code)) throw new Error("invalid helper exit header");
          const exit = Number(code);
          if (exit > 255) throw new Error("helper exit out of range");
          return exit;
        }),
      };
    },
    getTcpPort: this.deny("tcpPort"),
    destroy: this.deny("destroy"),
    stop: this.deny("stop"),
  };

  // Observe the launcher's calls and forward them to the actual SQLite storage unchanged.
  storage = {
    kv: {
      get: key => {
        const row = this.ctx.storage.kv.get(key);
        this.claimEvents.push({ operation: "read", key, row: row ?? null });
        return row;
      },
      put: (key, row) => {
        this.ctx.storage.kv.put(key, row);
        this.claimEvents.push({ operation: "write", key, row });
      },
    },
    transactionSync: fn => {
      try {
        const result = this.ctx.storage.transactionSync(fn);
        this.claimEvents.push({ operation: "commit" });
        return result;
      } catch (error) {
        this.claimEvents.push({ operation: "rollback" });
        throw error;
      }
    },
    sync: async () => {
      await this.ctx.storage.sync();
      this.claimEvents.push({ operation: "sync" });
    },
  };

  launcher = createDurableCountReceiverSupervisorLauncher({
    id: this.ctx.id,
    storage: this.storage,
    container: this.container,
    blockConcurrencyWhile: fn => this.ctx.blockConcurrencyWhile(fn),
    exports: { CountEgress: this.egress, CountCoordinatorStoreEgress: this.egress },
  }, { liveHandle: () => this.container });

  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (request.method === "GET") {
      return Response.json({
        instance: this.instance,
        ownerId: this.ctx.id.toString(),
        traffic: this.traffic,
        handle: { image: this.container.images.base, running: this.container.running },
        rows: Object.fromEntries(await this.ctx.storage.list({ prefix: CLAIM_KEY })),
        ...this.snapshot(),
      });
    }
    const body = await request.json();
    if (pathname === "/prepare") return Response.json(await this.prepare());
    if (pathname === "/stop") {
      const installed = this.installStop(body);
      if (installed.ok && !installed.replayed) await this.containStarted();
      if (this.snapshot().containment?.state === "contained") this.container.running = false;
      return Response.json(installed);
    }
    if (pathname === "/drain") return Response.json(await this.drain(body));
    if (pathname === "/resume") return Response.json(await this.resume(body));

    const { launch, raw } = body;
    const { lifecycle, heldMarker } = this.snapshot();
    if (this.launching || lifecycle.stop.installed || !lifecycle.scope_bound || !lifecycle.generation.active || !heldMarker) {
      return Response.json({ refused: true, claim: [] });
    }
    const offset = this.claimEvents.length;
    this.launching = true;
    try {
      const bootId = await this.launcher.start({
        COUNT_RECEIVER_STARTUP_ENABLED: "1",
        COUNT_STAGING_ENABLED: "1",
        COUNT_RECEIVER_IMAGE: this.env.IMAGE,
        COUNT_RECEIVER_PROFILE_SHA256: launch.profileSha256,
        COUNT_COORDINATOR_CONTAINER_AUTHORITY: this.ctx.id.name,
        COUNT_EXECUTOR_CONTAINER_AUTHORITY: "executor",
        COUNT_DISPATCH: { fetch: this.deny("dispatch") },
        COUNT_COORDINATOR_STORE: { binding: this.deny("coordinatorStore") },
      }, launch, new Blob([raw]));
      const pin = await this.pinReady(launch, bootId, lifecycle, heldMarker);
      if (pin.ok) return Response.json({ bootId, claim: this.claimEvents.slice(offset), pin });
      return Response.json({ refused: true, claim: this.claimEvents.slice(offset) });
    } catch (error) {
      if (error.message !== "COUNT receiver launch is unavailable") throw error;
      return Response.json({ refused: true, claim: this.claimEvents.slice(offset) });
    } finally {
      this.launching = false;
    }
  }
}

export default {
  fetch(request, env) {
    return env.OWNER.getByName(env.COUNT_LIFECYCLE_SCOPE).fetch(request);
  },
};
