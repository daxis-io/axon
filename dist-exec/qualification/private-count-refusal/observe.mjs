// Local-only Worker entrypoints. The binding proxies stay in the dispatch isolate.
import { WorkerEntrypoint } from "cloudflare:workers";
import { CountDispatch as AxonCountDispatch } from "./count-dispatch.js";

export { default } from "./count-dispatch.js";

function observeBindings(env, events) {
  const observed = Object.create(env);
  for (const binding of ["CONTROL", "COUNT_LEAF", "TABLES"]) {
    Object.defineProperty(observed, binding, {
      value: new Proxy(Object.create(null), {
        get(_target, operation) {
          const event = { boundary: "dispatch", binding, operation: String(operation) };
          const block = () => {
            events.push({ ...event, result: "blocked" });
            throw new Error(`Forbidden ${binding}.${event.operation}`);
          };
          if (binding !== "CONTROL" || operation !== "get") return block();
          return (key, ...options) => {
            if (key !== env.ADMISSION_KEY || options.length) return block();
            events.push({ ...event, result: "forwarded", key });
            return env.CONTROL.get(key);
          };
        },
      }),
    });
  }
  return observed;
}

async function trace(env, events) {
  const response = await env.TRACE.fetch("http://trace.invalid/dispatch", {
    method: "POST", body: JSON.stringify(events),
  });
  if (!response.ok) throw new Error("COUNT refusal observer unavailable");
}

export class CountDispatch extends AxonCountDispatch {
  constructor(ctx, env) {
    const events = [];
    super(ctx, observeBindings(env, events));
    this.events = events;
  }

  async fetch(request) {
    try {
      return await super.fetch(request);
    } finally {
      await trace(this.env, this.events);
    }
  }
}

export class ObservationControls extends WorkerEntrypoint {
  async fetch() {
    const events = [];
    const observed = observeBindings(this.env, events);
    const attempts = [
      () => this.env.CONTROL.get("wrong-scope"),
      () => this.env.CONTROL.put(this.env.ADMISSION_KEY, "must never persist"),
      () => this.env.COUNT_LEAF.runCount(),
      () => this.env.TABLES.get("must never read"),
      () => this.env.TABLES.unlistedProbe(),
      () => observed.TABLES.unlistedProbe(),
    ];
    const results = await Promise.allSettled(attempts.map(async attempt => attempt()));
    await trace(this.env, events);
    return Response.json(results.map(result => result.status));
  }
}
