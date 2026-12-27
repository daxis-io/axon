import { WorkerEntrypoint } from "cloudflare:workers";
import { controlConfig, STOP_READ_WAIT_MS } from "./count-control-authority.js";
import { refuse } from "./lib.js";

// Private entrypoints of the COUNT CONTROL authority, reached only through Service bindings that name
// one of them. A caller gets one role and never the bucket or the Durable Object namespace. workerd
// treats every export of this module as an entrypoint, so nothing else is exported here.
export { CountControlAuthority } from "./count-control-authority.js";

const closed = () => ({ ok: false, error: "count_control_disabled" });
const createOnly = () => ({ ok: false, error: "create_only" });

function authority(env) {
  const config = controlConfig(env);
  return config && env.COUNT_CONTROL_AUTHORITY.getByName(config.scope);
}

// This slice only creates. Every mutation that removes, replaces or reopens is refused here, before
// the Durable Object or the bucket is reached.
class CreateOnlyEntrypoint extends WorkerEntrypoint {
  async status() { return await authority(this.env)?.status() ?? closed(); }
  remove() { return createOnly(); }
  compareAndSwap() { return createOnly(); }
  clearStop() { return createOnly(); }
  release() { return createOnly(); }
  resume() { return createOnly(); }
}

export class CountControlOperator extends CreateOnlyEntrypoint {
  async installStop(request) { return await authority(this.env)?.installStop(request) ?? closed(); }
}

export class CountControlCoordinator extends CreateOnlyEntrypoint {
  async admit(request) { return await authority(this.env)?.admit(request) ?? closed(); }
  async bindDispatch(request) { return await authority(this.env)?.bindDispatch(request) ?? closed(); }
}

export class CountControlDispatch extends WorkerEntrypoint {
  async spendDispatch(request) { return await authority(this.env)?.spendDispatch(request) ?? closed(); }
}

// The leaf's STOP_STATUS contract (stopStatus in lib.js): 204 clear, 423 stopped, 503 unknown.
export class CountControlStop extends WorkerEntrypoint {
  async fetch(request) {
    const noStore = { "cache-control": "no-store" };
    const url = new URL(request.url);
    if (request.method !== "GET" || url.pathname !== "/v1/status" || url.search || request.body) {
      return refuse(404, "not_found", noStore);
    }
    const started = Date.now();
    let timer;
    let result;
    const config = controlConfig(this.env);
    if (!config) return refuse(503, "stop_unknown", noStore);
    try {
      result = await Promise.race([
        new Promise((resolve) => { timer = setTimeout(resolve, STOP_READ_WAIT_MS); }),
        (async () => {
          const hash = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(config.owner));
          const owner = Array.from(new Uint8Array(hash), byte => byte.toString(16).padStart(2, "0")).join("");
          return { owner, status: await authority(this.env)?.readStop() };
        })(),
      ]);
    } catch {
      // An unreachable authority is unknown, never clear.
    } finally {
      clearTimeout(timer);
    }
    const elapsed = Date.now() - started;
    if (!["running", "stopped"].includes(result?.status) || elapsed < 0 || elapsed >= STOP_READ_WAIT_MS) {
      return refuse(503, "stop_unknown", noStore);
    }
    const { owner, status } = result;
    return new Response(null, {
      status: status === "running" ? 204 : 423,
      headers: { ...noStore, "x-axon-stop-root-v1": config.scope,
        "x-axon-count-execution": config.execution_id, "x-axon-count-owner": owner },
    });
  }
}

export default {
  fetch() { return refuse(404, "not_found", { "cache-control": "no-store" }); },
};
