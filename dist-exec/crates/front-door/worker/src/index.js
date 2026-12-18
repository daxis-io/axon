// The HOSTED entry of the coordinator front door Worker (wrangler.hosted.toml's `main`). Every
// path but the Worker's own liveness needs its secret and then the full hosted authorization
// (lib.js `hostedRefusal`: ALLOW_HOSTED, an explicit SPEND_CAP_USD, STOP_OWNER, the
// CLOUDFLARE_ACCOUNT_ID secret, a BUCKET_ALLOWLIST covering every configured bucket) before any
// R2 read, Durable Object call or container start; the Execution alarm checks it again. The
// private StopStatus entrypoint takes its authority from the named binding, not a secret. This
// entry has no stand-in for a container (without one the answer is 503); the local entry
// (src/local.js, wrangler dev only) is a separate module this entry never imports.
import { WorkerEntrypoint } from "cloudflare:workers";
import { stopStatus } from "./lib.js";
import { hosted } from "./hosted.js";

export class Execution extends hosted.Execution {}
export class CoordinatorContainer extends hosted.CoordinatorContainer {}
export class NativeExecutor extends hosted.NativeExecutor {}
// Reachable only through a Service binding targeting this named entrypoint.
export class StopStatus extends WorkerEntrypoint {
  fetch(request) {
    return stopStatus(request, this.env);
  }
}
// Reachable only when the coordinator Container registers it as an outbound intercept (the
// private task bridge, src/task-bridge.js); `props.target` is "leaf" or "native".
export class TaskBridge extends WorkerEntrypoint {
  fetch(request) {
    return hosted.taskBridge(this.ctx?.props?.target, request, this.env);
  }
}
export default hosted.handler;
