// The PRIVATE hosted entry (wrangler.private.toml's `main`): the guarded hosted behavior plus
// the two fixed outbound adapters for the coordinator container (private-core.js). It has no
// stand-in for a container and never imports the local entry.
import { WorkerEntrypoint } from "cloudflare:workers";
import { stopStatus } from "./lib.js";
import { privateDoor } from "./private.js";
import { relayLeaf, relayNative } from "./private-core.js";

export class Execution extends privateDoor.Execution {}
export class CoordinatorContainer extends privateDoor.CoordinatorContainer {}
export class NativeExecutor extends privateDoor.NativeExecutor {}
// Reachable only through a Service binding targeting this named entrypoint.
export class StopStatus extends WorkerEntrypoint {
  fetch(request) {
    return stopStatus(request, this.env);
  }
}
// Reached only by the coordinator container's intercepted HTTP to its fixed virtual hosts.
export class LeafOutbound extends WorkerEntrypoint {
  fetch(request) {
    return relayLeaf(request, this.env);
  }
}
export class NativeOutbound extends WorkerEntrypoint {
  fetch(request) {
    return relayNative(request, this.env, privateDoor.routeNative);
  }
}
export default privateDoor.handler;
