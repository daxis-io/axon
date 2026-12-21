// The PRIVATE hosted entry (wrangler.private.toml's `main`): the guarded hosted behavior plus
// the two fixed outbound adapters for the coordinator container (private-core.js). It has no
// stand-in for a container and never imports the local entry.
import { WorkerEntrypoint } from "cloudflare:workers";
import { refuse, stopStatus } from "./lib.js";
import { privateDoor } from "./private.js";
import { relayLeaf, relayNative, privateRefusal } from "./private-core.js";
import { boundedExport, relayExportLeaf, relayExportR2 } from "./private-export.js";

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
    return boundedExport(this.env) ? refuse(404, "not_found") : relayLeaf(request, this.env);
  }
}
export class NativeOutbound extends WorkerEntrypoint {
  fetch(request) {
    return boundedExport(this.env) ? refuse(404, "not_found") : relayNative(request, this.env, privateDoor.routeNative);
  }
}
export class ExportLeafOutbound extends WorkerEntrypoint {
  fetch(request) {
    return privateRefusal(this.env) ?? relayExportLeaf(request, this.env);
  }
}
export class ExportR2Outbound extends WorkerEntrypoint {
  fetch(request) {
    return privateRefusal(this.env) ?? relayExportR2(request, this.env);
  }
}
export default privateDoor.handler;
