import { WorkerEntrypoint } from "cloudflare:workers";
import Leaf from "./build/index.js";

// Pass the reservation to WASM through this invocation's environment, outside the request.
export class CountLeaf extends WorkerEntrypoint {
  runCount(bytes, reservation) {
    const env = Object.create(this.env);
    Object.defineProperty(env, "COUNT_READ_RESERVATION_V1", { value: reservation });
    const request = new Request("https://leaf.internal/v3/count", {
      method: "POST",
      headers: { "content-type": "application/json", "x-leaf-shared-secret": env.LEAF_SHARED_SECRET },
      body: bytes,
    });
    return new Leaf(this.ctx, env).fetch(request);
  }
}

export default class extends Leaf {
  fetch(request) {
    if (new URL(request.url).pathname === "/v3/count") {
      return Response.json({ error: "not_found" }, { status: 404 });
    }
    return super.fetch(request);
  }
}
