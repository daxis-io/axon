// Entry of the opt-in scoped COUNT store Worker (wrangler.count-store.toml). Only named RPC
// entrypoints, reachable through Service bindings; the default fetch handler serves nothing.
// A separate entry from src/index.js on purpose: the front door image, dispatch and egress are
// untouched. workerd treats every export of an entry module as an entrypoint, so the logic lives
// in count-store.js.
import { WorkerEntrypoint } from "cloudflare:workers";
import { makeCountStore } from "./count-store.js";

export class CountCoordinatorStore extends WorkerEntrypoint {
  #store = makeCountStore(this.env, "coordinator");
  get(args) { return this.#store.get(args); }
  head(args) { return this.#store.head(args); }
  list(args) { return this.#store.list(args); }
  create(args) { return this.#store.create(args); }
  cas(args) { return this.#store.cas(args); }
  remove(args) { return this.#store.remove(args); }
  binding(args) { return this.#store.binding(args); }
}

export class CountExecutorStore extends WorkerEntrypoint {
  #store = makeCountStore(this.env, "executor");
  get(args) { return this.#store.get(args); }
  head(args) { return this.#store.head(args); }
  list(args) { return this.#store.list(args); }
  create(args) { return this.#store.create(args); }
  binding(args) { return this.#store.binding(args); }
  // No cas/remove methods: the executor policy has no such operation.
}

export default { fetch: () => new Response(null, { status: 404 }) };
