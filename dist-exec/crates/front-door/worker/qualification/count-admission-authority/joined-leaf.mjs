import { WorkerEntrypoint } from "cloudflare:workers";
import { CountLeaf as PrivateCountLeaf } from "./private-count.js";

// workers-rs resolves bucket bindings by constructor name. This local adapter has
// no raw OUTPUT binding and implements only the one authorized conditional claim.
class R2Bucket {
  #authority;
  constructor(authority) { this.#authority = authority; }
  async put(key, body, options) {
    const condition = options?.onlyIf;
    if (condition?.etagDoesNotMatch !== "*" ||
        Object.entries(condition).some(([name, value]) => name !== "etagDoesNotMatch" && value !== undefined) ||
        Object.entries(options).some(([name, value]) => name !== "onlyIf" && value !== undefined)) {
      throw new Error("leaf_write_scope");
    }
    const result = await this.#authority.put(key, new Uint8Array(body), { onlyIf: { etagDoesNotMatch: "*" } });
    if (result.status === "created") return { etag: result.etag };
    throw new Error(result.reason ?? result.status);
  }
}

export class CountLeaf extends WorkerEntrypoint {
  async runCount(bytes, allocation) {
    const env = this.env;
    if (!await env.AUTHORITY.authorize(bytes, allocation)) {
      return Response.json({ error: "count_attempt_unavailable" }, { status: 403 });
    }
    const bindings = Object.create(env);
    Object.defineProperties(bindings, {
      OUTPUT: { value: new R2Bucket(env.AUTHORITY) },
      TABLES: { value: new Proxy(env.TABLES, {
        get(bucket, property) {
          if (property !== "get") return Reflect.get(bucket, property);
          return async (key, options) => {
            const object = await bucket.get(key, options);
            await env.TRACE.fetch("http://trace/table", {
              method: "POST",
              body: JSON.stringify({ key, range: options?.range, size: object?.size }),
            });
            return object;
          };
        },
      }) },
    });
    const response = await new PrivateCountLeaf(this.ctx, bindings).runCount(bytes, allocation);
    await env.TRACE.fetch("http://trace/wasm", { method: "POST", body: JSON.stringify({
      status: response.status, metrics: response.headers.get("x-axon-export-metrics"),
      body: await response.clone().text(),
    }) });
    return response;
  }
}

export default { fetch: () => new Response(null, { status: 404 }) };
