import { WorkerEntrypoint } from "cloudflare:workers";
import { CountLeaf as PrivateCountLeaf } from "./private-count.js";
import { JoinedTables } from "./joined-tables.mjs";

// workers-rs resolves bucket bindings by constructor name. This local adapter has
// no raw OUTPUT binding and implements only the one authorized conditional claim.
class R2Bucket {
  #authority;
  #allocation;
  constructor(authority, allocation) {
    this.#authority = authority;
    this.#allocation = allocation;
  }
  async put(key, body, options) {
    const condition = options?.onlyIf;
    if (condition?.etagDoesNotMatch !== "*" ||
        Object.entries(condition).some(([name, value]) => name !== "etagDoesNotMatch" && value !== undefined) ||
        Object.entries(options).some(([name, value]) => name !== "onlyIf" && value !== undefined)) {
      throw new Error("leaf_write_scope");
    }
    const result = await this.#authority.put(key, new Uint8Array(body), { onlyIf: { etagDoesNotMatch: "*" } }, this.#allocation);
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
    const guard = env.COUNT_JOINED_EXCHANGE === "1" ? {
      deadline: JSON.parse(new TextDecoder().decode(bytes)).deadline_at_ms,
      verify: event => env.AUTHORITY.table(allocation, event),
    } : null;
    const tables = new JoinedTables(env.TABLES, JSON.parse(env.COUNT_TABLE_FIXTURE),
      Number(allocation.split(":")[1]), event => env.TRACE.fetch("http://trace/table", {
        method: "POST", body: JSON.stringify(event),
      }), guard);
    const bindings = {
      LEAF_SHARED_SECRET: env.LEAF_SHARED_SECRET,
      TABLE_URI_PREFIX: env.TABLE_URI_PREFIX,
      OUTPUT_URI_PREFIX: env.OUTPUT_URI_PREFIX,
      MAX_CONCURRENT_SCANS: env.MAX_CONCURRENT_SCANS,
      MAX_BUFFERED_BYTES: env.MAX_BUFFERED_BYTES,
      STOP_STATUS: env.STOP_STATUS,
      OUTPUT: new R2Bucket(env.AUTHORITY, allocation),
      TABLES: tables,
    };
    const response = await new PrivateCountLeaf(this.ctx, bindings).runCount(bytes, allocation);
    await env.TRACE.fetch("http://trace/wasm", { method: "POST", body: JSON.stringify({
      status: response.status, metrics: response.headers.get("x-axon-export-metrics"),
      body: await response.clone().text(),
    }) });
    return response;
  }
}

export default { fetch: () => new Response(null, { status: 404 }) };
