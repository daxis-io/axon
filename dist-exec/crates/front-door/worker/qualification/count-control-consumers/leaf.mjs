import { WorkerEntrypoint } from "cloudflare:workers";
import { CountLeaf as WasmCountLeaf } from "./private-count.js";
import { JoinedTables } from "./joined-tables.mjs";

const trace = (env, path, value) => env.TRACE.fetch("http://trace/" + path, {
  method: "POST", body: JSON.stringify(value),
});

// workers-rs checks the constructor name. Only the exact one-shot claim can reach R2.
class R2Bucket {
  constructor(env, allocation, deadline) {
    this.env = env;
    this.allocation = allocation;
    this.deadline = deadline;
    this.claim = "count-control-qualification/_ops/count-read-v1/" + "a".repeat(64);
  }
  async put(key, bytes, options) {
    const condition = options?.onlyIf;
    if (condition?.etagDoesNotMatch !== "*" ||
        Object.keys(condition).some(k => k !== "etagDoesNotMatch" && condition[k] !== undefined) ||
        Object.keys(options).some(k => k !== "onlyIf" && options[k] !== undefined) ||
        Date.now() >= this.deadline) {
      throw new Error("qualification_write_refused");
    }
    const body = new TextDecoder().decode(bytes);
    if (key === this.claim && body === this.allocation) {
      const result = await this.env.CLAIMS.put(key, bytes, options);
      await trace(this.env, "claim", { key, body, created: result !== null });
      return result;
    }
    if (/\/00000000000000000000\.aggstate$/.test(key)) {
      await trace(this.env, "refused-part", { key, body });
    }
    throw new Error("qualification_output_refused");
  }
  head(key) {
    if (key !== this.claim) throw new Error("qualification_head_refused");
    return this.env.CLAIMS.head(key);
  }
}

export class CountLeaf extends WorkerEntrypoint {
  async runCount(bytes, allocation) {
    const env = this.env;
    const task = JSON.parse(new TextDecoder().decode(bytes));
    const scan = task.task?.ScanToObjects?.scan;
    const reads = JSON.parse(env.QUALIFICATION_READS);
    if (task.identity?.execution_id !== "a".repeat(64) || task.identity.fence !== 1 ||
        task.identity.invocation_id !== "f1-i1" || !Number.isSafeInteger(task.deadline_at_ms) ||
        task.deadline_at_ms <= Date.now() || scan?.table?.root_uri !== env.TABLE_URI_PREFIX ||
        scan?.table?.snapshot_version !== 0 || scan.files?.length !== 1 || scan.files[0].path !== "r2://tables/" + reads[1].key ||
        !/^[0-9a-f]{64}:16932$/.test(allocation)) {
      return Response.json({ error: "qualification_task_refused" }, { status: 403 });
    }
    await trace(env, "invocation", { allocation, identity: task.identity, deadline: task.deadline_at_ms });
    const response = await new WasmCountLeaf(this.ctx, {
      LEAF_SHARED_SECRET: env.LEAF_SHARED_SECRET,
      TABLE_URI_PREFIX: env.TABLE_URI_PREFIX,
      OUTPUT_URI_PREFIX: env.OUTPUT_URI_PREFIX,
      MAX_CONCURRENT_SCANS: "1",
      MAX_BUFFERED_BYTES: "16777216",
      STOP_STATUS: env.STOP_STATUS,
      TABLES: new JoinedTables(env.TABLES, reads, 16932, event => trace(env, "table", event)),
      OUTPUT: new R2Bucket(env, allocation, task.deadline_at_ms),
    }).runCount(bytes, allocation);
    await trace(env, "wasm", { status: response.status, metrics: response.headers.get("x-axon-export-metrics"),
      body: await response.clone().json() });
    return response;
  }
}

export default { fetch: () => new Response(null, { status: 404 }) };
