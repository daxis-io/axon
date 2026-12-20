import { WorkerEntrypoint } from "cloudflare:workers";

async function audit(env, event) {
  console.log("axon-count-refusal", JSON.stringify(event));
  if (env.TRACE && !(await env.TRACE.fetch("http://trace.invalid/event", {
    method: "POST", body: JSON.stringify(event),
  })).ok) throw new Error("COUNT refusal observer unavailable");
}

async function deny(env, binding, operation) {
  await audit(env, { binding, operation, result: "blocked" });
  throw new Error(`Forbidden ${binding}.${operation}`);
}

export class EmptyControl extends WorkerEntrypoint {
  async get(key, ...options) {
    if (typeof key !== "string" || !key || key !== this.env.ADMISSION_KEY || options.length) {
      return deny(this.env, "CONTROL", "get");
    }
    await audit(this.env, { binding: "CONTROL", operation: "get", result: "missing", key });
    return null;
  }

  head() { return deny(this.env, "CONTROL", "head"); }
  list() { return deny(this.env, "CONTROL", "list"); }
  put() { return deny(this.env, "CONTROL", "put"); }
  delete() { return deny(this.env, "CONTROL", "delete"); }
  createMultipartUpload() { return deny(this.env, "CONTROL", "createMultipartUpload"); }
  resumeMultipartUpload() { return deny(this.env, "CONTROL", "resumeMultipartUpload"); }
}

export class DeniedCountLeaf extends WorkerEntrypoint {
  runCount() { return deny(this.env, "COUNT_LEAF", "runCount"); }
}

export class DeniedTables extends WorkerEntrypoint {
  get() { return deny(this.env, "TABLES", "get"); }
  head() { return deny(this.env, "TABLES", "head"); }
  list() { return deny(this.env, "TABLES", "list"); }
}

export default { fetch: () => new Response(null, { status: 404 }) };
