// Test-only Worker entry for the COUNT admission qualification. Never deployed: the test boots it
// under the pinned Miniflare/workerd with local R2 (CONTROL, OUTPUT) and one SQLite Durable Object
// class. The lifecycle is the merged src/count-lifecycle.js, unchanged; its verifier is this
// qualification's. Routes are a narrow test surface, not production routes.
import { CountLifecycle } from "../../src/count-lifecycle.js";
import { admit, countingBucket, lifecycleStub, observeReceipt, operationOf, reconcile, scopedEnv, verifier } from "./gate.js";
import { makeCountStore } from "./fixtures/count-store-239e5833/count-store.js";

// The pinned #247 entrypoints, reached through Service bindings exactly as the deployed Store is.
export { CountCoordinatorStore, CountExecutorStore } from "./fixtures/count-store-239e5833/count-store-entry.js";

export class AdmissionLifecycle extends CountLifecycle {
  static verifier = verifier;

  // The authority observes the persisted receipt key itself, bound to the stored operation row. A
  // caller cannot supply evidence: the base class receives only what this method reads. A request whose
  // identity does not match a stored row never reaches the bucket, and the base class refuses it.
  async settleOperation({ epoch, generation, operation } = {}) {
    const row = typeof operation?.operation_id === "string"
      ? this.ctx.storage.sql.exec(
        "SELECT operation_id, object_key FROM operations WHERE operation_id = ?", operation.operation_id).toArray()[0]
      : undefined;
    if (!row || row.object_key !== operation.key) {
      return super.settleOperation({ epoch, generation, operation, evidence: {} });
    }
    const evidence = await observeReceipt(this.env.CONTROL, row);
    return super.settleOperation({ epoch, generation, operation, evidence });
  }
}

// Mutation attempts that reached the bucket in this isolate (reset by a restart, which is a new isolate).
const counts = { puts: 0, deletes: 0 };
const METHODS = new Set(["status", "installStop", "acquireGeneration", "releaseGeneration",
  "registerOperation", "settleOperation", "resume"]);
const json = (value, status = 200) => Response.json(value, { status });

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const method = request.method;
    const body = method === "POST" ? await request.json() : {};

    if (method === "GET" && url.pathname === "/writes") return json(counts);
    if (method === "POST" && url.pathname === "/writes/reset") {
      counts.puts = 0;
      counts.deletes = 0;
      return json(counts);
    }
    if (method === "POST" && url.pathname === "/operation") {
      return json(await operationOf(env, body.key, new TextEncoder().encode(body.body)));
    }
    if (method === "POST" && url.pathname === "/admit") return json(await admit(env, counts, body));
    if (method === "POST" && url.pathname === "/reconcile") return json(await reconcile(env, counts, body));

    // The real entrypoints over a Service binding (count-store-entry.js), role by role.
    const entry = url.pathname.match(/^\/entry\/(coordinator|executor)\/([^/]+)$/);
    if (method === "POST" && entry) {
      const [, role, op] = entry;
      const target = role === "coordinator" ? env.STORE_COORDINATOR : env.STORE_EXECUTOR;
      if (!["get", "head", "list", "create", "cas", "remove", "binding"].includes(op)) return json({ error: "not_found" }, 404);
      return json(await target[op](body.args));
    }

    // Direct Store calls, as a caller would make them: the Store alone never writes.
    const store = url.pathname.match(/^\/store\/([^/]+)\/([^/]+)$/);
    if (method === "POST" && store) {
      const [, role, op] = store;
      const scoped = makeCountStore(scopedEnv(env, counts), role);
      if (!["get", "head", "list", "create", "binding"].includes(op)) return json({ error: "not_found" }, 404);
      return json(await scoped[op](body.args));
    }

    // Lifecycle RPC. The default name is the pinned scope; another name tests the scope pin.
    const lc = url.pathname.match(/^\/lc\/([^/]+)$/);
    if (method === "POST" && lc) {
      const [, op] = lc;
      if (!METHODS.has(op)) return json({ error: "not_found" }, 404);
      const stub = body.name === undefined ? lifecycleStub(env) : lifecycleStub(env, body.name);
      return json(await stub[op](body.args ?? {}));
    }

    // Out-of-band R2 access for the two readbacks the qualification must control: a late landing of
    // an in-flight PUT (create-only, like the one the gate issues) and a foreign writer.
    if (method === "POST" && url.pathname === "/r2/put-if-absent") {
      const bytes = new TextEncoder().encode(body.body);
      const landed = await countingBucket(env.CONTROL, counts).put(body.key, bytes, { onlyIf: { etagDoesNotMatch: "*" } });
      return json({ created: landed !== null, writes: counts.puts });
    }
    if (method === "POST" && url.pathname === "/r2/get") {
      const object = await env.CONTROL.get(body.key);
      if (object === null) return json({ observed: "absent" });
      const bytes = new Uint8Array(await object.arrayBuffer());
      return json({ observed: "present", size: bytes.byteLength, text: new TextDecoder().decode(bytes), etag: object.etag });
    }
    return json({ error: "not_found" }, 404);
  },
};
