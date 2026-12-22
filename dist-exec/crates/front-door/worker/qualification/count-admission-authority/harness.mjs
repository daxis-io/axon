// Test-only Worker entry for the COUNT admission qualification. Never deployed: the test boots it
// under the pinned Miniflare/workerd with local R2 (CONTROL, OUTPUT) and one SQLite Durable Object
// class. The lifecycle is the merged src/count-lifecycle.js, unchanged; its verifier is this
// qualification's. Routes are a narrow test surface, not production routes.
import { CountLifecycle } from "../../src/count-lifecycle.js";
import { admit, countingBucket, lifecycleStub, observeReceipt, operationOf, reconcile, scopedEnv, verifier } from "./gate.js";
import { makeCountStore } from "./fixtures/count-store-239e5833/count-store.js";

// The pinned #247 entrypoints, reached through Service bindings exactly as the deployed Store is.
export { CountCoordinatorStore, CountExecutorStore } from "./fixtures/count-store-239e5833/count-store-entry.js";

const SQL_MUTATION = /^\s*(insert|update|delete|replace|create|drop|alter)\b/i;

export class AdmissionLifecycle extends CountLifecycle {
  static verifier = verifier;
  // Qualification instrumentation: every SQLite mutation and durability sync this object issues is counted,
  // so a replay can be proven write-free by ordering and count, not only by comparing stored objects.
  #writes = { sql: 0, sync: 0 };

  constructor(ctx, env, sharedStorage = false) {
    super(ctx, env);
    if (sharedStorage) return;
    const sql = ctx.storage.sql;
    const exec = sql.exec.bind(sql);
    const writes = this.#writes;
    sql.exec = (query, ...args) => {
      if (SQL_MUTATION.test(query)) writes.sql += 1;
      return exec(query, ...args);
    };
    const storage = ctx.storage;
    const sync = storage.sync.bind(storage);
    storage.sync = () => {
      writes.sync += 1;
      return sync();
    };
    // Collision fence: one row per operation the authority has seen refused by the create-only PUT. It is
    // written before the operation is blocked, and settlement checks it first, so no later readback can
    // settle a known collision. Qualification-only: not part of the merged lifecycle schema.
    ctx.blockConcurrencyWhile(async () => {
      ctx.storage.sql.exec(`CREATE TABLE IF NOT EXISTS collisions (
        operation_id TEXT PRIMARY KEY CHECK (length(operation_id) = 64),
        object_key TEXT NOT NULL
      )`);
    });
  }

  // Instance-local counters since this object was created. Compare deltas, never absolute values.
  writeCount() {
    return { ok: true, sql: this.#writes.sql, sync: this.#writes.sync };
  }

  // The stored row for an identity, or null when the identity does not match a stored row exactly.
  #rowOf(operation) {
    if (typeof operation?.operation_id !== "string") return null;
    const row = this.ctx.storage.sql.exec(
      "SELECT operation_id, object_key, action FROM operations WHERE operation_id = ?", operation.operation_id).toArray()[0];
    return row && row.object_key === operation.key ? row : null;
  }

  #fenced(operationId) {
    return this.ctx.storage.sql.exec("SELECT 1 AS hit FROM collisions WHERE operation_id = ?", operationId).toArray().length > 0;
  }

  // The durable identity of a stored operation, read by the gate at the bucket-call boundary.
  durableIdentity({ operation_id } = {}) {
    const row = typeof operation_id === "string"
      ? this.ctx.storage.sql.exec("SELECT * FROM operations WHERE operation_id = ?", operation_id).toArray()[0]
      : undefined;
    if (!row) return { ok: false, error: "unknown_operation" };
    return {
      ok: true, operation_id: row.operation_id, state: row.state, collision: this.#fenced(row.operation_id),
      epoch: row.epoch, generation: row.generation, action: row.action, execution_id: row.execution_id,
      object_key: row.object_key, record_sha256: row.record_sha256, bytes: row.bytes,
    };
  }

  // A create-only PUT was refused by R2: the key already held an object. The fence is written first, then
  // publish is blocked through the base class. Markers stay unresolved behind the same fence.
  async recordCollision({ epoch, generation, operation } = {}) {
    const row = this.#rowOf(operation);
    if (!row) return { ok: false, error: "unknown_operation" };
    this.ctx.storage.sql.exec("INSERT OR IGNORE INTO collisions (operation_id, object_key) VALUES (?, ?)",
      row.operation_id, row.object_key);
    if (row.action !== "publish") return { ok: false, error: "collision_fail_closed" };
    return super.settleOperation({ epoch, generation, operation, evidence: { operation_id: row.operation_id, observed: "collision" } });
  }

  // The authority observes the persisted receipt key itself, bound to the stored operation row. A
  // caller cannot supply evidence: the base class receives only what this method reads. A fenced
  // (collided) operation is refused before any bucket read. A request whose identity does not match a
  // stored row never reaches the bucket, and the base class refuses it.
  async settleOperation({ epoch, generation, operation } = {}) {
    if (typeof operation?.operation_id === "string" && this.#fenced(operation.operation_id)) {
      return { ok: false, error: "collision_fail_closed" };
    }
    if (operation?.action === "marker_create" || operation?.action === "marker_remove") {
      return super.settleOperation({ epoch, generation, operation });
    }
    const row = this.#rowOf(operation);
    if (!row) return super.settleOperation({ epoch, generation, operation, evidence: {} });
    const evidence = await observeReceipt(this.env.CONTROL, row);
    return super.settleOperation({ epoch, generation, operation, evidence });
  }
}

// Mutation attempts that reached the bucket in this isolate (reset by a restart, which is a new isolate).
const counts = { puts: 0, deletes: 0 };
const METHODS = new Set(["status", "installStop", "acquireGeneration", "releaseGeneration",
  "registerOperation", "settleOperation", "resume", "stopAck", "stopAckRows", "writeCount", "driftForTest"]);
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

    // Out-of-band R2 writes that the qualification controls, each labelled by what it models. These do
    // not exercise /admit: the admission path issues its own conditional PUT inside gate.js.
    //   foreign writer: an object at the receipt key that this operation did not write (no provenance)
    //   late landing:   an in-flight PUT of this operation (carries its provenance) landing after a readback
    if (method === "POST" && url.pathname === "/r2/put-if-absent") {
      const bytes = new TextEncoder().encode(body.body);
      const customMetadata = body.provenance === undefined ? undefined : { operation: body.provenance };
      const landed = await countingBucket(env.CONTROL, counts).put(body.key, bytes, {
        onlyIf: { etagDoesNotMatch: "*" }, customMetadata,
      });
      return json({ created: landed !== null, writes: counts.puts });
    }
    if (method === "POST" && url.pathname === "/r2/get") {
      const object = await env.CONTROL.get(body.key);
      if (object === null) return json({ observed: "absent" });
      const bytes = new Uint8Array(await object.arrayBuffer());
      return json({
        observed: "present", size: bytes.byteLength, text: new TextDecoder().decode(bytes), etag: object.etag,
        provenance: object.customMetadata?.operation ?? null,
      });
    }
    return json({ error: "not_found" }, 404);
  },
};
