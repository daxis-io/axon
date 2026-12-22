// Only the loopback test may boot this entrypoint. All bucket side effects still use real R2.
import { reservationKey } from "../gate.js";
import { fullSuccessorEnabled, lockReleaseControl, markerScope, releaseEnabled } from "../marker-lifecycle.mjs";
import receiver, { CountCoordinatorStore, MarkerAdmissionLifecycle } from "../receiver.mjs";
import harness from "../harness.mjs";
import { executionJournal } from "../execution-probe.mjs";

export { CountDispatch, CountCoordinatorStore, JoinedLeafAuthority } from "../receiver.mjs";

async function trace(env, event) {
  await (await env.STOP_TRACE.fetch("http://trace/stop", {
    method: "POST", body: JSON.stringify(event),
  })).arrayBuffer();
}

// Only execution-local singleton tables get a second namespace. The lifecycle row, STOP ack,
// operations, collisions and successor reservation all stay in the original transaction domain.
const laneTables = /\b(marker_effects|capture_grant|joined_dispatch|joined_exchange|joined_table_reads|joined_exchange_reads|joined_writer|joined_native_drain|marker_write_versions|execution_probe|execution_effects)\b/g;
const laneMethods = new Set(["markerJournal", "markerEffect", "capturePhase", "executionCall",
  "joinedLeaf", "joinedStopStatus", "joinedNative", "recordNativeDrain"]);

export class ObservedStopLifecycle extends MarkerAdmissionLifecycle {
  #controlLocked = false;
  #successorLane;

  async successorCall(method, ...args) {
    const refused = reason => method === "joinedLeaf" ? false :
      method === "joinedStopStatus" ? 503 : { status: "rejected", reason };
    if (!this.#successorLane || !laneMethods.has(method)) return refused("successor_disabled");
    if (method === "markerJournal") return this.#successorLane.markerJournal();
    const unlock = this[lockReleaseControl]();
    if (!unlock) return refused("release_control_unavailable");
    try {
      return await this.#successorLane[method](...args);
    } finally {
      unlock();
    }
  }

  // This capability is wired only in the isolated local graph. All fixture writes to the
  // held keys or physical STOP go through this DO, and the coordinator Store is read-only.
  [lockReleaseControl]() {
    if (this.env.STOP_RELEASE_CONTROL !== "authority-only" || this.#controlLocked) return null;
    this.#controlLocked = true;
    return () => { this.#controlLocked = false; };
  }

  async releaseFixture({ op, object, body, writer, state, nonce }) {
    if (!releaseEnabled(this.env)) return { ok: false };
    const scope = markerScope(this.env);
    if (op === "late-predecessor-cas" && this.env.COUNT_FULL_SUCCESSOR) {
      const [first] = executionJournal(this.ctx.storage.sql);
      if (body?.op !== "cas" || body.args?.key !== first?.key.slice(scope.prefix.length)) return { ok: false };
      const grant = this.ctx.storage.sql.exec("SELECT nonce FROM capture_grant WHERE id = 1").toArray()[0];
      return { nonceMatches: typeof nonce === "string" && grant?.nonce === nonce,
        result: await this.executionCall(nonce, body) };
    }
    if (op === "try-successor") {
      return this.admitSuccessor({ key: reservationKey({ ...this.env,
        COUNT_STORE_EXECUTION_ID: this.env.COUNT_RELEASE_SUCCESSOR.execution }), body }, writer);
    }
    const unlock = this[lockReleaseControl]();
    if (!unlock) return { ok: false };
    try {
      const scenario = this.env.STOP_RELEASE_CASE;
      if (op === "pending-read") {
        if (scenario !== "evidence-drift" || !["issued", "complete"].includes(state)) return { ok: false };
        const sql = this.ctx.storage.sql;
        const { key } = sql.exec("SELECT key FROM joined_table_reads ORDER BY key LIMIT 1").one();
        sql.exec("UPDATE joined_table_reads SET state = ? WHERE key = ?", state, key);
        return { ok: true };
      }
      const rows = executionJournal(this.ctx.storage.sql);
      const key = { marker: scope.prefix + scope.marker, slot: scope.prefix + scope.slot,
        stop: scope.prefix + "_ops/stop.json", part: rows[15]?.key,
        reservation: scope.prefix + reservationKey(this.env) }[object];
      if (!key) return { ok: false };
      const bucket = object === "part" ? this.env.OUTPUT : this.env.CONTROL;
      if (op === "inspect") {
        const found = await bucket.get(key);
        return found ? { text: await new Response(found.body).text(), etag: found.etag, version: found.version,
          metadata: found.customMetadata } : null;
      }
      const allowedReplacement = scenario === `${object}-replaced` ||
        scenario === "evidence-drift" && ["part", "reservation"].includes(object) ||
        scenario === "slot-lost" && object === "slot";
      if (op === "replace" && allowedReplacement && this.status().stop.installed &&
          this.status().generation.active === 1) {
        const landed = await bucket.put(key, body);
        return { etag: landed.etag, version: landed.version };
      }
      if (op === "stop" && object === "stop" &&
          ["resume-stopped", "successor-stopped", "slot-lost", "delete-lost"].includes(scenario)) {
        const landed = await bucket.put(key, body, { onlyIf: { etagDoesNotMatch: "*" } });
        return landed ? { etag: landed.etag, version: landed.version } : null;
      }
      return { ok: false };
    } finally {
      unlock();
    }
  }

  constructor(ctx, env) {
    const wrap = name => {
      const bucket = env[name];
      const passthrough = op => async (...args) => {
        await trace(env, { target: name, op, key: args[0] });
        return bucket[op](...args);
      };
      return {
        head: passthrough("head"), list: passthrough("list"),
        async delete(key) {
          await passthrough("delete")(key);
          if (name === "CONTROL" && env.STOP_RELEASE_FAULT === "delete-ack-lost") {
            throw new Error("fixture lost the marker DELETE acknowledgement");
          }
        },
        async get(key, ...args) {
          await trace(env, { target: name, op: "get", key });
          if (name === "CONTROL" && env.STOP_RELEASE_FAULT === "marker-unreadable" && key.includes("/_ops/running/")) {
            throw new Error("fixture could not read the marker");
          }
          const object = await bucket.get(key, ...args);
          if (name === "CONTROL" && env.STOP_RELEASE_FAULT && key.includes("/_ops/owners/")) {
            const row = ctx.storage.sql.exec("SELECT * FROM joined_stop_release WHERE epoch = 1").toArray()[0];
            if (row?.delete_acked && !row.slot_attempted && env.STOP_RELEASE_FAULT === "after-delete") {
              throw new Error("fixture interrupted release after the durable DELETE acknowledgement");
            }
            if (row?.slot_etag && env.STOP_RELEASE_FAULT === "after-slot") {
              throw new Error("fixture interrupted release after the durable CAS acknowledgement");
            }
            if (row?.slot_etag && object && env.STOP_RELEASE_FAULT === "slot-etag-drift") {
              return { size: object.size, etag: "f".repeat(32), version: object.version, customMetadata: object.customMetadata,
                arrayBuffer: () => object.arrayBuffer() };
            }
          }
          if (!object || name !== "OUTPUT" || key !== env.STOP_ETAG_VIEW?.key) return object;
          const body = await object.arrayBuffer();
          const sha256 = Array.from(new Uint8Array(await crypto.subtle.digest("SHA-256", body)),
            b => b.toString(16).padStart(2, "0")).join("");
          await trace(env, { target: name, op: "read_view", key, actualETag: object.etag,
            etag: env.STOP_ETAG_VIEW.etag, sha256, size: object.size, operation: object.customMetadata?.operation });
          return { size: object.size, etag: env.STOP_ETAG_VIEW.etag, customMetadata: object.customMetadata,
            body: new Response(body).body, arrayBuffer: async () => body };
        },
        async put(key, body, options) {
          const operation = options?.customMetadata?.operation;
          const next = env.COUNT_FULL_SUCCESSOR;
          const sql = next && key.includes(next.execution) ? successorSql : ctx.storage.sql;
          const row = operation ? executionJournal(sql).find(row => row.operation_id === operation) : null;
          await trace(env, { target: name, op: "put", key, operation, onlyIf: options?.onlyIf,
            journal: row && { seq: row.seq, state: row.state, attempted: row.bucket_attempted, key: row.key,
              operation: row.operation_id, condition: row.condition, etag: row.etag } });
          const landed = await bucket.put(key, body, options);
          if (landed && name === "OUTPUT" && row?.seq === 16 && env.STOP_DROP_BUCKET_ACK === "1") {
            await trace(env, { target: name, op: "drop_ack", key, operation, landedETag: landed.etag });
            await (await env.HOLD.fetch("http://hold/native-part-ack")).arrayBuffer();
            throw new Error("fixture lost the R2 response before the authority received its ETag");
          }
          if (landed && name === "CONTROL" && key.includes("/_ops/owners/") &&
              options?.onlyIf?.etagMatches && env.STOP_RELEASE_FAULT === "slot-ack-lost") {
            await trace(env, { target: name, op: "drop_ack", key, operation, landedETag: landed.etag });
            throw new Error("fixture lost the owner-slot CAS acknowledgement");
          }
          return landed;
        },
      };
    };
    const successorSql = { exec: (query, ...args) => ctx.storage.sql.exec(
      query.replace(laneTables, "successor_$1"), ...args) };
    const observed = { ...env, CONTROL: wrap("CONTROL"), OUTPUT: wrap("OUTPUT") };
    super(ctx, observed);
    const pin = env.COUNT_FULL_SUCCESSOR;
    if (!pin || !releaseEnabled(env) || env.STOP_RELEASE_CONTROL !== "authority-only") return;
    const { execution, markerOwner, capture } = pin;
    if (execution !== env.COUNT_RELEASE_SUCCESSOR.execution || execution === env.COUNT_STORE_EXECUTION_ID ||
        !/^[0-9a-f]{64}$/.test(markerOwner) || markerOwner === env.COUNT_MARKER_OWNER ||
        capture.receipt_sha256 !== env.COUNT_RELEASE_SUCCESSOR.receipt_sha256 || !env.COUNT_SUCCESSOR_STORE) {
      throw new Error("invalid successor qualification pin");
    }
    const laneEnv = { ...observed, COUNT_RELEASE_FULL_SUCCESSOR: "1", COUNT_STORE_EXECUTION_ID: execution,
      COUNT_MARKER_OWNER: markerOwner, COUNT_CAPTURE_IDENTITY: JSON.stringify(capture),
      STORE_COORDINATOR: env.COUNT_SUCCESSOR_STORE, COUNT_QUALIFICATION_FAULT: "" };
    if (!fullSuccessorEnabled(laneEnv)) throw new Error("successor qualification disabled");
    const laneCtx = {
      id: ctx.id, blockConcurrencyWhile: callback => ctx.blockConcurrencyWhile(callback),
      storage: { sql: successorSql, sync: () => ctx.storage.sync(),
        transactionSync: callback => ctx.storage.transactionSync(callback) },
    };
    this.#successorLane = new MarkerAdmissionLifecycle(ctx, laneEnv, laneCtx);
  }
}

// This alternate Store presents the expected authority binding and would perform a valid CAS or
// create. Log its entry before touching CONTROL so a speculative RPC cannot escape the test.
export class WritableStopStore extends CountCoordinatorStore {
  async binding() {
    await trace(this.env, { target: "STORE_COORDINATOR", op: "binding", writable: true });
    return { status: "bound", role: "coordinator", root: this.env.COUNT_STORE_ROOT,
      execution_id: this.env.COUNT_STORE_EXECUTION_ID };
  }

  async #put(op, { key, body, etag }) {
    await trace(this.env, { target: "STORE_COORDINATOR", op, key, etag });
    const env = this.env;
    const id = env.COUNT_STORE_EXECUTION_ID;
    if (!key.startsWith(`x/${id}/_control/${id}/`)) return { status: "rejected" };
    const result = await env.CONTROL.put(env.COUNT_STORE_ROOT + key, body, {
      onlyIf: op === "cas" ? { etagMatches: etag } : { etagDoesNotMatch: "*" },
    });
    return result ? { status: op === "cas" ? "swapped" : "created", etag: result.etag } : { status: "stale" };
  }

  cas(args) { return this.#put("cas", args); }
  create(args) { return this.#put("create", args); }
}

export default {
  fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (request.method === "POST" && url.pathname === "/lc/releaseFixture" && !url.search && releaseEnabled(env)) {
      return request.json().then(args => env.COUNT_LIFECYCLE.getByName(env.COUNT_LIFECYCLE_SCOPE).releaseFixture(args))
        .then(data => Response.json(data));
    }
    if (request.method === "POST" && url.pathname === "/lc/resume" && !url.search) {
      return harness.fetch(request, env);
    }
    return receiver.fetch(request, env, ctx);
  },
};
