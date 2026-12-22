// Only the loopback test may boot this entrypoint. All bucket side effects still use real R2.
import { env as bindings } from "cloudflare:workers";
import { verifier } from "../gate.js";
import receiver, { CountCoordinatorStore, MarkerAdmissionLifecycle } from "../receiver.mjs";
import harness from "../harness.mjs";
import { executionJournal } from "../execution-probe.mjs";

export { CountDispatch, CountCoordinatorStore, JoinedLeafAuthority } from "../receiver.mjs";

async function trace(env, event) {
  await (await env.STOP_TRACE.fetch("http://trace/stop", {
    method: "POST", body: JSON.stringify(event),
  })).arrayBuffer();
}

export class ObservedStopLifecycle extends MarkerAdmissionLifecycle {
  static verifier = {
    ...verifier,
    async resume(identity, evidence) {
      if (bindings.COUNT_JOINED_STOP_RELEASE !== "1") return verifier.resume(identity, evidence);
      const response = await bindings.COUNT_RESUME_OBSERVER.fetch("http://observer/resume", {
        method: "POST", body: JSON.stringify({ identity, authorization: evidence.authorization }),
      });
      if (!response.ok || await bindings.CONTROL.head(bindings.COUNT_STORE_ROOT + "_ops/stop.json")) return null;
      return response.json();
    },
  };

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
              return { size: object.size, etag: "f".repeat(32), customMetadata: object.customMetadata,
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
          const row = operation ? executionJournal(ctx.storage.sql).find(row => row.operation_id === operation) : null;
          await trace(env, { target: name, op: "put", key, operation, onlyIf: options?.onlyIf,
            journal: row && { seq: row.seq, state: row.state, attempted: row.bucket_attempted, key: row.key,
              operation: row.operation_id, condition: row.condition, etag: row.etag } });
          const landed = await bucket.put(key, body, options);
          if (landed && name === "OUTPUT" && row?.seq === 16 && env.STOP_DROP_BUCKET_ACK === "1") {
            await trace(env, { target: name, op: "drop_ack", key, operation, landedETag: landed.etag });
            await (await env.HOLD.fetch("http://hold/native-part-ack")).arrayBuffer();
            throw new Error("fixture lost the R2 response before the authority received its ETag");
          }
          return landed;
        },
      };
    };
    super(ctx, { ...env, CONTROL: wrap("CONTROL"), OUTPUT: wrap("OUTPUT") });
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
    if (request.method === "POST" && url.pathname === "/lc/resume" && !url.search) {
      return harness.fetch(request, env);
    }
    return receiver.fetch(request, env, ctx);
  },
};
