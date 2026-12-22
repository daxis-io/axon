// Test-only entry: the real MarkerAdmissionLifecycle with a seeded, already settled joined STOP, so replay and
// drift run through the actual adapter without native binaries. The seed is not evidence that a joined STOP
// settles; only the native run in test/count-receiver-admission.test.mjs shows that.
import { MarkerAdmissionLifecycle, markerScope } from "../marker-lifecycle.mjs";

const mintStopAck = Symbol.for("axon.count-lifecycle.stop-ack-mint");
const stopAckWitness = Symbol.for("axon.count-lifecycle.stop-ack-witness");

export class SeededStopLifecycle extends MarkerAdmissionLifecycle {
  constructor(ctx, env) {
    const calls = [];
    const traced = target => new Proxy({}, { get: (_, op) => async (...args) => {
      calls.push({ target, op, key: args[0] });
      return target === "STORE_COORDINATOR" ? { status: "unbound" } : env[target][op](...args);
    } });
    super(ctx, { ...env, CONTROL: traced("CONTROL"), OUTPUT: traced("OUTPUT"), STORE_COORDINATOR: traced("STORE_COORDINATOR") });
    this.calls = calls;
  }

  bucketCalls() { return this.calls; }

  seed({ request_id, task }) {
    const sql = this.ctx.storage.sql;
    this.acquireGeneration({ epoch: 1 });
    this.installStop({ epoch: 1, request_id });
    sql.exec("INSERT INTO capture_grant (id, identity, nonce, state, probe) VALUES (1, '{}', 'nonce', 'pending', 1)");
    sql.exec("INSERT INTO joined_exchange VALUES (1, ?, 'grant')", task);
    sql.exec("INSERT INTO joined_native_drain VALUES (?)", task);
    for (const key of ["log", "data"]) {
      sql.exec("INSERT INTO joined_table_reads VALUES (?, 1, 1, 'sha', 'complete')", key);
    }
    for (let seq = 1; seq <= 20; seq++) {
      sql.exec("INSERT INTO execution_effects VALUES (?, '{}', ?, 'create', '*', ?, ?, 'settled', ?, 1)",
        seq, `row-${seq}`, `operation-${seq}`, seq.toString(16).padStart(2, "0"), `etag-${seq}`);
    }
    return this.status();
  }

  // The same commit the settlement makes, through the lifecycle's real mint and the adapter's real witness.
  acknowledge({ request_id, fence }) {
    return this.ctx.storage.transactionSync(() => {
      const sql = this.ctx.storage.sql;
      sql.exec("UPDATE capture_grant SET state = 'closed' WHERE id = 1");
      sql.exec("UPDATE lifecycle SET fenced = 1 WHERE id = 1");
      return this[mintStopAck]({ ...this[stopAckWitness](), scope: markerScope(this.env).scope, epoch: 1,
        stop_request_id: request_id, stop_seq: 1, generation: 1, fence });
    });
  }

  setTableState({ state }) {
    this.ctx.storage.sql.exec("UPDATE joined_table_reads SET state = ? WHERE key = 'data'", state);
    return { ok: true };
  }
}

export default {
  async fetch(request, env) {
    const method = new URL(request.url).pathname.slice(1);
    const stub = env.COUNT_LIFECYCLE.getByName(env.COUNT_LIFECYCLE_SCOPE);
    return Response.json(await stub[method](await request.json()));
  },
};
