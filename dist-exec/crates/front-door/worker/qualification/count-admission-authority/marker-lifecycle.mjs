// Local receiver only. All owner/marker effects for this scope pass through one SQLite DO;
// the read-only Store validates the request and no other writer is bound to these two keys.
import { AdmissionLifecycle } from "./harness.mjs";
import { reservationKey, sha256Hex, WRITE_REFUSED } from "./gate.js";

const encoder = new TextEncoder();
const hex = bytes => Array.from(bytes, b => b.toString(16).padStart(2, "0")).join("");
const unhex = value => Uint8Array.from(value.match(/../g), b => Number.parseInt(b, 16));
const unknown = { status: "unknown", attempted: true };
const rejected = reason => ({ status: "rejected", reason });
const epoch = 1;
const generation = 1;
const maxMarker = 4096;

export function markerScope(env) {
  const execution = env.COUNT_STORE_EXECUTION_ID;
  const owner = env.COUNT_MARKER_OWNER;
  const root = env.COUNT_MARKER_OUTPUT_ROOT;
  const prefix = env.COUNT_STORE_ROOT;
  const legacy = `_ops/running/${execution}`;
  const scope = `${env.COUNT_MARKER_CONTROL}|${root}|${execution}|${owner}`;
  return { execution, owner, root, prefix, scope, legacy,
    marker: `${legacy}~${owner}`, slot: `_ops/owners/${execution}` };
}

async function bounded(bucket, key, maxBytes) {
  const object = await bucket.get(key);
  if (object === null) return null;
  if (object.size > maxBytes) throw new Error("oversized observation");
  return { bytes: new Uint8Array(await object.arrayBuffer()), etag: object.etag };
}

export class MarkerAdmissionLifecycle extends AdmissionLifecycle {
  static markerStorage = env => env.markerReader();

  constructor(ctx, env) {
    // The reader closes over this DO's journal and configured bucket, never an RPC argument.
    super(ctx, { ...env, markerReader: () => this.#markerReader() });
    ctx.blockConcurrencyWhile(async () => {
      ctx.storage.sql.exec(`CREATE TABLE IF NOT EXISTS marker_effects (
        seq INTEGER PRIMARY KEY, op TEXT NOT NULL, key TEXT NOT NULL,
        body_hex TEXT, condition TEXT, operation_id TEXT,
        state TEXT NOT NULL, etag TEXT, observed_hex TEXT
      )`);
      ctx.storage.sql.exec(`CREATE TABLE IF NOT EXISTS capture_grant (
        id INTEGER PRIMARY KEY CHECK (id = 1), identity TEXT NOT NULL, nonce TEXT NOT NULL,
        state TEXT NOT NULL CHECK (state IN ('pending', 'closed'))
      )`);
    });
  }

  markerJournal() {
    const sql = this.ctx.storage.sql;
    return {
      effects: sql.exec("SELECT * FROM marker_effects ORDER BY seq").toArray(),
      operations: sql.exec("SELECT * FROM operations WHERE action != 'publish' ORDER BY seq").toArray(),
      ...(this.env.COUNT_CAPTURE_IDENTITY && { capture: this.#capture() ?? null }),
      collisions: sql.exec("SELECT * FROM collisions ORDER BY operation_id").toArray(),
    };
  }

  #step(seq) {
    return this.ctx.storage.sql.exec("SELECT * FROM marker_effects WHERE seq = ?", seq).toArray()[0];
  }

  #capture() {
    return this.ctx.storage.sql.exec("SELECT identity, state FROM capture_grant WHERE id = 1").toArray()[0];
  }

  // This profile owns only admission, markers and a local read-only capture. The reservation
  // is the only publish operation it can register, including after a STOP or restart.
  registerOperation(args) {
    if (this.env.COUNT_CAPTURE_IDENTITY || this.#capture()) {
      const op = args?.operation;
      const reservation = this.env.COUNT_STORE_ROOT + reservationKey(this.env);
      if (op?.action === "publish" && op.key !== reservation) return { ok: false, error: "capture_only" };
    }
    return super.registerOperation(args);
  }

  async capturePhase(op, args) {
    const env = this.env;
    if (!env.COUNT_CAPTURE_IDENTITY) return rejected("capture_disabled");
    const pin = JSON.parse(env.COUNT_CAPTURE_IDENTITY);
    const identity = JSON.stringify(pin);
    const { nonce, ...requested } = args ?? {};
    const keys = Object.keys(pin);
    if (typeof nonce !== "string" || !/^[0-9a-f]{32}$/.test(nonce) ||
        Object.keys(requested).length !== keys.length || !keys.every(key => requested[key] === pin[key])) {
      return rejected("capture_identity");
    }
    const { scope, prefix } = markerScope(env);
    if (this.ctx.id.name !== scope || scope !== env.COUNT_LIFECYCLE_SCOPE) return rejected("scope_mismatch");
    if (await env.CONTROL.head(prefix + "_ops/stop.json") !== null) return { status: "stopped" };

    // Lifecycle STOP and the single-use grant are ordered by this same SQLite object.
    const result = this.ctx.storage.transactionSync(() => {
      const lifecycle = this.status();
      if (lifecycle.stop.installed) return { status: "stopped" };
      if (!lifecycle.scope_bound || lifecycle.epoch !== epoch || lifecycle.generation.active !== generation ||
          Date.now() >= pin.deadline_at_ms || this.#step(2)?.state !== "settled" ||
          this.#step(3)) return rejected("capture_unavailable");
      const sql = this.ctx.storage.sql;
      const grant = this.#capture();
      if (op === "capture_begin") {
        if (grant) return rejected("capture_already_granted");
        const reservation = sql.exec(
          "SELECT 1 FROM operations WHERE action = 'publish' AND object_key = ? AND epoch = ? AND generation = ? AND state = 'settled' AND record_sha256 = ?",
          prefix + reservationKey(env), epoch, generation, pin.receipt_sha256).toArray()[0];
        if (!reservation) return rejected("admission_required");
        sql.exec("INSERT INTO capture_grant VALUES (1, ?, ?, 'pending')", identity, nonce);
      } else if (op === "capture_finish" && grant?.identity === identity && grant.state === "pending") {
        const updated = sql.exec(
          "UPDATE capture_grant SET state = 'closed' WHERE id = 1 AND nonce = ? RETURNING id", nonce).toArray();
        if (!updated.length) return rejected("capture_grant_mismatch");
      } else {
        return rejected("capture_not_pending");
      }
      return { status: "ok", phase: op, identity: { ...pin, nonce } };
    });
    await this.ctx.storage.sync();
    return result;
  }

  releaseGeneration(args) {
    if ((this.env.COUNT_CAPTURE_IDENTITY || this.#capture()) &&
        (this.#capture()?.state !== "closed" || this.status().stop.installed)) {
      return { ok: false, error: "capture_release_unsettled" };
    }
    if (this.#step(4)?.state !== "settled") return { ok: false, error: "marker_release_unsettled" };
    return super.releaseGeneration(args);
  }

  // Called by #292, with its frozen operation identity. The journal gates all writers: during a
  // create observation cleanup is ineligible, and during a remove observation every effect has acked.
  #markerReader() {
    const { scope, execution, owner, root, prefix, marker, slot } = markerScope(this.env);
    return {
      binding: { role: "coordinator", scope, root, execution_id: execution, owner },
      readSnapshot: async ({ markerKey, ownerKey, removing, maxBytes }) => {
        if (markerKey !== root + marker || ownerKey !== root + slot) return null;
        const create = this.#step(2);
        if (removing ? this.#step(4)?.state !== "acked" || create?.state !== "settled" :
          create?.state !== "acked") return null;
        const observed = await bounded(this.env.CONTROL, prefix + marker, maxBytes);
        const held = await bounded(this.env.CONTROL, prefix + slot, maxBytes);
        if (!removing && observed && held && hex(held.bytes) === hex(encoder.encode(owner)) &&
            hex(observed.bytes) === create.body_hex) {
          this.ctx.storage.sql.exec("UPDATE marker_effects SET observed_hex = ? WHERE seq = 2", hex(observed.bytes));
        }
        return { marker: observed?.bytes ?? null, ownerSlot: held?.bytes,
          pinnedMarker: removing && create.observed_hex ? unhex(create.observed_hex) : undefined };
      },
    };
  }

  async markerEffect({ op, key, body_hex, etag }) {
    const env = this.env;
    const { scope, execution, owner, root, prefix, marker, slot } = markerScope(env);
    if (scope !== env.COUNT_LIFECYCLE_SCOPE || this.ctx.id.name !== scope) return rejected("scope_mismatch");
    const seq = key === slot && op === "create" ? 1 : key === marker && op === "create" ? 2 :
      key === marker && op === "remove" ? 3 : key === slot && op === "cas" ? 4 : 0;
    if (!seq) return rejected("out_of_scope");
    const body = body_hex ? unhex(body_hex) : null;
    const verdict = await env.STORE_COORDINATOR[op]({ key,
      ...(body && { body }), ...(etag !== undefined && { etag }) });
    if (verdict.reason !== WRITE_REFUSED) return verdict;

    const create = this.#step(2);
    if (seq === 1 && body_hex !== hex(encoder.encode(owner))) return rejected("owner_mismatch");
    if (seq === 2) {
      if (body.byteLength > maxMarker) return rejected("marker_too_large");
      const value = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(body));
      if (value?.execution_id !== execution || value?.owner !== owner ||
          value?.execution_root !== `${root}x/${execution}/`) return rejected("marker_scope");
    }
    if (seq === 4 && (body_hex !== hex(encoder.encode(`released:${owner}`)) ||
        etag !== this.#step(1)?.etag)) return rejected("release_identity");
    // An exact retry can inspect durable state through the test receipt, but never dispatches again.
    if (this.#step(seq)) return rejected("effect_already_recorded");
    const previous = this.#step(seq - 1);
    if (seq > 1 && previous?.state !== "settled") return rejected("prior_effect_unsettled");

    if (seq >= 3 && (env.COUNT_CAPTURE_IDENTITY || this.#capture()) &&
        this.#capture()?.state !== "closed") return rejected("capture_release_unsettled");

    // Confirm the trusted pre-delete pin, or deletion and the unchanged slot before the release CAS.
    if (seq >= 3) {
      const observed = await bounded(env.CONTROL, prefix + marker, maxMarker);
      const held = await bounded(env.CONTROL, prefix + slot, maxMarker);
      if (!held || held.etag !== this.#step(1).etag || hex(held.bytes) !== hex(encoder.encode(owner)) ||
          (seq === 3 ? !observed || hex(observed.bytes) !== create.observed_hex : observed !== null)) {
        return rejected("marker_snapshot_changed");
      }
    }
    const action = seq === 2 ? "marker_create" : "marker_remove";
    const markerHex = seq === 2 ? body_hex : create?.observed_hex;
    const record = markerHex && await sha256Hex(unhex(markerHex));
    const operation = record && {
      operation_id: await sha256Hex(encoder.encode(JSON.stringify([scope, epoch, generation, action, record]))),
      action, execution_id: execution, key: root + marker, record_sha256: record, bytes: markerHex.length / 2,
    };
    const args = { epoch, generation, operation };
    // STOP in CONTROL is a refusal even before the lifecycle STOP is installed.
    if (await env.CONTROL.head(prefix + "_ops/stop.json") !== null) {
      return op === "remove" ? rejected("stopped") : { status: "stopped" };
    }
    const state = this.status();
    const reservation = env.COUNT_STORE_ROOT + reservationKey(env);
    const admitted = this.ctx.storage.sql.exec(
      "SELECT 1 FROM operations WHERE action = 'publish' AND object_key = ? AND epoch = ? AND generation = ? AND state = 'settled'",
      reservation, epoch, generation).toArray()[0];
    if (state.stop.installed) return op === "remove" ? rejected("stopped") : { status: "stopped" };
    if (!state.scope_bound || state.generation.active !== generation || !admitted) return rejected("admission_required");
    if (this.#step(seq)) return rejected("effect_already_recorded");
    if (seq === 2 || seq === 3) {
      const grant = this.registerOperation(args);
      if (grant.disposition !== "dispatch") return rejected(grant.error ?? "marker_already_registered");
    }
    const condition = op === "create" ? "*" : etag ?? null;
    this.ctx.storage.sql.exec(
      "INSERT INTO marker_effects (seq, op, key, body_hex, condition, operation_id, state) VALUES (?, ?, ?, ?, ?, ?, 'pending')",
      seq, op, prefix + key, body_hex ?? null, condition, operation?.operation_id ?? null);
    await this.ctx.storage.sync();

    const bucket = env.CONTROL;
    const full = prefix + key;
    let result;
    if (op === "remove") {
      await bucket.delete(full);
      if (await bucket.head(full) !== null) return unknown;
      result = { status: "removed" };
    } else {
      const landed = await bucket.put(full, body, {
        onlyIf: op === "create" ? { etagDoesNotMatch: "*" } : { etagMatches: etag },
      });
      if (!landed) {
        if (seq === 2) await this.recordCollision(args);
        return { status: op === "create" ? "conflict" : "stale" };
      }
      result = { status: op === "create" ? "created" : "swapped", etag: landed.etag, size: landed.size };
      if (seq === 2 && env.COUNT_QUALIFICATION_FAULT === "hold-marker-ack") {
        await (await env.HOLD.fetch("http://hold/marker-ack")).arrayBuffer();
      }
    }
    this.ctx.storage.sql.exec("UPDATE marker_effects SET state = 'acked', etag = ? WHERE seq = ?", result.etag ?? null, seq);
    if (seq === 2 || seq === 4) {
      const settlement = await this.settleOperation(args);
      if (settlement.state !== "settled") return unknown;
    }
    this.ctx.storage.sql.exec("UPDATE marker_effects SET state = 'settled' WHERE seq = ?", seq);
    if (seq === 4 && env.COUNT_CAPTURE_IDENTITY &&
        !this.releaseGeneration({ epoch, generation }).ok) return unknown;
    return result;
  }
}
