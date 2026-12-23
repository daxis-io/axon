import { DurableObject } from "cloudflare:workers";
import { CountLifecycle } from "./count-lifecycle.js";
import { stopRecordAddress } from "./lib.js";

// COUNT CONTROL authority, create-only slice. One named Durable Object per pinned scope is the sole
// bound writer of a dedicated CONTROL bucket. The lifecycle (STOP, epoch, generation, operation) and
// this object's R2 effect journal share one SQLite database, so STOP and intents commit in one order.
// The lifecycle is held, not inherited: Durable Object RPC reaches only the methods of this class.
//
// Each object is created by one attempt, at most once. Its intent and random attempt ID are durable
// before the PUT; STOP and the intent are re-read in the same turn as the PUT. A completion is trusted
// only after a readback of the exact bytes, version, ETag and attempt. Anything else is held. Only an
// admission whose every write was acknowledged and read back by one uninterrupted call is granted; a
// later readback resolves what is stored but never grants. There is no delete, CAS, clear or resume.

const R2_WAIT_MS = 5_000;
// CountLifecycle's own limits, in characters of printable ASCII: its scope pin, and an operation key.
const MAX_SCOPE_LENGTH = 1024;
const MAX_KEY_LENGTH = 1024;
export const STOP_READ_WAIT_MS = 750; // the wait of the existing stopStatus contract in lib.js
const ADMISSION_FIELDS = "epoch,execution_id,generation,marker_key,owner,scope,slot_key";
const BUDGET_FIELDS = "deadline_at_ms,leaf_read_bytes,owner_sha256,planning_read_bytes,profile_sha256,reserved_table_read_bytes";
const DISPATCH_FIELDS = "deadline_at_ms,epoch,generation,identity,leaf_read_bytes,owner_sha256,profile_sha256,scope,task_bytes,task_sha256";
const TASK_FIELDS = "execution_id,fence,invocation_id,plan_digest,stage_id,task_id".split(",");
const PLANNING_BYTES = 16_384;
const LEAF_BYTES = 16_932;
const STOP_FIELDS = "epoch,reason,request_id,scope,stopped_by";
const encoder = new TextEncoder();

const refuse = (error, extra = {}) => ({ ok: false, error, ...extra });
const posInt = (value) => Number.isSafeInteger(value) && value > 0;
const digest = (value) => typeof value === "string" && /^[0-9a-f]{64}$/.test(value);
const shaped = (value, fields) => typeof value === "object" && value !== null &&
  Object.keys(value).sort().join(",") === fields;
const toHex = (bytes) => Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("");
const randomHex = (length) => toHex(crypto.getRandomValues(new Uint8Array(length)));
const sha256 = async (bytes) => toHex(new Uint8Array(await crypto.subtle.digest("SHA-256", bytes)));

// StopRecordV1 text rules (object-commit/src/ops.rs): bounded UTF-8 without control characters.
const stopText = (value, max) => typeof value === "string" && value.isWellFormed() &&
  encoder.encode(value).byteLength <= max && !/[\u0000-\u001f\u007f-\u009f]/.test(value);

// The deployment pins, or null. The committed placeholders and any partial or malformed value are null.
export function controlConfig(env) {
  const { COUNT_CONTROL_SCOPE: scope, COUNT_CONTROL_EXECUTION_ID: execution_id, COUNT_CONTROL_OWNER: owner } = env;
  if (env.COUNT_CONTROL_ENABLED !== "1") return null;
  if (typeof scope !== "string" || scope.length > MAX_SCOPE_LENGTH) return null;
  // The scope spelling the lifecycle's marker check accepts. No percent-escapes, so keys equal the path.
  if (!/^r2:\/\/[a-z0-9][a-z0-9-]*\/(?:(?!\.{1,2}\/)[A-Za-z0-9._=-]+\/)+$/.test(scope)) return null;
  const address = stopRecordAddress(scope);
  if (address === null || address.root !== scope) return null;
  if (!digest(execution_id) || typeof owner !== "string" || !/^[A-Za-z0-9_-]{1,128}$/.test(owner)) return null;
  // The lifecycle names the marker by its full URL. It is the longest key, so the R2 keys fit when it does.
  const marker_operation_key = `${scope}_ops/running/${execution_id}~${owner}`;
  if (address.key.length > MAX_KEY_LENGTH || marker_operation_key.length > MAX_KEY_LENGTH) return null;
  return {
    scope, execution_id, owner, marker_operation_key, admission: env.COUNT_CONTROL_ADMISSION === "1", stop_key: address.key,
    slot_key: `${address.prefix}_ops/owners/${execution_id}`,
    marker_key: `${address.prefix}_ops/running/${execution_id}~${owner}`,
  };
}

// Stops waiting after `ms`. The call itself may still take effect: a caller must treat that as unknown.
async function bounded(promise, ms) {
  let timer;
  try {
    return await Promise.race([promise,
      new Promise((_, reject) => { timer = setTimeout(() => reject(new Error("deadline")), ms); })]);
  } finally {
    clearTimeout(timer);
  }
}

class ControlLifecycle extends CountLifecycle {
  static markerStorage = (env) => env.markerReader;
}

export class CountControlAuthority extends DurableObject {
  #lifecycle;

  constructor(ctx, env) {
    super(ctx, env);
    const config = this.#config();
    // The lifecycle gets its scope pin and an exact reader. It never sees the bucket.
    this.#lifecycle = new ControlLifecycle(ctx, config === null ? {} : {
      COUNT_LIFECYCLE_SCOPE: config.scope,
      markerReader: {
        binding: { role: "coordinator", scope: config.scope, root: config.scope, execution_id: config.execution_id, owner: config.owner },
        readSnapshot: () => this.#readPair(),
      },
    });
    ctx.blockConcurrencyWhile(async () => {
      ctx.storage.sql.exec(`CREATE TABLE IF NOT EXISTS control_admission (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        identity TEXT NOT NULL,
        epoch INTEGER NOT NULL,
        generation INTEGER NOT NULL,
        granted INTEGER NOT NULL CHECK (granted IN (0, 1))
      )`);
      ctx.storage.sql.exec(`CREATE TABLE IF NOT EXISTS control_dispatch (
        id INTEGER PRIMARY KEY REFERENCES control_admission(id) CHECK (id = 1),
        receipt TEXT NOT NULL,
        task TEXT,
        spent INTEGER NOT NULL DEFAULT 0 CHECK (spent IN (0, 1))
      )`);
      // One row per object for the life of the authority: a primary key per kind is the one-time intent.
      ctx.storage.sql.exec(`CREATE TABLE IF NOT EXISTS control_effects (
        kind TEXT PRIMARY KEY CHECK (kind IN ('stop', 'slot', 'marker')),
        object_key TEXT NOT NULL UNIQUE,
        body TEXT NOT NULL,
        epoch INTEGER NOT NULL,
        generation INTEGER,
        attempt_id TEXT NOT NULL UNIQUE CHECK (length(attempt_id) = 64),
        state TEXT NOT NULL CHECK (state IN ('pending', 'undispatched', 'held', 'settled')),
        reason TEXT,
        observed TEXT,
        resolution TEXT CHECK (resolution IN ('acknowledged', 'readback')),
        version TEXT,
        etag TEXT
      )`);
      // A pending write belongs to an instance that is gone. It may have been sent and may still land.
      ctx.storage.sql.exec("UPDATE control_effects SET state = 'held', reason = 'instance_lost' WHERE state = 'pending'");
    });
  }

  // ---- RPC ----

  // Commits STOP and the intent of its record in one transaction, whatever else is pending. STOP is in
  // force from that commit; the physical record follows and may stay held without weakening it.
  async installStop(request) {
    const config = this.#config();
    if (config === null) return refuse("count_control_disabled");
    if (!shaped(request, STOP_FIELDS) || !posInt(request.epoch) || !digest(request.request_id) ||
        !stopText(request.stopped_by, 128) || request.stopped_by.trim() === "" || !stopText(request.reason, 1024)) {
      return refuse("invalid_request");
    }
    const { scope, epoch, request_id, stopped_by, reason } = request;
    if (scope !== config.scope) return refuse("scope_mismatch");
    const stop = this.#atomic(() => {
      const installed = this.#lifecycle.installStop({ epoch, request_id });
      if (!installed.ok) return installed;
      if (installed.replayed) {
        const stored = JSON.parse(this.#effect("stop").body);
        return stored.stopped_by === stopped_by && stored.reason === reason ? installed : refuse("stop_conflict", { request_id });
      }
      this.#intend("stop", config.stop_key, epoch, null,
        JSON.stringify({ version: 1, stopped_by, reason, at_ms: Date.now(), generation: randomHex(16) }));
      return installed;
    });
    if (!stop.ok) return stop;
    if (!stop.replayed) await this.#create("stop");
    const mirror = this.#effect("stop");
    return { ...stop, mirror: { state: mirror.state, reason: mirror.reason }, unresolved: this.#unresolved() };
  }

  // Admits the one pinned execution: owner slot, then running marker. Grants at most once, ever.
  async admit(request) {
    const reply = await this.#admit(request);
    return reply.ok ? reply : { ...reply, admitted: false };
  }

  bindDispatch(request) {
    return this.#authorizeDispatch(request, false);
  }

  spendDispatch(request) {
    return this.#authorizeDispatch(request, true);
  }

  // Status first re-reads each held write. An exact match resolves it; nothing here writes to R2.
  async status() {
    const config = this.#config();
    if (config === null) return refuse("count_control_disabled");
    for (const { kind } of this.#effects().filter((row) => row.state === "held")) {
      const seen = await this.#observe(kind);
      this.#resolve(kind, seen, "readback");
    }
    const { epoch, scope_bound, stop, generation, operations } = this.#lifecycle.status();
    const admission = this.#admission();
    return {
      ok: true, scope: config.scope, scope_bound, admission_enabled: config.admission, epoch, stop, generation: generation.active, operations,
      admission: admission && { epoch: admission.epoch, generation: admission.generation, granted: admission.granted === 1 },
      effects: this.#effects().map(({ kind, object_key, attempt_id, state, reason, observed, resolution, version, etag }) =>
        ({ kind, object_key, attempt_id, state, reason, observed, resolution, version, etag })),
    };
  }

  // "stopped" if SQLite or R2 says so, whatever else is wrong. "running" only when admission is enabled,
  // SQLite is readable, bound to exactly this scope and clear, and R2 confirms the record is absent. An
  // unbound authority is "unknown": its first admission or STOP binds the scope, and a read never does.
  async readStop() {
    const config = this.#config();
    if (config === null) return "unknown";
    if (this.#durableStop(config) === "stopped") return "stopped";
    const physical = await this.#physicalStop(config);
    const durable = this.#durableStop(config);
    if (durable === "stopped" || physical === "stopped") return "stopped";
    return config.admission && durable === "running" && physical === "running" ? "running" : "unknown";
  }

  // ---- Admission ----

  async #admit(request) {
    const config = this.#config();
    if (config === null) return refuse("count_control_disabled");
    if (!config.admission) return refuse("admission_disabled");
    const budgetMode = this.env.COUNT_CONTROL_BUDGET_DISPATCH === "1";
    const fields = budgetMode ? "budget," + ADMISSION_FIELDS : ADMISSION_FIELDS;
    if (!shaped(request, fields) || !posInt(request.epoch) || !posInt(request.generation) ||
        [request.scope, request.execution_id, request.owner, request.slot_key, request.marker_key].some((v) => typeof v !== "string")) {
      return refuse("invalid_request");
    }
    if (request.scope !== config.scope) return refuse("scope_mismatch");
    if (request.execution_id !== config.execution_id) return refuse("execution_mismatch");
    if (request.owner !== config.owner) return refuse("owner_mismatch");
    if (request.slot_key !== config.slot_key || request.marker_key !== config.marker_key) return refuse("key_mismatch");

    let receipt = null;
    if (budgetMode) {
      const { budget } = request;
      if (!shaped(budget, BUDGET_FIELDS) || !digest(budget.profile_sha256) ||
          !posInt(budget.deadline_at_ms) || budget.planning_read_bytes !== PLANNING_BYTES ||
          budget.leaf_read_bytes !== LEAF_BYTES || budget.reserved_table_read_bytes !== PLANNING_BYTES + LEAF_BYTES ||
          !this.#withinDeploymentCap(budget.reserved_table_read_bytes) ||
          budget.owner_sha256 !== await sha256(encoder.encode(config.owner))) return refuse("invalid_budget");
      const { scope, execution_id, owner, epoch, generation } = request;
      receipt = { scope, execution_id, owner, epoch, generation, ...budget };
    }

    const early = this.#decided(config, request);
    if (early) return early;
    const physical = await this.#physicalStop(config, receipt?.deadline_at_ms);
    if (physical !== "running") return refuse(physical === "stopped" ? "stopped" : "stop_unknown");
    const { scope, execution_id, owner } = config;
    const marker = JSON.stringify({ version: 1, execution_id, execution_root: `${scope}x/${execution_id}/`, owner, at_ms: Date.now() });
    const markerBytes = encoder.encode(marker);
    const operation = {
      operation_id: randomHex(32), action: "marker_create", execution_id,
      key: config.marker_operation_key, record_sha256: await sha256(markerBytes), bytes: markerBytes.byteLength,
    };

    const opened = this.#openAdmission(config, request, operation, receipt);
    if (!opened.opened) return opened;
    if (!await this.#create("slot")) return this.#notAdmitted("slot");
    // The marker's intent exists only once the slot is proven. STOP is checked in the same transaction.
    const marked = this.ctx.storage.transactionSync(() => {
      if (this.#stopped()) return false;
      if (receipt && Date.now() >= receipt.deadline_at_ms) return false;
      this.#intend("marker", config.marker_key, request.epoch, request.generation, marker);
      return true;
    });
    if (!marked) return refuse(this.#stopped() ? "stopped" : "deadline");
    if (!await this.#create("marker")) return this.#notAdmitted("marker");
    // The lifecycle settles its operation from a fresh exact read of both objects.
    const { epoch, generation } = request;
    const settled = await this.#lifecycle.settleOperation({ epoch, generation, operation });
    return this.ctx.storage.transactionSync(() => {
      if (this.#stopped()) return refuse("stopped"); // grant
      if (receipt && Date.now() >= receipt.deadline_at_ms) return refuse("deadline");
      if (settled.disposition !== "settled") return refuse("held", { effect: "admission", reason: settled.error ?? null });
      this.ctx.storage.sql.exec("UPDATE control_admission SET granted = 1 WHERE id = 1");
      return { ok: true, admitted: true, disposition: "admitted", epoch, generation };
    });
  }

  // The answer durable state already gives, or null. An existing admission is tracked, never re-run.
  #decided(config, { epoch, generation }) {
    const stored = this.#storedLifecycle();
    if (stored.scope !== null && stored.scope !== config.scope) return refuse("scope_mismatch");
    const current = stored.epoch;
    if (epoch !== current) return refuse("stale_epoch", { current_epoch: current });
    const admission = this.#admission();
    if (admission) {
      if (admission.identity !== this.#identity(config)) return refuse("identity_conflict");
      if (admission.epoch !== epoch || admission.generation !== generation) return refuse("stale_generation");
    }
    if (stored.stopped) return refuse("stopped");
    return admission && { ok: true, admitted: false, disposition: "tracked", granted: admission.granted === 1 };
  }

  // One transaction: generation, lifecycle operation, admission and slot intent, or nothing.
  #openAdmission(config, request, operation, receipt) {
    const { epoch, generation } = request;
    return this.#atomic(() => {
      const decided = this.#decided(config, request);
      if (decided) return decided;
      if (receipt && Date.now() >= receipt.deadline_at_ms) return refuse("deadline");
      const acquired = this.#lifecycle.acquireGeneration({ epoch });
      if (!acquired.ok) return acquired;
      if (acquired.generation !== generation) return refuse("stale_generation");
      const registered = this.#lifecycle.registerOperation({ epoch, generation, operation });
      if (registered.disposition !== "dispatch") return refuse(registered.error ?? "operation_not_new");
      this.ctx.storage.sql.exec("INSERT INTO control_admission (id, identity, epoch, generation, granted) VALUES (1, ?, ?, ?, 0)",
        this.#identity(config), epoch, generation);
      if (receipt) this.ctx.storage.sql.exec("INSERT INTO control_dispatch (id, receipt) VALUES (1, ?)", JSON.stringify(receipt));
      this.#intend("slot", config.slot_key, epoch, generation, config.owner);
      return { ok: true, opened: true };
    });
  }

  #dispatchRow() {
    return this.ctx.storage.sql.exec("SELECT * FROM control_dispatch WHERE id = 1").toArray()[0];
  }

  #withinDeploymentCap(bytes) {
    const cap = Number(this.env.COUNT_CONTROL_BUDGET_MAX_BYTES);
    return posInt(cap) && String(cap) === this.env.COUNT_CONTROL_BUDGET_MAX_BYTES && bytes <= cap;
  }

  #authorizeDispatch(request, spend) {
    const config = this.#config();
    if (!config?.admission || this.env.COUNT_CONTROL_BUDGET_DISPATCH !== "1") return refuse("count_control_disabled");
    if (!shaped(request, DISPATCH_FIELDS) || !shaped(request.identity, TASK_FIELDS.join(",")) ||
        !digest(request.task_sha256) || !posInt(request.task_bytes) || request.task_bytes > 1024 * 1024 ||
        !digest(request.identity.plan_digest) ||
        ![request.identity.stage_id, request.identity.task_id].every(value =>
          typeof value === "string" && value.length > 0 && encoder.encode(value).byteLength <= 128)) return refuse("invalid_dispatch");
    return this.ctx.storage.transactionSync(() => {
      if (this.#durableStop(config) !== "running") return refuse(this.#stopped() ? "stopped" : "stop_unknown");
      const row = this.#dispatchRow();
      const admission = this.#admission();
      if (!row || admission?.granted !== 1 || admission.identity !== this.#identity(config)) return refuse("dispatch_missing");
      const receipt = JSON.parse(row.receipt);
      const { epoch, generation } = this.#lifecycle.status();
      if (receipt.owner !== config.owner || receipt.execution_id !== config.execution_id ||
          receipt.scope !== config.scope || receipt.epoch !== epoch || receipt.generation !== generation.active ||
          admission.epoch !== epoch || admission.generation !== generation.active ||
          request.identity.execution_id !== receipt.execution_id || request.identity.fence !== receipt.generation ||
          request.identity.invocation_id !== `f${receipt.generation}-i1` ||
          !["scope", "epoch", "generation", "owner_sha256", "profile_sha256", "deadline_at_ms", "leaf_read_bytes"]
            .every(field => request[field] === receipt[field]) ||
          !this.#withinDeploymentCap(receipt.reserved_table_read_bytes)) return refuse("dispatch_mismatch");
      if (Date.now() >= receipt.deadline_at_ms) return refuse("deadline");
      const task = JSON.stringify({
        sha256: request.task_sha256, bytes: request.task_bytes,
        identity: Object.fromEntries(TASK_FIELDS.map(field => [field, request.identity[field]])),
      });
      if (spend) {
        if (row.spent || row.task !== task) return refuse("dispatch_unavailable");
        this.ctx.storage.sql.exec("UPDATE control_dispatch SET spent = 1 WHERE id = 1");
        return { ok: true, spent: true };
      }
      if (row.task !== null || row.spent) return refuse("dispatch_already_bound");
      this.ctx.storage.sql.exec("UPDATE control_dispatch SET task = ? WHERE id = 1", task);
      return { ok: true, bound: true };
    });
  }

  // Commits fn's writes only when its reply is ok. The lifecycle binds its scope before it checks an
  // epoch or a generation, so a refusal must roll back, not merely return.
  #atomic(fn) {
    const refused = new Error("refused");
    let reply;
    try {
      this.ctx.storage.transactionSync(() => {
        reply = fn();
        if (!reply.ok) throw refused;
      });
    } catch (error) {
      if (error !== refused) throw error;
    }
    return reply;
  }

  #notAdmitted(kind) {
    const { reason } = this.#effect(kind);
    return refuse(this.#stopped() ? "stopped" : "held", { effect: kind, reason });
  }

  // ---- R2 effects ----

  // Dispatches a new intent once. True only when this call's own acknowledgement and readback agree.
  async #create(kind) {
    await this.ctx.storage.sync();
    // No await from here to the PUT: STOP and the intent are read in the turn that sends it.
    const row = this.#effect(kind);
    if (!this.#mayDispatch(row)) {
      this.#mark(kind, "undispatched", "refused_before_dispatch");
      return false;
    }
    const deadline = kind === "stop" ? Infinity : this.#dispatchDeadline();
    const remaining = deadline - Date.now();
    if (remaining <= 0) {
      this.#mark(kind, "undispatched", "deadline");
      return false;
    }
    let ack;
    try {
      ack = await bounded(this.env.CONTROL.put(row.object_key, encoder.encode(row.body), {
        onlyIf: { etagDoesNotMatch: "*" },
        customMetadata: { attempt: row.attempt_id },
      }), Math.min(R2_WAIT_MS, remaining));
    } catch {
      this.#mark(kind, "held", "acknowledgement_lost");
      return false;
    }
    if (ack === null) {
      this.#mark(kind, "held", "collision");
      return false;
    }
    this.ctx.storage.sql.exec("UPDATE control_effects SET version = ?, etag = ? WHERE kind = ?", ack.version, ack.etag, kind);
    const seen = await this.#observe(kind, deadline);
    if (this.#resolve(kind, seen, "acknowledged")) return true;
    this.#mark(kind, "held", seen.reason);
    return false;
  }

  #mayDispatch(row) {
    if (row.state !== "pending" || this.#config() === null) return false;
    const { epoch, scope_bound, stop, generation } = this.#lifecycle.status();
    if (!scope_bound) return false;
    if (row.kind === "stop") return stop.installed;
    return !stop.installed && row.epoch === epoch && row.generation === generation.active;
  }

  // Reads one object back and compares it with its row: exact bytes, acknowledged version and ETag
  // (when an acknowledgement arrived) and attempt. Returns { bytes, version, etag } or { reason }.
  async #observe(kind, deadline = Infinity) {
    const row = this.#effect(kind);
    const expected = encoder.encode(row.body);
    let object;
    let bytes;
    try {
      const remaining = deadline - Date.now();
      if (remaining <= 0) return { reason: "deadline" };
      object = await bounded(this.env.CONTROL.get(row.object_key), Math.min(R2_WAIT_MS, remaining));
      if (object === null) return { reason: "absent" };
      if (object.size !== expected.byteLength) {
        await object.body?.cancel();
        return { reason: "bytes_mismatch" };
      }
      const bodyRemaining = deadline - Date.now();
      if (bodyRemaining <= 0) {
        await object.body?.cancel();
        return { reason: "deadline" };
      }
      bytes = new Uint8Array(await bounded(object.arrayBuffer(), Math.min(R2_WAIT_MS, bodyRemaining)));
    } catch {
      return { reason: "unreadable" };
    }
    if (row.version !== null && (object.version !== row.version || object.etag !== row.etag)) return { reason: "version_mismatch" };
    if (object.customMetadata?.attempt !== row.attempt_id) return { reason: "attempt_mismatch" };
    if (bytes.byteLength !== expected.byteLength || bytes.some((byte, i) => byte !== expected[i])) return { reason: "bytes_mismatch" };
    return { bytes, version: object.version, etag: object.etag };
  }

  // Settles a write from an exact observation, or records what was seen instead.
  #resolve(kind, seen, resolution) {
    if (seen.reason) {
      this.ctx.storage.sql.exec("UPDATE control_effects SET observed = ? WHERE kind = ? AND state != 'settled'", seen.reason, kind);
      return false;
    }
    this.ctx.storage.sql.exec(
      `UPDATE control_effects SET state = 'settled', reason = NULL, observed = NULL, resolution = ?, version = ?, etag = ?
       WHERE kind = ? AND state != 'settled'`, resolution, seen.version, seen.etag, kind);
    return true;
  }

  // The lifecycle's snapshot: both objects, each still exactly the one its row settled on.
  async #readPair() {
    const deadline = this.#dispatchDeadline();
    const slot = await this.#observe("slot", deadline);
    const marker = await this.#observe("marker", deadline);
    return slot.reason || marker.reason ? null : { ownerSlot: slot.bytes, marker: marker.bytes };
  }

  async #physicalStop(config, deadline = Infinity) {
    try {
      const remaining = deadline - Date.now();
      if (remaining <= 0) return "unknown";
      return await bounded(this.env.CONTROL.head(config.stop_key), Math.min(STOP_READ_WAIT_MS, remaining)) === null ? "running" : "stopped";
    } catch {
      return "unknown"; // An access error is not evidence of absence.
    }
  }

  // ---- Rows ----

  // Null unless this object is the one the pins name.
  #config() {
    const config = controlConfig(this.env);
    return config !== null && this.ctx.id.name === config.scope ? config : null;
  }

  #storedLifecycle() {
    return this.ctx.storage.sql.exec("SELECT scope, epoch, stopped FROM lifecycle WHERE id = 1").one();
  }

  // SQLite's side of a STOP read. A stored STOP wins over a scope it cannot match; missing, foreign or
  // unreadable state is unknown.
  #durableStop(config) {
    try {
      const row = this.#storedLifecycle();
      if (row.stopped !== 0) return "stopped";
      return row.scope === config.scope ? "running" : "unknown";
    } catch {
      return "unknown";
    }
  }

  #stopped() {
    return this.#lifecycle.status().stop.installed;
  }

  #identity({ scope, execution_id, owner }) {
    return JSON.stringify({ scope, execution_id, owner });
  }

  #admission() {
    return this.ctx.storage.sql.exec("SELECT * FROM control_admission WHERE id = 1").toArray()[0] ?? null;
  }

  #dispatchDeadline() {
    const budget = this.#dispatchRow();
    return budget ? JSON.parse(budget.receipt).deadline_at_ms : Infinity;
  }

  #effect(kind) {
    return this.ctx.storage.sql.exec("SELECT * FROM control_effects WHERE kind = ?", kind).one();
  }

  #effects() {
    return this.ctx.storage.sql.exec("SELECT * FROM control_effects ORDER BY rowid").toArray();
  }

  #unresolved() {
    return this.#effects().filter((row) => row.kind !== "stop" && (row.state === "pending" || row.state === "held"))
      .map(({ kind, state, reason }) => ({ kind, state, reason }));
  }

  #intend(kind, key, epoch, generation, body) {
    this.ctx.storage.sql.exec(
      "INSERT INTO control_effects (kind, object_key, body, epoch, generation, attempt_id, state) VALUES (?, ?, ?, ?, ?, ?, 'pending')",
      kind, key, body, epoch, generation, randomHex(32));
  }

  #mark(kind, state, reason) {
    this.ctx.storage.sql.exec("UPDATE control_effects SET state = ?, reason = ? WHERE kind = ? AND state = 'pending'", state, reason, kind);
  }
}
