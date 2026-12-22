import { DurableObject } from "cloudflare:workers";

// Unregistered COUNT lifecycle authority: one Durable Object per deployment-pinned physical scope.
// Nothing imports this module and no wrangler config binds it. It makes no provider, R2 or network
// call. The canonical R2 execution record stays the publication source of truth; this object only
// records typed operations and their settlement. Each call runs in one synchronous SQLite
// transaction (ctx.storage.transactionSync). Awaited verification never commits on its own: the
// persisted identity is re-read in a later transaction and compared with the admitted snapshot.

const MAX_EVIDENCE_BYTES = 8 * 1024;
const MAX_RESULT_BYTES = 2 * 1024;
// Lifetime cap on retained operation rows across every epoch. Rows are never deleted here, so
// replay identity and unresolved work are always retained. A compaction policy needs separate review.
const MAX_RETAINED_OPERATIONS = 16;
const MAX_RECORD_BYTES = 64 * 1024 * 1024;
const MAX_MARKER_BYTES = 4096; // object-commit/src/ops.rs: MAX_RUNNING_MARKER_BYTES
const MAX_KEY_BYTES = 1024;
const ACTIONS = new Set(["publish", "marker_create", "marker_remove"]);
const encoder = new TextEncoder();

const digest = (value) => typeof value === "string" && /^[0-9a-f]{64}$/.test(value);
const posInt = (value) => Number.isSafeInteger(value) && value > 0;
const plain = (value) => typeof value === "object" && value !== null && !Array.isArray(value);
const bytesOf = (value) => encoder.encode(JSON.stringify(value)).byteLength;
const refuse = (error, extra = {}) => ({ ok: false, error, ...extra });
const keyOk = (value) => typeof value === "string" && value.length > 0 &&
  encoder.encode(value).byteLength <= MAX_KEY_BYTES && !/[\u0000-\u001f\u007f]/.test(value);

// Immutable identity snapshots. A commit compares canonical keys (strings) built from persisted scalars.
// Verifiers receive a fresh frozen copy parsed from the key, so nothing a verifier does can reach the
// object the commit compares against.
const frozenCopy = (key) => Object.freeze(JSON.parse(key));

// Identity of an admitted resume: the exact STOP installation and the admitted attempt sequence.
const resumeIdentity = (s) => ({
  scope: s.scope, epoch: s.epoch, stop_request_id: s.stop_request_id,
  stop_seq: s.stop_seq, attempt_seq: s.attempt_seq,
});

// STOP acknowledgement provenance. The proof is a row in stop_ack, separate from lifecycle.fenced: a
// refused resume can set fenced from caller-observed evidence, so the flag alone never proves a joined
// acknowledgement. The mint is keyed by a symbol rather than a method name, so Durable Object RPC cannot
// reach it (RPC addresses only string names). Trusted in-worker settlement code reaches it through the
// same registered symbol. It is deliberately not exported: a named export would become a Worker entrypoint.
const mintStopAck = Symbol.for("axon.count-lifecycle.stop-ack-mint");
// Live witness of the joined durable state. A subclass with a trusted joined adapter implements it
// synchronously and returns { owner, task, witness } read from its own SQLite rows, or null. The base
// class has no joined state, so it returns null: a generic lifecycle never trusts or mints an ack.
const stopAckWitness = Symbol.for("axon.count-lifecycle.stop-ack-witness");
const ownerOk = (value) => typeof value === "string" && /^[A-Za-z0-9_-]{1,128}$/.test(value);
const WITNESS_MAX = 256 * 1024;

// Exact identity of one joined STOP acknowledgement: scope and owner, the STOP installation (epoch,
// request ID, install sequence), the active generation, the admitted task and the fence digest. The
// witness (the exact durable rows the digest was computed from) is stored beside it and compared live.
const stopAckIdentity = (p) => JSON.stringify({
  scope: p.scope, owner: p.owner, epoch: p.epoch, stop_request_id: p.stop_request_id,
  stop_seq: p.stop_seq, generation: p.generation, task: p.task, fence: p.fence,
});

// Identity of a settlement: scope, epoch, generation and the exact typed operation.
const operationIdentity = (scope, row) => ({
  scope, epoch: row.epoch, generation: row.generation, operation_id: row.operation_id,
  action: row.action, execution_id: row.execution_id, object_key: row.object_key,
  record_sha256: row.record_sha256, bytes: row.bytes,
});

// Typed operation. operation_id names one attempt; the action identity (epoch, generation, action,
// execution, key) must be unique, so one execution can carry a create and a remove in one generation.
function operationOf(value) {
  if (!plain(value) || Object.keys(value).sort().join(",") !== "action,bytes,execution_id,key,operation_id,record_sha256") {
    return null;
  }
  if (!digest(value.operation_id) || !ACTIONS.has(value.action) || !digest(value.execution_id) ||
      !keyOk(value.key) || !digest(value.record_sha256) || !Number.isSafeInteger(value.bytes) ||
      value.bytes <= 0 || value.bytes > MAX_RECORD_BYTES) {
    return null;
  }
  return { operation_id: value.operation_id, action: value.action, execution_id: value.execution_id,
    key: value.key, record_sha256: value.record_sha256, bytes: value.bytes };
}

// Exact equality on every payload and action field. Scope, epoch and generation are checked separately.
const sameIdentity = (row, op) => row.action === op.action && row.execution_id === op.execution_id &&
  row.object_key === op.key && row.record_sha256 === op.record_sha256 && row.bytes === op.bytes;

function tracked(row) {
  return { ok: true, disposition: "tracked", state: row.state, reason: row.reason ?? null,
    result: row.result ? JSON.parse(row.result) : null };
}

async function observeMarker(reader, identity) {
  const { role, scope, root, execution_id, owner } = reader.binding;
  if (role !== "coordinator" || scope !== identity.scope || execution_id !== identity.execution_id ||
      typeof owner !== "string" || !/^[A-Za-z0-9_-]{1,128}$/.test(owner) ||
      typeof root !== "string" || !/^r2:\/\/[a-z0-9][a-z0-9-]*\/(?:(?!\.{1,2}\/)[A-Za-z0-9._=-]+\/)+$/.test(root)) {
    return null;
  }
  const markerKey = `${root}_ops/running/${execution_id}~${owner}`;
  if (identity.object_key !== markerKey || identity.bytes > MAX_MARKER_BYTES) return null;

  const removing = identity.action === "marker_remove";
  const snapshot = await reader.readSnapshot({ markerKey, ownerKey: `${root}_ops/owners/${execution_id}`,
    removing, maxBytes: MAX_MARKER_BYTES });
  if (!snapshot || (removing && snapshot.marker !== null)) return null;
  const marker = removing ? snapshot.pinnedMarker : snapshot.marker;
  const slot = snapshot.ownerSlot;
  const expectedSlot = removing ? `released:${owner}` : owner;
  if (!(marker instanceof Uint8Array) || marker.byteLength !== identity.bytes ||
      !(slot instanceof Uint8Array) || slot.byteLength !== expectedSlot.length) return null;
  const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
  if (decoder.decode(slot) !== expectedSlot) return null;

  const body = decoder.decode(marker);
  const { at_ms } = JSON.parse(body);
  // Match the exact RunningMarkerV1 encoding, including field order, with unambiguous fields.
  if (!Number.isSafeInteger(at_ms) || at_ms < 0 || body !== JSON.stringify({
    version: 1, execution_id, execution_root: `${root}x/${execution_id}/`, owner, at_ms,
  })) return null;
  const hash = new Uint8Array(await crypto.subtle.digest("SHA-256", marker));
  const record = Array.from(hash, (byte) => byte.toString(16).padStart(2, "0")).join("");
  return record === identity.record_sha256 ? { action: identity.action, record } : null;
}

export class CountLifecycle extends DurableObject {
  // Evidence-verification seam for publish and resume. Production has no verifier.
  // A verifier is { settle(identity, evidence), resume(identity, evidence) }. Each receives a frozen
  // copy of the admitted identity: settlement (scope, epoch, generation, exact operation) or resume
  // (scope, epoch, exact STOP request and install seq, admitted attempt seq). It must check evidence
  // against that identity. A boolean or absence observation is never evidence by itself.
  static verifier = null;

  // Authority-only factory. Its binding comes from trusted configuration independent of the RPC.
  // readSnapshot must return a coherent, bounded read of both exact keys or fail closed. Only null
  // for marker means definitive absence. A remove also needs immutable bytes pinned by a prior
  // trusted read of that exact marker with its slot held by the same non-reused owner, before deletion.
  // The adapter owns that provenance and the guard. Independent GETs under active writers are insufficient.
  static markerStorage = null;

  // RPCs and their in-flight reads are instance-local. Restart retains the operation row and drops
  // the read. A newer read for the execution supersedes an older one across both marker actions.
  #markerAttempts = new Map();

  constructor(ctx, env) {
    super(ctx, env);
    ctx.blockConcurrencyWhile(async () => {
      ctx.storage.sql.exec(`CREATE TABLE IF NOT EXISTS lifecycle (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        scope TEXT,
        epoch INTEGER NOT NULL CHECK (epoch > 0),
        stopped INTEGER NOT NULL CHECK (stopped IN (0, 1)),
        stop_request_id TEXT,
        stop_seq INTEGER NOT NULL,
        fenced INTEGER NOT NULL CHECK (fenced IN (0, 1)),
        drained INTEGER NOT NULL CHECK (drained IN (0, 1)),
        generation_seq INTEGER NOT NULL,
        active_generation INTEGER NOT NULL,
        attempt_seq INTEGER NOT NULL
      )`);
      ctx.storage.sql.exec(`CREATE TABLE IF NOT EXISTS operations (
        operation_id TEXT PRIMARY KEY CHECK (length(operation_id) = 64),
        seq INTEGER NOT NULL,
        scope TEXT NOT NULL,
        epoch INTEGER NOT NULL,
        generation INTEGER NOT NULL,
        action TEXT NOT NULL CHECK (action IN ('publish', 'marker_create', 'marker_remove')),
        execution_id TEXT NOT NULL CHECK (length(execution_id) = 64),
        object_key TEXT NOT NULL,
        record_sha256 TEXT NOT NULL CHECK (length(record_sha256) = 64),
        bytes INTEGER NOT NULL CHECK (bytes > 0),
        state TEXT NOT NULL CHECK (state IN ('pending', 'blocked', 'settled')),
        reason TEXT,
        result TEXT,
        UNIQUE (epoch, generation, action, execution_id, object_key)
      )`);
      ctx.storage.sql.exec("CREATE INDEX IF NOT EXISTS operations_unresolved ON operations (epoch, state)");
      // Additive migration: an object created before this table has no proof rows, so it fails closed.
      ctx.storage.sql.exec(`CREATE TABLE IF NOT EXISTS stop_ack (
        epoch INTEGER NOT NULL CHECK (epoch > 0),
        stop_request_id TEXT NOT NULL CHECK (length(stop_request_id) = 64),
        stop_seq INTEGER NOT NULL CHECK (stop_seq > 0),
        generation INTEGER NOT NULL CHECK (generation > 0),
        identity TEXT NOT NULL,
        witness TEXT NOT NULL,
        PRIMARY KEY (epoch, stop_request_id, stop_seq, generation)
      )`);
      ctx.storage.sql.exec(
        "INSERT OR IGNORE INTO lifecycle (id, scope, epoch, stopped, stop_request_id, stop_seq, fenced, drained, generation_seq, active_generation, attempt_seq) VALUES (1, NULL, 1, 0, NULL, 0, 0, 0, 0, 0, 0)");
    });
  }

  // The deployment pin must be a physical scope and the object must be named by it. Unnamed
  // objects (ctx.id.name undefined) and removed or changed pins are closed.
  #pinned() {
    const pin = this.env.COUNT_LIFECYCLE_SCOPE;
    return typeof pin === "string" && pin.length > 0 && pin.length <= 1024 &&
      /^[\x21-\x7e]+$/.test(pin) && this.ctx.id.name === pin ? pin : null;
  }

  // Run inside the mutation's transaction: binds the stored scope on first trusted use, and
  // refuses any mutation whose stored scope differs from the current pin.
  #authorize() {
    const pin = this.#pinned();
    if (pin === null) return refuse("allocation_closed");
    const s = this.#row();
    if (s.scope === null) {
      this.ctx.storage.sql.exec("UPDATE lifecycle SET scope = ? WHERE id = 1", pin);
      return null;
    }
    return s.scope === pin ? null : refuse("scope_mismatch");
  }

  #row() {
    return this.ctx.storage.sql.exec("SELECT * FROM lifecycle WHERE id = 1").one();
  }

  #unresolved(epoch) {
    return this.ctx.storage.sql.exec(
      "SELECT count(*) AS n FROM operations WHERE epoch = ? AND state != 'settled'", epoch).one().n;
  }

  // Historical replay: an operation is returned as tracked only in the current epoch and only for
  // its stored generation. Any other epoch or generation fails closed, settled or not. A STOP does not
  // change the epoch, so a replay under the same epoch's STOP is tracked (never a dispatch); a resume
  // changes the epoch, so replay across a resume fails closed (historical_epoch).
  #checked(epoch, generation, op) {
    const s = this.#row();
    if (epoch !== s.epoch) return { refusal: refuse("stale_epoch", { current_epoch: s.epoch }) };
    const row = this.ctx.storage.sql.exec("SELECT * FROM operations WHERE operation_id = ?", op.operation_id).toArray()[0];
    if (!row) return { refusal: refuse("unknown_operation") };
    if (row.epoch !== epoch) return { refusal: refuse("historical_epoch") };
    if (row.generation !== generation) return { refusal: refuse("operation_generation_mismatch") };
    if (row.scope !== s.scope) return { refusal: refuse("scope_mismatch") };
    if (!sameIdentity(row, op)) return { refusal: refuse("identity_conflict") };
    if (row.state !== "settled" && s.active_generation !== generation) {
      return { refusal: refuse("stale_generation", { generation: s.active_generation || null }) };
    }
    return { row, scope: s.scope };
  }

  #resumable(epoch, stopRequestId) {
    const s = this.#row();
    if (epoch !== s.epoch) return { refusal: refuse("stale_epoch", { current_epoch: s.epoch }) };
    if (!s.stopped) return { refusal: refuse("not_stopped") };
    if (s.stop_request_id !== stopRequestId) return { refusal: refuse("stop_identity_mismatch") };
    if (s.active_generation) return { refusal: refuse("generation_active", { generation: s.active_generation }) };
    const unresolved = this.#unresolved(epoch);
    if (unresolved) return { refusal: refuse("unresolved_operations", { unresolved }) };
    return { state: s };
  }

  // Reports STOP installed, publication fenced and provider drained as separate facts. The facts are
  // status only: they are cleared when a resume attempt is admitted and are never resume authority.
  status() {
    const s = this.#row();
    const operations = { pending: 0, blocked: 0, settled: 0 };
    for (const r of this.ctx.storage.sql.exec(
      "SELECT state, count(*) AS n FROM operations WHERE epoch = ? GROUP BY state", s.epoch).toArray()) {
      operations[r.state] = r.n;
    }
    const retained = this.ctx.storage.sql.exec("SELECT count(*) AS n FROM operations").one().n;
    const pin = this.#pinned();
    return {
      ok: true,
      epoch: s.epoch,
      trusted_scope: pin !== null,
      scope_bound: s.scope !== null && s.scope === pin,
      stop: { installed: s.stopped === 1, epoch: s.stopped ? s.epoch : null,
        request_id: s.stopped ? s.stop_request_id : null, seq: s.stop_seq },
      publication: { fenced: s.fenced === 1 },
      provider: { drained: s.drained === 1 },
      generation: { active: s.active_generation || null },
      resume: { attempt_seq: s.attempt_seq },
      operations,
      retained,
      retention_limit: MAX_RETAINED_OPERATIONS,
      resume_verifier: this.constructor.verifier !== null,
    };
  }

  // Idempotent per epoch and request. A different request for an installed STOP is a conflict.
  // Installing a STOP never touches the attempt sequence, which is monotonic for the object's lifetime.
  installStop({ epoch, request_id } = {}) {
    if (!posInt(epoch) || !digest(request_id)) return refuse("invalid_request");
    return this.ctx.storage.transactionSync(() => {
      const denied = this.#authorize();
      if (denied) return denied;
      const s = this.#row();
      if (epoch !== s.epoch) return refuse(epoch < s.epoch ? "stale_epoch" : "future_epoch", { current_epoch: s.epoch });
      if (s.stopped) {
        return s.stop_request_id === request_id
          ? { ok: true, replayed: true, stop_epoch: s.epoch, request_id, seq: s.stop_seq }
          : refuse("stop_conflict", { request_id: s.stop_request_id });
      }
      const seq = s.stop_seq + 1;
      this.ctx.storage.sql.exec(
        "UPDATE lifecycle SET stopped = 1, stop_request_id = ?, stop_seq = ?, fenced = 0, drained = 0 WHERE id = 1",
        request_id, seq);
      return { ok: true, replayed: false, stop_epoch: epoch, request_id, seq };
    });
  }

  // Trusted settlement only (not RPC). Must run inside the caller's transactionSync, after the caller has
  // set lifecycle.fenced for this same STOP, so the fence and the proof commit or roll back together.
  // Refuses unless the proof names exactly the current scope, epoch, STOP installation, generation, and
  // a fenced installation. A replay of the same identity writes nothing; a different identity for the
  // same installation and generation is a conflict. A refused resume never reaches this method.
  [mintStopAck](proof) {
    if (!plain(proof) || !ownerOk(proof.owner) || typeof proof.scope !== "string" || !digest(proof.task) ||
        !digest(proof.fence) || !posInt(proof.epoch) || !digest(proof.stop_request_id) ||
        !posInt(proof.stop_seq) || !posInt(proof.generation) || typeof proof.witness !== "string" ||
        proof.witness.length > WITNESS_MAX) {
      return refuse("invalid_stop_ack");
    }
    const denied = this.#authorize();
    if (denied) return denied;
    const s = this.#row();
    if (!s.stopped || !s.fenced) return refuse("stop_not_fenced");
    if (proof.scope !== s.scope || proof.epoch !== s.epoch || proof.stop_request_id !== s.stop_request_id ||
        proof.stop_seq !== s.stop_seq || proof.generation !== s.active_generation) {
      return refuse("stop_ack_identity_mismatch");
    }
    // Without a joined witness (generic base lifecycle) nothing can be proven, so nothing is minted.
    const live = this[stopAckWitness]();
    if (!live) return refuse("stop_ack_unwitnessed");
    if (live.owner !== proof.owner || live.task !== proof.task || live.witness !== proof.witness) {
      return refuse("stop_ack_witness_mismatch");
    }
    const identity = stopAckIdentity(proof);
    const existing = this.ctx.storage.sql.exec(
      "SELECT identity, witness FROM stop_ack WHERE epoch = ? AND stop_request_id = ? AND stop_seq = ? AND generation = ?",
      s.epoch, s.stop_request_id, s.stop_seq, s.active_generation).toArray()[0];
    if (existing) {
      return existing.identity === identity && existing.witness === proof.witness
        ? { ok: true, disposition: "replayed" } : refuse("stop_ack_conflict");
    }
    this.ctx.storage.sql.exec(
      "INSERT INTO stop_ack (epoch, stop_request_id, stop_seq, generation, identity, witness) VALUES (?, ?, ?, ?, ?, ?)",
      s.epoch, s.stop_request_id, s.stop_seq, s.active_generation, identity, proof.witness);
    return { ok: true, disposition: "minted" };
  }

  // Read-only. Trusted only for the current STOP installation and active generation, while publication is
  // fenced and the scope is pinned, and only when the stored proof still matches the live joined witness:
  // owner, admitted task and the exact durable rows. Any drift, a generic lifecycle, a resume, a release or
  // a new epoch is untrusted. It never writes.
  stopAck() {
    const pin = this.#pinned();
    const s = this.#row();
    const current = pin !== null && s.scope === pin && s.stopped === 1 && s.fenced === 1 && s.active_generation > 0;
    if (!current) return { ok: true, trusted: false };
    const row = this.ctx.storage.sql.exec(
      "SELECT identity, witness FROM stop_ack WHERE epoch = ? AND stop_request_id = ? AND stop_seq = ? AND generation = ?",
      s.epoch, s.stop_request_id, s.stop_seq, s.active_generation).toArray()[0];
    if (!row) return { ok: true, trusted: false };
    const stored = JSON.parse(row.identity);
    const live = this[stopAckWitness]();
    const exact = live !== null && stored.scope === s.scope && live.owner === stored.owner &&
      live.task === stored.task && live.witness === row.witness;
    return exact ? { ok: true, trusted: true, ack: stored } : { ok: true, trusted: false };
  }

  // Generic witness: no joined adapter, so no live durable state to prove anything against.
  [stopAckWitness]() {
    return null;
  }

  acquireGeneration({ epoch } = {}) {
    if (!posInt(epoch)) return refuse("invalid_epoch");
    return this.ctx.storage.transactionSync(() => {
      const denied = this.#authorize();
      if (denied) return denied;
      const s = this.#row();
      if (epoch !== s.epoch) return refuse("stale_epoch", { current_epoch: s.epoch });
      if (s.stopped) return refuse("stopped");
      if (s.active_generation) return refuse("generation_active", { generation: s.active_generation });
      const unresolved = this.#unresolved(epoch);
      if (unresolved) return refuse("unresolved_operations", { unresolved });
      const generation = s.generation_seq + 1;
      this.ctx.storage.sql.exec(
        "UPDATE lifecycle SET generation_seq = ?, active_generation = ? WHERE id = 1", generation, generation);
      return { ok: true, epoch, generation };
    });
  }

  releaseGeneration({ epoch, generation } = {}) {
    if (!posInt(epoch) || !posInt(generation)) return refuse("invalid_request");
    return this.ctx.storage.transactionSync(() => {
      const denied = this.#authorize();
      if (denied) return denied;
      const s = this.#row();
      if (epoch !== s.epoch) return refuse("stale_epoch", { current_epoch: s.epoch });
      if (s.active_generation !== generation) {
        return refuse("stale_generation", { generation: s.active_generation || null });
      }
      const unresolved = this.#unresolved(epoch);
      if (unresolved) return refuse("unresolved_operations", { unresolved });
      this.ctx.storage.sql.exec("UPDATE lifecycle SET active_generation = 0 WHERE id = 1");
      return { ok: true, released: generation };
    });
  }

  // One transaction. A new operation dispatches exactly once: the insert and the dispatch grant are
  // the same commit, and any replay of the same operation_id or action identity is tracked or refused.
  registerOperation({ epoch, generation, operation } = {}) {
    const op = operationOf(operation);
    if (!posInt(epoch) || !posInt(generation) || !op) return refuse("invalid_operation");
    return this.ctx.storage.transactionSync(() => {
      const denied = this.#authorize();
      if (denied) return denied;
      const s = this.#row();
      if (epoch !== s.epoch) return refuse("stale_epoch", { current_epoch: s.epoch });
      const row = this.ctx.storage.sql.exec("SELECT * FROM operations WHERE operation_id = ?", op.operation_id).toArray()[0];
      if (row) {
        if (row.epoch !== epoch) return refuse("historical_epoch");
        if (row.generation !== generation) return refuse("operation_generation_mismatch");
        if (row.scope !== s.scope) return refuse("scope_mismatch");
        if (!sameIdentity(row, op)) return refuse("identity_conflict");
        return tracked(row);
      }
      if (s.stopped) return refuse("stopped");
      if (s.active_generation !== generation) {
        return refuse("stale_generation", { generation: s.active_generation || null });
      }
      // An unresolved marker can hold publication for its execution even before STOP is installed.
      if (op.action === "publish" && this.ctx.storage.sql.exec(
        "SELECT 1 FROM operations WHERE epoch = ? AND execution_id = ? AND action != 'publish' AND state != 'settled' LIMIT 1",
        epoch, op.execution_id).toArray().length) {
        return refuse("unresolved_markers");
      }
      const sameAction = this.ctx.storage.sql.exec(
        "SELECT 1 AS hit FROM operations WHERE epoch = ? AND generation = ? AND action = ? AND execution_id = ? AND object_key = ?",
        epoch, generation, op.action, op.execution_id, op.key).toArray()[0];
      if (sameAction) return refuse("duplicate_action");
      const total = this.ctx.storage.sql.exec("SELECT count(*) AS n FROM operations").one().n;
      if (total >= MAX_RETAINED_OPERATIONS) return refuse("retention_limit", { retained: total });
      this.ctx.storage.sql.exec(
        `INSERT INTO operations (operation_id, seq, scope, epoch, generation, action, execution_id, object_key,
           record_sha256, bytes, state) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending')`,
        op.operation_id, total + 1, s.scope, epoch, generation, op.action, op.execution_id, op.key,
        op.record_sha256, op.bytes);
      return { ok: true, disposition: "dispatch", state: "pending" };
    });
  }

  // Settles only on the verifier's result. The verifier gets a frozen copy of the identity key; the
  // commit recomputes the identity from persisted rows and compares keys before it writes anything.
  async settleOperation({ epoch, generation, operation, evidence } = {}) {
    const op = operationOf(operation);
    if (!posInt(epoch) || !posInt(generation) || !op) return refuse("invalid_settlement");
    const marker = op.action !== "publish";
    if (marker ? evidence !== undefined : !plain(evidence) || bytesOf(evidence) > MAX_EVIDENCE_BYTES) {
      return refuse("invalid_settlement");
    }
    const start = this.ctx.storage.transactionSync(() => {
      const denied = this.#authorize();
      if (denied) return { refusal: denied };
      const checked = this.#checked(epoch, generation, op);
      if (checked.refusal) return checked;
      return { row: checked.row, key: JSON.stringify(operationIdentity(checked.scope, checked.row)) };
    });
    if (start.refusal) return start.refusal;
    if (start.row.state === "settled") return tracked(start.row);
    if (marker) return this.#settleMarker(epoch, generation, op, start);
    const verifier = this.constructor.verifier;
    if (!verifier) return refuse("settlement_unverified", { state: start.row.state });

    let observed;
    try {
      observed = await verifier.settle(frozenCopy(start.key), evidence);
    } catch {
      return refuse("evidence_unverified");
    }
    return this.ctx.storage.transactionSync(() => {
      const denied = this.#authorize();
      if (denied) return denied;
      const now = this.#checked(epoch, generation, op);
      if (now.refusal) return now.refusal;
      if (JSON.stringify(operationIdentity(now.scope, now.row)) !== start.key) return refuse("identity_changed");
      if (now.row.state === "settled") return tracked(now.row);
      if (observed?.outcome === "settled" && plain(observed.result) && bytesOf(observed.result) <= MAX_RESULT_BYTES) {
        this.ctx.storage.sql.exec(
          "UPDATE operations SET state = 'settled', reason = NULL, result = ? WHERE operation_id = ?",
          JSON.stringify(observed.result), op.operation_id);
        return { ok: true, disposition: "settled", state: "settled", result: observed.result };
      }
      if (observed?.outcome === "ambiguous" || observed?.outcome === "absent") {
        this.ctx.storage.sql.exec(
          "UPDATE operations SET state = 'blocked', reason = ? WHERE operation_id = ?", observed.outcome, op.operation_id);
        return { ok: true, disposition: "not_settled", state: "blocked", reason: observed.outcome };
      }
      return refuse("evidence_unverified");
    });
  }

  async #settleMarker(epoch, generation, op, start) {
    const storage = this.constructor.markerStorage;
    if (!storage) return refuse("settlement_unverified", { state: start.row.state });
    const attempt = Symbol();
    const execution = op.execution_id;
    this.#markerAttempts.set(execution, attempt);
    try {
      let result;
      try {
        result = await observeMarker(storage(this.env), frozenCopy(start.key));
      } catch {
        result = null;
      }
      return this.ctx.storage.transactionSync(() => {
        const denied = this.#authorize();
        if (denied) return denied;
        const now = this.#checked(epoch, generation, op);
        if (now.refusal) return now.refusal;
        if (JSON.stringify(operationIdentity(now.scope, now.row)) !== start.key) return refuse("identity_changed");
        if (now.row.state === "settled") return tracked(now.row);
        if (this.#markerAttempts.get(execution) !== attempt) return refuse("superseded_attempt");
        if (!result) return refuse("evidence_unverified");
        this.ctx.storage.sql.exec(
          "UPDATE operations SET state = 'settled', reason = NULL, result = ? WHERE operation_id = ?",
          JSON.stringify(result), op.operation_id);
        return { ok: true, disposition: "settled", state: "settled", result };
      });
    } finally {
      if (this.#markerAttempts.get(execution) === attempt) this.#markerAttempts.delete(execution);
    }
  }

  // Resume ordering rule. Admission: each resume that passes the pre-checks is assigned the next
  // object-lifetime attempt sequence in the same transaction, and the observed fence/drain facts are
  // cleared, so no attempt inherits an earlier observation. Commit: a verifier result applies only if
  // its attempt is still the newest admitted, and the persisted STOP, epoch and scope are unchanged.
  // An older attempt that finishes late is refused with superseded_attempt and writes nothing, whether
  // the newer attempt succeeded, reported partial, errored or is still pending. Only a newer admitted
  // attempt can change the outcome.
  async resume({ epoch, stop_request_id: stopRequestId, evidence } = {}) {
    if (!posInt(epoch) || !digest(stopRequestId) || !plain(evidence) || bytesOf(evidence) > MAX_EVIDENCE_BYTES) {
      return refuse("invalid_resume");
    }
    const start = this.ctx.storage.transactionSync(() => {
      const denied = this.#authorize();
      if (denied) return { refusal: denied };
      const checked = this.#resumable(epoch, stopRequestId);
      if (checked.refusal) return checked;
      const s = checked.state;
      if (!this.constructor.verifier) return { refusal: refuse("resume_closed") };
      const attemptSeq = s.attempt_seq + 1;
      this.ctx.storage.sql.exec("UPDATE lifecycle SET attempt_seq = ?, fenced = 0, drained = 0 WHERE id = 1", attemptSeq);
      const identity = { scope: s.scope, epoch, stop_request_id: stopRequestId, stop_seq: s.stop_seq, attempt_seq: attemptSeq };
      return { key: JSON.stringify(identity), attemptSeq };
    });
    if (start.refusal) return start.refusal;

    let observed;
    try {
      observed = await this.constructor.verifier.resume(frozenCopy(start.key), evidence);
    } catch {
      return refuse("evidence_unverified");
    }
    if (typeof observed?.publicationFenced !== "boolean" || typeof observed?.providerDrained !== "boolean") {
      return refuse("evidence_unverified");
    }
    return this.ctx.storage.transactionSync(() => {
      const denied = this.#authorize();
      if (denied) return denied;
      const late = this.#resumable(epoch, stopRequestId);
      if (late.refusal) return late.refusal;
      const s = late.state;
      if (s.attempt_seq !== start.attemptSeq) {
        return refuse("superseded_attempt", { attempt_seq: s.attempt_seq });
      }
      if (JSON.stringify(resumeIdentity(s)) !== start.key) return refuse("identity_changed");
      if (!observed.publicationFenced || !observed.providerDrained) {
        this.ctx.storage.sql.exec("UPDATE lifecycle SET fenced = ?, drained = ? WHERE id = 1",
          observed.publicationFenced ? 1 : 0, observed.providerDrained ? 1 : 0);
        return refuse("resume_not_verified", { publication_fenced: observed.publicationFenced,
          provider_drained: observed.providerDrained });
      }
      this.ctx.storage.sql.exec(
        "UPDATE lifecycle SET stopped = 0, stop_request_id = NULL, fenced = 0, drained = 0, epoch = ? WHERE id = 1",
        epoch + 1);
      return { ok: true, resumed: true, epoch: epoch + 1 };
    });
  }
}
