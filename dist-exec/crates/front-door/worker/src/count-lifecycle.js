import { DurableObject } from "cloudflare:workers";

// Unregistered COUNT lifecycle authority: one Durable Object per deployment-pinned physical scope.
// Nothing imports this module and no wrangler config binds it. It makes no provider, R2 or network
// call. The canonical R2 execution record stays the publication source of truth; this object only
// records intents and their settlement. Each call runs in one synchronous SQLite transaction
// (ctx.storage.transactionSync), so calls are atomic with respect to each other.

const MAX_EVIDENCE_BYTES = 8 * 1024;
const MAX_RESULT_BYTES = 2 * 1024;
const MAX_INTENTS_PER_EPOCH = 16;
const MAX_RECORD_BYTES = 64 * 1024 * 1024;
const encoder = new TextEncoder();

const digest = (value) => typeof value === "string" && /^[0-9a-f]{64}$/.test(value);
const posInt = (value) => Number.isSafeInteger(value) && value > 0;
const plain = (value) => typeof value === "object" && value !== null && !Array.isArray(value);
const bytesOf = (value) => encoder.encode(JSON.stringify(value)).byteLength;
const refuse = (error, extra = {}) => ({ ok: false, error, ...extra });

// Typed intent: exactly these four fields. The canonical record is identified by digest and length.
function publicationIntent(value) {
  if (!plain(value) || Object.keys(value).sort().join(",") !== "bytes,execution_id,kind,record_sha256") {
    return null;
  }
  if (value.kind !== "publish_execution_record" || !digest(value.execution_id) ||
      !digest(value.record_sha256) || !Number.isSafeInteger(value.bytes) ||
      value.bytes <= 0 || value.bytes > MAX_RECORD_BYTES) {
    return null;
  }
  return { kind: value.kind, execution_id: value.execution_id,
    record_sha256: value.record_sha256, bytes: value.bytes };
}

function tracked(row) {
  return { ok: true, disposition: "tracked", state: row.state, reason: row.reason ?? null,
    result: row.result ? JSON.parse(row.result) : null };
}

export class CountLifecycle extends DurableObject {
  // Evidence-verification seam. Production has no verifier, so settlement and resume stay closed.
  // A verifier is { settle(intent, evidence), resume(evidence) } and must do its own trusted
  // verification: a caller-supplied boolean or absence observation is never evidence.
  static verifier = null;

  constructor(ctx, env) {
    super(ctx, env);
    ctx.blockConcurrencyWhile(async () => {
      ctx.storage.sql.exec(`CREATE TABLE IF NOT EXISTS lifecycle (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        epoch INTEGER NOT NULL CHECK (epoch > 0),
        stopped INTEGER NOT NULL CHECK (stopped IN (0, 1)),
        stop_epoch INTEGER NOT NULL,
        fenced INTEGER NOT NULL CHECK (fenced IN (0, 1)),
        drained INTEGER NOT NULL CHECK (drained IN (0, 1)),
        generation_seq INTEGER NOT NULL,
        active_generation INTEGER NOT NULL
      )`);
      ctx.storage.sql.exec(`CREATE TABLE IF NOT EXISTS intents (
        execution_id TEXT PRIMARY KEY CHECK (length(execution_id) = 64),
        epoch INTEGER NOT NULL,
        generation INTEGER NOT NULL,
        kind TEXT NOT NULL,
        record_sha256 TEXT NOT NULL CHECK (length(record_sha256) = 64),
        bytes INTEGER NOT NULL,
        state TEXT NOT NULL CHECK (state IN ('pending', 'blocked', 'settled')),
        reason TEXT,
        result TEXT
      )`);
      ctx.storage.sql.exec("INSERT OR IGNORE INTO lifecycle VALUES (1, 1, 0, 0, 0, 0, 0, 0)");
    });
  }

  // Scope is the deployment pin, never caller input: the object's own name must equal it.
  // An unnamed object (ctx.id.name undefined) or a missing pin keeps allocation closed.
  #trustedScope() {
    const pinned = this.env.COUNT_LIFECYCLE_SCOPE;
    return typeof pinned === "string" && pinned.length > 0 && pinned.length <= 1024 &&
      /^[\x21-\x7e]+$/.test(pinned) && this.ctx.id.name === pinned;
  }

  #row() {
    return this.ctx.storage.sql.exec("SELECT * FROM lifecycle WHERE id = 1").one();
  }

  #unresolved(epoch) {
    return this.ctx.storage.sql.exec(
      "SELECT count(*) AS n FROM intents WHERE epoch = ? AND state != 'settled'", epoch).one().n;
  }

  #read(epoch, executionId) {
    const s = this.#row();
    if (epoch !== s.epoch) return { refusal: refuse("stale_epoch", { current_epoch: s.epoch }) };
    const row = this.ctx.storage.sql.exec(
      "SELECT * FROM intents WHERE execution_id = ?", executionId).toArray()[0];
    return row ? { row } : { refusal: refuse("unknown_intent") };
  }

  #resumable(epoch) {
    const s = this.#row();
    if (epoch !== s.epoch) return refuse("stale_epoch", { current_epoch: s.epoch });
    if (!s.stopped) return refuse("not_stopped");
    if (s.active_generation) return refuse("generation_active", { generation: s.active_generation });
    const unresolved = this.#unresolved(epoch);
    return unresolved ? refuse("unresolved_intents", { unresolved }) : null;
  }

  // Reports the three facts separately: STOP installed, publication fenced, provider drained.
  status() {
    const s = this.#row();
    const intents = { pending: 0, blocked: 0, settled: 0 };
    for (const r of this.ctx.storage.sql.exec(
      "SELECT state, count(*) AS n FROM intents WHERE epoch = ? GROUP BY state", s.epoch).toArray()) {
      intents[r.state] = r.n;
    }
    return {
      ok: true,
      epoch: s.epoch,
      trusted_scope: this.#trustedScope(),
      stop: { installed: s.stopped === 1, epoch: s.stopped ? s.stop_epoch : null },
      publication: { fenced: s.fenced === 1 },
      provider: { drained: s.drained === 1 },
      generation: { active: s.active_generation || null },
      intents,
      resume_verifier: this.constructor.verifier !== null,
    };
  }

  // Idempotent per epoch. Lower epochs are stale; higher epochs do not exist yet.
  installStop({ epoch } = {}) {
    if (!posInt(epoch)) return refuse("invalid_epoch");
    return this.ctx.storage.transactionSync(() => {
      const s = this.#row();
      if (epoch !== s.epoch) return refuse(epoch < s.epoch ? "stale_epoch" : "future_epoch", { current_epoch: s.epoch });
      if (s.stopped) return { ok: true, stop_epoch: s.stop_epoch, replayed: true };
      this.ctx.storage.sql.exec(
        "UPDATE lifecycle SET stopped = 1, stop_epoch = ?, fenced = 0, drained = 0 WHERE id = 1", epoch);
      return { ok: true, stop_epoch: epoch, replayed: false };
    });
  }

  acquireGeneration({ epoch } = {}) {
    if (!posInt(epoch)) return refuse("invalid_epoch");
    if (!this.#trustedScope()) return refuse("allocation_closed");
    return this.ctx.storage.transactionSync(() => {
      const s = this.#row();
      if (epoch !== s.epoch) return refuse("stale_epoch", { current_epoch: s.epoch });
      if (s.stopped) return refuse("stopped");
      if (s.active_generation) return refuse("generation_active", { generation: s.active_generation });
      const unresolved = this.#unresolved(epoch);
      if (unresolved) return refuse("unresolved_intents", { unresolved });
      const generation = s.generation_seq + 1;
      this.ctx.storage.sql.exec(
        "UPDATE lifecycle SET generation_seq = ?, active_generation = ? WHERE id = 1", generation, generation);
      return { ok: true, epoch, generation };
    });
  }

  releaseGeneration({ epoch, generation } = {}) {
    if (!posInt(epoch) || !posInt(generation)) return refuse("invalid_request");
    return this.ctx.storage.transactionSync(() => {
      const s = this.#row();
      if (epoch !== s.epoch) return refuse("stale_epoch", { current_epoch: s.epoch });
      if (s.active_generation !== generation) {
        return refuse("stale_generation", { generation: s.active_generation || null });
      }
      const unresolved = this.#unresolved(epoch);
      if (unresolved) return refuse("unresolved_intents", { unresolved });
      this.ctx.storage.sql.exec("UPDATE lifecycle SET active_generation = 0 WHERE id = 1");
      return { ok: true, released: generation };
    });
  }

  // One transaction: STOP and registration are ordered by the object, so a registration either
  // lands before a STOP (pending, can still settle) or is refused by it. Replays of an identity
  // return the tracked state and never grant a second dispatch.
  registerIntent({ epoch, generation, intent } = {}) {
    const value = publicationIntent(intent);
    if (!posInt(epoch) || !posInt(generation) || !value) return refuse("invalid_intent");
    if (!this.#trustedScope()) return refuse("allocation_closed");
    return this.ctx.storage.transactionSync(() => {
      const s = this.#row();
      if (epoch !== s.epoch) return refuse("stale_epoch", { current_epoch: s.epoch });
      const existing = this.ctx.storage.sql.exec(
        "SELECT * FROM intents WHERE execution_id = ?", value.execution_id).toArray()[0];
      if (existing) {
        if (existing.kind !== value.kind || existing.record_sha256 !== value.record_sha256 ||
            existing.bytes !== value.bytes) {
          return refuse("identity_conflict");
        }
        return tracked(existing);
      }
      if (s.stopped) return refuse("stopped");
      if (s.active_generation !== generation) {
        return refuse("stale_generation", { generation: s.active_generation || null });
      }
      const count = this.ctx.storage.sql.exec(
        "SELECT count(*) AS n FROM intents WHERE epoch = ?", epoch).one().n;
      if (count >= MAX_INTENTS_PER_EPOCH) return refuse("intent_limit");
      this.ctx.storage.sql.exec(
        "INSERT INTO intents (execution_id, epoch, generation, kind, record_sha256, bytes, state) VALUES (?, ?, ?, ?, ?, ?, 'pending')",
        value.execution_id, epoch, generation, value.kind, value.record_sha256, value.bytes);
      return { ok: true, disposition: "dispatch", state: "pending" };
    });
  }

  // Settles only on the verifier's result. Ambiguous or absent observations block the intent and do
  // not settle it. A prior intent may settle after STOP, since settlement grants no new dispatch.
  async settleIntent({ epoch, execution_id: executionId, evidence } = {}) {
    if (!posInt(epoch) || !digest(executionId) || !plain(evidence) ||
        bytesOf(evidence) > MAX_EVIDENCE_BYTES) {
      return refuse("invalid_settlement");
    }
    const first = this.#read(epoch, executionId);
    if (first.refusal) return first.refusal;
    if (first.row.state === "settled") return tracked(first.row);
    const verifier = this.constructor.verifier;
    if (!verifier) return refuse("settlement_unverified", { state: first.row.state });

    const row = first.row;
    let observed;
    try {
      observed = await verifier.settle({ kind: row.kind, execution_id: row.execution_id,
        record_sha256: row.record_sha256, bytes: row.bytes, epoch: row.epoch }, evidence);
    } catch {
      return refuse("evidence_unverified");
    }
    return this.ctx.storage.transactionSync(() => {
      // The verifier awaited, so re-read: the epoch may have moved or a settlement may have landed.
      const now = this.#read(epoch, executionId);
      if (now.refusal) return now.refusal;
      if (now.row.state === "settled") return tracked(now.row);
      if (observed?.outcome === "settled" && plain(observed.result) &&
          bytesOf(observed.result) <= MAX_RESULT_BYTES) {
        const result = JSON.stringify(observed.result);
        this.ctx.storage.sql.exec(
          "UPDATE intents SET state = 'settled', reason = NULL, result = ? WHERE execution_id = ?",
          result, executionId);
        return { ok: true, disposition: "settled", state: "settled", result: observed.result };
      }
      if (observed?.outcome === "ambiguous" || observed?.outcome === "absent") {
        this.ctx.storage.sql.exec(
          "UPDATE intents SET state = 'blocked', reason = ? WHERE execution_id = ?",
          observed.outcome, executionId);
        return { ok: true, disposition: "not_settled", state: "blocked", reason: observed.outcome };
      }
      return refuse("evidence_unverified");
    });
  }

  // Resume needs the current epoch, a STOP, no active generation and no unresolved intent, and
  // then both publication-fence and provider-drain facts from the verifier. Verified facts are
  // recorded even when the other one is missing; the epoch advances only when both hold.
  async resume({ epoch, evidence } = {}) {
    if (!posInt(epoch) || !plain(evidence) || bytesOf(evidence) > MAX_EVIDENCE_BYTES) {
      return refuse("invalid_resume");
    }
    if (!this.#trustedScope()) return refuse("allocation_closed");
    const early = this.#resumable(epoch);
    if (early) return early;
    const verifier = this.constructor.verifier;
    if (!verifier) return refuse("resume_closed");

    let observed;
    try {
      observed = await verifier.resume(evidence);
    } catch {
      return refuse("evidence_unverified");
    }
    if (typeof observed?.publicationFenced !== "boolean" || typeof observed?.providerDrained !== "boolean") {
      return refuse("evidence_unverified");
    }
    return this.ctx.storage.transactionSync(() => {
      const late = this.#resumable(epoch);
      if (late) return late;
      if (!observed.publicationFenced || !observed.providerDrained) {
        this.ctx.storage.sql.exec("UPDATE lifecycle SET fenced = ?, drained = ? WHERE id = 1",
          observed.publicationFenced ? 1 : 0, observed.providerDrained ? 1 : 0);
        return refuse("resume_not_verified", { publication_fenced: observed.publicationFenced,
          provider_drained: observed.providerDrained });
      }
      this.ctx.storage.sql.exec(
        "UPDATE lifecycle SET stopped = 0, stop_epoch = 0, fenced = 0, drained = 0, epoch = ? WHERE id = 1",
        epoch + 1);
      return { ok: true, resumed: true, epoch: epoch + 1 };
    });
  }
}
