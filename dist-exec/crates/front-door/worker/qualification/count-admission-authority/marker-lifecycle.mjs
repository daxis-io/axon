// Local receiver only. All owner/marker effects for this scope pass through one SQLite DO;
// the read-only Store validates the request and no other writer is bound to these two keys.
import { AdmissionLifecycle } from "./harness.mjs";
import { cleanProbe, executionClosed, executionEffect, executionJournal, probeJournal } from "./execution-probe.mjs";
import { authorizeLeaf, dispatchJournal, joinedEffect, leafPut, submit } from "./joined-dispatch.mjs";
import { admit, reservationKey, sha256Hex, verifier, WRITE_REFUSED } from "./gate.js";

import { authorizeNative, bytes, exchangeComplete, exchangeEnabled, exchangeGet, exchangeJournal,
  exchangePut, exactSnapshot, fields, initializeExchange, tableJournal, tableRead, exchangeReadJournal, stopKey, strongETag } from "./joined-exchange.mjs";

import { fenceJoinedStop, settlementEnabled } from "./joined-stop.mjs";
import { observeWriterExit, validWriter, validWriterExit, writerEnabled } from "./joined-writer.mjs";

// The registered key of the lifecycle's trusted STOP acknowledgement mint (src/count-lifecycle.js). RPC
// cannot address a symbol, so only this worker's settlement path can record the proof.
const mintStopAck = Symbol.for("axon.count-lifecycle.stop-ack-mint");
const stopAckWitness = Symbol.for("axon.count-lifecycle.stop-ack-witness");
const ROWS_IN_FENCED_JOURNAL = 20;
const encoder = new TextEncoder();
const hex = bytes => Array.from(bytes, b => b.toString(16).padStart(2, "0")).join("");
const unhex = value => Uint8Array.from(value.match(/../g), b => Number.parseInt(b, 16));
const unknown = { status: "unknown", attempted: true };
const rejected = reason => ({ status: "rejected", reason });
// Only the local observer fixture supplies this capability, over the same physical STOP writer.
export const lockReleaseControl = Symbol("lockReleaseControl");
const verifyResume = Symbol("verifyResume");
const validVersion = version => typeof version === "string" && version.length > 0;
export const releaseEnabled = env => writerEnabled(env) && env.COUNT_JOINED_STOP_RELEASE === "1";
export const fullSuccessorEnabled = env => releaseEnabled(env) && env.COUNT_RELEASE_FULL_SUCCESSOR === "1";

const epoch = 1;
const generation = 1;
const maxMarker = 4096;

// Digest of the fence evidence fenceJoinedStop verified: the recovered partial part and the terminal record.
const fenceEvidence = ({ part, terminal }) => sha256Hex(encoder.encode(JSON.stringify({
  part: { key: part.key, etag: part.etag, operation_id: part.operation_id },
  terminal: { key: terminal.key, etag: terminal.etag, operation_id: terminal.operation_id, body_hex: terminal.body_hex },
})));

export function markerScope(env) {
  const execution = env.COUNT_STORE_EXECUTION_ID;
  const owner = env.COUNT_MARKER_OWNER;
  const root = env.COUNT_MARKER_OUTPUT_ROOT;
  const prefix = env.COUNT_STORE_ROOT;
  const legacy = `_ops/running/${execution}`;
  const executionScope = `${env.COUNT_MARKER_CONTROL}|${root}|${execution}|${owner}`;
  // The fixture's successor has a distinct execution and owner within the original authority.
  const scope = fullSuccessorEnabled(env) ? env.COUNT_LIFECYCLE_SCOPE : executionScope;
  return { execution, owner, root, prefix, scope, legacy,
    marker: `${legacy}~${owner}`, slot: `_ops/owners/${execution}` };
}

async function bounded(bucket, key, maxBytes) {
  const object = await bucket.get(key);
  if (object === null) return null;
  if (object.size > maxBytes) throw new Error("oversized observation");
  return { bytes: new Uint8Array(await object.arrayBuffer()), etag: object.etag, version: object.version,
    operation: object.customMetadata?.operation };
}

export class MarkerAdmissionLifecycle extends AdmissionLifecycle {
  static markerStorage = env => env.markerReader();
  #settlingStop = false;
  #journalContext;
  #successorLane;
  get ctx() { return this.#journalContext; }
  static verifier = {
    ...verifier,
    resume: (identity, evidence) => evidence[verifyResume]?.(identity) ?? verifier.resume(identity, evidence),
  };

  constructor(ctx, env, laneContext) {
    // Workerd requires the real DO context. Only the execution journal uses the scoped SQL view.
    super(ctx, { ...env, markerReader: () => this.#markerReader() }, Boolean(laneContext));
    this.#journalContext = laneContext ?? ctx;
    this.#successorLane = Boolean(laneContext);
    ctx = this.#journalContext;
    ctx.blockConcurrencyWhile(async () => {
      ctx.storage.sql.exec(`CREATE TABLE IF NOT EXISTS marker_effects (
        seq INTEGER PRIMARY KEY, op TEXT NOT NULL, key TEXT NOT NULL,
        body_hex TEXT, condition TEXT, operation_id TEXT,
        state TEXT NOT NULL, etag TEXT, observed_hex TEXT
      )`);
      const sql = ctx.storage.sql;
      ctx.storage.transactionSync(() => {
        sql.exec(`CREATE TABLE IF NOT EXISTS capture_grant (
          id INTEGER PRIMARY KEY CHECK (id = 1), identity TEXT NOT NULL, nonce TEXT NOT NULL,
          state TEXT NOT NULL CHECK (state IN ('pending', 'closed', 'refused')),
          probe INTEGER NOT NULL DEFAULT 0 CHECK (probe IN (0, 1))
        )`);
        if (sql.exec("PRAGMA table_info(capture_grant)").toArray().some(column => column.name === "probe")) return;
        sql.exec("ALTER TABLE capture_grant ADD COLUMN probe INTEGER NOT NULL DEFAULT 0 CHECK (probe IN (0, 1))");
        // The early probe schema did not record the mode, even before its first effect.
        if (sql.exec("PRAGMA table_info(execution_effects)").toArray().length) {
          sql.exec("UPDATE capture_grant SET probe = 1");
        }
      });
      ctx.storage.sql.exec(`CREATE TABLE IF NOT EXISTS joined_dispatch (
        id INTEGER PRIMARY KEY CHECK (id = 1), task_sha256 TEXT, allocation TEXT, attempt_operation TEXT,
        refused_key TEXT, refused_bytes INTEGER, refused_sha256 TEXT
      )`);
      if (exchangeEnabled(env)) initializeExchange(sql);
      if (writerEnabled(env)) {
        sql.exec(`CREATE TABLE IF NOT EXISTS joined_writer (
          id INTEGER PRIMARY KEY CHECK (id = 1), writer TEXT NOT NULL, reservation TEXT NOT NULL,
          terminal_task TEXT, terminal_sha256 TEXT, proof TEXT
        )`);
      }
      if (settlementEnabled(env)) {
        sql.exec("CREATE TABLE IF NOT EXISTS joined_native_drain (task TEXT PRIMARY KEY)");
      }
      if (releaseEnabled(env) && !this.#successorLane) {
        sql.exec(`CREATE TABLE IF NOT EXISTS joined_stop_release (
          epoch INTEGER PRIMARY KEY, identity TEXT NOT NULL, delete_acked INTEGER NOT NULL DEFAULT 0,
          slot_attempted INTEGER NOT NULL DEFAULT 0, slot_etag TEXT, slot_version TEXT, receipt TEXT
        )`);
        if (!sql.exec("PRAGMA table_info(joined_stop_release)").toArray().some(column => column.name === "slot_version")) {
          sql.exec("ALTER TABLE joined_stop_release ADD COLUMN slot_version TEXT");
        }
        sql.exec(`CREATE TABLE IF NOT EXISTS joined_successor (
          epoch INTEGER PRIMARY KEY, writer TEXT NOT NULL, reservation TEXT NOT NULL UNIQUE
        )`);
      }
      if (releaseEnabled(env)) {
        sql.exec(`CREATE TABLE IF NOT EXISTS marker_write_versions (
          seq INTEGER PRIMARY KEY, version TEXT NOT NULL
        )`);
      }
      if (env.COUNT_EXECUTION_PROBE !== "1") return;
      ctx.storage.sql.exec(`CREATE TABLE IF NOT EXISTS execution_probe (
        id INTEGER PRIMARY KEY CHECK (id = 1), refusals INTEGER NOT NULL DEFAULT 0,
        leaf INTEGER NOT NULL DEFAULT 0, native INTEGER NOT NULL DEFAULT 0,
        output INTEGER NOT NULL DEFAULT 0, proven INTEGER NOT NULL DEFAULT 0
      )`);
      ctx.storage.sql.exec("INSERT OR IGNORE INTO execution_probe (id) VALUES (1)");
      ctx.storage.sql.exec(`CREATE TABLE IF NOT EXISTS execution_effects (
        seq INTEGER PRIMARY KEY, identity TEXT NOT NULL, key TEXT NOT NULL, op TEXT NOT NULL,
        condition TEXT NOT NULL, operation_id TEXT NOT NULL, body_hex TEXT NOT NULL,
        state TEXT NOT NULL, etag TEXT, bucket_attempted INTEGER NOT NULL DEFAULT 0
      )`);
    });
  }

  markerJournal() {
    const sql = this.ctx.storage.sql;
    return {
      effects: sql.exec("SELECT * FROM marker_effects ORDER BY seq").toArray(),
      operations: sql.exec("SELECT * FROM operations WHERE action != 'publish' AND epoch = ? ORDER BY seq",
        this.#successorLane ? 2 : 1).toArray(),
      ...(this.env.COUNT_CAPTURE_IDENTITY && { capture: this.#capture() ?? null }),
      ...(this.env.COUNT_EXECUTION_PROBE === "1" && {
        execution: executionJournal(sql),
        probe: probeJournal(sql),
      }),
      ...(this.env.COUNT_JOINED_DISPATCH === "1" && { dispatch: dispatchJournal(sql) }),
      ...(exchangeEnabled(this.env) && { exchange: exchangeJournal(sql), tableReads: tableJournal(sql), exchangeReads: exchangeReadJournal(sql) }),
      collisions: sql.exec("SELECT * FROM collisions ORDER BY operation_id").toArray(),
    };
  }

  #step(seq) {
    return this.ctx.storage.sql.exec("SELECT * FROM marker_effects WHERE seq = ?", seq).toArray()[0];
  }

  #capture() {
    return this.ctx.storage.sql.exec("SELECT identity, state, probe FROM capture_grant WHERE id = 1").toArray()[0];
  }

  // This profile owns only admission, markers and a local read-only capture. The reservation
  // is the only publish operation it can register, including after a STOP or restart.
  registerOperation(args) {
    if (this.env.COUNT_CAPTURE_IDENTITY || this.#capture()) {
      const op = args?.operation;
      const reservation = this.env.COUNT_STORE_ROOT + reservationKey(this.env);
      if (op?.action === "publish" && op.key !== reservation) return { ok: false, error: "capture_only" };
    }
    if (writerEnabled(this.env) && args?.operation?.action === "publish") {
      return { ok: false, error: "writer_required" };
    }
    return super.registerOperation(args);
  }

  #writer() {
    return this.#successorLane ? this.#successor() :
      this.ctx.storage.sql.exec("SELECT * FROM joined_writer WHERE id = 1").toArray()[0];
  }

  // Called only over the receiver's lifecycle binding after the host Service authenticated the spawn.
  registerWriterReservation(args, writer) {
    const env = this.env;
    const op = args?.operation;
    if (releaseEnabled(env) && args?.epoch === 2 && args.generation === 2) {
      return this.#registerSuccessor(args, writer);
    }
    if (!writerEnabled(env) || !validWriter(writer) || op?.action !== "publish" ||
        op.key !== env.COUNT_STORE_ROOT + reservationKey(env) ||
        op.record_sha256 !== JSON.parse(env.COUNT_CAPTURE_IDENTITY).receipt_sha256) {
      return { ok: false, error: "writer_reservation" };
    }
    const sql = this.ctx.storage.sql;
    const identity = JSON.stringify(writer);
    return this.ctx.storage.transactionSync(() => {
      const prior = this.#writer();
      if (prior && (prior.writer !== identity || prior.reservation !== op.operation_id)) {
        return { ok: false, error: "writer_conflict" };
      }
      const result = super.registerOperation(args);
      if (result.disposition === "dispatch") {
        sql.exec("INSERT INTO joined_writer (id, writer, reservation) VALUES (1, ?, ?)", identity, op.operation_id);
      }
      return result;
    });
  }

  async admitSuccessor({ key, body } = {}, writer) {
    const env = this.env;
    const refused = reason => ({ status: "refused", stage: "authority", reason, writes: 0, dispatches: 0 });
    if (!releaseEnabled(env) || !this.#successorReady(writer)) return refused("successor_identity");
    const unlock = this[lockReleaseControl]?.();
    if (!unlock) return refused("release_control_unavailable");
    try {
      if (await env.CONTROL.head(env.COUNT_STORE_ROOT + stopKey) !== null) return refused("stopped");
      const counts = { puts: 0, deletes: 0 };
      let dispatches = 0;
      const result = await admit({ ...env, COUNT_STORE_EXECUTION_ID: env.COUNT_RELEASE_SUCCESSOR.execution,
        COUNT_LIFECYCLE: { getByName: () => this } }, counts, {
        key, body, epoch: 2, generation: 2, writer, beforePut: () => { dispatches++; },
      });
      return { ...result, dispatches };
    } finally {
      unlock();
    }
  }

  #successor() {
    return this.ctx.storage.sql.exec("SELECT * FROM joined_successor WHERE epoch = 2").toArray()[0];
  }

  #successorReady(writer) {
    const state = this.status();
    const predecessor = this.#writer();
    const pin = this.env.COUNT_RELEASE_SUCCESSOR;
    if (!state.scope_bound || state.stop.installed || state.epoch !== 2 || state.generation.active !== 2 ||
        !this.#committedRelease() || !predecessor || !validWriter(writer) ||
        writer.profile_sha256 !== pin?.profile_sha256) return false;
    const previous = JSON.parse(predecessor.writer);
    return ["boot_id", "launch_id", "writer_id"].every(key => writer[key] !== previous[key]);
  }

  #registerSuccessor(args, writer) {
    const op = args.operation;
    const env = this.env;
    const pin = env.COUNT_RELEASE_SUCCESSOR;
    const execution = pin?.execution;
    if (!execution || execution === env.COUNT_STORE_EXECUTION_ID || !this.#successorReady(writer) ||
        op?.action !== "publish" || op.record_sha256 !== pin.receipt_sha256 ||
        op.key !== env.COUNT_STORE_ROOT + reservationKey({ ...env, COUNT_STORE_EXECUTION_ID: execution })) {
      return { ok: false, error: "successor_identity" };
    }
    return this.ctx.storage.transactionSync(() => {
      const prior = this.#successor();
      const identity = JSON.stringify(writer);
      if (prior && (prior.writer !== identity || prior.reservation !== op.operation_id)) {
        return { ok: false, error: "writer_conflict" };
      }
      const result = super.registerOperation(args);
      if (result.disposition === "dispatch") {
        this.ctx.storage.sql.exec("INSERT INTO joined_successor VALUES (2, ?, ?)", identity, op.operation_id);
      }
      return result;
    });
  }

  durableWriterReservation(operation) {
    if (!writerEnabled(this.env)) return null;
    const successor = releaseEnabled(this.env) ? this.#successor() : null;
    if (successor?.reservation === operation.operation_id) {
      const writer = JSON.parse(successor.writer);
      return this.#successorReady(writer) ? { ...this.durableIdentity(operation), writer } : null;
    }
    const row = this.#writer();
    return row?.reservation === operation.operation_id
      ? { ...this.durableIdentity(operation), writer: JSON.parse(row.writer) }
      : null;
  }

  #writerEvidence(exit, stopAck) {
    const row = this.#writer();
    const grant = this.#capture();
    const native = this.#exchange();
    if (!row || !grant || !native?.native_grant || !native.native_task ||
        row.terminal_task !== native.native_task || !/^[0-9a-f]{64}$/.test(row.terminal_sha256 ?? "")) return null;
    const writer = JSON.parse(row.writer);
    const capture = JSON.parse(grant.identity);
    if (!validWriter(writer) || !validWriterExit(exit, writer) || capture.writer_id !== writer.writer_id ||
        capture.reservation !== row.reservation || capture.scope !== stopAck.scope ||
        capture.generation !== stopAck.generation || capture.epoch !== stopAck.epoch ||
        native.native_task !== stopAck.task) return null;
    const reservation = this.durableIdentity({ operation_id: row.reservation });
    if (!reservation.ok || reservation.state !== "settled" || reservation.collision ||
        reservation.epoch !== capture.epoch || reservation.generation !== capture.generation ||
        reservation.record_sha256 !== capture.receipt_sha256) return null;
    return { writer, reservation, capture, native: { task: native.native_task, grant: native.native_grant,
      terminal_sha256: row.terminal_sha256 }, exit, stopAck };
  }

  async verifiedJoinedStopAck() {
    const observed = this.stopAck();
    if (!observed.trusted) return observed;
    const rows = executionJournal(this.ctx.storage.sql);
    const { ack } = observed;
    const { stop, generation: active } = this.status();
    const exact = ack.epoch === stop.epoch && ack.stop_seq === stop.seq &&
      ack.stop_request_id === stop.request_id && ack.generation === active.active && rows.every(row => row.state === "settled") &&
      ack.fence === await fenceEvidence({ part: rows[15], terminal: rows.at(-1) }) &&
      JSON.stringify(executionJournal(this.ctx.storage.sql)) === JSON.stringify(rows) &&
      JSON.stringify(this.stopAck()) === JSON.stringify(observed);
    return exact ? observed : { ok: true, trusted: false };
  }

  async joinedWriterProof() {
    if (!releaseEnabled(this.env)) return this.#joinedWriterProof();
    const verified = await this.verifiedJoinedStopAck();
    const joined = this.#joinedWriterProof();
    return verified.trusted && JSON.stringify(verified.ack) === JSON.stringify(joined.proof?.stopAck)
      ? joined : { ok: true, trusted: false };
  }

  #joinedWriterProof() {
    const untrusted = { ok: true, trusted: false };
    if (!writerEnabled(this.env)) return untrusted;
    const stored = this.#writer()?.proof;
    const stop = this.stopAck();
    if (!stored || !stop.trusted || this.#capture()?.state !== "closed" || !this.#localWorkSettled()) return untrusted;
    const proof = JSON.parse(stored);
    const current = this.#writerEvidence(proof.exit, stop.ack);
    return current && JSON.stringify(current) === stored ? { ok: true, trusted: true, proof } : untrusted;
  }

  async #heldMarker() {
    const { prefix, marker, slot, owner } = markerScope(this.env);
    const first = this.#step(1);
    const create = this.#step(2);
    if (first?.state !== "settled" || create?.state !== "settled") return false;
    const observed = await bounded(this.env.CONTROL, prefix + marker, maxMarker);
    const held = await bounded(this.env.CONTROL, prefix + slot, maxMarker);
    const versions = releaseEnabled(this.env) ? this.#markerVersions() : null;
    if (releaseEnabled(this.env) && (!versions || observed?.version !== versions.marker || held?.version !== versions.slot)) return false;
    return observed?.etag === create.etag && observed && hex(observed.bytes) === create.observed_hex &&
      held?.etag === first.etag && held && hex(held.bytes) === hex(encoder.encode(owner));
  }

  taskArrival(role) {
    if (this.env.COUNT_EXECUTION_PROBE !== "1") return;
    const sql = this.ctx.storage.sql;
    if (role === "leaf") sql.exec("UPDATE execution_probe SET leaf = leaf + 1 WHERE id = 1");
    if (role === "native") sql.exec("UPDATE execution_probe SET native = native + 1 WHERE id = 1");
  }

  async executionCall(nonce, wire) {
    const epoch = this.#successorLane ? 2 : 1;
    const generation = epoch;
    const env = this.env;
    const scope = markerScope(env);
    const sql = this.ctx.storage.sql;
    const grant = sql.exec("SELECT * FROM capture_grant WHERE id = 1").toArray()[0];
    if (env.COUNT_EXECUTION_PROBE !== "1" || this.ctx.id.name !== scope.scope ||
        scope.scope !== env.COUNT_LIFECYCLE_SCOPE || grant?.nonce !== nonce ||
        grant?.state !== "pending" || grant.probe !== 1 || !await this.#heldMarker()) return rejected("execution_grant");
    const bind = await env.STORE_COORDINATOR.binding();
    if (bind.status !== "bound" || bind.role !== "coordinator" ||
        bind.root !== scope.prefix || bind.execution_id !== scope.execution) return rejected("execution_store_scope");
    const allowed = () => {
      const state = this.status();
      return state.scope_bound && state.epoch === epoch && state.generation.active === generation &&
        !state.stop.installed && this.#capture()?.state === "pending";
    };
    const joined = env.COUNT_JOINED_DISPATCH === "1";
    if (joined !== Boolean(dispatchJournal(sql))) return rejected("execution_profile_changed");
    if (joined && Boolean(this.#exchange()) !== exchangeEnabled(env)) return rejected("execution_profile_changed");
    if (settlementEnabled(env) && this.status().stop.installed) return { status: "stopped" };
    if (joined) return joinedEffect(this.ctx, env, scope, grant, this.#dispatchGate(grant), wire);
    return executionEffect(this.ctx, env, scope, grant, allowed, wire);
  }

  #exchange() {
    const sql = this.ctx.storage.sql;
    return sql.exec("PRAGMA table_info(joined_exchange)").toArray().length ? exchangeJournal(sql) : null;
  }

  exchangeLane(writer, successor) {
    if (successor) {
      if (!releaseEnabled(this.env)) return rejected("release_disabled");
      if (this.status().stop.installed) return { status: "stopped" };
      const prior = this.#successor();
      const state = this.status();
      if (this.env.COUNT_FULL_SUCCESSOR && state.epoch === 2 &&
          prior?.writer === JSON.stringify(writer)) return { status: "used" };
      if (!this.#successorReady(writer)) return rejected("successor_identity");
      return { status: prior ? "used" : "ready" };
    }
    if (!exchangeEnabled(this.env) || this.ctx.id.name !== markerScope(this.env).scope) return rejected("exchange_scope");
    if (writerEnabled(this.env)) {
      const row = this.#writer();
      if (!validWriter(writer) || row && row.writer !== JSON.stringify(writer)) return rejected("writer_conflict");
      if (!row && this.status().stop.installed) return { status: "stopped" };
    }
    return { status: this.#capture() ? "used" : "ready" };
  }

  async joinedNative(op, payload, task) {
    const env = this.env;
    const scope = markerScope(env);
    const grant = this.ctx.storage.sql.exec("SELECT * FROM capture_grant WHERE id = 1").toArray()[0];
    if (!exchangeEnabled(env) || !this.#exchange() || !grant?.probe) return rejected("native_grant");
    const allowed = this.#dispatchGate(grant);
    if (op === "authorize") return authorizeNative(this.ctx, env, scope, grant, allowed, payload);
    if (typeof task !== "string" || !/^[0-9a-f]{64}$/.test(task) || this.#exchange().native_task !== task ||
        !fields(payload, "args,op")) return rejected("native_request");
    if (payload.op === "get") return exchangeGet(this.ctx, env, scope, grant, allowed, payload, "native");
    const { args } = payload;
    if (payload.op !== "create" || !fields(args, "body_hex,key") || typeof args.key !== "string" ||
        typeof args.body_hex !== "string" || args.body_hex.length > 8192 ||
        !/^(?:[0-9a-f]{2})+$/.test(args.body_hex)) return rejected("native_request");
    return exchangePut(this.ctx, env, scope, grant, allowed, "final", scope.prefix + args.key, bytes(args.body_hex), submit);
  }

  async recordNativeDrain(task, terminal) {
    const sql = this.ctx.storage.sql;
    if (!settlementEnabled(this.env) || this.#exchange()?.native_task !== task) return;
    this.ctx.storage.transactionSync(() => {
      if (writerEnabled(this.env)) {
        if (!/^[0-9a-f]{64}$/.test(terminal ?? "")) return;
        sql.exec("UPDATE joined_writer SET terminal_task = ?, terminal_sha256 = ? WHERE id = 1 AND terminal_task IS NULL",
          task, terminal);
      }
      sql.exec("INSERT OR IGNORE INTO joined_native_drain VALUES (?)", task);
    });
    await this.ctx.storage.sync();
  }

  async settleJoinedStop(args) {
    const env = this.env;
    if (!settlementEnabled(env) || !fields(args, "epoch,request_id") ||
        args.epoch !== epoch || !/^[0-9a-f]{64}$/.test(args.request_id ?? "")) return rejected("stop_identity");
    const scope = markerScope(env);
    const sql = this.ctx.storage.sql;
    const status = this.status();
    const stop = status.stop;
    const grant = sql.exec("SELECT * FROM capture_grant WHERE id = 1").toArray()[0];
    if (grant && Boolean(JSON.parse(grant.identity).writer_id) !== writerEnabled(env)) return rejected("writer_profile");
    let writerCurrent = () => true;
    const captureMatches = () => this.#capture()?.identity === grant?.identity &&
      (this.#capture()?.state === "pending" || this.#capture()?.state === "closed" && this.status().publication.fenced);
    const current = () => {
      const state = this.status();
      return this.ctx.id.name === scope.scope && state.scope_bound && state.generation.active === generation &&
        state.stop.installed && state.stop.epoch === epoch && state.stop.request_id === args.request_id &&
        state.stop.seq === stop.seq && grant?.probe === 1 && captureMatches() && writerCurrent();
    };
    if (!current()) return rejected("stop_identity_or_capture");
    if (this.#settlingStop) return rejected("settlement_in_progress");
    this.#settlingStop = true;
    try {
      // A stored proof is decided first. Its exact witness (owner, admitted task, durable journal) must still
      // match the live state, or the STOP is refused as drift before any other reason is reported. The
      // local-work checks below key on the admitted task, so they would otherwise mask a task drift as
      // local_work_unsettled. Only a STOP with no stored proof reaches the first-acknowledgement path.
      const stored = sql.exec(
        "SELECT identity, witness FROM stop_ack WHERE epoch = ? AND stop_request_id = ? AND stop_seq = ? AND generation = ?",
        epoch, args.request_id, stop.seq, generation).toArray()[0];
      if (stored) {
        if (releaseEnabled(env) && (!(await this.verifiedJoinedStopAck()).trusted || !current())) {
          return rejected("stop_ack_drift");
        }
        if (writerEnabled(env) && !this.#joinedWriterProof().trusted) return rejected("writer_proof_drift");
        return this.#replayStop(stored, scope, stop, args.request_id);
      }
      if (!this.#localWorkSettled()) return rejected("local_work_unsettled");
      const native = this.#exchange();
      let exit;
      if (writerEnabled(env)) {
        const row = this.#writer();
        if (!row || row.terminal_task !== native.native_task) return rejected("writer_terminal_unverified");
        exit = await observeWriterExit(env, JSON.parse(row.writer));
        if (!exit || !current()) return rejected("writer_exit_unverified");
        const identity = { scope: scope.scope, epoch, generation, task: native.native_task };
        const observed = this.#writerEvidence(exit, identity);
        if (!observed) return rejected("writer_evidence_unverified");
        const joined = JSON.stringify(observed);
        writerCurrent = () => JSON.stringify(this.#writerEvidence(exit, identity)) === joined;
      }
      const pin = JSON.parse(grant.identity);
      const configured = JSON.parse(env.COUNT_CAPTURE_IDENTITY);
      const binding = await env.STORE_COORDINATOR.binding();
      if (!configured || Object.keys(configured).some(key => pin[key] !== configured[key]) ||
          binding.status !== "bound" || binding.role !== "coordinator" ||
          binding.root !== scope.prefix || binding.execution_id !== scope.execution) return rejected("settlement_unverified");
      const reservation = sql.exec("SELECT * FROM operations WHERE operation_id = ? AND scope = ? AND epoch = ? AND generation = ? AND state = 'settled'",
        pin.reservation, scope.scope, epoch, generation).toArray()[0];
      if (!reservation || status.operations.pending || status.operations.blocked ||
          pin.scope !== scope.scope || pin.execution !== scope.execution || pin.owner !== scope.owner ||
          pin.epoch !== epoch || pin.generation !== generation || pin.slot_etag !== this.#step(1)?.etag ||
          pin.marker !== this.#step(2)?.operation_id || reservation.object_key !== scope.prefix + reservationKey(env)) {
        return rejected("settlement_unverified");
      }
      const observed = await bounded(env.CONTROL, reservation.object_key, maxMarker);
      if (!observed || observed.operation !== reservation.operation_id || observed.bytes.length !== reservation.bytes ||
          await sha256Hex(observed.bytes) !== reservation.record_sha256 ||
          observed.etag !== JSON.parse(reservation.result).etag) return rejected("settlement_unverified");
      const allowed = {
        current, fencing: true,
        check: async () => current() && await this.#heldMarker() &&
          await env.CONTROL.head(scope.prefix + stopKey) === null && current(),
      };
      const result = await fenceJoinedStop(this.ctx, env, scope, grant, stop, allowed);
      if (result.status !== "fenced") return result;
      // The witness is the exact journal fenceJoinedStop verified, captured before any await. The digest is
      // hashed across awaits, so the commit below recompares the live journal with this witness, not the hash.
      const witness = JSON.stringify(result.rows);
      const proof = { owner: scope.owner, scope: scope.scope, epoch, stop_request_id: args.request_id,
        stop_seq: stop.seq, generation, task: native.native_task, fence: await fenceEvidence(result), witness };
      if (!current()) return unknown;
      // One synchronous transaction: the capture closure, the fence and the proof commit together, or none does.
      try {
        this.ctx.storage.transactionSync(() => {
          if (!current() || this.#exchange()?.native_task !== proof.task) throw new Error("stop_ack_stale");
          if (JSON.stringify(executionJournal(sql)) !== witness) throw new Error("stop_ack_witness_drift");
          sql.exec("UPDATE capture_grant SET state = 'closed' WHERE id = 1");
          sql.exec("UPDATE lifecycle SET fenced = 1 WHERE id = 1");
          const recorded = this[mintStopAck](proof);
          if (!recorded.ok) throw new Error(recorded.error);
          if (writerEnabled(env)) {
            const joined = this.#writerEvidence(exit, this.stopAck().ack);
            if (!joined) throw new Error("writer_proof_unverified");
            sql.exec("UPDATE joined_writer SET proof = ? WHERE id = 1", JSON.stringify(joined));
          }
        });
      } catch {
        return unknown;
      }
      await this.ctx.storage.sync();
      return { status: "acknowledged", stop, scope: scope.scope, generation,
        local_drained: true, publication_fenced: true,
        recovered: { key: result.part.key, etag: result.part.etag, operation_id: result.part.operation_id },
        terminal: { key: result.terminal.key, etag: result.terminal.etag, operation_id: result.terminal.operation_id } };
    } finally {
      this.#settlingStop = false;
    }
  }

  #releaseRow() {
    return this.ctx.storage.sql.exec("SELECT * FROM joined_stop_release WHERE epoch = ?", epoch).toArray()[0];
  }

  #committedRelease(row = this.#releaseRow()) {
    if (!row?.receipt) return null;
    const receipt = JSON.parse(row.receipt);
    // A receipt from the ETag-only fixture cannot authorize resume after the profile upgrade.
    return validVersion(receipt.marker_version) && validVersion(receipt.held_slot_version) &&
      validVersion(receipt.released_slot_version) && receipt.released_slot_version === row.slot_version &&
      receipt.released_slot_etag === row.slot_etag ? receipt : null;
  }

  #markerVersions() {
    const rows = this.ctx.storage.sql.exec("SELECT version FROM marker_write_versions ORDER BY seq").toArray();
    return rows.length === 2 ? { slot: rows[0].version, marker: rows[1].version } : null;
  }

  #releaseEvidence(args) {
    const status = this.status();
    const joined = this.#joinedWriterProof();
    const scope = markerScope(this.env);
    const ack = joined.proof?.stopAck;
    const slot = this.#step(1);
    const marker = this.#step(2);
    const versions = this.#markerVersions();
    if (!versions || !status.scope_bound || this.ctx.id.name !== scope.scope || !status.stop.installed ||
        status.stop.epoch !== args.epoch || status.stop.seq !== args.stop_seq ||
        status.stop.request_id !== args.request_id || status.generation.active !== args.generation ||
        status.operations.pending || status.operations.blocked || !joined.trusted ||
        ack.epoch !== args.epoch || ack.generation !== args.generation || ack.stop_seq !== args.stop_seq ||
        ack.stop_request_id !== args.request_id || ack.scope !== scope.scope || ack.owner !== scope.owner ||
        slot?.state !== "settled" || slot.key !== scope.prefix + scope.slot || !strongETag.test(slot.etag) ||
        slot.body_hex !== hex(encoder.encode(scope.owner)) ||
        marker?.state !== "settled" || marker.key !== scope.prefix + scope.marker || !strongETag.test(marker.etag) ||
        !marker.observed_hex || marker.observed_hex !== marker.body_hex || this.#step(3) || this.#step(4)) return null;

    const { capture, reservation, native } = joined.proof;
    const pin = JSON.parse(this.env.COUNT_CAPTURE_IDENTITY);
    const rows = executionJournal(this.ctx.storage.sql);
    const terminal = rows.at(-1);
    const cancelled = JSON.parse(new TextDecoder().decode(unhex(terminal.body_hex))).state?.Cancelled;
    const markerOp = this.durableIdentity({ operation_id: marker.operation_id });
    if (Object.keys(pin).some(key => pin[key] !== capture[key]) ||
        capture.execution !== scope.execution || capture.owner !== scope.owner ||
        capture.marker !== marker.operation_id || capture.slot_etag !== slot.etag ||
        reservation.object_key !== scope.prefix + reservationKey(this.env) ||
        !markerOp.ok || markerOp.state !== "settled" || markerOp.action !== "marker_create" ||
        markerOp.epoch !== args.epoch || markerOp.generation !== args.generation ||
        markerOp.execution_id !== scope.execution || markerOp.object_key !== scope.root + scope.marker ||
        rows.some(row => row.state !== "settled" || row.bucket_attempted !== 1 || row.identity !== this.#capture().identity) ||
        native.grant !== rows[14].operation_id || native.task !== ack.task ||
        cancelled?.fenced !== true || cancelled.reason !== `local COUNT STOP ${args.request_id}`) return null;
    return { proof: joined.proof, rows, slot, marker, markerOp, versions };
  }

  // Local CONTROL has a single writer for these marker keys. R2 DELETE has no ETag precondition.
  // A DELETE with no durable acknowledgement therefore stays pending even if the key is absent.
  async releaseJoinedStop(args) {
    if (!releaseEnabled(this.env) || !fields(args, "epoch,generation,request_id,stop_seq") ||
        args.epoch !== epoch || args.generation !== generation ||
        !Number.isSafeInteger(args.stop_seq) || args.stop_seq < 1 ||
        !/^[0-9a-f]{64}$/.test(args.request_id ?? "")) return rejected("release_identity");
    const status = this.status();
    if (!status.scope_bound || !status.stop.installed || status.stop.epoch !== args.epoch ||
        status.stop.seq !== args.stop_seq || status.stop.request_id !== args.request_id) return rejected("release_stale");
    let tracked = this.#releaseRow();
    if (status.generation.active === null) {
      const receipt = this.#committedRelease(tracked);
      return receipt?.epoch === args.epoch && receipt.generation === args.generation &&
        receipt.stop_request_id === args.request_id && receipt.stop_seq === args.stop_seq
        ? { status: "released", receipt } : rejected("release_unverified");
    }
    const unlock = this[lockReleaseControl]?.();
    if (!unlock) return rejected("release_control_unavailable");
    try {
      const verified = await this.verifiedJoinedStopAck();
      if (!verified.trusted) return rejected("release_unverified");
      const evidence = this.#releaseEvidence(args);
      if (!evidence || JSON.stringify(verified.ack) !== JSON.stringify(evidence.proof.stopAck)) {
        return rejected("release_unverified");
      }
      const { proof, rows, marker, slot, markerOp, versions } = evidence;
      const scope = markerScope(this.env);
      const bucket = this.env.CONTROL;
      const storeStopped = async () => await bucket.head(scope.prefix + stopKey) !== null;
      if (await storeStopped()) return rejected("release_store_stop");
      const snapshot = JSON.stringify(evidence);
      const current = () => JSON.stringify(this.#releaseEvidence(args)) === snapshot;
      const id = await sha256Hex(encoder.encode(snapshot));
      const reservation = await bounded(bucket, proof.reservation.object_key, maxMarker);
      const result = this.ctx.storage.sql.exec("SELECT result FROM operations WHERE operation_id = ?",
        proof.reservation.operation_id).one().result;
      const exit = await observeWriterExit(this.env, proof.writer);
      if (JSON.stringify(exit) !== JSON.stringify(proof.exit) ||
          !reservation || reservation.operation !== proof.reservation.operation_id ||
          reservation.etag !== JSON.parse(result).etag || reservation.bytes.length !== proof.reservation.bytes ||
          await sha256Hex(reservation.bytes) !== proof.reservation.record_sha256 ||
          await sha256Hex(unhex(marker.observed_hex)) !== markerOp.record_sha256 ||
          !await exactSnapshot(this.env, scope, rows) || !current() ||
          tracked && tracked.identity !== id) return rejected("release_unverified");

      const sql = this.ctx.storage.sql;
      const markerNow = () => bounded(bucket, marker.key, maxMarker);
      const slotNow = () => bounded(bucket, slot.key, maxMarker);
      const held = object => object?.version === versions.slot && object.etag === slot.etag && hex(object.bytes) === slot.body_hex;
      const exactMarker = object => object?.version === versions.marker && object.etag === marker.etag &&
        hex(object.bytes) === marker.observed_hex;
      const released = encoder.encode(`released:${scope.owner}`);
      const exactSlot = object => object && strongETag.test(object.etag) &&
        object.operation === id && hex(object.bytes) === hex(released);
      if (!tracked) {
        if (!exactMarker(await markerNow()) || !current()) return rejected("release_marker_changed");
        if (!held(await slotNow()) || !current()) return rejected("release_slot_changed");
        sql.exec("INSERT INTO joined_stop_release (epoch, identity) VALUES (?, ?)", epoch, id);
        await this.ctx.storage.sync();
        if (await storeStopped() || !held(await slotNow()) || !exactMarker(await markerNow()) || !current()) {
          return rejected("release_marker_changed");
        }
        await bucket.delete(marker.key);
        if (await markerNow() || !current()) return unknown;
        sql.exec("UPDATE joined_stop_release SET delete_acked = 1 WHERE epoch = ? AND identity = ?", epoch, id);
        await this.ctx.storage.sync();
        tracked = this.#releaseRow();
      }
      if (!tracked.delete_acked) return rejected("release_delete_pending");
      if (await markerNow() || !current()) return rejected("release_marker_changed");
      let ackedETag = tracked.slot_etag;
      let ackedVersion = tracked.slot_version;
      if (!tracked.slot_attempted) {
        if (!held(await slotNow()) || !current()) return rejected("release_slot_changed");
        sql.exec("UPDATE joined_stop_release SET slot_attempted = 1 WHERE epoch = ? AND identity = ?", epoch, id);
        await this.ctx.storage.sync();
        if (await storeStopped() || await markerNow() || !held(await slotNow()) || !current()) {
          return rejected("release_slot_changed");
        }
        const landed = await bucket.put(slot.key, released, {
          onlyIf: { etagMatches: slot.etag }, customMetadata: { operation: id },
        });
        if (!strongETag.test(landed?.etag) || !validVersion(landed.version) || !current()) return unknown;
        ackedETag = landed.etag;
        ackedVersion = landed.version;
        sql.exec("UPDATE joined_stop_release SET slot_etag = ?, slot_version = ? WHERE epoch = ? AND identity = ?",
          ackedETag, ackedVersion, epoch, id);
        await this.ctx.storage.sync();
      }
      const observed = await slotNow();
      if (!exactSlot(observed) || ackedETag !== observed.etag || ackedVersion !== observed.version || await markerNow() ||
          !await exactSnapshot(this.env, scope, rows) || await storeStopped()) return rejected("release_cleanup_unverified");

      const receipt = { ...proof.stopAck, execution: scope.execution,
        reservation: proof.reservation.operation_id, writer_id: proof.writer.writer_id,
        terminal_sha256: proof.native.terminal_sha256, cleanup_id: id,
        marker_etag: marker.etag, marker_version: versions.marker, held_slot_etag: slot.etag,
        held_slot_version: versions.slot, released_slot_etag: observed.etag, released_slot_version: observed.version };
      const committed = this.ctx.storage.transactionSync(() => {
        const row = this.#releaseRow();
        if (!current() || row?.identity !== id || !row.delete_acked || row.slot_etag !== observed.etag ||
            row.slot_version !== observed.version || row.receipt) return false;
        sql.exec("UPDATE joined_stop_release SET receipt = ? WHERE epoch = ?", JSON.stringify(receipt), epoch);
        sql.exec("UPDATE lifecycle SET active_generation = 0 WHERE id = 1");
        return true;
      });
      if (!committed) return unknown;
      await this.ctx.storage.sync();
      return { status: "released", receipt };
    } finally {
      unlock();
    }
  }

  installStop(args) {
    const state = this.status();
    if (!releaseEnabled(this.env) || state.epoch !== 2 || state.stop.installed) return super.installStop(args);
    // A new logical STOP is ordered with the successor's guarded reservation too.
    const unlock = this[lockReleaseControl]?.();
    if (!unlock) return { ok: false, error: "release_control_unavailable" };
    try {
      return super.installStop(args);
    } finally {
      unlock();
    }
  }

  async resume(args) {
    const env = this.env;
    if (!releaseEnabled(env)) return super.resume(args);
    const state = this.status();
    const receipt = this.#committedRelease();
    if (state.stop.installed && state.generation.active === null &&
        (!receipt || receipt.epoch !== state.stop.epoch || receipt.stop_seq !== state.stop.seq ||
          receipt.stop_request_id !== state.stop.request_id || !this[lockReleaseControl] ||
          await env.CONTROL.head(env.COUNT_STORE_ROOT + stopKey) !== null)) {
      return { ok: false, error: "release_or_store_stop" };
    }
    const input = args?.evidence;
    if (!input || typeof input !== "object" || Array.isArray(input)) return super.resume(args);
    let unlock;
    try {
      return await super.resume({ ...args, evidence: { ...input, [verifyResume]: async identity => {
        const response = await env.COUNT_RESUME_OBSERVER.fetch("http://observer/resume", {
          method: "POST", body: JSON.stringify({ identity, authorization: input.authorization }),
        });
        if (!response.ok) return null;
        const observed = await response.json();
        // A STOP writer may run while verification awaits. Take the local CONTROL lock
        // before the final STOP observation and keep it through the base SQLite commit.
        unlock = this[lockReleaseControl]?.();
        return unlock && await env.CONTROL.head(env.COUNT_STORE_ROOT + stopKey) === null ? observed : null;
      } } });
    } finally {
      unlock?.();
    }
  }

  // Live joined witness for the base lifecycle's stopAck and mint. Synchronous reads only: the admitted
  // owner, the native task, and the exact 20-row execution journal the acknowledgement is bound to.
  [stopAckWitness]() {
    const native = this.#exchange();
    const rows = executionJournal(this.ctx.storage.sql);
    if (!native?.native_task || rows.length !== ROWS_IN_FENCED_JOURNAL) return null;
    return { owner: markerScope(this.env).owner, task: native.native_task, witness: JSON.stringify(rows) };
  }

  // Read-only completeness of the local work that the first acknowledgement requires: the native drain for the
  // admitted task, a complete exchange, and two complete table reads.
  #localWorkSettled() {
    const sql = this.ctx.storage.sql;
    const native = this.#exchange();
    return Boolean(native?.native_task) &&
      sql.exec("SELECT task FROM joined_native_drain WHERE task = ?", native.native_task).toArray().length > 0 &&
      !exchangeReadJournal(sql).some(row => row.state !== "complete") &&
      tableJournal(sql).length === 2 && !tableJournal(sql).some(row => row.state !== "complete");
  }

  // Replay of a stored acknowledgement. Read-only: no SQLite write, no sync, no bucket call, no binding RPC.
  // The stored identity and witness must match the live state exactly. Anything else is drift and refused.
  #replayStop(stored, scope, stop, requestId) {
    const ack = JSON.parse(stored.identity);
    const live = this[stopAckWitness]();
    const exact = live !== null && live.witness === stored.witness && live.owner === ack.owner &&
      live.task === ack.task && ack.scope === scope.scope && ack.epoch === epoch && ack.generation === generation &&
      ack.stop_request_id === requestId && ack.stop_seq === stop.seq;
    if (!exact || this.status().publication.fenced !== true || this.#capture()?.state !== "closed") {
      return rejected("stop_ack_drift");
    }
    // The exact witness covers the journal, not the exchange tables, so the completeness checks still hold on replay.
    if (!this.#localWorkSettled()) return rejected("local_work_unsettled");
    const rows = executionJournal(this.ctx.storage.sql);
    const part = rows[15];
    const terminal = rows.at(-1);
    return { status: "acknowledged", stop, scope: scope.scope, generation,
      local_drained: true, publication_fenced: true,
      recovered: { key: part.key, etag: part.etag, operation_id: part.operation_id },
      terminal: { key: terminal.key, etag: terminal.etag, operation_id: terminal.operation_id } };
  }

  // Qualification-only raw proof rows. The marker journal does not cover them, so drift checks read them here.
  stopAckRows() {
    if (!settlementEnabled(this.env)) return rejected("drift_closed");
    return this.ctx.storage.sql.exec("SELECT * FROM stop_ack ORDER BY epoch, stop_seq, generation").toArray();
  }

  // Qualification-only drift injection for the native test. It exists only when joined STOP settlement is
  // enabled and is never reachable from production. Each kind returns the original value so the test can
  // restore the exact state. kinds: stored-owner (stored identity), live-task (admitted native task),
  // live-witness (the terminal journal body).
  driftForTest({ kind, value } = {}) {
    if (!settlementEnabled(this.env)) return rejected("drift_closed");
    const sql = this.ctx.storage.sql;
    if (kind === "live-task") {
      const old = this.#exchange()?.native_task ?? null;
      sql.exec("UPDATE joined_exchange SET native_task = ? WHERE id = 1", value ?? old);
      return { ok: true, old };
    }
    if (kind === "live-witness") {
      const terminal = executionJournal(sql).at(-1);
      sql.exec("UPDATE execution_effects SET body_hex = ? WHERE seq = ?", value ?? terminal.body_hex, terminal.seq);
      return { ok: true, old: terminal.body_hex };
    }
    if (kind === "stored-owner" || kind === "stored-fence" && releaseEnabled(this.env)) {
      const row = sql.exec("SELECT epoch, stop_request_id, stop_seq, generation, identity FROM stop_ack").toArray()[0];
      const ack = JSON.parse(row.identity);
      const field = kind === "stored-owner" ? "owner" : "fence";
      const old = ack[field];
      ack[field] = value ?? old;
      sql.exec("UPDATE stop_ack SET identity = ? WHERE epoch = ? AND stop_request_id = ? AND stop_seq = ? AND generation = ?",
        JSON.stringify(ack), row.epoch, row.stop_request_id, row.stop_seq, row.generation);
      return { ok: true, old };
    }
    return rejected("unknown_drift");
  }

  #dispatchGate(grant) {
    const epoch = this.#successorLane ? 2 : 1;
    const generation = epoch;
    const env = this.env;
    const { scope, prefix } = markerScope(env);
    const ownerCurrent = () => {
      const state = this.status();
      return env.COUNT_JOINED_DISPATCH === "1" && this.ctx.id.name === scope && state.scope_bound &&
        state.epoch === epoch && state.generation.active === generation &&
        this.#capture()?.state === "pending" && this.#capture()?.identity === grant.identity &&
        Date.now() < JSON.parse(grant.identity).deadline_at_ms;
    };
    const lifecycleStopped = () => this.status().stop.installed;
    const current = () => ownerCurrent() && !lifecycleStopped();
    return {
      current, recoverable: settlementEnabled(env),
      check: async () => current() && await this.#heldMarker() &&
        await env.CONTROL.head(prefix + stopKey) === null && current(),
      // The native STOP poll owns one bounded point read. Lifecycle STOP refuses that read.
      readStop: async () => {
        if (!ownerCurrent() || !await this.#heldMarker() || !ownerCurrent()) return rejected("native_grant");
        if (lifecycleStopped()) return rejected("lifecycle_stopped");
        let object;
        try {
          object = await bounded(env.CONTROL, prefix + stopKey, 4096);
        } catch {
          return rejected("stop_record_unreadable");
        }
        if (!ownerCurrent()) return rejected("native_grant");
        if (lifecycleStopped()) return rejected("lifecycle_stopped");
        if (object === null) return { status: "absent" };
        if (!strongETag.test(object.etag) || object.bytes.byteLength > 4096) return rejected("stop_record_unreadable");
        return { status: "ok", etag: object.etag, size: object.bytes.byteLength, body: hex(object.bytes) };
      },
    };
  }

  async joinedLeaf(op, ...args) {
    const env = this.env;
    const sql = this.ctx.storage.sql;
    const grant = sql.exec("SELECT * FROM capture_grant WHERE id = 1").toArray()[0];
    if (!grant?.probe || !dispatchJournal(sql) || env.COUNT_JOINED_DISPATCH !== "1") return false;
    const scope = markerScope(env);
    const allowed = this.#dispatchGate(grant);
    if (Boolean(this.#exchange()) !== exchangeEnabled(env)) return false;
    if (op === "table" && exchangeEnabled(env)) return tableRead(this.ctx, env, ...args, allowed);
    if (op === "authorize") return authorizeLeaf(this.ctx, env, scope, grant, allowed, ...args);
    if (op === "put") return leafPut(this.ctx, env, scope, grant, allowed, ...args);
    return false;
  }

  async joinedStopStatus() {
    const epoch = this.#successorLane ? 2 : 1;
    const generation = epoch;
    const { prefix, scope } = markerScope(this.env);
    const state = this.status();
    if (this.env.COUNT_JOINED_DISPATCH !== "1" || this.ctx.id.name !== scope || !state.scope_bound ||
        state.epoch !== epoch || state.generation.active !== generation) return 503;
    return await this.env.CONTROL.head(prefix + "_ops/stop.json") !== null ||
      this.status().stop.installed ? 423 : 204;
  }

  async capturePhase(op, args, writer) {
    const epoch = this.#successorLane ? 2 : 1;
    const generation = epoch;
    const env = this.env;
    if (!env.COUNT_CAPTURE_IDENTITY) return rejected("capture_disabled");
    const pin = JSON.parse(env.COUNT_CAPTURE_IDENTITY);
    const { nonce, ...requested } = args ?? {};
    const keys = Object.keys(pin);
    if (typeof nonce !== "string" || !/^[0-9a-f]{32}$/.test(nonce) ||
        Object.keys(requested).length !== keys.length || !keys.every(key => requested[key] === pin[key])) {
      return rejected("capture_identity");
    }
    const address = markerScope(env);
    const { scope, prefix, owner, execution } = address;
    const probing = env.COUNT_EXECUTION_PROBE === "1";
    const joined = probing && env.COUNT_JOINED_DISPATCH === "1";
    if (this.ctx.id.name !== scope || scope !== env.COUNT_LIFECYCLE_SCOPE) return rejected("scope_mismatch");
    if (await env.CONTROL.head(prefix + "_ops/stop.json") !== null || this.status().stop.installed) {
      return { status: "stopped" };
    }
    const sql = this.ctx.storage.sql;
    const reservation = sql.exec(
      "SELECT operation_id FROM operations WHERE action = 'publish' AND object_key = ? AND epoch = ? AND generation = ? AND state = 'settled' AND record_sha256 = ?",
      prefix + reservationKey(env), epoch, generation, pin.receipt_sha256).toArray()[0];
    const create = this.#step(2);
    if (!reservation || create?.state !== "settled") return rejected("admission_required");
    if (writerEnabled(env)) {
      const row = this.#writer();
      if (!row || !validWriter(writer) || row.writer !== JSON.stringify(writer) ||
          row.reservation !== reservation.operation_id) return rejected("writer_reservation");
    }
    const identity = JSON.stringify({ ...pin, scope, epoch, generation, execution, owner,
      reservation: reservation.operation_id, marker: create.operation_id, slot_etag: this.#step(1).etag,
      ...(writerEnabled(env) && { writer_id: writer.writer_id }) });
    const grant = sql.exec("SELECT * FROM capture_grant WHERE id = 1").toArray()[0];
    // The persisted mode survives restart or accidentally missing fixture configuration.
    if (grant && Boolean(grant.probe) !== probing) return rejected("execution_probe_disabled");
    if (grant && joined !== Boolean(dispatchJournal(sql))) return rejected("execution_profile_changed");
    const exchange = exchangeEnabled(env);
    if (grant && Boolean(this.#exchange()) !== exchange) return rejected("execution_profile_changed");
    if (joined && (!exchange || op === "capture_prove") &&
        ["capture_prove", "capture_finish", "capture_release"].includes(op)) return unknown;
    const ok = { status: "ok", phase: op, identity: { ...pin, nonce } };
    if (op !== "capture_begin" && op !== "capture_abandon" &&
        (grant?.identity !== identity || grant.nonce !== nonce)) {
      return rejected("capture_grant_mismatch");
    }
    if (exchange && op === "capture_release") {
      return grant.state === "closed" && await this.#releaseCapture() ? ok : unknown;
    }
    if (exchange && op === "capture_finish" && grant.state === "pending" &&
        !await exchangeComplete(this.ctx, env, address, grant, this.#dispatchGate(grant))) return unknown;
    if (op === "capture_release") {
      if (probing) {
        const probe = probeJournal(sql);
        if (!cleanProbe(probe) || (await env.OUTPUT.list({ limit: 1 })).objects.length) return unknown;
        if (grant.state === "refused") {
          if (executionJournal(sql).length || probe.refusals || probe.proven) return unknown;
        } else if (grant.state !== "closed" || !probe.proven || probe.refusals !== 1 ||
            !await executionClosed(env, sql, identity, address)) return unknown;
      }
      return ["closed", "refused"].includes(grant.state) && await this.#releaseCapture() ? ok : unknown;
    }
    if (!await this.#heldMarker()) return rejected("marker_snapshot_changed");

    if (probing && !exchange && ["capture_prove", "capture_finish"].includes(op)) {
      const probe = probeJournal(sql);
      if (!cleanProbe(probe) || probe.refusals !== 1 ||
          (await env.OUTPUT.list({ limit: 1 })).objects.length) return unknown;
      if (op === "capture_finish" && (!probe.proven ||
          !await executionClosed(env, sql, identity, address))) return unknown;
    }

    // The grant and lifecycle STOP are ordered by the same SQLite object.
    const result = this.ctx.storage.transactionSync(() => {
      const lifecycle = this.status();
      if (lifecycle.stop.installed) return { status: "stopped" };
      if (!lifecycle.scope_bound || lifecycle.epoch !== epoch || lifecycle.generation.active !== generation ||
          this.#step(3)) return rejected("capture_unavailable");
      const current = this.#capture();
      const expired = Date.now() >= pin.deadline_at_ms;
      // Abandon may insert a refusal before begin, or replay that exact refusal.
      // An existing pending grant cannot transition here, including during a leaf write.
      if (op === "capture_begin" || op === "capture_abandon") {
        if (current) {
          if (op === "capture_abandon" && current.state === "refused" &&
              grant?.identity === identity && grant.nonce === nonce) return ok;
          return rejected("capture_already_granted");
        }
        const refused = expired || op === "capture_abandon" ||
          env.COUNT_QUALIFICATION_FAULT === "refuse-capture-begin";
        sql.exec("INSERT INTO capture_grant VALUES (1, ?, ?, ?, ?)", identity, nonce,
          refused ? "refused" : "pending", probing ? 1 : 0);
        if (joined) sql.exec("INSERT INTO joined_dispatch (id) VALUES (1)");
        if (exchange) sql.exec("INSERT INTO joined_exchange (id) VALUES (1)");
        return refused && op === "capture_begin" ? { ...ok, status: "refused" } : ok;
      }
      if (op === "capture_check" && current?.state === "pending" && !expired) return ok;
      if (op === "capture_prove" && probing && current?.state === "pending" && !expired) {
        const probe = probeJournal(sql);
        if (!cleanProbe(probe) || probe.refusals !== 1 || executionJournal(sql).length !== 3) return unknown;
        sql.exec("UPDATE execution_probe SET proven = 1 WHERE id = 1");
        return ok;
      }
      if (op === "capture_finish" && ["pending", "closed"].includes(current?.state)) {
        if (probing && (!cleanProbe(probeJournal(sql)) ||
            executionJournal(sql).some(row => row.state !== "settled"))) return unknown;
        if (current.state === "pending") sql.exec("UPDATE capture_grant SET state = 'closed' WHERE id = 1");
        return ok;
      }
      return rejected("capture_unavailable");
    });
    await this.ctx.storage.sync();
    return result;
  }

  #probeReleaseClear() {
    return this.#capture()?.probe !== 1 ||
      (this.env.COUNT_EXECUTION_PROBE === "1" && cleanProbe(probeJournal(this.ctx.storage.sql)));
  }

  async #releaseCapture() {
    const epoch = this.#successorLane ? 2 : 1;
    const generation = epoch;
    const { prefix, marker, slot, owner } = markerScope(this.env);
    // Resume only settled steps. A pending DELETE or CAS could still land.
    for (const [seq, request] of [[3, { op: "remove", key: marker }], [4, {
      op: "cas", key: slot, etag: this.#step(1).etag, body_hex: hex(encoder.encode(`released:${owner}`)),
    }]]) {
      const effect = this.#step(seq);
      if (effect?.state === "settled") continue;
      if (effect || !["removed", "swapped"].includes((await this.#markerEffect(request, true)).status)) return false;
    }
    const observed = await bounded(this.env.CONTROL, prefix + marker, maxMarker);
    const released = await bounded(this.env.CONTROL, prefix + slot, maxMarker);
    if (observed || !released || released.etag !== this.#step(4).etag ||
        (this.#successorLane && released.version !== this.ctx.storage.sql.exec(
          "SELECT version FROM marker_write_versions WHERE seq = 4").toArray()[0]?.version) ||
        hex(released.bytes) !== this.#step(4).body_hex ||
        await this.env.CONTROL.head(prefix + "_ops/stop.json") !== null) return false;
    const state = this.status();
    if (state.stop.installed || state.epoch !== epoch || !state.scope_bound || !this.#probeReleaseClear()) return false;
    if (state.generation.active === null) return true;
    const result = super.releaseGeneration({ epoch, generation });
    await this.ctx.storage.sync();
    return result.ok;
  }

  releaseGeneration(args) {
    if (this.env.COUNT_CAPTURE_IDENTITY || this.#capture()) {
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

  markerEffect(request) {
    return this.#markerEffect(request, false);
  }

  async #markerEffect({ op, key, body_hex, etag }, captureRelease) {
    const epoch = this.#successorLane ? 2 : 1;
    const generation = epoch;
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
        !captureRelease) return rejected("capture_release_unsettled");

    // Confirm the trusted pre-delete pin, or deletion and the unchanged slot before the release CAS.
    if (seq >= 3) {
      const observed = await bounded(env.CONTROL, prefix + marker, maxMarker);
      const held = await bounded(env.CONTROL, prefix + slot, maxMarker);
      if (!held || held.etag !== this.#step(1).etag || hex(held.bytes) !== hex(encoder.encode(owner)) ||
          (seq === 3 ? !observed || observed.etag !== create.etag || hex(observed.bytes) !== create.observed_hex : observed !== null) ||
          (this.#successorLane && (held.version !== this.#markerVersions()?.slot ||
            (seq === 3 && observed.version !== this.#markerVersions()?.marker)))) {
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
    if (!state.scope_bound || state.epoch !== epoch || state.generation.active !== generation || !admitted) return rejected("admission_required");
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

    if (captureRelease && !this.#probeReleaseClear()) return unknown;
    if (this.#successorLane && (await env.CONTROL.head(prefix + stopKey) !== null ||
        this.status().stop.installed || this.status().generation.active !== generation)) return unknown;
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
      if ((seq <= 2 || this.#successorLane && seq === 4) && releaseEnabled(env)) {
        if (!validVersion(landed.version)) return unknown;
        this.ctx.storage.sql.exec("INSERT INTO marker_write_versions VALUES (?, ?)", seq, landed.version);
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
    return result;
  }
}
