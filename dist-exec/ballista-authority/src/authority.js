import { DurableObject } from "cloudflare:workers";
import { checksum, partCount, partNumber, partSize, refuse, string, totalSize } from "./results.js";

export { ResultReader } from "./results.js";
export { GuestGate, Operator, Runner, StopStatus } from "./gate.js";
export { BallistaJobRunner, RunnerReconciler } from "./runner.js";

const SCHEMA_VERSION = 3;

export const LIMITS = Object.freeze({
  ceiling: 500_000,
  duration: 15 * 60_000,
  launchWindow: 30_000,
  tail: 120_000,
  unconfirmed: 2,
  debits: Object.freeze({ metadata: 512, scan: 256, upload: 160 }),
});

const uint = (value) => Number.isSafeInteger(value) && value >= 0;
const positive = (value) => uint(value) && value > 0;
const record = (value) => value !== null && typeof value === "object"
  && Object.getPrototypeOf(value) === Object.prototype;
const text = string(256);
const owner = { tenant: text, principal: text };
const attempt = { job: text, token: text };
const bound = { ...attempt, boot: text };
const kind = (value) => typeof value === "string" && Object.hasOwn(LIMITS.debits, value);
const shape = (value, required, optional = {}) => record(value)
  && Object.keys(value).every((key) => Object.hasOwn(required, key) || Object.hasOwn(optional, key))
  && Object.entries(required).every(([key, valid]) => Object.hasOwn(value, key) && valid(value[key]))
  && Object.entries(optional).every(([key, valid]) => !Object.hasOwn(value, key) || valid(value[key]));
const atMost = (max) => (value) => positive(value) && value <= max;
const lowerDebits = (value) => record(value)
  && Object.entries(value).every(([key, units]) => kind(key) && uint(units) && units <= LIMITS.debits[key]);

const submission = [
  { ...owner, key: text, digest: text, duration: atMost(LIMITS.duration) },
  { limits: lowerDebits },
];

const REQUESTS = {
  open: [{ generation: uint, allowance: uint }],
  overview: [{}],
  scanStatus: [{}],
  runnerStatus: [{ job: text }, { token: text }],
  stop: [{ requestId: text, name: text, reason: text }],
  submit: submission, // Internal fixtures only. Launcher admission must arm the reconciler.
  runnerSubmit: [{ ...submission[0], epoch: positive }, submission[1]],
  runnerOverview: [{ through: uint }],
  bind: [bound],
  debit: [{ ...bound, kind, units: positive }],
  recordPart: [{ ...bound, number: partNumber, sha256: checksum, size: partSize }],
  publish: [{ ...bound, count: partCount, totalBytes: totalSize }],
  manifest: [{ ...owner, job: text }],
  fail: [{ ...attempt, reason: (value) => ["runner_failed", "launch_failed", "job_failed"].includes(value) },
    { boot: text }],
  cancel: [{ ...owner, job: text }],
  confirmStopped: [{ job: text }],
  status: [{ ...owner, job: text }],
};

export class BallistaJobAuthority extends DurableObject {
  #storage;
  #clock;

  constructor(ctx, env, clock = Date.now) {
    super(ctx, env);
    this.#storage = ctx.storage;
    this.#clock = clock;
    this.#storage.transactionSync(() => {
      if (!this.#row("SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'service'")) this.#sql(`
      CREATE TABLE IF NOT EXISTS service (
        generation INTEGER NOT NULL PRIMARY KEY, stopped INTEGER NOT NULL,
        allowance INTEGER NOT NULL, reserved INTEGER NOT NULL CHECK (reserved <= allowance),
        schema_version INTEGER NOT NULL
      );
      INSERT INTO service VALUES (0, 1, 0, 0, ${SCHEMA_VERSION});
      CREATE TABLE IF NOT EXISTS jobs (
        seq INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE, tenant TEXT NOT NULL, principal TEXT NOT NULL,
        client_key TEXT NOT NULL, digest TEXT NOT NULL, state TEXT NOT NULL, reason TEXT,
        token TEXT NOT NULL, boot TEXT, start_by INTEGER NOT NULL,
        deadline INTEGER NOT NULL, lifetime_end INTEGER NOT NULL, ceiling INTEGER NOT NULL,
        limits TEXT NOT NULL, counts TEXT NOT NULL, result TEXT,
        container_stopped INTEGER NOT NULL DEFAULT 0,
        UNIQUE (tenant, principal, client_key)
      );
      CREATE INDEX IF NOT EXISTS unconfirmed_jobs ON jobs (container_stopped)
        WHERE container_stopped = 0;
      CREATE TABLE IF NOT EXISTS stops (
        request_id TEXT PRIMARY KEY, name TEXT NOT NULL, reason TEXT NOT NULL,
        superseded INTEGER NOT NULL DEFAULT 0
      );
      CREATE TABLE IF NOT EXISTS parts (
        job TEXT NOT NULL REFERENCES jobs(id), number INTEGER NOT NULL,
        sha256 TEXT NOT NULL, size INTEGER NOT NULL, PRIMARY KEY (job, number)
      );
      `);
      if (this.#row("SELECT * FROM service")?.schema_version === SCHEMA_VERSION) {
        this.#sql("CREATE TABLE IF NOT EXISTS runner_fence (id INTEGER PRIMARY KEY, through INTEGER NOT NULL)");
      }
    });
  }

  request(input) {
    if (!record(input) || !Object.hasOwn(input, "protocol") || input.protocol !== 1) {
      return this.#run(undefined);
    }
    const { protocol, op, ...args } = input;
    if (typeof op !== "string" || !Object.hasOwn(REQUESTS, op) || !shape(args, ...REQUESTS[op])) {
      return this.#run(undefined);
    }
    return this.#run((now, service) => this.#operate(op, args, now, service));
  }

  async alarm() {
    try {
      await this.#run(null);
    } catch {
      await this.#storage.setAlarm(this.#clock() + 1000);
    }
  }

  async #run(operation) {
    let alarmWrite;
    const result = this.#storage.transactionSync(() => {
      const service = this.#row("SELECT * FROM service");
      if (service?.schema_version !== SCHEMA_VERSION) return refuse("unsupported_schema");
      if (operation === undefined) return refuse("invalid_request");
      const now = this.#clock();
      const before = this.#alarmAt(now);
      const job = this.#latest();
      if (job?.state === "Active") {
        if (job.boot === null && job.start_by < job.deadline && now >= job.start_by) {
          this.#finish(job, "Failed", "launch_timeout");
        } else if (now >= job.deadline) {
          this.#finish(job, "Expired", "deadline");
        }
      }
      const result = operation?.(now, service);
      const next = this.#alarmAt(now);
      if (!operation || next !== before) {
        alarmWrite = next === null ? this.#storage.deleteAlarm() : this.#storage.setAlarm(next);
      }
      return result;
    });
    await alarmWrite;
    await this.#storage.sync();
    return result;
  }

  #sql(query, ...args) {
    return this.#storage.sql.exec(query, ...args);
  }

  #row(query, ...args) {
    return this.#sql(query, ...args).toArray()[0];
  }

  #latest() {
    return this.#row("SELECT * FROM jobs ORDER BY seq DESC LIMIT 1");
  }

  #holdsSlot(job, now) {
    return job && (job.state === "Active" || (!job.container_stopped && now < job.lifetime_end));
  }

  #alarmAt(now) {
    const job = this.#latest();
    if (job?.state === "Active") return job.boot === null ? job.start_by : job.deadline;
    return this.#holdsSlot(job, now) ? job.lifetime_end : null;
  }

  #finish(job, state, reason, result = null) {
    this.#sql("UPDATE jobs SET state = ?, reason = ?, result = ? WHERE id = ?", state, reason, result, job.id);
  }

  #view(job, now) {
    return {
      id: job.id, state: job.state, reason: job.reason, result: JSON.parse(job.result),
      startBy: job.start_by, deadline: job.deadline, lifetimeEnd: job.lifetime_end,
      slotHeld: this.#holdsSlot(job, now) && this.#latest()?.id === job.id,
    };
  }

  #operate(op, args, now, service) {
    if (op === "scanStatus") {
      const job = this.#latest();
      return { ok: true, allowed: Boolean(!service.stopped && job && job.state === "Active" && job.boot !== null) };
    }
    if (op === "overview" || op === "runnerOverview") {
      const pending = this.#sql("SELECT id, lifetime_end FROM jobs WHERE container_stopped = 0 ORDER BY seq").toArray();
      const unconfirmedJobs = pending.map(({ id }) => id);
      const stuckJobs = pending.filter(({ lifetime_end }) => lifetime_end <= now).map(({ id }) => id);
      if (op === "runnerOverview" && unconfirmedJobs.length === 0) {
        this.#sql("INSERT INTO runner_fence VALUES (1, ?) ON CONFLICT(id) DO UPDATE SET through = max(through, excluded.through)",
          args.through);
      }
      return {
        ok: true, generation: service.generation, stopped: Boolean(service.stopped),
        allowance: service.allowance, reserved: service.reserved, unconfirmedJobs, stuckJobs,
      };
    }
    if (op === "open") {
      if (args.generation !== service.generation) return refuse("stale_generation");
      if (args.allowance < service.reserved) return refuse("allowance_below_reserved");
      const generation = service.generation + 1;
      if (!uint(generation) || generation === Number.MAX_SAFE_INTEGER) return refuse("invalid_request");
      this.#sql("UPDATE service SET generation = ?, stopped = 0, allowance = ?", generation, args.allowance);
      this.#sql("UPDATE stops SET superseded = 1 WHERE superseded = 0");
      return { ok: true, generation };
    }
    if (op === "stop") {
      const previous = this.#row("SELECT * FROM stops WHERE request_id = ?", args.requestId);
      if (previous) {
        if (previous.name !== args.name || previous.reason !== args.reason) return refuse("stop_conflict");
        if (previous.superseded || !service.stopped) return refuse("stop_superseded");
        return { ok: true, generation: service.generation };
      }
      const generation = service.generation + 1;
      if (!uint(generation)) return refuse("invalid_request");
      this.#sql("INSERT INTO stops (request_id, name, reason) VALUES (?, ?, ?)", args.requestId, args.name, args.reason);
      this.#sql("UPDATE service SET generation = ?, stopped = 1", generation);
      const job = this.#latest();
      if (job?.state === "Active") this.#finish(job, "Stopped", "operator_stop");
      return { ok: true, generation };
    }
    if (op === "submit" || op === "runnerSubmit") return this.#submit(args, service, now);
    const job = this.#row("SELECT * FROM jobs WHERE id = ?", args.job);
    if (op === "runnerStatus") {
      if (!job) return refuse("not_found");
      if (args.token !== undefined && args.token !== job.token) return refuse("stale_attempt");
      const active = !service.stopped && job.state === "Active";
      return {
        ok: true, active, bound: job.boot !== null, deadline: job.deadline, startBy: job.start_by,
        mayStart: args.token !== undefined && active && job.boot === null && now < job.start_by,
      };
    }
    if (op === "status" || op === "cancel" || op === "manifest") {
      if (!job || job.tenant !== args.tenant || job.principal !== args.principal) return refuse("not_found");
      if (op === "manifest") {
        if (job.state !== "Published") return refuse("not_published");
        return {
          ok: true, ...JSON.parse(job.result),
          parts: this.#sql("SELECT number, sha256, size FROM parts WHERE job = ? ORDER BY number", job.id).toArray(),
        };
      }
      if (op === "cancel" && job.state === "Active") this.#finish(job, "Cancelled", "owner_cancelled");
      return { ok: true, job: this.#view(this.#row("SELECT * FROM jobs WHERE id = ?", job.id), now) };
    }
    if (op === "confirmStopped") {
      if (!job) return refuse("not_found");
      if (!job.container_stopped) this.#sql("UPDATE jobs SET container_stopped = 1 WHERE id = ?", job.id);
      if (job.state === "Active") this.#finish(job, "Failed", "container_stopped");
      return { ok: true };
    }
    return this.#act(op, args, job, now);
  }

  #submit(args, service, now) {
    const existing = this.#row(
      "SELECT * FROM jobs WHERE tenant = ? AND principal = ? AND client_key = ?", args.tenant, args.principal, args.key,
    );
    if (existing) {
      if (existing.digest !== args.digest) return refuse("key_conflict");
      return { ok: true, job: this.#view(existing, now) };
    }
    if (args.epoch !== undefined && args.epoch <= (this.#row("SELECT through FROM runner_fence")?.through ?? 0)) {
      return refuse("admission_superseded");
    }
    if (service.stopped) return refuse("stopped");
    if (this.#holdsSlot(this.#latest(), now)) return refuse("busy");
    const { count } = this.#row("SELECT count(*) AS count FROM jobs WHERE container_stopped = 0");
    if (count >= LIMITS.unconfirmed) return refuse("unconfirmed_limit");
    const ceiling = LIMITS.ceiling;
    if (ceiling > service.allowance - service.reserved) return refuse("allowance_exhausted");
    const id = crypto.randomUUID();
    const token = crypto.randomUUID();
    const deadline = now + args.duration;
    this.#sql(`
      INSERT INTO jobs (id, tenant, principal, client_key, digest, state, token,
        start_by, deadline, lifetime_end, ceiling, limits, counts)
      VALUES (?, ?, ?, ?, ?, 'Active', ?, ?, ?, ?, ?, ?, '{}')
    `, id, args.tenant, args.principal, args.key, args.digest, token,
    Math.min(deadline, now + LIMITS.launchWindow), deadline, deadline + LIMITS.tail, ceiling,
    JSON.stringify({ ...LIMITS.debits, ...args.limits }));
    this.#sql("UPDATE service SET reserved = reserved + ?", ceiling);
    return { ok: true, job: this.#view(this.#latest(), now), token };
  }

  #act(op, args, job, now) {
    if (!job) return refuse("not_active");
    if (job.token !== args.token) return refuse("stale_attempt");
    if (op === "bind" && job.state === "Active" && job.boot !== null && job.boot !== args.boot) {
      return refuse("boot_conflict");
    }
    if (op !== "bind") {
      const boot = args.boot ?? null;
      if (boot !== job.boot || (op !== "fail" && boot === null)) return refuse("stale_attempt");
    }
    if (op === "publish" && job.state === "Published") {
      const result = JSON.parse(job.result);
      if (result.count !== args.count || result.totalBytes !== args.totalBytes) return refuse("result_conflict");
      return { ok: true, result };
    }
    if (job.state !== "Active") return refuse("not_active");
    if (op === "bind") {
      if (job.boot === null) this.#sql("UPDATE jobs SET boot = ? WHERE id = ?", args.boot, job.id);
      return { ok: true, now, deadline: job.deadline, limits: JSON.parse(job.limits) };
    }
    if (op === "debit") {
      const counts = JSON.parse(job.counts);
      const used = counts[args.kind] ?? 0;
      if (args.units > JSON.parse(job.limits)[args.kind] - used) {
        this.#finish(job, "Failed", "limit_reached");
        return refuse("limit_reached");
      }
      counts[args.kind] = used + args.units;
      this.#sql("UPDATE jobs SET counts = ? WHERE id = ?", JSON.stringify(counts), job.id);
    } else if (op === "recordPart") {
      const part = this.#row("SELECT sha256, size FROM parts WHERE job = ? AND number = ?", job.id, args.number);
      if (part && (part.sha256 !== args.sha256 || part.size !== args.size)) return refuse("part_conflict");
      if (!part) this.#sql("INSERT INTO parts VALUES (?, ?, ?, ?)", job.id, args.number, args.sha256, args.size);
    } else if (op === "publish") {
      const { count, first, last, total } = this.#row(
        "SELECT count(*) AS count, min(number) AS first, max(number) AS last, sum(size) AS total FROM parts WHERE job = ?",
        job.id,
      );
      if (count !== args.count || first !== 0 || last !== count - 1) return refuse("incomplete_result");
      if (total !== args.totalBytes) return refuse("incomplete_result");
      const result = { count, totalBytes: total };
      this.#finish(job, "Published", null, JSON.stringify(result));
      return { ok: true, result };
    } else {
      this.#finish(job, "Failed", args.reason);
    }
    return { ok: true };
  }
}

export default {
  fetch() {
    return new Response(null, { status: 404 });
  },
};
