import { DurableObject } from "cloudflare:workers";

const LIMITS = Object.freeze({
  ceiling: 50_000,
  duration: 15 * 60_000,
  launchWindow: 30_000,
  tail: 120_000,
  unconfirmed: 2,
  debits: Object.freeze({ metadata: 100, scan: 1000, upload: 1000 }),
});

const refuse = (error) => ({ ok: false, error });
const uint = (value) => Number.isSafeInteger(value) && value >= 0;
const positive = (value) => uint(value) && value > 0;
const record = (value) => value !== null && typeof value === "object"
  && Object.getPrototypeOf(value) === Object.prototype;
const string = (max) => (value) => typeof value === "string" && value.length > 0
  && value.length <= max && value.isWellFormed() && !value.includes("\0")
  && new TextEncoder().encode(value).length <= max;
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

const REQUESTS = {
  open: [{ generation: uint, allowance: uint }],
  overview: [{}],
  stop: [{ requestId: text, name: text, reason: text }],
  submit: [
    { ...owner, key: text, digest: text, duration: atMost(LIMITS.duration) },
    { limits: lowerDebits },
  ],
  bind: [bound],
  debit: [{ ...bound, kind, units: positive }],
  publish: [{ ...bound, result: string(1024) }],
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
    this.#storage.transactionSync(() => this.#sql(`
      CREATE TABLE IF NOT EXISTS service (
        generation INTEGER NOT NULL PRIMARY KEY, stopped INTEGER NOT NULL,
        allowance INTEGER NOT NULL, reserved INTEGER NOT NULL CHECK (reserved <= allowance)
      );
      INSERT INTO service SELECT 0, 1, 0, 0 WHERE NOT EXISTS (SELECT 1 FROM service);
      CREATE TABLE IF NOT EXISTS jobs (
        id TEXT NOT NULL UNIQUE, tenant TEXT NOT NULL, principal TEXT NOT NULL,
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
    `));
  }

  request(input) {
    if (!record(input) || !Object.hasOwn(input, "protocol") || input.protocol !== 1) {
      return refuse("invalid_request");
    }
    const { protocol, op, ...args } = input;
    if (typeof op !== "string" || !Object.hasOwn(REQUESTS, op) || !shape(args, ...REQUESTS[op])) {
      return refuse("invalid_request");
    }
    return this.#run((now) => this.#operate(op, args, now));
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
      const result = operation?.(now);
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
    return this.#row("SELECT * FROM jobs ORDER BY rowid DESC LIMIT 1");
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
      id: job.id, state: job.state, reason: job.reason, result: job.result,
      startBy: job.start_by, deadline: job.deadline, lifetimeEnd: job.lifetime_end,
      slotHeld: this.#holdsSlot(job, now) && this.#latest()?.id === job.id,
    };
  }

  #operate(op, args, now) {
    const service = this.#row("SELECT * FROM service");
    if (op === "overview") {
      const unconfirmedJobs = this.#sql("SELECT id FROM jobs WHERE container_stopped = 0 ORDER BY rowid")
        .toArray().map(({ id }) => id);
      return {
        ok: true, generation: service.generation, stopped: Boolean(service.stopped),
        allowance: service.allowance, reserved: service.reserved, unconfirmedJobs,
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
    if (op === "submit") return this.#submit(args, service, now);
    const job = this.#row("SELECT * FROM jobs WHERE id = ?", args.job);
    if (op === "status" || op === "cancel") {
      if (!job || job.tenant !== args.tenant || job.principal !== args.principal) return refuse("not_found");
      if (op === "cancel" && job.state === "Active") this.#finish(job, "Cancelled", "owner_cancelled");
      return { ok: true, job: this.#view(this.#row("SELECT * FROM jobs WHERE id = ?", job.id), now) };
    }
    if (op === "confirmStopped") {
      if (!job) return refuse("not_found");
      if (!job.container_stopped) this.#sql("UPDATE jobs SET container_stopped = 1 WHERE id = ?", job.id);
      if (job.state === "Active") this.#finish(job, "Failed", "container_stopped");
      return { ok: true };
    }
    return this.#act(op, args, job);
  }

  #submit(args, service, now) {
    const existing = this.#row(
      "SELECT * FROM jobs WHERE tenant = ? AND principal = ? AND client_key = ?", args.tenant, args.principal, args.key,
    );
    if (existing) {
      if (existing.digest !== args.digest) return refuse("key_conflict");
      return { ok: true, job: this.#view(existing, now) };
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

  #act(op, args, job) {
    if (!job) return refuse("not_active");
    if (job.token !== args.token) return refuse("stale_attempt");
    if (op === "bind" && job.state === "Active" && job.boot !== null && job.boot !== args.boot) {
      return refuse("boot_conflict");
    }
    if (op === "debit" || op === "publish" || op === "fail") {
      const boot = args.boot ?? null;
      if (boot !== job.boot || (op !== "fail" && boot === null)) return refuse("stale_attempt");
    }
    if (op === "publish" && job.state === "Published") {
      if (job.result !== args.result) return refuse("result_conflict");
      return { ok: true, result: job.result };
    }
    if (job.state !== "Active") return refuse("not_active");
    if (op === "bind") {
      if (job.boot === null) this.#sql("UPDATE jobs SET boot = ? WHERE id = ?", args.boot, job.id);
    } else if (op === "debit") {
      const counts = JSON.parse(job.counts);
      const used = counts[args.kind] ?? 0;
      if (args.units > JSON.parse(job.limits)[args.kind] - used) {
        this.#finish(job, "Failed", "limit_reached");
        return refuse("limit_reached");
      }
      counts[args.kind] = used + args.units;
      this.#sql("UPDATE jobs SET counts = ? WHERE id = ?", JSON.stringify(counts), job.id);
    } else if (op === "publish") {
      this.#finish(job, "Published", null, args.result);
      return { ok: true, result: args.result };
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
