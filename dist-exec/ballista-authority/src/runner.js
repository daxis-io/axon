import { DurableObject } from "cloudflare:workers";
import { LIMITS } from "./authority.js";
import { refuse, string } from "./results.js";

export const POLL_MS = 10_000;
export const HARD_STOP_MS = 60_000;
export const RUNNER_INSTANCE = "standard-1";
const STUCK_POLL_MS = 60_000;
const IO_MS = 2000;
const GATE_HOST = "gate.internal";
const id = string(256);
const ask = (env, op, args) => env.AUTHORITY.getByName("authority").request({ ...args, protocol: 1, op });

async function bounded(run) {
  let timer;
  try {
    return await Promise.race([
      run(),
      new Promise((resolve) => { timer = setTimeout(() => resolve(undefined), IO_MS); }),
    ]);
  } catch {
    return undefined;
  } finally {
    clearTimeout(timer);
  }
}

function guestEnv(job, token, sql, tables) {
  // Container start accepts at most 16,000 UTF-8 bytes per environment entry.
  if (!id(job) || !id(token) || !string(16_000 - "BALLISTA_SQL".length)(sql)
    || !tables || Object.getPrototypeOf(tables) !== Object.prototype
    || !Object.entries(tables).every(([name, version]) => id(name)
      && ((Number.isSafeInteger(version) && version >= 0) || (string(20)(version) && /^\d+$/.test(version))))) {
    return null;
  }
  const serialized = JSON.stringify(tables);
  if (!string(16_000 - "BALLISTA_TABLES".length)(serialized)) return null;
  return {
    BALLISTA_JOB: job, BALLISTA_ATTEMPT: token, BALLISTA_SQL: sql, BALLISTA_TABLES: serialized,
    BALLISTA_GATE: `http://${GATE_HOST}`,
  };
}

export class BallistaJobRunner extends DurableObject {
  #clock;
  #box;
  #watching = false;
  #lostContact = false;
  #routed = false;
  #timeoutSet = false;

  constructor(ctx, env, clock = Date.now, box = ctx.container) {
    super(ctx, env);
    this.#clock = clock;
    this.#box = box;
    ctx.storage.sql.exec(`
      CREATE TABLE IF NOT EXISTS launch (
        job TEXT PRIMARY KEY, deadline INTEGER NOT NULL, phase TEXT NOT NULL, attempted INTEGER NOT NULL
      )
    `);
    if (box?.running) ctx.waitUntil(this.#watch());
  }

  #row() {
    return this.ctx.storage.sql.exec("SELECT * FROM launch").toArray()[0];
  }

  #arm(deadline) {
    const now = this.#clock();
    const hard = deadline + HARD_STOP_MS;
    const reopen = deadline + LIMITS.tail;
    const next = now >= reopen ? now + STUCK_POLL_MS : Math.min(now + POLL_MS, reopen);
    return this.ctx.storage.setAlarm(now < hard ? Math.min(next, hard) : next);
  }

  #owns(job) {
    return id(job) && this.env.JOB_RUNNERS.idFromName(job).toString() === this.ctx.id.toString();
  }

  async launch(job, token, sql, tables) {
    if (!this.#owns(job)) return refuse("invalid_request");
    const env = guestEnv(job, token, sql, tables);
    if (!env) return refuse("invalid_request");
    if (this.#row()) return refuse("start_refused");
    const image = this.#box?.images?.guest;
    if (!image || !this.env.GUEST_GATE) return refuse("invalid_config");

    const before = await bounded(() => ask(this.env, "runnerStatus", { job, token }));
    if (!before?.ok) return before ?? refuse("unavailable");
    if (!before.mayStart || this.#box.running) return refuse("start_refused");

    const storage = this.ctx.storage;
    let alarmWrite;
    const claimed = storage.transactionSync(() => {
      if (this.#row()) return false;
      storage.sql.exec("INSERT INTO launch VALUES (?, ?, 'starting', 1)", job, before.deadline);
      alarmWrite = this.#arm(before.deadline);
      return true;
    });
    if (!claimed) return refuse("start_refused");
    await alarmWrite;
    await storage.sync();
    if (!await this.#route()) {
      return refuse("unavailable");
    }

    const current = await bounded(() => ask(this.env, "runnerStatus", { job, token }));
    if (!current?.ok) return current ?? refuse("unavailable");
    const now = this.#clock();
    if (!current.mayStart || now >= current.startBy || now >= current.deadline
      || this.#row()?.phase !== "starting" || this.#box.running) return refuse("start_refused");
    try {
      this.#box.start({
        image, instance: RUNNER_INSTANCE, enableInternet: false,
        env: { ...env, BALLISTA_REMAINING_MS: String(current.deadline - now) },
      });
    } catch {
      return refuse("unavailable");
    }
    this.ctx.waitUntil(this.#watch());
    return { ok: true };
  }

  async #route() {
    if (!this.#routed && await bounded(async () => {
      await this.#box.interceptOutboundHttp(GATE_HOST, this.env.GUEST_GATE);
      return true;
    })) this.#routed = true;
    return this.#routed;
  }

  async #setTimeout() {
    if (!this.#timeoutSet && await bounded(async () => {
      await this.#box.setInactivityTimeout(POLL_MS * 3);
      return true;
    })) this.#timeoutSet = true;
  }

  async #watch() {
    if (!this.#box?.running) return;
    if (!this.#watching) {
      this.#watching = true;
      const ended = async (knownExit) => {
        if (!knownExit) this.#lostContact = true;
        this.#watching = false;
        const row = this.#row();
        if (!knownExit && row && row.phase !== "confirmed") {
          await this.#stop(row.job, row.deadline);
        } else if (row?.phase === "starting" && this.#box.running === false) {
          await this.#tick(row.job, true);
        }
      };
      try {
        this.ctx.waitUntil(this.#box.monitor().then(
          () => ended(true), (error) => ended(Number.isInteger(error?.exitCode)),
        ).catch(() => {}));
      } catch {
        await ended(false);
        return;
      }
    }
    // Monitor, routing, and inactivity setup each recover independently.
    await Promise.all([this.#route(), this.#setTimeout()]);
  }

  async alarm() {
    const row = this.#row();
    if (row && row.phase !== "confirmed") await this.#tick(row.job);
    else await this.ctx.storage.deleteAlarm();
  }

  async reconcile(job) {
    if (!this.#owns(job)) return refuse("invalid_request");
    const row = this.#row();
    if (row && this.#clock() >= row.deadline + LIMITS.tail
      && (await this.ctx.storage.getAlarm()) > this.#clock()) return { ok: true };
    return this.#tick(job);
  }

  async #tick(job, observedExit = false) {
    const row = this.#row();
    if (row && row.job !== job) return refuse("invalid_request");
    if (row?.phase === "confirmed") return { ok: true };

    const hard = row && row.deadline + HARD_STOP_MS;
    if (row) await this.#arm(row.deadline);
    const hardDue = () => Boolean(row && this.#clock() >= hard);
    if (row?.phase === "sealed" || hardDue()) {
      return this.#stop(job, row.deadline);
    }
    if (row) this.ctx.waitUntil(this.#watch());
    const status = await bounded(() => ask(this.env, "runnerStatus", { job }));
    if (!status?.ok) {
      if (hardDue()) return this.#stop(job, row.deadline);
      return status ?? refuse("unavailable");
    }
    if (!status.active || observedExit || (row && status.bound && this.#box?.running === false)
      || hardDue()) return this.#stop(job, status.deadline);
    // An active job with no launch marker can still receive its original token.
    return { ok: true };
  }

  async #stop(job, deadline) {
    if (!this.#box) return refuse("unavailable");
    const storage = this.ctx.storage;
    const row = this.#row();
    if (row?.phase === "confirmed") return { ok: true };
    storage.transactionSync(() => {
      storage.sql.exec(`INSERT INTO launch VALUES (?, ?, 'sealed', 0)
        ON CONFLICT(job) DO UPDATE SET phase = 'sealed'`, job, deadline);
    });
    await this.#arm(deadline);
    await storage.sync();
    const sealed = this.#row();
    if (sealed?.phase !== "sealed") return refuse("unavailable");
    this.#resetIfDisconnected();
    // A later alarm may retry the same sealed container while a prior destroy is hung.
    if (sealed.attempted || this.#box.running) {
      const destroyed = await bounded(async () => { await this.#box.destroy(); return true; });
      if (!destroyed) return refuse("unavailable");
    }
    this.#resetIfDisconnected();
    if (this.#box.running !== false) return refuse("unavailable");
    const confirmed = await bounded(() => ask(this.env, "confirmStopped", { job }));
    if (!confirmed?.ok) return confirmed ?? refuse("unavailable");
    storage.sql.exec("UPDATE launch SET phase = 'confirmed'");
    await storage.sync();
    await storage.deleteAlarm();
    return { ok: true };
  }

  #resetIfDisconnected() {
    // Workerd can clear running before the monitor rejection reaches this object.
    if (this.#lostContact || (this.#watching && this.#box.running === false)) {
      this.ctx.abort("Container monitoring lost", { retryAlarm: false });
    }
  }
}

export class RunnerReconciler extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    ctx.storage.sql.exec(`
      CREATE TABLE IF NOT EXISTS epoch (id INTEGER PRIMARY KEY, value INTEGER NOT NULL);
      INSERT OR IGNORE INTO epoch VALUES (1, 0);
    `);
  }

  #epoch() {
    return this.ctx.storage.sql.exec("SELECT value FROM epoch").one().value;
  }

  async submit(args) {
    const storage = this.ctx.storage;
    let alarmWrite;
    const epoch = storage.transactionSync(() => {
      const value = this.#epoch() + 1;
      if (!Number.isSafeInteger(value)) throw new Error("runner admission epoch exhausted");
      storage.sql.exec("UPDATE epoch SET value = ?", value);
      alarmWrite = storage.setAlarm(Date.now() + POLL_MS);
      return value;
    });
    await alarmWrite;
    await storage.sync();
    return ask(this.env, "runnerSubmit", { ...args, epoch });
  }

  async alarm() {
    const storage = this.ctx.storage;
    const through = this.#epoch();
    await storage.setAlarm(Date.now() + POLL_MS);
    const overview = await bounded(() => ask(this.env, "runnerOverview", { through }));
    if (!overview?.ok) return;
    if (overview.unconfirmedJobs.length === overview.stuckJobs.length) {
      // Do not overwrite an alarm armed by an admission during the overview request.
      let alarmWrite;
      storage.transactionSync(() => {
        if (this.#epoch() !== through) return;
        alarmWrite = overview.stuckJobs.length
          ? storage.setAlarm(Date.now() + STUCK_POLL_MS) : storage.deleteAlarm();
      });
      await alarmWrite;
    }
    await Promise.all(overview.unconfirmedJobs.map((job) =>
      bounded(() => this.env.JOB_RUNNERS.getByName(job).reconcile(job))));
  }
}
