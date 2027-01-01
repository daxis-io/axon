import { BallistaJobAuthority, default as handler } from "../src/authority.js";

export default handler;

export class TestAuthority extends BallistaJobAuthority {
  #time;
  #hold;
  #phase;
  #syncCount = 0;

  constructor(ctx, env) {
    super(ctx, env, () => this.#time);
    this.#time = Number(env.CLOCK);
    const storage = ctx.storage;
    const sync = storage.sync.bind(storage);
    Object.defineProperty(storage, "sync", { value: () => {
      this.#syncCount++;
      return sync();
    } });
    const transaction = storage.transactionSync.bind(storage);
    Object.defineProperty(storage, "transactionSync", {
      value: (run) => {
        try {
          return transaction(() => {
            const result = run();
            if (this.fault) throw new Error("injected rollback");
            return result;
          });
        } catch (error) {
          if (this.fault) this.rolledBack = this.snapshot();
          throw error;
        }
      },
    });
  }

  syncCount() {
    return this.#syncCount;
  }

  ring() {
    return this.alarm();
  }

  clock(time) {
    this.#time = time;
  }

  async request(input) {
    await this.#pause(input?.op, "before");
    const result = await super.request(input);
    await this.#pause(input?.op, "after");
    return result;
  }

  async alarm() {
    await this.#pause("alarm", "before");
    await super.alarm();
    await this.#pause("alarm", "after");
  }

  async #pause(op, phase) {
    if (op !== this.#hold?.op || phase !== this.#hold?.phase) return;
    this.#phase = phase;
    await Promise.race([this.#hold.promise, scheduler.wait(30_000)]);
  }

  hold(op, phase) {
    const { promise, resolve } = Promise.withResolvers();
    this.#hold = { op, phase, promise, resolve };
  }

  phase() {
    return this.#phase ?? null;
  }

  release() {
    this.#hold.resolve();
    this.#hold = undefined;
  }

  abort() {
    this.ctx.abort();
  }

  async timer(time) {
    if (time === null) await this.ctx.storage.deleteAlarm();
    else await this.ctx.storage.setAlarm(time);
  }

  async snapshot() {
    const { storage } = this.ctx;
    const rows = (table) => storage.sql.exec(`SELECT * FROM ${table} ORDER BY rowid`).toArray();
    return {
      service: rows("service"),
      jobs: rows("jobs"),
      stops: rows("stops"),
      alarm: await storage.getAlarm(),
    };
  }

  async rollback(input) {
    this.fault = true;
    try {
      if (input === null) await super.alarm();
      else await super.request(input);
    } catch (error) {
      if (error.message !== "injected rollback") throw error;
    } finally {
      this.fault = false;
    }
    return await this.rolledBack;
  }
}
