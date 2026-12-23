import { WorkerEntrypoint } from "cloudflare:workers";
import { ResultReader, ResultStore } from "../src/results.js";
import { BallistaJobAuthority, default as handler } from "../src/authority.js";

export default {
  async fetch(request, env) {
    if (new URL(request.url).pathname !== "/test-results") return handler.fetch();
    const { method, args } = await request.json();
    let value;
    if (method === "put") value = await env.STORE.put(...args.slice(0, -1), Uint8Array.fromBase64(args.at(-1)));
    else if (method === "publish") value = await env.STORE.publish(...args);
    else if (method === "describe") value = await env.READER.describe(...args);
    else if (method === "read") {
      value = await env.READER.read(...args);
      if (value.ok) value = { ok: true, bytes: new Uint8Array(value.bytes).toBase64() };
    } else if (method === "control") value = await env.CONTROL[args[0]](...args.slice(1));
    return Response.json({ value });
  },
};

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

  schemaVersion(version) {
    this.ctx.storage.sql.exec("UPDATE service SET schema_version = ?", version);
  }

  async snapshot() {
    const { storage } = this.ctx;
    const rows = (table) => storage.sql.exec(`SELECT * FROM ${table} ORDER BY rowid`).toArray();
    return {
      service: rows("service"),
      jobs: rows("jobs"),
      stops: rows("stops"),
      parts: rows("parts"),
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

const puts = [];
const gets = [];
let hold;
let phase;
let putMode;
let readFails;

async function pause(label) {
  if (hold?.label !== label) return;
  phase = label;
  const held = hold;
  while (hold === held) await scheduler.wait(5);
}

export class ResultControl extends WorkerEntrypoint {
  hold(label) {
    hold = { label };
    phase = null;
  }

  phase() {
    return phase ?? null;
  }

  release() {
    hold = undefined;
  }

  faults(mode, failRead = false) {
    putMode = mode;
    readFails = failRead;
  }

  calls() {
    return { puts: [...puts], gets: [...gets] };
  }
}

function wrappedBucket(bucket) {
  return {
    async put(key, bytes, options) {
      await pause("beforeWrite");
      puts.push(key);
      await pause("inFlight");
      if (putMode === "never") await scheduler.wait(40_000);
      if (putMode === "fail") throw new Error("test put failure");
      const stored = await bucket.put(key, bytes, options);
      await pause("afterWrite");
      if (putMode === "lost") throw new Error("test lost reply");
      return stored;
    },
    async get(key) {
      gets.push(key);
      if (readFails) throw new Error("test read failure");
      return bucket.get(key);
    },
  };
}

export class TestResultStore extends ResultStore {
  constructor(ctx, env) {
    super(ctx, { ...env, RESULTS: wrappedBucket(env.RESULTS) });
  }
}

export class TestResultReader extends ResultReader {
  constructor(ctx, env) {
    super(ctx, { ...env, RESULTS: wrappedBucket(env.RESULTS) });
  }
}
