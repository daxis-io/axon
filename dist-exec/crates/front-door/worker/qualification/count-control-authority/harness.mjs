// Test-only Worker entry for the COUNT CONTROL authority. Never deployed and named by no config: the
// test boots it in place of src/count-control-entry.js under the checked-in wrangler.count-control.toml.
// The production class and entrypoints are used unchanged. Faults are injected only by wrapping the
// bucket binding and storage.sync() that this subclass hands to the production constructor.
import { DurableObject } from "cloudflare:workers";
import { controlConfig, CountControlAuthority as Production } from "../../src/count-control-authority.js";
export { CountControlCoordinator, CountControlDispatch, CountControlOperator, CountControlStop } from "../../src/count-control-entry.js";

let probe = null; // the live instance's probe, for the digest wrapper
const digest = crypto.subtle.digest.bind(crypto.subtle);
crypto.subtle.digest = async (...args) => {
  const out = await digest(...args);
  await probe?.at("digest", "");
  return out;
};

class Probe {
  log = [];
  trap = null;
  fault = null;
  paused = false;
  #release = null;

  constructor(ctx) { this.ctx = ctx; }

  arm(trap) { this.trap = { nth: 1, key: "", ...trap }; }
  release() { this.#release?.(); }

  // Pauses the nth matching operation until release(). One trap fires once.
  async at(op, key) {
    const trap = this.trap;
    if (!trap || trap.op !== op || !key.includes(trap.key) || --trap.nth > 0) return;
    this.trap = null;
    this.paused = true;
    await new Promise((resolve) => { this.#release = resolve; });
    this.paused = false;
  }

  faulty(kind, key) { return this.fault?.kind === kind && key.includes(this.fault.key ?? ""); }

  // Runs in the same turn as the production call, so `stopped` is the durable STOP at dispatch.
  record(op, key) {
    let stopped = null; // unreadable: a test broke the table on purpose
    try {
      stopped = this.ctx.storage.sql.exec("SELECT stopped FROM lifecycle WHERE id = 1").one().stopped;
    } catch {}
    this.log.push({ op, key, stopped });
  }

  bucket(real, network) {
    return {
      head: async (key) => {
        this.record("head", key);
        await this.at("head", key);
        if (this.faulty("head-fails", key)) throw new Error("injected head failure");
        if (this.faulty("head-hangs", key)) await new Promise(() => {});
        return real.head(key);
      },
      get: async (key) => {
        this.record("get", key);
        await this.at("get", key);
        if (this.faulty("get-fails", key)) throw new Error("injected get failure");
        const object = await real.get(key);
        if (object === null) return null;
        return {
          size: object.size, etag: object.etag, version: object.version, customMetadata: object.customMetadata,
          arrayBuffer: async () => {
            const bytes = await object.arrayBuffer();
            await this.at("body", key);
            return bytes;
          },
          body: object.body,
        };
      },
      put: async (key, bytes, options) => {
        this.record("put", key);
        if (this.faulty("in-network", key)) {
          await network.getByName("network").hold(key, bytes, options);
          await new Promise(() => {});
        }
        await this.at("sent", key);
        const stored = await real.put(key, bytes, options);
        await this.at("landed", key);
        if (this.faulty("ack-lost", key)) throw new Error("injected acknowledgement loss");
        return stored;
      },
      delete: async (key) => {
        this.record("delete", key);
        return real.delete(key);
      },
    };
  }
}

export class CountControlAuthority extends Production {
  #probe;

  constructor(ctx, env) {
    const own = new Probe(ctx);
    super(ctx, { ...env, CONTROL: own.bucket(env.CONTROL, env.NETWORK),
      ...(env.OUTPUT && { OUTPUT: own.bucket(env.OUTPUT, env.NETWORK) }) });
    this.#probe = own;
    probe = own;
    const sync = ctx.storage.sync.bind(ctx.storage);
    ctx.storage.sync = async () => {
      await sync();
      await own.at("sync", "");
    };
  }

  testArm(trap) { this.#probe.arm(trap); }
  testFault(fault) { this.#probe.fault = fault; }
  testRelease() { this.#probe.release(); }
  testPaused() { return this.#probe.paused; }
  testLog() { return this.#probe.log; }
  // Every row of every table this object owns, read directly from SQLite.
  testRows() {
    const sql = this.ctx.storage.sql;
    const tables = sql.exec("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT GLOB '_cf_*' ORDER BY name").toArray();
    return Object.fromEntries(tables.map(({ name }) => [name, sql.exec(`SELECT * FROM "${name}" ORDER BY rowid`).toArray()]));
  }
  testExec(query, ...args) { this.ctx.storage.sql.exec(query, ...args); }
  testAbort() { this.ctx.abort("injected restart"); }

  async spendDispatch(request) {
    const ack = super.spendDispatch(request);
    if (ack.ok) {
      await this.ctx.storage.sync();
      await this.#probe.at("spent", "");
    }
    return ack;
  }
}

// An R2 write that already left the authority. It outlives the authority instance that sent it.
export class Network extends DurableObject {
  #held = [];
  hold(...write) { this.#held.push(write); }
  held() { return this.#held.length; }
  async land() {
    const [key, bytes, options] = this.#held.shift();
    return (await this.env.CONTROL.put(key, bytes, options)) !== null;
  }
}

export default {
  async fetch(request, env) {
    const { target, method, args = [], name } = await request.json();
    if (target === "config") return Response.json(controlConfig({ ...env, ...args[0] })); // the production parser
    if (target === "network") return Response.json((await env.NETWORK.getByName("network")[method](...args)) ?? null);
    const stub = env.COUNT_CONTROL_AUTHORITY.getByName(name ?? env.COUNT_CONTROL_SCOPE);
    try {
      return Response.json((await stub[method](...args)) ?? null);
    } catch (error) {
      return Response.json({ threw: String(error) });
    }
  },
};
