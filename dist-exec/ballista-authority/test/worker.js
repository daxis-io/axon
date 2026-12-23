export { TestJobRunner, TestReconciler } from "./runner-worker.js";

import { WorkerEntrypoint } from "cloudflare:workers";
import { MAX_PART_BYTES, MAX_PARTS, ResultReader, storePart, withUpload } from "../src/results.js";
import { HARD_STOP_MS, POLL_MS, RUNNER_INSTANCE } from "../src/runner.js";
import { GuestGate, SCAN_BYTES } from "../src/gate.js";
import { BallistaJobAuthority, LIMITS, default as handler } from "../src/authority.js";

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/test-gate") {
      const headers = new Headers(request.headers);
      headers.delete("x-test-route");
      headers.delete("x-test-method");
      const target = request.headers.get("x-test-route");
      if (target === "disconnect") {
        const reply = await env.GATE.fetch("https://guest.internal/v1/scan-stream", {
          method: "POST", headers, body: new Uint8Array(await request.arrayBuffer()),
        });
        const reader = reply.body.getReader();
        const first = await reader.read();
        await reader.cancel();
        return Response.json({ status: reply.status, first: first.value.toBase64() });
      }
      const reply = await env.GATE.fetch("https://guest.internal" + target, {
        method: request.headers.get("x-test-method"), headers,
        body: request.body ? new Uint8Array(await request.arrayBuffer()) : undefined,
      });
      await pause("gateReply");
      return reply;
    }
    if (url.pathname !== "/test-results") return handler.fetch();
    const { method, args } = await request.json();
    let value;
    if (method === "put") value = await env.STORE.put(...args.slice(0, -1), Uint8Array.fromBase64(args.at(-1)));
    else if (method === "publish") value = await env.STORE.publish(...args);
    else if (method === "describe") value = await env.READER.describe(...args);
    else if (method === "read") {
      value = await env.READER.read(...args);
      if (value.ok) value = { ok: true, bytes: new Uint8Array(value.bytes).toBase64() };
    } else if (method === "control") value = await env.CONTROL[args[0]](...args.slice(1));
    else if (method === "stopStatus") {
      const reply = await env.STOP_STATUS.fetch(args[0], { method: args[1] });
      value = { status: reply.status, root: reply.headers.get("x-axon-stop-root-v1"), cache: reply.headers.get("cache-control") };
    } else if (method === "roleProperty") {
      try {
        await env[args[0]][args[1]];
        value = { denied: false };
      } catch {
        value = { denied: true };
      }
    } else if (method === "role") {
      try {
        value = { result: await env[args[0]][args[1]](...args.slice(2)) };
      } catch {
        value = { denied: true };
      }
    }
    return Response.json({ value });
  },
};

export class TestAuthority extends BallistaJobAuthority {
  #time;
  #hold;
  #phase;
  #syncCount = 0;
  #lose;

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
    await this.#pause(input?.op, "before", input?.token);
    const result = await super.request(input);
    await this.#pause(input?.op, "after", input?.token);
    if (this.#lose === input?.op && this.#lose !== undefined) {
      this.#lose = undefined;
      throw new Error("fake lost authority reply");
    }
    return result;
  }

  async alarm() {
    await this.#pause("alarm", "before");
    await super.alarm();
    await this.#pause("alarm", "after");
  }

  async #pause(op, phase, token) {
    if (op !== this.#hold?.op || phase !== this.#hold?.phase || (this.#hold.tokenOnly && !token)) return;
    this.#phase = phase;
    await Promise.race([this.#hold.promise, scheduler.wait(30_000)]);
  }

  hold(op, phase, tokenOnly = false) {
    const { promise, resolve } = Promise.withResolvers();
    this.#phase = undefined;
    this.#hold = { op, phase, promise, resolve, tokenOnly };
  }

  loseNext(op) { this.#lose = op; }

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
      runnerFence: rows("runner_fence"),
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
const scans = [];
const metadata = [];
let tableReads = 0;
let cancelled = 0;
let scanMode;
let tableConfig;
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
  configureTables(config) { tableConfig = config; }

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

  scanMode(mode) { scanMode = mode; }

  priceLimits() { return { ...LIMITS, MAX_PART_BYTES, MAX_PARTS, SCAN_BYTES, HARD_STOP_MS, POLL_MS, RUNNER_INSTANCE }; }

  calls() {
    return { puts: [...puts], gets: [...gets], scans: [...scans], metadata: [...metadata], tableReads, cancelled };
  }
}

function wrappedBucket(bucket) {
  return {
    async put(key, bytes, options) {
      await pause("beforeWrite");
      puts.push(key);
      if (puts.length <= 2) await pause("firstTwoUploads");
      await pause("inFlight");
      if (putMode === "never") await scheduler.wait(40_000);
      if (putMode === "hung") await scheduler.wait(120_000);
      if (putMode === "fail") throw new Error("test put failure");
      const stored = await bucket.put(key, bytes, options);
      await pause("afterWrite");
      if (putMode === "lost") throw new Error("test lost reply");
      return stored;
    },
    async get(key) {
      gets.push(key);
      await pause("resultRead");
      if (readFails) throw new Error("test read failure");
      return bucket.get(key);
    },
  };
}

export class TestResultStore extends WorkerEntrypoint {
  put(job, token, boot, number, sha256, bytes) {
    const env = { ...this.env, RESULTS: wrappedBucket(this.env.RESULTS) };
    return withUpload((track) => storePart(env, { job, token, boot }, number, sha256, bytes, track));
  }

  publish(job, token, boot, count, totalBytes) {
    return this.env.AUTHORITY.getByName("authority").request({ protocol: 1, op: "publish", job, token, boot, count, totalBytes });
  }
}

export class TestResultReader extends ResultReader {
  constructor(ctx, env) {
    super(ctx, { ...env, RESULTS: wrappedBucket(env.RESULTS) });
  }
}

export class TestGuestGate extends GuestGate {
  constructor(ctx, env) {
    super(ctx, { ...env, ...tableConfig, RESULTS: wrappedBucket(env.RESULTS), METADATA: {
      get(key, opts) {
        metadata.push("get");
        return env.METADATA.get(key, opts);
      },
      list(opts) {
        metadata.push("list");
        return env.METADATA.list(opts);
      },
    } });
  }
}

export class FakeScan extends WorkerEntrypoint {
  async fetch(request) {
    const bytes = new Uint8Array(await request.arrayBuffer());
    const scan = {
      bytes: bytes.toBase64(), headers: Object.fromEntries(request.headers), checks: 0,
    };
    scans.push(scan);
    if (scanMode === "lost") throw new Error("private transport failure");
    const maxChecks = Number(this.env.MAX_STOP_CHECKS_PER_SCAN);
    const interval = Number(this.env.STOP_CHECK_INTERVAL_MS);
    const check = async () => {
      if (scan.checks >= maxChecks) return 503;
      scan.checks++;
      return (await this.env.STOP_STATUS.fetch("https://stop.internal/v1/status")).status;
    };
    let status = await check();
    if (status === 204) status = await check();
    if (status !== 204) return new Response(null, { status });
    const length = ["timed", "checkLimit"].includes(scanMode) ? Number(this.env.MAX_TABLE_GETS_PER_SCAN) : 2;
    const step = scanMode === "timed" ? 120_000 / length : interval;
    let last = -interval;
    for (let read = 0; read < length; read++) {
      const now = read * step;
      if (now - last >= interval) {
        last = now;
        status = await check();
        if (status !== 204) return new Response(null, { status });
      }
      tableReads++;
      if (read === 0) await pause("scan");
    }
    status = await check();
    if (status !== 204) return new Response(null, { status });
    if (scanMode === "stream") {
      return new Response(new ReadableStream({
        start(controller) { controller.enqueue(bytes); },
        cancel() { cancelled++; },
      }));
    }
    return new Response(bytes, {
      status: scanMode === "busy" ? 503 : 207,
      headers: { "content-type": "application/x-test-scan", "x-hidden": this.env.LEAF_SHARED_SECRET },
    });
  }
}
export { Operator, Runner, StopStatus } from "../src/gate.js";
