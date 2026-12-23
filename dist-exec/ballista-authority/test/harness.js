import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { once } from "node:events";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";

export const NOW = 2_000_000_000_000;
export const OWNER = { tenant: "tenant", principal: "owner" };
export const START = { ...OWNER, key: "key", digest: "digest", duration: 60_000 };
export const CEILING = 40_602_400;
export const STOP = { requestId: "stop", name: "operator", reason: "maintenance" };
export const BOOT = { boot: "boot" };
export const deny = (error) => ({ ok: false, error });

export async function fixture(t, initialTime = NOW) {
  const root = process.env.AUTHORITY_SCRATCH || tmpdir();
  await mkdir(root, { recursive: true });
  const folder = await mkdtemp(join(root, "authority-"));
  let child;
  let sequence = 0;
  let pending = new Map();

  async function start(time = NOW) {
    pending = new Map();
    child = fork(new URL("./runtime.js", import.meta.url), [folder, String(time)], {
      detached: true,
      execArgv: [],
      serialization: "advanced",
      env: { ...process.env, DO_NOT_TRACK: "1", WRANGLER_SEND_METRICS: "false" },
    });
    const replies = pending;
    child.on("message", ({ id, value, error }) => {
      const reply = replies.get(id);
      if (!reply) return;
      replies.delete(id);
      if (error) reply.reject(new Error(error));
      else reply.resolve(value);
    });
    child.on("exit", () => {
      for (const { reject } of replies.values()) reject(new Error("runtime exited"));
    });
    await Promise.race([
      once(child, "message", { signal: AbortSignal.timeout(15_000) }),
      once(child, "exit").then(() => assert.fail("runtime exited before ready")),
    ]);
  }

  async function kill() {
    if (!child || child.exitCode !== null || child.signalCode !== null) return;
    const exit = once(child, "exit");
    process.kill(-child.pid, "SIGKILL");
    await exit;
  }

  t.after(async () => {
    await kill();
    await rm(folder, { recursive: true, force: true });
  });
  await start(initialTime);
  function call(method, ...args) {
    const id = ++sequence;
    const reply = Promise.withResolvers();
    pending.set(id, reply);
    child.send({ id, method, args });
    return reply.promise;
  }
  return {
    call, start, kill,
    request: (op, args = {}) => call("request", { protocol: 1, op, ...args }),
    snapshot: () => call("snapshot"),
    clock: (time) => call("clock", time),
    async paused(phase) {
      for (let i = 0; i < 300; i++) {
        if (await call("phase") === phase) return;
        await delay(10);
      }
      assert.fail(`operation never paused ${phase}`);
    },
  };
}

export async function refused(f, error, action, expectedChange = () => {}) {
  const before = await f.snapshot();
  assert.deepEqual(await action(), deny(error));
  expectedChange(before);
  assert.deepEqual(await f.snapshot(), before);
}

export async function open(f, allowance = 10 * CEILING, generation = 0) {
  assert.deepEqual(await f.request("open", { generation, allowance }), { ok: true, generation: generation + 1 });
}

export async function submit(f, args = {}) {
  const reply = await f.request("submit", { ...START, ...args });
  assert.equal(reply.ok, true, JSON.stringify(reply));
  assert.equal(reply.job.state, "Active");
  assert.equal(typeof reply.token, "string");
  return { ...BOOT, token: reply.token, job: reply.job.id };
}

export async function bind(f, attempt) {
  assert.deepEqual(await f.request("bind", attempt), { ok: true });
}

export function status(f, attempt) {
  return f.request("status", { ...OWNER, job: attempt.job });
}
