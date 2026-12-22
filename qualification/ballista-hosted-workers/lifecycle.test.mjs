import assert from "node:assert/strict";
import { registerHooks } from "node:module";
import { test } from "node:test";
import { setImmediate } from "node:timers/promises";

const hooks = registerHooks({
  resolve(specifier, context, next) {
    if (specifier !== "cloudflare:workers") return next(specifier, context);
    return {
      shortCircuit: true,
      url:
        "data:text/javascript," +
        encodeURIComponent(
          "export class WorkerEntrypoint {}; export class DurableObject { constructor(ctx, env) { this.ctx = ctx; this.env = env; } }",
        ),
    };
  },
});
const { Door } = await import("./door.mjs");
hooks.deregister();

async function fixture({
  run,
  failWrites = false,
  failReads = false,
  recovering = false,
  running = true,
  destroyFault,
} = {}) {
  let state = run;
  let alarmAt = Date.now() + 300_000;
  const calls = [];
  const monitored = Promise.withResolvers();
  const container = {
    running,
    signal(signal) {
      calls.push(["signal", signal]);
    },
    monitor() {
      return monitored.promise;
    },
    async destroy() {
      calls.push(["destroy", state?.shutdown?.exitedBeforeDestroy]);
      if (calls.filter(([kind]) => kind === "destroy").length === 1) {
        if (destroyFault === "failure")
          throw new Error("injected destroy failure");
        if (destroyFault === "hang") return new Promise(() => {});
      }
      this.running = false;
      // Hosted monitor() resolves cleanly when destroy() stops the container.
      monitored.resolve();
    },
  };
  let initialized;
  let queued = Promise.resolve();
  const ctx = {
    container,
    storage: {
      get: async () => {
        if (failReads) throw new Error("injected SQLite read failure");
        return structuredClone(state);
      },
      async transaction(fn) {
        const work = queued.then(() =>
          fn({
            get: ctx.storage.get,
            put: async (_, next) => {
              if (failWrites) throw new Error("injected SQLite write failure");
              state = next;
            },
          }),
        );
        queued = work.catch(() => {});
        return work;
      },
      async setAlarm(at) {
        alarmAt = at;
        calls.push(["alarm", at]);
      },
      async deleteAlarm() {
        alarmAt = null;
      },
    },
    blockConcurrencyWhile(fn) {
      initialized = recovering ? fn() : Promise.resolve();
    },
  };
  const door = new Door(ctx, {});
  return {
    door,
    calls,
    container,
    initialized,
    state: () => state,
    alarm: () => alarmAt,
  };
}

async function grace(t) {
  await setImmediate();
  t.mock.timers.tick(6_000);
}

test("clean monitor settlement after destroy is a forced exit without a process code", async (t) => {
  t.mock.timers.enable({ apis: ["Date", "setTimeout"] });
  const f = await fixture({ run: { id: "one" } });
  const monitor = f.door.monitorExit(f.container);
  const work = f.door.shutdown("door");
  await grace(t);
  await work;
  await monitor;
  assert.deepEqual(f.calls, [
    ["signal", 15],
    ["destroy", false],
  ]);
  assert.equal(f.state().shutdown.exitedBeforeDestroy, false);
  assert.equal(f.state().exit.code, null);
  assert.equal(f.state().exit.forced, true);
});

test("alarm sends TERM and destroys even when every receipt write fails", async (t) => {
  t.mock.timers.enable({ apis: ["Date", "setTimeout"] });
  const f = await fixture({ run: { id: "one" }, failWrites: true });
  const work = f.door.alarm();
  await grace(t);
  await work;
  assert.deepEqual(f.calls, [
    ["signal", 15],
    ["destroy", undefined],
  ]);
  assert.equal(f.container.running, false);
  assert.equal(f.alarm(), null);
});

test("alarm during an ongoing shutdown schedules another wake before returning", async (t) => {
  t.mock.timers.enable({ apis: ["Date", "setTimeout"] });
  const f = await fixture({ run: { id: "one" } });
  const work = f.door.shutdown("door");
  await setImmediate();
  await f.door.alarm();
  assert.deepEqual(f.calls, [
    ["signal", 15],
    ["alarm", Date.now() + 6_000],
  ]);
  assert.ok(f.container.running);
  assert.ok(f.alarm() > Date.now());
  await grace(t);
  await work;
  assert.equal(f.container.running, false);
  assert.equal(f.alarm(), null);
});

test("new DO generation retires an unfinished claim and a still-running container", async (t) => {
  t.mock.timers.enable({ apis: ["Date", "setTimeout"] });
  const f = await fixture({
    run: { id: "one", startAt: 10, hardStopAt: Date.now() + 300_000 },
    recovering: true,
  });
  await grace(t);
  await f.initialized;
  assert.equal(f.container.running, false);
  assert.deepEqual(f.calls, [
    ["signal", 15],
    ["destroy", false],
  ]);
  const replay = await f.door.begin("one");
  assert.equal(replay.status, 503);
  assert.deepEqual((await replay.json()).answer, {
    ok: false,
    reason: "execution_interrupted",
  });
  assert.equal((await f.door.begin("two")).status, 409);
});

test("restart after a missed alarm retires the expired claim", async (t) => {
  t.mock.timers.enable({ apis: ["Date", "setTimeout"] });
  const f = await fixture({
    run: { id: "one", startAt: 10, hardStopAt: Date.now() - 1 },
    recovering: true,
  });
  await grace(t);
  await f.initialized;
  assert.equal(f.container.running, false);
  assert.deepEqual(f.calls, [
    ["signal", 15],
    ["destroy", false],
  ]);
  assert.deepEqual(f.state().answer, { ok: false, reason: "hard_stop" });
});

test("restart after durable force intent preserves forced exit without inventing a code", async () => {
  const f = await fixture({
    run: {
      id: "one",
      startAt: 10,
      hardStopAt: Date.now() + 300_000,
      shutdown: {
        by: "door",
        asked: true,
        termAt: 20,
        exitedBeforeDestroy: false,
        forceIntentAt: 6020,
      },
    },
    recovering: true,
    running: false,
  });
  await f.initialized;
  assert.deepEqual(f.calls, []);
  assert.equal(f.state().shutdown.exitedBeforeDestroy, false);
  assert.equal(f.state().exit.forced, true);
  assert.equal(f.state().exit.code, null);
});

test("recovery still stops a surviving container when storage reads fail", async (t) => {
  t.mock.timers.enable({ apis: ["Date", "setTimeout"] });
  const f = await fixture({ recovering: true, failReads: true });
  await grace(t);
  await f.initialized;
  assert.equal(f.container.running, false);
  assert.deepEqual(f.calls, [
    ["signal", 15],
    ["destroy", undefined],
  ]);
});

for (const fault of ["failure", "hang"]) {
  test(`destroy ${fault} rearms the alarm and the next destroy succeeds`, async (t) => {
    t.mock.timers.enable({ apis: ["Date", "setTimeout"] });
    const f = await fixture({ run: { id: "one" }, destroyFault: fault });
    const first = f.door.alarm();
    await grace(t);
    if (fault === "hang") {
      await setImmediate();
      t.mock.timers.tick(10_000);
    }
    await first;
    assert.equal(f.container.running, true);
    assert.ok(f.alarm() > Date.now());
    const retry = f.door.alarm();
    await grace(t);
    await retry;
    assert.equal(f.container.running, false);
    assert.equal(f.alarm(), null);
    assert.equal(f.calls.filter(([kind]) => kind === "destroy").length, 2);
    assert.equal(f.state().exit.forced, true);
    assert.equal(f.state().exit.code, null);
  });
}
