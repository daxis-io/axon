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

async function fixture({ run, failWrites = false, recovering = false } = {}) {
  let state = run;
  let alarmAt = Date.now() + 300_000;
  const calls = [];
  const monitored = Promise.withResolvers();
  const container = {
    running: true,
    signal(signal) {
      calls.push(["signal", signal]);
    },
    monitor() {
      return monitored.promise;
    },
    async destroy() {
      calls.push(["destroy", state?.shutdown?.exitedBeforeDestroy]);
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
      get: async () => structuredClone(state),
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
