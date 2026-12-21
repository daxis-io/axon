// Regression for the bounded child helper. The real-child cases use node itself as a stand-in child, need no native
// binary, and always run. The mock cases inject a ChildProcess-shaped emitter through spawnFn, so they never touch a
// real process and cannot leak one.
import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { PassThrough } from "node:stream";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { randomUUID } from "node:crypto";
import { test } from "node:test";
import { pidAlive, startBoundedChild } from "../tools/bounded-child.mjs";

const node = process.execPath;
const alive = { ...process.env };
const acceptLine = line => line;

test("malformed startup output from a live child is cleaned up before the error surfaces", async t => {
  const child = startBoundedChild(t, node, ["-e",
    "console.log('not an address'); setInterval(() => {}, 1000);"], { env: alive });
  await assert.rejects(child.announce(line => {
    if (!/^127\.0\.0\.1:\d+$/.test(line)) throw new Error("malformed startup address");
    return line;
  }, 5_000), /malformed startup address; child stopped \(exited=true\)/);
  const outcome = await child.stop();
  assert.equal(outcome.exited, true);
  assert.equal(outcome.signal, "SIGTERM");
  assert.equal(pidAlive(child.pid), false, "the malformed child must not remain running");
});

test("a silent live child is stopped at the startup deadline", async t => {
  const child = startBoundedChild(t, node, ["-e", "setInterval(() => {}, 1000);"], { env: alive });
  const started = performance.now();
  await assert.rejects(child.announce(acceptLine, 300), /no startup line within 300 ms; child stopped/);
  assert.ok(performance.now() - started < 5_000, "the startup deadline must stay bounded");
  assert.equal(pidAlive(child.pid), false, "the silent child must not remain running");
});

test("a spawn ENOENT surfaces as its own error and reports no started process", async t => {
  const missing = join(tmpdir(), `absent-${randomUUID()}`);
  const child = startBoundedChild(t, missing, [], { env: alive });
  await assert.rejects(child.announce(acceptLine, 1_000), /spawn failed: ENOENT; child stopped/);
  assert.equal(child.spawnError()?.code, "ENOENT");
  assert.equal(child.exitStatus(), undefined, "a failed spawn must not report an exit");
  const outcome = await child.stop();
  assert.deepEqual(
    { started: outcome.started, exited: outcome.exited, error: outcome.error },
    { started: false, exited: true, error: "ENOENT" },
  );
});

test("a grandchild holding stdout open cannot hang the stop", async t => {
  const script = [
    "const { spawn } = require('node:child_process');",
    "spawn(process.execPath, ['-e', 'setTimeout(() => {}, 4000)'], { stdio: ['ignore', 'inherit', 'inherit'] });",
    "setInterval(() => {}, 1000);",
  ].join("\n");
  const child = startBoundedChild(t, node, ["-e", script], { env: alive });
  const started = performance.now();
  await assert.rejects(child.announce(acceptLine, 300));
  assert.ok(performance.now() - started < 3_000, `stop with an open pipe took ${performance.now() - started} ms`);
  assert.equal(pidAlive(child.pid), false);
});

test("a child that ignores SIGTERM is escalated to SIGKILL within budget", async t => {
  const child = startBoundedChild(t, node, ["-e",
    "process.on('SIGTERM', () => {}); console.log('ready'); setInterval(() => {}, 1000);"],
  { env: alive, graceMs: 300, killMs: 2_000 });
  assert.equal(await child.announce(acceptLine, 5_000), "ready");
  const outcome = await child.stop();
  assert.equal(outcome.escalated, true);
  assert.equal(outcome.exited, true);
  assert.equal(outcome.signal, "SIGKILL");
  assert.equal(pidAlive(child.pid), false);
});

test("stop is idempotent and returns the same confirmed outcome", async t => {
  const child = startBoundedChild(t, node, ["-e", "console.log('ready'); setInterval(() => {}, 1000);"], { env: alive });
  assert.equal(await child.announce(acceptLine, 5_000), "ready");
  const first = child.stop();
  const second = child.stop();
  assert.equal(first, second, "repeat stop calls must share one shutdown");
  const outcome = await first;
  assert.equal(outcome.exited, true);
  assert.equal(outcome.signal, "SIGTERM");
  assert.deepEqual(await child.stop(), outcome);
});

test("aborting the test lifecycle signal stops the child and releases its exit", async t => {
  const controller = new AbortController();
  const child = startBoundedChild(t, node, ["-e", "console.log('ready'); setInterval(() => {}, 1000);"],
    { env: alive, signal: controller.signal });
  assert.equal(await child.announce(acceptLine, 5_000), "ready");
  controller.abort();
  const status = await Promise.race([
    child.exited,
    new Promise(ok => setTimeout(() => ok("timed out"), 5_000).unref()),
  ]);
  assert.notEqual(status, "timed out", "an aborted test must not leave its child waiting");
  assert.equal(status.signal, "SIGTERM");
  assert.equal(pidAlive(child.pid), false);
});

test("exit observed before stop still releases both pipes without waiting for a descendant's EOF", async t => {
  // The direct child exits at once. Its descendant inherits stdout and stderr and holds them for a bounded 3 s.
  const script = [
    "const { spawn } = require('node:child_process');",
    "spawn(process.execPath, ['-e', 'setTimeout(() => {}, 3000)'], { stdio: ['ignore', 'inherit', 'inherit'] });",
    "process.exit(0);",
  ].join("\n");
  const child = startBoundedChild(t, node, ["-e", script], { env: alive });
  const exitStatus = await child.exited;
  assert.deepEqual(exitStatus, { code: 0, signal: null }, "the direct child must exit before stop is entered");
  const started = performance.now();
  const outcome = await child.stop();
  const elapsed = performance.now() - started;
  assert.equal(outcome.confirmed, true);
  assert.equal(outcome.exited, true);
  assert.equal(outcome.code, 0);
  assert.equal(outcome.escalated, false);
  assert.ok(elapsed < 1_000, `stop waited ${elapsed} ms for a descendant's pipe EOF`);
  assert.equal(child.child.stdout.destroyed, true, "stdout must be destroyed on an already-exited child");
  assert.equal(child.child.stderr.destroyed, true, "stderr must be destroyed on an already-exited child");
  assert.deepEqual(await child.stop(), outcome, "the repeat stop must return the same outcome");
});

// ---- injected ChildProcess mocks: no real process is spawned or signalled ----

// Stands in for ChildProcess. Its kill() is entirely scripted, and its pid is never signalled by the helper.
function mockChild(onKill) {
  const child = new EventEmitter();
  child.pid = 987654;
  child.stdout = new PassThrough();
  child.stderr = new PassThrough();
  child.stdin = new PassThrough();
  child.killed = [];
  child.kill = sig => {
    child.killed.push(sig);
    onKill(sig, child);
    return true;
  };
  return child;
}

// Records the teardown hooks the helper registers, so the test can run them and assert on their result.
function fakeTest() {
  const hooks = [];
  return { hooks, after: fn => hooks.push(fn), signal: undefined };
}

test("a post-spawn signal error is recorded without settling exit, and KILL still confirms the exit", async () => {
  const child = mockChild((sig, c) => {
    if (sig === "SIGTERM") process.nextTick(() => c.emit("error", new Error("kill EPERM (mock)")));
    if (sig === "SIGKILL") process.nextTick(() => c.emit("exit", null, "SIGKILL"));
  });
  const ft = fakeTest();
  const handle = startBoundedChild(ft, "unused", [], { env: {}, graceMs: 50, killMs: 500, spawnFn: () => child });
  const outcome = await handle.stop();
  assert.deepEqual(child.killed, ["SIGTERM", "SIGKILL"], "the error must not have settled exit before escalation");
  assert.equal(outcome.escalated, true);
  assert.equal(outcome.confirmed, true);
  assert.equal(outcome.signal, "SIGKILL");
  assert.ok(outcome.problems.some(p => p.includes("kill EPERM (mock)")), outcome.problems.join("; "));
  assert.equal(handle.exitStatus().signal, "SIGKILL");
  await ft.hooks[0](); // teardown passes once exit is confirmed
});

test("an exit that stays unconfirmed after SIGKILL fails startup cleanup and teardown explicitly", async () => {
  const child = mockChild(() => {}); // ignores TERM and KILL
  const ft = fakeTest();
  const handle = startBoundedChild(ft, "unused", [], { env: {}, graceMs: 30, killMs: 30, spawnFn: () => child });
  child.stdout.write("not an address\n");
  await assert.rejects(
    handle.announce(() => { throw new Error("malformed startup address"); }, 1_000),
    /malformed startup address; child NOT stopped: exit not confirmed; exit not confirmed after SIGKILL/,
  );
  assert.deepEqual(child.killed, ["SIGTERM", "SIGKILL"]);
  await assert.rejects(ft.hooks[0](), /exit not confirmed after SIGKILL/, "teardown must fail, not pass silently");
});

test("a post-spawn error while nothing exits fails teardown and does not report a confirmed exit", async () => {
  const child = mockChild((sig, c) => {
    process.nextTick(() => c.emit("error", new Error(`${sig} failed (mock)`)));
  });
  const ft = fakeTest();
  const handle = startBoundedChild(ft, "unused", [], { env: {}, graceMs: 30, killMs: 30, spawnFn: () => child });
  const outcome = await handle.stop();
  assert.equal(outcome.confirmed, false);
  assert.equal(outcome.exited, false);
  assert.ok(outcome.problems.some(p => p.includes("SIGKILL failed (mock)")), outcome.problems.join("; "));
  assert.equal(handle.exitStatus(), undefined, "a signal error must never produce an exit status");
  await assert.rejects(ft.hooks[0](), /exit not confirmed/);
});
