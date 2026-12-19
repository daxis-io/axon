// Regression for the bounded child helper. These cases use node itself as a stand-in child, need no native binary,
// and always run, so the cleanup guarantee is observable in every CI run.
import assert from "node:assert/strict";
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
