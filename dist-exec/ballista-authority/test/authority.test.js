import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { once } from "node:events";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { test } from "node:test";

const NOW = 2_000_000_000_000;
const OWNER = { tenant: "tenant", principal: "owner" };
const START = { ...OWNER, key: "key", digest: "digest", duration: 60_000 };
const CEILING = 50_000;
const STOP = { requestId: "stop", name: "operator", reason: "maintenance" };
const BOOT = { boot: "boot" };
const deny = (error) => ({ ok: false, error });

async function fixture(t, initialTime = NOW) {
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

async function refused(f, error, action, expectedChange = () => {}) {
  const before = await f.snapshot();
  assert.deepEqual(await action(), deny(error));
  expectedChange(before);
  assert.deepEqual(await f.snapshot(), before);
}

async function open(f, allowance = 10 * CEILING, generation = 0) {
  assert.deepEqual(await f.request("open", { generation, allowance }), { ok: true, generation: generation + 1 });
}

async function submit(f, args = {}) {
  const reply = await f.request("submit", { ...START, ...args });
  assert.equal(reply.ok, true, JSON.stringify(reply));
  assert.equal(reply.job.state, "Active");
  assert.equal(typeof reply.token, "string");
  return { ...BOOT, token: reply.token, job: reply.job.id };
}

async function bind(f, attempt) {
  assert.deepEqual(await f.request("bind", attempt), { ok: true });
}

function status(f, attempt) {
  return f.request("status", { ...OWNER, job: attempt.job });
}

test("empty authority is closed and protocol is private", { timeout: 30_000 }, async (t) => {
  const f = await fixture(t);
  assert.equal(await f.call("http"), 404);
  await refused(f, "stopped", () => f.request("submit", START));
  for (const input of [null, [], {}, { protocol: 2, op: "submit", ...START },
    { protocol: 1, op: "constructor" }, { protocol: 1, op: "submit", ...START, extra: true }]) {
    await refused(f, "invalid_request", () => f.call("request", input));
  }
  assert.equal((await f.snapshot()).service[0].allowance, 0);
});

function oneReservation(before, reply, input) {
  const { job, token } = reply;
  return {
    ...before,
    service: [{ ...before.service[0], reserved: CEILING }],
    jobs: [{
      id: job.id, tenant: input.tenant, principal: input.principal,
      client_key: input.key, digest: input.digest, state: "Active", reason: null,
      token, boot: null, start_by: NOW + 30_000, deadline: NOW + input.duration,
      lifetime_end: NOW + input.duration + 120_000, ceiling: CEILING,
      limits: JSON.stringify({ metadata: 100, scan: 1000, upload: 1000 }),
      counts: "{}", result: null, container_stopped: 0,
    }],
    alarm: NOW + 30_000,
  };
}

test("twenty identical submissions reserve once", async (t) => {
  const f = await fixture(t);
  await open(f);
  const before = await f.snapshot();
  const replies = await Promise.all(Array.from({ length: 20 }, () => f.request("submit", START)));
  const launched = replies.filter((reply) => typeof reply.token === "string");
  assert.equal(launched.length, 1);
  for (const reply of replies) assert.deepEqual(reply.job, replies[0].job);
  assert.deepEqual(await f.snapshot(), oneReservation(before, launched[0], START));
  await refused(f, "key_conflict", () => f.request("submit", { ...START, digest: "different" }));
  await f.request("stop", STOP);
  const replay = await f.request("submit", START);
  assert.equal(replay.job.state, "Stopped");
  assert.equal(Object.hasOwn(replay, "token"), false);
});

test("one key with concurrent conflicting digests chooses one winner", async (t) => {
  const f = await fixture(t);
  await open(f);
  const before = await f.snapshot();
  const requests = Array.from({ length: 20 }, (_, i) => ({ ...START, digest: "digest" + i % 2 }));
  const replies = await Promise.all(requests.map((input) => f.request("submit", input)));
  const launches = replies.filter((reply) => reply.token);
  assert.equal(launches.length, 1);
  const winner = launches[0];
  const input = requests[replies.indexOf(winner)];
  for (const [i, reply] of replies.entries()) {
    if (reply === winner) continue;
    assert.deepEqual(reply, requests[i].digest === input.digest
      ? { ok: true, job: winner.job }
      : deny("key_conflict"));
  }
  assert.deepEqual(await f.snapshot(), oneReservation(before, winner, input));
});

test("single slot admits one of twenty different submissions", async (t) => {
  const f = await fixture(t);
  await open(f);
  const before = await f.snapshot();
  const requests = Array.from({ length: 20 }, (_, i) => ({ ...START, key: "key" + i }));
  const replies = await Promise.all(requests.map((input) => f.request("submit", input)));
  const accepted = replies.filter((reply) => reply.ok);
  assert.equal(accepted.length, 1);
  for (const reply of replies.filter((reply) => !reply.ok)) assert.deepEqual(reply, deny("busy"));
  assert.deepEqual(await f.snapshot(), oneReservation(before, accepted[0], requests[replies.indexOf(accepted[0])]));
  await refused(f, "busy", () => f.request("submit", { ...START, key: "extra" }));
});

test("allowance boundaries and generation fence", async (t) => {
  const f = await fixture(t);
  await open(f, CEILING - 1);
  await refused(f, "allowance_exhausted", () => f.request("submit", START));
  await refused(f, "stale_generation", () => f.request("open", { generation: 0, allowance: CEILING }));
  await open(f, CEILING, 1);
  const first = await submit(f);
  await f.request("confirmStopped", { job: first.job });
  await refused(f, "allowance_below_reserved", () => f.request("open", { generation: 2, allowance: CEILING - 1 }));
  await refused(f, "allowance_exhausted", () => f.request("submit", { ...START, key: "extra" }));
  await open(f, 3 * CEILING + 1, 2);
  const under = await submit(f, { key: "extra" });
  assert.equal((await f.snapshot()).service[0].reserved, 2 * CEILING);
  await f.request("confirmStopped", { job: under.job });
  await open(f, 3 * CEILING, 3);
  await submit(f, { key: "exact" });
  assert.equal((await f.snapshot()).service[0].reserved, 3 * CEILING);
});

test("only the attempt token, first boot and actual owner can act", async (t) => {
  const f = await fixture(t);
  await open(f);
  const a = await submit(f);
  await refused(f, "stale_attempt", () => f.request("bind", { ...a, token: "old" }));
  await refused(f, "stale_attempt", () => f.request("publish", { ...a, result: "ref" }));
  await refused(f, "stale_attempt", () => f.request("fail", { ...a, reason: "launch_failed" }));
  await bind(f, a);
  const rows = await f.snapshot();
  await bind(f, a);
  assert.deepEqual(await f.snapshot(), rows);
  await refused(f, "boot_conflict", () => f.request("bind", { ...a, boot: "second" }));
  await refused(f, "stale_attempt", () => f.request("debit", { ...a, boot: "wrong", kind: "scan", units: 1 }));
  await refused(f, "stale_attempt", () => f.request("fail", { job: a.job, token: a.token, reason: "job_failed" }));
  for (const owner of [{ ...OWNER, tenant: "other" }, { ...OWNER, principal: "other" }]) {
    for (const op of ["cancel", "status"]) {
      await refused(f, "not_found", () => f.request(op, { ...owner, job: a.job }));
    }
    await refused(f, "busy", () => f.request("submit", { ...START, ...owner, digest: "different" }));
  }
  assert.equal(Object.hasOwn((await status(f, a)).job, "token"), false);
  const cancelled = await f.request("cancel", { ...OWNER, job: a.job });
  assert.equal(cancelled.job.state, "Cancelled");
  await refused(f, "not_active", () => f.request("bind", a));
  await refused(f, "not_active", () => f.request("debit", { ...a, kind: "scan", units: 1 }));
  await refused(f, "not_active", () => f.request("publish", { ...a, result: "ref" }));
  await f.request("confirmStopped", { job: a.job });
  const next = await submit(f, { principal: "other" });
  assert.notEqual(next.job, a.job);
  assert.equal((await f.request("confirmStopped", { job: next.job })).ok, true);
  assert.equal((await f.request("status", { tenant: OWNER.tenant, principal: "other", job: next.job })).job.reason,
    "container_stopped");
});

test("debits charge the actual units against each kind's exact limit", async (t) => {
  const f = await fixture(t);
  await open(f);
  const limits = { metadata: 5, scan: 7, upload: 9 };
  for (const [kind, limit] of Object.entries(limits)) {
    const a = await submit(f, { key: kind, limits });
    await bind(f, a);
    const debit = (units) => f.request("debit", { ...a, kind, units });
    const row = (snapshot) => snapshot.jobs.find(({ id }) => id === a.job);
    for (const amount of [0, -1, 1.5, NaN, "2", 2 ** 53]) {
      await refused(f, "invalid_request", () => debit(amount));
    }
    assert.deepEqual(await debit(limit - 3), { ok: true });
    assert.deepEqual(await debit(2), { ok: true });
    assert.deepEqual(JSON.parse(row(await f.snapshot()).counts), { [kind]: limit - 1 });
    assert.deepEqual(await debit(1), { ok: true });
    assert.deepEqual(JSON.parse(row(await f.snapshot()).counts), { [kind]: limit });
    await refused(f, "limit_reached", () => debit(1), (before) => {
      Object.assign(row(before), { state: "Failed", reason: "limit_reached" });
      before.alarm = row(before).lifetime_end;
    });
    await refused(f, "not_active", () => debit(1));
    await f.request("confirmStopped", { job: a.job });
  }
  assert.equal((await f.snapshot()).service[0].reserved, 3 * CEILING);
});

test("submit refuses a supplied ceiling and always reserves the fixed amount", async (t) => {
  const f = await fixture(t);
  await open(f);
  for (const args of [{ ceiling: 1 }, { ceiling: CEILING }, { duration: 900_001 }, { limits: { scan: 1001 } }]) {
    await refused(f, "invalid_request", () => f.request("submit", { ...START, ...args }));
  }
  await submit(f, { limits: { upload: 0 } });
  assert.equal((await f.snapshot()).service[0].reserved, CEILING);
});

test("STOP replays refuse superseded IDs and conflicting operator details", async (t) => {
  const f = await fixture(t);
  await open(f);
  assert.deepEqual(await f.request("stop", STOP), { ok: true, generation: 2 });
  for (const args of [{ name: "other" }, { reason: "other" }]) {
    await refused(f, "stop_conflict", () => f.request("stop", { ...STOP, ...args }));
  }
  const stopped = await f.snapshot();
  assert.deepEqual(await f.request("stop", STOP), { ok: true, generation: 2 });
  assert.deepEqual(await f.snapshot(), stopped);
  await open(f, 10 * CEILING, 2);
  await refused(f, "stop_superseded", () => f.request("stop", STOP));
  await f.request("stop", { ...STOP, requestId: "second" });
  await refused(f, "stop_superseded", () => f.request("stop", STOP));
});

test("a production-synced reply survives immediate SIGKILL", async (t) => {
  const f = await fixture(t);
  await open(f);
  const a = await submit(f);
  await f.kill();
  await f.start();
  assert.equal((await status(f, a)).job.state, "Active");
  const replay = await f.request("submit", START);
  assert.equal(replay.job.id, a.job);
  assert.equal(Object.hasOwn(replay, "token"), false);
  assert.equal((await f.snapshot()).service[0].reserved, CEILING);
  assert.equal(await f.call("syncCount"), 2);
});

test("overview recovers the open generation and an unconfirmed job without tokens", async (t) => {
  const f = await fixture(t);
  const overview = () => f.request("overview");
  assert.deepEqual(await overview(), {
    ok: true, generation: 0, stopped: true, allowance: 0, reserved: 0, unconfirmedJobs: [],
  });
  await open(f);
  const a = await submit(f);
  await f.kill();
  await f.start();
  const before = await f.snapshot();
  assert.deepEqual(await overview(), {
    ok: true, generation: 1, stopped: false, allowance: 10 * CEILING,
    reserved: CEILING, unconfirmedJobs: [a.job],
  });
  assert.deepEqual(await f.snapshot(), before);
  await f.request("confirmStopped", { job: a.job });
  assert.deepEqual((await overview()).unconfirmedJobs, []);
});

test("STOP blocks new submissions and beats a held publish", async (t) => {
  const f = await fixture(t);
  await open(f);
  const a = await submit(f);
  await bind(f, a);
  await f.call("hold", "publish", "before");
  const publishing = f.request("publish", { ...a, result: "ref" });
  await f.paused("before");
  assert.deepEqual(await f.request("stop", STOP), { ok: true, generation: 2 });
  const stopped = await f.snapshot();
  await f.call("release");
  assert.deepEqual(await publishing, deny("not_active"));
  assert.deepEqual(await f.snapshot(), stopped);
  await refused(f, "not_active", () => f.request("bind", a));
  await refused(f, "not_active", () => f.request("debit", { ...a, kind: "scan", units: 1 }));
  await refused(f, "stopped", () => f.request("submit", { ...START, key: "new" }));
  await f.request("confirmStopped", { job: a.job });
  await refused(f, "stopped", () => f.request("submit", { ...START, key: "new" }));
  await open(f, 10 * CEILING, 2);
  const reopened = await f.snapshot();
  assert.deepEqual(await f.request("stop", STOP), deny("stop_superseded"));
  assert.deepEqual(await f.snapshot(), reopened);
});

test("first publication wins, survives STOP and rejects a conflicting reference", async (t) => {
  const f = await fixture(t);
  await open(f);
  const a = await submit(f);
  await bind(f, a);
  await refused(f, "invalid_request", () => f.request("publish", { ...a, result: "é".repeat(513) }));
  const result = "é".repeat(512);
  await f.call("hold", "publish", "after");
  const published = f.request("publish", { ...a, result });
  await f.paused("after");
  await f.request("stop", STOP);
  await f.call("release");
  const reply = await published;
  assert.deepEqual(reply, { ok: true, result });
  const outcome = await status(f, a);
  assert.equal(outcome.job.state, "Published");
  assert.equal(outcome.job.result, result);
  const rows = await f.snapshot();
  assert.deepEqual(await f.request("publish", { ...a, result }), reply);
  assert.deepEqual(await f.request("cancel", { ...OWNER, job: a.job }), outcome);
  assert.deepEqual(await f.snapshot(), rows);
  await refused(f, "result_conflict", () => f.request("publish", { ...a, result: "conflict" }));
  await refused(f, "stale_attempt", () => f.request("publish", { ...a, result, boot: "other" }));
  await f.request("confirmStopped", { job: a.job });
  assert.deepEqual(await f.request("publish", { ...a, result }), reply);
});

test("publication before the deadline survives expiry", async (t) => {
  const f = await fixture(t);
  await open(f);
  const a = await submit(f);
  await bind(f, a);
  await f.clock(NOW + START.duration - 1);
  await f.call("hold", "publish", "after");
  const published = f.request("publish", { ...a, result: "ref" });
  await f.paused("after");
  await f.clock(NOW + START.duration);
  await f.call("alarm");
  await f.call("release");
  assert.deepEqual(await published, { ok: true, result: "ref" });
  assert.equal((await status(f, a)).job.result, "ref");
});

test("deadline at and above cutoff wins without an alarm", async (t) => {
  const f = await fixture(t);
  await open(f);
  const a = await submit(f);
  await bind(f, a);
  await f.call("timer", null);
  await f.call("hold", "publish", "before");
  const publishing = f.request("publish", { ...a, result: "ref" });
  await f.paused("before");
  const before = await f.snapshot();
  await f.clock(NOW + START.duration);
  await f.call("release");
  assert.deepEqual(await publishing, deny("not_active"));
  assert.deepEqual(await f.snapshot(), {
    ...before,
    jobs: [{ ...before.jobs[0], state: "Expired", reason: "deadline" }],
    alarm: before.jobs[0].lifetime_end,
  });
  await f.clock(NOW + START.duration + 1);
  await refused(f, "not_active", () => f.request("publish", { ...a, result: "ref" }));
  await refused(f, "not_active", () => f.request("bind", a));
  await refused(f, "not_active", () => f.request("debit", { ...a, kind: "scan", units: 1 }));
});

test("lost launches expire and confirmations restore service repeatedly", async (t) => {
  const f = await fixture(t);
  await open(f);
  for (let i = 0; i < 2; i++) {
    const now = NOW + i * 40_000;
    await f.clock(now);
    const a = await submit(f, { key: String(i) });
    await f.kill();
    await f.start(now + 30_000);
    const expiredLaunch = await status(f, a);
    assert.equal(expiredLaunch.job.reason, "launch_timeout");
    assert.equal(expiredLaunch.job.slotHeld, true);
    await refused(f, "not_active", () => f.request("bind", a));
    assert.deepEqual(await f.request("confirmStopped", { job: a.job }), { ok: true });
    const confirmed = await f.snapshot();
    assert.deepEqual(await f.request("confirmStopped", { job: a.job }), { ok: true });
    assert.deepEqual(await f.snapshot(), confirmed);
    assert.equal((await status(f, a)).job.slotHeld, false);
  }
  await submit(f, { key: "third" });
});

test("two unconfirmed jobs block successors after their slots reopen", async (t) => {
  const f = await fixture(t);
  await open(f);
  const first = await submit(f);
  const lifetime = START.duration + 120_000;
  await f.clock(NOW + lifetime - 1);
  assert.equal((await status(f, first)).job.slotHeld, true);
  await refused(f, "busy", () => f.request("submit", { ...START, key: "second" }));
  await f.clock(NOW + lifetime);
  assert.equal((await status(f, first)).job.slotHeld, false);
  const second = await submit(f, { key: "second" });
  await f.clock(NOW);
  assert.equal((await status(f, first)).job.slotHeld, false);
  assert.equal((await status(f, second)).job.slotHeld, true);
  await f.clock(NOW + 2 * lifetime);
  assert.equal((await status(f, second)).job.slotHeld, false);
  await refused(f, "unconfirmed_limit", () => f.request("submit", { ...START, key: "third" }));
  await refused(f, "not_found", () => f.request("confirmStopped", { job: "missing" }));
  await f.request("confirmStopped", { job: first.job });
  await submit(f, { key: "third" });
  assert.equal((await f.snapshot()).jobs.filter((job) => !job.container_stopped).length, 2);
});

test("missing, repeated and late alarms and clock jumps preserve terminal states", async (t) => {
  const f = await fixture(t);
  await open(f);
  const a = await submit(f, { duration: 30_000 });
  await f.call("timer", null);
  await f.call("alarm");
  assert.equal((await f.snapshot()).alarm, NOW + 30_000);
  await f.clock(NOW + 200_000);
  await f.call("alarm");
  const expired = await f.snapshot();
  assert.equal(expired.jobs[0].state, "Expired");
  assert.equal(expired.alarm, null);
  await f.call("alarm");
  assert.deepEqual(await f.snapshot(), expired);
  await f.clock(NOW - 60_000);
  await refused(f, "not_active", () => f.request("bind", a));
  assert.equal((await status(f, a)).job.state, "Expired");
});

test("hard restart across deadline and lifetime needs no alarm", async (t) => {
  const f = await fixture(t);
  await open(f);
  const a = await submit(f);
  await bind(f, a);
  await f.kill();
  await f.start(NOW + START.duration);
  assert.equal((await status(f, a)).job.state, "Expired");
  assert.equal((await status(f, a)).job.slotHeld, true);
  await f.kill();
  await f.start(NOW + START.duration + 120_000);
  assert.equal((await status(f, a)).job.slotHeld, false);
  await submit(f, { key: "successor" });
});

test("fail uses the fixed reason and cannot change a finished job", async (t) => {
  const f = await fixture(t);
  await open(f);
  const a = await submit(f);
  const fail = { job: a.job, token: a.token, reason: "launch_failed" };
  await refused(f, "invalid_request", () => f.request("fail", { ...fail, reason: "other" }));
  assert.deepEqual(await f.request("fail", fail), { ok: true });
  assert.equal((await status(f, a)).job.reason, "launch_failed");
  await refused(f, "not_active", () => f.request("fail", fail));
  await f.request("confirmStopped", { job: a.job });
  const b = await submit(f, { key: "bound" });
  await bind(f, b);
  assert.deepEqual(await f.request("fail", { ...b, reason: "job_failed" }), { ok: true });
  assert.equal((await status(f, b)).job.reason, "job_failed");
});

async function prepare(f, op) {
  if (op === "open") return { generation: 0, allowance: 10 * CEILING };
  await open(f);
  if (op === "submit") return START;
  const a = await submit(f);
  if (op === "bind") return a;
  if (op === "stop") return STOP;
  if (op === "confirmStopped") return { job: a.job };
  if (op === "cancel" || op === "status") {
    if (op === "status") await f.clock(NOW + 30_000);
    return { ...OWNER, job: a.job };
  }
  await bind(f, a);
  if (op === "debit") return { ...a, kind: "scan", units: 1 };
  if (op === "publish") return { ...a, result: "ref" };
  if (op === "fail") return { ...a, reason: "runner_failed" };
  assert.equal(op, "alarm");
  await f.clock(NOW + START.duration);
  return null;
}

const crashOps = ["submit", "bind", "debit", "publish", "stop", "open", "confirmStopped", "alarm"];

for (const op of crashOps) {
  for (const phase of ["before", "after"]) {
    test(`SIGKILL ${phase} ${op} commit with lost reply`, async (t) => {
      const f = await fixture(t);
      const args = await prepare(f, op);
      const before = await f.snapshot();
      const invoke = () => op === "alarm" ? f.call("alarm") : f.request(op, args);
      await f.call("hold", op, phase);
      const lost = assert.rejects(invoke(), /runtime exited/);
      await f.paused(phase);
      const atKill = await f.snapshot();
      if (phase === "before") assert.deepEqual(atKill, before);
      else assert.notDeepEqual(atKill, before);
      await f.kill();
      await lost;
      await f.start(op === "alarm" ? NOW + START.duration : NOW);
      assert.deepEqual(await f.snapshot(), atKill);
      const committed = phase === "after";
      if (op === "open" && committed) {
        await refused(f, "stale_generation", invoke);
      } else {
        const reply = await invoke();
        if (op !== "alarm") assert.equal(reply.ok, true);
        if (op === "submit") assert.equal(Object.hasOwn(reply, "token"), !committed);
      }
      const rows = await f.snapshot();
      if (committed && op !== "debit") assert.deepEqual(rows, atKill);
      switch (op) {
        case "submit":
          assert.equal(rows.jobs.length, 1);
          assert.equal(rows.service[0].reserved, CEILING);
          assert.equal(rows.alarm, NOW + 30_000);
          break;
        case "bind":
          assert.equal(rows.jobs[0].boot, BOOT.boot);
          assert.equal(rows.alarm, NOW + START.duration);
          break;
        case "debit":
          assert.deepEqual(JSON.parse(rows.jobs[0].counts), { scan: committed ? 2 : 1 });
          break;
        case "publish":
          assert.equal(rows.jobs[0].state, "Published");
          assert.equal(rows.jobs[0].result, "ref");
          break;
        case "stop":
          assert.equal(rows.service[0].generation, 2);
          assert.equal(rows.service[0].stopped, 1);
          assert.equal(rows.jobs[0].state, "Stopped");
          assert.equal(rows.stops.length, 1);
          break;
        case "open":
          assert.equal(rows.service[0].generation, 1);
          assert.equal(rows.service[0].allowance, 10 * CEILING);
          break;
        case "confirmStopped":
          assert.equal(rows.jobs[0].container_stopped, 1);
          assert.equal(rows.jobs[0].state, "Failed");
          assert.equal(rows.alarm, null);
          break;
        case "alarm":
          assert.equal(rows.jobs[0].state, "Expired");
          assert.equal(rows.alarm, NOW + START.duration + 120_000);
          break;
      }
    });
  }
}

for (const phase of ["before", "after"]) {
  test(`abort ${phase} submit commit drops the paused reply`, async (t) => {
    const f = await fixture(t);
    await open(f);
    await f.call("hold", "submit", phase);
    const lost = assert.rejects(f.request("submit", START));
    await f.paused(phase);
    await assert.rejects(f.call("abort"));
    await lost;
    await f.call("reconnect");
    const rows = await f.snapshot();
    assert.equal(rows.jobs.length, phase === "before" ? 0 : 1);
    const retry = await f.request("submit", START);
    assert.equal(Object.hasOwn(retry, "token"), phase === "before");
    assert.equal((await f.snapshot()).service[0].reserved, CEILING);
  });
}

for (const op of [...crashOps, "fail", "cancel", "status"]) {
  test(`transaction rollback preserves every row and alarm for ${op}`, async (t) => {
    const f = await fixture(t);
    const args = await prepare(f, op);
    const before = await f.snapshot();
    const rolledBack = await f.call("rollback", op === "alarm" ? null : { protocol: 1, op, ...args });
    assert.deepEqual(rolledBack, before);
    if (op === "alarm") {
      assert.deepEqual(await f.snapshot(), { ...before, alarm: NOW + START.duration + 1000 });
    } else {
      assert.deepEqual(await f.snapshot(), before);
    }
  });
}

test("a real alarm due during hard downtime fires after restart", async (t) => {
  const f = await fixture(t);
  await open(f);
  const a = await submit(f);
  await bind(f, a);
  const due = Date.now() + 1500;
  await f.call("timer", due);
  await f.kill();
  await delay(Math.max(0, due - Date.now()) + 20);
  await f.start(NOW + START.duration);
  for (let i = 0; i < 200; i++) {
    if ((await f.snapshot()).jobs[0].state === "Expired") return;
    await delay(20);
  }
  assert.fail("persisted alarm did not fire");
});

for (const phase of ["before", "after"]) {
  test(`SIGKILL ${phase} scheduled alarm commit`, async (t) => {
    const f = await fixture(t);
    await open(f);
    const a = await submit(f);
    await bind(f, a);
    await f.clock(NOW + START.duration);
    await f.call("hold", "alarm", phase);
    await f.call("timer", Date.now() + 200);
    await f.paused(phase);
    const atKill = await f.snapshot();
    assert.equal(atKill.jobs[0].state, phase === "before" ? "Active" : "Expired");
    await f.kill();
    await f.start();
    const restarted = await f.snapshot();
    assert.deepEqual(restarted.jobs, atKill.jobs);
    assert.deepEqual(restarted.service, atKill.service);
    assert.deepEqual(restarted.stops, atKill.stops);
    await f.clock(NOW + START.duration);
    await f.call("alarm");
    assert.equal((await status(f, a)).job.state, "Expired");
    assert.equal((await f.snapshot()).alarm, NOW + START.duration + 120_000);
  });
}
