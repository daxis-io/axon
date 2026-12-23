import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { test } from "node:test";
import { NOW, OWNER, START, STOP, bind, deny, fixture, open, status, submit } from "./harness.js";

const ok = { ok: true };
const SQL = "select * from pinned";
const TABLES = { pinned: "18446744073709551615" };
const hardStop = NOW + START.duration + 60_000;

async function setup(t) {
  const f = await fixture(t);
  await open(f);
  const a = await submit(f);
  const actor = (method, ...args) => f.call("jobRunner", a.job, method, ...args);
  const issue = () => f.call("role", "RUNNER", "launch", a.job, a.token, SQL, TABLES).then(({ result }) => result);
  return {
    f, a, actor, issue,
    async launch() { assert.deepEqual(await issue(), ok); },
    async paused(phase) {
      for (let i = 0; i < 300; i++) {
        if (await actor("phase") === phase) return;
        await delay(10);
      }
      assert.fail(`runner did not pause at ${phase}`);
    },
    async confirmed(value) {
      const { jobs } = await f.snapshot();
      assert.equal(jobs.find(({ id }) => id === a.job).container_stopped, Number(value));
    },
    async box() { return (await actor("snapshot")).box; },
    async stage() { return (await actor("snapshot")).launch[0]?.phase; },
    async end(cause) {
      if (cause === "STOP") return f.request("stop", STOP);
      if (cause === "cancel") return f.request("cancel", { ...OWNER, job: a.job });
      await f.clock(NOW + START.duration);
      await actor("clock", NOW + START.duration);
    },
  };
}

test("runner saves and syncs one private start and reattaches after hard restart", async (t) => {
  const r = await setup(t);
  assert.deepEqual(await r.actor("launch", "other-job", r.a.token, SQL, TABLES), deny("invalid_request"));
  const attempts = await Promise.all(Array.from({ length: 8 }, () => r.issue()));
  assert.equal(attempts.filter(({ ok }) => ok).length, 1);
  for (const failed of attempts.filter(({ ok }) => !ok)) assert.deepEqual(failed, deny("start_refused"));
  const first = await r.box();
  assert.deepEqual({
    starts: first.starts, monitors: first.monitors, inactivity: first.inactivity,
    internet: first.internet, intercept: first.intercept, validEnv: first.valid_env,
  }, { starts: 1, monitors: 1, inactivity: 30_000, internet: 0, intercept: "gate.internal", validEnv: 1 });
  const saved = await r.actor("snapshot");
  assert.deepEqual(saved.launch, [{ job: r.a.job, deadline: NOW + START.duration, phase: "starting", attempted: 1 }]);
  assert.equal(saved.alarm, NOW + 10_000);
  await r.f.kill();
  await r.f.start();
  assert.deepEqual(await r.issue(), deny("start_refused"));
  const recovered = await r.box();
  assert.equal(recovered.starts, 1);
  assert.equal(recovered.monitors, 2);
  assert.equal(recovered.inactivity, 30_000);
  assert.deepEqual([recovered.intercept_calls, recovered.inactivity_calls], [2, 2]);
  assert.equal(recovered.state, "running");
});

test("a surviving container retries failed routing and inactivity setup after restart", async (t) => {
  const r = await setup(t);
  await r.launch();
  await r.actor("resetSetup");
  await r.f.kill();
  await r.f.start();
  for (let i = 0; i < 100; i++) {
    const box = await r.box();
    if (!box.fail_intercept && !box.fail_inactivity) break;
    await delay(10);
  }
  const failed = await r.box();
  assert.deepEqual([failed.fail_intercept, failed.fail_inactivity], [0, 0]);
  assert.deepEqual([failed.intercept, failed.inactivity, failed.monitors], [null, null, 2]);
  await r.actor("ring");
  for (let i = 0; i < 100 && (await r.box()).inactivity === null; i++) await delay(10);
  const repaired = await r.box();
  assert.deepEqual([repaired.intercept, repaired.inactivity, repaired.monitors, repaired.starts, repaired.state],
    ["gate.internal", 30_000, 2, 1, "running"]);
  assert.deepEqual([repaired.intercept_calls, repaired.inactivity_calls], [3, 3]);
});

test("the launcher cannot confirm a running container or open a second slot", async (t) => {
  const r = await setup(t);
  await r.launch();
  assert.deepEqual(await r.f.call("role", "RUNNER", "confirmStopped", r.a.job), { denied: true });
  await r.confirmed(false);
  const second = await r.f.call("role", "RUNNER", "submit", { ...START, key: "second" });
  assert.deepEqual(second.result, deny("busy"));
  assert.equal((await r.box()).state, "running");
});

test("initial routing failure prevents container start", async (t) => {
  const r = await setup(t);
  await r.actor("resetSetup");
  assert.deepEqual(await r.issue(), deny("unavailable"));
  assert.equal((await r.box()).starts, 0);
  assert.deepEqual(await r.issue(), deny("start_refused"));
});

test("a stale authority reply cannot start an already confirmed runner", async (t) => {
  const r = await setup(t);
  await r.actor("hold", "saved-starting");
  const pending = r.issue();
  await r.paused("saved-starting");
  await r.f.call("hold", "runnerStatus", "after", true);
  await r.actor("release");
  await r.f.paused("after");
  await r.end("STOP");
  await r.actor("ring");
  assert.equal(await r.stage(), "confirmed");
  await r.confirmed(true);
  await r.f.call("release");
  const reply = await pending;
  assert.equal((await r.box()).starts, 0);
  assert.deepEqual(reply, deny("start_refused"));
});

for (const phase of ["before starting", "after starting", "after start"]) {
  test(`runner SIGKILL ${phase} preserves at most one start`, async (t) => {
    const r = await setup(t);
    if (phase === "before starting") await r.f.call("hold", "runnerStatus", "before");
    else await r.actor("hold", phase === "after starting" ? "saved-starting" : "launchReply");
    const pending = r.issue().then((value) => ({ value }), (error) => ({ error: error.message }));
    if (phase === "before starting") await r.f.paused("before");
    else await r.paused(phase === "after starting" ? "saved-starting" : "launchReply");
    const atKill = await r.actor("snapshot");
    await r.f.kill();
    const lost = await pending;
    assert.deepEqual(lost, { error: "runtime exited" });
    await r.f.start();
    assert.equal(atKill.launch.length, phase === "before starting" ? 0 : 1);
    assert.equal(atKill.box.starts, phase === "after start" ? 1 : 0);
    const response = await r.issue();
    assert.deepEqual(response, phase === "before starting" ? ok : deny("start_refused"));
    assert.equal((await r.box()).starts, phase === "after starting" ? 0 : 1);
  });
}

for (const cause of ["STOP", "cancel", "deadline"]) {
  for (const phase of ["before start", "during start", "while running"]) {
    test(`${cause} reaches the runner ${phase}`, async (t) => {
      const r = await setup(t);
      if (phase === "before start") {
        await r.actor("hold", "saved-starting");
        const pending = r.issue();
        await r.paused("saved-starting");
        await r.end(cause);
        await r.actor("release");
        assert.deepEqual(await pending, deny("start_refused"));
      } else {
        if (phase === "during start") await r.actor("mode", "late");
        await r.launch();
        assert.equal((await r.box()).state, phase === "during start" ? "pending" : "running");
        await r.end(cause);
      }
      await r.actor("ring");
      await r.actor("completeStart");
      assert.equal((await r.box()).starts, phase === "before start" ? 0 : 1);
      assert.equal((await r.box()).state, "absent");
      assert.equal(await r.stage(), "confirmed");
      await r.confirmed(true);
      assert.deepEqual(await r.issue(), deny("start_refused"));
    });
  }
}

for (const mode of ["fail", "hang", "lie"]) {
  test(`runner retries a destroy that can ${mode} without confirming a running container`, async (t) => {
    const r = await setup(t);
    await r.launch();
    await r.actor("mode", mode);
    await r.end("STOP");
    const first = r.actor("ring");
    if (mode === "hang") {
      for (let i = 0; i < 100 && (await r.box()).destroys === 0; i++) await delay(10);
    } else await first;
    assert.equal(await r.stage(), "sealed");
    assert.equal((await r.box()).state, "running");
    await r.confirmed(false);
    await r.actor("mode", null);
    await r.actor("ring");
    await first;
    assert.equal((await r.box()).destroys, 2);
    await r.confirmed(true);
  });
}

test("hard stop destroys at deadline plus 60 seconds even without an authority reply", async (t) => {
  const r = await setup(t);
  await r.launch();
  await r.actor("clock", hardStop - 1);
  await r.f.call("loseNext", "runnerStatus");
  await r.actor("ring");
  assert.equal((await r.box()).state, "running");
  await r.actor("clock", hardStop);
  await r.f.call("loseNext", "runnerStatus");
  await r.actor("ring");
  assert.equal((await r.box()).state, "absent");
  await r.confirmed(true);
});

for (const phase of ["before sealing", "after sealing", "before confirmation save", "after confirmation save"]) {
  test(`runner SIGKILL ${phase} resumes cleanup idempotently`, async (t) => {
    const r = await setup(t);
    await r.launch();
    await r.end("STOP");
    if (phase === "before sealing") await r.f.call("hold", "runnerStatus", "before");
    if (phase === "after sealing") await r.actor("hold", "saved-sealed");
    if (phase === "before confirmation save") await r.f.call("hold", "confirmStopped", "after");
    if (phase === "after confirmation save") await r.actor("hold", "saved-confirmed");
    const lost = assert.rejects(r.actor("ring"), /runtime exited/);
    if (phase === "before sealing") await r.f.paused("before");
    if (phase === "after sealing") await r.paused("saved-sealed");
    if (phase === "before confirmation save") await r.f.paused("after");
    if (phase === "after confirmation save") await r.paused("saved-confirmed");
    await r.f.kill();
    await lost;
    await r.f.start();
    await r.actor("ring");
    assert.equal((await r.box()).starts, 1);
    assert.equal((await r.box()).state, "absent");
    assert.equal(await r.stage(), "confirmed");
    await r.confirmed(true);
    assert.deepEqual(await r.issue(), deny("start_refused"));
  });
}

test("reconciler seals a lost submission before confirmation and leaves a running one alone", async (t) => {
  const f = await fixture(t);
  await open(f);
  await f.call("loseNext", "runnerSubmit");
  const lost = await f.call("role", "RUNNER", "submit", START);
  assert.deepEqual(lost.result, deny("unavailable"));
  assert.ok(await f.call("reconciler", "deadline"));
  const { jobs: [job] } = await f.snapshot();
  const actor = (op, ...args) => f.call("jobRunner", job.id, op, ...args);
  const ring = () => f.call("reconciler", "ring");
  await ring();
  assert.deepEqual((await actor("snapshot")).launch, []);
  await f.kill();
  await f.start(NOW + 30_000);
  assert.ok(await f.call("reconciler", "deadline"));
  await f.call("hold", "confirmStopped", "before");
  await f.call("reconciler", "scheduleForTest", Date.now() + 200);
  await f.paused("before");
  const sealed = await actor("snapshot");
  assert.equal(sealed.launch[0].phase, "sealed");
  assert.equal(sealed.launch[0].attempted, 0);
  assert.equal(sealed.box.starts, 0);
  await f.call("release");
  for (let i = 0; i < 300 && (await actor("snapshot")).launch[0]?.phase !== "confirmed"; i++) await delay(10);
  assert.equal((await actor("snapshot")).launch[0]?.phase, "confirmed");
  assert.equal((await f.snapshot()).jobs[0].container_stopped, 1);

  const next = await submit(f, { key: "live" });
  const result = await f.call("role", "RUNNER", "launch", next.job, next.token, SQL, TABLES);
  assert.deepEqual(result.result, ok);
  await ring();
  const active = await f.call("jobRunner", next.job, "snapshot");
  assert.equal(active.box.state, "running");
  assert.equal(active.launch[0].phase, "starting");
});

test("idle reconciliation fences delayed admissions and rearms for a new submission", async (t) => {
  const f = await fixture(t);
  await open(f);
  await f.call("hold", "runnerSubmit", "before");
  const pending = f.call("role", "RUNNER", "submit", START);
  await f.paused("before");
  assert.ok(await f.call("reconciler", "deadline"));
  await f.call("reconciler", "ring");
  assert.equal(await f.call("reconciler", "deadline"), null);
  await f.call("release");
  assert.deepEqual((await pending).result, deny("admission_superseded"));
  assert.deepEqual((await f.snapshot()).jobs, []);

  const fresh = (await f.call("role", "RUNNER", "submit", START)).result;
  assert.equal(fresh.ok, true);
  assert.ok(await f.call("reconciler", "deadline"));
  await f.call("reconciler", "ring");
  assert.ok(await f.call("reconciler", "deadline"));
});

test("a stale empty overview cannot disarm a newer admission", async (t) => {
  const f = await fixture(t);
  await open(f);
  await f.call("hold", "runnerOverview", "after");
  const pending = f.call("reconciler", "ring");
  await f.paused("after");
  const fresh = (await f.call("role", "RUNNER", "submit", START)).result;
  assert.equal(fresh.ok, true);
  const alarm = await f.call("reconciler", "deadline");
  assert.ok(alarm);
  await f.call("release");
  await pending;
  assert.equal(await f.call("reconciler", "deadline"), alarm);
});

test("lost status and confirmation replies leave a retryable sealed runner", async (t) => {
  const r = await setup(t);
  await r.launch();
  await r.end("STOP");
  await r.f.call("loseNext", "runnerStatus");
  await r.actor("ring");
  assert.equal((await r.box()).state, "running");
  await r.confirmed(false);
  await r.f.call("loseNext", "confirmStopped");
  await r.actor("ring");
  assert.equal(await r.stage(), "sealed");
  await r.confirmed(true);
  await r.actor("ring");
  assert.equal(await r.stage(), "confirmed");
  assert.equal((await r.box()).starts, 1);
});

test("runner exit triggers cleanup without trusting the exit code", async (t) => {
  const r = await setup(t);
  await r.launch();
  await r.actor("exit", true);
  for (let i = 0; i < 100 && await r.stage() !== "confirmed"; i++) await delay(10);
  assert.equal(await r.stage(), "confirmed");
  await r.confirmed(true);
  assert.equal((await status(r.f, r.a)).job.state, "Failed");
});

test("lost container monitoring seals and restarts before destroying", async (t) => {
  const r = await setup(t);
  await r.launch();
  await r.actor("disconnect");
  for (let i = 0; i < 100; i++) {
    const { box, launch } = await r.actor("snapshot");
    if (box.monitors === 2 || launch[0]?.phase === "confirmed") break;
    await delay(10);
  }
  assert.equal(await r.stage(), "sealed");
  const { box, alarm } = await r.actor("snapshot");
  assert.deepEqual([box.monitors, box.state, box.destroys, alarm], [2, "running", 0, NOW + 10_000]);
  await r.confirmed(false);
  await r.actor("ring");
  assert.deepEqual(await r.box().then(({ starts, destroys, state }) => [starts, destroys, state]), [1, 1, "absent"]);
  await r.confirmed(true);
});

test("overdue cleanup backs off and stays visible until confirmed", async (t) => {
  const r = await setup(t);
  await r.launch();
  await r.actor("mode", "fail");
  const reopened = hardStop + 60_000;
  await r.f.clock(reopened - 1);
  await r.actor("clock", reopened - 1);
  const overview = async () => (await r.f.call("role", "OPERATOR", "overview")).result;
  await r.actor("ring");
  assert.deepEqual((await overview()).stuckJobs, []);
  assert.equal((await r.actor("snapshot")).alarm, reopened);
  await r.f.clock(reopened);
  await r.actor("clock", reopened);
  await r.actor("ring");
  assert.deepEqual((await overview()).stuckJobs, [r.a.job]);
  const { alarm, box } = await r.actor("snapshot");
  assert.equal(alarm, reopened + 60_000);
  await r.actor("reconcile", r.a.job);
  assert.equal((await r.box()).destroys, box.destroys);
  await r.f.call("reconciler", "ring");
  assert.ok((await r.f.call("reconciler", "deadline")) - Date.now() > 50_000);
  await r.actor("clock", alarm);
  await r.actor("ring");
  assert.equal((await r.box()).destroys, box.destroys + 1);
  await r.confirmed(false);
  await r.actor("mode", null);
  await r.actor("clock", alarm + 60_000);
  await r.actor("ring");
  await r.confirmed(true);
  assert.deepEqual((await overview()).stuckJobs, []);
  assert.equal((await r.actor("snapshot")).alarm, null);
  await r.f.call("reconciler", "ring");
  assert.equal(await r.f.call("reconciler", "deadline"), null);
});

test("two unconfirmed containers block admission and a published result stays readable", async (t) => {
  const r = await setup(t);
  await r.launch();
  await bind(r.f, r.a);
  const bytes = Uint8Array.of(1, 2, 3);
  const sha = createHash("sha256").update(bytes).digest("hex");
  assert.deepEqual(await r.f.call("put", r.a.job, r.a.token, r.a.boot, 0, sha, bytes), ok);
  assert.ok((await r.f.call("publish", r.a.job, r.a.token, r.a.boot, 1, bytes.length)).ok);
  await r.actor("mode", "lie");
  await r.actor("ring");
  await r.confirmed(false);
  assert.deepEqual(await r.f.call("read", OWNER.tenant, OWNER.principal, r.a.job, 0), { ok: true, bytes });

  const lifetime = START.duration + 120_000;
  await r.f.clock(NOW + lifetime);
  const second = await submit(r.f, { key: "second" });
  assert.deepEqual((await r.f.call("role", "RUNNER", "launch", second.job, second.token, SQL, TABLES)).result, ok);
  await r.f.clock(NOW + 2 * lifetime);
  assert.deepEqual(await r.f.request("submit", { ...START, key: "third" }), deny("unconfirmed_limit"));
  await r.actor("mode", null);
  await r.actor("ring");
  await r.confirmed(true);
  await submit(r.f, { key: "third" });
  assert.deepEqual(await r.f.call("read", OWNER.tenant, OWNER.principal, r.a.job, 0), { ok: true, bytes });
});
