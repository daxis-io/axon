import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { test } from "node:test";
import { NOW, OWNER, START, STOP, deny, fixture, refused, open, submit, bind, status } from "./harness.js";

const owner = [OWNER.tenant, OWNER.principal];
const key = (job, number) => `results/${job}/${String(number).padStart(6, "0")}`;
const hash = (bytes) => createHash("sha256").update(bytes).digest("hex");
const part = Uint8Array.of(1, 2, 3);
const different = Uint8Array.of(1, 2, 4);
const ok = { ok: true };
// Schema message from the v6 receipt in checksum-package-93e6740, followed by an IPC end marker.
const schemaOnly = Uint8Array.from(Buffer.from("/////7gAAAAQAAAAAAAKAAwACgAJAAQACgAAABAAAAAAAQQACAAIAAAABAAIAAAABAAAAAIAAABEAAAABAAAANT///8YAAAADAAAAAAAARgQAAAAAAAAAAQABAAEAAAABQAAAHZhbHVlAAAAEAAUABAADgAPAAQAAAAIABAAAAAYAAAAIAAAAAAAAQIcAAAACAAMAAQACwAIAAAAQAAAAAAAAAEAAAAAAgAAAGlkAAAAAAAAAAAAAAAAAAAAAAAA/////wAAAAA=", "base64"));

async function setup(t, limits) {
  const f = await fixture(t);
  await open(f);
  const a = await submit(f, limits ? { limits } : {});
  await bind(f, a);
  const attempt = [a.job, a.token, a.boot];
  const ctl = (op, ...args) => f.call("control", op, ...args);
  const calls = () => ctl("calls");
  let pastPuts = 0;
  return {
    f, a, ctl, calls,
    put: (number = 0, bytes = part, digest = hash(bytes), credentials = attempt) =>
      f.call("put", ...credentials, number, digest, bytes),
    publish: (count = 1, total = part.length) => f.call("publish", ...attempt, count, total),
    describe: (who = owner, job = a.job) => f.call("describe", ...who, job),
    read: (number = 0, who = owner, job = a.job) => f.call("read", ...who, job, number),
    async paused(phase) {
      for (let i = 0; i < 300; i++) {
        if (await ctl("phase") === phase) return;
        await delay(10);
      }
      assert.fail(`bucket did not pause at ${phase}`);
    },
    async restart() {
      pastPuts += (await calls()).puts.length;
      await f.kill();
      await f.start();
    },
    async account(puts, debits = puts) {
      assert.equal(pastPuts + (await calls()).puts.length, puts, "R2 write attempts");
      const { jobs } = await f.snapshot();
      assert.equal(JSON.parse(jobs[0].counts).upload ?? 0, debits, "upload debit units");
    },
  };
}

test("result reader requires publication and owner and checks the complete part", async (t) => {
  const r = await setup(t);
  assert.deepEqual(await r.put(0, schemaOnly), ok);
  await refused(r.f, "not_published", () => r.describe());
  await refused(r.f, "not_published", () => r.read());
  assert.deepEqual((await r.calls()).gets, []);
  assert.deepEqual(await r.publish(1, schemaOnly.length), { ok: true, result: { count: 1, totalBytes: schemaOnly.length } });
  assert.deepEqual(await r.describe(), {
    ok: true, count: 1, totalBytes: schemaOnly.length,
    parts: [{ number: 0, sha256: hash(schemaOnly), size: schemaOnly.length }],
  });
  for (const who of [["other", OWNER.principal], [OWNER.tenant, "other"]]) {
    await refused(r.f, "not_found", () => r.read(0, who));
    await refused(r.f, "not_found", () => r.describe(who));
  }
  await refused(r.f, "not_found", () => r.read(0, owner, "missing"));
  assert.deepEqual((await r.calls()).gets, []);
  await refused(r.f, "no_such_part", () => r.read(1));
  await r.f.request("stop", STOP);
  assert.deepEqual(await r.read(), { ok: true, bytes: schemaOnly });
  const object = key(r.a.job, 0);
  const changed = schemaOnly.slice();
  changed[8] ^= 1;
  await r.f.call("corrupt", object, changed);
  await refused(r.f, "part_corrupt", () => r.read());
  await r.f.call("corrupt", object, Uint8Array.of(1));
  await refused(r.f, "part_corrupt", () => r.read());
  await r.f.call("delete", object);
  await refused(r.f, "part_missing", () => r.read());
  await r.ctl("faults", null, true);
  await refused(r.f, "unavailable", () => r.read());
  await r.account(1);
});

test("publication rejects missing and extra parts and incorrect totals", async (t) => {
  const r = await setup(t);
  assert.deepEqual(await r.put(2), ok);
  await refused(r.f, "incomplete_result", () => r.publish());
  assert.deepEqual(await r.put(0), ok);
  await refused(r.f, "incomplete_result", () => r.publish(2, 6));
  assert.deepEqual(await r.put(1), ok);
  await refused(r.f, "incomplete_result", () => r.publish(4, 9));
  await refused(r.f, "incomplete_result", () => r.publish(2, 6));
  await refused(r.f, "incomplete_result", () => r.publish(3, 8));
  assert.equal((await status(r.f, r.a)).job.state, "Active");
  const published = { ok: true, result: { count: 3, totalBytes: 9 } };
  assert.deepEqual(await r.publish(3, 9), published);
  assert.deepEqual(await r.publish(3, 9), published);
  await refused(r.f, "result_conflict", () => r.publish(3, 8));
  await refused(r.f, "not_active", () => r.put(1));
  assert.deepEqual((await r.describe()).parts.map(({ number }) => number), [0, 1, 2]);
  await r.account(3);
});

test("one thousand parts consume exactly one thousand upload debits", async (t) => {
  const r = await setup(t);
  const bytes = Uint8Array.of(9);
  for (let i = 999; i >= 0; i--) assert.deepEqual(await r.put(i, bytes), ok);
  await refused(r.f, "invalid_request", () => r.put(1000, bytes));
  await refused(r.f, "invalid_request", () => r.publish(1001, 1000));
  assert.deepEqual(await r.publish(1000, 1000), { ok: true, result: { count: 1000, totalBytes: 1000 } });
  const manifest = await r.describe();
  assert.deepEqual(manifest.parts.map(({ number }) => number), Array.from({ length: 1000 }, (_, i) => i));
  assert.deepEqual(await r.read(999), { ok: true, bytes });
  await r.account(1000);
});

test("invalid bytes, checksum and attempt never reach R2", async (t) => {
  const r = await setup(t);
  for (const bytes of [new Uint8Array(), new Uint8Array(8 * 1024 * 1024 + 1)]) {
    await refused(r.f, "invalid_request", () => r.put(0, bytes));
  }
  await refused(r.f, "invalid_request", () => r.put(0, part, hash(different)));
  for (const attempt of [[r.a.job, "wrong", r.a.boot], [r.a.job, r.a.token, "wrong"]]) {
    await refused(r.f, "stale_attempt", () => r.put(0, part, hash(part), attempt));
  }
  await r.account(0);
  const max = new Uint8Array(8 * 1024 * 1024);
  max[max.length - 1] = 42;
  assert.deepEqual(await r.put(0, max), ok);
  assert.equal((await r.publish(1, max.length)).ok, true);
  assert.deepEqual(await r.read(), { ok: true, bytes: max });
  await r.account(1);
});

test("a write follows its own upload debit and exhaustion prevents another send", async (t) => {
  const r = await setup(t, { upload: 1 });
  assert.deepEqual(await r.put(), ok);
  await r.account(1);
  await refused(r.f, "limit_reached", () => r.put(1), (before) => {
    Object.assign(before.jobs[0], { state: "Failed", reason: "limit_reached" });
    before.alarm = before.jobs[0].lifetime_end;
  });
  await r.account(1);
  assert.deepEqual(await r.read(), deny("not_published"));
});

test("create-only writes preserve identical and competing parts", async (t) => {
  const r = await setup(t);
  assert.deepEqual(await Promise.all([r.put(), r.put()]), [ok, ok]);
  const candidates = [part, different];
  const replies = await Promise.all(candidates.map((bytes) => r.put(1, bytes)));
  assert.equal(replies.filter(({ ok: accepted }) => accepted).length, 1);
  assert.deepEqual(replies.find(({ ok: accepted }) => !accepted), deny("part_conflict"));
  const winner = replies.findIndex(({ ok: accepted }) => accepted);
  assert.deepEqual(await r.put(1, candidates[1 - winner]), deny("part_conflict"));
  assert.equal((await r.publish(2, 6)).ok, true);
  assert.deepEqual(await r.read(1), { ok: true, bytes: candidates[winner] });
  assert.deepEqual((await r.calls()).puts, [key(r.a.job, 0), key(r.a.job, 0),
    key(r.a.job, 1), key(r.a.job, 1), key(r.a.job, 1)]);
  await r.account(5);
});

test("ambiguous writes record only bytes verified by read-back", async (t) => {
  const r = await setup(t);
  await r.ctl("faults", "lost", true);
  assert.deepEqual(await r.put(), deny("unknown"));
  assert.deepEqual((await r.f.snapshot()).parts, []);
  await r.ctl("faults", null);
  assert.deepEqual(await r.put(0, different), deny("part_conflict"));
  assert.deepEqual((await r.f.snapshot()).parts, []);
  assert.deepEqual(await r.put(), ok);
  await r.ctl("faults", "lost");
  assert.deepEqual(await r.put(1), ok);
  await r.ctl("faults", "fail");
  assert.deepEqual(await r.put(2), deny("unknown"));
  assert.equal((await r.f.snapshot()).parts.length, 2);
  assert.equal((await r.calls()).gets.length, 5);
  await r.account(5);
});

test("a write with no reply times out and performs one read-back", async (t) => {
  const r = await setup(t);
  await r.ctl("faults", "never");
  assert.deepEqual(await r.put(), deny("unknown"));
  assert.deepEqual((await r.calls()).gets, [key(r.a.job, 0)]);
  assert.deepEqual((await r.f.snapshot()).parts, []);
  await r.account(1);
});

test("unknown schema refuses authority requests, stores and reads", async (t) => {
  const r = await setup(t);
  await r.f.call("schemaVersion", 99);
  await r.restart();
  await refused(r.f, "unsupported_schema", () => r.f.request("overview"));
  await refused(r.f, "unsupported_schema", () => r.f.call("request", null));
  await refused(r.f, "unsupported_schema", () => r.put());
  await refused(r.f, "unsupported_schema", () => r.publish());
  await refused(r.f, "unsupported_schema", () => r.read());
  await r.account(0);
});

for (const phase of ["beforeWrite", "inFlight before retry", "inFlight after retry", "afterWrite", "afterRecord"]) {
  test(`result put survives SIGKILL at ${phase}`, async (t) => {
    const r = await setup(t);
    const record = phase === "afterRecord";
    const late = phase.startsWith("inFlight");
    const point = late ? "inFlight" : phase;
    if (record) await r.f.call("hold", "recordPart", "after");
    else await r.ctl("hold", point);
    const lost = r.put().then((value) => ({ value }), (error) => ({ error: error.message }));
    if (record) await r.f.paused("after");
    else await r.paused(point);
    await r.account(phase === "beforeWrite" ? 0 : 1, 1);
    await r.restart();
    assert.deepEqual(await lost, { error: "runtime exited" });
    await refused(r.f, "not_published", () => r.read());
    assert.equal((await r.f.snapshot()).parts.length, record ? 1 : 0);
    const object = key(r.a.job, 0);
    // Deliver the already-dispatched conditional write from the local transport after process restart.
    if (phase === "inFlight before retry") assert.equal(await r.f.call("latePut", object, part, hash(part)), true);
    assert.deepEqual(await r.put(), ok);
    const alreadyStored = record || phase === "afterWrite" || phase === "inFlight before retry";
    assert.deepEqual((await r.calls()).gets, alreadyStored ? [object] : []);
    if (phase === "inFlight after retry") assert.equal(await r.f.call("latePut", object, part, hash(part)), false);
    assert.deepEqual(await r.publish(), { ok: true, result: { count: 1, totalBytes: part.length } });
    assert.deepEqual(await r.read(), { ok: true, bytes: part });
    assert.equal((await r.f.snapshot()).parts.length, 1);
    await r.account(phase === "beforeWrite" ? 1 : 2, 2);
  });
}

for (const phase of ["before", "after"]) {
  test(`result publish survives SIGKILL ${phase} commit with a lost reply`, async (t) => {
    const r = await setup(t);
    assert.deepEqual(await r.put(), ok);
    await r.f.call("hold", "publish", phase);
    const lost = assert.rejects(r.publish(), /runtime exited/);
    await r.f.paused(phase);
    await r.restart();
    await lost;
    assert.deepEqual(await r.read(), phase === "before" ? deny("not_published") : { ok: true, bytes: part });
    assert.deepEqual(await r.publish(), { ok: true, result: { count: 1, totalBytes: part.length } });
    assert.deepEqual(await r.read(), { ok: true, bytes: part });
    await r.account(1);
  });
}

for (const cause of ["STOP", "cancel", "deadline"]) {
  for (const phase of ["before debit", "in-flight write", "before recordPart", "before publish"]) {
    test(`${cause} fences results ${phase}`, async (t) => {
      const r = await setup(t);
      const writing = phase === "in-flight write";
      const publishing = phase === "before publish";
      const op = publishing ? "publish" : phase === "before recordPart" ? "recordPart" : "debit";
      if (publishing) assert.deepEqual(await r.put(), ok);
      if (writing) await r.ctl("hold", "inFlight");
      else await r.f.call("hold", op, "before");
      const pending = publishing ? r.publish() : r.put();
      if (writing) await r.paused("inFlight");
      else await r.f.paused("before");
      if (cause === "STOP") await r.f.request("stop", STOP);
      else if (cause === "cancel") await r.f.request("cancel", { ...OWNER, job: r.a.job });
      else {
        await r.f.clock(NOW + START.duration);
        assert.equal((await status(r.f, r.a)).job.state, "Expired");
      }
      const fenced = await r.f.snapshot();
      if (writing) await r.ctl("release");
      else await r.f.call("release");
      assert.deepEqual(await pending, deny("not_active"));
      assert.deepEqual(await r.f.snapshot(), fenced);
      assert.deepEqual(await r.read(), deny("not_published"));
      await r.account(phase === "before debit" ? 0 : 1);
    });
  }
}
