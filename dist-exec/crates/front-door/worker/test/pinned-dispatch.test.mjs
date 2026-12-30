import assert from "node:assert/strict";
import test from "node:test";
import { dispatchPinnedRead } from "../src/pinned-dispatch.js";

function fixture() {
  const opened = [], calls = [];
  const controller = new AbortController();
  const options = {
    signal: controller.signal,
    catalogName: "tenant-a",
    catalog: { getByName(name) {
      const stub = { name };
      opened.push(stub);
      return stub;
    } },
    begin: async stub => {
      calls.push(["begin", stub]);
      return { ok: true, tenant: stub.name, epoch: 7 };
    },
    executor: { async fetch(url, init) {
      assert.equal(url, "https://axon.internal/pipeline");
      assert.equal(init.redirect, "manual");
      calls.push(["dispatch"]);
      const input = await new Response(init.body).json();
      return Response.json({ ...input, count: 4 });
    } },
    prepare: async grant => {
      calls.push(["prepare"]);
      return { tenant: grant.tenant };
    },
    verify: async (value, grant) => {
      calls.push(["verify"]);
      assert.equal(value.tenant, grant.tenant);
      return { ok: true, value: value.count };
    },
    finish: async (stub, grant) => {
      calls.push(["finish", stub]);
      return grant.tenant === stub.name && grant.epoch === 7;
    },
  };
  return { options, opened, calls, controller };
}

test("dispatch overlaps preparation and release rechecks on exactly one scoped stub", async () => {
  const { options, opened, calls } = fixture();
  assert.equal(await dispatchPinnedRead(options), 4);
  assert.deepEqual(calls.map(([op]) => op), ["begin", "dispatch", "prepare", "verify", "finish"]);
  assert.equal(opened.length, 1);
  assert.equal(calls[0][1], calls[4][1]);
});

test("concurrent queries and tenants never share a stub", async () => {
  const { options, calls, opened } = fixture();
  await Promise.all(["a", "b", "a"].map(catalogName => dispatchPinnedRead({ ...options, catalogName })));
  assert.equal(new Set(opened).size, 3);
  for (const stub of opened) {
    assert.deepEqual(calls.filter(([, s]) => s === stub).map(([op]) => op), ["begin", "finish"]);
  }
});

test("denied admission sends no request, denied disclosure returns no result", async () => {
  const { options, calls } = fixture();
  for (const denied of [null, false, { ok: false }]) {
    await assert.rejects(dispatchPinnedRead({ ...options, begin: async () => denied }), /admission denied/);
  }
  assert.equal(calls.length, 0);
  for (const denied of [undefined, false, { ok: true }]) {
    await assert.rejects(dispatchPinnedRead({ ...options, finish: async () => denied }), /disclosure denied/);
  }
});

test("a disconnected handle is never reopened or replayed", async () => {
  const { options, opened } = fixture();
  await assert.rejects(dispatchPinnedRead({ ...options, finish: async () => { throw new Error("closed"); } }), /closed/);
  assert.equal(opened.length, 1);
});

test("invalid preparation, redirect, bad JSON, oversized reply or mismatched scope never reaches finish", async () => {
  const { options, calls } = fixture();
  for (const prepare of [async () => { throw new Error("pin"); }, async () => "x".repeat(262145)]) {
    await assert.rejects(dispatchPinnedRead({ ...options, prepare }));
  }
  for (const result of [Response.redirect("https://example.invalid"), new Response("?"),
    Response.json("x".repeat(262145)), Response.json({ tenant: "b" })]) {
    await assert.rejects(dispatchPinnedRead({ ...options, executor: { fetch: async (_, init) => { await new Response(init.body).text(); return result; } } }));
  }
  assert.equal(calls.some(([op]) => op === "finish"), false);
});

test("cancellation during preparation stops transport and suppresses release", async () => {
  const { options, calls, controller } = fixture();
  let resume;
  const pending = new Promise(resolve => { resume = resolve; });
  const read = dispatchPinnedRead({ ...options, prepare: async (_, signal) => {
    controller.abort();
    await pending;
    assert(signal.aborted);
    return {};
  } });
  await assert.rejects(read, { name: "AbortError" });
  resume();
  await assert.rejects(dispatchPinnedRead(options), { name: "AbortError" });
  assert.deepEqual(calls.map(([op]) => op), ["begin", "dispatch"]);
});

test("premature replies and failed validation cannot authorize disclosure", async () => {
  const { options, calls } = fixture();
  await assert.rejects(dispatchPinnedRead({ ...options, prepare: () => new Promise(() => {}),
    executor: { fetch: async () => Response.json({}) } }), /before pin delivery/);
  await assert.rejects(dispatchPinnedRead({ ...options, verify: async () => ({ ok: false }) }), /invalid pinned result/);
  assert.equal(calls.some(([op]) => op === "finish"), false);
});
