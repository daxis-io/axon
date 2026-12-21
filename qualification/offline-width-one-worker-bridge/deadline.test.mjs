import assert from "node:assert/strict";
import {test} from "node:test";
import {setImmediate as nextTurn} from "node:timers/promises";
import bridge from "./bridge.mjs";
import {canonical, OUTPUT_ROOT} from "./wire.mjs";

const expires = 10_000;
const identity = {contract_version: 1, query_id: "DeadlineTest", task_id: "p0-s1-0-t0", attempt: 0};
const template = {...identity, limits: {deadline_ms: expires}};
const leafBody = (base64 = "AAAA") => JSON.stringify({...identity, outcome: {Ok: {ArrowIpc: {base64}}}});

function scan(leafFetch) {
  const env = {
    TEMPLATES: [template],
    LEAF_CREDENTIAL: "local-test-value",
    LEAF: {fetch: leafFetch},
    STOP_STATUS: {fetch: () => new Response(null, {status: 204, headers: {"x-axon-stop-root-v1": OUTPUT_ROOT}})},
    ASSIGNMENTS: {fetch: () => Response.json({
      query_id: identity.query_id, expires_at_ms: expires,
      tasks: [{partition: 0, task_id: identity.task_id, attempt: identity.attempt}],
    })},
  };
  return bridge.fetch(new Request("http://127.0.0.1/scan", {method: "POST", body: canonical(template)}), env);
}

async function expectDeadline(result) {
  const reply = await result;
  assert.equal(reply.status, 408);
  assert.deepEqual(await reply.json(), {error: "assignment_deadline"});
}

for (const late of ["success", "rejection"]) {
  test(`stalled leaf fetch returns at expiry before late ${late}`, {timeout: 2000}, async t => {
    t.mock.timers.enable({apis: ["setTimeout", "Date"], now: 0});
    const entered = Promise.withResolvers();
    const leaf = Promise.withResolvers();
    const cancelled = Promise.withResolvers();
    let returned = false;
    const result = scan((_url, options) => {
      entered.resolve(options.signal);
      return leaf.promise;
    }).then(reply => { returned = true; return reply; });
    const signal = await entered.promise;
    t.mock.timers.tick(expires - 1);
    await nextTurn();
    assert.equal(returned, false);
    t.mock.timers.tick(1);
    await expectDeadline(result);
    assert.equal(Date.now(), expires);
    assert.equal(signal.aborted, true);
    if (late === "success") {
      const body = new ReadableStream({cancel: () => cancelled.resolve()});
      leaf.resolve(new Response(body));
      await cancelled.promise;
    } else {
      leaf.reject(new Error("late leaf rejection"));
    }
    await nextTurn();
  });
}

test("stalled response body returns at expiry without waiting for stream cancellation", {timeout: 2000}, async t => {
  t.mock.timers.enable({apis: ["setTimeout", "Date"], now: 0});
  const reading = Promise.withResolvers();
  const cancelled = Promise.withResolvers();
  const cleanup = Promise.withResolvers();
  const body = new ReadableStream({
    pull() { reading.resolve(); },
    cancel() { cancelled.resolve(); return cleanup.promise; },
  }, {highWaterMark: 0});
  let returned = false;
  const result = scan(() => new Response(body)).then(reply => { returned = true; return reply; });
  await reading.promise;
  t.mock.timers.tick(expires - 1);
  await nextTurn();
  assert.equal(returned, false);
  t.mock.timers.tick(1);
  await expectDeadline(result);
  assert.equal(Date.now(), expires);
  await cancelled.promise;
  cleanup.reject(new Error("late stream cancellation rejection"));
  await nextTurn();
});

test("a late body from a reader that ignores cancellation cannot replace the 408", {timeout: 2000}, async t => {
  t.mock.timers.enable({apis: ["setTimeout", "Date"], now: 0});
  const reading = Promise.withResolvers();
  const finished = Promise.withResolvers();
  let bodyReads = 0;
  let cancelAttempts = 0;
  let lockReleased = false;
  const reader = {
    read() {
      reading.resolve();
      if (bodyReads++ === 0) return finished.promise;
      return {done: true};
    },
    cancel() { cancelAttempts++; return new Promise(() => {}); },
    releaseLock() { lockReleased = true; },
  };
  const result = scan(() => ({status: 200, body: {getReader: () => reader}}));
  await reading.promise;
  t.mock.timers.tick(expires);
  await expectDeadline(result);
  assert.equal(cancelAttempts, 1);
  finished.resolve({value: new TextEncoder().encode(leafBody()), done: false});
  await nextTurn();
  assert.equal(bodyReads, 1);
  assert.equal(lockReleased, true);
});

test("a completed reply at expiry returns 408 even before the timer runs", {timeout: 2000}, async t => {
  t.mock.timers.enable({apis: ["setTimeout", "Date"], now: 0});
  const entered = Promise.withResolvers();
  const leaf = Promise.withResolvers();
  const result = scan(() => { entered.resolve(); return leaf.promise; });
  await entered.promise;
  t.mock.timers.setTime(expires);
  leaf.resolve(new Response(leafBody()));
  await expectDeadline(result);
});

test("V1 reply cap uses base64 characters", {timeout: 2000}, async t => {
  t.mock.timers.enable({apis: ["setTimeout", "Date"], now: 0});
  const atLimit = await scan(() => new Response(leafBody("A".repeat(65_536))));
  assert.equal(atLimit.status, 200);
  const overLimit = await scan(() => new Response(leafBody("A".repeat(65_540))));
  assert.equal(overLimit.status, 502);
  assert.deepEqual(await overLimit.json(), {error: "invalid_leaf_reply"});
});
