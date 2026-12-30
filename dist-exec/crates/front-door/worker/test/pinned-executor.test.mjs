import assert from "node:assert/strict";
import test from "node:test";
import { createPinnedExecutor } from "../src/pinned-executor.js";

// (module (memory (export "memory") 1))
const module = new WebAssembly.Module(Uint8Array.of(
  0, 97, 115, 109, 1, 0, 0, 0,
  5, 3, 1, 0, 1,
  7, 10, 1, 6, 109, 101, 109, 111, 114, 121, 2, 0,
));

test("one eager construction, synchronous handoff, no replenishment", () => {
  let calls = 0;
  const take = createPinnedExecutor((...args) => ({ ordinal: ++calls, args }));
  assert.equal(calls, 1);
  assert.deepEqual(take(), { value: { ordinal: 1, args: [] }, primed: true });
  assert.equal(calls, 1);
  for (const ordinal of [2, 3, 4]) {
    assert.deepEqual(take(), { value: { ordinal, args: [] }, primed: false });
    assert.equal(calls, ordinal);
  }
});

test("overlapping callers never share Wasm memory or a glue closure", async () => {
  const take = createPinnedExecutor(() => {
    let owner;
    return {
      memory: new WebAssembly.Instance(module).exports.memory,
      bind(id) { owner = id; },
      reader() { return owner; },
    };
  });
  const memories = new Set();
  await Promise.all([1, 2, 3].map(async id => {
    const { value, primed } = take();
    assert.equal(primed, id === 1);
    assert.equal(value.reader(), undefined);
    value.bind(id);
    const bytes = new Uint8Array(value.memory.buffer);
    memories.add(bytes.buffer);
    assert.equal(bytes[0], 0);
    bytes[0] = id;
    await Promise.resolve();
    assert.equal(bytes[0], id);
    assert.equal(value.reader(), id);
  }));
  assert.equal(memories.size, 3);
});

test("a failed first request cannot return a dirty instance to another caller", () => {
  const take = createPinnedExecutor(() => new WebAssembly.Instance(module));
  assert.throws(() => {
    const { value } = take();
    value.exports.memory.grow(1);
    new Uint8Array(value.exports.memory.buffer)[0] = 42;
    throw new Error("canceled");
  }, /canceled/);
  const { value, primed } = take();
  assert.equal(primed, false);
  assert.equal(value.exports.memory.buffer.byteLength, 65536);
  assert.equal(new Uint8Array(value.exports.memory.buffer)[0], 0);
});

test("a failed eager attempt retries lazily and propagates request failures", () => {
  let calls = 0;
  const failure = new Error("request initialization failed");
  const take = createPinnedExecutor(() => {
    calls++;
    if (calls === 1) throw new Error("no active request");
    if (calls === 3) throw failure;
    return { calls };
  });
  assert.equal(calls, 1);
  assert.deepEqual(take(), { value: { calls: 2 }, primed: false });
  assert.throws(take, error => error === failure);
  assert.equal(calls, 3);
  assert.deepEqual(take(), { value: { calls: 4 }, primed: false });
});

test("malformed and asynchronous factories cannot populate the slot", () => {
  let invoked = false;
  for (const invalid of [
    undefined, {}, async () => { invoked = true; },
    () => null, () => 1, () => undefined,
    () => ({ then() { invoked = true; } }),
    () => Promise.resolve({}), () => Promise.reject(new Error("async failure")),
  ]) {
    assert.throws(() => createPinnedExecutor(invalid), /synchronous executor/);
  }
  assert.equal(invoked, false);
  let calls = 0;
  const take = createPinnedExecutor(() => ++calls === 1 ? {} : Promise.resolve({}));
  assert.equal(take().primed, true);
  assert.throws(take, /synchronous executor/);
});
