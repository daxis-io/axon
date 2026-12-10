import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";
import vm from "node:vm";

const source = await readFile(new URL("../worker.js", import.meta.url), "utf8");

async function worker(api) {
  const scope = new EventTarget();
  const replies = [];
  const fetch = async (request, init) => {
    scope.signal = init.signal;
    return new Response();
  };
  scope.fetch = fetch;
  scope.postMessage = (message, transfer = []) =>
    replies.push(structuredClone(message, { transfer }));
  const context = vm.createContext({
    self: scope,
    AbortController,
    AbortSignal,
    Request,
    Uint8Array,
    ArrayBuffer,
    WebAssembly,
  });
  const exports = { default: async () => ({}), ...api };
  const binding = new vm.SyntheticModule(
    Object.keys(exports),
    function () {
      for (const [key, value] of Object.entries(exports))
        this.setExport(key, value);
    },
    { context },
  );
  const script = new vm.SourceTextModule(source, { context });
  await script.link(() => binding);
  await script.evaluate();
  const send = (data) =>
    scope.onmessage({ data: { mode: "registered", ...data } });
  return { scope, replies, fetch, send };
}

for (const type of ["error", "unhandledrejection"]) {
  test(type + " owns the terminal while Rust is pending", async () => {
    const entered = Promise.withResolvers();
    const pending = Promise.withResolvers();
    const { scope, replies, fetch, send } = await worker({
      facade_query: async (...args) => {
        args.at(-1)(Uint8Array.of(1, 2));
        await scope.fetch(new Request("https://fixture.invalid/log"));
        entered.resolve();
        return pending.promise;
      },
    });
    const running = send({ id: "A" });
    await entered.promise;
    for (let i = 0; i < 2; i++) {
      const e = Object.assign(new Event(type, { cancelable: true }), {
        message: "injected",
        reason: "injected",
      });
      scope.dispatchEvent(e);
    }
    assert.equal(replies.length, 1);
    assert.equal(replies[0].id, "A");
    assert.equal(replies[0].unusable, true);
    assert.match(replies[0].error, /injected/);
    assert.ok(!("chunks" in replies[0]) && !("ipc" in replies[0]));
    assert.equal(scope.fetch, fetch);
    assert.equal(scope.signal.aborted, true);
    await send({ id: "B" });
    assert.equal(replies[1].rejected, "unusable");
    pending.resolve({ version: 1 });
    await running;
    assert.equal(replies.length, 2);
  });
}

test("duplicate and concurrent commands stay distinct from the accepted terminal", async () => {
  const entered = Promise.withResolvers();
  const pending = Promise.withResolvers();
  let calls = 0;
  const { send, replies } = await worker({
    facade_version: async () => {
      calls++;
      entered.resolve();
      return pending.promise;
    },
  });
  const running = send({ id: "A", mode: "bare", version: 1 });
  await entered.promise;
  await send({ id: "B" });
  await send({ id: "A" });
  await send({ id: "old", mode: "cancel" });
  await send({ id: "A", mode: "cancel" });
  pending.resolve(1);
  await running;
  await send({ id: "A" });
  assert.deepEqual(
    replies.map((r) => [r.rejected, r.requestedId, r.id]),
    [
      ["busy", "B", undefined],
      ["id-reused", "A", undefined],
      [undefined, undefined, "A"],
      ["id-reused", "A", undefined],
    ],
  );
  assert.equal(replies[2].cancelled, true);
  assert.ok(!("version" in replies[2]));
  assert.equal(calls, 1);
  const next = send({ id: "B", mode: "bare", version: 2 });
  await send({ id: "A", mode: "cancel" });
  await next;
  assert.equal(replies.at(-1).version, 1);
});

test("a rejected binding call with a synthetic RuntimeError retires its instance", async () => {
  const { send, replies } = await worker({
    facade_query: async () => {
      throw new WebAssembly.RuntimeError("synthetic binding failure");
    },
  });
  await send({ id: "A" });
  assert.equal(replies[0].id, "A");
  assert.equal(replies[0].unusable, true);
  assert.match(replies[0].error, /synthetic binding failure/);
  await send({ id: "B" });
  assert.equal(replies[1].rejected, "unusable");
});

test("transfer only the visible bytes of aliased or shared chunks", async () => {
  const owner = Uint8Array.of(99, 1, 2, 3, 98);
  const whole = Uint8Array.of(4, 5);
  const shared = new Uint8Array(new SharedArrayBuffer(2));
  shared.set([6, 7]);
  const { send, replies } = await worker({
    facade_query: async (...args) => {
      const batch = args.at(-1);
      for (const chunk of [
        owner.subarray(1, 3),
        owner.subarray(3, 4),
        whole,
        whole,
        shared,
      ])
        batch(chunk);
      return { version: 1 };
    },
  });
  await send({ id: "A" });
  assert.deepEqual(
    replies[0].chunks.map((c) => [...c]),
    [[1, 2], [3], [4, 5], [4, 5], [6, 7]],
  );
  for (const chunk of replies[0].chunks)
    assert.equal(chunk.buffer.byteLength, chunk.byteLength);
  assert.deepEqual([...owner], [99, 1, 2, 3, 98]);
  assert.equal(whole.byteLength, 0);
});
