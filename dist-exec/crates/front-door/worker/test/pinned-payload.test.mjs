import assert from "node:assert/strict";
import test from "node:test";
import { dispatchPinnedRead } from "../src/pinned-dispatch.js";
import { encodePinnedPayload, readPinnedPayload, MAX_ENVELOPE, PINNED_BINARY } from "../src/pinned-payload.js";

const item = (path, n) => ({ tenant: "a", path, body: new Uint8Array(n).fill(255) });
function sample() {
  return { tenant: "a", reader: "résumé", staged: [item("0.json", 7)], hints: [item("1.parquet", 3)] };
}
function read(chunks) {
  return readPinnedPayload({
    headers: new Headers({ "content-type": PINNED_BINARY }),
    body: new ReadableStream({ start(s) { for (const chunk of chunks) s.enqueue(chunk); s.close(); } }),
  });
}

test("round-trip fragmented frames, including every possible header split", async () => {
  const input = sample();
  input.hints[0].body = Uint8Array.of(9, 0, 128, 255, 10).subarray(1, 4);
  const frame = encodePinnedPayload(input);
  for (let i = 0; i <= frame.length; i++) {
    assert.deepEqual(await read([frame.subarray(0, i), frame.subarray(i)]), input);
  }
  const result = await read(Array.from(frame, n => Uint8Array.of(n)));
  assert.equal(result.hints[0].body.buffer, result.staged[0].body.buffer);
  assert.deepEqual(result, input);
});

test("enforce per-file, log, envelope, count, identity and tenant limits", async () => {
  const max = { tenant: "a", staged: [item("a", 8191), item("b", 1)],
    hints: [item("c", 65536), item("d", 65536)] };
  assert.deepEqual(await read([encodePinnedPayload(max)]), max);
  for (const patch of [
    { staged: [] }, { staged: [item("a", 8192), item("b", 1)] },
    { hints: [item("c", 65537)] }, { hints: [item("a", 1)] },
    { hints: [item("c", 1), item("d", 1), item("e", 1)] },
    { hints: [{ ...item("z", 5), tenant: "b" }] }, { reader: "x".repeat(MAX_ENVELOPE) },
    { hints: [{ ...item("z", 5), body: 5 }] },
  ]) assert.throws(() => encodePinnedPayload({ ...max, ...patch }));
});

test("refuse truncation, extra bytes, invalid metadata and forged lengths", async () => {
  const frame = encodePinnedPayload(sample());
  for (const n of [0, 1, 7, 8, frame.length - 1]) await assert.rejects(read([frame.slice(0, n)]));
  await assert.rejects(read([frame, Uint8Array.of(0)]));
  for (const [offset, n] of [[0, 7], [0, MAX_ENVELOPE + 1], [4, 0], [4, frame.length]]) {
    const bytes = frame.slice();
    new DataView(bytes.buffer).setUint32(offset, n);
    await assert.rejects(read([bytes]));
  }
  const malformed = frame.slice();
  malformed[8] = 0xff;
  await assert.rejects(read([malformed]));
  const index = Buffer.from(frame).indexOf('"body":7');
  assert.ok(index > 8);
  for (const digit of ["6", "8"]) {
    const bytes = frame.slice();
    bytes[index + 7] = digit.charCodeAt(0);
    await assert.rejects(read([bytes]));
  }
  await assert.rejects(readPinnedPayload(new Request("https://test", { method: "POST", body: frame })));
});

test("reject oversized frames before continuing a stream and cancel the reader", async () => {
  let cancelled = false;
  const body = new ReadableStream({
    start(s) { s.enqueue(new Uint8Array(8).fill(255)); },
    cancel() { cancelled = true; },
  });
  await assert.rejects(readPinnedPayload({ headers: new Headers({ "content-type": PINNED_BINARY }), body }));
  assert.equal(cancelled, true);
  assert.equal(body.locked, false);
});

test("binary dispatch preserves final authorization and never retries as JSON", async () => {
  let sent = 0;
  const options = {
    catalog: { getByName: name => name }, catalogName: "a", signal: new AbortController().signal,
    binary: true, begin: async () => ({ ok: true }), prepare: async () => sample(),
    executor: { async fetch(url, init) {
      sent++;
      const req = new Request(url, { ...init, duplex: "half" });
      assert.deepEqual(await readPinnedPayload(req), sample());
      return Response.json({ n: 42 });
    } },
    verify: async r => ({ ok: r.n === 42, value: r.n }),
    finish: async () => false,
  };
  await assert.rejects(dispatchPinnedRead(options), /disclosure denied/);
  assert.equal(sent, 1);
  assert.equal(await dispatchPinnedRead({ ...options, finish: async () => true }), 42);
});
