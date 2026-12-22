import assert from "node:assert/strict";
import { once } from "node:events";
import { connect } from "node:net";
import { test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { chunkSize, openClient, receive, startNode } from "./container.mjs";
import { assertComplete, mandatory } from "./run.mjs";

test(
  "reverse relay carries gRPC, multiplexes and releases a cancelled stream",
  { timeout: 10000 },
  async () => {
    const ports = { grpc: 0, reverse: 0, local: 0, control: 0 };
    const origin = await startNode("a", ports, "127.0.0.1");
    const peer = await startNode("b", ports, "127.0.0.1");
    const client = openClient(origin.ports.local);
    let reverse;
    let server;
    let closing = false;
    const socketError = (error) => {
      if (!closing || !["EPIPE", "ECONNRESET"].includes(error.code))
        throw error;
    };
    try {
      const disabled = await receive(
        client,
        { chunks: 1, seed: 1 },
        { timeout: 2000 },
      );
      assert.equal(disabled.code, 14);
      assert.equal(disabled.size, 0);
      client.close();

      reverse = connect(origin.ports.reverse, "127.0.0.1");
      reverse.on("error", socketError);
      assert.deepEqual((await once(reverse, "data"))[0], Buffer.from([1]));
      server = connect(peer.ports.grpc, "127.0.0.1");
      server.on("error", socketError);
      await once(server, "connect");
      reverse.write(Buffer.from([2]));
      reverse.pipe(server).pipe(reverse);
      for (let attempt = 0; !origin.stats.ready && attempt < 100; attempt++)
        await sleep(5);
      assert(origin.stats.ready);

      const relayed = openClient(origin.ports.local);
      try {
        const success = receive(relayed, { chunks: 32, seed: 1, group: 2 });
        const cancelled = receive(
          relayed,
          { chunks: 32, seed: 2, hold: true, group: 2 },
          { cancel: true },
        );
        const [a, b] = await Promise.all([success, cancelled]);
        assert.equal(a.code, 0);
        assert.equal(a.peer, "b");
        assert.equal(a.size, 32 * chunkSize);
        assert.match(a.senderSha256, /^[0-9a-f]{64}$/);
        assert.equal(a.senderSha256, a.sha256);
        assert.equal(a.sha256, a.expectedSha256);
        assert.equal(b.code, 1);
        assert.equal(b.peer, "b");
        assert.equal(b.size, chunkSize);
        assert.equal(origin.stats.paired, 1);
        assert.equal(peer.stats.peak, 2);
      } finally {
        closing = true;
        relayed.close();
      }
      for (
        let attempt = 0;
        (origin.stats.reverse || origin.stats.local || peer.stats.active) &&
        attempt < 100;
        attempt++
      ) {
        await sleep(5);
      }
      assert.equal(
        origin.stats.reverse + origin.stats.local + peer.stats.active,
        0,
      );
      assert.equal(peer.stats.cancelled, 1);
    } finally {
      closing = true;
      reverse?.destroy();
      server?.destroy();
      await Promise.all([origin.close(), peer.close()]);
    }
  },
);

test("suite rejects a missing or resource-gated 1 GiB transfer", () => {
  for (const [test, status] of [
    ["a-b-1024", "missing"],
    ["b-a-1024", "resource-gated"],
    ["a-b-native-2", "missing"],
  ]) {
    const receipts = new Map(mandatory.map((name) => [name, {}]));
    assert.doesNotThrow(() => assertComplete(receipts));
    if (status === "missing") receipts.delete(test);
    else receipts.set(test, { status });
    assert.throws(
      () => assertComplete(receipts),
      new RegExp(`Missing mandatory checks: ${test}`),
    );
  }
});
