import assert from "node:assert/strict";
import net from "node:net";
import { test } from "node:test";
import bridge from "./bridge.mjs";

globalThis.fetch = () => {
  throw new Error("real network denied");
};
net.Socket.prototype.connect = () => {
  throw new Error("real network denied");
};

test("only fixed GET and POST reach the stubbed private service binding", async () => {
  assert.throws(() => net.createConnection(9), /real network denied/);
  const headers = {
    "x-axon-execution-id": "attempt-1",
    "x-axon-door-secret": "test",
  };
  const observed = [];
  const env = {
    DOOR: {
      fetch(url, init) {
        observed.push({ url, ...init });
        return new Response(null, { status: 204 });
      },
    },
  };
  for (const method of ["GET", "POST"]) {
    assert.equal(
      (
        await bridge.fetch(
          new Request("http://127.0.0.1:18787/v1/query", {
            method,
            headers: { ...headers, host: "127.0.0.1:18787", "x-extra": "drop" },
          }),
          env,
        )
      ).status,
      204,
    );
  }
  for (const [url, init] of [
    ["http://localhost:18787/v1/query", {}],
    ["http://127.0.0.1:18787/v1/query?port=15000", {}],
    ["http://127.0.0.1:18787/scan", {}],
    ["http://127.0.0.1:18787/v1/query", { method: "DELETE" }],
    ["http://127.0.0.1:18787/v1/query", { headers: { host: "override" } }],
    ["http://127.0.0.1:18787/v1/query", { method: "POST", body: "payload" }],
  ]) {
    assert.equal(
      (
        await bridge.fetch(
          new Request(url, {
            ...init,
            headers: { ...headers, ...init.headers },
          }),
          env,
        )
      ).status,
      400,
    );
  }
  assert.deepEqual(
    observed,
    ["GET", "POST"].map((method) => ({
      url: "https://door.internal/v1/query",
      method,
      headers,
      redirect: "manual",
    })),
  );
});
