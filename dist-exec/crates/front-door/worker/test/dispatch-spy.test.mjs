// Regression for the dispatch spies behind the native receiver test. Needs no native binary and always runs.
import assert from "node:assert/strict";
import http from "node:http";
import { test } from "node:test";
import { startDispatchSpy, waitUntil } from "../tools/dispatch-spy.mjs";

test("the dispatch spies answer and observe a real request on each endpoint", async t => {
  const spy = await startDispatchSpy(t);
  await spy.selfCheck();
  assert.equal(spy.total(), 0);
});

test("an upload aborted mid-body still counts as a dispatch", async t => {
  const spy = await startDispatchSpy(t);
  await spy.selfCheck();
  const { hostname, port, pathname } = new URL(`${spy.endpoints.leaf}/upload`);
  const client = http.request({
    hostname, port, path: pathname, method: "POST",
    headers: { "content-type": "application/octet-stream", "content-length": "1048576" },
  });
  client.on("error", () => {}); // the client-side abort surfaces here; expected
  client.on("response", response => response.resume());
  client.write("partial upload");
  await waitUntil(() => spy.counts.leaf.length === 1);
  client.destroy();
  await waitUntil(() => spy.counts.leaf[0].closed);
  assert.equal(spy.counts.leaf.length, 1, "the aborted upload must count exactly once");
  assert.equal(spy.counts.leaf[0].path, "/leaf/upload");
  assert.equal(spy.counts.leaf[0].complete, false, "the body never completed");
  assert.equal(spy.counts.leaf[0].aborted, true, "the close must be recorded as an abort");
  assert.equal(spy.counts.native.length, 0, "the reducer spy must not see the leaf request");
});
