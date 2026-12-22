import assert from "node:assert/strict";
import { test } from "node:test";
import { canonical } from "../offline-width-one-worker-bridge/wire.mjs";
import templates from "../ballista-width-one-bridge/setup/bindings.json" with { type: "json" };
import {
  DOOR_HEADER,
  DOOR_ORIGIN,
  DOOR_PATH,
  ID_HEADER,
  doorRequest,
  expectedAnswer,
  scanTask,
  stopError,
  typedAnswer,
} from "./contract.mjs";

const url = DOOR_ORIGIN + DOOR_PATH;
const headers = { [DOOR_HEADER]: "fixture", [ID_HEADER]: "run" };
const env = { DOOR_SECRET: "fixture" };

test("fixed door envelope refuses destinations and proxy headers", async () => {
  assert.equal(await doorRequest(new Request(url, { headers }), env), "run");
  assert.equal(
    await doorRequest(
      new Request(url, { method: "POST", body: "", headers }),
      env,
    ),
    "run",
  );
  const connect = {
    url,
    method: "CONNECT",
    headers: new Headers(headers),
    body: null,
  };
  assert.deepEqual(await (await doorRequest(connect, env)).json(), {
    error: "request_refused",
  });
  for (const [target, init] of [
    [url + "?port=15000", {}],
    [DOOR_ORIGIN + "/healthz", {}],
    ["https://door.internal:15000/v1/query", {}],
    ...[
      "host",
      "upgrade",
      "forwarded",
      "x-forwarded-host",
      "x-original-url",
    ].map((header) => [url, { headers: { [header]: "example" } }]),
    [url, { method: "POST", body: "{}" }],
  ]) {
    const response = await doorRequest(
      new Request(target, {
        ...init,
        headers: { ...headers, ...init.headers },
      }),
      env,
    );
    assert.equal(response.status, 400);
    assert.deepEqual(await response.json(), { error: "request_refused" });
  }
});

test("exact task templates only allow the sealed assignment identity fields", () => {
  for (const [partition, template] of templates.entries()) {
    const identity = {
      query_id: "one",
      task_id: `p${partition}-s1-0-t${partition}`,
      attempt: 0,
    };
    const request = { ...template, ...identity };
    assert.deepEqual(scanTask(canonical(request)), { partition, ...identity });
    for (const change of [
      { attempt: 1 },
      { task_id: "p2-s1-0-t1" },
      { projection: [] },
      { extra: null },
    ]) {
      assert.equal(scanTask(canonical({ ...request, ...change })), null);
    }
    assert.equal(scanTask(canonical(request) + " "), null);
  }
});

test("oracle includes types, nullability and exact ordered values", () => {
  const changed = structuredClone(expectedAnswer);
  changed.schema[1][1] = "Float64";
  assert.ok(typedAnswer(expectedAnswer));
  assert.equal(typedAnswer(changed), false);
  changed.schema = expectedAnswer.schema;
  changed.rows.reverse();
  assert.equal(typedAnswer(changed), false);
});

test("door secret refuses missing and wrong credentials", async () => {
  for (const supplied of [undefined, "wrong"]) {
    const authorization = { [ID_HEADER]: "run" };
    if (supplied !== undefined) authorization[DOOR_HEADER] = supplied;
    const response = await doorRequest(
      new Request(url, { headers: authorization }),
      env,
    );
    assert.equal(response.status, 401);
    assert.deepEqual(await response.json(), { error: "unauthorized" });
  }
});

test("STOP requires the matching root, an expected status, and a timely reply", async () => {
  const root = "r2://ballista-output/qualification/";
  for (const [status, reportedRoot, reason] of [
    [204, root, null],
    [423, root, "stopped"],
    [204, "r2://other-output/qualification/", "stop_unknown"],
    [200, root, "stop_unknown"],
  ]) {
    const response = new Response(null, {
      status,
      headers: { "x-axon-stop-root-v1": reportedRoot },
    });
    assert.equal(
      await stopError({
        OUTPUT_URI_PREFIX: root,
        STOP_STATUS: { fetch: () => response },
      }),
      reason,
    );
  }
  assert.equal(
    await stopError({
      OUTPUT_URI_PREFIX: root,
      STOP_STATUS: { fetch: () => new Promise(() => {}) },
    }),
    "stop_unknown",
  );
});
