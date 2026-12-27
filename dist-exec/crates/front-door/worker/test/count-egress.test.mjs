import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createHmac } from "node:crypto";
import { once } from "node:events";
import { request } from "node:http";
import { readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { createInterface } from "node:readline";
import { test } from "node:test";

const require = createRequire(process.env.AXON_COUNT_RUNTIME_PACKAGE ??
  new URL("../../../scan-leaf-worker/package.json", import.meta.url));
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");
const target = "http://axon-count-dispatch.invalid/v3/count";
const key = Buffer.alloc(32, 7);
const owner = "a".repeat(64);
const profile = "b".repeat(64);
const fields = ["x-axon-count-signature-v1", "x-axon-count-profile-sha256", "x-axon-count-read-bytes"];
const sign = (body, digest = profile, allowance = "17000") => Object.fromEntries(fields.map((name, i) =>
  [name, [createHmac("sha256", key).update(`axon-count-dispatch-v1\n${owner}\n${digest}\n${allowance}\n`)
    .update(body).digest("hex"), digest, allowance][i]]));
const task = (scenario = "success", deadline = Date.now() + 8_000) => Buffer.from(
  `{ "contract_version":3, "identity":{"execution_id":"${"c".repeat(64)}"}, "deadline_at_ms":${deadline}, "scenario":"${scenario}" }\n`
);

async function fixture(t) {
  const source = await readFile(new URL("../src/count-egress.js", import.meta.url), "utf8");
  const envSource = await readFile(new URL("../src/count-authority-env.js", import.meta.url), "utf8");
  const modules = (contents = source) => [
    { type: "ESModule", path: "count-egress.js", contents },
    { type: "ESModule", path: "count-authority-env.js", contents: envSource },
  ];
  const calls = [];
  const accepted = [];
  const operations = [];
  const common = { compatibilityDate: "2026-11-01", modules: true };
  const binding = { COUNT_DISPATCH: { name: "authority", entrypoint: "CountDispatch" } };
  const enabled = { COUNT_STAGING_ENABLED: "1" };
  const authorityMode = { ...enabled, COUNT_AUTHORITY_ADMISSION: "1" };
  const mf = new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false },
    workers: [
      {
        ...common, name: "intercept",
        script: `export default { fetch(req, env) {
          if (req.headers.get("test-oversize") === "1") {
            // Build the oversized body inside workerd: a Node-side upload races the early 413 reply.
            const headers = new Headers(req.headers);
            for (const name of ["content-length", "test-oversize", "test-target"]) headers.delete(name);
            return env.egress.fetch(new Request(req.url, {
              method: req.method, headers, body: new Uint8Array(1024 * 1024 + 1), redirect: "manual",
            }));
          }
          return env[req.headers.get("test-target") ?? "egress"].fetch(req);
        } }`,
        serviceBindings: {
          ...Object.fromEntries(["egress", "disabled", "unbound", "budget", "missing-coordinator"].map(
            name => [name, { name, entrypoint: "CountEgress" }]
          )),
          start: { name: "launcher", entrypoint: "StartProbe" },
        },
      },
      { ...common, name: "egress", modules: modules(), serviceBindings: binding, bindings: enabled },
      { ...common, name: "budget", modules: modules(), bindings: authorityMode, serviceBindings: {
        ...binding, COUNT_ADMISSION_AUTHORITY: { name: "authority", entrypoint: "CountControlCoordinator" },
      } },
      { ...common, name: "missing-coordinator", modules: modules(), bindings: authorityMode, serviceBindings: binding },
      { ...common, name: "disabled", modules: modules(), serviceBindings: binding },
      { ...common, name: "unbound", modules: modules(), bindings: enabled },
      {
        ...common, name: "launcher", bindings: enabled, serviceBindings: {
          ...binding, COUNT_ADMISSION_AUTHORITY: { name: "authority", entrypoint: "CountControlCoordinator" },
        },
        durableObjects: { START_STATE: { className: "StartState", useSQLite: true } },
        modules: modules(source + `
          import { DurableObject } from "cloudflare:workers";

          export class StartProbe extends WorkerEntrypoint {
            async fetch(req) {
              const scenario = new URL(req.url).pathname.slice(1);
              return this.env.START_STATE.getByName(scenario).run(scenario);
            }
          }

          export class StartState extends DurableObject {
            async run(scenario) {
              const calls = [];
              const config = {
                COUNT_STAGING_ENABLED: scenario === "off" ? "0" : this.env.COUNT_STAGING_ENABLED,
                COUNT_DISPATCH: scenario === "unbound" ? undefined : this.env.COUNT_DISPATCH,
              };
              if (scenario.startsWith("authority")) {
                config.COUNT_AUTHORITY_ADMISSION = "1";
                config.COUNT_ADMISSION_AUTHORITY = this.env.COUNT_ADMISSION_AUTHORITY;
              }
              const inputs = { COUNT_LOOPBACK_LISTEN: "127.0.0.1:49152" };
              if (scenario === "authority-raw") inputs.CONTROL_AWS_ENDPOINT = "synthetic";
              if (scenario === "authority-mutation") inputs.LEAF_SHARED_SECRET = "test-shared";
              const handler = this.ctx.exports.CountEgress;
              const container = {
                images: { base: "test-image" },
                running: scenario === "running",
                start(options) {
                  calls.push(["start", options]);
                  this.running = true;
                },
              };
              const ctx = {
                container,
                exports: { CountEgress: scenario === "missing-export" ? undefined : handler },
                blockConcurrencyWhile: scenario === "missing-gate" ? undefined :
                  this.ctx.blockConcurrencyWhile.bind(this.ctx),
              };
              if (scenario !== "unsupported") {
                container.interceptOutboundHttp = async (host, entrypoint) => {
                  calls.push(["intercept", host, entrypoint === handler ? "named-egress" : "wrong"]);
                  await new Promise(resolve => setTimeout(resolve, 1));
                  if (scenario === "authority-mutation") inputs.CONTROL_AWS_ACCESS_KEY_ID = "synthetic";
                  if (scenario === "registration-fails") throw new Error("unsupported");
                  if (scenario === "running-during-registration") container.running = true;
                  if (scenario === "off-during-registration") config.COUNT_STAGING_ENABLED = "0";
                  if (scenario === "unbound-during-registration") delete config.COUNT_DISPATCH;
                };
              }
              const start = () => startCountContainer(ctx, config, inputs);
              if (scenario === "concurrent") {
                const results = await Promise.allSettled([start(), start()]);
                return Response.json({ calls, results: results.map(result => result.status) });
              }
              const [result] = await Promise.allSettled([start()]);
              return Response.json(calls, { status: result.status === "fulfilled" ? 200 : 503 });
            }
          }`),
      },
      {
        ...common, name: "authority",
        script: `import { WorkerEntrypoint } from "cloudflare:workers";
          export class CountDispatch extends WorkerEntrypoint {
            fetch(req) { return this.env.OBSERVE.fetch(req); }
          }
          export class CountControlCoordinator extends WorkerEntrypoint {
            async admit(request) { return this.operate("admit", request); }
            async bindDispatch(request) { return this.operate("bind", request); }
            async operate(route, request) {
              return (await this.env.OPERATIONS.fetch("http://ops/" + route, {
                method: "POST", body: JSON.stringify(request),
              })).json();
            }
          }
          export default { fetch() { throw new Error("wrong entrypoint"); } };`,
        serviceBindings: {
          OPERATIONS: async req => {
            operations.push({ route: new URL(req.url).pathname, body: await req.json() });
            return Response.json({ ok: true });
          },
          OBSERVE: async (req) => {
            assert.equal(req.url, target);
            assert.equal(req.method, "POST");
            for (const header of ["authorization", "cookie", "x-leaf-shared-secret", "x-forwarded-host"]) {
              assert.equal(req.headers.get(header), null);
            }
            const body = Buffer.from(await req.arrayBuffer());
            calls.push(body);
            const signed = sign(body);
            if (fields.some((name) => signed[name] !== req.headers.get(name))) {
              return Response.json({ error: "unauthorized" }, { status: 401 });
            }
            switch (JSON.parse(body).scenario) {
              case "grant": return Response.json({
                epoch: req.headers.get("x-axon-count-epoch"), generation: req.headers.get("x-axon-count-generation"),
              });
              case "stop": return Response.json({ error: "stopped" }, { status: 503 });
              case "redirect": return Response.redirect("http://unreachable.invalid/");
              case "large": return new Response(new Uint8Array(65537));
              default:
                accepted.push(body);
                return Response.json({ receipt: "test" }, {
                  headers: { "x-axon-export-metrics": "{}", "set-cookie": "untrusted=1" },
                });
            }
          },
        },
      },
    ],
  }));
  t.after(() => mf.dispose());
  return { mf, calls, accepted, operations };
}

function send(fetcher, url, body, headers = sign(body)) {
  return fetcher(url, { method: "POST", body, headers, redirect: "manual" });
}

test("pinned workerd uses only the named COUNT binding and preserves signed bytes", async (t) => {
  const { mf, calls, accepted } = await fixture(t);
  const sendWorker = mf.dispatchFetch.bind(mf);
  const body = task();
  const headers = { ...sign(body), authorization: "ignored", cookie: "ignored",
    "x-leaf-shared-secret": "ignored", "x-forwarded-host": "ignored" };
  const reply = await send(sendWorker, target, body, headers);
  assert.equal(reply.status, 200);
  assert.equal(reply.headers.get("x-axon-export-metrics"), "{}");
  assert.equal(reply.headers.get("set-cookie"), null);
  assert.deepEqual(await reply.json(), { receipt: "test" });
  assert.deepEqual(accepted, [body]);

  for (const url of [target + "?", target + "?a=1", target + "/", target.replace("invalid", "example"),
    target.replace("http:", "https:"), target.replace("/count", "/%63ount")]) {
    assert.equal((await send(sendWorker, url, body)).status, 404, url);
  }
  assert.equal((await sendWorker(target)).status, 404);
  assert.equal((await send(sendWorker, target, body, {})).status, 401);
  assert.equal((await send(sendWorker, target, Buffer.from("{"))).status, 400);
  // The oversized body is built inside workerd (see the intercept worker), so no Node-side upload can race the 413.
  const oversized = Buffer.alloc(1024 * 1024 + 1);
  const oversizedReply = await send(sendWorker, target, task(), { ...sign(oversized),
    "test-target": "egress", "test-oversize": "1" });
  assert.equal(oversizedReply.status, 413);
  assert.deepEqual(await oversizedReply.json(), { error: "body_too_large" });
  assert.equal((await send(sendWorker, target, task("success", 1))).status, 408);
  assert.equal((await send(sendWorker, target, task("success", Date.now() + 60_000))).status, 400);
  const egress = await mf.getWorker("egress");
  assert.equal((await send(egress.fetch.bind(egress), target, body)).status, 404);
  for (const name of ["disabled", "unbound"]) {
    assert.equal((await send(sendWorker, target, body, { ...headers, "test-target": name })).status, 503);
  }
  assert.equal(calls.length, 1);
  for (const [changedBody, changedHeaders] of [
    [Buffer.concat([body, Buffer.from(" ")]), headers],
    [body, { ...headers, [fields[0]]: "d".repeat(64) }],
    [body, { ...headers, [fields[1]]: "d".repeat(64) }],
    [body, { ...headers, [fields[2]]: "17001" }],
  ]) {
    assert.equal((await send(sendWorker, target, changedBody, changedHeaders)).status, 401);
  }
  assert.equal((await send(sendWorker, target, task("stop"))).status, 503);
  assert.equal((await send(sendWorker, target, task("redirect"))).status, 502);
  assert.equal((await send(sendWorker, target, task("large"))).status, 502);
  assert.deepEqual(accepted, [body]);
});

test("authority mode relays only the fixed operations and preserves both grant headers", async t => {
  const { mf, calls, operations } = await fixture(t);
  const sendWorker = mf.dispatchFetch.bind(mf);
  const deadline_at_ms = Date.now() + 8000;
  for (const [route, body] of [
    ["admit", { budget: { deadline_at_ms } }],
    ["bind", { deadline_at_ms }],
  ]) {
    const url = new URL("/v1/count-" + route, target).href;
    const wire = JSON.stringify(body);
    assert.equal((await send(sendWorker, url, wire, { "test-target": "egress" })).status, 404);
    assert.equal((await send(sendWorker, url, wire, { "test-target": "missing-coordinator" })).status, 503);
    assert.equal((await send(sendWorker, url + "?extra", wire, { "test-target": "budget" })).status, 404);
    assert.deepEqual(await (await send(sendWorker, url, wire, { "test-target": "budget" })).json(), { ok: true });
  }
  assert.deepEqual(operations, [
    { route: "/admit", body: { budget: { deadline_at_ms } } },
    { route: "/bind", body: { deadline_at_ms } },
  ]);
  const body = task("grant", deadline_at_ms);
  const headers = { ...sign(body), "test-target": "budget" };
  assert.equal((await send(sendWorker, target, body, headers)).status, 401);
  assert.deepEqual(calls, []);
  Object.assign(headers, { "x-axon-count-epoch": "2", "x-axon-count-generation": "7" });
  assert.deepEqual(await (await send(sendWorker, target, body, headers)).json(), { epoch: "2", generation: "7" });
  assert.deepEqual(await (await send(sendWorker, target, body, { ...headers, "test-target": "egress" })).json(),
    { epoch: null, generation: null });
  assert.deepEqual(calls, [body, body]);
});

async function startupFixture(t) {
  const { mf } = await fixture(t);
  const start = (scenario) => mf.dispatchFetch("http://local/" + scenario, {
    headers: { "test-target": "start" },
  });
  const intercept = ["intercept", "axon-count-dispatch.invalid", "named-egress"];
  const started = ["start", {
    image: "test-image", enableInternet: false,
    env: { COUNT_LOOPBACK_LISTEN: "127.0.0.1:49152", COUNT_STAGING_ENABLED: "1" },
  }];
  return { start, intercept, started };
}

test("Container startup requires its exact outbound intercept and disables Internet", async (t) => {
  const { start, intercept, started } = await startupFixture(t);
  const ready = await start("ready");
  assert.equal(ready.status, 200);
  assert.deepEqual(await ready.json(), [intercept, started]);
  for (const scenario of ["unsupported", "off", "running", "unbound", "missing-export", "missing-gate"]) {
    const denied = await start(scenario);
    assert.equal(denied.status, 503, scenario);
    assert.deepEqual(await denied.json(), [], scenario);
  }
  const failed = await start("registration-fails");
  assert.equal(failed.status, 503);
  assert.deepEqual(await failed.json(), [intercept]);
});

test("Container startup rechecks running state and configuration after registration", async (t) => {
  const { start, intercept } = await startupFixture(t);
  for (const scenario of ["running-during-registration", "off-during-registration",
    "unbound-during-registration"]) {
    const denied = await start(scenario);
    assert.equal(denied.status, 503, scenario);
    assert.deepEqual(await denied.json(), [intercept], scenario);
  }
});

test("the standalone authority launcher refuses raw settings and snapshots approved inputs", async t => {
  const { start, intercept } = await startupFixture(t);
  const refused = await start("authority-raw");
  assert.equal(refused.status, 503);
  assert.deepEqual(await refused.json(), []);
  const accepted = await start("authority-mutation");
  assert.equal(accepted.status, 200);
  const [registered, launch] = await accepted.json();
  assert.deepEqual(registered, intercept);
  assert.deepEqual(Object.keys(launch[1].env).sort(),
    ["COUNT_AUTHORITY_ADMISSION", "COUNT_LOOPBACK_LISTEN", "COUNT_STAGING_ENABLED", "LEAF_SHARED_SECRET"]);
});

test("the owning Durable Object serializes two Container starts", async (t) => {
  const { start, intercept, started } = await startupFixture(t);
  const concurrent = await start("concurrent");
  assert.equal(concurrent.status, 200);
  assert.deepEqual(await concurrent.json(), {
    calls: [intercept, started],
    results: ["fulfilled", "rejected"],
  });
});

test("native loopback reaches pinned workerd once and suppresses concurrent replays", {
  timeout: 20_000,
  skip: !process.env.AXON_COUNT_LOOPBACK_TEST_BIN && "set AXON_COUNT_LOOPBACK_TEST_BIN to the Rust test executable",
}, async (t) => {
  const { mf, calls, accepted } = await fixture(t);
  const intercept = await mf.ready;
  const child = spawn(process.env.AXON_COUNT_LOOPBACK_TEST_BIN,
    ["tests::serve_with_local_intercept", "--ignored", "--exact", "--nocapture"], {
      env: { ...process.env, AXON_COUNT_TEST_INTERCEPT: intercept.host },
      stdio: ["ignore", "pipe", "inherit"],
    });
  const closed = once(child, "close");
  t.after(async () => {
    child.kill();
    await closed;
  });
  const lines = createInterface({ input: child.stdout });
  const base = await (async () => {
    for await (const line of lines) {
      if (line.startsWith("COUNT_TEST_LISTEN=")) return "http://" + line.split("=")[1];
    }
    throw new Error("native loopback did not start");
  })();
  const body = task();
  const url = base + "/v3/count";
  const headers = { ...sign(body), "x-leaf-shared-secret": "ignored", cookie: "ignored" };
  const replies = await Promise.all([send(fetch, url, body, headers), send(fetch, url, body, headers)]);
  assert.deepEqual(replies.map(reply => reply.status).sort(), [200, 409]);
  assert.deepEqual(await replies.find(reply => reply.ok).json(), { receipt: "test" });
  assert.deepEqual(calls, [body]);
  assert.deepEqual(accepted, [body]);
  const raw = (path, headers) => new Promise((resolve, reject) => {
    const req = request(base, { method: "POST", path, headers }, reply => {
      reply.resume();
      resolve(reply.statusCode);
    });
    req.on("error", reject);
    req.end(body);
  });
  assert.equal(await raw("/v3/count?", headers), 404);
  assert.equal(await raw("/v3/count", { ...headers, host: "wrong.invalid" }), 404);
  assert.equal((await send(fetch, url, task("expired", 1))).status, 408);
  assert.equal((await send(fetch, url, task("future", Date.now() + 60_000))).status, 400);
  assert.equal(calls.length, 1);
});
