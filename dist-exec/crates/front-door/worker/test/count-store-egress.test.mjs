import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { readFile } from "node:fs/promises";
import { request } from "node:http";
import { createRequire } from "node:module";
import { createInterface } from "node:readline";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";

const require = createRequire(process.env.AXON_COUNT_RUNTIME_PACKAGE ??
  new URL("../../../scan-leaf-worker/package.json", import.meta.url));
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");
const path = "/v1/count-store";
const probe = '{"op":"binding"}';
const host = role => `axon-count-store-${role}.invalid`;
const target = role => `http://${host(role)}${path}`;
const bound = (role, tag) => ({ status: "bound", role, root: `${role}/`, execution_id: `query-${tag}` });
const coordinator = bound("coordinator", "c");
const executor = bound("executor", "e");
const post = (fetcher, url, body = probe, headers) =>
  fetcher(url, { method: "POST", body, headers, redirect: "manual" });

async function fixture(t) {
  assert.equal(require("miniflare/package.json").version, "5.20261127.1-beta");
  assert.equal(require("workerd/package.json").version, "1.20261127.1");
  const source = await readFile(new URL("../src/count-store-egress.js", import.meta.url), "utf8");
  const common = { compatibilityDate: "2026-11-01", modules: true };
  const egress = (name, role, entrypoint) => {
    const label = role.toUpperCase();
    const handler = role === "coordinator" ? "CountCoordinatorStoreEgress" : "CountExecutorStoreEgress";
    return {
      ...common, name, script: source,
      serviceBindings: entrypoint ?
        { [`COUNT_${label}_STORE`]: { name: "store", entrypoint } } : {},
      handler,
    };
  };
  const handlers = [
    egress("coordinator", "coordinator", "CountCoordinatorStore"),
    egress("executor", "executor", "CountExecutorStore"),
    egress("wrong", "executor", "CountCoordinatorStore"),
    egress("missing", "executor"),
    egress("unbound", "executor", "Unbound"),
    egress("malformed", "executor", "Malformed"),
    egress("throwing", "executor", "Throwing"),
  ];
  const calls = [];
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  const mf = new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false },
    workers: [
      {
        ...common, name: "intercept",
        script: `export default { fetch(req, env) {
          switch (new URL(req.url).hostname) {
            case "${host("coordinator")}": return env.coordinator.fetch(req);
            case "${host("executor")}": return env.executor.fetch(req);
            default: return new Response(null, { status: 404 });
          }
        } } `,
        serviceBindings: Object.fromEntries(handlers.slice(0, 2).map(({ name, handler }) =>
          [name, { name, entrypoint: handler }])),
      },
      ...handlers.flatMap(({ handler, ...worker }) => [worker, {
        ...common, name: `direct-${worker.name}`,
        script: "export default { fetch(req, env) { return env.HANDLER.fetch(req); } }",
        serviceBindings: { HANDLER: { name: worker.name, entrypoint: handler } },
      }]),
      {
        ...common, name: "barrier", script: source,
        serviceBindings: {
          COUNT_COORDINATOR_STORE: { name: "store", entrypoint: "CountCoordinatorStore" },
          COUNT_EXECUTOR_STORE: { name: "store", entrypoint: "Blocked" },
        },
      },
      ...["coordinator", "executor"].map(role => ({
        ...common, name: `direct-barrier-${role}`,
        script: "export default { fetch(req, env) { return env.HANDLER.fetch(req); } }",
        serviceBindings: { HANDLER: {
          name: "barrier",
          entrypoint: role === "coordinator" ? "CountCoordinatorStoreEgress" : "CountExecutorStoreEgress",
        } },
      })),
      {
        ...common, name: "store",
        script: `
          import { WorkerEntrypoint } from "cloudflare:workers";
          class Store extends WorkerEntrypoint {
            async observe(role, args) {
              if (args.length) throw new Error("unexpected binding arguments");
              return this.env.OBSERVE.fetch("http://observe/" + role);
            }
            get() { throw new Error("unexpected object read"); }
            create() { throw new Error("unexpected object mutation"); }
          }
          export class CountCoordinatorStore extends Store {
            async binding(...args) {
              await this.observe("coordinator", args);
              return ${JSON.stringify(coordinator)};
            }
          }
          export class CountExecutorStore extends Store {
            async binding(...args) {
              await this.observe("executor", args);
              return ${JSON.stringify(executor)};
            }
          }
          export class Unbound extends Store {
            binding() { return { status: "unbound", reason: "count_store_disabled" }; }
          }
          export class Malformed extends Store {
            binding() { return { ...${JSON.stringify(executor)}, root: "a".repeat(4097) + "/" }; }
          }
          export class Throwing extends Store {
            binding() { throw new Error("test error"); }
          }
          export class Blocked extends Store {
            async binding(...args) {
              const result = await this.observe("blocked", args);
              if (!result.ok) throw new Error("late binding failure");
              return ${JSON.stringify(executor)};
            }
          }
          export default { fetch() { throw new Error("wrong entrypoint"); } };
        `,
        serviceBindings: { OBSERVE: async req => {
          const role = new URL(req.url).pathname.slice(1);
          calls.push(role);
          if (role === "blocked" && calls.length === 1) {
            entered.resolve();
            if (await release.promise === "reject") return new Response(null, { status: 500 });
          }
          return new Response(null, { status: 204 });
        } },
      },
    ],
  }));
  t.after(() => {
    release.resolve("reject");
    return mf.dispose();
  });
  const direct = async name => {
    const worker = await mf.getWorker(`direct-${name}`);
    return worker.fetch.bind(worker);
  };
  return { mf, calls, direct, entered: entered.promise, release: release.resolve };
}

test("fixed Worker handlers select only their own named binding on direct calls", async t => {
  const { calls, direct } = await fixture(t);
  const fetchExecutor = await direct("executor");
  const fetchCoordinator = await direct("coordinator");
  for (const [fetcher, role, expected] of [
    [fetchExecutor, "executor", executor], [fetchCoordinator, "coordinator", coordinator],
  ]) {
    const other = role === "executor" ? "coordinator" : "executor";
    const url = target(role);
    const reply = await post(fetcher, url, probe, {
      "x-forwarded-host": host(other), "x-role": other, "x-root": "other/", "x-execution": "other",
    });
    assert.equal(reply.status, 200);
    assert.equal(reply.headers.get("cache-control"), "no-store");
    assert.deepEqual(await reply.json(), expected);
    for (const invalid of [target(other), url + "?", url + "?role=" + other, url + "/",
      url.replace("http:", "https:"), url.replace("/v1", "/%761"), url.replace(path, "/v3/count")]) {
      assert.equal((await post(fetcher, invalid)).status, 404, invalid);
    }
    assert.equal((await fetcher(url)).status, 404);
    for (const body of ["", "{", '{"op":"get"}', '{"op":"head"}', '{"op":"list"}',
      '{"op":"create"}', '{"op":"cas"}', '{"op":"remove"}', '{"op":"binding","role":"coordinator"}',
      '{"op":"binding","root":"other/","execution_id":"other"}',
      '{"op":"binding","op":"binding"}', probe + " ", probe + " ".repeat(4096)]) {
      const denied = await post(fetcher, url, body);
      assert.ok([400, 413].includes(denied.status), body.slice(0, 80));
    }
  }
  assert.deepEqual(calls, ["executor", "coordinator"]);
  for (const [name, status] of [
    ["wrong", 502], ["unbound", 503], ["missing", 503], ["malformed", 502], ["throwing", 502],
  ]) {
    const reply = await post(await direct(name), target("executor"));
    assert.equal(reply.status, status, name);
    assert.equal(await reply.text(), "", name);
  }
  assert.deepEqual(calls, ["executor", "coordinator", "coordinator"]);
});

for (const result of ["resolve", "reject"]) {
  test(`Worker stays busy after a 408 until the RPC can ${result}`, { timeout: 10_000 }, async t => {
    const { calls, direct, entered, release } = await fixture(t);
    const executorFetch = await direct("barrier-executor");
    const coordinatorFetch = await direct("barrier-coordinator");
    const probeExecutor = () => post(executorFetch, target("executor"));
    const first = probeExecutor();
    await Promise.race([entered, first]);
    assert.deepEqual(calls, ["blocked"]);
    assert.equal((await probeExecutor()).status, 503);
    const timedOut = await first;
    assert.equal(timedOut.status, 408);
    assert.equal(await timedOut.text(), "");

    // The Store is still behind the barrier, even though the HTTP response completed.
    assert.equal((await probeExecutor()).status, 503);
    assert.deepEqual(calls, ["blocked"]);
    assert.deepEqual(await (await post(coordinatorFetch, target("coordinator"))).json(), coordinator);
    assert.deepEqual(calls, ["blocked", "coordinator"]);

    release(result);
    let reply = await probeExecutor();
    for (let i = 0; reply.status === 503 && i < 200; i++) {
      await delay(10);
      reply = await probeExecutor();
    }
    assert.equal(reply.status, 200);
    assert.deepEqual(await reply.json(), executor);
    assert.deepEqual(calls, ["blocked", "coordinator", "blocked"]);
  });
}

test("Worker rejects an oversized chunked probe and times out an unfinished body before RPC", {
  timeout: 10_000,
}, async t => {
  const { mf, calls, direct } = await fixture(t);
  const address = await mf.ready;
  const upload = finish => new Promise((resolve, reject) => {
    const req = request(address, {
      method: "POST", path, headers: { host: host("executor"), "transfer-encoding": "chunked" },
    }, reply => {
      reply.resume();
      resolve(reply.statusCode);
      req.destroy();
    });
    req.on("error", reject);
    req.write("{");
    if (finish) req.end(probe.slice(1) + " ");
  });

  assert.equal(await upload(true), 413);
  assert.equal(await upload(false), 408);
  assert.deepEqual(calls, []);
  const next = await post(await direct("executor"), target("executor"));
  assert.equal(next.status, 200);
  assert.deepEqual(await next.json(), executor);
  assert.deepEqual(calls, ["executor"]);
});

test("native loopback proves both pins with CountStoreClient.new_expecting", {
  timeout: 20_000,
  skip: !process.env.AXON_COUNT_BINDING_TEST_BIN && "set AXON_COUNT_BINDING_TEST_BIN to the Rust lib test executable",
}, async t => {
  const { mf, calls } = await fixture(t);
  const intercept = await mf.ready;
  const child = spawn(process.env.AXON_COUNT_BINDING_TEST_BIN,
    ["tests::serve_with_local_binding_intercepts", "--ignored", "--exact", "--nocapture"], {
      env: { ...process.env, AXON_COUNT_TEST_INTERCEPT: intercept.host },
      stdio: ["ignore", "pipe", "inherit"],
    });
  const closed = once(child, "close");
  t.after(async () => {
    child.kill();
    await closed;
  });
  const lines = createInterface({ input: child.stdout });
  const endpoints = new Map();
  for await (const line of lines) {
    if (!line.startsWith("BINDING_TEST_LISTEN=")) continue;
    const [hostname, address] = line.slice("BINDING_TEST_LISTEN=".length).split(" ");
    endpoints.set(hostname, `http://${address}`);
    if (endpoints.size === 2) break;
  }
  assert.equal(endpoints.size, 2);
  assert.deepEqual(calls, ["coordinator", "executor"]);
  for (const [role, expected] of [["coordinator", coordinator], ["executor", executor]]) {
    const base = endpoints.get(host(role));
    const url = base + path;
    const good = await post(fetch, url, probe, { "x-role": "other", "x-forwarded-host": "other" });
    assert.deepEqual(await good.json(), expected);
    assert.equal((await fetch(url)).status, 404);
    assert.equal((await post(fetch, url + "?role=other")).status, 404);
    assert.equal((await post(fetch, base + "/v3/count")).status, 404);
    assert.equal((await post(fetch, url, '{"op":"get"}')).status, 400);
    assert.equal((await post(fetch, url, probe + " ")).status, 413);
    const raw = (rawPath, headers) => new Promise((resolve, reject) => {
      const req = request(base, { method: "POST", path: rawPath, headers }, reply => {
        reply.resume();
        resolve(reply.statusCode);
      });
      req.on("error", reject);
      req.end(probe);
    });
    assert.equal(await raw(path + "?"), 404);
    assert.equal(await raw(path, { host: host("coordinator") }), 404);
    assert.equal(await raw(url), 404);
  }
  const stalledUpload = await new Promise((resolve, reject) => {
    const req = request(endpoints.get(host("executor")), {
      method: "POST", path, headers: { "content-length": probe.length },
    }, reply => {
      reply.resume();
      resolve(reply.statusCode);
      req.destroy();
    });
    req.on("error", reject);
    req.write("{");
  });
  assert.equal(stalledUpload, 408);
  assert.deepEqual(calls, ["coordinator", "executor", "coordinator", "executor"]);
});
