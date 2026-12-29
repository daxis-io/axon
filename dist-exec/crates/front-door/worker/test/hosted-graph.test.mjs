// Use Wrangler's installed esbuild to resolve the hosted graph without executing a module.
import assert from "node:assert/strict";
import { readFile, mkdtemp, writeFile, rm } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";

const worker = dirname(dirname(fileURLToPath(import.meta.url)));
const require = createRequire(join(worker, "../../scan-leaf-worker/package.json"));
const { build } = require("esbuild");
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");

async function checkGraph(dir, entry) {
  const { metafile } = await build({
    absWorkingDir: dir, entryPoints: [entry], bundle: true, write: false, metafile: true,
    format: "esm", external: ["cloudflare:workers"], logLevel: "silent", logOverride: {
      "unsupported-dynamic-import": "error", "unsupported-require-call": "error",
    },
  });
  for (const [path, input] of Object.entries(metafile.inputs)) {
    assert.ok(!input.imports.some(i => i.external && i.path !== "cloudflare:workers"), `unresolved hosted import in ${path}`);
    assert.doesNotMatch(path, /(?:^|\/)local\.js$/);
    const source = await readFile(join(dir, path), "utf8");
    assert.doesNotMatch(source, /LOCAL_CONTAINER_STUBS|COORDINATOR_URL|NATIVE_EXECUTOR_URL|isLoopback/);
  }
}

test("the resolved hosted graph excludes every local stand-in", async () => {
  await checkGraph(worker, "src/index.js");
});

test("the resolved private graph excludes every local stand-in", async () => {
  await checkGraph(worker, "src/index.private.js");
});

test("workerd preserves an execution's binding and answer across a SQLite restart", async t => {
  const dir = await mkdtemp(join(tmpdir(), "axon-query-replay-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const { outputFiles } = await build({
    absWorkingDir: worker, entryPoints: ["src/index.js"], bundle: true,
    format: "esm", write: false, external: ["cloudflare:workers"],
  });
  // Exercise the actual hosted Worker and Execution class. Only the container is a test double.
  const script = outputFiles[0].text + `
    export class CoordinatorProbe {
      constructor(ctx) { this.storage = ctx.storage; }
      async fetch(req) {
        const count = await this.storage.get("posts") ?? 0;
        if (req.method === "GET") return Response.json({ count });
        await this.storage.put("posts", count + 1);
        const { execution_id } = await req.json();
        return Response.json({ state: "published", execution_id, manifest: { seal: "test" } });
      }
    }
  `;
  const start = () => new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", cf: false, telemetry: { enabled: false },
    resourcePersistencePath: dir,
    workers: [{
      name: "replay", compatibilityDate: "2026-11-01", modules: true,
      script, r2Buckets: ["CONTROL"],
      durableObjects: {
        EXECUTION: { className: "Execution", useSQLite: true },
        COORDINATOR: { className: "CoordinatorProbe", useSQLite: true },
      },
      bindings: {
        COORDINATOR_SECRET: "coordinator", ALLOW_HOSTED: "1", SPEND_CAP_USD: "1",
        STOP_OWNER: "test", CLOUDFLARE_ACCOUNT_ID: "0".repeat(32), OUTPUT_URI_PREFIX: "r2://exchange/test/",
        CONTROL_BUCKET: "control", BUCKET_ALLOWLIST: "exchange,control",
      },
    }],
  }));
  const headers = { "x-axon-coordinator-secret": "coordinator", "content-type": "application/json" };
  const send = (mf, version) => mf.dispatchFetch("https://door/v1/queries", {
    method: "POST", headers, body: JSON.stringify({
      execution_id: "orders", deadline_ms: 60000,
      query: { kind: "aggregate", spec: { input: { table: "orders", snapshot_version: version } } },
    }),
  });
  const first = start();
  let answer;
  try {
    const result = await send(first, 0);
    assert.equal(result.status, 200);
    answer = await result.json();
    assert.equal(answer.manifest.seal, "test");
  } finally {
    await first.dispose();
  }
  const second = start();
  try {
    const changed = await send(second, 1);
    assert.equal(changed.status, 409);
    assert.deepEqual(await changed.json(), { error: "execution_conflict" });
    assert.deepEqual(await (await send(second, 0)).json(), answer);
    const calls = await second.dispatchFetch("https://door/v1/metrics", { headers });
    assert.deepEqual(await calls.json(), { count: 1 });
  } finally {
    await second.dispose();
  }
});

test("a transitive re-export is inspected even when tree-shaken", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "axon-hosted-graph-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  await writeFile(join(dir, "entry.js"), 'import "./middle.js";');
  await writeFile(join(dir, "middle.js"), 'export * from "./nested.js";');
  await writeFile(join(dir, "nested.js"), 'export const target = "COORDINATOR_URL";');
  await assert.rejects(checkGraph(dir, "entry.js"), /COORDINATOR_URL/);
});

test("pinned workerd routes a bound status check to the named entrypoint", async () => {
  const { outputFiles } = await build({
    absWorkingDir: worker, entryPoints: ["src/index.js"], bundle: true,
    format: "esm", write: false, external: ["cloudflare:workers"],
  });
  const root = "r2://exchange/bench/";
  const mf = new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", cf: false, telemetry: { enabled: false },
    workers: [
      {
        name: "scan", compatibilityDate: "2026-11-01", modules: true,
        script: 'export default { fetch(req, env) { return env.STOP_STATUS.fetch("https://stop.internal/v1/status", { cache: "no-store", redirect: "manual" }); } }',
        serviceBindings: { STOP_STATUS: { name: "front-door", entrypoint: "StopStatus" } },
      },
      {
        name: "front-door", compatibilityDate: "2026-11-01", modules: true,
        script: outputFiles[0].text, r2Buckets: ["CONTROL"],
        bindings: {
          ALLOW_HOSTED: "1", SPEND_CAP_USD: "1", STOP_OWNER: "test",
          CLOUDFLARE_ACCOUNT_ID: "0".repeat(32), OUTPUT_URI_PREFIX: root,
          CONTROL_BUCKET: "control", BUCKET_ALLOWLIST: "exchange,control",
        },
      },
    ],
  }));
  try {
    const absent = await mf.dispatchFetch("http://localhost/");
    assert.equal(absent.status, 204);
    assert.equal(absent.headers.get("x-axon-stop-root-v1"), root);
    const control = await mf.getR2Bucket("CONTROL", "front-door");
    await control.put("bench/_ops/stop.json", "{}");
    assert.equal((await mf.dispatchFetch("http://localhost/")).status, 423);
  } finally {
    await mf.dispose();
  }
});

test("pinned workerd routes intercepted tasks and COUNT through the fixed adapters", async () => {
  const { outputFiles } = await build({
    absWorkingDir: worker, entryPoints: ["src/index.private.js"], bundle: true,
    format: "esm", write: false, external: ["cloudflare:workers"],
  });
  const common = { compatibilityDate: "2026-11-01", modules: true };
  const echo = `async fetch(req) {
    return Response.json({ method: req.method, path: new URL(req.url).pathname,
      secret: req.headers.get("x-leaf-shared-secret"), extra: req.headers.get("x-extra"), body: await req.text() });
  }`;
  const hostedVars = {
    ALLOW_HOSTED: "1", SPEND_CAP_USD: "1", STOP_OWNER: "test", CLOUDFLARE_ACCOUNT_ID: "0".repeat(32),
    OUTPUT_URI_PREFIX: "r2://exchange/bench/", CONTROL_BUCKET: "control", BUCKET_ALLOWLIST: "exchange,control,fixtures",
    TABLE_URI_PREFIX: "r2://fixtures/tiny/", TABLES_CATALOG: "fact=r2://fixtures/tiny/fact/",
    LEAF_SHARED_SECRET: "leaf-secret",
  };
  const mf = new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", cf: false, telemetry: { enabled: false },
    workers: [
      {
        ...common, name: "leaf",
        script: `const echo = { ${echo} };
          export default { async fetch(req) {
            const url = new URL(req.url);
            if (url.pathname !== "/v3/count") return echo.fetch(req);
            if (url.searchParams.has("redirect")) return Response.redirect("http://127.0.0.1:1/redirect-target", 307);
            return new Response(await req.arrayBuffer(), { headers: {
              "x-count-signature": req.headers.get("x-axon-count-signature-v1"),
              "x-count-query": url.search,
              "x-axon-export-metrics": "count-metrics",
            } });
          } }`,
      },
      {
        ...common, name: "door", script: `${outputFiles[0].text}\nexport class TaskProbe { ${echo} }`, r2Buckets: ["CONTROL"],
        bindings: { ...hostedVars, PRIVATE_M3: "1" },
        serviceBindings: { LEAF: "leaf" },
        durableObjects: { NATIVE_EXECUTOR: "TaskProbe" },
      },
      {
        // Stands in for the container's intercept: it can reach only the named adapter entrypoint.
        ...common, name: "container",
        script: 'export default { fetch(req, env) { return (new URL(req.url).hostname === "axon-native.internal" ? env.NATIVE : env.LEAF).fetch(req); } }',
        serviceBindings: {
          LEAF: { name: "door", entrypoint: "LeafOutbound" },
          NATIVE: { name: "door", entrypoint: "NativeOutbound" },
        },
      },
      {
        ...common, name: "closed", script: outputFiles[0].text, r2Buckets: ["CONTROL"],
        bindings: hostedVars,
      },
      {
        ...common, name: "closed-container",
        script: 'export default { fetch(req, env) { return env.OUT.fetch(req); } }',
        serviceBindings: { OUT: { name: "closed", entrypoint: "LeafOutbound" } },
      },
    ],
  }));
  try {
    const container = await mf.getWorker("container");
    for (const role of ["leaf", "native"]) {
      const response = await container.fetch(`http://axon-${role}.internal/v3/tasks`, {
        method: "POST", headers: { "x-leaf-shared-secret": "leaf-secret", "content-type": "application/json", "x-extra": "1" }, body: "{}",
      });
      assert.deepEqual(await response.json(), { method: "POST", path: "/v3/tasks", secret: "leaf-secret", extra: null, body: "{}" });
    }
    const count = (query) => container.fetch(`http://axon-leaf.internal/v3/count?${query}`, {
      method: "POST", redirect: "follow",
      headers: { "content-type": "application/json", "x-axon-count-signature-v1": "test-signature" },
      body: '{"t":"é"}\n',
    });
    const success = await count("run=1");
    assert.equal(success.status, 200);
    assert.equal(success.headers.get("x-count-signature"), "test-signature");
    assert.equal(success.headers.get("x-count-query"), "?run=1");
    assert.equal(success.headers.get("x-axon-export-metrics"), "count-metrics");
    assert.equal(await success.text(), '{"t":"é"}\n');
    const redirect = await count("redirect=1");
    assert.equal(redirect.status, 502);
    assert.equal(redirect.headers.get("location"), null);
    assert.deepEqual(await redirect.json(), { error: "task_redirect" });
    assert.equal((await container.fetch("http://example.com/v3/tasks", { method: "POST", body: "x" })).status, 403);
    // Without PRIVATE_M3 and a LEAF binding the adapter fails closed.
    const closed = await mf.getWorker("closed-container");
    const refused = await closed.fetch("http://axon-leaf.internal/v3/tasks", { method: "POST", body: "x" });
    assert.equal(refused.status, 503);
  } finally {
    await mf.dispose();
  }
});

test("the dedicated COUNT worker exposes only its named RPC", async (t) => {
  const leaf = join(worker, "../../scan-leaf-worker");
  const secret = "ordinary-leaf-secret";
  const mf = new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", cf: false, telemetry: { enabled: false },
    workers: [
      {
        name: "caller", compatibilityDate: "2026-11-01", modules: true,
        script: `export default { async fetch(req, env) {
          if (new URL(req.url).pathname === "/named") {
            return env.NAMED.runCount(new Uint8Array([1]), "verified-reservation");
          }
          return env.DEFAULT.fetch(req);
        } }`,
        serviceBindings: { DEFAULT: "leaf", NAMED: { name: "leaf", entrypoint: "CountLeaf" } },
      },
      {
        name: "leaf", compatibilityDate: "2026-11-01", modulesRoot: leaf,
        modules: [
          { type: "ESModule", path: join(leaf, "private-count.js") },
          { type: "ESModule", path: join(leaf, "build/index.js"), contents: `export default class {
            constructor(ctx, env) { this.env = env; }
            fetch(req) { return Response.json({ path: new URL(req.url).pathname,
              reservation: this.env.COUNT_READ_RESERVATION_V1 }); }
          }` },
        ],
        bindings: { LEAF_SHARED_SECRET: secret },
      },
    ],
  }));
  t.after(() => mf.dispose());
  for (const path of ["/scan", "/v3/tasks", "/v3/count", "/healthz"]) {
    const reply = await mf.dispatchFetch(`http://localhost${path}`, {
      method: "POST", headers: { "x-leaf-shared-secret": secret }, body: "{}",
    });
    assert.equal(reply.status, 404, path);
  }
  assert.deepEqual(await (await mf.dispatchFetch("http://localhost/named")).json(), {
    path: "/v3/count", reservation: "verified-reservation",
  });
});
