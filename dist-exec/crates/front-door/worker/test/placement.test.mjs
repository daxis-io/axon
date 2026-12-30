// Check the actual Execution and PlacementHints DO boundary under workerd.
// Intercept the loopback coordinator at the Worker boundary. No remote calls.
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

const require = createRequire(new URL("../../../scan-leaf-worker/package.json", import.meta.url));
const { build } = require("esbuild");
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");
const secret = "test-only";

// q-1 and q-9 collide on the same primary at both widths. At eight,
// the primary and the alternate for q-9 are both outside the hosted pool.
for (const [width, primary, alternate] of [[4, "7002", "7001"], [8, "7006", "7007"]]) {
  test(`workerd width ${width} retains a secondary owner after refusal and replay`, { timeout: 15000 },
    () => verifyAlternate(width, primary, alternate));
}

async function verifyAlternate(width, primary, alternate) {
  const { outputFiles } = await build({
    entryPoints: [fileURLToPath(new URL("../src/local.js", import.meta.url))],
    bundle: true, format: "esm", write: false, external: ["cloudflare:workers"],
  });
  const entered = Promise.withResolvers();
  const released = Promise.withResolvers();
  const calls = [];
  let attempts = 0;
  const mf = new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", cf: false, telemetry: { enabled: false },
    workers: [{
      name: "door", compatibilityDate: "2026-11-01", modules: true,
      script: outputFiles[0].text, r2Buckets: ["CONTROL"],
      durableObjects: {
        EXECUTION: { className: "Execution", useSQLite: true },
        COORDINATOR: { className: "CoordinatorContainer", useSQLite: true },
        PLACEMENT_HINTS: { className: "PlacementHints", useSQLite: true },
      },
      bindings: {
        LOCAL_CONTAINER_STUBS: "1", COORDINATOR_SECRET: secret, OUTPUT_URI_PREFIX: "s3://exchange/revenue/",
        COORDINATOR_INSTANCES: String(width), COORDINATOR_PLACEMENT: "two-choice",
        COORDINATOR_URLS: JSON.stringify(Array.from({ length: width }, (_, i) => "http://127.0.0.1:" + (7000 + i))),
      },
      async outboundService(req) {
        const { execution_id } = await req.json();
        const port = new URL(req.url).port;
        calls.push([execution_id, port]);
        if (execution_id === "q-1") {
          entered.resolve();
          await released.promise;
        } else if (++attempts === 1) {
          return Response.json({ error: "busy", detail: { retryable: true } }, { status: 503 });
        }
        return Response.json({ state: "published", execution_id, port });
      },
    }],
  }));
  const submit = async id => {
    const response = await mf.dispatchFetch("http://localhost/v1/queries", {
      method: "POST",
      headers: { "x-axon-coordinator-secret": secret, "content-type": "application/json" },
      body: JSON.stringify({ execution_id: id, deadline_ms: 10000, query: {} }),
    });
    return { status: response.status, answer: await response.json() };
  };
  try {
    const held = submit("q-1");
    await Promise.race([entered.promise, held.then(() => assert.fail("first submission was not held"))]);
    assert.equal((await submit("q-1")).status, 409);
    assert.equal((await submit("q-9")).status, 503);
    released.resolve();
    assert.equal((await held).answer.port, primary);
    const retry = await submit("q-9");
    assert.equal(retry.status, 200);
    assert.equal(retry.answer.port, alternate);
    assert.deepEqual(await submit("q-9"), retry);
    assert.deepEqual(calls, [["q-1", primary], ["q-9", alternate], ["q-9", alternate]]);
  } finally {
    released.resolve();
    await mf.dispose();
  }
}
