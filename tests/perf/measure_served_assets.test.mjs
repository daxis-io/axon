import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtemp, mkdir, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
  auditServedAssets,
  WASM_BROTLI_LIMIT,
} from "./measure_served_assets.mjs";

async function fixture() {
  const root = await mkdtemp(join(tmpdir(), "axon-served-assets-"));
  await mkdir(join(root, "assets"));
  const files = new Map([
    ["assets/axon_engine-a1.wasm", Buffer.from([0, 97, 115, 109, 1, 0, 0, 0])],
    [
      "assets/sandbox-query-worker-a1.js",
      Buffer.from('new Worker("/assets/sandbox-query-child-worker-b2.js")'),
    ],
    [
      "assets/sandbox-query-child-worker-b2.js",
      Buffer.from('postMessage("ready")'),
    ],
  ]);
  for (const [path, bytes] of files) await writeFile(join(root, path), bytes);
  const fetchAsset = async (url) =>
    new Response(files.get(new URL(url).pathname.slice(1)));
  return { root, files, fetchAsset };
}

test("audits actual served bytes with separate WASM and worker JS totals", async () => {
  const f = await fixture();
  const report = await auditServedAssets(
    f.root,
    "http://127.0.0.1:4173",
    f.fetchAsset,
  );
  assert.equal(report.passed, true);
  assert.equal(report.wasm_brotli_limit_bytes, 6291456);
  assert.equal(report.assets.length, 3);
  const wasm = report.assets.find((asset) => asset.kind === "wasm");
  assert.equal(
    wasm.sha256,
    createHash("sha256").update(f.files.get(wasm.path)).digest("hex"),
  );
  assert.equal(report.wasm_brotli_bytes, wasm.brotli_bytes);
  assert.equal(
    report.worker_js_brotli_bytes,
    report.assets
      .filter((a) => a.kind === "worker_js")
      .reduce((n, a) => n + a.brotli_bytes, 0),
  );
  assert.deepEqual(
    await auditServedAssets(f.root, "http://127.0.0.1:4173", f.fetchAsset),
    report,
  );
});

test("rejects changed served bytes, HTTP failures, redirects, and missing workers", async () => {
  const f = await fixture();
  await assert.rejects(
    auditServedAssets(
      f.root,
      "http://127.0.0.1:4173",
      async () => new Response("stale"),
    ),
    /served bytes differ/,
  );
  await assert.rejects(
    auditServedAssets(
      f.root,
      "http://127.0.0.1:4173",
      async () => new Response("", { status: 404 }),
    ),
    /HTTP 404/,
  );
  await assert.rejects(
    auditServedAssets(
      f.root,
      "http://127.0.0.1:4173",
      async () =>
        new Response("", {
          status: 302,
          headers: { Location: "https://example.com" },
        }),
    ),
    /HTTP 302/,
  );
  const empty = await mkdtemp(join(tmpdir(), "axon-empty-assets-"));
  await mkdir(join(empty, "assets"));
  await assert.rejects(
    auditServedAssets(empty, "http://127.0.0.1:4173", f.fetchAsset),
    /WASM.*coordinator.*child/,
  );
});

test("an incompressible served WASM over the fixed ceiling fails and retains sizes", async () => {
  const f = await fixture();
  const bytes = createHash("shake256", { outputLength: WASM_BROTLI_LIMIT + 1 })
    .update("axon-served-assets-boundary-v1")
    .digest();
  f.files.set("assets/axon_engine-a1.wasm", bytes);
  await writeFile(join(f.root, "assets/axon_engine-a1.wasm"), bytes);
  const report = await auditServedAssets(
    f.root,
    "http://127.0.0.1:4173",
    f.fetchAsset,
  );
  assert.equal(report.passed, false);
  assert.ok(report.wasm_brotli_bytes > WASM_BROTLI_LIMIT);
  assert.ok(report.worker_js_brotli_bytes > 0);
  const smallWasm = Buffer.from([0, 97, 115, 109, 1, 0, 0, 0]);
  f.files.set("assets/axon_engine-a1.wasm", smallWasm);
  f.files.set("assets/sandbox-query-worker-a1.js", bytes);
  await writeFile(join(f.root, "assets/axon_engine-a1.wasm"), smallWasm);
  await writeFile(join(f.root, "assets/sandbox-query-worker-a1.js"), bytes);
  const jsOnly = await auditServedAssets(
    f.root,
    "http://127.0.0.1:4173",
    f.fetchAsset,
  );
  assert.equal(jsOnly.passed, true);
  assert.ok(jsOnly.worker_js_brotli_bytes > WASM_BROTLI_LIMIT);
});
