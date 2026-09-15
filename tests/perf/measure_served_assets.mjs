/** Qualification audit of immutable build assets fetched from their actual server. */
import { createHash } from "node:crypto";
import { readFile, readdir, writeFile } from "node:fs/promises";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { brotliCompressSync, constants, gzipSync } from "node:zlib";

export const WASM_BROTLI_LIMIT = 6_291_456;
const hash = (bytes) => createHash("sha256").update(bytes).digest("hex");

export async function auditServedAssets(dist, origin, fetchAsset = fetch) {
  const base = new URL(origin);
  if (
    !["http:", "https:"].includes(base.protocol) ||
    base.username ||
    base.password ||
    base.pathname !== "/" ||
    base.search ||
    base.hash
  ) {
    throw new Error(
      "Asset server must be an HTTP(S) origin without credentials, path, query, or fragment",
    );
  }
  const names = (
    await readdir(resolve(dist, "assets"), { withFileTypes: true })
  ).filter(
    (entry) =>
      entry.name.endsWith(".wasm") ||
      /^sandbox-query-(?:child-)?worker-[A-Za-z0-9_-]+\.js$/.test(entry.name),
  );
  if (names.some((entry) => !entry.isFile()))
    throw new Error("Build assets must be regular files");
  if (
    !names.some((entry) => entry.name.endsWith(".wasm")) ||
    !names.some((entry) => /^sandbox-query-worker-/.test(entry.name)) ||
    !names.some((entry) => /^sandbox-query-child-worker-/.test(entry.name))
  ) {
    throw new Error(
      "Build must contain WASM, coordinator worker, and child worker assets",
    );
  }
  const assets = [];
  for (const { name } of names.sort((a, b) =>
    a.name.localeCompare(b.name, "en"),
  )) {
    const path = `assets/${name}`;
    const expected = await readFile(resolve(dist, path));
    const url = new URL(path, base).href;
    const response = await fetchAsset(url, {
      redirect: "error",
      cache: "no-store",
      signal: AbortSignal.timeout(30_000),
    });
    if (response.status !== 200)
      throw new Error(`HTTP ${response.status} for ${path}`);
    const served = Buffer.from(await response.arrayBuffer());
    if (!served.equals(expected))
      throw new Error(`served bytes differ from build for ${path}`);
    const gzip = gzipSync(served, { level: 9 });
    const brotli = brotliCompressSync(served, {
      params: {
        [constants.BROTLI_PARAM_QUALITY]: 11,
        [constants.BROTLI_PARAM_LGWIN]: 22,
        [constants.BROTLI_PARAM_MODE]: constants.BROTLI_MODE_GENERIC,
      },
    });
    assets.push({
      path,
      url,
      kind: name.endsWith(".wasm") ? "wasm" : "worker_js",
      bytes: served.length,
      sha256: hash(served),
      gzip_bytes: gzip.length,
      gzip_sha256: hash(gzip),
      brotli_bytes: brotli.length,
      brotli_sha256: hash(brotli),
    });
  }
  const total = (kind) =>
    assets
      .filter((asset) => asset.kind === kind)
      .reduce((n, asset) => n + asset.brotli_bytes, 0);
  return {
    schema_version: 1,
    scope:
      "Decoded HTTP response bytes matched to dist; compression is locally derived, not observed wire transfer. Browser loading and execution require separate evidence",
    tools: {
      node: process.versions.node,
      zlib: process.versions.zlib,
      brotli: process.versions.brotli,
    },
    compression: {
      gzip_level: 9,
      gzip_mtime: 0,
      brotli_quality: 11,
      brotli_lgwin: 22,
      brotli_mode: "generic",
    },
    assets,
    wasm_brotli_limit_bytes: WASM_BROTLI_LIMIT,
    wasm_brotli_bytes: total("wasm"),
    worker_js_brotli_bytes: total("worker_js"),
    passed: total("wasm") <= WASM_BROTLI_LIMIT,
  };
}

if (
  process.argv[1] &&
  fileURLToPath(import.meta.url) === resolve(process.argv[1])
) {
  try {
    if (process.argv.length !== 5)
      throw new Error(
        "usage: node measure_served_assets.mjs <dist> <server-origin> <report.json>",
      );
    const report = await auditServedAssets(process.argv[2], process.argv[3]);
    await writeFile(process.argv[4], JSON.stringify(report, null, 2) + "\n", {
      flag: "wx",
    });
    if (!report.passed) process.exitCode = 1;
  } catch (error) {
    console.error(error instanceof Error ? error.message : String(error));
    process.exitCode = 1;
  }
}
