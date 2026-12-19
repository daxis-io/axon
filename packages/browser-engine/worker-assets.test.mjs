import assert from 'node:assert/strict';
import test from 'node:test';
import { checkWorkerAssets } from './worker-assets.mjs';

const worker = 'static/assets/worker.js';
const wasm = 'static/assets/engine.wasm';
const packaged = [worker, wasm];
const emitted = new Set([...packaged, 'static/assets/part.js', 'static/chunks/dep.bin']);

test('accepts packaged siblings and the wasm-bindgen import object', () => {
  checkWorkerAssets(
    'const imports = {"./engine_bg.js": {}}; new URL("./engine.wasm",import.meta.url);',
    worker,
    packaged,
    emitted,
  );
});

test('accepts a packaged module and unrelated remote data URL', () => {
  checkWorkerAssets(
    'import("./worker.js?v=1"); new URL("https://example.org/table");',
    worker,
    packaged,
    emitted,
  );
});

test('accepts runtime URLs for a public storage authority and its manifest', () => {
  checkWorkerAssets(
    'const root = new URL(`${storageHost(bucket, region)}/`); new URL("fixture-manifest.json", root);',
    worker,
    packaged,
    emitted,
  );
});

for (const js of [
  'import "./part.js";',
  'export { part } from "./part.js";',
  "import('./part.js?worker');",
  'import("./absent.js");',
  String.raw`import("./pa\u0072t.js");`,
  'new URL("../chunks/dep.bin", import.meta.url);',
  'new URL("chunks/part.js", import.meta.url);',
  'new URL(`./${name}.js`, import.meta.url);',
  'const deps = ["./part.js"];',
  'fetch("/chunks/dep.bin");',
  'new URL("/engine.wasm", import.meta.url);',
  'fetch("/assets/unexpected");',
]) {
  test(`rejects ${js}`, () => {
    assert.throws(() => checkWorkerAssets(js, worker, packaged, emitted), /asset reference/);
  });
}
