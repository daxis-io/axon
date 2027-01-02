// The bundled flechette and its license text must come from one installation. Runs the
// real build in a temporary copy of the tree, with a stub engine.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { cpSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { test } from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";

const repository = fileURLToPath(new URL("../../../../../", import.meta.url));
const worker = "dist-exec/crates/front-door/worker";
const flechette = "node_modules/@uwdata/flechette";
const installed = join(worker, "qualification/query-worker", flechette);

// A tree whose worker directory, an ancestor of the entry point, has its own flechette.
async function buildBesideCompetingCopy(t, { install }) {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "axon-query-build-")));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const write = (path, text) => {
    mkdirSync(dirname(join(root, path)), { recursive: true });
    writeFileSync(join(root, path), text);
  };
  const glue = "function run() { return arg0.fetch(arg1); }\nasync function __wbg_init() {}\n";
  const sha256 = text => createHash("sha256").update(text).digest("hex");
  write("engine/proof.js", glue);
  write("engine/proof_bg.wasm", "wasm");
  write("poc/roeap-browser/size/cloudflare.mjs",
    `export const pins = ${JSON.stringify({ glue: sha256(glue), compact: sha256("wasm") })};`);
  for (const path of ["src", "tools/build-query-worker.mjs", "package.json"]) {
    cpSync(join(repository, worker, path), join(root, worker, path), { recursive: true });
  }
  for (const path of ["LICENSE", "dist-exec/vendor/delta_kernel", "dist-exec/crates/scan-leaf-worker"]) {
    mkdirSync(dirname(join(root, path)), { recursive: true });
    symlinkSync(join(repository, path), join(root, path));
  }
  write(join(worker, flechette, "package.json"), '{ "name": "@uwdata/flechette", "type": "module", "exports": "./index.js" }');
  write(join(worker, flechette, "index.js"), 'export const tableFromIPC = () => "competing copy";');
  write(join(worker, flechette, "LICENSE"), "competing license");
  if (install) cpSync(join(repository, installed), join(root, installed), { recursive: true });
  const { buildQueryWorker } = await import(pathToFileURL(join(root, worker, "tools/build-query-worker.mjs")));
  return buildQueryWorker(join(root, "engine"));
}

test("the bundle and its license use the pinned flechette, not an ancestor's copy", async t => {
  const { script, notices } = await buildBesideCompetingCopy(t, { install: true });
  assert.ok(!script.includes("competing copy"), "bundled the ancestor's copy");
  assert.equal(notices["LICENSE.flechette"], readFileSync(join(repository, installed, "LICENSE"), "utf8"));
});

test("a missing flechette installation fails the bundle, even beside an ancestor's copy", async t => {
  await assert.rejects(buildBesideCompetingCopy(t, { install: false }), /Could not resolve .*query-worker\/node_modules\/@uwdata\/flechette/);
});
