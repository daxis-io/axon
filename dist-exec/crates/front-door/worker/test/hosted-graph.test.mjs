// Use Wrangler's installed esbuild to resolve the hosted graph without executing a module.
import assert from "node:assert/strict";
import { readFile, mkdtemp, writeFile, rm } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";

const worker = dirname(dirname(fileURLToPath(import.meta.url)));
const { build } = createRequire(join(worker, "../../scan-leaf-worker/package.json"))("esbuild");

async function checkGraph(dir, entry) {
  const { metafile } = await build({
    absWorkingDir: dir, entryPoints: [entry], bundle: true, write: false, metafile: true,
    format: "esm", logLevel: "silent", logOverride: {
      "unsupported-dynamic-import": "error", "unsupported-require-call": "error",
    },
  });
  for (const [path, input] of Object.entries(metafile.inputs)) {
    assert.ok(!input.imports.some(i => i.external), `unresolved hosted import in ${path}`);
    assert.doesNotMatch(path, /(?:^|\/)local\.js$/);
    const source = await readFile(join(dir, path), "utf8");
    assert.doesNotMatch(source, /LOCAL_CONTAINER_STUBS|COORDINATOR_URL|NATIVE_EXECUTOR_URL|isLoopback/);
  }
}

test("the resolved hosted graph excludes every local stand-in", async () => {
  await checkGraph(worker, "src/index.js");
});

test("a transitive re-export is inspected even when tree-shaken", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "axon-hosted-graph-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  await writeFile(join(dir, "entry.js"), 'import "./middle.js";');
  await writeFile(join(dir, "middle.js"), 'export * from "./nested.js";');
  await writeFile(join(dir, "nested.js"), 'export const target = "COORDINATOR_URL";');
  await assert.rejects(checkGraph(dir, "entry.js"), /COORDINATOR_URL/);
});
