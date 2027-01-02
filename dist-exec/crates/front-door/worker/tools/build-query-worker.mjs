// Bundle the private query Worker with the pinned compact engine.
// Usage: node tools/build-query-worker.mjs <engine directory> <new output directory>
// The engine directory is the output of poc/roeap-browser/size/cloudflare.mjs.
import { createHash } from "node:crypto";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { pins } from "../../../../../poc/roeap-browser/size/cloudflare.mjs";

const { build } = createRequire(new URL("../../../scan-leaf-worker/package.json", import.meta.url))("esbuild");
// Separate from the shared toolchain, whose lockfile existing qualifications pin. An explicit
// path, for code and license alike: a search could find another copy in a parent directory.
const flechette = fileURLToPath(new URL("../qualification/query-worker/node_modules/@uwdata/flechette", import.meta.url));
const repository = new URL("../../../../../", import.meta.url);
// Uncompressed, on every plan. There is no compressed limit.
// https://developers.cloudflare.com/workers/platform/limits/#worker-size
export const MAX_WORKER_BYTES = 64 * 1024 * 1024;

function pinned(directory, file, pin) {
  const bytes = readFileSync(join(directory, file));
  if (createHash("sha256").update(bytes).digest("hex") !== pins[pin]) throw new Error("Unexpected SHA-256 for " + file);
  return bytes;
}

// The generated glue keeps one instance in module scope and calls the global
// fetch. Wrap it so that each call creates separate state and a private fetch.
function wrapGlue(source) {
  const end = source.indexOf("async function __wbg_init");
  const call = "arg0.fetch(arg1)";
  if (end < 0 || source.split(call).length !== 2) throw new Error("Unexpected engine glue");
  return "export function bind(fetch) {\n" +
    source.slice(0, end).replaceAll(/^export /gm, "").replace(call, "fetch(arg1)") +
    "\nreturn { facade_query, initSync };\n}";
}

export async function buildQueryWorker(engine) {
  const glue = wrapGlue(pinned(engine, "proof.js", "glue").toString());
  const wasm = pinned(engine, "proof_bg.wasm", "compact");
  const { outputFiles } = await build({
    entryPoints: [fileURLToPath(new URL("../src/query-worker.js", import.meta.url))],
    alias: { "@uwdata/flechette": flechette },
    bundle: true, format: "esm", target: "es2022", minify: true, write: false,
    external: ["cloudflare:workers", "./engine.wasm"],
    plugins: [{ name: "axon-query-glue", setup(build) {
      build.onResolve({ filter: /^axon-query-glue$/ }, ({ path }) => ({ path, namespace: "glue" }));
      build.onLoad({ filter: /.*/, namespace: "glue" }, () => ({ contents: glue }));
    } }],
  });
  const script = outputFiles[0].text;
  const text = path => readFileSync(path, "utf8");
  const kernel = new URL("dist-exec/vendor/delta_kernel/", repository);
  // Every notice this repository has for the bundle. QUERY.md lists what is missing.
  const notices = {
    "LICENSE.axon": text(new URL("LICENSE", repository)),
    "LICENSE.delta_kernel": text(new URL("LICENSE", kernel)),
    "NOTICE.delta_kernel": text(new URL("NOTICE", kernel)),
    "LICENSE.flechette": text(join(flechette, "LICENSE")),
  };
  return { script, wasm, notices, bytes: Buffer.byteLength(script) + wasm.length };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const [engine, out] = process.argv.slice(2);
  if (!engine || !out) throw new Error("Specify the engine directory and a new output directory");
  const { script, wasm, notices, bytes } = await buildQueryWorker(engine);
  if (bytes > MAX_WORKER_BYTES) throw new Error("Worker exceeds the size limit");
  mkdirSync(out);
  writeFileSync(join(out, "worker.js"), script);
  writeFileSync(join(out, "engine.wasm"), wasm);
  for (const [file, notice] of Object.entries(notices)) writeFileSync(join(out, file), notice);
  console.log({ bytes, limit: MAX_WORKER_BYTES });
}
