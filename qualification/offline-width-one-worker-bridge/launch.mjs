import assert from "node:assert/strict";
import {execFileSync} from "node:child_process";
import {createHash, randomBytes} from "node:crypto";
import {lstat, mkdtemp, readFile, readdir, realpath, rm, stat, writeFile} from "node:fs/promises";
import {createRequire} from "node:module";
import {join, resolve} from "node:path";
import {setTimeout as delay} from "node:timers/promises";
import {fileURLToPath} from "node:url";
import {canonical, OUTPUT_ROOT, TABLE_ROOT} from "./wire.mjs";

export const sha = bytes => createHash("sha256").update(bytes).digest("hex");
const here = fileURLToPath(new URL(".", import.meta.url));
const prior = join(here, "../ballista-axon-wasm-linux");
const archiveHash = "09facf3cc38f90812fcab603abf16359c58506c9ac4574b9ea66b330874c5711";
const leafArtifactHash = "5163d3f2ac457b0f383138bcff887464c31fe4f3c525664edf8af92cc727b342";
const leafInputs = [
  {file: "read-gate.mjs", type: "ESModule", source: prior,
    hash: "4535094911fac0d37c1422c996fe193886138de68b4c32ea0260b84f23e78d0c"},
  {file: "index.js", type: "ESModule",
    hash: "1c43fac5966754611331e37102b9b0ed5a0bcf137d260b092a0bc94c1b8030cf"},
  {file: "index_bg.wasm", type: "CompiledWasm",
    hash: "a923a1c9ddda9a78cc680ece66b2a807754f8d6494ed7c5ab6fff2e6aa0d8761"},
  {file: "observe-settlement.mjs", type: "ESModule", source: prior,
    hash: "e7dd129c5c0cf4b7e3da7e86d1ed070578d657161fb0f8ba16085d72453850e9"},
];
const templateHashes = [
  "7d68e4d487da411728a765c0518c99c86628da19f6d7dda0ba2ac3019dce3a10",
  "6a7f0f83f00fb5624dc67892b8c9c8957655bf4a086bcb0e154079dea92dcb89",
];
const runtimeHashes = {
  "darwin-arm64": "65e53b4ffc93678624171495755946060eb1ddb9ed1c483b152a6fe577d1755d",
  "linux-x64": "7dbf1dce2e78e10ec18dbe75a1907847a08d44c2c5052b07408dab9e94bae096",
};

async function verified(path, hash) {
  const bytes = await readFile(path);
  assert.equal(sha(bytes), hash, path);
  return bytes;
}

async function inputs(setup, archive, scratch) {
  const manifest = await verified(join(setup, "SHA256SUMS"),
    "9e424430938180ae8362124e1e0a51355c4bbe921ef8a1564d6745aa450b5e24");
  const files = new Map(await Promise.all(manifest.toString().trim().split("\n").map(async line => {
    const [hash, path] = line.trim().split(/\s+/);
    return [path, await verified(join(setup, path), hash)];
  })));
  const templates = JSON.parse(files.get("bindings.json"));
  assert.deepEqual(templates.map(template => sha(canonical(template))), templateHashes);
  const expected = JSON.parse(files.get("Expected.json"));
  assert.equal(expected.root, TABLE_ROOT);
  const fixture = expected.objects.map(object => {
    const bytes = files.get("fixture/" + object.path);
    assert.equal(bytes.length, object.size);
    assert.equal(sha(bytes), object.sha256);
    return {key: new URL(object.r2_uri).pathname.slice(1), bytes};
  });

  await verified(join(prior, "leaf-artifact.json"), leafArtifactHash);
  await verified(archive, archiveHash);
  execFileSync("python3", ["-c", `
import io, pathlib, sys, tarfile, zipfile
with zipfile.ZipFile(sys.argv[1]) as zip_file:
    with tarfile.open(fileobj=io.BytesIO(zip_file.read("retained.tar.gz"))) as tar:
        for name in ("index.js", "index_bg.wasm"):
            data = tar.extractfile("./scan-leaf/build/" + name).read()
            (pathlib.Path(sys.argv[2]) / name).write_bytes(data)
`, archive, scratch]);
  const modules = await Promise.all(leafInputs.map(async ({file, type, source, hash}) => ({
    path: join(scratch, file), type, contents: await verified(join(source ?? scratch, file), hash),
  })));
  return {templates, fixture, modules, expected};
}

function validAssignment(record) {
  return record?.table_root === TABLE_ROOT && record?.output_root === OUTPUT_ROOT &&
    typeof record.query_id === "string" && /^[A-Za-z0-9]{1,32}$/.test(record.query_id) &&
    Number.isSafeInteger(record.expires_at_ms) && record.expires_at_ms > 0 &&
    Array.isArray(record.tasks) && record.tasks.length === 1 &&
    record.tasks.every(task => (task?.partition === 0 || task?.partition === 1) &&
      typeof task.task_id === "string" &&
      new RegExp(`^p${task.partition}-s[0-9]{1,10}-[0-9]{1,10}-t[0-9]{1,10}$`).test(task.task_id) &&
      Number.isInteger(task.attempt) && task.attempt >= 0 && task.attempt <= 0xffffffff);
}

export async function start([tools, setup, archive, run], {
  report = event => console.log(JSON.stringify(event)),
  stopRoot = OUTPUT_ROOT,
} = {}) {
  assert(tools && setup && archive && run, "usage: launch.mjs TOOLS SEALED_SETUP WORKER_ZIP RUN_DIR");
  const info = await lstat(run);
  assert(info.isDirectory() && info.uid === process.getuid() && (info.mode & 0o077) === 0,
    "RUN_DIR must be an operator-owned private directory");
  assert((await readdir(run)).every(file => file === "STOP"), "RUN_DIR must be fresh");
  await writeFile(join(run, "bridge.started"), "", {flag: "wx", mode: 0o600});
  const generation = {dev: info.dev, ino: info.ino};
  async function sameGeneration() {
    const now = await lstat(run);
    return now.isDirectory() && now.dev === generation.dev && now.ino === generation.ino &&
      now.uid === process.getuid() && (now.mode & 0o077) === 0;
  }
  const require = createRequire(join(resolve(tools), "package.json"));
  const {Miniflare, convertV4MiniflareOptions} = require("miniflare");
  const runtime = createRequire(require.resolve("miniflare"))("workerd");
  const platformHash = runtimeHashes[process.platform + "-" + process.arch];
  assert(platformHash, "unpinned workerd platform");
  await verified(runtime.default, platformHash);
  assert.equal(runtime.version, "1.20261127.1");
  const miniflare = require("miniflare/package.json").version;
  assert.equal(miniflare, "5.20261127.1-beta");

  const scratch = await mkdtemp(join(run, ".worker-"));
  let mf;
  const close = async () => {
    try {
      await mf?.dispose();
    } finally {
      await rm(scratch, {recursive: true, force: true});
    }
  };
  try {
    const {templates, fixture, modules, expected} = await inputs(setup, archive, scratch);
    // Only the retained leaf and the bridge receive this random per-process value.
    const credential = randomBytes(32).toString("hex");
    const statusBinding = {name: "stop", entrypoint: "StopStatus"};
    const sourceModule = async file => ({
      path: join(here, file), type: "ESModule", contents: await readFile(join(here, file), "utf8"),
    });
    const wire = await sourceModule("wire.mjs");
    async function assignments() {
      try {
        if (!await sameGeneration()) return new Response(null, {status: 503});
        const pinPath = join(run, "assignment.sha256");
        if ((await stat(pinPath)).size > 65) return new Response(null, {status: 503});
        const pin = (await readFile(pinPath, "utf8")).trim();
        if (!/^[0-9a-f]{64}$/.test(pin)) return new Response(null, {status: 503});
        const path = join(run, pin + ".json");
        if ((await stat(path)).size > 4096) return new Response(null, {status: 503});
        const bytes = await readFile(path);
        if (bytes.length <= 4096 && sha(bytes) === pin && validAssignment(JSON.parse(bytes))) {
          return new Response(bytes);
        }
      } catch {
        // An unavailable or malformed generation cannot grant admission.
      }
      return new Response(null, {status: 503});
    }
    async function control() {
      try {
        if (!await sameGeneration()) return new Response(null, {status: 503});
        await lstat(join(run, "STOP"));
        return new Response(null, {status: 423});
      } catch (error) {
        return new Response(null, {status: error.code === "ENOENT" && await sameGeneration().catch(() => false) ? 204 : 503});
      }
    }
    async function marker(name) {
      try {
        await lstat(join(run, name));
        return true;
      } catch (error) {
        if (error.code === "ENOENT") return false;
        throw error;
      }
    }
    const compatibilityDate = "2026-11-01";
    mf = new Miniflare(convertV4MiniflareOptions({
      host: "127.0.0.1", port: 0, cf: false, telemetry: {enabled: false},
      workers: [{
        name: "bridge", compatibilityDate, modulesRoot: here, modules: [await sourceModule("bridge.mjs"), wire],
        serviceBindings: {LEAF: "leaf", STOP_STATUS: statusBinding, ASSIGNMENTS: assignments},
        bindings: {TEMPLATES: templates, LEAF_CREDENTIAL: credential},
      }, {
        name: "stop", compatibilityDate, modulesRoot: here, modules: [await sourceModule("stop-status.mjs"), wire],
        serviceBindings: {CONTROL: control}, bindings: {STOP_ROOT: stopRoot},
      }, {
        name: "leaf", compatibilityDate, modulesRoot: scratch,
        modules,
        serviceBindings: {
          STOP_STATUS: statusBinding,
          READ_GATE: async request => {
            const details = await request.json();
            const event = new URL(request.url).pathname.slice(1);
            report({event, ...details});
            const digest = details.request_sha256;
            if (event === "range-ready" && /^[0-9a-f]{64}$/.test(digest) &&
                await marker("hold-" + digest)) {
              const expires = Date.now() + 4000;
              report({event: "gate-held", ...details});
              while (!await marker("release-" + digest)) {
                if (Date.now() >= expires) {
                  report({event: "gate-expired", ...details});
                  return new Response(null, {status: 504});
                }
                await delay(15);
              }
              report({event: "gate-open", ...details});
            }
            return new Response(null, {status: 204});
          },
        },
        bindings: {
          TABLE_URI_PREFIX: TABLE_ROOT, OUTPUT_URI_PREFIX: OUTPUT_ROOT, OBSERVED_LEAF_SLOT: "leaf",
          LEAF_SHARED_SECRET: credential, MAX_CONCURRENT_SCANS: "1", MAX_BUFFERED_BYTES: "16777216",
        },
        r2Buckets: {TABLES: "axon-dist-bench-fixtures", OUTPUT: "rows-exchange"},
      }],
    }));
    const table = await mf.getR2Bucket("TABLES", "leaf");
    for (const {key, bytes} of fixture) await table.put(key, bytes);
    const url = await mf.ready;
    assert.equal(url.hostname, "127.0.0.1");
    return {url, close, templates, expected, runtime: {node: process.version, miniflare,
      workerd: runtime.version, workerd_sha256: platformHash, archive_sha256: archiveHash}};
  } catch (error) {
    await close();
    throw error;
  }
}

if (process.argv[1] && await realpath(process.argv[1]).catch(() => null) === fileURLToPath(import.meta.url)) {
  const stopping = new Promise(resolve => {
    // Miniflare handles TERM/INT by exiting before async disposal.
    process.once("SIGUSR2", resolve);
  });
  try {
    const server = await start(process.argv.slice(2));
    try {
      console.log(JSON.stringify({event: "ready", url: new URL("/scan", server.url), ...server.runtime}));
      await stopping;
    } finally {
      await server.close();
      console.log(JSON.stringify({event: "closed"}));
    }
  } catch (error) {
    // Workerd configuration errors can contain bindings, so report only the error class.
    console.log(JSON.stringify({event: "launch_failed", error: error.name}));
    process.exitCode = 1;
  }
}
