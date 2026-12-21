import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createHash, createHmac, randomBytes } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const [toolsPackage, evidence] = process.argv.slice(2);
assert.equal(process.argv.length, 4, "expected pinned tools package.json and new evidence path");
const here = dirname(fileURLToPath(import.meta.url));
const root = resolve(here, "../../..");
const source = "d6af20ccf0f7af1058114f98a8d1e1e8ad5e66c6";
const sha = bytes => createHash("sha256").update(bytes).digest("hex");
const pins = JSON.parse(await readFile(join(here, "../ballista-managed-count/inputs-macos-arm64.json"))).checks;
const tools = pins.tools;

assert.equal(`${process.platform}-${process.arch}`, pins.platform);
assert.equal(process.version, tools.node);
assert.equal(sha(await readFile(toolsPackage)), tools.package_json_sha256);
assert.equal(sha(await readFile(join(dirname(toolsPackage), "package-lock.json"))), tools.package_lock_sha256);
const require = createRequire(resolve(toolsPackage));
const workerd = require("workerd");
assert.equal(workerd.version, tools.workerd);
assert.equal(sha(await readFile(workerd.default)), tools.workerd_sha256);
assert.equal(require("miniflare/package.json").version, tools.miniflare);
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");

const workerRoot = join(root, "dist-exec/crates/front-door/worker/src");
const modules = await Promise.all(["count-dispatch.js", "lib.js"].map(async name => {
  const path = join(workerRoot, name);
  const contents = await readFile(path);
  const pinned = execFileSync("git", ["-C", root, "show", `${source}:dist-exec/crates/front-door/worker/src/${name}`]);
  assert.deepEqual(contents, pinned, `${name} differs from pinned main`);
  return { type: "ESModule", path, contents };
}));
const standIns = await readFile(join(here, "stand-ins.mjs"));
const observer = await readFile(join(here, "observe.mjs"));

const hex = () => randomBytes(32).toString("hex");
const owner = hex();
const execution = hex();
const profile = hex();
const key = randomBytes(32);
const scope = "refusal/";
const admissionKey = `${scope}_ops/count-admission-v1/${owner}/${execution}`;
const target = "http://axon-count-dispatch.invalid/v3/count";
const calleeEvents = [];
const dispatchTraces = [];
const common = {
  compatibilityDate: "2026-11-01",
  outboundService: () => {
    calleeEvents.push({ binding: "outbound", result: "blocked" });
    return new Response(null, { status: 502 });
  },
};
const standInBindings = {
  CONTROL: { name: "stand-ins", entrypoint: "EmptyControl" },
  COUNT_LEAF: { name: "stand-ins", entrypoint: "DeniedCountLeaf" },
  TABLES: { name: "stand-ins", entrypoint: "DeniedTables" },
};
const mf = new Miniflare(convertV4MiniflareOptions({
  host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false },
  workers: [
    {
      ...common, name: "caller", modules: true,
      script: `export default { fetch(request, env) {
        if (new URL(request.url).pathname === "/controls") return env.CONTROLS.fetch(request);
        return env.COUNT_DISPATCH.fetch(request);
      } }`,
      serviceBindings: {
        COUNT_DISPATCH: { name: "dispatch", entrypoint: "CountDispatch" },
        CONTROLS: { name: "dispatch", entrypoint: "ObservationControls" },
      },
    },
    {
      ...common, name: "dispatch", modulesRoot: workerRoot,
      modules: [{ type: "ESModule", path: join(workerRoot, "observe.mjs"), contents: observer }, ...modules],
      bindings: {
        COUNT_OWNER_SHA256: owner, COUNT_DISPATCH_HMAC_KEY: key.toString("hex"),
        OUTPUT_URI_PREFIX: `r2://axon-count-refusal/${scope}`, ADMISSION_KEY: admissionKey,
      },
      serviceBindings: {
        ...standInBindings,
        TRACE: async req => {
          dispatchTraces.push(await req.json());
          return new Response(null, { status: 204 });
        },
      },
    },
    {
      ...common, name: "stand-ins", modules: true, script: standIns.toString(),
      bindings: { ADMISSION_KEY: admissionKey },
      serviceBindings: {
        TRACE: async req => {
          calleeEvents.push(await req.json());
          return new Response(null, { status: 204 });
        },
      },
    },
  ],
}));

const cases = {};
try {
  await mf.ready;
  const caller = await mf.getWorker("caller");
  const dispatch = await mf.getWorker("dispatch");
  const body = JSON.stringify({
    contract_version: 3, identity: { execution_id: execution }, deadline_at_ms: Date.now() + 20_000,
  });
  const allowance = "1";
  const signature = createHmac("sha256", key)
    .update(`axon-count-dispatch-v1\n${owner}\n${profile}\n${allowance}\n`).update(body).digest("hex");
  const headers = {
    "x-axon-count-signature-v1": signature, "x-axon-count-profile-sha256": profile,
    "x-axon-count-read-bytes": allowance,
  };
  for (const [name, auth] of [["unauthenticated", {}], ["missing_reservation", headers]]) {
    const response = await caller.fetch(target, { method: "POST", body, headers: auth, redirect: "error" });
    cases[name] = {
      status: response.status, body: await response.json(),
      dispatch_traces: dispatchTraces.splice(0), callee_events: calleeEvents.splice(0),
    };
  }
  const defaultReply = await dispatch.fetch(target, { method: "POST", body, headers, redirect: "error" });
  cases.dispatch_default = {
    status: defaultReply.status, body: await defaultReply.json(), callee_events: calleeEvents.splice(0),
  };
  const response = await caller.fetch("http://tripwire.invalid/controls");
  cases.tripwire_control = {
    outcomes: await response.json(),
    dispatch_traces: dispatchTraces.splice(0), callee_events: calleeEvents.splice(0),
  };
} finally {
  await mf.dispose();
}

await writeFile(evidence, JSON.stringify({
  source, tool_pins: tools, platform: pins.platform,
  modules_sha256: Object.fromEntries(modules.map(module => [module.path.split("/").at(-1), sha(module.contents)])),
  stand_ins_sha256: sha(standIns), observer_sha256: sha(observer), owner, execution, scope, cases,
}, null, 2) + "\n", { flag: "wx", mode: 0o600 });
