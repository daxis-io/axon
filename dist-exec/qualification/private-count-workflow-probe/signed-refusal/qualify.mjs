import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { dirname, join, resolve } from "node:path";
import { setTimeout } from "node:timers/promises";
import { isDeepStrictEqual } from "node:util";
import { fileURLToPath } from "node:url";
import { expectRefusal } from "../expect-refusal.mjs";
import { execution, owner, refusalBody, scope, target } from "./fixture.mjs";

assert.equal(process.argv.length, 4, "expected pinned tools package.json and new evidence path");
const [toolsPackage, evidence] = process.argv.slice(2);
const here = dirname(fileURLToPath(import.meta.url));
const root = resolve(here, "../../../..");
const source = "5e64791bf547285b0d9c328341355ecad7fcef3d";
const sha = bytes => createHash("sha256").update(bytes).digest("hex");
const { checks: { platform, tools } } = JSON.parse(
  await readFile(join(here, "../../ballista-managed-count/inputs-macos-arm64.json")),
);

assert.equal(`${process.platform}-${process.arch}`, platform);
assert.equal(process.version, tools.node);
assert.equal(sha(await readFile(toolsPackage)), tools.package_json_sha256);
assert.equal(sha(await readFile(join(dirname(toolsPackage), "package-lock.json"))), tools.package_lock_sha256);
const require = createRequire(resolve(toolsPackage));
const workerd = require("workerd");
assert.equal(workerd.version, tools.workerd);
assert.equal(sha(await readFile(workerd.default)), tools.workerd_sha256);
assert.equal(require("miniflare/package.json").version, tools.miniflare);
assert.equal(require("wrangler/package.json").version, "4.169.1");
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");
const { unstable_readConfig } = require("wrangler");

const configPath = join(here, "wrangler.example.toml");
const config = unstable_readConfig({ config: configPath });
assert.equal(config.account_id, "00000000000000000000000000000000");
assert.equal(config.workers_dev, false);
assert.equal(config.preview_urls, false);
assert.equal(config.logpush, false);
assert.equal(config.observability.logs.invocation_logs, false);
assert.deepEqual(config.observability.logs.destinations, []);
assert.deepEqual(config.observability.traces.destinations, []);
assert.deepEqual(config.routes, []);
assert.deepEqual(config.workflows, []);
assert.deepEqual(config.triggers.crons ?? [], []);
assert.deepEqual(config.secrets.required, ["FIXTURE_COUNT_HMAC_KEY"]);
assert.deepEqual({ ...config.exports.SignedCountRefusal }, {
  type: "workflow", name: "axon-signed-count-refusal-dry-definition",
});
assert.deepEqual(config.services.map(service => ({ ...service })), [{
  binding: "COUNT_DISPATCH", service: "axon-signed-count-refusal-dry-dispatch", entrypoint: "CountDispatch",
}]);

const files = {};
async function load(name, pinned = false) {
  const path = join(root, name);
  const contents = pinned
    ? execFileSync("git", ["-C", root, "show", `${source}:${name}`])
    : await readFile(path);
  files[name] = sha(contents);
  return { type: "ESModule", path, contents };
}

const workflowDir = "dist-exec/qualification/private-count-workflow-probe";
const dispatchDir = "dist-exec/crates/front-door/worker/src";
const refusalDir = "dist-exec/qualification/private-count-refusal";
const callerModules = await Promise.all([
  `${workflowDir}/signed-refusal/probe.mjs`,
  `${workflowDir}/signed-refusal/fixture.mjs`,
  `${workflowDir}/expect-refusal.mjs`,
].map(name => load(name)));
const dispatchModules = await Promise.all(["count-dispatch.js", "lib.js"].map(
  name => load(`${dispatchDir}/${name}`, true),
));
const observer = await load(`${refusalDir}/observe.mjs`, true);
const standIns = await load(`${refusalDir}/stand-ins.mjs`, true);
files[`${workflowDir}/signed-refusal/wrangler.example.toml`] = sha(await readFile(configPath));

const admissionKey = `${scope}_ops/count-admission-v1/${owner}/${execution}`;
const key = randomBytes(32).toString("hex");
const dispatchTraces = [];
const calleeEvents = [];
let outbound = 0;
const common = {
  compatibilityDate: config.compatibility_date,
  outboundService: () => {
    outbound++;
    return new Response(null, { status: 502 });
  },
};
const { binding, service, entrypoint } = config.services[0];
const dispatchBinding = { [binding]: { name: service, entrypoint } };
const workflow = { name: config.exports.SignedCountRefusal.name };
const mf = new Miniflare(convertV4MiniflareOptions({
  host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false },
  workers: [
    {
      ...common, name: config.name, modulesRoot: join(root, workflowDir), modules: callerModules,
      workflowExports: { SignedCountRefusal: workflow },
      serviceBindings: dispatchBinding,
      bindings: { FIXTURE_COUNT_HMAC_KEY: key },
    },
    {
      ...common, name: service, modulesRoot: join(root, dispatchDir),
      modules: [{ ...observer, path: join(root, dispatchDir, "observe.mjs") }, ...dispatchModules],
      bindings: {
        COUNT_OWNER_SHA256: owner, COUNT_DISPATCH_HMAC_KEY: key, ADMISSION_KEY: admissionKey,
        OUTPUT_URI_PREFIX: `r2://axon-count-signed-refusal/${scope}`,
      },
      serviceBindings: {
        CONTROL: { name: "stand-ins", entrypoint: "EmptyControl" },
        COUNT_LEAF: { name: "stand-ins", entrypoint: "DeniedCountLeaf" },
        TABLES: { name: "stand-ins", entrypoint: "DeniedTables" },
        TRACE: async request => {
          dispatchTraces.push(await request.json());
          return new Response(null, { status: 204 });
        },
      },
    },
    {
      ...common, name: "stand-ins", modules: [standIns], bindings: { ADMISSION_KEY: admissionKey },
      serviceBindings: {
        TRACE: async request => {
          calleeEvents.push(await request.json());
          return new Response(null, { status: 204 });
        },
      },
    },
    {
      ...common, name: "test-trigger", modules: true, script: "export default {};",
      serviceBindings: dispatchBinding,
      workflows: { PROBE: { ...workflow, className: "SignedCountRefusal", scriptName: config.name } },
    },
  ],
}));

const observations = {};
try {
  const { PROBE, COUNT_DISPATCH } = await mf.getBindings("test-trigger");
  const unsigned = await COUNT_DISPATCH.fetch(target, {
    method: "POST", redirect: "manual", headers: { "content-type": "application/json" }, body: refusalBody(),
  });
  observations.unsigned = {
    output: await expectRefusal(unsigned, { status: 401, error: "unauthorized" }),
    dispatch_traces: dispatchTraces.splice(0), callee_events: calleeEvents.splice(0),
  };

  const instance = await PROBE.create({
    id: "signed-refusal-local",
    params: { method: "GET", url: "https://ignored.invalid", body: "ignored", execution: "ignored" },
  });
  const deadline = Date.now() + 5_000;
  let result;
  do {
    result = await instance.status();
    if (["complete", "errored"].includes(result.status)) break;
    await setTimeout(25);
  } while (Date.now() < deadline);
  assert.equal(result.status, "complete", "signed refusal Workflow did not complete");
  const output = { status: 403, error: "count_admission_missing" };
  assert.ok(isDeepStrictEqual(result.output, output), "unexpected Workflow output");
  observations.signed = {
    output, dispatch_traces: dispatchTraces.splice(0), callee_events: calleeEvents.splice(0),
  };
} finally {
  await mf.dispose();
}
await writeFile(evidence, JSON.stringify({
  source, platform, tool_pins: { ...tools, wrangler: "4.169.1" }, files_sha256: files, outbound, observations,
}, null, 2) + "\n", { flag: "wx", mode: 0o600 });
