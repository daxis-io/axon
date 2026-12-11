// The environment a hosted native executor container starts with: wrangler.hosted.toml's [vars]
// (placeholders filled as the hosted phase would), placeholder secrets, and the Worker's own
// NativeExecutor class starting a fake container. Imported by test/front-door.test.mjs; run
// directly (`node tools/hosted-native-env.mjs`) it prints that environment as JSON, which
// crates/native-executor/tests/hosted_env.rs starts the real native executor with.
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { hosted } from "../src/hosted.js";
import { LEAF_HEADER } from "../src/lib.js";

export const ACCOUNT = "0123456789abcdef0123456789abcdef";
export const COORDINATOR_SECRET = "coordinator-secret";
export const LEAF_SECRET = "leaf-secret";

// The [vars] of a wrangler TOML file (`KEY = "value"` lines of that table only).
function wranglerVars(path) {
  const vars = {};
  let inVars = false;
  for (const line of readFileSync(path, "utf8").split("\n")) {
    const table = line.match(/^\s*\[+([^\]]+)\]+/);
    if (table) inVars = table[1].trim() === "vars";
    const kv = inVars && line.match(/^([A-Z0-9_]+)\s*=\s*"([^"]*)"\s*$/);
    if (kv) vars[kv[1]] = kv[2];
  }
  return vars;
}

// The environment a hosted native executor container starts with, from wrangler.hosted.toml
// (placeholders filled as the hosted phase would) and the deployment's secrets.
export function hostedNativeStartEnv() {
  const here = dirname(fileURLToPath(import.meta.url));
  const vars = wranglerVars(join(here, "..", "wrangler.hosted.toml"));
  const fill = (v) => v.replaceAll("<TIER>", "1g").replaceAll("<ACCOUNT_ID>", ACCOUNT).replaceAll("<STOP_OWNER>", "ops on-call")
    .replaceAll("<SET_TO_1_IN_THE_HOSTED_PHASE>", "1").replaceAll("<SCAN_WORKER_HOST>", "scan.example.invalid")
    .replaceAll("<FRONT_DOOR_HOST>", "door.example.invalid");
  const e = Object.fromEntries(Object.entries(vars).map(([k, v]) => [k, fill(v)]));
  Object.assign(e, {
    COORDINATOR_SECRET, LEAF_SHARED_SECRET: LEAF_SECRET, CLOUDFLARE_ACCOUNT_ID: ACCOUNT,
    TABLES_READ_ACCESS_KEY_ID: "fixtures-ro-key", TABLES_READ_SECRET_ACCESS_KEY: "fixtures-ro-secret",
    OUTPUT_ACCESS_KEY_ID: "exchange-rw-key", OUTPUT_SECRET_ACCESS_KEY: "exchange-rw-secret",
    CONTROL_ACCESS_KEY_ID: "control-rw-key", CONTROL_SECRET_ACCESS_KEY: "control-rw-secret",
    CONTROL_READ_ACCESS_KEY_ID: "control-ro-key", CONTROL_READ_SECRET_ACCESS_KEY: "control-ro-secret",
  });
  let options;
  const ctx = {
    container: { running: false, start: (o) => { options = o; }, getTcpPort: () => ({ fetch: async () => new Response("ok") }) },
    storage: { setAlarm: async () => {} },
  };
  return { e, ctx, start: async () => {
    const task = new Request("https://native/v3/tasks", { method: "POST", headers: { [LEAF_HEADER]: LEAF_SECRET }, body: "{}" });
    const response = await new hosted.NativeExecutor(ctx, e).fetch(task);
    return { response, options };
  } };
}


if (process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1]) {
  const { options } = await hostedNativeStartEnv().start();
  process.stdout.write(`${JSON.stringify(options.env)}\n`);
}
