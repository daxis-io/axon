import { convertV4MiniflareOptions, Miniflare } from "miniflare";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("../", import.meta.url));
const scanProfile = JSON.parse(readFileSync(new URL("../config/wrangler.scan.example.json", import.meta.url)));
const gateProfile = JSON.parse(readFileSync(new URL("../config/wrangler.gate.example.json", import.meta.url)));
const options = convertV4MiniflareOptions({
  name: "authority-test",
  host: "127.0.0.1",
  port: 0,
  cf: false,
  outboundService: () => new Response(null, { status: 502 }),
  compatibilityDate: "2026-11-27",
  modulesRoot: root,
  modules: [
    { type: "ESModule", path: root + "test/worker.js" },
    { type: "ESModule", path: root + "src/authority.js" },
    { type: "ESModule", path: root + "src/results.js" },
    { type: "ESModule", path: root + "src/gate.js" },
    { type: "ESModule", path: root + "src/runner.js" },
    { type: "ESModule", path: root + "test/runner-worker.js" },
  ],
  durableObjects: {
    AUTHORITY: { className: "TestAuthority", useSQLite: true },
    JOB_RUNNERS: { className: "TestJobRunner", useSQLite: true },
    RUNNER_RECONCILER: { className: "TestReconciler", useSQLite: true },
  },
  bindings: {
    CLOCK: process.argv[3], STOP_ROOT: "r2://fake/scan-output",
    LEAF_SHARED_SECRET: "synthetic-scan-credential", ...scanProfile.vars, ...gateProfile.vars,
  },
  r2Buckets: ["RESULTS", "METADATA"],
  serviceBindings: {
    STORE: { name: "authority-test", entrypoint: "TestResultStore" },
    READER: { name: "authority-test", entrypoint: "TestResultReader" },
    GATE: { name: "authority-test", entrypoint: "TestGuestGate" },
    GUEST_GATE: { name: "authority-test", entrypoint: "TestGuestGate" },
    SCAN: { name: "authority-test", entrypoint: "FakeScan" },
    STOP_STATUS: { name: "authority-test", entrypoint: "StopStatus" },
    OPERATOR: { name: "authority-test", entrypoint: "Operator" },
    RUNNER: { name: "authority-test", entrypoint: "Runner" },
    CONTROL: { name: "authority-test", entrypoint: "ResultControl" },
  },
});
const mf = new Miniflare({
  ...options,
  enableDevRegistry: false,
  telemetry: { enabled: false },
  resourcePersistencePath: process.argv[2],
  resourceTmpPath: process.argv[2],
});
const ns = await mf.getDurableObjectNamespace("AUTHORITY");
let stub = ns.get(ns.idFromName("authority"));
const bucket = await mf.getR2Bucket("RESULTS");
const metadata = await mf.getR2Bucket("METADATA");
const jobRunners = await mf.getDurableObjectNamespace("JOB_RUNNERS");
const reconcilers = await mf.getDurableObjectNamespace("RUNNER_RECONCILER");
process.on("message", async ({ id, method, args }) => {
  try {
    let value;
    if (method === "jobRunner") {
      const [job, op, ...rest] = args;
      value = await jobRunners.get(jobRunners.idFromName(job))[op](...rest);
    } else if (method === "reconciler") {
      value = await reconcilers.get(reconcilers.idFromName("reconcile"))[args[0]](...args.slice(1));
    } else if (method === "reconnect") stub = ns.get(ns.idFromName("authority"));
    else if (method === "http") value = (await mf.dispatchFetch("http://127.0.0.1/")).status;
    else if (method === "seedMetadata") await metadata.put(...args);
    else if (method === "seedMetadataPage") {
      for (let offset = 0; offset < 1001; offset += 25) {
        await Promise.all(Array.from({ length: Math.min(25, 1001 - offset) }, (_, i) =>
          metadata.put(args[0] + String(offset + i).padStart(4, "0") + ".json", "test")));
      }
    }
    else if (method === "gate") {
      const [path, verb, guestHeaders, bytes] = args;
      const response = await mf.dispatchFetch("http://127.0.0.1/test-gate", {
        method: bytes === undefined ? "GET" : "POST", body: bytes,
        headers: { ...guestHeaders, "x-test-route": path, "x-test-method": verb },
      });
      const bytesOut = new Uint8Array(await response.arrayBuffer());
      value = { status: response.status, headers: Object.fromEntries(response.headers), body: Buffer.from(bytesOut).toString("base64") };
    } else if (["put", "publish", "read", "describe", "control", "stopStatus", "role", "roleProperty"].includes(method)) {
      if (method === "put") args[args.length - 1] = Buffer.from(args.at(-1)).toString("base64");
      const response = await mf.dispatchFetch("http://127.0.0.1/test-results", {
        method: "POST", body: JSON.stringify({ method, args }),
      });
      if (!response.ok) throw new Error(await response.text());
      ({ value } = await response.json());
    }
    else if (method === "latePut") {
      value = Boolean(await bucket.put(args[0], args[1], { onlyIf: new Headers({ "If-None-Match": "*" }), sha256: args[2] }));
    } else if (method === "corrupt") await bucket.put(...args);
    else if (method === "delete") await bucket.delete(...args);
    else value = await stub[method === "alarm" ? "ring" : method](...args);
    if (method === "read" && value.ok) value = { ok: true, bytes: Uint8Array.from(Buffer.from(value.bytes, "base64")) };
    else if (value !== undefined) value = JSON.parse(JSON.stringify(value));
    process.send({ id, value });
  } catch (error) {
    process.send({ id, error: error.message });
  }
});
process.send({ ready: true });
