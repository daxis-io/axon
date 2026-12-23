import { convertV4MiniflareOptions, Miniflare } from "miniflare";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("../", import.meta.url));
const options = convertV4MiniflareOptions({
  host: "127.0.0.1",
  port: 0,
  cf: false,
  outboundService: () => new Response(null, { status: 502 }),
  compatibilityDate: "2026-11-27",
  modulesRoot: root,
  modules: [
    { type: "ESModule", path: root + "test/worker.js" },
    { type: "ESModule", path: root + "src/authority.js" },
  ],
  durableObjects: { AUTHORITY: { className: "TestAuthority", useSQLite: true } },
  bindings: { CLOCK: process.argv[3] },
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
process.on("message", async ({ id, method, args }) => {
  try {
    let value;
    if (method === "reconnect") stub = ns.get(ns.idFromName("authority"));
    else if (method === "http") value = (await mf.dispatchFetch("http://127.0.0.1/")).status;
    else value = await stub[method === "alarm" ? "ring" : method](...args);
    process.send({ id, value: value === undefined ? undefined : JSON.parse(JSON.stringify(value)) });
  } catch (error) {
    process.send({ id, error: error.message });
  }
});
process.send({ ready: true });
