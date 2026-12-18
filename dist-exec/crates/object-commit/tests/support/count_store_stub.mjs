// Isolated local harness for the COUNT store client: a TRUSTED, LOOPBACK-ONLY HTTP forwarding stub
// in front of the actual #238 Worker (count-store-entry.js, built unchanged from the directory
// named below) running in pinned Miniflare/workerd with real local R2 bindings and real
// Service-binding named RPC. Test-only; it is not the production forwarder and holds no secrets.
//
//   node count_store_stub.mjs <worker-dir (crates/front-door/worker)> <tools-dir> '<config-json>'
//   config: { root, owner, executions: ["happy", ...] }
//
// Per execution id it starts one Worker deployment (own CONTROL/OUTPUT buckets, pinned root,
// execution and owner) and two forwarders, one per role, each on 127.0.0.1:<ephemeral> serving only
// `POST /v1/count-store`. The role, bucket and execution are fixed by which listener answers.
// The first stdout line is a JSON map of ports. An admin listener (also loopback) lets the test
// seed objects, snapshot buckets, race one-shot claims and inject lost replies.
// The process exits when stdin closes.
import { createRequire } from "node:module";
import { createServer } from "node:http";
import { join } from "node:path";

const [workerDir, toolsDir, configText] = process.argv.slice(2);
const cfg = JSON.parse(configText);
const require = createRequire(join(toolsDir, "package.json"));
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");
const { build } = require("esbuild");

const { outputFiles } = await build({
  absWorkingDir: workerDir,
  entryPoints: ["src/count-store-entry.js"], bundle: true, format: "esm", write: false, external: ["cloudflare:workers"],
});
const script = outputFiles[0].text;
const COMPAT = "2026-11-01";
const execs = cfg.executions;

const workers = [{
  name: "caller", compatibilityDate: COMPAT, modules: true,
  // One JSON command per request through the named RPC bindings; bodies travel as hex.
  script: `const hex = (u) => [...u].map((b) => b.toString(16).padStart(2, "0")).join("");
const unhex = (s) => { const u = new Uint8Array(s.length / 2); for (let i = 0; i < u.length; i++) u[i] = parseInt(s.slice(2 * i, 2 * i + 2), 16); return u; };
export default { async fetch(req, env) {
  const { exec, role, op, args, dispatchOp } = await req.json();
  const bind = env[(role === "coordinator" ? "C" : "E") + exec];
  const a = args && typeof args === "object" && "body_hex" in args ? (({ body_hex, ...rest }) => ({ ...rest, body: unhex(body_hex) }))(args) : args;
  let out;
  try { out = await bind[dispatchOp ?? op](a); } catch (e) {
    // The RPC call was dispatched and then threw (missing method, worker exception, lost RPC):
    // for a write the outcome is unknown, never a refusal. A read just fails (502 at the stub).
    if (["create", "cas", "remove"].includes(op)) return Response.json({ status: "unknown", attempted: true });
    return new Response("rpc failed", { status: 502 });
  }
  return Response.json(out && out.body ? { ...out, body: hex(out.body) } : out);
} }`,
  serviceBindings: Object.fromEntries(execs.flatMap((e) => [
    ["C" + e, { name: "store-" + e, entrypoint: "CountCoordinatorStore" }],
    ["E" + e, { name: "store-" + e, entrypoint: "CountExecutorStore" }],
  ])),
}];
for (const e of execs) {
  workers.push({
    name: "store-" + e, compatibilityDate: COMPAT, modules: true, script,
    bindings: { COUNT_STORE_ENABLED: "1", COUNT_STORE_ROOT: cfg.root, COUNT_STORE_EXECUTION_ID: e, COUNT_STORE_OWNER_SHA256: cfg.owner },
    r2Buckets: { CONTROL: { id: "ctl-" + e }, OUTPUT: { id: "out-" + e } },
  });
}
const mf = new Miniflare(convertV4MiniflareOptions({ host: "127.0.0.1", cf: false, telemetry: { enabled: false }, workers }));
const buckets = {};
for (const e of execs) buckets[e] = { control: await mf.getR2Bucket("CONTROL", "store-" + e), output: await mf.getR2Bucket("OUTPUT", "store-" + e) };

const ALLOWED = {
  coordinator: ["get", "head", "list", "create", "cas", "remove"],
  executor: ["get", "head", "list", "create"],
};
const state = Object.fromEntries(execs.map((e) => [e, { mode: "normal", calls: {}, refused: {} }]));
const readBody = (req, limit) => new Promise((resolve, reject) => {
  const chunks = []; let n = 0;
  req.on("data", (c) => { n += c.length; if (n > limit) { reject(new Error("too large")); req.destroy(); } else chunks.push(c); });
  req.on("end", () => resolve(Buffer.concat(chunks))); req.on("error", reject);
});
const listAll = async (b) => {
  const out = []; let cursor;
  do { const p = await b.list({ cursor, limit: 1000 }); out.push(...p.objects.map((o) => ({ key: o.key, etag: o.etag, size: o.size }))); cursor = p.truncated ? p.cursor : undefined; } while (cursor);
  return out;
};

function forwarder(exec, role) {
  return createServer(async (req, res) => {
    if (req.url !== "/v1/count-store" || req.method !== "POST") { res.writeHead(404).end(); return; }
    try {
      const raw = await readBody(req, 1 << 20);
      const { op, args } = JSON.parse(raw.toString("utf8"));
      const st = state[exec];
      if (op === "binding") {
        // The startup proof: this listener's own pinned scope, no store operation, not counted.
        res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({ status: "bound", role, root: cfg.root, execution_id: exec }));
        return;
      }
      // Reject unknown / role-absent methods BEFORE any RPC dispatch.
      if (!ALLOWED[role].includes(op)) {
        st.refused[role + "." + op] = (st.refused[role + "." + op] ?? 0) + 1;
        res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({ status: "rejected", reason: "no_such_method" }));
        return;
      }
      const k = role + "." + op;
      st.calls[k] = (st.calls[k] ?? 0) + 1;
      if (st.mode === "refuse") { req.socket.destroy(); return; } // lost before forwarding
      const r = await mf.dispatchFetch("http://caller/", { method: "POST", body: JSON.stringify({ exec, role, op, args, dispatchOp: st.mode === "rpc_throw" ? "no_such_rpc_method" : undefined }) });
      if (r.status !== 200) { res.writeHead(502).end(); return; }
      const text = await r.text();
      if (st.mode === "lost_ack") { req.socket.destroy(); return; } // applied, reply lost
      if (st.mode === "stall") return; // applied, never answered
      res.writeHead(200, { "content-type": "application/json" }).end(text);
    } catch { res.writeHead(400).end(); }
  });
}
const listen = (server) => new Promise((resolve) => server.listen(0, "127.0.0.1", () => resolve(server.address().port)));
const ports = {};
const servers = [];
for (const e of execs) for (const role of ["coordinator", "executor"]) {
  const s = forwarder(e, role); servers.push(s); ports[`${e}.${role}`] = await listen(s);
}

const admin = createServer(async (req, res) => {
  try {
    const cmd = JSON.parse((await readBody(req, 1 << 20)).toString("utf8"));
    const b = buckets[cmd.exec];
    let out = {};
    if (cmd.cmd === "seed") await b[cmd.bucket].put(cmd.key, cmd.body);
    else if (cmd.cmd === "snapshot") out = { control: await listAll(b.control), output: await listAll(b.output) };
    else if (cmd.cmd === "mode") state[cmd.exec].mode = cmd.mode;
    else if (cmd.cmd === "calls") out = state[cmd.exec].calls;
    else if (cmd.cmd === "refused") out = state[cmd.exec].refused;
    else if (cmd.cmd === "reset_calls") state[cmd.exec].calls = {};
    else if (cmd.cmd === "claim_race") {
      // The leaf's one-shot claim: n racing create-only puts straight to OUTPUT (not through a role).
      const r = await Promise.all(Array.from({ length: cmd.n }, (_, i) => b.output.put(cmd.key, `leaf-${i}`, { onlyIf: { etagDoesNotMatch: "*" } })));
      out = { winners: r.filter((x) => x !== null).length };
    } else if (cmd.cmd === "get") { const o = await b[cmd.bucket].get(cmd.key); out = o ? { body: await o.text(), etag: o.etag } : { absent: true }; }
    res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify(out));
  } catch (e) { res.writeHead(500).end(String(e)); }
});
ports.admin = await listen(admin);

process.stdout.write(JSON.stringify(ports) + "\n");
process.stdin.resume();
process.stdin.on("end", async () => { await mf.dispose(); process.exit(0); });
