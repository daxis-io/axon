// Real workerd, one isolate, native bindings: request B reclaims the slot of request A while A's
// own I/O is pending. The R2 and STOP services are local servers that can hold their answers.
// Usage: node tests/reclaim-io.mjs TASK.json FILE.parquet [BUILD_DIR [CASE]], from the crate directory.
// The build needs `--features local-trace`, without `local-stop`.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { copyFile, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import http from "node:http";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import workerd from "workerd";

const [taskPath, parquetPath, build = "build", only] = process.argv.slice(2);
const task = JSON.parse(await readFile(taskPath));
const parquet = await readFile(parquetPath);
const SECRET = "reclaim-test-secret";
const LEASE_MS = 2000;
const RECLAIM_MS = LEASE_MS + 250;
const STREAM = "/v1/scan-stream";

async function until(what, predicate, ms = 5000) {
    for (const end = Date.now() + ms; Date.now() < end; await sleep(10)) {
        const value = await predicate();
        if (value) return value;
    }
    throw new Error(`timed out: ${what}`);
}

// An origin whose next request matching `hold(...)` waits for `release()`.
function origin(answer) {
    let next;
    const server = http.createServer(async (req, res) => {
        const plan = next && --next.after < 0 ? next : undefined;
        if (plan) {
            next = undefined;
            plan.open = true;
            res.on("close", () => { plan.open = false; });
        }
        await answer(req, res, plan);
    });
    return {
        server,
        hold({ after = 0, at = "head" } = {}) {
            const plan = { after, at };
            plan.released = new Promise((done) => { plan.release = done; });
            plan.pending = new Promise((done) => { plan.arrived = done; });
            next = plan;
            return plan;
        },
    };
}
async function pause(plan, at) {
    if (plan?.at !== at) return;
    plan.arrived(true);
    await plan.released;
}
const r2 = origin(async (req, res, plan) => {
    const { method, object, range } = JSON.parse(req.headers["cf-r2-request"]);
    assert.equal(method, "get");
    await pause(plan, "head");
    const offset = Number(range.offset);
    const bytes = parquet.subarray(offset, offset + Number(range.length));
    const metadata = Buffer.from(JSON.stringify({
        name: object, version: "1", size: parquet.length, etag: "0".repeat(32), uploaded: 0,
        httpFields: {}, customFields: [], checksums: {},
        range: { offset, length: bytes.length },
    }));
    res.writeHead(200, {
        "cf-r2-metadata-size": metadata.length, "content-length": metadata.length + bytes.length,
    });
    res.write(Buffer.concat([metadata, bytes.subarray(0, 1)]));
    await pause(plan, "body");
    res.end(bytes.subarray(1));
});
const stop = origin(async (_req, res, plan) => {
    await pause(plan, "head");
    res.writeHead(204, { "x-axon-stop-root-v1": "s3://output/control/" }).end();
});

const scratch = await mkdtemp(join(tmpdir(), "axon-reclaim-"));
let runtime;
let log = "";
try {
    for (const { server } of [r2, stop]) {
        server.listen(0, "127.0.0.1");
        await once(server, "listening");
    }
    for (const file of ["index.js", "index_bg.wasm"]) {
        await copyFile(resolve(build, file), join(scratch, file));
    }
    await copyFile(new URL("./reclaim-bindings.mjs", import.meta.url), join(scratch, "main.mjs"));
    const text = Object.entries({
        TABLE_URI_PREFIX: "s3://tables/", OUTPUT_URI_PREFIX: "s3://output/control/",
        LEAF_SHARED_SECRET: SECRET, MAX_CONCURRENT_SCANS: "1", ENABLE_SCAN_STREAM: "1",
        MAX_SCAN_LEASE_MS: String(LEASE_MS),
    }).map(([name, value]) => `(name = "${name}", text = "${value}"),`).join("\n");
    await writeFile(join(scratch, "config.capnp"), `
using Workerd = import "/workerd/workerd.capnp";
const config :Workerd.Config = (
  services = [
    (name = "leaf", worker = .leaf),
    (name = "r2", external = (address = "127.0.0.1:${r2.server.address().port}", http = ())),
    (name = "stop", external = (address = "127.0.0.1:${stop.server.address().port}", http = ())),
  ],
  sockets = [(name = "http", address = "127.0.0.1:0", http = (), service = "leaf")],
);
const leaf :Workerd.Worker = (
  compatibilityDate = "2026-11-01",
  modules = [
    (name = "main.mjs", esModule = embed "main.mjs"),
    (name = "index.js", esModule = embed "index.js"),
    (name = "index_bg.wasm", wasm = embed "index_bg.wasm"),
  ],
  bindings = [
    ${text}
    (name = "TABLES", r2Bucket = "r2"), (name = "OUTPUT", r2Bucket = "r2"),
    (name = "STOP_STATUS", service = "stop"),
  ],
);
`);
    runtime = spawn(workerd.default ?? workerd,
        ["serve", "--verbose", "--control-fd=3", join(scratch, "config.capnp")],
        { stdio: ["ignore", "pipe", "pipe", "pipe"] });
    for (const output of [runtime.stdout, runtime.stderr]) output.on("data", (data) => { log += data; });
    let control = "";
    runtime.stdio[3].on("data", (data) => { control += data; });
    const port = await until("workerd listens", () => {
        assert.equal(runtime.exitCode, null, log);
        return control.split("\n").filter(Boolean).map((line) => JSON.parse(line))
            .find(({ event }) => event === "listen")?.port;
    }, 20_000);

    // One connection per request; `reply` settles with the status and body, or an error.
    function send(path, body, { whole = true } = {}) {
        const payload = typeof body === "string" ? body : JSON.stringify(body);
        const req = http.request({
            port, host: "127.0.0.1", path, method: body === undefined ? "GET" : "POST", agent: false,
            headers: {
                "x-leaf-shared-secret": SECRET,
                ...(body !== undefined && { "content-length": Buffer.byteLength(payload) }),
            },
        });
        const reply = new Promise((done) => {
            req.on("error", (error) => done({ error: String(error) }));
            req.on("response", async (res) => {
                const chunks = [];
                try {
                    for await (const chunk of res) chunks.push(chunk);
                    done({ status: res.statusCode, body: Buffer.concat(chunks) });
                } catch (error) {
                    done({ error: String(error) });
                }
            });
        });
        if (whole) req.end(payload);
        else req.write(payload.slice(0, 1));
        return { req, reply, finish: () => req.end(payload.slice(1)) };
    }
    const get = async (path) => {
        const { status, body } = await send(path).reply;
        assert.equal(status, 200, path);
        return body.length ? JSON.parse(body) : undefined;
    };
    const metrics = () => get("/v1/metrics");
    const events = () => get("/_test/events");
    const busy = async (when) => {
        const { status, body } = await send("/scan", task).reply;
        assert.deepEqual([status, String(body)], [503, '{"error":"busy"}'], when);
    };
    const scanned = async (reply) => {
        const { status, body } = await reply;
        assert.equal(status, 200);
        const { outcome } = JSON.parse(body);
        assert(outcome.Ok, String(body));
        assert.match(JSON.stringify(outcome.Ok), /10/);
    };

    await scanned(send("/scan", task).reply);
    let admitted = 1;
    let reclaimed = 0;

    const digest = "a".repeat(64);
    const synthetic = structuredClone(task);
    synthetic.table.root_uri = `s3://tables/synthetic-orders-v1/${digest}/${digest}/`;
    const rows = { ...task, aggregate: null };
    const identity = { job: "reclaim", stage: 0, stage_attempt: 0, task: 0, task_attempt: 0, scan: 0, slice: 0 };
    const kinds = {
        request_body: { start: () => send("/scan", task, { whole: false }) },
        // The second STOP call is the first one made while holding the slot.
        stop_fetch: { service: stop, hold: { after: 1 } },
        r2_get: { service: r2 },
        r2_body: { service: r2, hold: { at: "body" } },
        r2_body_stream: { service: r2, hold: { at: "body" }, start: () => send("/scan", synthetic) },
        stream_r2_get: {
            service: r2,
            answer: /deadline_exceeded/, start: () => send(STREAM, { identity, remaining_ms: 60_000, task: rows }),
        },
    };

    for (const [kind, {
        service, hold, start = () => send("/scan", task), answer = /^{"error":"lease_expired"}$/,
    }] of Object.entries(kinds)) {
        if (only && kind !== only) continue;
        for (const client of ["connected", "disconnected"]) {
            const name = `${kind} ${client}`;
            await get("/_test/clear");
            await get("/_test/freeze");
            const held = service?.hold(hold);
            const began = Date.now();
            const a = start();
            admitted++;
            await until(`${name}: A admitted`, async () => (await metrics()).admitted === admitted);
            if (held) await held.pending;
            else await sleep(50);
            await get("/_test/thaw");
            const own = (await events()).filter(({ event }) => event === "polled").at(-1).detail;
            await busy(`${name}: before expiry`);
            if (client === "disconnected") a.req.destroy();
            await sleep(began + RECLAIM_MS + 100 - Date.now());
            const before = await events();
            // After a disconnect the runtime may already have dropped A's I/O by itself.
            const open = held ? held.open : client === "connected";
            if (client === "connected") assert(open, `${name}: A's I/O ended before B arrived`);
            const self = before.some(({ event, detail }) => event === "dropped" && detail === own);

            // B takes the slot and waits on R2, so its slot stays observable.
            const forB = r2.hold();
            const b = send("/scan", task);
            admitted++;
            await Promise.race([forB.pending, b.reply.then(({ status, body, error }) => {
                throw new Error(`${name}: B answered early: ${status} ${body} ${error}\n${log}`);
            })]);
            const during = await events();
            const at = (event, id) => during.findIndex((e) => e.event === event && e.detail === id);
            assert(at("dropped", own) >= 0, `${name}: A was not dropped`);
            assert(at("dropped", own) < at("polled", own + 1), `${name}: B began before A was dropped`);
            const now = await metrics();
            const byB = now.slots_reclaimed - reclaimed;
            reclaimed = now.slots_reclaimed;
            assert.equal(byB, self ? 0 : 1, `${name}: freed by ${self ? "A" : "B"}`);
            if (client === "connected") assert(!self, `${name}: A ended before B arrived`);
            await busy(`${name}: B holds the slot`);

            // A's I/O settles late, while B is still running. A still answers its own client.
            if (held) held.release();
            else if (client === "connected") a.finish();
            if (client === "connected") {
                const late = await Promise.race([a.reply, sleep(1500, {})]);
                assert.match(String(late.body), answer, `${name}: A's answer`);
            }
            await sleep(50);
            await busy(`${name}: B still holds the slot after A settles`);
            const after = await events();
            assert(!after.slice(at("dropped", own) + 1).some(({ detail }) => detail === own),
                `${name}: A ran again`);
            assert(!after.some(({ event }) => event === "unhandledrejection"), JSON.stringify(after));
            forB.release();
            await scanned(b.reply);
            await scanned(send("/scan", task).reply);
            admitted++;
            // The counters live in the WASM instance: a reset would restart them.
            assert.equal((await metrics()).admitted, admitted, `${name}: the isolate was reset`);
            const calls = (await events()).filter(({ event }) => event === "cancel" || event === "clearTimeout");
            const refused = calls.filter(({ detail }) => /error/i.test(detail));
            assert.deepEqual(refused, [], `${name}: workerd refused a call`);
            const cancels = calls.filter(({ event }) => event === "cancel").map((e) => e.detail);
            console.log(`${name}: slot freed by ${self ? "A itself" : "B (reclaim)"}; `
                + `A's I/O when B arrived: ${open ? "pending" : "closed by the runtime"}; `
                + `reader cancel: ${cancels.join(", ") || "none"}`);
            a.req.destroy();
        }
    }
    assert.doesNotMatch(log, /different request|cannot perform i\/o|panicked|unreachable|uncaught/i);
    assert.equal(runtime.exitCode, null);
    console.log("reclaim_io: passed in one isolate");
} catch (error) {
    console.error(log);
    throw error;
} finally {
    if (runtime?.exitCode === null) {
        runtime.kill("SIGKILL");
        await once(runtime, "exit");
    }
    for (const { server } of [r2, stop]) {
        server.closeAllConnections();
        server.close();
    }
    await rm(scratch, { recursive: true, force: true });
}
