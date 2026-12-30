// Runs a scan Worker build in one raw workerd isolate with native R2, service and request-body
// bindings. The R2 and STOP services are local servers whose answers a test can hold.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { copyFile, mkdtemp, rm, writeFile } from "node:fs/promises";
import http from "node:http";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import workerd from "workerd";

export const SECRET = "reclaim-test-secret";

export async function until(what, predicate, ms = 5000) {
    for (const end = Date.now() + ms; Date.now() < end; await sleep(10)) {
        const value = await predicate();
        if (value) return value;
    }
    throw new Error(`timed out: ${what}`);
}

export async function within(what, promise, ms = 5000) {
    const timer = new AbortController();
    try {
        return await Promise.race([promise, sleep(ms, undefined, { signal: timer.signal }).then(() => {
            throw new Error(`timed out: ${what}`);
        })]);
    } finally {
        timer.abort();
    }
}

// An origin that can hold answers until `release()`: the next `count` after skipping `after`.
function origin(answer) {
    let plan;
    let requests = 0;
    const server = http.createServer(async (req, res) => {
        requests++;
        let held;
        if (plan && plan.after-- <= 0) {
            held = plan;
            if (--plan.count === 0) plan = undefined;
            held.open++;
            res.on("close", () => {
                held.open--;
                held.closed = Date.now();
            });
        }
        await answer(req, res, async (at) => {
            if (held?.at !== at) return;
            if (++held.arrived === held.expected) held.arrive();
            await held.released;
        });
    });
    return {
        server,
        requests: () => requests,
        hold({ after = 0, at = "head", count = 1 } = {}) {
            const held = { after, at, count, expected: count, arrived: 0, open: 0 };
            held.released = new Promise((done) => { held.release = done; });
            held.pending = new Promise((done) => { held.arrive = done; });
            plan = held;
            return held;
        },
    };
}

// `objects(key)` gives the bytes R2 holds. `test` gets the running Worker; its log is printed if
// the test fails, and must be free of runtime errors if it passes.
export async function withWorker({ build, objects, vars }, test) {
    const r2 = origin(async (req, res, pause) => {
        const { method, object, range } = JSON.parse(req.headers["cf-r2-request"]);
        assert.equal(method, "get");
        await pause("head");
        const whole = objects(object);
        const offset = Number(range.offset);
        const bytes = whole.subarray(offset, offset + Number(range.length));
        const metadata = Buffer.from(JSON.stringify({
            name: object, version: "1", size: whole.length, etag: "0".repeat(32), uploaded: 0,
            httpFields: {}, customFields: [], checksums: {},
            range: { offset, length: bytes.length },
        }));
        res.writeHead(200, {
            "cf-r2-metadata-size": metadata.length,
            "content-length": metadata.length + bytes.length,
        });
        const half = bytes.length >> 1;
        res.write(Buffer.concat([metadata, bytes.subarray(0, half)]));
        await pause("body");
        res.end(bytes.subarray(half));
    });
    const stop = origin(async (_req, res, pause) => {
        await pause("head");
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
            LEAF_SHARED_SECRET: SECRET, ENABLE_SCAN_STREAM: "1", ...vars,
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
        for (const output of [runtime.stdout, runtime.stderr]) {
            output.on("data", (data) => { log += data; });
        }
        let control = "";
        runtime.stdio[3].on("data", (data) => { control += data; });
        const port = await until("workerd listens", () => {
            assert.equal(runtime.exitCode, null, log);
            return control.split("\n").filter(Boolean).map((line) => JSON.parse(line))
                .find(({ event }) => event === "listen")?.port;
        }, 20_000);

        // One connection per request. `received()` is the body so far; `reply` settles with the
        // status and whole body, or an error.
        // `missing` declares that many more body bytes than are ever sent.
        function send(path, body, { whole = true, missing = 0, headers = {} } = {}) {
            const payload = body === undefined ? undefined : JSON.stringify(body);
            const req = http.request({
                port, host: "127.0.0.1", path, method: payload ? "POST" : "GET", agent: false,
                headers: {
                    "x-leaf-shared-secret": SECRET,
                    ...(payload && { "content-length": Buffer.byteLength(payload) + missing }),
                    ...headers,
                },
            });
            const chunks = [];
            const reply = new Promise((done) => {
                req.on("error", (error) => done({ error: String(error) }));
                req.on("response", async (res) => {
                    try {
                        for await (const chunk of res) chunks.push(chunk);
                        done({ status: res.statusCode, body: Buffer.concat(chunks) });
                    } catch (error) {
                        done({ error: String(error) });
                    }
                });
            });
            if (missing) req.write(payload);
            else if (whole) req.end(payload);
            else req.write(payload.slice(0, 1));
            return {
                req, reply, received: () => Buffer.concat(chunks), finish: () => req.end(payload.slice(1)),
            };
        }
        const get = async (path) => {
            const { status, body, error } = await within(path, send(path).reply);
            assert.equal(status, 200, `${path}: ${error}\n${log}`);
            return body.length ? JSON.parse(body) : undefined;
        };
        await test({ r2, stop, send, get, port });
        assert.doesNotMatch(log,
            /different request|cannot perform i\/o|panicked|unreachable|uncaught|after being dropped/i);
        assert.equal(runtime.exitCode, null);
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
}
