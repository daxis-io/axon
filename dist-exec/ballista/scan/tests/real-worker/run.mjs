import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdir, readdir, readFile } from "node:fs/promises";
import { createServer, request as upstream } from "node:http";
import { createRequire } from "node:module";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { guestJoined } from "./guest-joined.mjs";
import { guestProgram } from "./guest-program.mjs";
import { cases, workerLoad } from "./worker-load.mjs";

const crates = fileURLToPath(new URL("../../../../crates/", import.meta.url));
const leafPath = join(crates, "scan-leaf-worker");
const {Miniflare, convertV4MiniflareOptions} = createRequire(join(leafPath, "package.json"))("miniflare");
const fixtures = join(process.env.AXON_STAGE_C, "fixtures");
const secret = "test-private-leaf-canary";
const output = "s3://output/control/";
const artifact = join(leafPath, "build");
const module = (file, type, contents) => ({type, path: join(artifact, file), contents});
const leafModules = [
    module("stage-c-leaf.mjs", "ESModule", await readFile(new URL("./leaf-wrapper.mjs", import.meta.url))),
    module("index.js", "ESModule", await readFile(join(artifact, "index.js"))),
    module("index_bg.wasm", "CompiledWasm", await readFile(join(artifact, "index_bg.wasm"))),
];
const stopModules = [
    module("stage-c-stop.js", "ESModule", `
        import { stopStatus } from "./stop-lib.js";
        export default { async fetch(request, env) {
            const response = await stopStatus(request, env);
            if (response.status === 423) await env.TEST_CONTROL.fetch("http://barrier/stopped");
            return response;
        } };
    `),
    module("stop-lib.js", "ESModule", await readFile(join(crates, "front-door/worker/src/lib.js"))),
];

let mf, target, state, starting, concurrency;
let loadedTables;
let stopLimitViolations = 0;
let occupied;
let waiters = new Map();
const live = new Set();
const common = {
    compatibilityDate: "2026-11-17",
    modulesRoot: artifact,
    outboundService: () => new Response(null, {status: 403}),
};

function release(action) {
    const wait = waiters.get(action) ?? [];
    waiters.delete(action);
    for (const done of wait) done();
}

function rendezvous(request) {
    const action = new URL(request.url).pathname.slice(1);
    state.barriers[action] = (state.barriers[action] ?? 0) + 1;
    if (action === "stopped") return new Response(null, {status: 204});
    if (action === "stop-limit-exceeded") {
        stopLimitViolations++;
        return new Response(null, {status: 204});
    }
    if (action === "concurrency") {
        const simultaneous = (waiters.get(action)?.length ?? 0) + 1;
        state.peakConcurrent = Math.max(state.peakConcurrent, simultaneous);
    }
    if (action === "concurrency" && state.barriers[action] >= concurrency) {
        release(action);
        return new Response(null, {status: 204});
    }
    return new Promise(resolve => {
        const old = waiters.get(action) ?? [];
        old.push(() => resolve(new Response(null, {status: 204})));
        waiters.set(action, old);
        if (action === "occupy") occupied?.();
    });
}

async function startWorker(slots, memorySizes = []) {
    concurrency = slots;
    loadedTables = memorySizes;
    mf = new Miniflare(convertV4MiniflareOptions({
        host: "127.0.0.1", port: 0, cf: false, telemetry: {enabled: false},
        workers: [
            {...common, name: "leaf", modules: leafModules,
                r2Buckets: {TABLES: "tables", OUTPUT: "output"},
                serviceBindings: {STOP_STATUS: "stop", TEST_CONTROL: rendezvous},
                bindings: {
                    TABLE_URI_PREFIX: "s3://tables/fixtures/", OUTPUT_URI_PREFIX: output,
                    LEAF_SHARED_SECRET: secret, ENABLE_SCAN_STREAM: "1",
                    MAX_TABLE_GETS_PER_SCAN: "256",
                    MAX_CONCURRENT_SCANS: String(slots),
                    MAX_BUFFERED_BYTES: String(slots * ((memorySizes.some(name => name.startsWith("cpu") || name.startsWith("guest")) ? 16 : 64) << 20)),
                }},
            {...common, name: "stop", modules: stopModules,
                r2Buckets: {CONTROL: "control"}, serviceBindings: {TEST_CONTROL: rendezvous},
                bindings: {
                    ALLOW_HOSTED: "1", SPEND_CAP_USD: "1", STOP_OWNER: "local-proof",
                    CLOUDFLARE_ACCOUNT_ID: "0".repeat(32), OUTPUT_URI_PREFIX: output,
                    CONTROL_BUCKET: "control", BUCKET_ALLOWLIST: "output,control",
                }},
        ],
    }));
    target = await mf.ready;
    const tables = await mf.getR2Bucket("TABLES", "leaf");
    for (const table of await readdir(fixtures)) {
        if (table.endsWith(".json")) continue;
        if (["memory", "cpu", "guest"].some(prefix => table.startsWith(prefix))
            && !memorySizes.includes(table)) continue;
        for (const file of await readdir(join(fixtures, table), {recursive: true})) {
            if (/\.(parquet|bin)$/.test(file)) {
                await tables.put(`fixtures/${table}/${file}`, await readFile(join(fixtures, table, file)));
            }
        }
    }
}

function reset(mode) {
    for (const action of waiters.keys()) release(action);
    waiters = new Map();
    state = {mode, requests: [], busy: 0, barriers: {}, selected: null, peakConcurrent: 0};
}

function choose(request) {
    const {identity: id} = request;
    const same = previous => (
        previous.job === id.job && previous.scan === id.scan && previous.stage === id.stage &&
        previous.stage_attempt === id.stage_attempt && previous.task === id.task &&
        previous.task_attempt === id.task_attempt && previous.slice !== id.slice
    );
    let next;
    if (["transient", "concurrency", "read-cap"].includes(state.mode)) {
        next = state.mode;
    } else if (state.requests.length === 0 && ["headers", "body", "proxy-body", "ignore-disconnect"].includes(state.mode)) {
        next = state.mode;
    } else if (state.mode === "bundle" && !state.selected && id.task_attempt === 0 &&
        state.requests.some(previous => same(previous.identity))) {
        next = "body";
        state.selected = id;
    }
    const trace = {
        identity: id, frames: 0,
        groups: request.task.files.reduce((count, file) => count + file.row_groups.length, 0),
        at_ms: Date.now(),
    };
    state.requests.push(trace);
    return [next, trace];
}

function frames(trace) {
    const header = Buffer.alloc(5);
    let used = 0, tag = 0, left = 0;
    return bytes => {
        let offset = 0;
        while (offset < bytes.length) {
            if (!left) {
                const copied = Math.min(5 - used, bytes.length - offset);
                bytes.copy(header, used, offset, offset + copied);
                offset += copied;
                used += copied;
                if (used < 5) break;
                tag = header[0];
                left = header.readUInt32LE(1);
                used = 0;
            }
            const count = Math.min(left, bytes.length - offset);
            offset += count;
            left -= count;
            if (left === 0 && tag === 2) {
                trace.frames++;
                if (trace.frames === 1) return offset;
            }
        }
    };
}

async function gateInProxy(reply, res, trace) {
    const advance = frames(trace);
    // Only the network consumer stops here. The real Worker and its body
    // receive the same disconnect that a production Worker would.
    for await (const bytes of reply) {
        const offset = trace.frames ? undefined : advance(bytes);
        if (offset !== undefined) {
            if (!res.destroyed) res.write(bytes.subarray(0, offset));
            await rendezvous(new Request("http://barrier/proxy-body"));
            state.barriers["proxy-resumed"] = 1;
            if (!res.destroyed) res.write(bytes.subarray(offset));
        } else if (!res.destroyed) res.write(bytes);
    }
    if (!res.destroyed) res.end();
}

const proxy = createServer(async (req, res) => {
    try {
        assert.equal(req.url, "/v1/scan-stream");
        assert.equal(req.method, "POST");
        assert.equal(req.headers["x-leaf-shared-secret"], secret);
        const chunks = [];
        for await (const bytes of req) chunks.push(bytes);
        const body = Buffer.concat(chunks);
        assert.ok(body.length <= (1 << 20));
        const [mode, trace] = choose(JSON.parse(body));
        if (starting) await starting;
        if (res.destroyed) return;
        const localGate = mode === "proxy-body" || mode === "ignore-disconnect";
        const headers = {...req.headers};
        if (mode && !localGate) headers["x-axon-stage-c"] = mode;
        const reqToWorker = upstream(new URL(req.url, target), {method: req.method, headers}, reply => {
            const headers = {...reply.headers};
            delete headers["transfer-encoding"];
            if (reply.statusCode !== 200) {
                const parts = [];
                reply.on("data", bytes => parts.push(bytes));
                reply.on("end", () => {
                    const refusal = Buffer.concat(parts);
                    try {
                        const code = JSON.parse(refusal).error;
                        if (code === "busy") state.busy++;
                        else console.log(`leaf ingress refused ${reply.statusCode}: ${/^[a-z_]{1,48}$/.test(code) ? code : "unknown"}`);
                    } catch { console.log(`leaf ingress refused ${reply.statusCode}`); }
                    if (!res.destroyed) res.writeHead(reply.statusCode, headers).end(refusal);
                });
            } else {
                res.writeHead(reply.statusCode, headers);
                if (localGate) {
                    gateInProxy(reply, res, trace).catch(() => res.destroy());
                } else {
                    const advance = frames(trace);
                    reply.on("data", bytes => {
                        let pending = bytes;
                        for (let offset; (offset = advance(pending)) !== undefined;) {
                            pending = pending.subarray(offset);
                        }
                    });
                    reply.on("aborted", () => res.destroy());
                    reply.on("error", () => res.destroy());
                    reply.pipe(res);
                }
            }
        });
        res.on("close", () => {
            // Mutation control: model a Worker that never receives disconnect.
            if (mode !== "ignore-disconnect") reqToWorker.destroy();
        });
        reqToWorker.on("error", () => res.destroy());
        reqToWorker.end(body);
    } catch (err) {
        if (err.code !== "ECONNRESET" && !res.destroyed) console.error("fixture proxy:", err.message);
        res.destroy();
    }
});
proxy.on("connection", socket => {
    live.add(socket);
    socket.on("close", () => live.delete(socket));
});

function jsonResponse(res, value) {
    const bytes = Buffer.from(JSON.stringify(value));
    res.writeHead(200, {"Connection": "close", "Content-Length": bytes.length});
    res.end(bytes);
}

const control = createServer(async (req, res) => {
    try {
        const [, command, argument] = req.url.split("/");
        if (command === "reset") reset(argument);
        else if (command === "release") release(argument);
        else if (command === "stop") await (await mf.getR2Bucket("CONTROL", "stop")).put("control/_ops/stop.json", "{}");
        else if (command === "resume") await (await mf.getR2Bucket("CONTROL", "stop")).delete("control/_ops/stop.json");
        else if (command === "restart") {
            state.mode = "normal";
            starting = (async () => {
                for (const connection of live) connection.destroy();
                for (const action of waiters.keys()) release(action);
                await mf.dispose();
                await startWorker(concurrency, loadedTables);
            })();
            await starting;
            starting = undefined;
        } else if (command === "metrics") {
            const response = await fetch(new URL("/v1/metrics", target), {headers: {"x-leaf-shared-secret": secret}});
            assert.equal(response.status, 200);
            jsonResponse(res, await response.json());
            return;
        } else assert.equal(command, "state");
        jsonResponse(res, {...state, openSockets: live.size});
    } catch (err) {
        console.error("fixture control:", err.message);
        res.writeHead(500).end("{}");
    }
});

async function runChild({name, filter = name, env, prefix = false}) {
    const tmp = join(process.env.AXON_STAGE_C, name);
    await mkdir(tmp);
    const args = ["--ignored", ...(prefix ? [] : ["--exact"]), `real_worker::${filter}`];
    const listing = spawn(process.env.AXON_STAGE_C_BINARY, [...args, "--list"]);
    const listed = once(listing, "close");
    const discovered = [];
    for await (const chunk of listing.stdout) discovered.push(chunk);
    assert.equal((await listed)[0], 0, name);
    assert.equal(Buffer.concat(discovered).toString().match(/: test$/gm)?.length,
        prefix ? 7 : 1, `wrong test count for ${name}`);
    const child = spawn(process.env.AXON_STAGE_C_BINARY, [...args, "--nocapture", "--test-threads=1"], {
        stdio: "inherit",
        env: {...process.env, TMPDIR: tmp, AXON_STAGE_C_PROXY: String(proxy.address().port),
            AXON_STAGE_C_CONTROL: String(control.address().port), ...env},
    });
    const [code] = await once(child, "exit");
    assert.equal(code, 0, name);
    assert.deepEqual(await readdir(tmp), [], "host scratch leaked");
}

async function withWorker(slots, memorySizes, tests) {
    reset("normal");
    await startWorker(slots, memorySizes);
    try {
        return await tests();
    } finally {
        for (const action of waiters.keys()) release(action);
        await mf.dispose();
    }
}

async function cpuSlices() {
    const children = execFileSync("ps", ["-o", "pid=,comm=", "--ppid", String(process.pid)],
        {encoding: "utf8"}).trim().split("\n").filter(line => /\bworkerd$/.test(line));
    assert.equal(children.length, 1, "expected one isolated workerd process");
    const pid = Number(children[0].trim().split(/\s+/)[0]);
    const ticks = Number(execFileSync("getconf", ["CLK_TCK"], {encoding: "utf8"}));
    const model = (await readFile("/proc/cpuinfo", "utf8")).match(/^model name\s*:\s*(.+)$/m)?.[1];
    async function cpu() {
        const stat = await readFile(`/proc/${pid}/stat`, "utf8");
        const fields = stat.slice(stat.lastIndexOf(")") + 2).split(" ");
        return (Number(fields[11]) + Number(fields[12])) / ticks;
    }
    for (let run = 1; run <= 3; run++) {
        reset("normal");
        const before = await cpu();
        await runChild({name: `cpu32-${run}`, filter: "cpu_slice_32_mib"});
        const seconds = await cpu() - before;
        console.log(`guest_slice_workerd_cpu_seconds=${seconds.toFixed(2)} run=${run} machine=${model ?? process.arch}`);
        assert.ok(seconds > 0 && seconds < 15, "32 MiB slice used more than half the 30-second CPU budget");
    }
}

try {
    for (const listener of [proxy, control]) {
        listener.listen(0, "127.0.0.1");
        await once(listener, "listening");
    }
    const failures = [];
    const attempt = async run => {
        try { await run(); }
        catch (error) { failures.push(error); }
    };
    const mode = process.argv[2];
    assert.ok(["functional", "memory", "full", "guest", "guest-mutation", "cpu-expanded", "publish", "publish-memory", "publish-one"].includes(mode), "unknown Worker proof suite");
    if (mode.startsWith("publish")) {
        await guestJoined({Miniflare, convertV4MiniflareOptions, leafModules, artifact, common,
            fixtures, secret, output, authorityRoot: join(crates, "../ballista-authority")},
            process.env.AXON_GUEST_CASE, mode === "publish-memory");
    } else if (mode.startsWith("guest")) {
        const occupyWorker = async (plan, send) => {
            const barrier = Promise.withResolvers();
            occupied = barrier.resolve;
            const occupying = fetch(new URL("/v1/scan-stream", target), {
                method: "POST", signal: AbortSignal.timeout(10_000),
                headers: {"x-leaf-shared-secret": secret, "content-type": "application/json", "x-axon-stage-c": "occupy"},
                body: JSON.stringify({...plan, identity: {...plan.identity, job: "guest-slot-control"},
                    task: {...plan.task, files: plan.task.files.slice(0, 1)}}),
            }).then(async reply => {
                assert.equal(reply.status, 200, "slot control was not admitted");
                for await (const chunk of reply.body) assert.ok(chunk.length > 0);
            });
            try {
                await Promise.race([barrier.promise, occupying.then(() => assert.fail("slot control did not hold the first GET"))]);
                await send();
            } finally {
                occupied = undefined;
                release("occupy");
                await occupying;
            }
        };
        await withWorker(1, ["guest-dim", "guest-one", "guest-three"], () =>
            guestProgram(fixtures, target, mode === "guest-mutation", occupyWorker));
    } else if (mode === "functional") {
        await attempt(() => withWorker(1, [], async () => {
            await attempt(() => runChild({name: "worker_", prefix: true}));
            await attempt(() => runChild({name: "shutdown_stress", env: {AXON_STAGE_C_SHUTDOWN_RUNS: "10"}}));
        }));
        await attempt(() => withWorker(1, [], () => runChild({name: "cancellation_mutation"})));
        await attempt(() => withWorker(1, ["cpu32"], cpuSlices));
    } else if (mode === "cpu-expanded") {
        for (const name of cases) {
            await attempt(() => withWorker(3, [name], () => workerLoad(fixtures, target, name, () => state.peakConcurrent, reset)));
        }
    } else {
        const full = mode === "full";
        if (full) await attempt(() => withWorker(1, [], () =>
            runChild({name: "shutdown_stress", env: {AXON_STAGE_C_SHUTDOWN_RUNS: "50"}})));
        const traces = join(process.env.AXON_STAGE_C, "rss");
        await mkdir(traces);

        // Compare the worst of three fresh processes at each full-concurrency size.
        const peaks = new Map();
        for (const slots of full ? [1, 2, 3] : [3]) {
            const sizes = slots === 3 ? (full ? [360, 720, 1440] : [360, 1440]) : [720];
            await attempt(() => withWorker(slots, sizes.map(mib => `memory${mib}`), async () => {
                for (const mib of sizes) {
                    for (let run = 1; run <= (full && slots === 3 ? 3 : 1); run++) {
                        await attempt(async () => {
                            const name = `rss-${mib}-s${slots}-r${run}`;
                            const trace = join(traces, `${name}.jsonl`);
                            console.log(`c8_case ${name}`);
                            await runChild({name, filter: "slow_consumer_host_rss", env: {
                                AXON_STAGE_C_MIB: String(mib), AXON_STAGE_C_SLOTS: String(slots),
                                AXON_STAGE_C_TRACE: trace, MALLOC_ARENA_MAX: "2",
                            }});
                            if (full && slots === 3) {
                                const end = (await readFile(trace, "utf8")).trim().split("\n")
                                    .map(line => JSON.parse(line)).find(row => row.phase === "query_ended");
                                peaks.set(mib, [...(peaks.get(mib) ?? []), end.peak_bytes]);
                            }
                        });
                    }
                }
            }));
        }
        if (full) await attempt(() => {
            const maxima = [360, 720, 1440].map(size => {
                const samples = peaks.get(size);
                assert.equal(samples?.length, 3, `missing RSS points for ${size} MiB`);
                return Math.max(...samples);
            });
            const allowance = 16 * (1 << 20);
            console.log(`c8_doubling peak_bytes=${maxima.join(",")} allowance_bytes=${allowance}`);
            assert.ok(maxima[1] - maxima[0] <= allowance, "RSS grew by over 16 MiB from 360 to 720 MiB");
            assert.ok(maxima[2] - maxima[1] <= allowance, "RSS grew by over 16 MiB from 720 to 1440 MiB");
        });
    }
    assert.equal(stopLimitViolations, 0, "a scan exceeded 16 STOP service calls");
    if (failures.length) throw new AggregateError(failures, "local Worker proof failed");
} finally {
    for (const listener of [proxy, control]) {
        listener.closeAllConnections();
        if (listener.listening) await new Promise(done => listener.close(done));
    }
}
