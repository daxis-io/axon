// Synthetic joined Workerd/Miniflare COUNT fixture based on the #236/#237 proof.
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import { createReadStream } from "node:fs";
import { mkdir, open, readFile, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { connect, createServer } from "node:net";
import { dirname, join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as pause } from "node:timers/promises";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const sha = bytes => createHash("sha256").update(bytes).digest("hex");
async function fileSha(path) {
    const hash = createHash("sha256");
    for await (const chunk of createReadStream(path)) hash.update(chunk);
    return hash.digest("hex");
}
async function expectFile(path, expected, name) {
    const actual = await fileSha(path);
    assert.equal(actual, expected, `provenance mismatch: ${name}`);
    return actual;
}
if (process.argv.length === 3 && process.argv[2] === "--self-check") {
    const script = fileURLToPath(import.meta.url);
    await expectFile(script, sha(await readFile(script)), "self-check");
    await assert.rejects(expectFile(script, "0".repeat(64), "self-check"), /provenance mismatch/);
    console.log("provenance mismatch rejected");
    process.exit(0);
}

const script = fileURLToPath(import.meta.url);
const pinsText = await readFile(join(here, "inputs-macos-arm64.json"));
const pins = JSON.parse(pinsText).checks;
assert.equal(`${process.platform}-${process.arch}`, pins.platform);
assert.equal(process.version, pins.tools.node);
const profile = await readFile(join(here, "localhost.sb"), "utf8");
const profileSha = sha(profile);
assert.equal(profileSha, pins.sandbox_profile_sha256, "sandbox profile digest mismatch");
const sandboxChild = process.argv[2] === "--sandbox-child";
const args = process.argv.slice(sandboxChild ? 3 : 2);
assert.equal(args.length, 9, "expected scratch, adapter, receiver, reducer, companion, leaf build, tools package, Ballista checkout, and Axon runtime checkout");
const [out, adapter, receiver, reducer, companion, build, tools, ballista, runtime] = args.map(arg => resolve(arg));
const dist = join(runtime, "dist-exec");
const cleanEnv = { PATH: "/usr/bin:/bin" };

if (!sandboxChild) {
    const launcher = "/usr/bin/sandbox-exec";
    execFileSync(launcher, ["-p", profile, process.execPath, script, "--sandbox-child", ...args], {
        env: cleanEnv, stdio: "inherit",
    });
    await writeFile(join(out, "isolation-launch.json"), JSON.stringify({
        launcher, profile_sha256: profileSha, joined_sha256: await fileSha(join(out, "joined.json")),
    }) + "\n", { mode: 0o600, flag: "wx" });
    process.exit(0);
}

// Query the inherited kernel policy and attempt a local bind without connecting or sending packets.
const isolation = JSON.parse(execFileSync("/usr/bin/python3", ["-I", "-c", `
import ctypes, errno, json, os, socket
check = ctypes.CDLL("/usr/lib/libsandbox.1.dylib").sandbox_check
check.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int]
if check(os.getpid(), b"network-outbound", 0) != 1:
    raise SystemExit("sandbox isolation check: unqualified outbound must be denied")
with socket.socket() as probe:
    try:
        probe.bind(("192.0.2.1", 0))
    except OSError as error:
        if error.errno != errno.EPERM:
            raise SystemExit("sandbox isolation check: expected EPERM for non-loopback bind") from error
    else:
        raise SystemExit("sandbox isolation check: non-loopback bind allowed")
print(json.dumps({"unqualified_outbound": "denied", "non_loopback_bind": "EPERM"}))
`], { env: cleanEnv, encoding: "utf8" }));

const git = (dir, ...args) => execFileSync("git", ["-C", dir, ...args], { encoding: "utf8" }).trim();
const cleanHead = dir => {
    assert.equal(git(dir, "status", "--porcelain", "--untracked-files=all"), "", "expected clean qualification inputs");
    return git(dir, "rev-parse", "HEAD");
};
const checkout = resolve(here, "../../..");
const head = cleanHead(checkout);
git(checkout, "merge-base", "--is-ancestor", pins.axon_base, head);
assert.equal(cleanHead(runtime), pins.axon_base, "Axon runtime checkout mismatch");
const ballistaHead = cleanHead(ballista);
assert.equal(ballistaHead, pins.ballista_checkout);
const baseFiles = {};
for (const [name, expected] of Object.entries(pins.axon_base_files)) {
    const baseBytes = execFileSync("git", ["-C", runtime, "show", `${pins.axon_base}:${name}`]);
    assert.equal(sha(baseBytes), expected, `base provenance mismatch: ${name}`);
    baseFiles[name] = await expectFile(join(runtime, name), expected, name);
}
const adapterInputs = {};
for (const [name, expected] of Object.entries(pins.adapter_inputs)) {
    adapterInputs[name] = await expectFile(join(here, name), expected, name);
}
const retainedLinks = {};
for (const line of (await readFile(join(here, "retained-macos.sha256"), "utf8")).trim().split("\n")) {
    const [expected, name] = line.split(/ +/);
    retainedLinks[name] = await expectFile(join(ballista, "target/debug/deps", name), expected, name);
}
const binaries = {};
for (const [name, path] of [
    ["adapter", adapter],
    ["receiver", receiver],
    ["reducer", reducer],
    ["companion", companion],
]) {
    binaries[name] = await expectFile(path, pins.binary_sha256[name], name);
}
const leafFiles = {};
for (const [name, expected] of Object.entries(pins.leaf_files)) {
    leafFiles[name] = await expectFile(join(build, name), expected, name);
}
await expectFile(tools, pins.tools.package_json_sha256, "Miniflare tools package.json");
await expectFile(join(dirname(tools), "package-lock.json"), pins.tools.package_lock_sha256, "Miniflare tools lock");
const require = createRequire(tools);
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");
const workerd = require("workerd");
assert.equal(workerd.version, pins.tools.workerd);
assert.equal(require("miniflare/package.json").version, pins.tools.miniflare);
await expectFile(workerd.default, pins.tools.workerd_sha256, "workerd");
execFileSync(adapter, ["self-check"], { env: cleanEnv, stdio: "inherit" });
await mkdir(out, { mode: 0o700 });
const secret = () => randomBytes(32).toString("hex");
const save = (name, value) => writeFile(join(out, name), JSON.stringify(value, null, 2) + "\n", { mode: 0o600 });

const part = "part-00000-517f5d32-9c95-48e8-82b4-0229cc194867-c000.snappy.parquet";
const log = version => "_delta_log/" + String(version).padStart(20, "0") + ".json";
const source = join(out, "fixture");
await mkdir(join(source, "_delta_log"), { recursive: true });
const fixture = join(dist, "crates/scan-leaf/tests/data/table-without-dv-small");
const data = await readFile(join(fixture, part));
const commit = await readFile(join(fixture, log(0)));
const add = commit.toString().split("\n").find(line => line.startsWith('{"add":'));
assert(add?.includes(part));
const v0 = [[log(0), commit], [part, data]];
const all = [...v0, [log(1), add.replace(part, "new-data.parquet") + "\n"], ["new-data.parquet", data]];
for (const [name, bytes] of all) await writeFile(join(source, name), bytes);
const manifestBytes = JSON.stringify(v0.map(([path, bytes]) => ({ byte_size: bytes.length, path, sha256: sha(bytes) })));
const manifest = sha(manifestBytes);
const snapshot = sha("count-v0:" + manifest);
const active = sha(JSON.stringify([0, [[part, data.length, sha(data)]]]));
const tablePrefix = `synthetic-orders-v1/${manifest}/${snapshot}/`;
const tableUri = "r2://tables/" + tablePrefix;
const outputPrefix = "synthetic-orders-v1/" + secret() + "/";
const outputUri = "r2://exchange/" + outputPrefix;
const stopKey = outputPrefix + "_ops/stop.json";
const stop = JSON.stringify({ version: 1, stopped_by: "qualification", reason: "offline STOP control", at_ms: Date.now() });
const owner = "synthetic fixture owner";
const planning = 16384;
const leafBytes = 16384 + data.length;
const total = planning + leafBytes;
const guard = { version: 1, per_execution: { max_scan_bytes: total, max_tasks: 8, max_parts: 8,
    max_object_ops: 512, max_retries: 0, max_cpu_seconds: 10, max_wall_seconds: 10, max_usd: 0.01 },
    global: { window_ms: 3600000, max_executions: 8, max_scan_bytes: total * 8, max_usd: 1 } };
await save("guard.json", guard);
const credentials = Object.fromEntries(["tables", "exchange", "control"].map(id => [
    id, { id, s3Credentials: { accessKeyId: randomBytes(10).toString("hex"), secretAccessKey: secret() } },
]));
const signingKey = secret();
const leafSecret = secret();
const workers = join(dist, "crates/front-door/worker/src");
const adapterJs = join(dist, "crates/scan-leaf-worker/private-count.js");
const countOrigin = "http://axon-count-dispatch.invalid/v3/count";
const inputChecks = {
    qualification_head: head, input_pins_sha256: sha(pinsText), axon_base: pins.axon_base, axon_base_files: baseFiles,
    ballista_checkout: ballistaHead, retained_link_inputs: retainedLinks, adapter_inputs: adapterInputs,
    verified_binaries: binaries, verified_leaf_files: leafFiles, tools: pins.tools, adapter_self_check: "passed",
    worker_config_source_sha256: await fileSha(fileURLToPath(import.meta.url)),
    spend_guard_sha256: await fileSha(join(out, "guard.json")),
};
const configuredServices = {
    local_intercept: "tests::serve_with_local_intercept: fixed COUNT origin resolved to Miniflare loopback",
    workerd_outbound: "403 deny stub except the fixture's named local service bindings",
    executor_repeat_task: "unexercised",
};
const loop = port => "http://127.0.0.1:" + port;
async function ports(n) {
    const listeners = [];
    try {
        for (let i = 0; i < n; i++) {
            const server = createServer();
            await new Promise((ok, fail) => server.once("error", fail).listen(0, "127.0.0.1", ok));
            listeners.push(server);
        }
        return listeners.map(server => server.address().port);
    } finally {
        await Promise.all(listeners.map(server => new Promise(ok => server.close(ok))));
    }
}
const [nativePort, scheduler, flight, grpc] = await ports(4);
const dispatches = [];
const reads = [];
const events = [];
async function traceLeaf(request) {
    reads.push(await request.json());
    return new Response(null, { status: 204 });
}
async function traceDispatch(request) {
    const bytes = Buffer.from(await request.arrayBuffer());
    const task = JSON.parse(bytes);
    dispatches.push(task);
    events.push({ hop: "CountEgress", execution: task.identity.execution_id, sha256: sha(bytes) });
    return new Response(null, { status: 204 });
}
async function forwardNative(request) {
    const body = await request.text();
    const task = JSON.parse(body);
    dispatches.push(task);
    const res = await fetch(loop(nativePort) + "/v3/tasks", {
        method: "POST", body, headers: {
            "content-type": "application/json", "x-leaf-shared-secret": request.headers.get("x-leaf-shared-secret"),
        }, redirect: "error", signal: AbortSignal.timeout(10000),
    });
    const raw = await res.arrayBuffer();
    events.push({ hop: "native reducer", execution: task.identity.execution_id, status: res.status });
    return new Response(raw, { status: res.status, headers: res.headers });
}
const observe = `
import { CountLeaf } from "./private-count.js";
export class ObservedCountLeaf extends CountLeaf {
    constructor(ctx, env) {
        const observed = Object.create(env);
        async function trace(event) {
            const response = await env.TRACE.fetch("http://proof/trace", {
                method: "POST", body: JSON.stringify(event),
            });
            if (response.status !== 204) throw new Error("TABLES trace unavailable");
        }
        Object.defineProperty(observed, "TABLES", {value: new Proxy(env.TABLES, {get(target, method) {
            // workers-rs checks the binding's constructor name before using it.
            if (method === "constructor") return Reflect.get(target, method);
            return async (key, options) => {
                const requested = options?.range;
                if (method !== "get" || requested?.offset !== 0
                    || !Number.isSafeInteger(requested.length) || requested.length <= 0 || requested.length > 16384) {
                    await trace({method: String(method), blocked: true});
                    throw new Error("unexpected TABLES operation");
                }
                let size, sha256;
                try {
                    const result = await target.get(key, options);
                    size = result?.size;
                    if (!result?.body || size > requested.length) throw new Error("unexpected TABLES object");
                    const [body, evidence] = result.body.tee();
                    const bytes = await new Response(evidence).arrayBuffer();
                    if (bytes.byteLength !== size) throw new Error("unexpected TABLES byte length");
                    const digest = await crypto.subtle.digest("SHA-256", bytes);
                    sha256 = Array.from(new Uint8Array(digest), b => b.toString(16).padStart(2, "0")).join("");
                    const forwarded = new Response(body);
                    return new Proxy(result, {get(object, property) {
                        if (property === "body" || property === "bodyUsed") return forwarded[property];
                        return Reflect.get(object, property, object);
                    }});
                } finally {
                    await trace({method, key, requested, size, sha256});
                }
            };
        }})});
        super(ctx, observed);
    }
}`;
const moduleFiles = (dir, names) => names.map(name => ({ type: "ESModule", path: join(dir, name) }));
const common = { compatibilityDate: "2026-11-01", outboundService: () => new Response(null, { status: 403 }) };
const leafDir = join(out, "leaf");
await mkdir(leafDir);
const mf = new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false },
    resourcePersistencePath: join(out, "workerd-state"),
    workers: [
        { ...common, name: "router", modules: true, script: `
export default {async fetch(req,env) {
    if (req.url === ${JSON.stringify(countOrigin)}) {
        if ((await env.TRACE.fetch(req.clone())).status !== 204) return new Response(null, {status:502});
        return env.EGRESS.fetch(req);
    }
    if (new URL(req.url).pathname === "/native/v3/tasks") return env.NATIVE.fetch(req);
    return new Response(null, {status:404});
}}`,
          serviceBindings: { TRACE: traceDispatch, NATIVE: forwardNative, EGRESS: { name: "egress", entrypoint: "CountEgress" } } },
        { ...common, name: "egress", modulesRoot: workers, modules: moduleFiles(workers, ["count-egress.js", "count-authority-env.js"]),
          bindings: { COUNT_STAGING_ENABLED: "1" },
          serviceBindings: { COUNT_DISPATCH: { name: "dispatch", entrypoint: "CountDispatch" } } },
        { ...common, name: "dispatch", modulesRoot: workers, modules: moduleFiles(workers, ["count-dispatch.js", "lib.js"]),
          bindings: { COUNT_OWNER_SHA256: sha(owner), COUNT_DISPATCH_HMAC_KEY: signingKey, OUTPUT_URI_PREFIX: outputUri },
          r2Buckets: { CONTROL: credentials.control },
          serviceBindings: { COUNT_LEAF: { name: "leaf", entrypoint: "ObservedCountLeaf" } } },
        { ...common, name: "stop", modulesRoot: workers, modules: moduleFiles(workers, ["index.js", "hosted.js", "shared.js", "lib.js"]),
          bindings: { OUTPUT_URI_PREFIX: outputUri, CONTROL_BUCKET: "control", ALLOW_HOSTED: "1", SPEND_CAP_USD: "1",
              STOP_OWNER: "qualification", CLOUDFLARE_ACCOUNT_ID: "0".repeat(32), BUCKET_ALLOWLIST: "tables,exchange,control" },
          r2Buckets: { CONTROL: credentials.control } },
        { ...common, name: "leaf", modulesRoot: leafDir, modules: [
            { type: "ESModule", path: join(leafDir, "observe.mjs"), contents: observe },
            { type: "ESModule", path: join(leafDir, "private-count.js"), contents: await readFile(adapterJs, "utf8") },
            { type: "ESModule", path: join(leafDir, "build/index.js"), contents: await readFile(join(build, "index.js"), "utf8") },
            { type: "CompiledWasm", path: join(leafDir, "build/index_bg.wasm"), contents: await readFile(join(build, "index_bg.wasm")) },
          ],
          serviceBindings: { STOP_STATUS: { name: "stop", entrypoint: "StopStatus" }, TRACE: traceLeaf },
          r2Buckets: { TABLES: credentials.tables, OUTPUT: credentials.exchange },
          bindings: { TABLE_URI_PREFIX: tableUri, OUTPUT_URI_PREFIX: outputUri, LEAF_SHARED_SECRET: leafSecret,
              MAX_CONCURRENT_SCANS: "1", MAX_BUFFERED_BYTES: "16777216" } },
    ],
}));

const children = [];
const addresses = [];
const childEnv = { ...cleanEnv, RUST_LOG: "info,ballista_scheduler=debug,ballista_executor=debug" };
async function start(name, program, args, env = {}, pipe = false) {
    const log = await open(join(out, name + ".log"), "wx", 0o600);
    const child = spawn(program, args, {
        env: { ...childEnv, ...env }, cwd: out, stdio: ["ignore", pipe ? "pipe" : log.fd, log.fd],
    });
    const done = new Promise((ok, fail) => {
        child.once("close", (code, signal) => ok({ code, signal }));
        child.once("error", fail);
    });
    done.catch(() => {});
    children.push({ child, done });
    await log.close();
    return { child, done };
}
async function announced(process, pattern) {
    const signal = AbortSignal.timeout(10000);
    const lines = createInterface({ input: process.child.stdout, signal });
    for await (const line of lines) {
        const found = pattern.exec(line);
        if (found) return found[1];
    }
    throw new Error("missing process address");
}
async function waitFor(check) {
    for (let i = 0; i < 160; i++) {
        const value = await check().catch(() => null);
        if (value) return value;
        await pause(50);
    }
    throw new Error("listener readiness timeout");
}
const http = (url, init) => fetch(url, { signal: AbortSignal.timeout(12000), redirect: "error", ...init });
const api = async path => {
    const res = await http(loop(scheduler) + "/api/" + path, { signal: AbortSignal.timeout(1000) });
    assert.equal(res.status, 200);
    return res.json();
};
const bound = port => new Promise(ok => {
    const socket = connect(port, "127.0.0.1");
    socket.setTimeout(500);
    socket.once("connect", () => { socket.destroy(); ok(true); });
    socket.once("error", () => ok(false));
    socket.once("timeout", () => { socket.destroy(); ok(false); });
});

let control;
try {
    const base = (await mf.ready).origin;
    addresses.push(Number(new URL(base).port));
    const proxy = await start("companion", companion,
        ["tests::serve_with_local_intercept", "--ignored", "--exact", "--nocapture"],
        { AXON_COUNT_TEST_INTERCEPT: new URL(base).host }, true);
    const loopback = await announced(proxy, /^COUNT_TEST_LISTEN=(127[.]0[.]0[.]1:[0-9]+)$/);
    addresses.push(Number(loopback.split(":")[1]));

    const tables = await mf.getR2Bucket("TABLES", "leaf");
    const exchange = await mf.getR2Bucket("OUTPUT", "leaf");
    control = await mf.getR2Bucket("CONTROL", "dispatch");
    for (const [key, bytes] of all) await tables.put(tablePrefix + key, bytes);
    await tables.put(tablePrefix + "_fixture.json", manifestBytes);
    const setup = (prefix, bucket) => ({
        [prefix + "AWS_ENDPOINT"]: base + "/cdn-cgi/local/r2/s3", [prefix + "AWS_REGION"]: "auto",
        [prefix + "AWS_ALLOW_HTTP"]: "true", [prefix + "AWS_ACCESS_KEY_ID"]: credentials[bucket].s3Credentials.accessKeyId,
        [prefix + "AWS_SECRET_ACCESS_KEY"]: credentials[bucket].s3Credentials.secretAccessKey,
    });
    const env = {
        ...setup("OUTPUT_", "exchange"), ...setup("CONTROL_", "control"),
        LEAF_SHARED_SECRET: leafSecret, OUTPUT_URI_PREFIX: outputUri, CONTROL_BUCKET: "control",
    };
    await start("reducer", reducer, [], {
        ...env, ...setup("", "tables"), LISTEN_ADDR: "127.0.0.1:" + nativePort,
        TABLE_URI_PREFIX: "r2://unavailable-table/no-table-access/",
        AWS_ACCESS_KEY_ID: "no-table-access", AWS_SECRET_ACCESS_KEY: "no-table-access",
        MAX_CONCURRENT_SCANS: "1", MAX_BUFFERED_BYTES: "134217728", SCRATCH_DIR: join(out, "reducer-scratch"),
    });
    addresses.push(nativePort);
    await waitFor(async () => (await http(loop(nativePort) + "/healthz", { signal: AbortSignal.timeout(1000) })).ok);
    const receiverEnv = {
        ...env, TABLES: "orders=" + tableUri, COUNT_DISPATCH_HMAC_KEY: signingKey,
        LEAF_ENDPOINTS: "http://" + loopback, NATIVE_ENDPOINTS: base + "/native",
        PRICING_CONFIG: join(dist, "crates/front-door/config/pricing.json"), SPEND_GUARD_CONFIG: join(out, "guard.json"),
        MAX_CONCURRENT_EXECUTIONS: "1", MAX_QUEUED_EXECUTIONS: "0", MAX_TASKS_IN_FLIGHT: "1", MAX_NATIVE_TASKS_IN_FLIGHT: "1",
        LEAF_MAX_BUFFERED_BYTES: "16777216", TARGET_TASK_BYTES: "1048576", STOP_POLL_MS: "100",
    };
    async function provision(label) {
        const grant = secret();
        const execution_id = secret();
        const binding = { execution_id, enforcement_owner: owner, scope_id: "local scope", policy_decision_id: "local decision",
            resource: { connection_id: "local", provider_namespace: "local-tables", provider_object_id: snapshot },
            table_uri: tableUri, delta_version: 0, active_snapshot_sha256: active, manifest_sha256: manifest };
        const expiry = Date.now() + 120000;
        const profile = { port: 0, bearer_sha256: sha(grant), source_directory: source, manifest_json: manifestBytes, binding,
            deadline_at_ms: expiry, max_scan_bytes: total, max_arrow_ipc_bytes: 512,
            hosted: { plan: "one_wasm_scan_one_native_count_reducer", planning_read_bytes: planning,
                output_root: outputUri, control_bucket: "control" } };
        const profileFile = label + ".profile.json";
        await save(profileFile, profile);
        const profileSha = await fileSha(join(out, profileFile));
        const server = await start(label, receiver, ["--authorized-handoff", join(out, profileFile), profileSha], receiverEnv, true);
        const address = await announced(server, /^(127[.]0[.]0[.]1:[0-9]+)$/);
        addresses.push(Number(address.split(":")[1]));
        return { address, grant, request: { binding, deadline_at_ms: expiry, sql: "SELECT COUNT(*) AS row_count FROM axon_table",
            max_scan_bytes: total, max_result_rows: 1, max_preview_string_bytes: 2, max_arrow_ipc_bytes: 512 } };
    }
    const local = await provision("receiver");
    await save("executor-binding.json", local);
    const execution = local.request.binding.execution_id;
    const reservation = id => outputPrefix + "_ops/count-admission-v1/" + sha(owner) + "/" + id;
    const work = join(out, "ballista-scratch");
    await mkdir(work);
    await start("scheduler", adapter, ["scheduler", String(scheduler)]);
    addresses.push(scheduler);
    await waitFor(() => api("executors"));
    await start("executor", adapter, ["executor", String(scheduler), String(flight), String(grpc), work, join(out, "executor-binding.json")]);
    addresses.push(flight, grpc);
    await waitFor(async () => (await api("executors")).length === 1);
    const client = await start("client", adapter, ["client", String(scheduler)], { RUST_LOG: "off" });
    const clientResult = await Promise.race([client.done, pause(20000, null, { ref: false })]);
    assert.equal(clientResult?.code, 0, "Ballista query failed or timed out");
    assert.deepEqual(JSON.parse(await readFile(join(out, "client.log"), "utf8")), { row_count: 10 });

    const verified = (await readFile(join(out, "executor.log"), "utf8")).split("\n")
        .filter(line => line.startsWith("{")).map(line => JSON.parse(line))
        .filter(record => record.event === "verified_count");
    assert.equal(verified.length, 1);
    const assignment = verified[0];
    const [, job, stage, task] = /^TID ([A-Za-z0-9]+)\/(\d+)\.0\/(\d+)\.0$/.exec(assignment.tid);
    assert.equal(assignment.executor, "axon-count-executor");
    assert.equal(assignment.execution, execution);
    assert.equal(assignment.manifest, manifest);
    assert.equal(assignment.arrow_sha256, await fileSha(join(work, "result.arrow")));
    const jobResult = await api("job/" + job);
    assert.equal(jobResult.status, "Completed");
    const schedulerLog = await readFile(join(out, "scheduler.log"), "utf8");
    assert(schedulerLog.split("\n").some(line =>
        line.includes("Launching multi task on executor") && line.includes(assignment.executor)
        && line.includes(`${job}/${stage}/[${task}]`)), "missing scheduler assignment");
    assert.deepEqual(events.map(event => [event.hop, event.execution]), [
        ["CountEgress", execution], ["native reducer", execution],
    ]);
    assert.equal(events[1].status, 200);
    assert.deepEqual(reads.map(read => read.key), [tablePrefix + "_fixture.json", tablePrefix + part]);
    assert.deepEqual(reads.map(read => [read.method, read.requested.length, read.size, read.sha256]), [
        ["get", 16384, Buffer.byteLength(manifestBytes), manifest], ["get", data.length, data.length, sha(data)],
    ]);

    const admission = await control.get(reservation(execution));
    assert(admission);
    const receipt = JSON.parse(await admission.text());
    assert.equal(receipt.reserved_table_read_bytes, total);
    const claimKey = outputPrefix + "_ops/count-read-v1/" + execution;
    assert.equal(await (await exchange.get(claimKey)).text(), events[0].sha256 + ":" + leafBytes);
    const listing = await exchange.list({ prefix: outputPrefix + "x/" + execution + "/", limit: 128 });
    const states = await control.list({ prefix: outputPrefix + "x/" + execution + "/", limit: 128 });
    const inventory = {};
    await mkdir(join(out, "objects"));
    for (const [bucket, list] of [[exchange, listing], [control, states]]) {
        assert(!list.truncated);
        for (const { key, size } of list.objects) {
            assert(size <= 131072 && !(key in inventory));
            const value = Buffer.from(await (await bucket.get(key)).arrayBuffer());
            assert.equal(value.length, size);
            inventory[key] = sha(key);
            await writeFile(join(out, "objects", inventory[key]), value);
        }
    }
    const direct = async ({ address, grant, request }, status, error) => {
        const before = [reads.length, dispatches.length];
        const res = await http("http://" + address + "/private/v1/authorized-count", { method: "POST",
            headers: { authorization: "Bearer " + grant, "content-type": "application/json" },
            body: JSON.stringify(request) });
        assert.equal(res.status, status);
        assert.deepEqual(await res.json(), { error });
        assert.deepEqual([reads.length, dispatches.length], before);
        return { status, error, additional_tables_reads: 0, additional_dispatches: 0 };
    };
    const replay = await direct(local, 409, "execution_used");
    assert.equal((await control.get(reservation(execution))).etag, admission.etag);
    await control.put(stopKey, stop);
    const newScan = await provision("stopped-receiver");
    const stopped = await direct(newScan, 503, "stopped");
    assert.equal(await control.get(reservation(newScan.request.binding.execution_id)), null);

    inputChecks.executor_binding_sha256 = await fileSha(join(out, "executor-binding.json"));
    inputChecks.receiver_profile_sha256 = await fileSha(join(out, "receiver.profile.json"));
    inputChecks.stopped_receiver_profile_sha256 = await fileSha(join(out, "stopped-receiver.profile.json"));
    inputChecks.observed_leaf_source_sha256 = sha(observe);
    assert.equal(receipt.profile_sha256, inputChecks.receiver_profile_sha256);
    await save("joined.json", {
        fixture_binding: local.request.binding, manifest_json: manifestBytes, input_checks: inputChecks, isolation, configured_services: configuredServices,
        assignment, ballista: { job, stage, task, status: jobResult.status },
        events, table_reads: reads, replay, stopped, receipt, inventory, dispatches, outputUri, tableUri,
    });
} finally {
    try {
        await save("hops.json", { events, table_reads: reads });
        if (control) {
            await control.put(stopKey, stop);
            assert.equal(await (await control.get(stopKey)).text(), stop);
        }
    } finally {
        await Promise.all(children.map(async ({ child, done }) => {
            child.kill("SIGTERM");
            const timer = setTimeout(() => child.kill("SIGKILL"), 3000);
            try { await done; } finally { clearTimeout(timer); }
        }));
        await mf.dispose();
        assert((await Promise.all(addresses.map(bound))).every(up => !up), "listener left running");
    }
}
await save("closed-loopback-listeners.json", addresses);
