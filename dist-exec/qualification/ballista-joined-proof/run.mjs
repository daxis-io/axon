import assert from "node:assert/strict";
import {execFileSync, spawn, spawnSync} from "node:child_process";
import {randomBytes} from "node:crypto";
import {once} from "node:events";
import {createWriteStream, openSync, closeSync} from "node:fs";
import {mkdir, mkdtemp, readFile, readdir, writeFile} from "node:fs/promises";
import {createServer} from "node:http";
import {createServer as tcpServer} from "node:net";
import {join} from "node:path";
import {Readable} from "node:stream";
import {pipeline} from "node:stream/promises";
import {setTimeout as delay} from "node:timers/promises";
import {fileURLToPath} from "node:url";

const here = fileURLToPath(new URL(".", import.meta.url));
const root = fileURLToPath(new URL("../../..", import.meta.url));
const fixtures = join(process.env.AXON_STAGE_C, "fixtures");
const allowedEnv = new Set([
    "PATH", "HOSTNAME", "HOME", "MALLOC_ARENA_MAX", "BALLISTA_JOB", "BALLISTA_ATTEMPT",
    "BALLISTA_SQL", "BALLISTA_TABLES", "BALLISTA_GATE", "BALLISTA_REMAINING_MS",
]);
const image = "axon-ballista-guest:joined-ci";
const roles = ["GuestGate", "Operator", "Runner", "ResultReader", "StopStatus"];
const bind = (name, entrypoint) => ({binding: name, service: "joined-authority", entrypoint});
const docker = (...args) => execFileSync("docker", args, {encoding: "utf8", timeout: 10_000}).trim();
const inspect = id => JSON.parse(docker("inspect", id))[0];
const bytes4GiB = 4 * 1024 ** 3;

function envObject(entries) {
    return Object.fromEntries(entries.map(value => {
        const separator = value.indexOf("=");
        return [value.slice(0, separator), value.slice(separator + 1)];
    }));
}

async function until(check, name, ms = 120_000) {
    const expires = Date.now() + ms;
    while (Date.now() < expires) {
        const answer = await check();
        if (answer) return answer;
        await delay(80);
    }
    throw new Error(`barrier timed out: ${name}`);
}

async function listen(handler) {
    const server = createServer(handler);
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    return server;
}

async function port() {
    const server = await listen((_, res) => res.end());
    const number = server.address().port;
    await new Promise(done => server.close(done));
    return number;
}

function container(job) {
    const matches = docker("ps", "-aq", "--no-trunc").split("\n").filter(Boolean)
        .map(inspect).filter(app => app.Path === "/axon-ballista-guest"
            && envObject(app.Config.Env).BALLISTA_JOB === job);
    assert.ok(matches.length <= 1, "more than one guest container");
    return matches[0];
}

function sudo(...args) {
    return execFileSync("sudo", args, {encoding: "utf8", timeout: 10_000}).trim();
}

function applyLimits(app, job, leafSecret) {
    const env = envObject(app.Config.Env);
    for (const key of Object.keys(env)) assert.ok(allowedEnv.has(key), "unexpected guest environment entry");
    assert.ok(env.BALLISTA_ATTEMPT === job.token, "wrong guest attempt");
    assert.equal(env.BALLISTA_GATE, "http://gate.internal");
    assert.equal(env.MALLOC_ARENA_MAX, "2");
    assert.equal(app.Config.User, "65532:65532");
    assert.ok(!app.Config.Env.some(value => value.includes(leafSecret)), "scan credential reached the image");
    assert.deepEqual(app.HostConfig.PortBindings ?? {}, {});
    assert.equal(app.HostConfig.PublishAllPorts, false);
    const expected = JSON.parse(docker("image", "inspect", image))[0];
    const actual = JSON.parse(docker("image", "inspect", app.Image))[0];
    assert.deepEqual(actual.RootFS.Layers, expected.RootFS.Layers);
    assert.deepEqual(actual.Config.Entrypoint, expected.Config.Entrypoint);
    docker("update", "--restart=no", "--cpus", "0.5", "--memory", "4g", "--memory-swap", "4g", app.Id);
    const limited = inspect(app.Id);
    assert.equal(limited.HostConfig.Memory, bytes4GiB);
    assert.equal(limited.HostConfig.MemorySwap, bytes4GiB);
    assert.equal(limited.HostConfig.RestartPolicy.Name, "no");
    const pid = limited.State.Pid;
    assert.ok(pid > 0, "missing running guest");
    assert.equal(limited.HostConfig.NanoCpus, 500_000_000);
    const runtimeEnv = envObject(sudo("cat", `/proc/${pid}/environ`).split("\0").filter(Boolean));
    assert.equal(runtimeEnv.MALLOC_ARENA_MAX, "2");
    assert.ok(Object.keys(runtimeEnv).every(key => allowedEnv.has(key)), "unexpected credential or environment entry");
    assert.ok(!Object.values(runtimeEnv).some(value => value.includes(leafSecret)), "credential in guest process");
    assert.match(sudo("cat", `/proc/${pid}/status`), /^Uid:\s+65532\s+65532\s/m);
    const membership = sudo("cat", `/proc/${pid}/cgroup`);
    assert.match(membership, /^0::\//);
    const cgroup = join("/sys/fs/cgroup", membership.slice(3));
    const cap = Number(sudo("cat", join(cgroup, "memory.max")));
    assert.equal(cap, bytes4GiB);
    const [quota, period] = sudo("cat", join(cgroup, "cpu.max")).split(/\s+/).map(Number);
    assert.equal(quota * 2, period);
    const scratch = `/proc/${pid}/root/scratch`;
    const [fsType, available, size] = sudo("stat", "-f", "-c", "%T %a %S", scratch).split(" ");
    assert.ok(!["tmpfs", "ramfs"].includes(fsType), "scratch is not disk-backed");
    assert.ok(Number(available) * Number(size) >= 5 * 1024 ** 3, "scratch has less than 5 GiB free");
    assert.equal(sudo("ls", "-A", scratch), "", "scratch was not empty before bind");
    const [uid, gid, mode] = sudo("stat", "-c", "%u %g %a", scratch).split(" ");
    const permissions = Number.parseInt(mode, 8);
    const effectiveMode = uid === "65532" ? permissions >> 6 : gid === "65532" ? permissions >> 3 : permissions;
    assert.equal(effectiveMode & 3, 3, "scratch is not writable and traversable by the guest");
    return {id: limited.Id, pid, cgroup, cap, fsType};
}

async function networkCheck(app, probe) {
    const host = "198.18.0.1";
    let received = 0;
    const server = tcpServer(socket => socket.once("data", () => {
        received++;
        socket.end("HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 17\r\n\r\naxon-host-witness");
    }));
    server.listen(0, host);
    await once(server, "listening");
    const port = String(server.address().port);
    try {
        const control = spawn("docker", ["run", "--rm", "--network", "bridge",
            "-v", `${probe}:/probe:ro`, "--entrypoint", "/probe", image, host, port], {stdio: "ignore"});
        assert.equal((await once(control, "close"))[0], 0, "loopback witness positive control");
        assert.equal(received, 1);
        const blocked = spawnSync("sudo", ["nsenter", "-t", String(app.pid), "-n", "--setuid", "65532",
            "--setgid", "65532", "--", probe, host, port], {timeout: 5000});
        assert.ok(blocked.status === 1 || blocked.signal === "SIGALRM", "guest egress was not refused");
        assert.equal(received, 1, "guest traffic reached the direct witness");
    } finally {
        await new Promise(done => server.close(done));
    }
}

function countsStayInBudget(row, observed) {
    for (const kind of ["metadata", "scan", "upload"]) {
        const spent = row.counts[kind] ?? 0;
        assert.ok(spent >= observed[kind], "authorized send lacks durable debit");
        assert.ok(spent <= row.limits[kind], "authority exceeded its limit");
    }
}

class Wrangler {
    constructor(folder, config, label, number) {
        this.folder = folder;
        this.config = config;
        this.label = label;
        this.number = number;
        this.origin = `http://127.0.0.1:${number}`;
    }

    async start() {
        const log = openSync(join(this.folder, `${this.label}.log`), "a", 0o600);
        try {
            this.child = spawn(join(here, "node_modules/.bin/wrangler"), [
                "dev", "--local", "--ip", "127.0.0.1", "--port", String(this.number),
                "--config", this.config, "--persist-to", join(this.folder, `${this.label}-state`),
            ], {
                cwd: here, detached: true, stdio: ["ignore", log, log],
                env: {...process.env, CI: "true", DOCKER_HOST: "unix:///var/run/docker.sock",
                    BUILDX_BUILDER: "default", WRANGLER_SEND_METRICS: "false",
                    WRANGLER_LOG_PATH: join(this.folder, `${this.label}-wrangler.log`)},
            });
            this.exited = once(this.child, "exit");
        } finally {
            closeSync(log);
        }
        await until(async () => {
            if (this.child.exitCode !== null) throw new Error(`${this.label} exited before health`);
            try { return (await fetch(this.origin + "/health", {signal: AbortSignal.timeout(500)})).status === 204; }
            catch { return false; }
        }, `${this.label} healthy`);
    }

    async stop(signal = "SIGTERM") {
        if (!this.child || this.child.exitCode !== null || this.child.signalCode !== null) return;
        process.kill(-this.child.pid, signal);
        const [, actual] = await Promise.race([
            this.exited,
            delay(10_000, undefined, {ref: false}).then(() => { throw new Error("Wrangler process did not stop"); }),
        ]);
        if (signal === "SIGKILL") assert.equal(actual, signal);
    }

    async call(route, body) {
        const reply = await fetch(this.origin + "/" + route, {
            method: "POST", body: JSON.stringify(body ?? {}), signal: AbortSignal.timeout(180_000),
        });
        assert.equal(reply.status, 200, route);
        return reply.json();
    }
}

async function main() {
    assert.equal(process.env.GITHUB_ACTIONS, "true");
    assert.equal(process.env.RUNNER_ENVIRONMENT, "github-hosted");
    assert.ok(!Object.keys(process.env).some(key => /^(AWS_|CLOUDFLARE_API_TOKEN|CLOUDFLARE_API_KEY)/.test(key)));
    const folder = await mkdtemp(join(process.env.RUNNER_TEMP, "ballista-joined."));
    const authorityPort = await port(), leafPort = await port();
    assert.notEqual(authorityPort, leafPort);
    const leafSecret = randomBytes(24).toString("hex");
    let job, error;
    const probe = join(folder, "network-probe");
    execFileSync("cc", ["-static", "-O2", "-Wall", "-Wextra", "-Werror", join(here, "probe.c"), "-o", probe]);
    const owned = new Set();
    const witness = await listen(async (request, response) => {
        try {
            const event = request.url.slice(1);
            const input = [];
            for await (const chunk of request) input.push(chunk);
            const data = JSON.parse(Buffer.concat(input));
            assert.ok(job, "unsolicited rehearsal checkpoint");
            job.events.push(event);
            if (event === "before-bind") {
                const app = await until(() => container(job.id), "Docker guest", 2500);
                owned.add(app.Id);
                if (!job.app) {
                    job.app = applyLimits(app, job, leafSecret);
                    if (job.network) await networkCheck(job.app, probe);
                }
            }
            if (event === "stop-call") {
                const {scan, calls} = data;
                const seen = job.stopCalls.get(scan) ?? new Set();
                assert.ok(Number.isInteger(calls) && calls >= 1 && calls <= 16, "Worker STOP budget exceeded");
                assert.ok(!seen.has(calls), "duplicate STOP observation");
                seen.add(calls);
                job.stopCalls.set(scan, seen);
                job.maxStop = Math.max(job.maxStop, calls);
            }
            if (event === "debit") job.debits[data.kind] += data.units;
            if (event === "before-publish") {
                job.peak = Number(execFileSync("sudo", ["cat", join(job.app.cgroup, "memory.peak")], {encoding: "utf8"}));
                assert.ok(job.peak <= job.app.cap);
            }
            response.writeHead(204).end();
        } catch (cause) {
            error ??= cause;
            response.writeHead(500).end();
        }
    });
    const witnessOrigin = `http://127.0.0.1:${witness.address().port}`;
    const authorityConfig = join(folder, "authority.json");
    const leafConfig = join(folder, "leaf.json");
    const wrapper = join(folder, "Dockerfile");
    await writeFile(wrapper, `FROM ${image}\n`);
    const tables = {fact: ["guest-three", 0], huge: ["guest-publish-memory", 0],
        payload: ["guest-publish-data", 0], dim: ["guest-dim", 0]};
    const roots = Object.fromEntries(Object.entries(tables).map(([name, [fixture]]) => [name, `s3://tables/fixtures/${fixture}/`]));
    const output = "s3://output/control/";
    const scanProfile = JSON.parse(await readFile(join(root, "dist-exec/ballista-authority/config/wrangler.scan.example.json")));
    const base = {compatibility_date: "2026-12-17", workers_dev: false, preview_urls: false};
    const wrangler = async (config, value) => writeFile(config, JSON.stringify({...base, ...value}), {mode: 0o600});
    await wrangler(authorityConfig, {
        name: "joined-authority", main: join(here, "authority.mjs"),
        vars: {WITNESS: witnessOrigin, LEAF_ORIGIN: `http://127.0.0.1:${leafPort}`,
            TABLE_ROOTS: roots, TABLE_URI_PREFIX: "s3://tables/fixtures/",
            STOP_ROOT: output, LEAF_SHARED_SECRET: leafSecret},
        dev: {enable_containers: true},
        durable_objects: {bindings: Object.entries({
            AUTHORITY: "JoinedAuthority", JOB_RUNNERS: "JoinedRunner", RUNNER_RECONCILER: "RunnerReconciler",
        }).map(([name, class_name]) => ({name, class_name}))},
        migrations: [{tag: "v1", new_sqlite_classes: ["JoinedAuthority", "JoinedRunner", "RunnerReconciler"]}],
        containers: [{name: "joined-guests", class_name: "JoinedRunner", scheduling_policy: "durable_object",
            images: {guest: {dockerfile: wrapper}}}],
        services: Object.entries({RUNNER: roles[2], OPERATOR: roles[1], READER: roles[3], STOP: roles[4],
            GUEST_GATE: "JoinedGate", SCAN: "JoinedScanDoor"}).map(([name, role]) => bind(name, role)),
        r2_buckets: [{binding: "METADATA", bucket_name: "joined-tables"}, {binding: "RESULTS", bucket_name: "joined-results"}],
    });
    await wrangler(leafConfig, {
        name: "joined-scan", main: join(here, "leaf.mjs"),
        vars: {...scanProfile.vars, WITNESS: witnessOrigin, AUTHORITY_ORIGIN: `http://127.0.0.1:${authorityPort}`,
            TABLE_URI_PREFIX: "s3://tables/fixtures/", OUTPUT_URI_PREFIX: output,
            ENABLE_SCAN_STREAM: "1", LEAF_SHARED_SECRET: leafSecret},
        services: [{binding: "STOP_STATUS", service: "joined-scan", entrypoint: "JoinedStopDoor"}],
        r2_buckets: [{binding: "TABLES", bucket_name: "joined-tables"}, {binding: "OUTPUT", bucket_name: "joined-output"}],
    });
    const authority = new Wrangler(folder, authorityConfig, "authority", authorityPort);
    const leaf = new Wrangler(folder, leafConfig, "leaf", leafPort);
    async function seed(alias) {
        const [fixture] = tables[alias];
        for (const path of await readdir(join(fixtures, fixture), {recursive: true})) {
            if (!/\.(parquet|json|bin)$/.test(path)) continue;
            const object = await readFile(join(fixtures, fixture, path));
            for (const service of [authority, leaf]) {
                if (service === leaf && !path.endsWith(".parquet") && !path.endsWith(".bin")) continue;
                const reply = await fetch(service.origin + "/seed?" + new URLSearchParams({
                    key: `fixtures/${fixture}/${path}`,
                }), {method: "POST", body: object});
                assert.equal(reply.status, 204, "fixture seed refused");
            }
        }
    }
    let witnessAssigned = false;
    try {
        sudo("ip", "address", "add", "198.18.0.1/32", "dev", "lo");
        witnessAssigned = true;
        await leaf.start();
        await authority.start();
        for (const alias of Object.keys(tables)) await seed(alias);
        assert.equal((await authority.call("open")).ok, true);
        await query("joined_image_query", ["fact"], "SELECT id FROM fact WHERE id >= 103 ORDER BY id");
        await query("joined_image_gib", ["huge"], "SELECT payload FROM huge", true);
        await query("joined_image_sort", ["payload"], "SELECT id, payload FROM payload ORDER BY id DESC");
        await query("joined_image_join", ["payload", "dim"],
            "SELECT f.id, f.payload FROM payload f JOIN dim d ON f.id = d.id ORDER BY f.id");
    } catch (cause) {
        // Wrangler logs contain synthetic bindings. Keep raw logs local to the runner.
        const redact = text => text.replaceAll(leafSecret, "[redacted]")
            .replace(/[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}/gi, "[redacted]");
        console.error(redact(cause.message));
        if (error) console.error(redact(error.message));
        for (const label of ["authority", "leaf"]) {
            const log = await readFile(join(folder, label + ".log"), "utf8").catch(() => "");
            console.error(redact(log.split("\n").filter(line => /error|failed|warn/i.test(line)).slice(-15).join("\n")));
        }
        process.exitCode = 1;
    } finally {
        await authority.stop();
        await leaf.stop();
        for (const id of owned) {
            // Delete only the disposable app this proof explicitly identified.
            if (docker("ps", "-aq", "--no-trunc").split("\n").includes(id)) docker("rm", "-f", "-v", id);
        }
        witness.closeAllConnections();
        await new Promise(done => witness.close(done));
        if (witnessAssigned) sudo("ip", "address", "del", "198.18.0.1/32", "dev", "lo");
    }

    async function query(name, aliases, sql, memory = false) {
        job = {events: [], debits: {metadata: 0, scan: 0, upload: 0}, maxStop: 0,
            network: name === "joined_image_query", stopCalls: new Map()};
        const accepted = await authority.call("submit", {key: name, digest: name, duration: memory ? 180_000 : 45_000});
        assert.equal(accepted.ok, true, "admission refused " + (accepted.error ?? ""));
        job.id = accepted.job.id;
        job.token = accepted.token;
        const versions = Object.fromEntries(aliases.map(alias => [alias, tables[alias][1]]));
        const launched = await authority.call("launch", {job: job.id, token: job.token, sql, tables: versions});
        assert.equal(launched.ok, true, "Runner refused start " + (launched.error ?? ""));
        const manifest = await until(async () => {
            if (error) throw error;
            const visible = await authority.call("manifest", {job: job.id});
            if (visible.ok) return visible;
            const state = await authority.call("evidence", {job: job.id});
            assert.equal(state.state, "Active", `guest ended in state ${state.state}`);
        }, name + " published", memory ? 180_000 : 45_000);
        assert.ok(job.app && job.peak > 0 && job.maxStop > 0 && job.maxStop <= 16);
        assert.ok(job.events.includes("armed") && job.events.includes("before-bind") && job.events.includes("committed"));
        const saved = join(folder, name);
        await mkdir(saved);
        for (const [number, part] of manifest.parts.entries()) {
            assert.equal(part.number, number);
            const reply = await fetch(authority.origin + "/read", {
                method: "POST", body: JSON.stringify({job: job.id, number}),
            });
            assert.equal(reply.status, 200);
            await pipeline(Readable.fromWeb(reply.body), createWriteStream(join(saved, `${number}.arrow`)));
        }
        if (memory) assert.equal(manifest.totalBytes, 1 << 30);
        const native = "real_worker::guest_published_matches_native";
        const flags = ["--ignored", "--exact", native];
        const bin = process.env.AXON_STAGE_C_BINARY;
        assert.match(execFileSync(bin, [...flags, "--list"], {encoding: "utf8"}), new RegExp(`^${native}: test$`, "m"));
        const oracle = spawn(bin, flags, {stdio: "inherit", env: {...process.env,
            AXON_GUEST_FIXTURES: fixtures, AXON_GUEST_PARTS: saved, AXON_GUEST_SQL: sql,
            AXON_GUEST_ORACLE: JSON.stringify(Object.fromEntries(aliases.map(alias => [alias, tables[alias]]))),
            AXON_GUEST_UNORDERED: memory ? "1" : "0",
        }});
        assert.equal((await once(oracle, "close"))[0], 0, "native oracle mismatch");
        const stopped = await until(async () => {
            const row = await authority.call("evidence", {job: job.id});
            return row.container_stopped && row;
        }, name + " physical stop", 90_000);
        assert.ok(!container(job.id)?.State.Running);
        countsStayInBudget(stopped, job.debits);
        assert.deepEqual(stopped.counts, job.debits);
        console.log(JSON.stringify({test: name, result: "pass", resultBytes: manifest.totalBytes,
            peakCgroupBytes: job.peak, capBytes: job.app.cap, stopCallsMax: job.maxStop, disk: job.app.fsType}));
    }
}

await main();
