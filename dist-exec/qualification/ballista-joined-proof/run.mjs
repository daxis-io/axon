import assert from "node:assert/strict";
import {execFileSync, spawn, spawnSync} from "node:child_process";
import {breakpoint} from "./breakpoint.mjs";
import {cases, debuggerPoints, groups} from "./matrix.mjs";
import {randomBytes} from "node:crypto";
import {once} from "node:events";
import {createInterface} from "node:readline";
import {createWriteStream, openSync, closeSync} from "node:fs";
import {chmod, mkdir, mkdtemp, readFile, readdir, writeFile} from "node:fs/promises";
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
// Workerd's local Docker engine injects these six fixed placement placeholders.
const placementEnv = {
    CLOUDFLARE_COUNTRY_A2: "XX",
    CLOUDFLARE_DEPLOYMENT_ID: "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx",
    CLOUDFLARE_LOCATION: "loc01",
    CLOUDFLARE_REGION: "REGN",
    CLOUDFLARE_APPLICATION_ID: "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx",
    CLOUDFLARE_DURABLE_OBJECT_ID: "x".repeat(64),
};
const image = "axon-ballista-guest:joined-ci";
const docker = (...args) => execFileSync("docker", args, {
    encoding: "utf8", timeout: 10_000, stdio: ["ignore", "pipe", "pipe"],
}).trim();
const inspect = id => JSON.parse(docker("inspect", id))[0];
function inspectIfPresent(id) {
    try { return inspect(id); }
    catch (error) {
        if (!String(error.stderr).includes(`No such object: ${id}`)) throw error;
    }
}
const bytes4GiB = 4 * 1024 ** 3;
const viewSort = "SELECT id, concat(md5(CAST(id AS VARCHAR)), body) AS v FROM views ORDER BY id";
const publishDeadline = "guest_publish_deadline";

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
        .map(inspectIfPresent).filter(app => app?.Path === "/axon-ballista-guest"
            && envObject(app.Config.Env).BALLISTA_JOB === job);
    assert.ok(matches.length <= 1, "more than one guest container");
    return matches[0];
}

function sudo(...args) {
    return execFileSync("sudo", args, {encoding: "utf8", timeout: 10_000}).trim();
}

function applyLimits(app, job, leafSecret) {
    function checkEnv(env) {
        const unexpected = Object.keys(env).filter(key => !allowedEnv.has(key) &&
            !(Object.hasOwn(placementEnv, key) && env[key] === placementEnv[key]));
        assert.deepEqual(unexpected, [], "unexpected guest environment names (values withheld)");
        assert.ok(!Object.values(env).some(value => value.includes(leafSecret)), "scan credential reached the guest");
    }
    const env = envObject(app.Config.Env);
    checkEnv(env);
    assert.ok(env.BALLISTA_ATTEMPT === job.token, "wrong guest attempt");
    assert.equal(env.BALLISTA_GATE, "http://gate.internal");
    assert.equal(env.MALLOC_ARENA_MAX, "2");
    assert.equal(app.Config.User, "65532:65532");
    assert.notEqual(app.HostConfig.PidMode, "host", "guest shares the host PID namespace");
    assert.deepEqual(app.HostConfig.PortBindings ?? {}, {});
    assert.equal(app.HostConfig.PublishAllPorts, false);
    const expected = JSON.parse(docker("image", "inspect", image))[0];
    const actual = JSON.parse(docker("image", "inspect", app.Image))[0];
    assert.deepEqual(actual.RootFS.Layers, expected.RootFS.Layers);
    assert.deepEqual(actual.Config.Entrypoint, expected.Config.Entrypoint);
    docker("update", "--cpus", "0.5", "--memory", "4g", "--memory-swap", "4g", app.Id);
    const limited = inspect(app.Id);
    assert.equal(limited.HostConfig.Memory, bytes4GiB);
    assert.equal(limited.HostConfig.MemorySwap, bytes4GiB);
    const pid = limited.State.Pid;
    assert.ok(pid > 0, "missing running guest");
    assert.equal(limited.HostConfig.NanoCpus, 500_000_000);
    const runtimeEnv = envObject(sudo("cat", `/proc/${pid}/environ`).split("\0").filter(Boolean));
    assert.equal(runtimeEnv.MALLOC_ARENA_MAX, "2");
    checkEnv(runtimeEnv);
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
        docker("cp", probe, `${app.id}:/axon-network-probe`);
        const blocked = spawnSync("docker", ["exec", "--user", "65532:65532", app.id,
            "/axon-network-probe", host, port], {timeout: 7000, encoding: "utf8"});
        assert.ok((blocked.status === 1 || blocked.status === 142) &&
            !/Error response from daemon|OCI runtime exec failed/.test(blocked.stderr),
        `guest egress probe did not show refusal (exit ${blocked.status}, signal ${blocked.signal})`);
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
                "--inspector-ip", "127.0.0.1", "--inspector-port", "0",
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
        await this.healthy();
    }

    async healthy() {
        await until(async () => {
            if (this.child.exitCode !== null) throw new Error(`${this.label} exited before health`);
            try { return (await fetch(this.origin + "/health", {signal: AbortSignal.timeout(500)})).status === 204; }
            catch { return false; }
        }, `${this.label} healthy`);
    }

    workers() {
        return execFileSync("ps", ["-ww", "-e", "-o", "pid=,pgid=,state=,comm=,args="], {encoding: "utf8"})
            .split("\n").map(line => line.trim().split(/\s+/))
            // Wrangler's routing proxy uses a direct socket. Only the actual Worker runtime has this argument.
            .filter(([, pgid, state, name, ...args]) => Number(pgid) === this.child.pid && state !== "Z"
                && name?.endsWith("workerd") && args.some(arg => arg.startsWith("--inspector-addr=")))
            .map(([pid]) => Number(pid));
    }

    async crash() {
        const workers = this.workers();
        assert.equal(workers.length, 1, "expected exactly one running workerd for the victim");
        const [victim] = workers;
        // Restarting the supervisor would also change the Docker session and hide surviving guests.
        process.kill(victim, "SIGKILL");
        await until(() => {
            const replacement = this.workers();
            return replacement.length === 1 && replacement[0] !== victim;
        }, `${this.label} workerd replaced`, 15_000);
        await this.healthy();
    }

    async stop() {
        if (!this.child || this.child.exitCode !== null || this.child.signalCode !== null) return;
        process.kill(-this.child.pid, "SIGTERM");
        await Promise.race([
            this.exited,
            delay(10_000, undefined, {ref: false}).then(() => { throw new Error("Wrangler process did not stop"); }),
        ]);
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
    const group = process.argv[2] ?? "normal";
    assert.ok(["normal", "network", "measure", "deadline"].includes(group) || Object.hasOwn(groups, group), "unknown proof group");
    const faults = Object.hasOwn(groups, group) ? cases(group) : [];
    const folder = await mkdtemp(join(process.env.RUNNER_TEMP, "ballista-joined."));
    await chmod(folder, 0o755);
    const authorityName = `joined-authority-${group}`;
    const leafName = `joined-scan-${group}`;
    const authorityPort = await port(), leafPort = await port();
    assert.notEqual(authorityPort, leafPort);
    const leafSecret = randomBytes(24).toString("hex");
    let job, error;
    const probe = join(folder, "network-probe");
    execFileSync("cc", ["-static", "-O2", "-Wall", "-Wextra", "-Werror", join(here, "probe.c"), "-o", probe]);
    const owned = new Set();
    const started = new Map();
    const unidentified = new Map();
    const dockerEvents = spawn("docker", ["events", "--filter", "type=container",
        "--filter", "event=start", "--filter", "event=die", "--format", "{{json .}}"], {stdio: ["ignore", "pipe", "ignore"]});
    const events = createInterface({input: dockerEvents.stdout});
    events.on("line", line => {
        const {Action, Actor} = JSON.parse(line);
        const id = Actor.ID;
        const name = Actor.Attributes.name ?? "";
        if (!name.startsWith("workerd-") || name.endsWith("-proxy")) return;
        let app;
        try {
            app = inspect(id);
        } catch {
            const tag = Actor.Attributes.image;
            if (tag && Action === "start") unidentified.set(id, tag);
        }
        const execution = app?.Path === "/axon-ballista-guest" ? envObject(app.Config.Env).BALLISTA_JOB : undefined;
        if (Action === "die") {
            if (job?.id && (execution === job.id || started.get(job.id)?.includes(id))) {
                const status = spawnSync("docker", ["logs", "--tail", "12", id], {encoding: "utf8", timeout: 1000});
                const lines = `${status.stdout ?? ""}\n${status.stderr ?? ""}`.split("\n")
                    .filter(text => /^(guest_[a-z_]+|\d+ \d+ \d+ \d+)$/.test(text));
                const exit = {code: Number(Actor.Attributes.exitCode), lines};
                job.exits.push(exit);
                if (!job.events.includes("planning")) {
                    console.error(JSON.stringify({test: job.name, event: "guest-exit-before-planning", ...exit}));
                }
            }
            return;
        }
        const key = execution ?? id;
        const starts = started.get(key) ?? [];
        starts.push(id);
        started.set(key, starts);
        if (execution && execution === job?.id) owned.add(id);
    });
    function hit(event) {
        if (job.scenario?.point === event && !job.hit) {
            job.hit = event;
            job.injectedAt = performance.now();
            job.injection = inject(job);
            return job.injection;
        }
    }

    const witness = await listen(async (request, response) => {
        try {
            const event = request.url.slice(1);
            const input = [];
            for await (const chunk of request) input.push(chunk);
            const data = JSON.parse(Buffer.concat(input));
            assert.ok(job, "unsolicited rehearsal checkpoint");
            job.events.push(event);
            if (event === "admitted") {
                assert.ok(job.id === undefined || job.id === data.job, "checkpoint belongs to another job");
                job.id = data.job;
            }
            if (event === "before-bind") {
                const app = await until(() => container(job.id), "Docker guest", 2500);
                owned.add(app.Id);
                job.app ??= applyLimits(app, job, leafSecret);
            }
            if (event === "planning" && job.network) {
                job.network = false;
                await networkCheck(job.app, probe);
                const {denied} = await authority.call("runner-confirm-probe", {job: job.id});
                assert.equal(denied, true, "Runner ingress exposed confirmStopped");
                const current = await authority.call("evidence", {job: job.id});
                assert.equal(current.container_stopped, 0);
            }
            const point = job.scenario?.point ?? (job.name === "joined_image_sort_random_text" ? "compaction" :
                job.name === "joined_image_publish_deadline" ? "publish-deadline" : undefined);
            if (event === "planning" && (debuggerPoints.has(point) || point === "publish-deadline") && !job.debugger) {
                job.debugger = breakpoint(point, job.app.pid, folder, root, () => {
                    if (job.scenario) {
                        void hit(point)?.catch(cause => { error ??= cause; });
                    } else {
                        void job.debugger.then(async debuggerHandle => {
                            if (point === "compaction") job.compacted = true;
                            else {
                                assert.ok(Date.now() < job.deadline, "publish breakpoint arrived after the deadline");
                                const state = await authority.call("evidence", {job: job.id});
                                assert.ok(state.recorded_parts > 0 && job.publishSends === 0);
                                job.publishPaused = true;
                                await delay(Math.max(0, job.deadline + 50 - Date.now()));
                            }
                            await debuggerHandle.detach();
                        }).catch(cause => { error ??= cause; });
                    }
                });
                await job.debugger;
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
            if (event === "metadata-send") job.storageSends.metadata++;
            if (event === "scan-send") job.storageSends.scan++;
            if (event === "put-before") job.storageSends.upload++;
            if (event === "confirm-stop" || event === "confirm-recorded") {
                assert.equal(data.job, job.id);
                const active = container(data.job);
                if (active?.State.Running) {
                    const sameContainer = active.Id === job.app?.id;
                    const sameProcess = active.State.Pid === job.app?.pid;
                    console.error(JSON.stringify({test: job.name, event, liveGuest: true, sameContainer, sameProcess}));
                    throw new Error(`${job.name}: ${event} while Docker still showed a live guest`);
                }
            }
            if (event === "upload-arrival") {
                const busy = (job.name === "joined_image_upload_busy" || job.scenario?.point === "busy-wait") && job.uploads === 0;
                const fail = job.scenario?.point === "cancel-joining" && job.uploads === 0;
                job.uploads++;
                response.writeHead(200, {"content-type": "application/json"}).end(JSON.stringify({busy, fail}));
                return;
            }
            if (event === "before-publish") {
                job.peak = Number(execFileSync("sudo", ["cat", join(job.app.cgroup, "memory.peak")], {encoding: "utf8"}));
                assert.ok(job.peak <= job.app.cap);
                const first = job.publishSends++ === 0;
                const before = first && job.scenario?.point === "retry-uncommitted";
                const after = first && job.scenario?.point === "retry-committed";
                await hit(event);
                response.writeHead(200, {"content-type": "application/json"}).end(JSON.stringify({before, after}));
                return;
            }
            await hit(event);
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
        payload: ["guest-publish-data", 0], dim: ["guest-dim", 0], views: ["joined-random-text", 0]};
    const roots = Object.fromEntries(Object.entries(tables).map(([name, [fixture]]) => [name, `s3://tables/fixtures/${fixture}/`]));
    const output = "s3://output/control/";
    const scanProfile = JSON.parse(await readFile(join(root, "dist-exec/ballista-authority/config/wrangler.scan.example.json")));
    const base = {compatibility_date: "2026-12-17", workers_dev: false, preview_urls: false};
    const wrangler = async (config, value) => writeFile(config, JSON.stringify({...base, ...value}), {mode: 0o600});
    await wrangler(authorityConfig, {
        name: authorityName, main: join(here, "authority.mjs"),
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
        services: Object.entries({RUNNER: "Runner", OPERATOR: "Operator", READER: "ResultReader",
            STOP: "StopStatus", GUEST_GATE: "JoinedGate", SCAN: "JoinedScanDoor"}).map(([binding, entrypoint]) =>
            ({binding, entrypoint, service: authorityName})),
        r2_buckets: [{binding: "METADATA", bucket_name: "joined-tables"}, {binding: "RESULTS", bucket_name: "joined-results"}],
    });
    await wrangler(leafConfig, {
        name: leafName, main: join(here, "leaf.mjs"),
        vars: {...scanProfile.vars, WITNESS: witnessOrigin, AUTHORITY_ORIGIN: `http://127.0.0.1:${authorityPort}`,
            TABLE_URI_PREFIX: "s3://tables/fixtures/", OUTPUT_URI_PREFIX: output,
            ENABLE_SCAN_STREAM: "1", LEAF_SHARED_SECRET: leafSecret},
        services: [{binding: "STOP_STATUS", service: leafName, entrypoint: "JoinedStopDoor"}],
        r2_buckets: [{binding: "TABLES", bucket_name: "joined-tables"}, {binding: "OUTPUT", bucket_name: "joined-output"}],
    });
    const authority = new Wrangler(folder, authorityConfig, "authority", authorityPort);
    const leaf = new Wrangler(folder, leafConfig, "leaf", leafPort);
    async function inject(current) {
        assert.equal(current.hit, current.scenario.point);
        const {victim, point} = current.scenario;
        const row = await authority.call("evidence", {job: current.id});
        const publishedPoint = ["committed", "retry-committed", "before-stop"].includes(point);
        assert.equal(row.state, publishedPoint ? "Published" : "Active");
        const atBarrier = await authority.call("manifest", {job: current.id});
        assert.equal(atBarrier.ok, publishedPoint, "result visibility does not match the kill point");
        if (!publishedPoint) assert.equal(atBarrier.error, "not_published");
        if (["admitted", "armed", "before-bind"].includes(point)) assert.equal(row.bound, 0);
        else assert.equal(row.bound, 1);
        if (point === "admitted" || point === "armed") assert.equal(container(current.id), undefined);
        else assert.ok(container(current.id)?.State.Running, "no guest at the targeted phase");
        if (current.scenario.moment === "last-part") {
            assert.equal(current.uploads, 1, "the single final part was not the first upload");
            assert.equal(sudo("ls", "-A", `/proc/${current.app.pid}/root/scratch`), "",
                "query scratch still present before the final R2 write");
        }
        if (point === "compute") assert.equal(row.counts.scan ?? 0, 0);
        if (point === "finish-running") assert.ok(row.recorded_parts > 0, "no earlier part was stored");
        if (point === "compaction") assert.equal(current.uploads, row.recorded_parts, "a compacting part was already sent");
        if (point === "cancel-joining") assert.ok(!current.events.includes("fail-arrival"));
        if (point === "busy-wait") {
            assert.ok(current.events.includes("upload-busy"), "guest did not receive real busy");
            assert.equal(row.counts.upload ?? 0, 0);
        }
        if (point.startsWith("retry-")) assert.equal(current.publishSends, 1, "retry already arrived");
        if (victim === "stop") {
            const result = await authority.call("stop", {job: current.id});
            assert.equal(result.ok, true);
        } else if (victim === "guest") {
            assert.ok(current.app);
            const active = inspect(current.app.id);
            assert.equal(active.State.Pid, current.app.pid, "wrong guest victim");
            docker("kill", "--signal=KILL", current.app.id);
        } else {
            const process = victim === "authority" ? authority : leaf;
            await process.crash();
        }
        await (await current.debugger)?.detach();
    }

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
    let witnessAssigned = false, recoveryFrom;
    try {
        if (group === "network") {
            sudo("ip", "address", "add", "198.18.0.1/32", "dev", "lo");
            witnessAssigned = true;
        }
        await leaf.start();
        await authority.start();
        const seeds = group === "measure" ? ["huge", "payload", "dim", "views"] : ["fact"];
        if (faults.length) seeds.push("payload");
        if (group === "compute") seeds.push("views");
        for (const alias of seeds) await seed(alias);
        assert.equal((await authority.call("open")).ok, true);
        if (group === "normal") {
            await query("joined_image_query", ["fact"], sqlFor("fact"));
            await query("joined_image_upload_busy", ["fact"], sqlFor("fact"));
        } else if (group === "network") {
            await query("joined_image_network", ["fact"], sqlFor("fact"));
        } else if (group === "deadline") {
            await query("joined_image_publish_deadline", ["fact"], sqlFor("fact"), false, undefined, publishDeadline);
        } else if (group === "measure") {
            await query("joined_image_gib", ["huge"], "SELECT payload FROM huge", true);
            await query("joined_image_sort", ["payload"], "SELECT id, payload FROM payload ORDER BY id DESC");
            await query("joined_image_join", ["payload", "dim"],
                "SELECT f.id, f.payload FROM payload f JOIN dim d ON f.id = d.id ORDER BY f.id");
            await query("joined_image_sort_random_text", ["views"], viewSort);
        } else {
            for (const scenario of faults) {
                const alias = scenario.point === "compaction" ? "views" :
                    ["put-before", "put-after", "finish-running", "cancel-joining"].includes(scenario.moment) ? "payload" : "fact";
                const sql = scenario.point === "compute" ? "SELECT sum(n) AS total FROM (VALUES (1), (2), (3)) AS q(n)" :
                    alias === "views" ? viewSort : sqlFor(alias);
                await query(scenario.name, [alias], sql, false, scenario);
                if (scenario.victim === "stop") assert.equal((await authority.call("open")).ok, true);
                await query(scenario.name + "-next", ["fact"], sqlFor("fact"));
                console.log(JSON.stringify({test: scenario.name + "-recovery", result: "pass",
                    recoveredMs: Math.round(performance.now() - recoveryFrom)}));
            }
        }
        for (const [id, tag] of unidentified) {
            if (owned.has(id)) continue;
            // Never treat a disappeared guest as evidence that a start did not happen.
            try {
                const config = JSON.parse(docker("image", "inspect", tag))[0].Config;
                assert.notDeepEqual(config.Entrypoint, ["/axon-ballista-guest"], "unattributed guest start");
            } catch (cause) {
                if (cause.code === "ERR_ASSERTION") throw cause;
                if (tag.includes("joinedrunner") || tag.includes("axon-ballista-guest")) throw new Error("unattributed guest start");
            }
        }
        console.log(`group complete: ${group}`);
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
        if (job?.debugger) await (await job.debugger.catch(() => undefined))?.detach();
        const stopped = await Promise.allSettled([authority.stop(), leaf.stop()]);
        dockerEvents.kill();
        for (const id of owned) {
            // Delete only the disposable app this proof explicitly identified.
            if (!inspectIfPresent(id)) continue;
            try { docker("rm", "-f", "-v", id); }
            catch (error) {
                if (!/No such container|removal of container .* is already in progress/.test(error.stderr)) throw error;
            }
            await until(() => !inspectIfPresent(id), "disposable guest removed", 5000);
        }
        witness.closeAllConnections();
        await new Promise(done => witness.close(done));
        if (witnessAssigned) sudo("ip", "address", "del", "198.18.0.1/32", "dev", "lo");
        for (const result of stopped) if (result.status === "rejected") throw result.reason;
    }

    function sqlFor(alias) {
        return alias === "payload" ? "SELECT id, payload FROM payload ORDER BY id DESC" :
            "SELECT id FROM fact WHERE id >= 103 ORDER BY id";
    }

    async function query(name, aliases, sql, memory = false, scenario, refusedCode) {
        job = {name, scenario, uploads: 0, publishSends: 0, events: [], debits: {metadata: 0, scan: 0, upload: 0},
            storageSends: {metadata: 0, scan: 0, upload: 0}, maxStop: 0,
            network: name === "joined_image_network", stopCalls: new Map(), exits: []};
        async function maybeDisconnected(call) {
            try { return await call(); }
            catch (cause) {
                if (scenario?.victim !== "authority" || !job.injection) throw cause;
                await job.injection;
                return null;
            }
        }
        const accepted = await maybeDisconnected(() => authority.call("submit", {
            key: name, digest: name, duration: refusedCode === publishDeadline ? 15_000 :
                memory ? 240_000 : name.endsWith("-next") ? 180_000 : 65_000,
        }));
        if (accepted) {
            assert.equal(accepted.ok, true, "admission refused " + (accepted.error ?? ""));
            job.id = accepted.job.id;
            job.deadline = accepted.job.deadline;
            job.token = accepted.token;
            const versions = Object.fromEntries(aliases.map(alias => [alias, tables[alias][1]]));
            const launched = await maybeDisconnected(() => authority.call("launch", {
                job: job.id, token: job.token, sql, tables: versions,
            }));
            if (launched) assert.equal(launched.ok, true, "Runner refused start " + (launched.error ?? ""));
        }
        if (scenario) {
            await until(() => {
                if (error) throw error;
                return Boolean(job.injection);
            }, scenario.name + " checkpoint", 65_000);
            await job.injection;
            assert.equal(job.hit, scenario.point);
            recoveryFrom = job.injectedAt;
        }
        const terminal = await until(async () => {
            if (error) throw error;
            const row = await authority.call("evidence", {job: job.id});
            return row.container_stopped && row;
        }, name + " physical stop", memory ? 300_000 : name.endsWith("-next") ? 240_000 : 150_000);
        assert.ok(!container(job.id)?.State.Running, "authority confirmed a live guest");
        const starts = [...(started.get(job.id) ?? []), ...(started.get(job.app?.id) ?? [])];
        const distinct = new Set(starts).size;
        assert.ok(distinct <= 1 && (refusedCode || starts.length <= 1),
            `${name}: Docker journal recorded ${starts.length} starts across ${distinct} guests`);
        if (job.app) assert.equal(distinct, 1, "Docker journal missed the guest start");
        countsStayInBudget(terminal, job.debits);
        countsStayInBudget(terminal, job.storageSends);
        const manifest = await authority.call("manifest", {job: job.id});
        const publishedPoint = ["committed", "retry-committed", "before-stop"].includes(scenario?.point);
        const mustBeHidden = Boolean(refusedCode) || scenario?.victim === "stop" || (scenario?.victim === "guest" && !publishedPoint);
        if (job.exits.some(exit => exit.lines.includes(publishDeadline))) {
            assert.ok(!job.events.includes("fail-arrival"), "guest sent fail after the publish deadline");
            assert.equal(manifest.ok, false);
            console.log(JSON.stringify({test: name, guestCode: publishDeadline}));
        }
        if (scenario) {
            assert.equal(manifest.ok, terminal.state === "Published");
            if (publishedPoint) assert.equal(manifest.ok, true);
            if (scenario.point === "armed" && scenario.victim === "authority") {
                assert.equal(manifest.ok, false);
                assert.equal(job.app, undefined);
            }
        } else if (!refusedCode) {
            assert.equal(manifest.ok, true, `guest ended in state ${terminal.state}`);
            assert.ok(job.app && job.peak > 0 && job.maxStop > 0 && job.maxStop <= 16);
            assert.ok(job.events.includes("armed") && job.events.includes("before-bind") && job.events.includes("committed"));
            assert.deepEqual(terminal.counts, job.debits);
            if (name === "joined_image_upload_busy") {
                assert.equal(job.events.filter(event => event === "upload-busy").length, 1);
                assert.equal(job.uploads, 2);
                assert.equal(terminal.counts.upload, 1);
            }
            if (name === "joined_image_sort_random_text") assert.equal(job.compacted, true, "sort never compacted Arrow data");
        }
        if (!manifest.ok) {
            assert.equal(manifest.error, "not_published");
            if (refusedCode) {
                await until(() => job.exits.some(exit => exit.code === 1 && exit.lines.includes(refusedCode)), "fixed refusal exit code", 5000);
                assert.equal(job.publishSends, 0);
                if (refusedCode === publishDeadline) {
                    assert.equal(job.publishPaused, true);
                    assert.ok(!job.events.includes("fail-arrival"), "guest sent fail after the publish deadline");
                } else {
                    assert.equal(job.storageSends.scan, 0);
                    assert.equal(job.storageSends.upload, 0);
                }
            }
            console.log(JSON.stringify({test: name, result: "pass", hit: job.hit,
                victim: scenario?.victim, guestCode: refusedCode, state: terminal.state, stopCallsMax: job.maxStop,
                authorized: terminal.counts, storageSends: job.storageSends}));
            return;
        }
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
        assert.ok(!mustBeHidden, "a result that should be private was published");
        console.log(JSON.stringify({test: name, result: "pass", resultBytes: manifest.totalBytes,
            hit: job.hit, victim: scenario?.victim, peakCgroupBytes: job.peak, capBytes: job.app?.cap,
            stopCallsMax: job.maxStop, disk: job.app?.fsType, compacted: job.compacted}));
    }
}

await main();
