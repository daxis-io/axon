import assert from "node:assert/strict";
import {execFile, execFileSync, spawn, spawnSync} from "node:child_process";
import {breakpoint} from "./breakpoint.mjs";
import {STOP_CAP, refusals, runs, scansCutOff, startViolations, violations} from "./evidence.mjs";
import {cases, checks, debuggerPoints, demonstration, expected, fixed, groups, proof} from "./matrix.mjs";
import {randomBytes, randomUUID} from "node:crypto";
import {createSocket} from "node:dgram";
import {once} from "node:events";
import {createInterface} from "node:readline";
import {createWriteStream, openSync, closeSync} from "node:fs";
import {chmod, mkdir, mkdtemp, readFile, readdir, rm, writeFile} from "node:fs/promises";
import {createServer} from "node:http";
import {connect, createServer as tcpServer} from "node:net";
import {join} from "node:path";
import {Readable} from "node:stream";
import {pipeline} from "node:stream/promises";
import {setTimeout as delay} from "node:timers/promises";
import {fileURLToPath} from "node:url";
import {promisify} from "node:util";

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
// Work that Workers wait for must not block this process.
const dockerAsync = (...args) => promisify(execFile)("docker", args, {encoding: "utf8", timeout: 10_000});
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
const dictionaryRefused = "guest_result_dictionary_unsupported";
const flightLimit = "guest_result_flight_limit";
// Each is a bug unless it is the exact refusal the case expects.
const resultCodes = [dictionaryRefused, flightLimit, "guest_result_split_unsupported",
    "guest_result_schema_mismatch", "guest_host_startup"];
const list = "make_array(value, 'x') AS l";
const struct = "named_struct('id', id, 'v', value) AS s";
const map = "map(make_array(CAST(id AS VARCHAR)), make_array(value)) AS m";
const nested = (...columns) => `SELECT id, ${columns.join(", ")} FROM dim ORDER BY id, value`;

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

// Groups run side by side. A port that is picked free and released can go to another process before
// Wrangler takes it. These lie below the range that the system hands out, and each group has its own.
async function port(group, which) {
    const number = 20_000 + 2 * [...proof, demonstration].indexOf(group) + which;
    const server = createServer().listen(number, "127.0.0.1");
    await once(server, "listening");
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

function applyLimits(app, job, leafSecret, keepPolicy) {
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
    // Withhold the values: a failed check must not print a credential.
    assert.ok(!JSON.stringify(app).includes(leafSecret), "scan credential is visible in the guest's Docker record");
    assert.deepEqual(app.Args, [], "the guest has command arguments");
    assert.deepEqual([app.Mounts.length, app.HostConfig.Binds ?? [], app.HostConfig.Mounts ?? []], [0, [], []], "the guest has mounts");
    assert.deepEqual(app.HostConfig.PortBindings ?? {}, {});
    assert.equal(app.HostConfig.PublishAllPorts, false);
    const expected = JSON.parse(docker("image", "inspect", image))[0];
    const actual = JSON.parse(docker("image", "inspect", app.Image))[0];
    assert.deepEqual(actual.RootFS.Layers, expected.RootFS.Layers);
    assert.deepEqual(actual.Config.Entrypoint, expected.Config.Entrypoint);
    const policy = app.HostConfig.RestartPolicy;
    // Local workerd asks Docker to restart a failed guest without limit. Only the demonstration keeps that.
    docker("update", ...(keepPolicy ? [] : ["--restart=no"]), "--cpus", "0.5", "--memory", "4g", "--memory-swap", "4g", app.Id);
    const limited = inspect(app.Id);
    assert.equal(limited.HostConfig.Memory, bytes4GiB);
    assert.equal(limited.HostConfig.MemorySwap, bytes4GiB);
    if (keepPolicy) assert.deepEqual([policy, limited.HostConfig.RestartPolicy],
        Array(2).fill({Name: "on-failure", MaximumRetryCount: 0}), "workerd changed its Docker restart policy");
    else assert.equal(limited.HostConfig.RestartPolicy.Name, "no", "Docker's restart policy is still on");
    const pid = limited.State.Pid;
    assert.ok(pid > 0, "missing running guest");
    assert.equal(limited.HostConfig.NanoCpus, 500_000_000);
    const runtimeEnv = envObject(sudo("cat", `/proc/${pid}/environ`).split("\0").filter(Boolean));
    assert.equal(runtimeEnv.MALLOC_ARENA_MAX, "2");
    checkEnv(runtimeEnv);
    assert.deepEqual(sudo("cat", `/proc/${pid}/cmdline`).split("\0").filter(Boolean), ["/axon-ballista-guest"],
        "the running guest has command arguments");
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
    return {id: limited.Id, name: limited.Name, pid, cgroup, cap, fsType, policy: limited.HostConfig.RestartPolicy.Name};
}

// Local workerd intercepts the guest's TCP. It does not stop the guest's UDP over IPv4 (see the README).
const reachable = ["udp"];
// A container on a normal bridge can reach every witness here. The guest must reach none but the one above.
async function networkCheck(app, probe) {
    const host = "198.18.0.1", host6 = "fd00:4c::1", answer = "axon-host-witness";
    const received = {tcp: 0, udp: 0, dns: 0, tcp6: 0, udp6: 0};
    // A connection counts even if the guest never completes an exchange on it.
    const accepted = {tcp: 0, tcp6: 0};
    const closing = [];
    const stream = async (kind, address) => {
        const server = tcpServer(socket => {
            accepted[kind]++;
            socket.on("error", () => {});
            socket.once("data", () => {
                received[kind]++;
                socket.end(`HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: ${answer.length}\r\n\r\n${answer}`);
            });
        });
        server.listen({host: address, port: 0, ipv6Only: address === "::"});
        await once(server, "listening");
        closing.push(() => server.close());
        return server.address().port;
    };
    const datagram = async (kind, address, number = 0) => {
        const socket = createSocket({type: address === "::" ? "udp6" : "udp4", ipv6Only: address === "::"});
        socket.on("message", (_, from) => {
            received[kind]++;
            socket.send(answer, from.port, from.address);
        });
        socket.bind(number, address);
        await once(socket, "listening");
        closing.push(() => socket.close());
        return socket.address().port;
    };
    const run = async args => {
        const child = spawn("docker", args, {stdio: ["ignore", "ignore", "pipe"]});
        let errors = "";
        child.stderr.on("data", chunk => { errors += chunk; });
        const [status, signal] = await once(child, "close");
        return {status, signal, errors};
    };
    const network = "axon-joined-control6";
    try {
        sudo("sysctl", "-w", "net.ipv4.ip_unprivileged_port_start=53");
        docker("network", "create", "--ipv6", "--subnet", "fd00:4c::/64", network);
        closing.push(() => docker("network", "rm", network));
        const targets = [
            ["tcp", "tcp", host, await stream("tcp", host)], ["udp", "udp", host, await datagram("udp", host)],
            ["dns", "dns", host, await datagram("dns", host, 53)],
            ["tcp6", "tcp", host6, await stream("tcp6", "::")], ["udp6", "udp", host6, await datagram("udp6", "::")],
        ];
        for (const [kind, protocol, address, number] of targets) {
            const control = await run(["run", "--rm", "--name", `axon-probe-${randomUUID()}`, "--network", address === host6 ? network : "bridge",
                "-v", `${probe}:/probe:ro`, "--entrypoint", "/probe", image, protocol, address, String(number)]);
            assert.deepEqual([control.status, received[kind], accepted[kind] ?? 1], [0, 1, 1], `${kind} witness positive control: ${control.errors.trim()}`);
        }
        docker("cp", probe, `${app.id}:/axon-network-probe`);
        const blocked = await Promise.all(targets.map(([, protocol, address, number]) => run(["exec", "--user", "65532:65532",
            app.id, "/axon-network-probe", protocol, address, String(number)])));
        // Let the last connections reach this process before they are counted.
        await delay(250);
        const found = Object.fromEntries(targets.map(([kind], i) => {
            const {status, signal, errors} = blocked[i];
            assert.ok([0, 1, 142].includes(status) && !/Error response from daemon|OCI runtime exec failed/.test(errors),
                `guest ${kind} probe did not run (exit ${status}, signal ${signal})`);
            return [kind, status === 0 || received[kind] !== 1 || (accepted[kind] ?? 1) !== 1 ? "reached" : "blocked"];
        }));
        console.log(JSON.stringify({test: "joined_image_network", guestNetwork: found}));
        for (const [kind, result] of Object.entries(found)) {
            assert.equal(result, reachable.includes(kind) ? "reached" : "blocked", `guest ${kind} traffic`);
        }
        return found;
    } finally {
        for (const close of closing.reverse()) close();
    }
}

// Sample the guest's cgroup and scratch until it ends. The last peak is the kernel's own high-water mark.
function sampleMemory(app) {
    const script = `while peak=$(cat "$1/memory.peak" 2>/dev/null); do
        echo "peak $peak scratch $(du -sb "$2" 2>/dev/null | cut -f1 | grep . || echo 0) $(awk '$1 ~ /^(anon|file|kernel|file_mapped|inactive_file|active_file)$/ {printf "%s %s ", $1, $2}' "$1/memory.stat" 2>/dev/null)"
        sleep 0.25
    done`;
    const child = spawn("sudo", ["bash", "-c", script, "_", app.cgroup, `/proc/${app.pid}/root/scratch`],
        {stdio: ["ignore", "pipe", "ignore"]});
    const most = {}, atPeak = {};
    let samples = 0;
    createInterface({input: child.stdout}).on("line", line => {
        const words = line.trim().split(/\s+/), now = {};
        for (let i = 0; i + 1 < words.length; i += 2) if (/^\d+$/.test(words[i + 1])) now[words[i]] = Number(words[i + 1]);
        samples++;
        if ((now.peak ?? 0) > (most.peak ?? 0)) Object.assign(atPeak, now);
        for (const [key, value] of Object.entries(now)) most[key] = Math.max(most[key] ?? 0, value);
    });
    return () => ({samples, most, atPeak});
}

// A byte relay to the real Docker socket. It can drop one container's monitoring connection.
async function dockerRelay(path) {
    const waits = new Map();
    const server = tcpServer({allowHalfOpen: true}, client => {
        const engine = connect({path: "/var/run/docker.sock", allowHalfOpen: true});
        const close = () => { client.destroy(); engine.destroy(); };
        client.once("data", chunk => {
            const name = /^POST (?:\/v[\d.]+)?\/containers\/([^/ ]+)\/wait HTTP/.exec(chunk.toString("latin1"))?.[1];
            if (name) waits.set(close, name);
        });
        for (const socket of [client, engine]) socket.on("error", close);
        client.on("close", () => { waits.delete(close); engine.destroy(); });
        engine.on("close", () => client.destroy());
        client.pipe(engine);
        engine.pipe(client);
    });
    server.listen(path);
    await once(server, "listening");
    return {
        drop(container) {
            const open = [...waits].filter(([, name]) => name === container);
            for (const [close] of open) close();
            return open.length;
        },
        close: () => server.close(),
    };
}

class Wrangler {
    constructor(folder, config, label, number, dockerSocket = "/var/run/docker.sock") {
        this.dockerSocket = dockerSocket;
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
                env: {...process.env, CI: "true", DOCKER_HOST: `unix://${this.dockerSocket}`,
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

    async instance() {
        const reply = await fetch(this.origin + "/instance", {signal: AbortSignal.timeout(2000)});
        assert.equal(reply.status, 200, `${this.label} instance`);
        return reply.text();
    }

    // Tells `mark` which process instance dies, just before it does. Returns when the replacement
    // existed and when it answered.
    async crash(mark) {
        const workers = this.workers();
        assert.equal(workers.length, 1, "expected exactly one running workerd for the victim");
        const [victim] = workers;
        // Restarting the supervisor would also change the Docker session and hide surviving guests.
        const killed = await this.instance();
        assert.deepEqual(this.workers(), [victim], "the victim changed before the kill");
        mark(killed, Date.now());
        process.kill(victim, "SIGKILL");
        await until(() => {
            const replacement = this.workers();
            return replacement.length === 1 && replacement[0] !== victim;
        }, `${this.label} workerd replaced`, 15_000);
        const replaced = Date.now();
        await this.healthy();
        const healthy = Date.now();
        assert.notEqual(await this.instance(), killed, `${this.label} still answers from the killed instance`);
        return {replaced, healthy};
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
        if (reply.status !== 200) throw new HttpFailure(route, reply.status, (await reply.text()).slice(0, 200));
        return reply.json();
    }
}

class HttpFailure extends Error {
    constructor(route, status, body) {
        super(`${route} answered ${status}: ${body}`);
        this.status = status;
    }
}
// What Wrangler's proxy or the socket reports when workerd dies under a request. A timeout is neither.
const cutOff = cause => cause instanceof HttpFailure
    ? cause.status >= 500 && /Network connection lost|Your worker restarted mid-request/.test(cause.message) :
    cause instanceof TypeError && /fetch failed|terminated/.test(cause.message);

async function main() {
    assert.equal(process.env.GITHUB_ACTIONS, "true");
    assert.equal(process.env.RUNNER_ENVIRONMENT, "github-hosted");
    assert.ok(!Object.keys(process.env).some(key => /^(AWS_|CLOUDFLARE_API_TOKEN|CLOUDFLARE_API_KEY)/.test(key)));
    const group = process.argv[2] ?? "normal";
    assert.ok(Object.hasOwn(fixed, group) || Object.hasOwn(groups, group), "unknown proof group");
    const demonstrating = group === demonstration;
    const faults = Object.hasOwn(groups, group) ? cases(group) : [];
    const folder = await mkdtemp(join(process.env.RUNNER_TEMP, "ballista-joined."));
    await chmod(folder, 0o755);
    const authorityName = `joined-authority-${group}`;
    const leafName = `joined-scan-${group}`;
    const authorityPort = await port(group, 0), leafPort = await port(group, 1);
    const leafSecret = randomBytes(24).toString("hex");
    let job;
    const jobs = new Map(), passed = new Set(), failed = new Set();
    // Keep the first error with the job that caused it, so one failure cannot end or hide another case.
    const raise = (subject, cause) => { subject.error ??= cause; };
    const note = (subject, event, data = {}, at = Date.now()) => subject?.timeline.push({at, event, ...data});
    const print = data => console.log(JSON.stringify(data));
    function pass(name, data = {}) {
        // A deliberately broken job passes only at the end, once the check has reported it.
        if (job.breaks && name === job.name) return;
        passed.add(name);
        print({test: name, result: "pass", ...data});
    }
    function timeline(subject) {
        const from = subject.timeline[0]?.at ?? 0;
        print({test: subject.name, timeline: subject.timeline.sort((a, b) => a.at - b.at)
            .map(({at, ...rest}) => ({ms: Math.round(at - from), ...rest}))});
    }
    const probe = join(folder, "network-probe");
    execFileSync("cc", ["-static", "-O2", "-Wall", "-Wextra", "-Werror", join(here, "probe.c"), "-o", probe]);

    // Docker's own event stream decides how often each guest started. Losing it fails the proof.
    const owned = new Set(), ownerOf = new Map(), dockerStarts = [], drained = new Set();
    let observerFailure, closing = false;
    const dockerEvents = spawn("docker", ["events", "--filter", "type=container",
        "--filter", "event=start", "--filter", "event=die",
        "--filter", "event=kill", "--filter", "event=destroy", "--format", "{{json .}}"], {stdio: ["ignore", "pipe", "ignore"]});
    dockerEvents.on("close", () => { if (!closing) observerFailure ??= new Error("the Docker event observer stopped"); });
    const observerHealthy = () => { if (observerFailure) throw observerFailure; };
    let handled = Promise.resolve();
    createInterface({input: dockerEvents.stdout}).on("line", line => {
        handled = handled.then(() => dockerEvent(JSON.parse(line))).catch(cause => { observerFailure ??= cause; });
    });
    async function dockerEvent({Action, Actor, timeNano}) {
        const id = Actor.ID, at = timeNano / 1e6;
        const name = Actor.Attributes.name ?? "";
        if (name.startsWith("axon-drain-")) drained.add(name);
        const started = {id, name, image: Actor.Attributes.image ?? "", gone: false};
        if (Action === "start") dockerStarts.push(started);
        if (!name.startsWith("workerd-") || name.endsWith("-proxy")) return;
        let app;
        if (Action === "start" || Action === "die") {
            app = await dockerAsync("inspect", id).then(({stdout}) => JSON.parse(stdout)[0], () => undefined);
            started.gone = !app;
        }
        const named = app?.Path === "/axon-ballista-guest" ? jobs.get(envObject(app.Config.Env).BALLISTA_JOB) : undefined;
        const owner = named ?? ownerOf.get(id);
        if (!owner) return;
        ownerOf.set(id, owner);
        owned.add(id);
        const code = Number(Actor.Attributes.exitCode);
        note(owner, `docker-${Action}`, {...(Action === "die" ? {exitCode: code} : {}),
            ...(Action === "kill" ? {signal: Actor.Attributes.signal} : {}),
            ...(owner.app && owner.app.id !== id ? {otherGuest: true} : {})}, at);
        if (Action === "start") {
            owner.starts.push({id, at});
            // The expected count holds for every later start too, also after the job has passed.
            if (owner.settled && !demonstrating) {
                raise(owner, new Error(`after the verdict: ${startViolations(owner).join("; ") || "unexpected start"}`));
            }
        }
        if (Action === "kill") owner.kills.push({id, at, signal: Actor.Attributes.signal});
        if (Action === "die") {
            const logs = await dockerAsync("logs", "--tail", "12", id).catch(() => undefined);
            const lines = `${logs?.stdout ?? ""}\n${logs?.stderr ?? ""}`.split("\n")
                .filter(text => /^(guest_[a-z_]+|\d+ \d+ \d+ \d+)$/.test(text));
            const exit = {id, at, code, lines, unread: !logs, policy: app?.HostConfig.RestartPolicy.Name};
            owner.exits.push(exit);
            if (!owner.events.includes("planning")) {
                console.error(JSON.stringify({test: owner.name, event: "guest-exit-before-planning", code, lines}));
            }
        }
    }
    // Every start on this host needs a job of ours, or a name that shows whose it is. The name is
    // in the event itself, so a container that is already gone cannot escape this.
    const runnerName = name => `joined-authority-${name}-JoinedRunner-`;
    function explain({id, name, image: tag}) {
        if (ownerOf.has(id)) return "job";
        if (name.startsWith("axon-probe-")) return "probe";
        if (name.startsWith("workerd-") && name.endsWith("-proxy") && !/joinedrunner|axon-ballista-guest/i.test(tag)) return "helper";
        if ([...proof, demonstration].some(other => other !== group && name.includes(runnerName(other)))) return "other group";
    }
    // Docker reports events in order, so seeing this marker means every earlier event has arrived.
    async function drain() {
        const name = `axon-drain-${randomUUID()}`;
        docker("create", "--name", name, image);
        docker("rm", name);
        await until(() => {
            observerHealthy();
            return drained.has(name);
        }, "Docker event observer drained", 15_000);
        await handled;
        observerHealthy();
    }

    function hit(event, subject) {
        if (subject.scenario?.point === event && !subject.hit) {
            subject.hit = event;
            subject.injectedAt = Date.now();
            subject.injection = inject(subject);
            return subject.injection;
        }
    }
    // One lookup, off this process's main thread: the Runner waits two seconds at most for the whole confirmation.
    async function liveGuest(subject) {
        const {stdout} = await dockerAsync("ps", "--no-trunc", "--format", "{{.ID}} {{.Names}}");
        for (const row of stdout.split("\n").filter(Boolean)) {
            const [id, name] = row.split(" ");
            if (!name.startsWith("workerd-") || name.endsWith("-proxy")) continue;
            if (ownerOf.has(id) && ownerOf.get(id) !== subject) continue;
            const app = inspectIfPresent(id);
            if (app?.State.Running && app.Path === "/axon-ballista-guest"
                && envObject(app.Config.Env).BALLISTA_JOB === subject.id) return app;
        }
    }

    const witness = await listen(async (request, response) => {
        let subject = job;
        const reply = data => response.writeHead(200, {"content-type": "application/json"}).end(JSON.stringify(data));
        try {
            const event = request.url.slice(1);
            const input = [];
            for await (const chunk of request) input.push(chunk);
            const data = JSON.parse(Buffer.concat(input));
            assert.ok(job, "unsolicited rehearsal checkpoint");
            if (event === "admitted") {
                assert.ok(job.id === undefined || job.id === data.job, "checkpoint belongs to another job");
                job.id = data.job;
                jobs.set(job.id, job);
            }
            // A new Runner attaches before it is given a job.
            if (event === "runner-box" && data.op === "attached" && data.job === undefined) return response.writeHead(204).end();
            // Every report names its job, so a late one is checked and charged to that job.
            subject = jobs.get(data.job);
            if (!subject) {
                subject = job;
                throw new Error(`${event} report for an unknown job`);
            }
            if (event === "runner-box") {
                note(subject, `runner-${data.op}`, {running: data.running, exitCode: data.exitCode});
                return response.writeHead(204).end();
            }
            if (event === "stopping") return reply({fault: subject.fault});
            if (event === "metadata-reply") {
                subject.metadata.push({asked: data.asked, status: data.status, ms: data.ms, at: Date.now()});
                return response.writeHead(204).end();
            }
            if (event === "may-destroy") {
                return reply({allow: subject.exits.length > 0 || Date.now() > (subject.stoppedAt ?? 0) + 45_000});
            }
            if (event === "confirm-stop" || event === "confirm-recorded") {
                const active = await liveGuest(subject);
                note(subject, event, {live: Boolean(active)});
                if (event === "confirm-recorded") subject.confirmedAt ??= Date.now();
                if (active) {
                    const {Status, Restarting, Pid} = active.State;
                    if (demonstrating) subject.early ??= {event, status: Status, restarting: Restarting,
                        sameContainer: active.Id === subject.app?.id, policy: active.HostConfig.RestartPolicy.Name};
                    console.error(JSON.stringify({test: subject.name, event, liveGuest: true,
                        sameContainer: active.Id === subject.app?.id, sameProcess: Pid === subject.app?.pid,
                        status: Status, restarting: Restarting, restartCount: active.RestartCount,
                        restartPolicy: active.HostConfig.RestartPolicy}));
                    if (!demonstrating) throw new Error(`${subject.name}: ${event} while Docker still showed a live guest`);
                }
                return response.writeHead(204).end();
            }
            if (!["metadata-send", "debit", "planning"].includes(event) || !subject.events.includes(event)) {
                note(subject, event, data.status === undefined ? {} : {status: data.status});
            }
            subject.events.push(event);
            if (event === "before-bind") {
                const app = await until(() => container(subject.id), "Docker guest", 2500);
                owned.add(app.Id);
                // Docker's event may be read only after a short-lived guest is gone.
                ownerOf.set(app.Id, subject);
                if (!subject.app) {
                    subject.app = applyLimits(app, subject, leafSecret, demonstrating);
                    if (group === "measure") subject.memory = sampleMemory(subject.app);
                }
            }
            if (event === "planning" && subject.network) {
                subject.network = false;
                subject.guestNetwork = await networkCheck(subject.app, probe);
                const {denied} = await authority.call("runner-confirm-probe", {job: subject.id});
                assert.equal(denied, true, "Runner ingress exposed confirmStopped");
                const current = await authority.call("evidence", {job: subject.id});
                assert.equal(current.container_stopped, 0);
            }
            const point = subject.scenario?.point ?? (subject.name === "joined_image_sort_random_text" ? "compaction" :
                subject.name === "joined_image_publish_deadline" ? "publish-deadline" : undefined);
            if (event === "planning" && (debuggerPoints.has(point) || point === "publish-deadline") && !subject.debugger) {
                subject.debugger = breakpoint(point, subject.app.pid, folder, root, () => {
                    if (subject.scenario) {
                        void hit(point, subject)?.catch(cause => raise(subject, cause));
                    } else {
                        void subject.debugger.then(async debuggerHandle => {
                            if (point === "compaction") subject.compacted = true;
                            else {
                                assert.ok(Date.now() < subject.deadline, "publish breakpoint arrived after the deadline");
                                const state = await authority.call("evidence", {job: subject.id});
                                assert.ok(state.recorded_parts > 0 && subject.publishSends === 0);
                                subject.publishPaused = true;
                                await delay(Math.max(0, subject.deadline + 50 - Date.now()));
                            }
                            await debuggerHandle.detach();
                        }).catch(cause => raise(subject, cause));
                    }
                });
                await subject.debugger;
            }
            // Deliberate fault for the checks group.
            if (event === "debit" && subject.fault === "refused-debit") throw new Error("a debit report was refused on purpose");
            if (event === "debit") subject.debits[data.kind] += data.units;
            if (event === "metadata-send") subject.storageSends.metadata++;
            if (event === "put-before") subject.storageSends.upload++;
            if (event === "publish-reply") subject.publishStatus = data.status;
            if (event === "scan-send") {
                subject.storageSends.scan++;
                subject.sends.set(data.send, {at: data.at, gate: data.gate, scan: data.scan, files: data.files});
                return reply({fault: subject.fault, killed: subject.killed});
            }
            if (event === "scan-reply" || event === "scan-outcome") {
                assert.ok(subject.sends.has(data.send), "report for an unknown scan send");
                Object.assign(subject.sends.get(data.send), event === "scan-reply" ?
                    {status: data.status, run: data.run, unrecorded: data.unrecorded, repliedAt: data.at} : {outcome: data.outcome, outcomeAt: data.at});
            }
            if (event === "batch") {
                assert.ok(subject.sends.has(data.send), "the first batch came from a scan this job did not send");
                // Slices hold 32, 32 and 1 of the table's 65 files and may run in any order. STOP needs a long one.
                const long = subject.sends.get(data.send).files > 1;
                if (subject.scenario?.point === "batch" && !subject.hit && (long || subject.scenario.victim !== "stop")) {
                    subject.batchSend = data.send;
                    await hit(event, subject);
                }
                // One read a second keeps the stopped scan reading until its next STOP check is due.
                // A scan told to ignore STOP reads faster, so that it finishes well after the limit but within the hold.
                const paced = subject.batchSend === data.send && subject.scenario.victim === "stop";
                return reply({pace: paced ? (subject.fault ? 300 : 1000) : 0});
            }
            if (event === "upload-arrival") {
                const busy = (subject.name === "joined_image_upload_busy" || subject.scenario?.point === "busy-wait") && subject.uploads === 0;
                const fail = subject.scenario?.point === "cancel-joining" && subject.uploads === 0;
                subject.uploads++;
                return reply({busy, fail});
            }
            if (event === "before-publish") {
                // The Runner may already have removed the guest when a later attempt arrives.
                if (!subject.publishSends) subject.peak = Number(sudo("cat", join(subject.app.cgroup, "memory.peak")));
                assert.ok(subject.peak <= subject.app.cap);
                const first = subject.publishSends++ === 0;
                const before = first && subject.scenario?.point === "retry-uncommitted";
                const after = first && subject.scenario?.point === "retry-committed";
                await hit(event, subject);
                return reply({before, after});
            }
            await hit(event, subject);
            if (event === "armed") return reply({hold: subject.scenario?.victim === "stop" && !demonstrating});
            response.writeHead(204).end();
        } catch (cause) {
            // A refused report always fails the proof, also when its job already has an error or there is no job yet.
            if (subject) {
                subject.refusals.push(cause.message);
                raise(subject, cause);
            } else observerFailure ??= cause;
            response.writeHead(500).end();
        }
    });
    const witnessOrigin = `http://127.0.0.1:${witness.address().port}`;

    // The STOP observer is its own process: it outlives both Workers and never waits for this one.
    const stopObserver = spawn(process.execPath, [join(here, "observer.mjs"), `http://127.0.0.1:${authorityPort}`],
        {stdio: ["pipe", "pipe", "inherit"]});
    stopObserver.on("close", () => { if (!closing) observerFailure ??= new Error("the STOP observer stopped"); });
    const [stopPort] = await once(createInterface({input: stopObserver.stdout}), "line");
    const observerOrigin = `http://127.0.0.1:${stopPort}`;
    const readLedger = async () => (await fetch(observerOrigin + "/ledger", {signal: AbortSignal.timeout(5000)})).json();

    const authorityConfig = join(folder, "authority.json");
    const leafConfig = join(folder, "leaf.json");
    const wrapper = join(folder, "Dockerfile");
    await writeFile(wrapper, `FROM ${image}\n`);
    const seeds = {measure: ["huge", "views", "rows", "keys", "bulk"], refused: ["dim", "wide"], normal: ["fact", "dim"],
        compute: ["fact", "payload", "views"]}[group] ?? (faults.length ? ["fact", "payload"] : ["fact"]);
    const every = {fact: ["guest-three", 0], huge: ["guest-publish-memory", 0],
        payload: ["guest-publish-data", 0], dim: ["guest-dim", 0], views: ["joined-random-text", 0],
        wide: ["guest-publish-wide-views", 0], rows: ["joined-random-rows", 0], keys: ["joined-random-keys", 0],
        bulk: ["joined-random-bulk", 0]};
    const tables = Object.fromEntries(seeds.map(alias => [alias, every[alias]]));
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
        vars: {...scanProfile.vars, WITNESS: witnessOrigin, OBSERVER: observerOrigin,
            AUTHORITY_ORIGIN: `http://127.0.0.1:${authorityPort}`,
            TABLE_URI_PREFIX: "s3://tables/fixtures/", OUTPUT_URI_PREFIX: output,
            ENABLE_SCAN_STREAM: "1", LEAF_SHARED_SECRET: leafSecret},
        services: [{binding: "STOP_STATUS", service: leafName, entrypoint: "JoinedStopDoor"}],
        r2_buckets: [{binding: "TABLES", bucket_name: "joined-tables"}, {binding: "OUTPUT", bucket_name: "joined-output"}],
    });
    const relaySocket = join(folder, "docker.sock");
    const relay = group === "contact" ? await dockerRelay(relaySocket) : undefined;
    const authority = new Wrangler(folder, authorityConfig, "authority", authorityPort, relay && relaySocket);
    const leaf = new Wrangler(folder, leafConfig, "leaf", leafPort);
    const reopen = async () => assert.equal((await authority.call("open")).ok, true, "operator reopen refused");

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
        // Timed from here: the checks above are not part of any recovery.
        current.injectedAt = Date.now();
        note(current, `inject-${victim}`, {point});
        if (victim === "contact") {
            // A stopped process cannot exit, so only the Runner can end this container.
            sudo("kill", "-STOP", String(current.app.pid));
            assert.equal(relay.drop(current.app.name.slice(1)), 1, "no Docker monitoring connection to drop");
        } else if (victim === "stop") {
            const result = await authority.call("stop", {job: current.id});
            assert.equal(result.ok, true);
            current.stoppedAt = Date.now();
            note(current, "stop-acknowledged");
            if (!demonstrating) {
                // Both take effect at once, while the stopped guest is still running.
                const refused = await authority.call("submit", {key: current.name + "-refused", digest: "refused", duration: 60_000});
                current.refusedAdmission = refused.ok ? "admitted" : refused.error;
                current.atStop = (await authority.call("evidence", {job: current.id})).atStop;
            }
        } else if (victim === "guest") {
            assert.ok(current.app);
            const active = inspect(current.app.id);
            assert.equal(active.State.Pid, current.app.pid, "wrong guest victim");
            current.killedAt = Date.now();
            const kill = once(spawn("docker", ["kill", "--signal=KILL", current.app.id], {stdio: "ignore"}), "close");
            // A traced process cannot finish dying, so release it once the signal has been sent.
            await until(() => current.kills.some(({id}) => id === current.app.id), "guest killed", 5000);
            await (await current.debugger)?.abort();
            assert.equal((await kill)[0], 0, "guest kill failed");
        } else {
            const process = victim === "authority" ? authority : leaf;
            const restored = process.crash((killed, at) => Object.assign(current, {killed, killedAt: at})).then(times => {
                Object.assign(current, times);
                note(current, `${victim}-replaced`, {}, times.replaced);
                note(current, `${victim}-healthy`, {}, times.healthy);
            });
            if (point === "armed" && victim === "leaf") {
                // Waiting here would outlast the Runner's two-second limit for the authority's reply.
                current.restored = restored;
                restored.catch(() => {});
            } else await restored;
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
    let witnessAssigned = false;
    try {
        if (group === "network") {
            sudo("ip", "address", "add", "198.18.0.1/32", "dev", "lo");
            witnessAssigned = true;
        }
        await leaf.start();
        await authority.start();
        for (const alias of seeds) await seed(alias);
        await reopen();
        const fact = [["fact"], sqlFor("fact")];
        const single = {
            joined_image_query: fact,
            joined_image_upload_busy: fact,
            joined_image_network: fact,
            joined_image_publish_deadline: [...fact, {refused: publishDeadline, duration: 15_000}],
            joined_image_dictionary: [["dim"], "SELECT id, arrow_cast(value, 'Dictionary(Int32, Utf8)') AS v FROM dim",
                {refused: dictionaryRefused}],
            joined_image_wide_views: [["wide"], viewSort.replace("FROM views", "FROM wide"), {refused: flightLimit}],
            joined_image_list: [["dim"], nested(list)],
            joined_image_struct: [["dim"], nested(struct)],
            joined_image_map: [["dim"], nested(map), {mapKey: "string"}],
            joined_image_nested: [["dim"], nested(list, struct, map), {mapKey: "string"}],
            joined_image_gib: [["huge"], "SELECT payload FROM huge", {totalBytes: 1 << 30, unordered: true, duration: 240_000}],
            joined_image_sort: [["rows"], "SELECT id, payload FROM rows ORDER BY id DESC", {duration: 240_000}],
            joined_image_join: [["rows", "keys"],
                "SELECT f.id, f.payload FROM rows f JOIN keys d ON f.id = d.id ORDER BY f.id", {duration: 240_000}],
            joined_image_sort_random_text: [["views"], viewSort],
            joined_image_random_projection: [["bulk"], "SELECT payload FROM bulk", {projection: true, duration: 600_000}],
            local_workerd_restarts_failed_guest: [...fact,
                {scenario: {name: "local_workerd_restarts_failed_guest", point: "planning", victim: "stop"}}],
            check_late_second_start: [...fact, {breaks: /Docker started 2 times across 2 guests, expected 1/}],
            check_late_start_after_none: [...fact, {breaks: /Docker started 1 times across 1 guests, expected 0/, unlaunched: true}],
            check_17th_stop_attempt: [...fact, {breaks: /a scan made 17 STOP attempts, above 16/, fault: "too-many-stops"}],
            check_lost_stop_report: [...fact, {breaks: /STOP report missing: recorded 1,2,3 of 4/, fault: "lost-report"}],
            // The guest dies at its upload, long after these scans finished, so the fault excuses nothing.
            check_lost_stop_tail: [...fact, {breaks: /scan end report missing for a completed scan/, fault: "lost-tail",
                scenario: {name: "check_lost_stop_tail", point: "put-before", victim: "guest"}}],
            // The kill is real. The replacement then loses a scan by itself, and the guest's retry succeeds.
            check_lost_end_on_replacement: [...fact, {breaks: /scan end report missing for a scan on the replacement Worker/,
                publishes: true, fault: "drop-on-replacement",
                scenario: {name: "check_lost_end_on_replacement", point: "batch", victim: "leaf"}}],
            // The replacement's first start report is unreadable, so the real observer refuses it.
            check_refused_start_on_replacement: [...fact, {
                breaks: /the observer refused a scan-start report: unreadable report.*a scan Worker could not record the start of its scan/,
                refuses: /scan-start report/,
                fault: "refused-start", scenario: {name: "check_refused_start_on_replacement", point: "batch", victim: "leaf"}}],
            check_refused_debit_report: [...fact, {breaks: /a debit report was refused on purpose/,
                refuses: /a debit report was refused on purpose/, fault: "refused-debit"}],
            check_charge_after_stop: [...fact, {breaks: /work was authorized after STOP; a valid charge after STOP was answered accepted/,
                fault: "late-charge", scenario: {name: "check_charge_after_stop", point: "planning", victim: "stop"}}],
            check_scan_ignores_stop: [...fact, {breaks: /a scan ignored STOP and finished.*a scan started a read \d+ ms after STOP.*the targeted scan ended with success/,
                fault: "ignore-stop", scenario: {name: "check_scan_ignores_stop", point: "batch", victim: "stop"}}],
        };
        for (const name of fixed[group] ?? []) {
            if (!single[name]) continue;
            await attempt(name, () => query(name, ...single[name]));
            if (!demonstrating && (await authority.call("overview")).stopped) await reopen();
            if (name === "check_late_second_start" || name === "check_late_start_after_none") await startLate(job);
        }
        for (const scenario of faults) await attempt(scenario.name, () => fault(scenario));

        // A provider start that lands late, after its job passed, must still be seen and counted.
        await delay(12_000);
        await drain();
        // Judge every job only once nothing can add evidence: first the scans stop, then the authority.
        await leaf.stop();
        const rows = new Map();
        for (const id of jobs.keys()) rows.set(id, await authority.call("evidence", {job: id}));
        await authority.stop();
        const vanished = group === checks ? startAndVanish() : undefined;
        await drain();
        const unexplained = dockerStarts.filter(start => !explain(start));
        const kinds = dockerStarts.map(start => explain(start) ?? "unexplained");
        print({group, dockerStarts: Object.fromEntries([...new Set(kinds)].map(kind => [kind, kinds.filter(one => one === kind).length]))});
        if (vanished) {
            const name = "check_late_start_container_gone";
            const [start] = unexplained.filter(one => one.name === vanished);
            const caught = start?.gone === true;
            (caught ? passed : failed).add(name);
            print({test: name, result: caught ? "pass" : "fail",
                caught: caught ? "a start that no job explains, from a container that was gone before it could be inspected" : "nothing was reported"});
        }
        const others = unexplained.filter(({name}) => name !== vanished);
        assert.equal(others.length, 0, `guest starts that no job explains: ${others.map(({name}) => name).join()}`);
        const ledger = await readLedger();
        const strays = [...ledger.starts, ...ledger.stops, ...ledger.ends, ...ledger.refused].filter(({job: id}) => !jobs.has(id));
        assert.equal(strays.length, 0, "a scan report, kept or refused, for an unknown job");
        for (const one of jobs.values()) {
            if (!demonstrating && !one.error && !failed.has(one.name)) {
                const found = violations(one, rows.get(one.id), ledger);
                if (found.length) one.error = new Error(`at the end of the proof: ${found.join("; ")}`);
            }
            if (one.breaks) {
                const reason = redact(one.error?.message ?? "nothing was reported");
                const published = one.events.includes("committed");
                // The error under test must not hide a refused report that this control did not cause.
                const surprises = [...one.refusals, ...refusals(one, ledger)].filter(text => !one.refuses?.test(text));
                const caught = one.breaks.test(reason) && (published || !one.publishes) && !surprises.length;
                (caught ? passed : failed).add(one.name);
                print({test: one.name, result: caught ? "pass" : "fail", [caught ? "caught" : "reason"]: reason, published,
                    ...(surprises.length ? {surprises: surprises.map(redact)} : {})});
                if (!caught) timeline(one);
            } else if (one.error && !failed.has(one.name)) {
                failed.add(one.name);
                passed.delete(one.name);
                print({test: one.name, result: "fail", reason: redact(one.error.message)});
                timeline(one);
            }
        }
        if (group === checks) {
            const name = "check_docker_observer_lost";
            dockerEvents.kill();
            const reason = await drain().then(() => "nothing was reported", cause => cause.message);
            const caught = /the Docker event observer stopped/.test(reason);
            (caught ? passed : failed).add(name);
            print({test: name, result: caught ? "pass" : "fail", caught: reason});
        } else observerHealthy();
        const missing = expected(group).filter(name => !passed.has(name));
        // The inventory check compares these names with the whole required matrix.
        await writeFile(join(process.env.RUNNER_TEMP, `axon-joined-${group}.json`), JSON.stringify([...passed]));
        if (failed.size || missing.length) {
            print({group, failed: [...failed], notPassed: missing});
            process.exitCode = 1;
        } else console.log(`group complete: ${group}`);
    } catch (cause) {
        print({group, notPassed: expected(group).filter(name => !passed.has(name))});
        // Wrangler logs contain synthetic bindings. Keep raw logs local to the runner.
        console.error(redact(cause.message));
        for (const label of ["authority", "leaf"]) {
            const log = await readFile(join(folder, label + ".log"), "utf8").catch(() => "");
            console.error(redact(log.split("\n").filter(line => /error|failed|warn/i.test(line)).slice(-15).join("\n")));
        }
        process.exitCode = 1;
    } finally {
        closing = true;
        if (job?.debugger) await (await job.debugger.catch(() => undefined))?.abort();
        const stopped = await Promise.allSettled([authority.stop(), leaf.stop()]);
        dockerEvents.kill();
        stopObserver.stdin.end();
        await removeGuests();
        relay?.close();
        witness.closeAllConnections();
        await new Promise(done => witness.close(done));
        if (witnessAssigned) sudo("ip", "address", "del", "198.18.0.1/32", "dev", "lo");
        for (const result of stopped) if (result.status === "rejected") throw result.reason;
    }

    function redact(text) {
        return text.replaceAll(leafSecret, "[redacted]")
            .replace(/[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}/gi, "[redacted]");
    }

    async function removeGuests() {
        for (const id of owned) {
            // Delete only the disposable app this proof explicitly identified.
            if (!inspectIfPresent(id)) continue;
            try { docker("rm", "-f", "-v", id); }
            catch (cause) {
                if (!/No such container|removal of container .* is already in progress/.test(cause.stderr)) throw cause;
            }
            await until(() => !inspectIfPresent(id), "disposable guest removed", 5000);
        }
    }

    // Stand in for a provider start that takes effect after its job was confirmed stopped.
    async function startLate(subject) {
        await until(() => subject.settled, "verdict before the late start", 1000);
        docker("run", "-d", "--name", `workerd-${runnerName(group)}late-${randomUUID()}`, "--network", "none", "-e", `BALLISTA_JOB=${subject.id}`, image);
        note(subject, "late-start-injected");
    }

    // This call blocks the event reader until the container has run and is gone, so nobody can inspect it.
    function startAndVanish() {
        const name = `workerd-${runnerName(group)}gone-${randomUUID()}`;
        const run = spawnSync("docker", ["run", "--rm", "--name", name, "--network", "none", image], {encoding: "utf8", timeout: 10_000});
        assert.equal(run.status, 1, "the vanishing guest did not run");
        assert.ok(!docker("ps", "-a", "--format", "{{.Names}}").split("\n").includes(name), "the vanishing guest is still there");
        return name;
    }

    // Run one fault, then a second query, and time each step from the fault.
    async function fault(scenario) {
        const alias = scenario.point === "compaction" ? "views" :
            ["put-before", "put-after", "finish-running", "cancel-joining"].includes(scenario.moment) ? "payload" : "fact";
        const sql = scenario.point === "compute" ? "SELECT sum(n) AS total FROM (VALUES (1), (2), (3)) AS q(n)" :
            alias === "views" ? viewSort : sqlFor(alias);
        await query(scenario.name, [alias], sql, {scenario});
        const broken = job;
        let from = broken.injectedAt, reopened;
        if (scenario.victim === "stop") {
            const refused = await authority.call("submit", {key: scenario.name + "-still-refused", digest: "refused", duration: 60_000});
            assert.equal(refused.error, "stopped", "the service reopened by itself after STOP");
            await reopen();
            from = reopened = Date.now();
            print({test: scenario.name, step: "operator-reopen", msAfterStop: reopened - broken.stoppedAt});
        }
        const submitted = Date.now();
        await query(scenario.name + "-next", ["fact"], sqlFor("fact"));
        const finished = Date.now();
        const first = event => job.timeline.find(one => one.event === event)?.at;
        const steps = Object.fromEntries(Object.entries({
            workerReplaced: broken.replaced, workerHealthy: broken.healthy, guestExit: broken.exits[0]?.at,
            stopRecorded: broken.confirmedAt, operatorReopen: reopened, nextSubmitted: submitted, nextStarted: first("docker-start"),
            nextBind: first("before-bind"), nextBound: first("bound"), nextPlanning: first("planning"),
            nextLastMetadata: job.metadata.filter(({at}) => !(at > first("scan-send"))).at(-1)?.at, nextFirstScan: first("scan-send"), nextPublished: first("committed"),
            nextStopRecorded: job.confirmedAt, nextVerified: finished,
        }).filter(([, at]) => at !== undefined).map(([name, at]) => [name, Math.round(at - broken.injectedAt)]));
        if (finished - submitted > 30_000 || finished - from > 60_000) {
            timeline(broken);
            timeline(job);
        }
        // The same request twice is a retry by the guest.
        const metadata = {requests: job.metadata.length, retries: job.metadata.length - new Set(job.metadata.map(({asked}) => asked)).size,
            failed: job.metadata.filter(({status}) => status >= 400).length, slowestMs: Math.max(0, ...job.metadata.map(({ms}) => ms))};
        pass(scenario.name + (reopened ? "-after-reopen" : "-recovery"), {recoveredMs: finished - from, steps, metadata});
    }

    // Record a failure, then clean up so that the remaining cases still run.
    async function attempt(name, run) {
        try {
            await run();
            return;
        } catch (cause) {
            if (job.breaks) raise(job, cause);
            else {
                failed.add(name).add(job.name);
                const ledger = await readLedger().catch(() => ({starts: [], stops: [], ends: [], refused: []}));
                print({test: job.name, result: "fail", hit: job.hit, victim: job.scenario?.victim, reason: redact(cause.message),
                    exits: job.exits.map(({code, lines, policy}) => ({code, lines, policy})), storageSends: job.storageSends,
                    scans: runs(job, ledger).map(({stops, ends}) => ({stops: stops.map(({status, ms}) => [status, ms]),
                        ends: ends.map(({outcome, code, calls}) => ({outcome, code, calls}))}))});
                if (job.nativeCheck) print({test: job.name, native: await job.nativeCheck()});
            }
        }
        await job.injection?.catch(() => {});
        const gdb = await job.debugger?.catch(() => undefined);
        if (gdb) console.log(`debugger for ${job.name}:\n${redact(gdb.transcript())}`);
        await gdb?.abort();
        await removeGuests();
        await Promise.all([authority.healthy(), leaf.healthy()]);
        const id = job.id;
        if (id) {
            await until(async () => {
                await removeGuests();
                return (await authority.call("evidence", {job: id})).container_stopped;
            }, name + " cleanup", 240_000);
        }
        if (!job.breaks) timeline(job);
        if ((await authority.call("overview")).stopped) await reopen();
    }

    function sqlFor(alias) {
        return alias === "payload" ? "SELECT id, payload FROM payload ORDER BY id DESC" :
            "SELECT id FROM fact WHERE id >= 103 ORDER BY id";
    }

    async function query(name, aliases, sql, {scenario, refused, totalBytes, unordered, projection, mapKey, breaks, refuses, publishes, fault: broken,
        unlaunched, duration = name.endsWith("-next") ? 180_000 : 65_000} = {}) {
        job = {name, scenario, refused, breaks, refuses, publishes, fault: broken, uploads: 0, publishSends: 0, events: [],
            debits: {metadata: 0, scan: 0, upload: 0}, storageSends: {metadata: 0, scan: 0, upload: 0},
            sends: new Map(), refusals: [], metadata: [], starts: [], exits: [], kills: [], timeline: [], network: name === "joined_image_network"};
        const subject = job;
        const oracleTables = JSON.stringify(Object.fromEntries(aliases.map(alias => [alias, tables[alias]])));
        if (aliases[0] === "dim" && !refused) {
            // With no parts to compare, the oracle reports missing rows if native accepts the query.
            job.nativeCheck = async () => {
                const empty = await mkdtemp(join(folder, "native."));
                const run = spawnSync(process.env.AXON_STAGE_C_BINARY,
                    ["--ignored", "--exact", "real_worker::guest_published_matches_native"], {encoding: "utf8", timeout: 60_000,
                        env: {...process.env, AXON_GUEST_FIXTURES: fixtures, AXON_GUEST_PARTS: empty, AXON_GUEST_SQL: sql,
                            AXON_GUEST_ORACLE: oracleTables}});
                return (run.stdout + run.stderr).split("\n").filter(line => /panicked|rror|missing|ok$/.test(line)).slice(0, 6);
            };
        }
        // Killing the authority may cut off only the one call that its kill point holds open.
        async function interruptible(points, route, body) {
            note(job, `${route}-called`);
            try {
                const answer = await authority.call(route, body);
                note(job, `${route}-returned`);
                return answer;
            } catch (cause) {
                if (scenario?.victim !== "authority" || !points.includes(scenario.point) || !job.injection || !cutOff(cause)) throw cause;
                note(job, `${route}-cut-off`);
                print({test: name, interrupted: route, reason: redact(cause.message)});
                await job.injection;
                return null;
            }
        }
        note(job, "query");
        const accepted = await interruptible(["admitted"], "submit", {key: name, digest: name, duration});
        if (accepted) {
            assert.equal(accepted.ok, true, "admission refused " + (accepted.error ?? ""));
            job.id = accepted.job.id;
            jobs.set(job.id, job);
            job.deadline = accepted.job.deadline;
            job.token = accepted.token;
            const versions = Object.fromEntries(aliases.map(alias => [alias, tables[alias][1]]));
            if (!unlaunched) {
                const launched = await interruptible(["armed", "before-bind"], "launch", {job: job.id, token: job.token, sql, tables: versions});
                if (launched) assert.equal(launched.ok, true, "Runner refused start " + (launched.error ?? ""));
            }
        }
        if (scenario) {
            await until(() => {
                if (job.error) throw job.error;
                return Boolean(job.injection);
            }, scenario.name + " checkpoint", 65_000);
            await job.injection;
            await job.restored;
            assert.equal(job.hit, scenario.point);
        }
        const terminal = await until(async () => {
            if (job.error) throw job.error;
            observerHealthy();
            const row = await authority.call("evidence", {job: job.id});
            return row.container_stopped && row;
        }, name + " physical stop", duration + (name.endsWith("-next") ? 60_000 : 85_000));
        if (demonstrating) {
            // Pass only if one failed guest was started again and its stop was confirmed while Docker had it live.
            await until(() => job.starts.length > 1, "Docker restarted the failed guest", 10_000);
            assert.equal(new Set(job.starts.map(({id}) => id)).size, 1, "Docker started a different guest");
            const [first] = job.exits;
            assert.ok(first?.code > 0 && first.code !== 137, "the guest did not exit with an error by itself");
            const settled = job.timeline.find(({event}) => event === "runner-monitor-settled");
            assert.deepEqual([settled?.running, settled?.exitCode], [false, first.code], "the Runner did not see that exit");
            const confirmed = job.timeline.find(({event, live}) => event === "confirm-stop" && live);
            assert.ok(confirmed, "the stop was not about to be confirmed while the guest was live");
            // The order this case claims. Whether the second start lands before the confirmation is recorded is chance.
            assert.ok(first.at < settled.at && settled.at < confirmed.at, "exit, report and confirmation came in another order");
            assert.ok(first.at < job.starts[1].at, "the second start did not follow the exit");
            assert.deepEqual([job.early.sameContainer, job.early.policy], [true, "on-failure"]);
            timeline(job);
            pass(name, {firstExit: first.code, starts: job.starts.length, confirmedEarly: job.early});
            return;
        }
        assert.ok(!container(job.id)?.State.Running, "authority confirmed a live guest");
        if (job.app) await until(() => job.exits.length, "Docker reported the guest's exit", 10_000);
        job.settled = true;
        if (job.app) assert.equal(job.app.policy, "no");
        for (const {policy} of job.exits) assert.ok([undefined, "no"].includes(policy), "a guest exited with Docker's restart policy on");
        const ledger = await readLedger();
        const found = violations(job, terminal, ledger);
        assert.equal(found.length, 0, found.join("; "));
        const scans = runs(job, ledger);
        const stopCalls = scans.map(({stops}) => stops.length);
        const codes = new Set(job.exits.flatMap(exit => exit.lines).filter(line => resultCodes.includes(line)));
        codes.delete(refused);
        assert.deepEqual([...codes], [], "unexpected guest result or startup code");
        const manifest = await authority.call("manifest", {job: job.id});
        const publishedPoint = ["committed", "retry-committed", "before-stop"].includes(scenario?.point);
        const mustBeHidden = Boolean(refused) || unlaunched || ["stop", "contact"].includes(scenario?.victim)
            // Cancellation has begun here, so no victim may turn it into a result.
            || scenario?.point === "cancel-joining"
            || (scenario?.victim === "guest" && !publishedPoint && scenario.point !== "before-publish");
        if (job.exits.some(exit => exit.lines.includes(publishDeadline))) {
            assert.ok(!job.events.includes("fail-arrival"), "guest sent fail after the publish deadline");
            assert.equal(manifest.ok, false);
            print({test: name, guestCode: publishDeadline});
        }
        if (scenario?.victim === "contact") {
            const at = event => job.timeline.find(event)?.at;
            const lost = at(({event, exitCode}) => event === "runner-monitor-settled" && exitCode === null);
            const destroyed = at(({event}) => event === "docker-destroy");
            const confirmed = at(({event}) => event === "confirm-stop");
            assert.ok(lost, "the Runner never lost contact");
            assert.ok(destroyed > lost && destroyed < confirmed, "confirmation did not follow a real destroy");
        }
        if (["authority", "contact", "stop"].includes(scenario?.victim)) timeline(job);
        if (scenario) {
            assert.equal(manifest.ok, terminal.state === "Published");
            if (publishedPoint) assert.equal(manifest.ok, true);
            if (scenario.point === "armed" && scenario.victim === "authority") {
                assert.equal(manifest.ok, false);
                assert.equal(job.app, undefined);
            }
        } else if (!refused && !unlaunched) {
            assert.equal(manifest.ok, true, `guest ended in state ${terminal.state}`);
            assert.ok(job.app && job.peak > 0 && stopCalls.length > 0 && Math.max(...stopCalls) <= STOP_CAP);
            assert.ok(job.events.includes("armed") && job.events.includes("before-bind") && job.events.includes("committed"));
            assert.deepEqual(terminal.counts, job.debits);
            if (name === "joined_image_upload_busy") {
                assert.equal(job.events.filter(event => event === "upload-busy").length, 1);
                assert.equal(job.uploads, 2);
                assert.equal(terminal.counts.upload, 1);
            }
            if (name === "joined_image_sort_random_text") assert.equal(job.compacted, true, "sort never compacted Arrow data");
            if (name === "joined_image_network") assert.equal(job.guestNetwork?.tcp, "blocked");
        }
        const common = {restartPolicy: job.app?.policy, starts: job.starts.length, exitCode: job.exits[0]?.code, stopCallsPerScan: stopCalls,
            ...(scenario ? {scansCutOff: scansCutOff(job, ledger).length} : {})};
        if (!manifest.ok) {
            assert.equal(manifest.error, "not_published");
            if (refused) {
                assert.ok(job.exits[0].code === 1 && job.exits[0].lines.includes(refused), "fixed refusal exit code");
                assert.equal(job.publishSends, 0);
                if (refused === publishDeadline) assert.equal(job.publishPaused, true);
                else {
                    assert.deepEqual([terminal.counts.upload ?? 0, job.storageSends.upload, job.uploads], [0, 0, 0],
                        "a refused result was uploaded");
                    if (refused === dictionaryRefused) assert.deepEqual([terminal.counts.scan ?? 0, job.storageSends.scan], [0, 0]);
                    else assert.ok(job.storageSends.scan > 0, "the wide result must reach Flight after scanning");
                }
            }
            const target = scans.find(({send}) => send === job.batchSend)?.ends[0];
            pass(name, {hit: job.hit, victim: scenario?.victim, guestCode: refused ?? job.exits[0]?.lines.at(-1), state: terminal.state,
                ...common, authorized: terminal.counts, storageSends: job.storageSends,
                ...(scenario?.victim === "stop" ? {stopToGuestExitMs: Math.round(job.exits[0].at - job.stoppedAt),
                    stopToRecordedMs: job.confirmedAt - job.stoppedAt, refusedAdmission: job.refusedAdmission,
                    chargeAfterStop: job.atStop.charge, chargedAtStop: job.atStop.counts, destroyHeldBack: true} : {}),
                ...(target && scenario.victim === "stop" ? {scanEndedBy: target.code, stopToScanEndMs: target.at - job.stoppedAt,
                    readsAfterStop: target.reads.filter(at => at > job.stoppedAt).length,
                    lastReadAfterStopMs: Math.max(...target.reads) - job.stoppedAt} : {})});
            return;
        }
        assert.ok(!mustBeHidden, "a result that should be private was published");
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
        if (totalBytes) assert.equal(manifest.totalBytes, totalBytes);
        if (projection) {
            // The native oracle's unordered mode expects two distinct values. Here every row differs.
            const check = spawn("python3", [join(here, "check-projection.py"), join(fixtures, tables[aliases[0]][0]), saved], {stdio: "inherit"});
            assert.equal((await once(check, "close"))[0], 0, "projection mismatch");
        } else {
            const native = "real_worker::guest_published_matches_native";
            const flags = ["--ignored", "--exact", native];
            const bin = process.env.AXON_STAGE_C_BINARY;
            assert.match(execFileSync(bin, [...flags, "--list"], {encoding: "utf8"}), new RegExp(`^${native}: test$`, "m"));
            const oracle = spawn(bin, flags, {stdio: "inherit", env: {...process.env,
                AXON_GUEST_FIXTURES: fixtures, AXON_GUEST_PARTS: saved, AXON_GUEST_SQL: sql,
                AXON_GUEST_ORACLE: oracleTables, AXON_GUEST_UNORDERED: unordered ? "1" : "0",
            }});
            assert.equal((await once(oracle, "close"))[0], 0, "native oracle mismatch");
        }
        if (mapKey) {
            // Checked without the oracle, which shares Ballista's VARCHAR setting. Arrow calls Utf8 "string".
            const read = "import sys, pyarrow as pa; print(pa.ipc.open_stream(sys.argv[1]).schema.field('m').type.key_type)";
            const type = execFileSync("python3", ["-c", read, join(saved, "0.arrow")], {encoding: "utf8"}).trim();
            assert.equal(type, mapKey, "published map key type");
        }
        await rm(saved, {recursive: true});
        assert.equal(subject, job);
        pass(name, {resultBytes: manifest.totalBytes, parts: manifest.parts.length,
            hit: job.hit, victim: scenario?.victim, peakCgroupBytes: job.peak, capBytes: job.app?.cap, ...common,
            mapKey, disk: job.app?.fsType, compacted: job.compacted, guestNetwork: job.guestNetwork, memory: job.memory?.()});
    }
}

await main();
process.exit();
