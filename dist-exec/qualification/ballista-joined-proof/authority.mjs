import { WorkerEntrypoint } from "cloudflare:workers";
import { BallistaJobAuthority, BallistaJobRunner, GuestGate } from "../../ballista-authority/src/authority.js";
import { frameParser, terminal } from "./frames.mjs";
import { instance } from "./instance.mjs";
export { Operator, Runner, RunnerReconciler, ResultReader, StopStatus } from "../../ballista-authority/src/authority.js";

const owner = {tenant: "joined-tenant", principal: "joined-principal"};
const checkpoint = (env, event, data = {}) => fetch(env.WITNESS + "/" + event, {
    method: "POST", body: JSON.stringify(data),
});
const ask = (env, op, args) => env.AUTHORITY.getByName("authority").request({protocol: 1, op, ...args});

export class JoinedAuthority extends BallistaJobAuthority {
    atStop = new Map();

    #job(id) {
        const {counts, ...row} = this.ctx.storage.sql.exec("SELECT state, token, boot, counts FROM jobs WHERE id = ?", id).one();
        return {...row, counts: JSON.parse(counts)};
    }

    // Read the charges in the same turn that applies STOP, so nothing can run in between. A valid
    // charge is already waiting at that moment and goes to the authority right after.
    async #stop(args) {
        const job = args.requestId;
        const {fault} = await (await checkpoint(this.env, "stopping", {job})).json();
        const before = this.#job(job);
        const charge = {protocol: 1, op: "debit", job, token: before.token, boot: before.boot, kind: "metadata", units: 1};
        const held = Promise.withResolvers();
        const released = held.promise.then(() => super.request(charge));
        const stopping = super.request(args);
        const after = this.#job(job);
        held.resolve();
        const refused = await released;
        const record = {state: [before.state, after.state], counts: before.counts, charge: refused.ok ? "accepted" : refused.error};
        if (fault === "late-charge") {
            // Deliberate fault for the checks group: an authority that lets the waiting charge through.
            this.ctx.storage.sql.exec("UPDATE jobs SET counts = ? WHERE id = ?",
                JSON.stringify({...after.counts, metadata: (after.counts.metadata ?? 0) + 1}), job);
            record.charge = "accepted";
        }
        this.atStop.set(job, record);
        return stopping;
    }

    async request(args) {
        if (args.op === "stop") return this.#stop(args);
        if (args.op === "confirmStopped") await checkpoint(this.env, "confirm-stop", {job: args.job});
        const answer = await super.request(args);
        if (answer.ok && args.op === "runnerSubmit") {
            await checkpoint(this.env, "admitted", {job: answer.job.id});
        }
        if (answer.ok && args.op === "publish") {
            await checkpoint(this.env, "committed", {job: args.job});
        }
        if (answer.ok && args.op === "debit") {
            await checkpoint(this.env, "debit", {job: args.job, kind: args.kind, units: args.units});
        }
        if (answer.ok && args.op === "confirmStopped") {
            await checkpoint(this.env, "confirm-recorded", {job: args.job});
        }
        return answer;
    }

    evidence(job) {
        const row = this.ctx.storage.sql.exec(
            `SELECT state, reason, counts, limits, boot IS NOT NULL AS bound, container_stopped,
                (SELECT count(*) FROM parts WHERE parts.job = jobs.id) AS recorded_parts
              FROM jobs WHERE id = ?`,
            job,
        ).one();
        return {...row, counts: JSON.parse(row.counts), limits: JSON.parse(row.limits), atStop: this.atStop.get(job)};
    }
}

// Tell the witness how the guest's side of a scan ended. A finished scan is recorded before the guest sees its last frame.
function watched(body, tell) {
    const reader = body.getReader();
    const parse = frameParser();
    let over = false;
    const report = async outcome => {
        if (over) return;
        over = true;
        if (!(await tell(outcome)).ok) throw new Error("the scan's outcome was not recorded");
    };
    return new ReadableStream({
        async pull(controller) {
            let part;
            try { part = await reader.read(); }
            catch (cause) {
                await report("cut");
                throw cause;
            }
            if (part.done) {
                await report("cut");
                return controller.close();
            }
            for (const {tag} of parse(part.value)) if (terminal(tag)) await report("complete");
            controller.enqueue(part.value);
        },
        cancel: reason => reader.cancel(reason),
    }, {highWaterMark: 0});
}

// Report what the real Runner is told about its container. Every call is forwarded unchanged.
function observed(ctx, env) {
    const box = ctx.container;
    let hold = false;
    const tell = (op, data = {}) => {
        const [row] = ctx.storage.sql.exec("SELECT job FROM launch").toArray();
        const sent = checkpoint(env, "runner-box", {op, job: row?.job, running: box.running, ...data}).catch(() => {});
        ctx.waitUntil(sent);
        return sent;
    };
    return {tell, holdDestroy: () => { hold = true; }, box: {
        get running() { return box.running; },
        get images() { return box.images; },
        start(options) {
            box.start(options);
            tell("start");
        },
        monitor() {
            return box.monitor().then(() => void tell("monitor-settled", {exitCode: 0}), async error => {
                const exitCode = error?.exitCode ?? null;
                const sent = tell("monitor-settled", {exitCode});
                // Lost contact makes the Runner reset itself, which would discard this report.
                if (exitCode === null) await sent;
                throw error;
            });
        },
        async destroy() {
            if (hold && box.running) {
                // In a STOP case the guest must end because of STOP, so the Runner's destroy waits its turn.
                const [row] = ctx.storage.sql.exec("SELECT job FROM launch").toArray();
                const {allow} = await (await checkpoint(env, "may-destroy", {job: row?.job})).json();
                if (!allow) {
                    tell("destroy-held");
                    throw new Error("destroy held by the STOP case");
                }
            }
            tell("destroy-called");
            return box.destroy();
        },
        interceptOutboundHttp: (...args) => box.interceptOutboundHttp(...args),
        setInactivityTimeout: (...args) => box.setInactivityTimeout(...args),
    }};
}

export class JoinedRunner extends BallistaJobRunner {
    constructor(ctx, env) {
        const {tell, holdDestroy, box} = observed(ctx, env);
        super(ctx, {...env, AUTHORITY: {
            getByName(name) {
                const real = env.AUTHORITY.getByName(name);
                return {async request(args) {
                    if (args.op === "runnerStatus" && args.token !== undefined) {
                        const [row] = ctx.storage.sql.exec("SELECT phase, attempted FROM launch").toArray();
                        if (row?.phase === "starting") {
                            if (row.attempted !== 1) throw new Error("start mark missing");
                            const {hold} = await (await checkpoint(env, "armed", {job: args.job})).json();
                            if (hold) holdDestroy();
                        }
                    }
                    return real.request(args);
                }};
            },
        }}, Date.now, box);
        tell("attached");
    }
}

export class JoinedGate extends GuestGate {
    constructor(ctx, env) {
        // Each request has its own entrypoint, so its reports can carry that request's job.
        const current = {job: undefined};
        const tell = (event, data) => checkpoint(env, event, {job: current.job, ...data});
        super(ctx, {...env, SCAN: {
            async fetch(url, init) {
                const send = crypto.randomUUID();
                const {identity, task} = JSON.parse(new TextDecoder().decode(init.body));
                const {fault, killed} = await (await tell("scan-send",
                    {send, scan: identity, files: task.files.length, gate: instance(), at: Date.now()})).json();
                init.headers.set("x-axon-proof", JSON.stringify({job: current.job, send, fault, killed}));
                const reply = await env.SCAN.fetch(url, init);
                await tell("scan-reply", {send, at: Date.now(), status: reply.status, run: reply.headers.get("x-axon-proof-run"),
                    unrecorded: reply.headers.get("x-axon-proof-unrecorded")});
                if (reply.status !== 200 || !reply.body) return reply;
                return new Response(watched(reply.body, outcome => tell("scan-outcome", {send, outcome, at: Date.now()})), reply);
            },
        }, METADATA: {
            async list(...args) {
                await tell("metadata-send");
                return env.METADATA.list(...args);
            },
            async get(...args) {
                await tell("metadata-send");
                return env.METADATA.get(...args);
            },
        }, RESULTS: {
            async put(...args) {
                await tell("put-before");
                const result = await env.RESULTS.put(...args);
                if (result !== null) await tell("put-after");
                return result;
            },
            get: (...args) => env.RESULTS.get(...args),
        }});
        this.current = current;
        this.tell = tell;
    }

    async fetch(request) {
        const path = new URL(request.url).pathname;
        const job = request.headers.get("x-axon-job");
        if (this.current.job !== undefined && this.current.job !== job) throw new Error("gate entrypoint was shared between jobs");
        this.current.job = job;
        // Timing notes never hold up the guest.
        const later = (event, data) => this.ctx.waitUntil(this.tell(event, data).catch(() => {}));
        if (path === "/v1/bind") {
            if (!(await this.tell("before-bind")).ok) return Response.json({error: "rehearsal_check_failed"}, {status: 503});
            const real = await super.fetch(request);
            later("bound", {status: real.status});
            return real;
        }
        if (path.startsWith("/v1/metadata/")) {
            await this.tell("planning");
            const started = Date.now();
            const real = await super.fetch(request);
            const asked = `${request.url} ${request.headers.get("range") ?? ""}`;
            later("metadata-reply", {asked, status: real.status, ms: Date.now() - started});
            return real;
        }
        if (path === "/v1/publish") {
            const {before, after} = await (await this.tell("before-publish")).json();
            if (before) return Response.json({error: "upstream_unavailable"}, {status: 502});
            const real = await super.fetch(request);
            await this.tell("publish-reply", {status: real.status});
            if (after) {
                if (real.status !== 200) throw new Error("reply-loss checkpoint has no commit");
                await real.arrayBuffer();
                return Response.json({error: "upstream_unavailable"}, {status: 502});
            }
            return real;
        }
        if (path === "/v1/fail") await this.tell("fail-arrival");
        if (path.startsWith("/v1/parts/")) {
            const controls = await (await this.tell("upload-arrival")).json();
            if (controls.fail) return Response.json({error: "invalid_request"}, {status: 422});
            if (controls.busy) {
                const uploads = Array.from({length: 2}, () => {
                    const ready = Promise.withResolvers();
                    const held = Promise.withResolvers();
                    const headers = new Headers(request.headers);
                    headers.set("content-length", "1");
                    const body = new ReadableStream({
                        async pull(controller) {
                            ready.resolve();
                            await held.promise;
                            controller.close();
                        },
                    }, {highWaterMark: 0});
                    return {ready, held, reply: super.fetch(new Request(request.url, {method: "PUT", headers, body}))};
                });
                try {
                    await Promise.all(uploads.map(upload => upload.ready.promise));
                    const response = await super.fetch(request);
                    if (response.status !== 503 || (await response.clone().json()).error !== "busy") {
                        throw new Error("both upload slots held without a real busy reply");
                    }
                    await this.tell("upload-busy");
                    return response;
                } finally {
                    for (const upload of uploads) upload.held.resolve();
                    await Promise.all(uploads.map(upload => upload.reply));
                }
            }
        }
        return super.fetch(request);
    }
}

// Both endpoints belong to disposable loopback Wrangler processes.
export class JoinedScanDoor extends WorkerEntrypoint {
    fetch(request) {
        return fetch(new URL("/v1/scan-stream", this.env.LEAF_ORIGIN), {
            method: request.method, headers: request.headers, body: request.body, signal: request.signal,
        });
    }
}

export default {
    async fetch(request, env) {
        const path = new URL(request.url).pathname;
        if (path === "/health") return new Response(null, {status: 204});
        if (path === "/instance") return new Response(instance());
        if (path === "/stop-status") return env.STOP.fetch("https://stop.internal/v1/status");
        if (path === "/seed") {
            const key = new URL(request.url).searchParams.get("key");
            await env.METADATA.put(key, await request.arrayBuffer());
            return new Response(null, {status: 204});
        }
        const args = await request.json();
        switch (path) {
        case "/open": {
            const {generation} = await ask(env, "overview", {});
            return Response.json(await env.OPERATOR.open(generation, 50_000_000));
        }
        case "/overview": return Response.json(await env.OPERATOR.overview());
        case "/stop": return Response.json(await env.OPERATOR.stop(args.job, "joined-test", "fault"));
        case "/submit": return Response.json(await env.RUNNER.submit({...owner, ...args}));
        case "/launch": return Response.json(await env.RUNNER.launch(args.job, args.token, args.sql, args.tables));
        case "/runner-confirm-probe": {
            let denied = false;
            try { await env.RUNNER.confirmStopped(args.job); }
            catch { denied = true; }
            return Response.json({denied});
        }
        case "/evidence": return Response.json(await env.AUTHORITY.getByName("authority").evidence(args.job));
        case "/manifest": return Response.json(await env.READER.describe(owner.tenant, owner.principal, args.job));
        case "/read": {
            const result = await env.READER.read(owner.tenant, owner.principal, args.job, args.number);
            return result.ok ? new Response(result.bytes) : Response.json(result, {status: 404});
        }
        default: return new Response(null, {status: 404});
        }
    },
};
