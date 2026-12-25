import { WorkerEntrypoint } from "cloudflare:workers";
import { BallistaJobAuthority, BallistaJobRunner, GuestGate } from "../../ballista-authority/src/authority.js";
export { Operator, Runner, RunnerReconciler, ResultReader, StopStatus } from "../../ballista-authority/src/authority.js";

const owner = {tenant: "joined-tenant", principal: "joined-principal"};
const checkpoint = (env, event, data = {}) => fetch(env.WITNESS + "/" + event, {
    method: "POST", body: JSON.stringify(data),
});
const ask = (env, op, args) => env.AUTHORITY.getByName("authority").request({protocol: 1, op, ...args});

export class JoinedAuthority extends BallistaJobAuthority {
    async request(args) {
        if (args.op === "confirmStopped") await checkpoint(this.env, "confirm-stop", {job: args.job});
        const answer = await super.request(args);
        if (answer.ok && args.op === "runnerSubmit") {
            await checkpoint(this.env, "admitted", {job: answer.job.id});
        }
        if (answer.ok && args.op === "publish") {
            await checkpoint(this.env, "committed");
        }
        if (answer.ok && args.op === "debit") {
            await checkpoint(this.env, "debit", {kind: args.kind, units: args.units});
        }
        if (answer.ok && args.op === "confirmStopped") {
            await checkpoint(this.env, "confirm-recorded", {job: args.job});
        }
        return answer;
    }

    evidence(job) {
        const row = this.ctx.storage.sql.exec(
            `SELECT state, counts, limits, boot IS NOT NULL AS bound, container_stopped,
                (SELECT count(*) FROM parts WHERE parts.job = jobs.id) AS recorded_parts
              FROM jobs WHERE id = ?`,
            job,
        ).one();
        return {...row, counts: JSON.parse(row.counts), limits: JSON.parse(row.limits)};
    }
}

// Report what the real Runner is told about its container. Every call is forwarded unchanged.
function observed(ctx, env) {
    const box = ctx.container;
    const tell = (op, data = {}) => {
        const [row] = ctx.storage.sql.exec("SELECT job FROM launch").toArray();
        const sent = checkpoint(env, "runner-box", {op, job: row?.job, running: box.running, ...data}).catch(() => {});
        ctx.waitUntil(sent);
        return sent;
    };
    return {tell, box: {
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
        destroy() {
            tell("destroy-called");
            return box.destroy();
        },
        interceptOutboundHttp: (...args) => box.interceptOutboundHttp(...args),
        setInactivityTimeout: (...args) => box.setInactivityTimeout(...args),
    }};
}

export class JoinedRunner extends BallistaJobRunner {
    constructor(ctx, env) {
        const {tell, box} = observed(ctx, env);
        super(ctx, {...env, AUTHORITY: {
            getByName(name) {
                const real = env.AUTHORITY.getByName(name);
                return {async request(args) {
                    if (args.op === "runnerStatus" && args.token !== undefined) {
                        const [row] = ctx.storage.sql.exec("SELECT phase, attempted FROM launch").toArray();
                        if (row?.phase === "starting") {
                            if (row.attempted !== 1) throw new Error("start mark missing");
                            await checkpoint(env, "armed");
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
        super(ctx, {...env, METADATA: {
            async list(...args) {
                await checkpoint(env, "metadata-send");
                return env.METADATA.list(...args);
            },
            async get(...args) {
                await checkpoint(env, "metadata-send");
                return env.METADATA.get(...args);
            },
        }, RESULTS: {
            async put(...args) {
                await checkpoint(env, "put-before");
                const result = await env.RESULTS.put(...args);
                if (result !== null) await checkpoint(env, "put-after");
                return result;
            },
            get: (...args) => env.RESULTS.get(...args),
        }});
    }

    async fetch(request) {
        const path = new URL(request.url).pathname;
        if (path === "/v1/bind" && !(await checkpoint(this.env, "before-bind")).ok) {
            return Response.json({error: "rehearsal_check_failed"}, {status: 503});
        }
        if (path.startsWith("/v1/metadata/")) await checkpoint(this.env, "planning");
        if (path === "/v1/publish") {
            const {before, after} = await (await checkpoint(this.env, "before-publish")).json();
            if (before) return Response.json({error: "upstream_unavailable"}, {status: 502});
            const real = await super.fetch(request);
            if (after) {
                if (real.status !== 200) throw new Error("reply-loss checkpoint has no commit");
                await real.arrayBuffer();
                return Response.json({error: "upstream_unavailable"}, {status: 502});
            }
            return real;
        }
        if (path === "/v1/fail") await checkpoint(this.env, "fail-arrival");
        if (path.startsWith("/v1/parts/")) {
            const controls = await (await checkpoint(this.env, "upload-arrival")).json();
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
                    await checkpoint(this.env, "upload-busy");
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
    async fetch(request) {
        await checkpoint(this.env, "scan-send");
        return fetch(new URL("/v1/scan-stream", this.env.LEAF_ORIGIN), {
            method: request.method, headers: request.headers, body: request.body, signal: request.signal,
        });
    }
}

export default {
    async fetch(request, env) {
        const path = new URL(request.url).pathname;
        if (path === "/health") return new Response(null, {status: 204});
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
