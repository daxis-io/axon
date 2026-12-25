import { WorkerEntrypoint } from "cloudflare:workers";
import { BallistaJobAuthority } from "./authority.js";
import { GuestGate } from "./gate.js";
export { StopStatus } from "./gate.js";
export { ResultReader } from "./results.js";

export class ProofAuthority extends BallistaJobAuthority {
    counts(job) {
        const row = this.ctx.storage.sql.exec("SELECT state, counts FROM jobs WHERE id = ?", job).one();
        return {state: row.state, counts: JSON.parse(row.counts)};
    }
}

export class ProofGate extends GuestGate {
    constructor(ctx, env) {
        super(ctx, {...env, AUTHORITY: {
            getByName(name) {
                const authority = env.AUTHORITY.getByName(name);
                return {async request(input) {
                    const result = await authority.request(input);
                    if (input.op === "debit" && input.kind === "scan" && result.ok) {
                        await env.FAULT.fetch("http://fault/scan-debit");
                    }
                    return result;
                }};
            },
        }, RESULTS: {
            async put(...args) {
                await env.FAULT.fetch("http://fault/put");
                return env.RESULTS.put(...args);
            },
            get: (...args) => env.RESULTS.get(...args),
        }});
    }
}

export class ProofScan extends WorkerEntrypoint {
    async fetch(request) {
        const fault = await (await this.env.FAULT.fetch("http://fault/scan")).text();
        if (fault === "busy") {
            const plan = await request.clone().json();
            plan.identity.job = "guest-slot-control";
            plan.task.files = plan.task.files.slice(0, 1);
            const headers = new Headers(request.headers);
            headers.delete("content-length");
            headers.set("x-axon-stage-c", "occupy");
            const consuming = this.env.LEAF.fetch(request.url, {
                method: request.method, headers, body: JSON.stringify(plan),
            }).then(async response => {
                if (!response.ok) throw new Error("slot control was refused");
                await response.arrayBuffer();
            });
            try {
                const ready = await Promise.race([
                    this.env.FAULT.fetch("http://fault/slot-ready"),
                    consuming.then(() => { throw new Error("slot control finished before the scan"); }),
                ]);
                if (!ready.ok) throw new Error("slot barrier unavailable");
                const busy = await this.env.LEAF.fetch(request);
                if (busy.status !== 503 || (await busy.clone().json()).error !== "busy") {
                    throw new Error("occupied Worker did not return busy");
                }
                return busy;
            } finally {
                await this.env.FAULT.fetch("http://fault/release-slot");
                await consuming;
            }
        }
        if (fault === "stop" || fault === "live-cutoff") {
            const headers = new Headers(request.headers);
            headers.set("x-axon-stage-c", fault === "stop" ? "occupy" : "live-cutoff");
            request = new Request(request, {headers});
        }
        return this.env.LEAF.fetch(request);
    }
}

export default {
    async fetch(request, env) {
        const url = new URL(request.url);
        if (url.pathname === "/test/manifest" || url.pathname === "/test/read") {
            const args = [url.searchParams.get("tenant"), url.searchParams.get("principal"), url.searchParams.get("job")];
            if (url.pathname === "/test/manifest") return Response.json(await env.READER.describe(...args));
            const part = await env.READER.read(...args, Number(url.searchParams.get("part")));
            return part.ok ? new Response(part.bytes) : Response.json(part, {status: 404});
        }
        if (url.pathname === "/test/scan-permit") {
            const plan = await request.json();
            plan.identity.job = "guest-slot-probe";
            const probe = await env.LEAF.fetch("https://scan.internal/v1/scan-stream", {
                method: "POST",
                headers: {"content-type": "application/json", "x-leaf-shared-secret": env.LEAF_SHARED_SECRET},
                body: JSON.stringify(plan),
            });
            if (probe.status === 503) return probe;
            await probe.body?.cancel();
            return Response.json({error: "unexpected_admission"}, {status: probe.status});
        }
        return env.GATE.fetch(request);
    },
};
