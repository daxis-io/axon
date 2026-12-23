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
        super(ctx, {...env, RESULTS: {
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
        if (fault === "busy") return Response.json({error: "busy"}, {status: 503});
        if (fault === "stop") {
            const headers = new Headers(request.headers);
            headers.set("x-axon-stage-c", "occupy");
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
        return env.GATE.fetch(request);
    },
};
