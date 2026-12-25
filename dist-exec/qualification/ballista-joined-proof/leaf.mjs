import { WorkerEntrypoint } from "cloudflare:workers";
import Leaf from "../../crates/scan-leaf-worker/build/index.js";

const PROOF = "x-axon-proof";
const BATCH = 2, SUCCESS = 3, FAILURE = 4;

// The observer records each STOP attempt before it asks the authority.
export class JoinedStopDoor extends WorkerEntrypoint {
    fetch(request) {
        return fetch(this.env.OBSERVER + "/stop", {method: "POST", body: request.headers.get(PROOF)});
    }
}

export default {
    async fetch(request, env, ctx) {
        const url = new URL(request.url);
        if (url.pathname === "/health") return new Response(null, {status: 204});
        if (url.pathname === "/seed") {
            await env.TABLES.put(url.searchParams.get("key"), await request.arrayBuffer());
            return new Response(null, {status: 204});
        }
        const {job, send, fault} = JSON.parse(request.headers.get(PROOF));
        const run = crypto.randomUUID();
        // Tells the sender that this Worker, and not Wrangler's proxy, gave the answer.
        const seen = response => {
            const marked = new Response(response.body, response);
            marked.headers.set("x-axon-proof-run", run);
            return marked;
        };
        const reads = [];
        let calls = 0, pace = 0, ended = false;
        const finish = async (outcome, code) => {
            if (ended) return;
            ended = true;
            await fetch(env.OBSERVER + "/scan-end", {
                method: "POST", body: JSON.stringify({job, send, run, calls, outcome, code, reads}),
            });
        };
        const stop = new Proxy(env.STOP_STATUS, {
            get(target, key) {
                if (key !== "fetch") return Reflect.get(target, key);
                return async (...args) => {
                    const call = ++calls;
                    // Deliberate faults for the checks group: hide one attempt, or ignore a STOP.
                    if (fault === "lost-report" && call === 4) return fetch(env.AUTHORITY_ORIGIN + "/stop-status");
                    const asked = new Request(...args);
                    asked.headers.set(PROOF, JSON.stringify({job, send, run, call}));
                    const reply = await target.fetch(asked);
                    if (fault === "ignore-stop" && reply.status === 423) {
                        return new Response(null, {status: 204, headers: reply.headers});
                    }
                    return reply;
                };
            },
        });
        const tables = new Proxy(env.TABLES, {
            get(target, key) {
                const value = Reflect.get(target, key);
                // The scan Worker checks the binding's constructor by name, so leave that one unbound.
                if (key === "constructor" || typeof value !== "function") return value;
                if (key !== "get") return value.bind(target);
                return async (...args) => {
                    if (pace) await scheduler.wait(pace);
                    reads.push(Date.now());
                    return target.get(...args);
                };
            },
        });
        if (fault === "too-many-stops") {
            for (let i = 0; i < 17; i++) await stop.fetch("https://stop.internal/v1/status");
            await finish("refused", "fault");
            return seen(Response.json({error: "internal"}, {status: 500}));
        }
        const response = await new Leaf(ctx, Object.create(env, {
            STOP_STATUS: {value: stop}, TABLES: {value: tables},
        })).fetch(request);
        if (!response.ok || !response.body) {
            await finish("refused", (await response.clone().json().catch(() => ({}))).error);
            return seen(response);
        }

        const reader = response.body.getReader();
        const header = new Uint8Array(5);
        let used = 0, left = 0, tag = 0, first = true, control = [];
        const body = new ReadableStream({
            async pull(controller) {
                let part;
                try { part = await reader.read(); }
                catch (cause) {
                    await finish("error");
                    throw cause;
                }
                const {value, done} = part;
                if (done) {
                    await finish("closed");
                    return controller.close();
                }
                let from = 0, offset = 0;
                while (offset < value.length) {
                    if (used < 5) {
                        const length = Math.min(5 - used, value.length - offset);
                        header.set(value.subarray(offset, offset + length), used);
                        offset += length;
                        used += length;
                        if (used < 5) break;
                        tag = header[0];
                        left = new DataView(header.buffer).getUint32(1, true);
                    }
                    const length = Math.min(left, value.length - offset);
                    if (tag === SUCCESS || tag === FAILURE) control.push(...value.subarray(offset, offset + length));
                    left -= length;
                    offset += length;
                    if (left) break;
                    used = 0;
                    if (tag === SUCCESS || tag === FAILURE) {
                        // Report the end before the guest can act on it.
                        const {code} = JSON.parse(new TextDecoder().decode(new Uint8Array(control)));
                        await finish(tag === SUCCESS ? "success" : "failure", code);
                    }
                    if (tag === BATCH && first) {
                        first = false;
                        controller.enqueue(value.subarray(from, offset));
                        from = offset;
                        const reply = await fetch(env.WITNESS + "/batch", {method: "POST", body: JSON.stringify({job, send})});
                        if (reply.ok) ({pace} = await reply.json());
                    }
                }
                if (from < value.length) controller.enqueue(value.subarray(from));
            },
            cancel(reason) {
                ctx.waitUntil(finish("cancelled"));
                return reader.cancel(reason);
            },
        }, {highWaterMark: 0});
        return seen(new Response(body, response));
    },
};
