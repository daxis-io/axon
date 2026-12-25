import { WorkerEntrypoint } from "cloudflare:workers";
import Leaf from "../../crates/scan-leaf-worker/build/index.js";
import { BATCH, SUCCESS, frameParser, terminal } from "./frames.mjs";
import { instance } from "./instance.mjs";

const PROOF = "x-axon-proof";
const JOB = "x-axon-proof-job";
// Without a kept record the scan must fail, and the gate must be able to tell this from a request
// that no scan Worker ever took.
const unrecorded = report => Response.json({error: "internal"}, {status: 500, headers: {"x-axon-proof-unrecorded": report}});
let brokeOne = false;

// The observer records each STOP attempt before it asks the authority.
export class JoinedStopDoor extends WorkerEntrypoint {
    fetch(request) {
        return fetch(this.env.OBSERVER + "/stop", {
            method: "POST", headers: {[JOB]: request.headers.get(JOB)}, body: request.headers.get(PROOF),
        });
    }
}

export default {
    async fetch(request, env, ctx) {
        const url = new URL(request.url);
        if (url.pathname === "/health") return new Response(null, {status: 204});
        if (url.pathname === "/instance") return new Response(instance());
        if (url.pathname === "/seed") {
            await env.TABLES.put(url.searchParams.get("key"), await request.arrayBuffer());
            return new Response(null, {status: 204});
        }
        const run = crypto.randomUUID();
        let job, send, fault, drop = false;
        // Tie this run to this process before it does any work.
        try {
            let killed;
            ({job, send, fault, killed} = JSON.parse(request.headers.get(PROOF)));
            let report = JSON.stringify({job, send, run, instance: instance()});
            // Deliberate faults for the checks group: the first scan on a replacement breaks off without
            // an end record, or sends a start report that the observer cannot read.
            if (["drop-on-replacement", "refused-start"].includes(fault) && killed && killed !== instance() && !brokeOne) {
                brokeOne = true;
                if (fault === "refused-start") report = report.slice(0, -1);
                else drop = true;
            }
            const started = await fetch(env.OBSERVER + "/scan-start", {method: "POST", headers: {[JOB]: job}, body: report});
            if (!started.ok) return unrecorded("start");
        } catch {
            return unrecorded("start");
        }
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
            if (fault === "lost-tail") return;
            const kept = await fetch(env.OBSERVER + "/scan-end", {
                method: "POST", headers: {[JOB]: job}, body: JSON.stringify({job, send, run, calls, outcome, code, reads}),
            });
            // Without a kept record the guest must not see this scan complete.
            if (!kept.ok) throw new Error("the scan's end was not recorded");
        };
        const stop = new Proxy(env.STOP_STATUS, {
            get(target, key) {
                if (key !== "fetch") return Reflect.get(target, key);
                return async (...args) => {
                    const call = ++calls;
                    // Deliberate faults for the checks group: hide an attempt or the end, or ignore a STOP.
                    if (["lost-report", "lost-tail"].includes(fault) && call === 4) return fetch(env.AUTHORITY_ORIGIN + "/stop-status");
                    const asked = new Request(...args);
                    asked.headers.set(JOB, job);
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
        // A scan that ends before it has a stream.
        const over = async (code, response) => {
            try { await finish("refused", code); }
            catch { return unrecorded("end"); }
            return seen(response);
        };
        if (fault === "too-many-stops") {
            for (let i = 0; i < 17; i++) await stop.fetch("https://stop.internal/v1/status");
            return over("fault", Response.json({error: "internal"}, {status: 500}));
        }
        const response = await new Leaf(ctx, Object.create(env, {
            STOP_STATUS: {value: stop}, TABLES: {value: tables},
        })).fetch(request);
        if (!response.ok || !response.body) {
            return over((await response.clone().json().catch(() => ({}))).error, response);
        }

        const reader = response.body.getReader();
        const parse = frameParser();
        let first = true;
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
                let from = 0;
                for (const {tag, offset, control} of parse(value)) {
                    // Report the end before the guest can act on it.
                    if (terminal(tag)) {
                        await finish(tag === SUCCESS ? "success" : "failure", JSON.parse(new TextDecoder().decode(control)).code);
                    }
                    if (tag === BATCH && drop) {
                        // Free the scan's slot, so that the retry can succeed.
                        await reader.cancel();
                        throw new Error("deliberately broken off");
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
