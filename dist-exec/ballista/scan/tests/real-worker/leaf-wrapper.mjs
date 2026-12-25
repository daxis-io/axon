// Test-only barriers wrap the actual Worker entry and its emulated bindings.
import Leaf from "./index.js";

async function rendezvous(env, action) {
    const reply = await env.TEST_CONTROL.fetch(`http://barrier/${action}`);
    if (!reply.ok) throw new Error("fixture barrier failed");
}

function firstBatchGate(response, env, ctx, observeResume) {
    const reader = response.body.getReader();
    const header = new Uint8Array(5);
    let used = 0, left = 0, tag = 0, reached = false, released = false, pending;
    let wroteAgain = false;
    function enqueue(controller, value) {
        controller.enqueue(value);
        if (released && observeResume && !wroteAgain) {
            wroteAgain = true;
            ctx.waitUntil(rendezvous(env, "body-resumed-write"));
        }
    }
    const stream = new ReadableStream({
        async pull(controller) {
            if (reached && !released) {
                await rendezvous(env, "body");
                released = true;
            }
            if (pending) {
                enqueue(controller, pending);
                pending = undefined;
                return;
            }
            const {value, done} = await reader.read();
            if (done) {
                controller.close();
                return;
            }
            if (!reached) {
                let offset = 0;
                while (offset < value.length) {
                    if (!left) {
                        const count = Math.min(5 - used, value.length - offset);
                        header.set(value.subarray(offset, offset + count), used);
                        offset += count;
                        used += count;
                        if (used < 5) break;
                        tag = header[0];
                        left = new DataView(header.buffer).getUint32(1, true);
                        used = 0;
                    }
                    const count = Math.min(value.length - offset, left);
                    left -= count;
                    offset += count;
                    if (left === 0 && tag === 2) {
                        reached = true;
                        if (offset < value.length) pending = value.subarray(offset);
                        controller.enqueue(value.subarray(0, offset));
                        return;
                    }
                }
            }
            enqueue(controller, value);
        },
        async cancel(reason) {
            await reader.cancel(reason);
            if (observeResume) await rendezvous(env, "body-cancelled");
        },
    }, {highWaterMark: 0});
    return new Response(stream, response);
}

export default {
    async fetch(request, env, ctx) {
        const stop = env.STOP_STATUS;
        let checks = 0;
        env = {...env, STOP_STATUS: new Proxy(stop, {
            get(target, key) {
                if (key !== "fetch") return Reflect.get(target, key);
                return async (...args) => {
                    if (++checks > 16) {
                        await rendezvous(env, "stop-limit-exceeded");
                        return new Response(null, {status: 503});
                    }
                    return stop.fetch(...args);
                };
            },
        })};
        const mode = request.headers.get("x-axon-stage-c");
        if (mode === "headers") await rendezvous(env, "headers");
        if (mode === "read-cap") env = {...env, MAX_TABLE_GETS_PER_SCAN: "2"};
        if (["transient", "concurrency", "occupy"].includes(mode)) {
            let first = true;
            const bucket = env.TABLES;
            env = {...env, TABLES: new Proxy(bucket, {
                get(target, key) {
                    if (key !== "get") return Reflect.get(target, key);
                    return async (...args) => {
                        if (mode === "transient") throw new Error("fixture unavailable (10043)");
                        if (first) {
                            first = false;
                            await rendezvous(env, mode);
                        }
                        return bucket.get(...args);
                    };
                },
            })};
        }
        const reply = await new Leaf(ctx, env).fetch(request);
        return (mode === "body" || mode === "live-cutoff") && reply.ok
            ? firstBatchGate(reply, env, ctx, mode === "live-cutoff") : reply;
    },
};
