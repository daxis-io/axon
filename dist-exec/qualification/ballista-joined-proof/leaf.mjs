import { WorkerEntrypoint } from "cloudflare:workers";
import Leaf from "../../crates/scan-leaf-worker/build/index.js";

export class JoinedStopDoor extends WorkerEntrypoint {
    fetch() {
        return fetch(this.env.AUTHORITY_ORIGIN + "/stop-status");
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
        let calls = 0;
        const scan = crypto.randomUUID();
        const stop = new Proxy(env.STOP_STATUS, {
            get(target, key) {
                if (key !== "fetch") return Reflect.get(target, key);
                return async (...args) => {
                    const call = ++calls;
                    const started = Date.now();
                    let status = null;
                    try {
                        if (call > 16) throw new Error("STOP call cap exceeded");
                        const reply = await target.fetch(...args);
                        status = reply.status;
                        return reply;
                    } finally {
                        // The Worker allows this read one second. Report it without using that time.
                        ctx.waitUntil(fetch(env.WITNESS + "/stop-call", {
                            method: "POST", body: JSON.stringify({scan, calls: call, status, ms: Date.now() - started}),
                        }));
                    }
                };
            },
        });
        const response = await new Leaf(ctx, Object.create(env, {STOP_STATUS: {value: stop}})).fetch(request);
        if (!response.ok || !response.body) return response;

        const reader = response.body.getReader();
        const header = new Uint8Array(5);
        let used = 0, left = 0, tag = 0, first = true;
        const body = new ReadableStream({
            async pull(controller) {
                const {value, done} = await reader.read();
                if (done) return controller.close();
                if (first) {
                    let offset = 0;
                    while (offset < value.length) {
                        if (!left) {
                            const length = Math.min(5 - used, value.length - offset);
                            header.set(value.subarray(offset, offset + length), used);
                            offset += length;
                            used += length;
                            if (used < 5) break;
                            tag = header[0];
                            left = new DataView(header.buffer).getUint32(1, true);
                            used = 0;
                        }
                        const length = Math.min(left, value.length - offset);
                        left -= length;
                        offset += length;
                        if (left === 0 && tag === 2) {
                            first = false;
                            controller.enqueue(value.subarray(0, offset));
                            await fetch(env.WITNESS + "/batch", {method: "POST", body: "{}"});
                            if (offset < value.length) controller.enqueue(value.subarray(offset));
                            return;
                        }
                    }
                }
                controller.enqueue(value);
            },
            cancel(reason) { return reader.cancel(reason); },
        }, {highWaterMark: 0});
        return new Response(body, response);
    },
};
