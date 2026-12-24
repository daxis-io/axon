import Leaf from "../../crates/scan-leaf-worker/build/index.js";

export default {
    async fetch(request, env, ctx) {
        const url = new URL(request.url);
        if (url.pathname === "/health") return new Response(null, {status: 204});
        if (url.pathname === "/seed") {
            await env.TABLES.put(url.searchParams.get("key"), await request.arrayBuffer());
            return new Response(null, {status: 204});
        }
        let calls = 0;
        const stop = {async fetch() {
            calls++;
            const observed = await fetch(env.WITNESS + "/stop-call", {
                method: "POST", body: JSON.stringify(calls),
            });
            if (calls > 16 || !observed.ok) throw new Error("STOP call cap exceeded");
            return fetch(env.AUTHORITY_ORIGIN + "/stop-status");
        }};
        const response = await new Leaf(ctx, {...env, STOP_STATUS: stop}).fetch(request);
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
