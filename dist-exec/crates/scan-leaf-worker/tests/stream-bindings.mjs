import leaf from "./index.js";

const holdForTest = () => new Promise((resolve) => setTimeout(resolve, 5000));

export default {
    fetch(req, env, ctx) {
        const phase = req.headers.get("x-test-r2-phase");
        const suffix = req.headers.get("x-test-r2-suffix");
        const delayFooter = req.headers.get("x-test-delay-footer") === "1";
        if (phase || delayFooter) {
            const failure = () => new Error("get: private-r2-error-canary " + suffix);
            const bucket = env.TABLES;
            let reads = 0;
            const at = delayFooter ? 2 : Number(req.headers.get("x-test-r2-at") ?? "1");
            env = { ...env, TABLES: new Proxy(bucket, {
                get(target, name) {
                    if (name !== "get") return Reflect.get(target, name);
                    return async (...args) => {
                        if (++reads !== at) return bucket.get(...args);
                        if (delayFooter) {
                            await new Promise(resolve => setTimeout(resolve, 10_100));
                            return bucket.get(...args);
                        }
                        if (phase === "get") throw failure();
                        const object = await bucket.get(...args);
                        return new Proxy(object, {
                            get(target, name) {
                                if (name === "arrayBuffer") return async () => { throw failure(); };
                                return Reflect.get(target, name);
                            },
                        });
                    };
                },
            }) };
        }
        const hold = req.headers.get("x-test-hold");
        if (hold === "upload") {
            // Keep the second pull pending even if workerd closes the original HTTP body.
            const upload = req.body.getReader();
            let first = true;
            req = new Request(req, { body: new ReadableStream({
                async pull(controller) {
                    if (!first) {
                        await holdForTest();
                        controller.close();
                        return;
                    }
                    first = false;
                    const { value } = await upload.read();
                    controller.enqueue(value);
                },
            }) });
        }
        if (hold === "before-read") {
            let checks = 0;
            const bucket = env.OUTPUT;
            env = { ...env, OUTPUT: new Proxy(bucket, {
                get(target, name) {
                    if (name !== "get") return Reflect.get(target, name);
                    return async (...args) => {
                        if (++checks === 3) await holdForTest();
                        return bucket.get(...args);
                    };
                },
            }) };
        }
        return new leaf(ctx, env).fetch(req);
    },
};
