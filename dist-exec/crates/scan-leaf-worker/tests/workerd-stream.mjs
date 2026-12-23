import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { readFile, readdir } from "node:fs/promises";
import { createServer } from "node:http";
import { once } from "node:events";
import { resolve, join } from "node:path";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";

const [scratch, python, suite = "stream", artifact = "build"] = process.argv.slice(2);
const cases = JSON.parse(await readFile(join(scratch, "cases.json")));
const build = resolve(artifact);
const modules = await Promise.all(
    [["index.js", "ESModule"], ["index_bg.wasm", "CompiledWasm"]].map(async ([file, type]) => {
        const path = join(build, file);
        return { type, path, contents: await readFile(path) };
    }),
);
modules.unshift({
    type: "ESModule", path: join(build, "stream-bindings.mjs"),
    contents: await readFile(new URL("./stream-bindings.mjs", import.meta.url)),
});
const bindings = {
    TABLE_URI_PREFIX: "s3://tables/fixtures/", OUTPUT_URI_PREFIX: "s3://output/control/",
    LEAF_SHARED_SECRET: "test-private-leaf-canary",
    MAX_CONCURRENT_SCANS: "1", MAX_BUFFERED_BYTES: "16777216",
};
const worker = {
    compatibilityDate: "2026-11-01", modulesRoot: build, modules,
    outboundService: () => new Response(null, { status: 403 }),
    r2Buckets: { TABLES: "tables", OUTPUT: "output" },
};
const hosted = suite === "hosted-stop";
let stopCalls = 0;
const mf = new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false },
    workers: [{
        ...worker, name: "leaf",
        bindings: {
            ...bindings, ENABLE_SCAN_STREAM: "1",
            MAX_TABLE_GETS_PER_SCAN: suite === "read-cap" ? "4" : "256",
            ...(["leases", "lease-upload", "lease-first-read"].includes(suite)
                && { MAX_SCAN_LEASE_MS: "1000" }),
        },
        ...(hosted && { serviceBindings: { STOP_STATUS: async (request) => {
            if (request.method !== "GET" || request.url !== "https://stop.internal/v1/status") {
                return new Response(null, { status: 404 });
            }
            const call = ++stopCalls;
            if (call === 13) await new Promise(resolve => setTimeout(resolve, 1250));
            if (call === 17) await new Promise(resolve => setTimeout(resolve, 150));
            return new Response(null, {
                status: [3, 7, 17].includes(call) ? 423 : call === 10 ? 503 : 204,
                headers: { "x-axon-stop-root-v1": bindings.OUTPUT_URI_PREFIX },
            });
        } } }),
    }, ...(suite === "stream" ? [
        { ...worker, name: "disabled-missing", bindings },
        { ...worker, name: "disabled-zero", bindings: { ...bindings, ENABLE_SCAN_STREAM: "0" } },
    ] : []), ...(suite === "read-cap" ? [undefined, "0", "-1", "1.5", "", "18446744073709551616"].map(
        (cap, i) => ({ ...worker, name: `bad-cap-${i}`, bindings: {
            ...bindings, ENABLE_SCAN_STREAM: "1", ...(cap === undefined ? {} : { MAX_TABLE_GETS_PER_SCAN: cap }),
        } }),
    ) : [])],
}));
let control;
try {
    const target = await mf.ready;
    if (suite === "stream") {
        for (const name of ["disabled-missing", "disabled-zero"]) {
            const disabled = await mf.getWorker(name);
            const response = await disabled.fetch("http://leaf/v1/scan-stream", {
                method: "POST", headers: { "x-leaf-shared-secret": bindings.LEAF_SHARED_SECRET },
            });
            if (response.status !== 404 || (await response.json()).error !== "not_found") {
                throw new Error(`stream route enabled for ${name}`);
            }
        }
        console.log("disabled_route_missing_or_zero");
    }
    const tables = await mf.getR2Bucket("TABLES", "leaf");
    const output = await mf.getR2Bucket("OUTPUT", "leaf");
    const sources = new Map(Object.values(cases).map(({ table, source }) => [table, source]));
    for (const [table, source] of sources) {
        for (const file of await readdir(source, { recursive: true })) {
            if (!file.startsWith("_delta_log/") && /\.(parquet|bin)$/.test(file)) {
                await tables.put(`fixtures/${table}/${file}`, await readFile(join(source, file)));
            }
        }
    }
    if (suite === "read-cap") {
        const [task] = cases.generated.tasks;
        const headers = { "x-leaf-shared-secret": bindings.LEAF_SHARED_SECRET, "content-type": "application/json" };
        for (let i = 0; i < 6; i++) {
            const invalid = await mf.getWorker(`bad-cap-${i}`);
            const response = await invalid.fetch("http://leaf/v1/scan-stream", {
                method: "POST", headers, body: JSON.stringify({ task: task.v2 }),
            });
            assert.equal(response.status, 503);
            assert.deepEqual(await response.json(), { error: "invalid_config" });
            const metrics = await invalid.fetch("http://leaf/v1/metrics", { headers });
            assert.equal((await metrics.json()).table_get, 0);
            const legacy = await invalid.fetch("http://leaf/scan", {
                method: "POST", headers, body: JSON.stringify(task.v1),
            });
            assert.equal(legacy.status, 200);
            assert.ok((await legacy.json()).outcome.Ok.ArrowIpc);
        }
        console.log("stream_read_cap_required_only_on_stream_route");
    }
    control = createServer(async (req, res) => {
        try {
            const key = "control/_ops/stop.json";
            if (req.method === "PUT") {
                await output.put(key, JSON.stringify({
                    version: 1, stopped_by: "local-test", reason: "test STOP", at_ms: Date.now(),
                }));
            } else if (req.method === "DELETE") {
                await output.delete(key);
            } else {
                res.writeHead(405).end();
                return;
            }
            res.writeHead(204).end();
        } catch {
            res.writeHead(500).end();
        }
    });
    control.listen(0, "127.0.0.1");
    await once(control, "listening");
    const child = spawn(python, ["-B", "tests/workerd_stream.py", scratch, target.port,
        String(control.address().port), suite], { stdio: "inherit" });
    const [code] = await once(child, "exit");
    if (code !== 0) throw new Error(`workerd stream test exited with ${code}`);
    if (hosted) assert.equal(stopCalls, 21, "unexpected hosted STOP count");
} finally {
    if (control) {
        control.closeAllConnections();
        await new Promise(done => control.close(done));
    }
    await mf.dispose();
}
