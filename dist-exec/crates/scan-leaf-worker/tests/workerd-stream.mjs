import { spawn } from "node:child_process";
import { readFile, readdir } from "node:fs/promises";
import { createServer } from "node:http";
import { once } from "node:events";
import { resolve, join } from "node:path";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";

const [scratch, python] = process.argv.slice(2);
const cases = JSON.parse(await readFile(join(scratch, "cases.json")));
const build = resolve("build");
const modules = await Promise.all(
    [["index.js", "ESModule"], ["index_bg.wasm", "CompiledWasm"]].map(async ([file, type]) => {
        const path = join(build, file);
        return { type, path, contents: await readFile(path) };
    }),
);
const mf = new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false },
    workers: [{
        name: "leaf", compatibilityDate: "2026-11-01", modulesRoot: build, modules,
        outboundService: () => new Response(null, { status: 403 }),
        r2Buckets: { TABLES: "tables", OUTPUT: "output" },
        bindings: {
            TABLE_URI_PREFIX: "s3://tables/fixtures/", OUTPUT_URI_PREFIX: "s3://output/control/",
            ENABLE_SCAN_STREAM: "1", LEAF_SHARED_SECRET: "test-private-leaf-canary",
            MAX_CONCURRENT_SCANS: "1", MAX_BUFFERED_BYTES: "16777216",
        },
    }],
}));
let control;
try {
    const target = await mf.ready;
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
        String(control.address().port)], { stdio: "inherit" });
    const [code] = await once(child, "exit");
    if (code !== 0) throw new Error(`workerd stream test exited with ${code}`);
} finally {
    if (control) {
        control.closeAllConnections();
        await new Promise(done => control.close(done));
    }
    await mf.dispose();
}
