import assert from "node:assert/strict";
import {spawn} from "node:child_process";
import {once} from "node:events";
import {createHash} from "node:crypto";
import {readdir, readFile, stat} from "node:fs/promises";
import {createServer} from "node:http";
import {join} from "node:path";
import {Readable} from "node:stream";
import {pipeline} from "node:stream/promises";

const secret = "test-private-leaf-canary";
const log = "_delta_log/";
const tablesRoot = "s3://tables/fixtures/";

export async function guestProgram(fixtures, worker, mutated, occupyWorker) {
    let job;
    const gate = createServer(async (request, response) => {
        try {
            const url = new URL(request.url, "http://gate.internal");
            assert.equal(request.headers.host, "gate.internal");
            assert.equal(request.headers["x-axon-job"], "guest-proof");
            assert.equal(request.headers["x-axon-attempt"], "guest-proof-token");
            assert.match(request.headers["x-axon-boot"], /^[0-9a-f-]{36}$/);
            assert.equal(request.headers["x-leaf-shared-secret"], undefined);
            job.boot ??= request.headers["x-axon-boot"];
            assert.equal(request.headers["x-axon-boot"], job.boot);

            if (url.pathname === "/v1/bind") {
                assert.equal(request.method, "POST");
                const now = 1_766_500_000_000;
                job.binds++;
                return response.end(JSON.stringify({
                    ok: true, now, deadline: now + 25_000,
                    limits: {metadata: job.metadataLimit, scan: job.scanLimit, upload: 160},
                    roots: Object.fromEntries(Object.entries(job.tables).map(
                        ([name, table]) => [name, `${tablesRoot}${table}/`])),
                }));
            }
            if (url.pathname === "/v1/scan-stream") {
                assert.equal(request.method, "POST");
                const body = [];
                for await (const data of request) body.push(data);
                const encoded = Buffer.concat(body);
                const plan = JSON.parse(encoded);
                job.scans.push(plan.identity);
                response.setHeader("x-axon-debited", "1");
                if (job.conflict) return response.writeHead(409).end("{}");
                if (job.workerLimit) return response.writeHead(422).end('{"error":"limit_exceeded"}');
                const abort = new AbortController();
                response.on("close", () => abort.abort());
                const send = async () => {
                    const upstream = await fetch(new URL(url.pathname, worker), {
                        method: "POST", body: encoded, signal: abort.signal,
                        headers: {"x-leaf-shared-secret": secret, "content-type": "application/json"},
                    });
                    response.writeHead(upstream.status, {"content-type": upstream.headers.get("content-type")});
                    if (job.occupy && job.scans.length === 1) {
                        const busy = await upstream.text();
                        assert.equal(upstream.status, 503, "one-slot Worker did not refuse the initial scan");
                        assert.equal(JSON.parse(busy).error, "busy");
                        job.busy++;
                        response.end(busy);
                        return;
                    }
                    await pipeline(Readable.fromWeb(upstream.body), response);
                };
                if (job.occupy && job.scans.length === 1) await occupyWorker(plan, send);
                else await send();
                return;
            }

            if (url.pathname.startsWith("/v1/parts/")) {
                assert.equal(request.method, "PUT");
                assert.equal(url.pathname, `/v1/parts/${job.parts.length}`);
                const hash = createHash("sha256");
                let bytes = 0;
                for await (const chunk of request) {
                    hash.update(chunk);
                    bytes += chunk.length;
                }
                assert.equal(hash.digest("hex"), request.headers["x-axon-sha256"]);
                assert.ok(bytes > 0 && bytes <= 8 << 20);
                job.parts.push(bytes);
                return response.end('{"ok":true}');
            }
            if (url.pathname === "/v1/publish" || url.pathname === "/v1/fail") {
                assert.equal(request.method, "POST");
                let body = "";
                for await (const chunk of request) body += chunk;
                if (url.pathname === "/v1/fail") {
                    assert.deepEqual(JSON.parse(body), {reason: "job_failed"});
                    job.failed++;
                    return response.end('{"ok":true}');
                }
                const result = JSON.parse(body);
                assert.deepEqual(result, {count: job.parts.length, totalBytes: job.parts.reduce((acc, bytes) => acc + bytes, 0)});
                assert.ok(result.count > 0);
                job.published++;
                return response.end(JSON.stringify({ok: true, result}));
            }
            assert.equal(request.method, "GET");
            job.metadata++;
            assert.ok(job.metadata <= job.metadataLimit);
            const key = url.searchParams.get("key") ?? url.searchParams.get("prefix");
            const table = Object.values(job.tables).find(table => key.startsWith(`fixtures/${table}/`));
            assert.ok(table);
            const prefix = `fixtures/${table}/`;
            const relative = key.slice(prefix.length);
            const folder = join(fixtures, table);
            assert.ok(relative.split("/").every(part => part !== "." && part !== ".."));
            if (url.pathname === "/v1/metadata/list") {
                assert.equal(relative, log);
                const names = (await readdir(join(folder, log))).sort();
                const objects = await Promise.all(names.map(async name => ({
                    key: `${prefix}${log}${name}`,
                    size: (await stat(join(folder, log, name))).size,
                    uploaded: "2026-01-01T00:00:00Z",
                })));
                return response.end(JSON.stringify({objects}));
            }
            assert.equal(url.pathname, "/v1/metadata/object");
            if (job.logTooLarge && /^_delta_log\/\d{20}\.json$/.test(relative) && !request.headers.range) {
                return response.writeHead(400).end("{}");
            }
            const full = await readFile(join(folder, relative)).catch(error => {
                if (error.code === "ENOENT") return null;
                throw error;
            });
            if (!full) return response.writeHead(404).end("{}");
            if (!request.headers.range) {
                assert.ok(relative.startsWith(log));
                assert.ok(full.length <= 8 << 20);
                return response.end(full);
            }
            const range = request.headers.range.match(/^bytes=(\d+)-(\d+)$/);
            const start = Number(range[1]), end = Math.min(Number(range[2]), full.length - 1);
            assert.ok(end >= start && end - start < 1 << 20);
            response.writeHead(206, {"content-range": `bytes ${start}-${end}/${full.length}`});
            response.end(full.subarray(start, end + 1));
        } catch (error) {
            if (error.name === "AbortError" || error.code === "ERR_STREAM_PREMATURE_CLOSE") return;
            job.error ??= error;
            response.destroy();
        }
    });
    gate.listen(80, "127.0.0.1");
    await once(gate, "listening");

    const rows = JSON.parse(await readFile(join(fixtures, "guest-row-ids.json"), "utf8"));
    const exact = rows.flatMap(id => Array(65).fill(id)).sort((a, b) => a - b).join(",");
    const full = {
        name: "guest_three_slices_one_slot",
        tables: {fact: "guest-three"},
        sql: `SELECT CASE WHEN string_agg(CAST(id AS VARCHAR), ',' ORDER BY id) = '${exact}'
                  THEN count(*) ELSE CAST(concat('bad-', count(*)) AS BIGINT) END FROM fact`,
        scans: 4, code: null, occupy: true,
    };
    const dim = {dim: "guest-dim"};
    const cross = "SELECT count(*) FROM dim d CROSS JOIN fact f";
    const range = "SELECT count(*) FROM dim d JOIN fact f ON f.id BETWEEN d.id AND d.id + 2";
    const refuse = (name, fixtures, code, extra = {}) => ({
        name, tables: {fact: fixtures}, sql: "SELECT * FROM fact", scans: 0, code, ...extra,
    });
    const cases = [full,
        refuse("guest_refuses_cross_build", "guest-three", "guest_scan_repeated_build", {tables: {...dim, fact: "guest-three"}, sql: cross}),
        refuse("guest_refuses_range_build", "guest-three", "guest_scan_repeated_build", {tables: {...dim, fact: "guest-three"}, sql: range}),
        {name: "guest_one_partition_cross", tables: {...dim, fact: "guest-one"}, sql: cross, scans: 2, code: full.code},
        {name: "guest_one_partition_range", tables: {...dim, fact: "guest-one"}, sql: range, scans: 2, code: full.code},
        {name: "guest_equality_join", tables: {...dim, fact: "guest-three"},
            sql: "SELECT count(*) FROM dim d JOIN fact f ON f.id = d.id",
            scans: 4, code: full.code},
        refuse("guest_refuses_large_group", "guest-wide", "guest_scan_row_group_bytes"),
        refuse("guest_refuses_large_slice", "guest-slice-bytes", "guest_scan_slice_bytes"),
        refuse("guest_refuses_large_request", "oversized", "guest_scan_request_bytes"),
        refuse("guest_refuses_read_heavy_group", "guest-columns", "guest_scan_read_limit"),
        refuse("guest_refuses_too_many_slices", "guest-groups", "guest_scan_slice_count"),
        refuse("guest_refuses_low_primary_units", "guest-three", "guest_scan_primary_units", {scanLimit: 2}),
        refuse("guest_refuses_low_log_units", "guest-dim", "guest_log_units", {metadataLimit: 0}),
        refuse("guest_refuses_low_footer_units", "guest-dim", "guest_footer_units", {metadataLimit: 3}),
        refuse("guest_refuses_oversize_log", "guest-dim", "guest_log_object_limit", {logTooLarge: true}),
        {...full, name: "guest_scan_409", scans: 1, code: "guest_gate_conflict", conflict: true, occupy: false},
        {...full, name: "guest_scan_worker_limit", scans: 1, code: "guest_scan_worker_limit", workerLimit: true, occupy: false},
        {name: "guest_earlier_runner_deadline", tables: {fact: "guest-dim"}, sql: "SELECT id FROM fact",
            scans: 1, code: full.code, initialMillis: "5000"},
    ];
    try {
        for (const expected of mutated ? [full] : cases) {
            job = {binds: 0, metadata: 0, busy: 0, scans: [], parts: [], failed: 0, published: 0, metadataLimit: 512, scanLimit: 256, ...expected, expectedScans: expected.scans};
            job.scans = [];
            const child = spawn(process.env.AXON_GUEST_BINARY, [], {
                env: {...process.env, MALLOC_ARENA_MAX: "2", BALLISTA_GATE: "http://gate.internal",
                    BALLISTA_JOB: "guest-proof", BALLISTA_ATTEMPT: "guest-proof-token",
                    BALLISTA_REMAINING_MS: expected.initialMillis ?? "25000", BALLISTA_SQL: expected.sql,
                    BALLISTA_TABLES: JSON.stringify(Object.fromEntries(Object.keys(expected.tables).map(name => [name, 0])))},
                signal: AbortSignal.timeout(30_000),
            });
            let stderr = "", stdout = "";
            child.stderr.setEncoding("utf8").on("data", chunk => { stderr += chunk; });
            child.stdout.setEncoding("utf8").on("data", chunk => { stdout += chunk; });
            const [code] = await once(child, "close");
            if (job.error) throw job.error;
            assert.equal(stderr.trim().split("\n").at(-1), expected.code ?? "", expected.name);
            assert.equal(code, expected.code === null ? 0 : 1, expected.name);
            assert.equal(job.published, expected.code === null ? 1 : 0, expected.name);
            assert.equal(job.failed, expected.code && expected.code !== "guest_gate_conflict" ? 1 : 0, expected.name);
            assert.ok(!stderr.includes("guest-proof-token"));
            assert.match(stdout, /^\d+ \d+ \d+ \d+\n$/, expected.name);
            const [slices, sends, bytes] = stdout.trim().split(" ").map(Number);
            assert.equal(sends, job.expectedScans, expected.name);
            assert.equal(job.binds, 1, expected.name);
            assert.equal(job.scans.length, job.expectedScans, expected.name);
            assert.deepEqual(await readdir("/scratch"), [], "guest scratch leaked");
            if (expected === full) {
                assert.equal(job.metadata, 68, expected.name);
                assert.equal(slices, 3);
                assert.ok(bytes > 0);
                assert.equal(job.busy, 1, expected.name);
                assert.deepEqual(job.scans[0], job.scans[1], "busy resend changed identity");
                assert.equal(new Set(job.scans.map(scan => scan.slice)).size, 3);
                assert.ok(job.scans.every(scan => scan.task_attempt === 0));
            }
            console.log(`${expected.name} metadata=${job.metadata} scans=${job.scans.length} exit=${expected.code}`);
        }
    } finally {
        gate.closeAllConnections();
        await new Promise(done => gate.close(done));
    }
}
