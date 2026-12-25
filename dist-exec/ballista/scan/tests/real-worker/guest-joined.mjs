import assert from "node:assert/strict";
import {execFileSync, spawn} from "node:child_process";
import {createHash} from "node:crypto";
import {once} from "node:events";
import {createWriteStream} from "node:fs";
import {mkdir, readdir, readFile, rm} from "node:fs/promises";
import {createServer, request as httpRequest} from "node:http";
import {join} from "node:path";
import {Readable} from "node:stream";
import {pipeline} from "node:stream/promises";
import {setTimeout as delay} from "node:timers/promises";

const owner = {tenant: "proof-tenant", principal: "proof-principal"};
const source = {fact: ["guest-three", 0], dim: ["guest-dim", 0], special: ["guest-sp ace-é+%", 0],
    dv: ["multi-rg-dv", 1], payload: ["guest-publish-data", 0], huge: ["guest-publish-memory", 0],
    t: ["guest-publish-views", 0], wide: ["guest-publish-wide-views", 0]};
const sorted = "SELECT id FROM fact WHERE id >= 102 ORDER BY id";
const oneSlice = "SELECT id, value FROM dim ORDER BY id";
const payload = "SELECT id, payload FROM payload";
const viewSql = "concat(md5(CAST(id AS VARCHAR)), body)";
const sortedViews = table => `SELECT id, ${viewSql} AS v FROM ${table} ORDER BY id`;
const nestedViews = table => `SELECT id, named_struct('value', ${viewSql}) AS nested FROM ${table} ORDER BY id`;
const wideText = {parts: 4, viewOutput: "LargeUtf8"};
// Reserve half of the 4 GiB container for other memory. This safety limit will miss small regressions.
const wideSortProcessMemorySafetyLimit = 2 * 1024 ** 3;
const nullableId = "CASE WHEN id % 2 = 0 THEN id END";
const groupedArray = `array_agg(${nullableId} ORDER BY id)`;
const dictionary = "arrow_cast(value, 'Dictionary(Int32, Utf8)')";
const success = (name, sql, tables, extra = {}) => ({name, sql, tables, ...extra});
const failure = (name, code, extra) => ({...success(name, sorted, ["fact"]), code, ...extra});
const comparison = test => test.peak ? "1" : test.compareById ? "by-id" : test.compareByValue ? "by-value" : "0";
const cases = [
    success("joined_filter", sorted, ["fact"]),
    success("joined_equality", "SELECT f.id, d.value FROM fact f JOIN dim d ON f.id=d.id ORDER BY 1,2", ["fact", "dim"]),
    success("joined_narrow_join", "SELECT w.id FROM wide w JOIN t ON w.id = t.id ORDER BY w.id", ["wide", "t"], {checkScanCount: true}),
    success("joined_narrow_aggregate", "SELECT id % 64 AS k, count(*) AS n, sum(id) AS total FROM wide GROUP BY 1 ORDER BY 1", ["wide"]),
    success("joined_make_array", `SELECT id, make_array(${nullableId}) AS items FROM dim ORDER BY id`, ["dim"]),
    success("joined_map_constant_key", `SELECT id, map('k', ${nullableId}) AS entry FROM dim ORDER BY id`, ["dim"]),
    success("joined_map_column_key", `SELECT id, map(id, ${nullableId}) AS entry FROM dim ORDER BY id`, ["dim"]),
    success("joined_array_access", `SELECT id, array_length(arr) AS n, arr[1] AS first
        FROM (SELECT id, make_array(${nullableId}, id) AS arr FROM dim) ORDER BY id`, ["dim"]),
    success("joined_array_agg", `SELECT id % 3 AS bucket, ${groupedArray} AS items
        FROM fact GROUP BY 1 ORDER BY 1`, ["fact"]),
    success("joined_array_to_string_after_group", `SELECT id % 3 AS bucket, array_to_string(${groupedArray}, ',') AS items
        FROM fact GROUP BY 1 ORDER BY 1`, ["fact"]),
    success("joined_array_transform", `SELECT id, array_transform(make_array(${nullableId}, id), x -> x * 2) AS items
        FROM dim ORDER BY id`, ["dim"], {dialect: "databricks"}),
    success("joined_empty_and_null_lists", `SELECT id, array_repeat(id, CASE WHEN id % 2 = 0 THEN 0 END) AS items
        FROM dim ORDER BY id`, ["dim"]),
    success("joined_sliced_lists_and_maps", `SELECT id, items, array_to_string(items, ',') AS text,
        map(id, array_length(items)) AS lengths, direct FROM (
            SELECT id, CASE id % 4
                WHEN 0 THEN array_repeat(id, 0)
                WHEN 1 THEN NULL
                ELSE array_agg(CASE WHEN id % 4 <> 2 THEN id END)
            END AS items, array_to_string(array_agg(id), ',') AS direct FROM wide GROUP BY id
        ) ORDER BY id`, ["wide"], {rows: 8192, maxBatchRows: 1024, maxParts: 1}),
    success("joined_sort_parts", "SELECT id, payload FROM payload ORDER BY id DESC", ["payload"], {parts: 2}),
    success("joined_sort_utf8_view_parts", sortedViews("t"), ["t"], {parts: 2, maxParts: 5, viewOutput: "LargeUtf8"}),
    success("joined_sort_nested_view_parts", nestedViews("t"), ["t"], {parts: 2, maxParts: 5}),
    success("joined_wide_utf8_view_ordered", sortedViews("wide"), ["wide"], wideText),
    success("joined_100kb_utf8_view_ordered", "SELECT id, concat(md5(CAST(id AS VARCHAR)), repeat(body, 27)) AS v FROM wide ORDER BY id", ["wide"], {
        parts: 90, duration: 180_000, viewOutput: "LargeUtf8", rows: 8192, maxShuffleBatchRows: 1024,
        memorySafetyLimit: wideSortProcessMemorySafetyLimit,
    }),
    success("joined_wide_utf8_view_unordered", `SELECT id, ${viewSql} AS v FROM wide`, ["wide"], {...wideText, compareById: true}),
    success("joined_wide_utf8_view_filtered", `SELECT id, ${viewSql} AS v FROM wide WHERE id % 5 != 0`, ["wide"], {viewOutput: "LargeUtf8", compareById: true}),
    success("joined_wide_utf8_view_joined", "SELECT w.id, concat(md5(CAST(w.id AS VARCHAR)), w.body) AS v FROM wide w JOIN t k ON w.id = k.id", ["wide", "t"], {...wideText, compareById: true}),
    success("joined_wide_binary_view", "SELECT id, arrow_cast(body, 'BinaryView') AS v FROM wide ORDER BY id", ["wide"], {parts: 4, viewOutput: "LargeBinary"}),
    failure("joined_wide_nested_view_flight_limit", "guest_result_flight_limit", {
        sql: nestedViews("wide"), tables: ["wide"], flightLimit: true,
    }),
    failure("joined_dictionary_output", "guest_result_dictionary_unsupported", {
        sql: `SELECT id, ${dictionary} AS v FROM dim`, tables: ["dim"], beforeScan: true,
    }),
    failure("joined_nested_dictionary_output", "guest_result_dictionary_unsupported", {
        sql: `SELECT id, named_struct('v', ${dictionary}) AS nested FROM dim`, tables: ["dim"], beforeScan: true,
    }),
    success("joined_internal_dictionary", `SELECT count(DISTINCT ${dictionary}) AS n FROM dim`, ["dim"]),
    success("joined_list_struct_and_map", "SELECT id, make_array(1, 2) AS items, named_struct('id', id, 'value', value) AS entry, map('value', 'test') AS keyed FROM dim ORDER BY id", ["dim"]),
    success("joined_distinct_md5", "SELECT DISTINCT md5(value) AS v FROM fact", ["fact"], {compareByValue: true, viewOutput: "LargeUtf8", rows: 10}),
    success("joined_union_md5", "SELECT md5(value) AS v FROM fact UNION SELECT md5(value) AS v FROM dim", ["fact", "dim"], {compareByValue: true, viewOutput: "LargeUtf8", rows: 10}),
    success("joined_union_all_md5", "SELECT md5(value) AS v FROM dim UNION ALL SELECT md5(value) AS v FROM dim", ["dim"], {compareByValue: true, viewOutput: "Utf8View"}),
    success("joined_empty", "SELECT id, value FROM dim WHERE id < 0", ["dim"], {schemaOnly: true}),
    success("joined_three_slices_busy", sorted, ["fact"], {fault: "scan-busy"}),
    success("late_scan_debit_still_succeeds", oneSlice, ["dim"], {fault: "scan-debit"}),
    success("scan_cutoff_retries_exact_rows_after_busy", oneSlice, ["dim"], {
        fault: "scan-cutoff-retry", duration: 130_000,
    }),
    success("live_scan_cutoff_recovers_when_worker_writes_again", "SELECT id, payload FROM payload ORDER BY id", ["payload"], {
        fault: "scan-cutoff-live", duration: 135_000, parts: 2,
    }),
    failure("four_silent_scan_sends_publish_nothing", "guest_query_failed", {
        sql: oneSlice, tables: ["dim"], fault: "scan-cutoff-exhaust", duration: 25_000, shortCutoff: true,
    }),
    success("joined_special_paths", "SELECT id, value FROM special ORDER BY id", ["special"]),
    success("joined_deletion_vector", "SELECT id, value FROM dv ORDER BY id", ["dv"]),
    success("upload_stored_reply_lost", sorted, ["fact"], {fault: "put-after"}),
    success("upload_lost_before_storage", sorted, ["fact"], {fault: "put-before"}),
    failure("three_unclear_uploads", "guest_upload_unavailable", {fault: "put-all"}),
    success("publish_502_then_confirmed", sorted, ["fact"], {fault: "publish-502"}),
    success("confirmed_publish_with_closed_stdout", sorted, ["fact"], {closedStdout: true}),
    success("publish_reply_lost_once", sorted, ["fact"], {fault: "publish-after"}),
    failure("all_publish_replies_lost", "guest_publish_unconfirmed", {fault: "publish-all", visible: true}),
    failure("stop_during_scan", "guest_scan_stopped", {fault: "scan-stop"}),
    failure("stop_during_upload", "guest_gate_conflict", {fault: "put-stop"}),
    failure("stop_before_publish", "guest_gate_conflict", {fault: "publish-stop"}),
    failure("deadline_during_upload", "guest_query_deadline", {fault: "put-deadline", duration: 4500}),
    failure("finish_fails_after_parts", "guest_scratch_cleanup", {fault: "scratch", sql: payload, tables: ["payload"]}),
    success("upload_busy_then_free", sorted, ["fact"], {fault: "put-busy", upload: 2}),
    success("upload_busy_four_times_then_free", sorted, ["fact"], {fault: "put-busy", busyReplies: 4, upload: 2}),
    failure("upload_retries_exhausted", "guest_upload_units", {fault: "put-exhaust", upload: 2}),
    failure("lower_upload_limit", "guest_upload_units", {sql: payload, tables: ["payload"], upload: 2}),
    failure("oversize_row", "guest_row_too_large", {sql: "SELECT repeat(substr(CAST(id AS VARCHAR), 1, 1), 8388609) FROM dim LIMIT 1", tables: ["dim"]}),
    success("gib_upload_rss", "SELECT payload FROM huge", ["huge"], {duration: 180_000, peak: 175 << 20}),
];

for (const test of cases) {
    if (test.rows !== undefined) {
        assert.ok(comparison(test) !== "1" && (!test.code || test.visible === true),
            `${test.name}: rows requires a published row-count comparison`);
    }
    if (test.maxBatchRows !== undefined) {
        assert.ok(comparison(test) === "0" && test.rows > test.maxBatchRows,
            `${test.name}: maxBatchRows requires an ordered comparison with enough rows to span batches`);
    }
}

export async function guestJoined(rig, selected, memory = false) {
    const {Miniflare, convertV4MiniflareOptions, leafModules, artifact, common, fixtures, secret, output, authorityRoot} = rig;
    const pick = cases.filter(test => selected ? test.name === selected
        : test.peak === undefined && test.dialect === undefined && !test.shortCutoff);
    if (memory) pick.splice(0, pick.length, ...cases.filter(test => test.peak));
    assert.equal(cases.length, 56, "missing joined test");
    assert.equal(pick.length, selected || memory ? 1 : 53, "missing joined test");
    const clockTicks = Number(execFileSync("getconf", ["CLK_TCK"], {encoding: "utf8"}));
    assert.ok(Number.isFinite(clockTicks) && clockTicks > 0, "invalid CPU clock tick rate");
    let job, authority;
    const control = (op, args = {}) => authority.request({protocol: 1, op, ...args});
    const stop = async () => assert.equal((await control("stop", {
        requestId: `stop-${job.name}`, name: "proof", reason: "test",
    })).ok, true);
    const fault = async request => {
        const route = new URL(request.url).pathname;
        if (route === "/scan") {
            job.toWorker++;
            if ((job.fault === "scan-busy" && job.toWorker === 1) ||
                (job.fault === "scan-cutoff-retry" && job.toWorker === 2)) return new Response("busy");
            if (job.fault === "scan-cutoff-live" && job.toWorker === 1) return new Response("live-cutoff");
            return new Response(job.fault === "scan-stop" ? "stop" : "");
        }
        if (route === "/scan-debit") {
            if (job.fault === "scan-debit") {
                const start = performance.now();
                await delay(10_000);
                job.debitWaitMs = performance.now() - start;
            }
            if (job.fault === "scan-cutoff-live" && job.toWorker === 0) {
                // Keep the real Worker's deadline later than the guest's cutoff.
                await delay(37_000);
            }
            return new Response(null, {status: 204});
        }
        if (route === "/slot-ready") {
            await job.slotReady.promise;
            return new Response(null, {status: 204});
        }
        if (route === "/release-slot") {
            job.releaseSlot.resolve();
            return new Response(null, {status: 204});
        }
        assert.equal(route, "/put");
        if (job.fault === "put-stop") await stop();
        if (job.fault === "put-deadline") await job.release.promise;
        return new Response(null, {status: 204});
    };
    const scanProfile = JSON.parse(await readFile(join(authorityRoot, "config/wrangler.scan.example.json")));
    const modules = [];
    for (const name of ["authority.js", "gate.js", "results.js", "runner.js"]) {
        modules.push({type: "ESModule", path: join(artifact, name), contents: await readFile(join(authorityRoot, "src", name))});
    }
    modules.unshift({type: "ESModule", path: join(artifact, "guest-services.mjs"), contents: await readFile(new URL("./guest-services.mjs", import.meta.url))});
    const names = memory ? ["huge"] : Object.keys(source).filter(name => name !== "huge");
    const roots = Object.fromEntries(names.map(name => [name, `s3://tables/fixtures/${encodeURIComponent(source[name][0])}/`]));
    const mf = new Miniflare(convertV4MiniflareOptions({
        host: "127.0.0.1", port: 0, cf: false, telemetry: {enabled: false},
        workers: [
            {...common, name: "authority", modules,
                durableObjects: {AUTHORITY: {className: "ProofAuthority", useSQLite: true}},
                r2Buckets: {METADATA: "tables", RESULTS: "result-parts"},
                serviceBindings: {
                    GATE: {name: "authority", entrypoint: "ProofGate"},
                    READER: {name: "authority", entrypoint: "ResultReader"},
                    SCAN: {name: "authority", entrypoint: "ProofScan"},
                    LEAF: "leaf", FAULT: fault,
                },
                bindings: {TABLE_URI_PREFIX: "s3://tables/fixtures/", TABLE_ROOTS: roots,
                    STOP_ROOT: output, LEAF_SHARED_SECRET: secret}},
            {...common, name: "leaf", modules: leafModules,
                r2Buckets: {TABLES: "tables", OUTPUT: "output"},
                serviceBindings: {STOP_STATUS: {name: "authority", entrypoint: "StopStatus"},
                    TEST_CONTROL: async request => {
                        const path = new URL(request.url).pathname;
                        if (path === "/body" || path === "/body-resumed-write" || path === "/body-cancelled") {
                            assert.equal(job.fault, "scan-cutoff-live");
                            if (path === "/body") {
                                job.bodyReached = true;
                                job.liveBody.resolve();
                                await job.release.promise;
                            } else if (path === "/body-resumed-write") {
                                job.wroteAgainAt = performance.now();
                            } else {
                                job.cancelledAt = performance.now();
                            }
                            return new Response(null, {status: 204});
                        }
                        assert.equal(path, "/occupy");
                        if (["scan-busy", "scan-cutoff-retry"].includes(job.fault)) {
                            job.slotReady.resolve();
                            await job.releaseSlot.promise;
                        } else {
                            assert.equal(job.fault, "scan-stop");
                            await stop();
                        }
                        return new Response(null, {status: 204});
                    }},
                bindings: {...scanProfile.vars, TABLE_URI_PREFIX: "s3://tables/fixtures/", OUTPUT_URI_PREFIX: output,
                    ENABLE_SCAN_STREAM: "1", LEAF_SHARED_SECRET: secret}},
        ],
    }));
    let target;
    const proxy = createServer(async (request, response) => {
        const started = performance.now();
        try {
            const url = new URL(request.url, target);
            assert.equal(request.headers.host, "gate.internal");
            assert.equal(request.headers["x-axon-attempt"], job.token);
            assert.equal(request.headers["x-axon-job"], job.id);
            assert.equal(request.headers["x-leaf-shared-secret"], undefined);
            const chunks = [];
            for await (const chunk of request) chunks.push(chunk);
            const body = Buffer.concat(chunks);
            const headers = new Headers();
            for (const name of ["x-axon-job", "x-axon-attempt", "x-axon-boot", "x-axon-sha256", "content-type", "range"]) {
                if (request.headers[name] !== undefined) headers.set(name, request.headers[name]);
            }
            if (url.pathname.startsWith("/v1/metadata/")) job.metadata++;
            const scan = url.pathname === "/v1/scan-stream";
            const scanNumber = scan ? ++job.scans : 0;
            const current = job;
            const live = scan && current.fault === "scan-cutoff-live";
            if (scan) {
                const plan = JSON.parse(body);
                job.identities.push(plan.identity);
                if (current.shortCutoff) assert.equal(plan.task.limits.deadline_ms, 2000);
                if (live && scanNumber === 1) {
                    current.liveStarted = started;
                    current.livePlan = body;
                    job.liveProbe = (async () => {
                        await Promise.race([current.liveBody.promise, current.release.promise]);
                        if (!current.bodyReached) return {error: "first batch never reached the hold"};
                        await delay(Math.max(0, started + 98_000 - performance.now()));
                        // Probe the real permit, outside the guest's charged sends.
                        const check = await fetch(new URL("/test/scan-permit", target), {
                            method: "POST", body, signal: AbortSignal.timeout(2000),
                        });
                        const refusal = await check.json();
                        return {status: check.status, error: refusal.error, at: performance.now()};
                    })().catch(error => ({error: error.message}));
                }
            }
            if (url.pathname === "/v1/fail") {
                job.fails++;
                assert.deepEqual(JSON.parse(body), {reason: "job_failed"});
            }
            let lost = false;
            if (request.method === "PUT") {
                const sha = createHash("sha256").update(body).digest("hex");
                assert.equal(sha, headers.get("x-axon-sha256"));
                const previous = job.parts.get(url.pathname);
                assert.ok(previous === undefined || previous === sha, "upload retry changed encoded bytes");
                job.parts.set(url.pathname, sha);
                if (["put-before", "put-after"].includes(job.fault)) {
                    if (job.firstBytes) assert.ok(job.firstBytes.equals(body), "upload retry changed encoded bytes");
                    else job.firstBytes = body;
                }
                job.uploads++;
                if (job.fault === "put-before" && job.uploads === 1) return response.destroy();
                if (job.fault === "put-exhaust" && job.uploads <= 2) return response.writeHead(502).end();
                if (job.fault === "put-busy" && job.uploads <= (job.busyReplies ?? 1)) {
                    job.busy++;
                    return response.writeHead(503).end('{"error":"busy"}');
                }
                lost = job.fault === "put-all" || (job.fault === "put-after" && job.uploads === 1);
                if (job.fault === "scratch" && job.uploads === 1) {
                    const [queryScratch] = await readdir("/scratch");
                    job.mount = join("/scratch", queryScratch, "late-cleanup");
                    await mkdir(job.mount);
                    execFileSync("mount", ["--bind", job.mount, job.mount]);
                }
            }
            if (url.pathname === "/v1/publish") {
                job.publishes++;
                if (current.fault === "scan-cutoff-live") {
                    // The job is still active here, so STOP cannot mask a held slot.
                    const permit = await fetch(new URL("/test/scan-permit", target), {
                        method: "POST", body: current.livePlan, signal: AbortSignal.timeout(2000),
                    });
                    assert.equal(permit.status, 200, "retry left the real Worker slot occupied");
                    assert.deepEqual(await permit.json(), {ok: true});
                    current.slotFreeAfterRetry = true;
                }
                if (job.publishBytes) assert.ok(job.publishBytes.equals(body), "publish retry changed bytes");
                job.publishBytes = body;
                if (job.fault === "publish-502" && job.publishes === 1) return response.writeHead(502).end();
                if (job.fault === "publish-stop") await stop();
                lost = job.fault === "publish-all" || (job.fault === "publish-after" && job.publishes === 1);
            }
            if (live && scanNumber === 1) {
                const fail = error => {
                    if (current.disconnectedAt === undefined) current.error ??= error;
                    response.destroy();
                };
                // Relay the guest's socket loss at the transport boundary.
                const incoming = httpRequest(url, {
                    method: request.method, headers: Object.fromEntries(headers),
                    agent: false, signal: AbortSignal.timeout(130_000),
                }, reply => {
                    if (reply.statusCode !== 200 || reply.headers["x-axon-debited"] !== "1") {
                        fail(new Error("live scan was refused or uncharged"));
                        return;
                    }
                    response.writeHead(reply.statusCode, {
                        "content-type": reply.headers["content-type"],
                        "x-axon-debited": reply.headers["x-axon-debited"],
                    });
                    reply.on("error", fail);
                    reply.pipe(response);
                });
                response.once("close", () => {
                    if (!response.writableFinished) {
                        current.disconnectedAt = performance.now();
                        incoming.destroy();
                        current.release.resolve();
                    }
                });
                incoming.on("error", fail);
                incoming.end(body);
                return;
            }
            const upstream = await fetch(url, {method: request.method, headers,
                ...(request.method !== "GET" && {body}), signal: AbortSignal.timeout(70_000)});
            if (live) {
                const at = performance.now();
                if (upstream.status === 200) current.retryAdmittedAt = at;
                current.liveRetries.push({
                    status: upstream.status,
                    afterMs: Math.round(at - current.disconnectedAt),
                });
                if (upstream.status === 503) {
                    assert.equal(upstream.headers.get("x-axon-debited"), "1");
                    assert.equal((await upstream.clone().json()).error, "busy");
                }
            }
            if (lost) {
                assert.equal(upstream.status, 200, "fault must follow a successful commit");
                await upstream.arrayBuffer();
                return response.destroy();
            }
            response.statusCode = upstream.status;
            for (const name of ["content-type", "content-range", "x-axon-debited"]) {
                const value = upstream.headers.get(name);
                if (value !== null) response.setHeader(name, value);
            }
            if (scan && upstream.status === 503 && job.fault === "scan-cutoff-retry") {
                assert.equal(upstream.headers.get("x-axon-debited"), "1");
                job.scanBusy++;
            }
            if (scan && (job.fault === "scan-cutoff-exhaust" ||
                (job.fault === "scan-cutoff-retry" && scanNumber === 1))) {
                assert.equal(upstream.status, 200);
                assert.equal(upstream.headers.get("x-axon-debited"), "1");
                const bytes = Buffer.from(await upstream.arrayBuffer());
                assert.equal(bytes[0], 1, "schema frame");
                const batch = 5 + bytes.readUInt32LE(1);
                assert.equal(bytes[batch], 2, "batch frame");
                const terminal = batch + 5 + bytes.readUInt32LE(batch + 1);
                assert.equal(bytes[terminal], 3, "healthy terminal frame");
                assert.equal(bytes.length, terminal + 5 + bytes.readUInt32LE(terminal + 1));
                response.once("close", () => {
                    if (!response.writableFinished) job.cutoffs.push(performance.now() - started);
                });
                if (job.fault === "scan-cutoff-exhaust") return;
                response.write(bytes.subarray(0, terminal));
                await delay(Math.max(0, started + 110_000 - performance.now()));
                const disconnected = response.destroyed;
                job.lateCompletion.resolve(disconnected);
                if (!disconnected) response.end(bytes.subarray(terminal));
                return;
            }
            await pipeline(Readable.fromWeb(upstream.body), response);
        } catch (err) {
            if (!["ERR_STREAM_PREMATURE_CLOSE", "ECONNRESET"].includes(err.code)) job.error ??= err;
            response.destroy();
        }
    });
    try {
        target = await mf.ready;
        const ns = await mf.getDurableObjectNamespace("AUTHORITY", "authority");
        authority = ns.get(ns.idFromName("authority"));
        const tables = await mf.getR2Bucket("METADATA", "authority");
        for (const alias of names) {
            const [folder] = source[alias];
            for (const file of await readdir(join(fixtures, folder), {recursive: true})) {
                if (/\.(parquet|json|bin)$/.test(file)) {
                    await tables.put(`fixtures/${folder}/${file}`, await readFile(join(fixtures, folder, file)));
                }
            }
        }
        proxy.listen(80, "127.0.0.1");
        await once(proxy, "listening");
        const failed = [];
        for (const test of pick) {
            try {
                const {generation} = await control("overview");
                const opened = await control("open", {generation, allowance: 500_000 * pick.length});
                assert.equal(opened.ok, true, test.name);
                const admitted = await control("submit", {...owner, key: test.name, digest: "proof",
                    duration: test.duration ?? 45_000, ...(test.upload !== undefined && {limits: {upload: test.upload}})});
                assert.equal(admitted.ok, true, `${test.name} admission: ${admitted.error ?? ""}`);
                job = {...test, id: admitted.job.id, token: admitted.token, metadata: 0, scans: 0, toWorker: 0,
                    uploads: 0, busy: 0, fails: 0, publishes: 0, parts: new Map(),
                    identities: [], scanBusy: 0, cutoffs: [], lateCompletion: Promise.withResolvers(),
                    liveBody: Promise.withResolvers(), liveRetries: [],
                    release: Promise.withResolvers(), slotReady: Promise.withResolvers(), releaseSlot: Promise.withResolvers()};
                await runGuest(test, job, target, fixtures);
            } catch (error) {
                failed.push(new Error(test.name, {cause: error}));
            } finally {
                job?.release.resolve();
                job?.releaseSlot.resolve();
                if (job?.mount) {
                    execFileSync("umount", [job.mount]);
                    // This directory belongs exclusively to the isolated CI fixture.
                    await rm(join(job.mount, ".."), {recursive: true});
                }
                if (job?.id) await control("confirmStopped", {job: job.id});
            }
        }
        if (failed.length) throw new AggregateError(failed, "joined guest cases failed");
    } finally {
        proxy.closeAllConnections();
        if (proxy.listening) await new Promise(done => proxy.close(done));
        await mf.dispose();
    }

    async function runGuest(test, job, target, fixtures) {
        const started = performance.now();
        const child = spawn(process.env.AXON_GUEST_BINARY, [], {
            env: {...process.env, MALLOC_ARENA_MAX: "2", BALLISTA_GATE: "http://gate.internal",
                BALLISTA_JOB: job.id, BALLISTA_ATTEMPT: job.token, BALLISTA_SQL: test.sql,
                AXON_GUEST_TRACE_WIDE_BATCHES: test.maxShuffleBatchRows ? "1" : "0",
                BALLISTA_REMAINING_MS: String(test.duration ?? 45_000),
                BALLISTA_TABLES: JSON.stringify(Object.fromEntries(test.tables.map(alias => [alias, source[alias][1]])))},
            signal: AbortSignal.timeout((test.duration ?? 45_000) + 5000),
        });
        let stdout = "", stderr = "", peak = 0, cpuTicks;
        if (test.closedStdout) child.stdout.destroy();
        else child.stdout.setEncoding("utf8").on("data", chunk => stdout += chunk);
        child.stderr.setEncoding("utf8").on("data", chunk => stderr += chunk);
        const sample = async () => {
            try {
                const [status, stat] = await Promise.all([
                    readFile(`/proc/${child.pid}/status`, "utf8"),
                    readFile(`/proc/${child.pid}/stat`, "utf8"),
                ]);
                const match = status.match(/^VmHWM:\s+(\d+) kB/m);
                if (match) peak = Math.max(peak, Number(match[1]) * 1024);
                const fields = stat.slice(stat.lastIndexOf(")") + 2).split(" ");
                const ticks = Number(fields[11]) + Number(fields[12]);
                if (Number.isFinite(ticks)) cpuTicks = Math.max(cpuTicks ?? 0, ticks);
            } catch (err) { if (err.code !== "ENOENT" && err.code !== "ESRCH") throw err; }
        };
        const timer = setInterval(sample, 10);
        try {
            const [code] = await once(child, "close");
            clearInterval(timer);
            const guestWallMs = Math.round(performance.now() - started);
            // The last procfs sample can precede exit by a polling interval.
            const guestCpuSeconds = cpuTicks === undefined ? "unavailable" : (cpuTicks / clockTicks).toFixed(2);
            const timing = `guest_wall_ms=${guestWallMs} guest_cpu_s=${guestCpuSeconds}`;
            if (test.memorySafetyLimit) {
                console.log(`${test.name} guest_peak_rss_bytes=${peak} exit=${code} ${timing}`);
            }
            if (test.fault === "scan-cutoff-live") {
                const probe = job.bodyReached ? await job.liveProbe : undefined;
                const cutoffMs = Math.round(job.disconnectedAt - job.liveStarted);
                const resumedWriteMs = Math.round(job.wroteAgainAt - job.disconnectedAt);
                const cancelMs = Math.round(job.cancelledAt - job.wroteAgainAt);
                const slotFreeByMs = Math.round(job.retryAdmittedAt - job.wroteAgainAt);
                console.log(`${test.name} probe=${JSON.stringify(probe)} cutoff_ms=${cutoffMs} resumed_write_ms=${resumedWriteMs} cancel_after_write_ms=${cancelMs} slot_free_by_after_write_ms=${slotFreeByMs} retries=${JSON.stringify(job.liveRetries)}`);
                assert.ok(probe && probe.status === 503 && probe.error === "busy", "real Worker must still own its slot shortly before cutoff");
                assert.ok(probe.at < job.disconnectedAt);
                assert.ok(cutoffMs >= 104_000 && cutoffMs < 110_000, cutoffMs);
                assert.ok(resumedWriteMs >= 0, "Worker must write again after the guest disconnects");
                assert.equal(job.liveRetries.at(-1)?.status, 200, "real Worker stayed busy through the charged retry window");
                assert.ok(slotFreeByMs >= 0 && job.slotFreeAfterRetry, "retry must leave the real Worker slot free");
            }
            job.release.resolve();
            if (job.error) throw job.error;
            assert.ok(!stdout.includes(job.token) && !stderr.includes(job.token));
            if (test.maxShuffleBatchRows) {
                const batches = [];
                stderr = stderr.replace(/^guest_wide_shuffle_batch_rows=(\d+)\n/gm, (_, rows) => {
                    batches.push(Number(rows));
                    return "";
                });
                const rows = batches.reduce((sum, batch) => sum + batch, 0);
                const max = Math.max(0, ...batches);
                console.log(`${test.name} guest_wide_shuffle_batch_shape rows=${rows} batches=${batches.length} max_batch_rows=${max}`);
                assert.equal(rows, test.rows, "wide shuffle input must cover every result row");
                assert.ok(max <= test.maxShuffleBatchRows,
                    `wide shuffle input batch exceeds ${test.maxShuffleBatchRows} rows (observed ${max})`);
            }
            if (test.memorySafetyLimit) {
                assert.ok(peak > 0 && peak <= test.memorySafetyLimit,
                    `guest peak ${peak} exceeded the process memory safety limit ${test.memorySafetyLimit} or was not sampled`);
            }
            assert.equal(stderr.trim(), test.code ?? "",
                `guest stderr must match the expected code (scans=${job.scans}, uploads=${job.uploads}, publishes=${job.publishes})`);
            assert.equal(code, test.code ? 1 : 0);
            if (test.closedStdout) assert.equal(job.publishes, 1);
            else assert.match(stdout, /^\d+ \d+ \d+ \d+\n$/);
            const [slices, sends, fetched, ms] = stdout.trim().split(" ").map(Number);
            if (!test.closedStdout) assert.ok(sends >= job.scans, "guest undercounted scan sends");
            const {counts} = await authority.counts(job.id);
            const sent = {metadata: job.metadata, scan: job.scans, upload: job.uploads - job.busy};
            for (const kind of Object.keys(sent)) assert.ok(sent[kind] >= (counts[kind] ?? 0), `undercounted ${kind}`);
            if (![ "put-before", "put-exhaust", "put-deadline" ].includes(test.fault) && !test.code?.includes("conflict")) {
                for (const kind of Object.keys(sent)) assert.equal(sent[kind], counts[kind] ?? 0, kind);
            }
            if (test.beforeScan) assert.deepEqual([slices, sends, job.scans, job.uploads, job.publishes], [0, 0, 0, 0, 0]);
            if (test.flightLimit) {
                assert.ok(job.scans > 0, "the query must reach Flight after scanning");
                assert.equal(job.publishes, 0);
            }
            if (test.checkScanCount) {
                assert.ok(slices > 0);
                assert.deepEqual([sends, job.scans, counts.scan], [slices, slices, slices],
                    "physical join must scan exactly the reserved slices");
            }
            if (test.fault === "scan-busy") {
                assert.deepEqual([slices, sends, job.scans, counts.scan], [3, 4, 4, 4]);
                assert.ok(fetched > 0);
            }
            if (test.fault === "scan-debit") {
                assert.ok(job.debitWaitMs >= 9900, "the scan debit must finish late");
                assert.deepEqual([slices, sends, job.scans, counts.scan], [1, 1, 1, 1]);
            }
            if (test.fault === "scan-cutoff-retry") {
                assert.deepEqual([slices, sends, job.scans, counts.scan, job.scanBusy], [1, 3, 3, 3, 1]);
                assert.deepEqual(job.identities.map(id => id.task_attempt), [0, 1, 1]);
                assert.equal(job.cutoffs.length, 1);
                assert.ok(job.cutoffs[0] >= 104_000 && job.cutoffs[0] < 110_000, job.cutoffs);
                assert.equal(await job.lateCompletion.promise, true, "the original attempt must miss its terminal frame");
                console.log(`${test.name} sends=${sends} authority_scan=${counts.scan} busy=${job.scanBusy} first_cutoff_ms=${Math.round(job.cutoffs[0])}`);
            }
            if (test.fault === "scan-cutoff-live") {
                assert.ok(sends >= 2 && sends <= 4);
                assert.deepEqual([slices, job.scans, counts.scan, job.publishes], [1, sends, sends, 1]);
                assert.deepEqual(job.identities.map(id => id.task_attempt), [0, ...Array(sends - 1).fill(1)]);
            }
            if (test.fault === "scan-cutoff-exhaust") {
                assert.deepEqual([slices, sends, job.scans, counts.scan, job.uploads, job.publishes], [1, 4, 4, 4, 0, 0]);
                assert.deepEqual(job.identities.map(id => id.task_attempt), [0, 1, 2, 3]);
                assert.equal(job.cutoffs.length, 4);
                for (const ms of job.cutoffs) assert.ok(ms >= 2900 && ms < 6000, ms);
                console.log(`${test.name} cutoff_ms=${job.cutoffs.map(Math.round).join(",")} sends=${sends} debits=${counts.scan}`);
            }
            if (["put-after", "put-before"].includes(test.fault)) assert.equal(job.uploads, 2);
            if (test.fault === "put-busy") {
                assert.equal(job.busy, test.busyReplies ?? 1);
                assert.equal(job.uploads, job.busy + 1);
            }
            if (test.fault === "put-all") assert.deepEqual([job.uploads, job.publishes], [3, 0]);
            if (test.fault === "put-exhaust") assert.equal(job.uploads, 2, "retry must use its reserved upload share");
            if (["publish-after", "publish-502"].includes(test.fault)) assert.equal(job.publishes, 2);
            if (test.fault === "publish-all") assert.equal(job.publishes, 6);
            if (test.fault === "scratch") {
                assert.ok(job.uploads > 0 && job.mount);
                assert.equal(job.publishes, 0, "published before finish succeeded");
            }
            if (test.code && !job.publishes && ![ "guest_query_deadline", "guest_gate_conflict" ].includes(test.code)) assert.equal(job.fails, 1);
            else assert.equal(job.fails, 0, "fail must stay unsent after publication or a fenced attempt");
            const query = new URLSearchParams({...owner, job: job.id});
            const manifest = await (await fetch(new URL(`/test/manifest?${query}`, target))).json();
            const visible = !test.code || test.visible === true;
            assert.equal(manifest.ok, visible);
            if (!visible) assert.equal(manifest.error, "not_published");
            if (visible) {
                assert.ok(manifest.parts.length >= (test.parts ?? 1));
                if (test.maxParts) assert.ok(manifest.parts.length <= test.maxParts, "view slices must share parts");
                const saved = join(process.env.AXON_STAGE_C, `joined-${test.name}`);
                await mkdir(saved);
                for (const [index, part] of manifest.parts.entries()) {
                    assert.equal(part.number, index);
                    const reply = await fetch(new URL(`/test/read?${query}&part=${index}`, target));
                    assert.equal(reply.status, 200);
                    await pipeline(Readable.fromWeb(reply.body), createWriteStream(join(saved, `${index}.arrow`)));
                }
                assert.equal(manifest.parts.reduce((sum, part) => sum + part.size, 0), manifest.totalBytes);
                if (test.peak) {
                    console.log(`guest_upload_measured rss_bytes=${peak} result_bytes=${manifest.totalBytes} parts=${manifest.count} ${timing}`);
                    assert.ok(peak > 0 && peak <= test.peak, `guest peak ${peak} exceeded ${test.peak}`);
                    assert.equal(manifest.count, 128);
                    assert.equal(manifest.totalBytes, 1 << 30, "expected an exact GiB result");
                }
                await oracle(test, saved, fixtures);
                console.log(`${test.name} parts=${manifest.count} result_bytes=${manifest.totalBytes} peak_rss=${peak} ${timing} scan_ms=${test.closedStdout ? "unavailable" : ms}`);
            } else console.log(`${test.name} uploads=${job.uploads} publishes=${job.publishes} fail=${job.fails} exit=${test.code} scans=${job.scans} ${timing}`);
            if (!job.mount) assert.deepEqual(await readdir("/scratch"), [], "guest scratch leaked");
        } finally {
            clearInterval(timer);
        }
    }
}

async function oracle(test, saved, fixtures) {
    const name = "real_worker::guest_published_matches_native";
    const args = ["--ignored", "--exact", name];
    const binary = process.env.AXON_STAGE_C_BINARY;
    assert.match(execFileSync(binary, [...args, "--list"], {encoding: "utf8"}), new RegExp(`^${name}: test$`, "m"));
    const child = spawn(binary, [...args, "--nocapture"], {stdio: "inherit", env: {
        ...process.env, AXON_GUEST_PARTS: saved, AXON_GUEST_SQL: test.sql, AXON_GUEST_FIXTURES: fixtures,
        AXON_GUEST_ORACLE: JSON.stringify(Object.fromEntries(test.tables.map(alias => [alias, source[alias]]))),
        ...(test.dialect && {AXON_GUEST_ORACLE_DIALECT: test.dialect}),
        ...(test.viewOutput && {AXON_GUEST_VIEW_OUTPUT: test.viewOutput}),
        ...(test.rows !== undefined && {AXON_GUEST_EXPECTED_ROWS: String(test.rows)}),
        ...(test.maxBatchRows !== undefined && {AXON_GUEST_MAX_BATCH_ROWS: String(test.maxBatchRows)}),
        AXON_GUEST_SCHEMA_ONLY: test.schemaOnly ? "1" : "0", AXON_GUEST_UNORDERED: comparison(test),
    }});
    assert.equal((await once(child, "close"))[0], 0, test.name);
}
