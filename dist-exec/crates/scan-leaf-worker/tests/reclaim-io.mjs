// What happens to a scan's own pending I/O when its slot is taken back or its time runs out, in
// real workerd. Usage: node tests/reclaim-io.mjs [BUILD_DIR [SUITE]], from the crate directory.
// The build needs `--features local-trace`, without `local-stop`.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import net from "node:net";
import { setTimeout as sleep } from "node:timers/promises";
import { SECRET, until, within, withWorker } from "./native-workerd.mjs";

const [build = "build", only] = process.argv.slice(2);
const STREAM = "/v1/scan-stream";
const GRACE_MS = 250;
const REFUSED = ["cancel_refused", "timer_clear_refused", "timer_threw", "unhandled_rejection"];
const BUSY = [503, '{"error":"busy"}'];

// A version 1 task over one Parquet file of a checked-in Delta table.
async function table(directory, file, groups, aggregate) {
    const log = await readFile(`${directory}/_delta_log/00000000000000000000.json`, "utf8");
    const { metaData } = log.trim().split("\n").map((line) => JSON.parse(line)).find((a) => a.metaData);
    const schema = JSON.parse(metaData.schemaString);
    const bytes = await readFile(`${directory}/${file}`);
    let first = 0;
    const row_groups = groups.map((num_rows, index) => {
        first += num_rows;
        return { index, first_row_index: first - num_rows, num_rows };
    });
    return { bytes, task: {
        contract_version: 1, query_id: "reclaim", task_id: file, attempt: 0,
        table: { root_uri: "s3://tables/plain/", snapshot_version: 0, column_mapping_mode: "None", reader_features: [] },
        physical_schema: schema, logical_schema: schema, physical_predicate: null,
        files: [{ path: file, size: bytes.length, modification_time: 0, num_records: first, partition_values: {},
            deletion_vector: null, transform: null, row_groups }],
        projection: schema.fields.map(({ name }) => name), residual_filter: null,
        aggregate: aggregate ? { group_by: [], aggs: [{ func: "CountStar", column: null, alias: "count" }] } : null,
        limits: { max_buffered_bytes: 16 << 20, max_groups: 100, max_output_bytes: 1 << 20, deadline_ms: 60_000 },
    } };
}
const small = await table("../scan-leaf/tests/data/table-without-dv-small",
    "part-00000-517f5d32-9c95-48e8-82b4-0229cc194867-c000.snappy.parquet", [10], true);
const grouped = await table("../scan-coordinator/tests/data/multi-rg-dv",
    "part-00000-multi-rg.snappy.parquet", [25, 25, 25, 25], false);

// A synthetic table, whose objects the Worker reads as streams. Its file is not real Parquet.
const sha256 = (bytes) => createHash("sha256").update(bytes).digest("hex");
const big = Buffer.alloc(1 << 20, 7);
const manifest = Buffer.from(JSON.stringify([
    { byte_size: big.length, path: "orders.parquet", sha256: sha256(big) },
]));
const root = `synthetic-orders-v1/${sha256(manifest)}/${"a".repeat(64)}/`;
const synthetic = structuredClone(small.task);
synthetic.table.root_uri = `s3://tables/${root}`;
Object.assign(synthetic.files[0], { path: "orders.parquet", size: big.length });

const contents = new Map([
    [`plain/${small.task.files[0].path}`, small.bytes],
    [`plain/${grouped.task.files[0].path}`, grouped.bytes],
    [`${root}_fixture.json`, manifest], [`${root}orders.parquet`, big],
]);
const objects = (key) => contents.get(key) ?? assert.fail(`no object ${key}`);
const stream = (task) => ({
    identity: { job: "reclaim", stage: 0, stage_attempt: 0, task: 0, task_attempt: 0, scan: 0, slice: 0 },
    remaining_ms: 60_000, task: { ...task, aggregate: null },
});

function client({ send, get }) {
    const events = () => get("/_test/events");
    const metrics = () => get("/v1/metrics");
    const count = (list, event, detail) =>
        list.filter((e) => e.event === event && (detail === undefined || e.detail === detail)).length;
    return {
        events, metrics, count,
        busy: async (when) => {
            const { status, body } = await within(when, send("/scan", small.task).reply);
            assert.deepEqual([status, String(body)], BUSY, when);
        },
        scanned: async (reply) => {
            const { status, body, error } = await within("a scan", reply);
            assert.equal(status, 200, error ?? String(body));
            assert.match(JSON.stringify(JSON.parse(body).outcome.Ok ?? String(body)), /[^\d]10[^\d]/);
        },
        // Every reader cancelled so far has settled, and workerd has refused nothing, ever.
        settled: async (what) => {
            await until(`${what}: cancellations settle`, async () => {
                const list = await events();
                return count(list, "cancel_called") === count(list, "cancel_settled") + count(list, "cancel_refused");
            });
            const refused = (await events()).filter(({ event }) => REFUSED.includes(event));
            assert.deepEqual(refused, [], `${what}: workerd refused a call`);
        },
    };
}

const suites = {
    // Request B takes A's slot while A's own I/O is pending.
    async reclaim() {
        const LEASE_MS = 2000;
        const kinds = {
            request_body: { start: (send) => send("/scan", small.task, { whole: false }) },
            // The second STOP call is the first one made while holding the slot.
            stop_fetch: { service: "stop", hold: { after: 1 } },
            // The STOP timeout falls due after B has dropped its future, and before the case ends.
            stop_timer: { service: "stop", hold: { after: 1 }, stopLate: 1700 },
            r2_get: { service: "r2" },
            r2_body: { service: "r2", hold: { at: "body" } },
            r2_body_stream: {
                service: "r2", hold: { after: 1, at: "body" }, start: (send) => send("/scan", synthetic),
            },
            stream_r2_get: {
                service: "r2", start: (send) => send(STREAM, stream(small.task)), answer: /deadline_exceeded/,
            },
        };
        const vars = { MAX_CONCURRENT_SCANS: "1", MAX_SCAN_LEASE_MS: LEASE_MS };
        await withWorker({ build, objects, vars }, async (worker) => {
            const { send, get, r2 } = worker;
            const { events, metrics, count, busy, scanned, settled } = client(worker);
            await scanned(send("/scan", small.task).reply);
            let admitted = 1;
            let reclaimed = 0;
            for (const [kind, spec] of Object.entries(kinds)) {
                const start = spec.start ?? ((send) => send("/scan", small.task));
                for (const connected of [true, false]) {
                    const name = `${kind} ${connected ? "connected" : "disconnected"}`;
                    await get(`/_test/late?deadline=800&stop=${spec.stopLate ?? 3_600_000}`);
                    const earlier = (await events()).length;
                    const held = spec.service && worker[spec.service].hold(spec.hold);
                    const began = Date.now();
                    const a = start(send);
                    admitted++;
                    await until(`${name}: A admitted`, async () => (await metrics()).admitted === admitted);
                    if (held) await within(`${name}: A's I/O starts`, held.pending);
                    else await sleep(50);
                    await get("/_test/on-time");
                    const own = (await events()).filter(({ event }) => event === "polled").at(-1).detail;
                    await busy(`${name}: before expiry`);
                    if (!connected) a.req.destroy();
                    await sleep(began + LEASE_MS + GRACE_MS + 100 - Date.now());
                    // After a disconnect the runtime may already have dropped A's I/O by itself.
                    const open = held ? held.open > 0 : connected;
                    const self = count(await events(), "dropped", own) > 0;
                    if (connected) assert(open && !self, `${name}: A ended before B arrived`);

                    // B takes the slot and waits on R2, so its slot stays observable.
                    const forB = r2.hold();
                    const b = send("/scan", small.task);
                    admitted++;
                    await within(`${name}: B reads R2`, Promise.race([
                        forB.pending, b.reply.then(({ status, body, error }) => {
                            throw new Error(`${name}: B answered early: ${status} ${body} ${error}`);
                        }),
                    ]));
                    const during = await events();
                    const at = (event, id) => during.findIndex((e) => e.event === event && e.detail === id);
                    assert(at("dropped", own) >= 0, `${name}: A was not dropped`);
                    assert(at("dropped", own) < at("polled", own + 1), `${name}: B began before A was dropped`);
                    const now = (await metrics()).slots_reclaimed;
                    assert.equal(now - reclaimed, self ? 0 : 1, `${name}: freed by ${self ? "A" : "B"}`);
                    reclaimed = now;
                    await busy(`${name}: B holds the slot`);

                    // A's I/O settles late, while B is still running. A still answers its client.
                    if (held) held.release();
                    else if (connected) a.finish();
                    if (connected) {
                        const { body } = await within(`${name}: A's answer`, a.reply, 1500);
                        assert.match(String(body), spec.answer ?? /^{"error":"lease_expired"}$/, name);
                    }
                    let timer = "";
                    if (spec.stopLate) {
                        const set = (await events()).slice(earlier).filter(({ event, detail }) =>
                            event === "late_timer_set" && detail.kind === "stop").map(({ detail }) => detail);
                        // A's two STOP checks: the first was answered, and the second was held.
                        assert.equal(set.length, 2, `${name}: A's STOP timers`);
                        assert(set[1].due > began + LEASE_MS + GRACE_MS + 100, `${name}: due before B arrived`);
                        await sleep(set[1].due + 400 - Date.now());
                        const fired = (await events()).filter(({ event, detail }) =>
                            event === "timer_fired" && set.some(({ id }) => id === detail.id));
                        assert.deepEqual(fired, [], `${name}: a timer outlived its future`);
                        timer = "; A's STOP timer had not fired 400 ms after it was due";
                    } else {
                        await sleep(50);
                    }
                    await busy(`${name}: B still holds the slot after A settles`);
                    const after = await events();
                    assert(!after.slice(at("dropped", own) + 1)
                        .some(({ event, detail }) => event === "polled" && detail === own), `${name}: A ran again`);
                    forB.release();
                    await scanned(b.reply);
                    await scanned(send("/scan", small.task).reply);
                    admitted++;
                    // The counters live in the WASM instance: a reset would restart them.
                    assert.equal((await metrics()).admitted, admitted, `${name}: the isolate was reset`);
                    await settled(name);
                    console.log(`${name}: slot freed by ${self ? "A itself" : "B (reclaim)"}; `
                        + `A's I/O when B arrived: ${open ? "pending" : "closed by the runtime"}${timer}`);
                    a.req.destroy();
                }
            }
            await sleep(300);
            await settled("late events");
        });
    },

    // A stream delivers batches, then a later R2 read stalls. No other request arrives.
    async later_pull() {
        const LEASE_MS = 2000;
        const vars = { MAX_CONCURRENT_SCANS: "1", MAX_SCAN_LEASE_MS: LEASE_MS };
        await withWorker({ build, objects, vars }, async ({ r2, send }) => {
            const frames = (bytes) => {
                const tags = [];
                let at = 0;
                while (at + 5 <= bytes.length && at + 5 + bytes.readUInt32LE(at + 1) <= bytes.length) {
                    tags.push(bytes[at]);
                    at += 5 + bytes.readUInt32LE(at + 1);
                }
                return { tags, rest: bytes.length - at };
            };
            const whole = await within("an unheld stream", send(STREAM, stream(grouped.task)).reply);
            const complete = frames(whole.body);
            assert.deepEqual([complete.tags.at(0), complete.tags.at(-1), complete.rest], [1, 3, 0]);
            assert(complete.tags.filter((tag) => tag === 2).length > 1, `batches: ${complete.tags}`);

            const held = r2.hold({ after: r2.requests() - 1 });
            const began = Date.now();
            const a = send(STREAM, stream(grouped.task));
            await within("the last read starts", held.pending);
            await until("a batch before the stall", () => frames(a.received()).tags.includes(2));
            const { body } = await within("the deadline frame, with the read still held", a.reply, 4000);
            const took = Date.now() - began;
            assert.equal(held.arrived, 1);
            const { tags, rest } = frames(body);
            assert.equal(rest, 0);
            assert.equal(tags.at(0), 1);
            assert(tags.slice(1, -1).length > 0 && tags.slice(1, -1).every((tag) => tag === 2), `${tags}`);
            assert.equal(tags.at(-1), 4);
            assert.equal(JSON.parse(body.subarray(body.lastIndexOf('{"identity"'))).code, "deadline_exceeded");
            assert(took >= LEASE_MS - 50 && took < LEASE_MS + 1000, `after ${took} ms`);
            held.release();
            console.log(`later_pull: ${tags.length - 2} batch(es), then one deadline_exceeded frame and EOF `
                + `after ${took} ms, before the held read was released`);
        });
    },

    // A whole valid task arrives, then the read of its body fails: it must not run.
    async aborted_upload() {
        const vars = { MAX_CONCURRENT_SCANS: "1" };
        await withWorker({ build, objects, vars }, async (worker) => {
            const { r2, send } = worker;
            const { events, metrics, count, scanned, settled } = client(worker);
            await scanned(send("/scan", small.task).reply);
            const reads = r2.requests();
            const headers = { "x-test-abort-body": "1" };
            for (const [path, body] of [["/scan", small.task], [STREAM, stream(small.task)]]) {
                const { status, body: answer } = await within(path, send(path, body, { headers }).reply);
                assert.deepEqual([status, String(answer)], [400, '{"error":"invalid_task_json"}'], path);
            }
            // The same through a native body, whose client leaves before its last byte.
            const a = send("/scan", small.task, { missing: 1 });
            await until("the native upload is admitted", async () => (await metrics()).admitted === 4);
            await sleep(100);
            a.req.destroy();
            await until("its handler ends", async () => {
                const list = await events();
                return count(list, "opened", "handler") === 4 && count(list, "closed", "handler") === 4;
            });
            assert.equal(r2.requests(), reads, "an aborted task read its table");
            await scanned(send("/scan", small.task).reply);
            await settled("aborted_upload");
            console.log("aborted_upload: 3 whole tasks with failed reads, none executed");
        });
    },

    // The client stays connected but its upload, or the R2 body the scan waits for, never ends.
    // It gets its answer, and the slot is free. What becomes of the connection is only reported.
    async unfinished() {
        const LEASE_MS = 1000;
        const WATCH_MS = 3000;
        const vars = { MAX_CONCURRENT_SCANS: "1", MAX_SCAN_LEASE_MS: LEASE_MS };
        await withWorker({ build, objects, vars }, async (worker) => {
            const { r2, send, port } = worker;
            const { scanned, settled } = client(worker);
            const onTime = (began, what) => {
                const took = Date.now() - began;
                assert(took >= LEASE_MS + GRACE_MS - 50 && took < LEASE_MS + GRACE_MS + 1000, `${what}: ${took} ms`);
                return took;
            };
            // `closed()` is when the connection ended, if it has.
            const watch = async (answered, closed) => {
                while (!closed() && Date.now() < answered + WATCH_MS) await sleep(20);
                return closed() ? `closed ${Math.max(0, closed() - answered)} ms after the answer`
                    : `still open ${WATCH_MS} ms after the answer`;
            };
            for (const [path, task, status, code] of [
                ["/scan", small.task, 503, "lease_expired"],
                [STREAM, stream(small.task), 408, "deadline_exceeded"],
            ]) {
                // A raw socket: Node's HTTP client would close the connection itself.
                const payload = JSON.stringify(task);
                const socket = net.connect({ port, host: "127.0.0.1", allowHalfOpen: true });
                let answer = "";
                let ended;
                socket.on("data", (data) => { answer += data; });
                for (const event of ["end", "close", "error"]) socket.on(event, () => { ended ??= Date.now(); });
                const began = Date.now();
                socket.write(`POST ${path} HTTP/1.1\r\nHost: leaf\r\nx-leaf-shared-secret: ${SECRET}\r\n`
                    + `Content-Length: ${payload.length}\r\n\r\n${payload.slice(0, -1)}`);
                await until(`${path}: the timeout answer`, () => answer.includes(`{"error":"${code}"}`));
                const answered = Date.now();
                const took = onTime(began, path);
                assert(answer.startsWith(`HTTP/1.1 ${status} `), answer);
                await scanned(send("/scan", small.task).reply);
                const connection = await watch(answered, () => ended);
                console.log(`unfinished upload ${path}: ${status} after ${took} ms, a replacement scan succeeded; `
                    + `upload connection ${connection}`);
                socket.destroy();
            }
            for (const [name, task, after] of [["R2 body", small.task, 0], ["streamed R2 body", synthetic, 1]]) {
                const held = r2.hold({ after, at: "body" });
                const began = Date.now();
                const a = send("/scan", task);
                await within(`${name}: starts`, held.pending);
                const { status, body } = await within(`${name}: the timeout answer`, a.reply);
                const answered = Date.now();
                const took = onTime(began, name);
                assert.deepEqual([status, String(body)], [503, '{"error":"lease_expired"}'], name);
                await scanned(send("/scan", small.task).reply);
                const connection = await watch(answered, () => held.closed);
                console.log(`unfinished ${name}: ${status} after ${took} ms, a replacement scan succeeded; `
                    + `origin connection ${connection}`);
                held.release();
            }
            await settled("unfinished");
        });
    },

    // Clients keep vanishing while 1 MiB bodies are half read. Local workerd goes on running
    // them, so their own timers free the slots.
    abandon: () => abandon(false),
    // The same, but their timers never fire: a runtime that never resumes them.
    abandon_unresumed: () => abandon(true),
};

async function abandon(unresumed) {
    const [LEASE_MS, SLOTS, ROUNDS] = [1000, 16, 10];
    const vars = { MAX_CONCURRENT_SCANS: SLOTS, MAX_SCAN_LEASE_MS: LEASE_MS };
    await withWorker({ build, objects, vars }, async (worker) => {
        const { r2, send, get } = worker;
        const { events, metrics, count, scanned, settled } = client(worker);
        if (unresumed) await get("/_test/late?stop=3600000&deadline=3600000");
        const memory = [];
        let previous;
        for (let round = 0; round < ROUNDS; round++) {
            // Each request reads its manifest, then its object.
            const manifests = r2.hold({ count: SLOTS });
            const requests = Array.from({ length: SLOTS }, () => send("/scan", synthetic));
            await within("manifest reads", manifests.pending);
            const held = r2.hold({ count: SLOTS, at: "body" });
            manifests.release();
            await within("object reads", held.pending);
            // The last round's work is gone; now its other 512 KiB halves arrive.
            previous?.release();
            previous = held;
            for (const { req } of requests) req.destroy();
            await sleep(LEASE_MS + GRACE_MS + 100);
            memory.push((await metrics()).wasm_memory_bytes);
        }
        await get("/_test/on-time");
        await Promise.all(Array.from({ length: SLOTS }, () => scanned(send("/scan", small.task).reply)));
        // The last round's late halves arrive too, and the isolate still serves.
        previous.release();
        await sleep(200);
        await scanned(send("/scan", small.task).reply);
        const total = SLOTS * ROUNDS;
        const now = await metrics();
        assert.equal(now.admitted, total + SLOTS + 1, "the isolate was reset");
        assert.equal(now.slots_reclaimed, unresumed ? total : 0);
        const name = unresumed ? "abandon_unresumed" : "abandon";
        await settled(name);
        const list = await events();
        const alive = (kind) => count(list, "opened", kind) - count(list, "closed", kind);
        const grown = memory.at(-1) - memory[1];
        console.log(`${name}: ${total} abandoned; readers alive: ${alive("reader")} of `
            + `${count(list, "opened", "reader")}; handlers never resumed: ${alive("handler")}; `
            + `WASM memory by round: ${memory.map((bytes) => (bytes / 1048576).toFixed(1)).join(" ")} MiB`);
        assert.equal(alive("reader"), 0, "stream readers outlived their work");
        // Memory grows in steps of over 1 MiB. Keeping these bodies would take 128 MiB.
        assert(grown <= 4 << 20, `WASM memory grew ${grown} bytes over ${total - 2 * SLOTS} abandoned requests`);
        // With their timers withheld, all of them stay. This is a known limit: see the README.
        assert.equal(alive("handler"), unresumed ? total : 0, "handlers never resumed");
    });
}

assert(!only || suites[only], `no suite ${only}`);
for (const [name, run] of Object.entries(suites)) {
    if (only && name !== only) continue;
    await run();
    console.log(`${name}: passed in one isolate`);
}
