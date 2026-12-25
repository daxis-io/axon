// A report that the observer refuses must fail the proof, whatever the fault and whenever it happens.
import assert from "node:assert/strict";
import {spawn} from "node:child_process";
import {once} from "node:events";
import {connect} from "node:net";
import {createInterface} from "node:readline";
import {after, before, test} from "node:test";
import {scanViolations} from "./evidence.mjs";

const KILLED = 1000, HEALTHY = 1500;
const empty = {starts: [], stops: [], ends: [], refused: []};
let observer, origin;

before(async () => {
    observer = spawn(process.execPath, [new URL("observer.mjs", import.meta.url).pathname, "http://127.0.0.1:9"],
        {stdio: ["pipe", "pipe", "ignore"]});
    const [port] = await once(createInterface({input: observer.stdout}), "line");
    origin = `http://127.0.0.1:${port}`;
});
after(() => observer.stdin.end());

// One request that reached the gate's side while the killed scan Worker was being replaced.
function interrupted(victim, sent = {}) {
    const send = {at: KILLED + 100, repliedAt: KILLED + 150, status: 500, run: null, unrecorded: null,
        gate: "gate-1", scan: {scan: "scan", slice: 0}, ...sent};
    return {id: "job", hit: "batch", scenario: {victim, point: "batch"}, killedAt: KILLED, healthy: HEALTHY,
        killed: victim === "authority" ? "gate-1" : "leaf-1", exits: [{at: KILLED}], sends: new Map([["send", send]])};
}

const ledger = async () => (await fetch(origin + "/ledger")).json();
const report = (path, body, job = "job") => fetch(origin + path, {method: "POST", headers: {"x-axon-proof-job": job}, body});

test("a request that no scan Worker took is excused only until the replacement answers", () => {
    assert.deepEqual(scanViolations(interrupted("leaf"), empty), []);
    assert.equal(scanViolations(interrupted("leaf", {at: HEALTHY + 1, repliedAt: HEALTHY + 2}), empty).length, 1);
});

test("a scan Worker's own mark fails the case under every fault, also before the replacement is healthy", () => {
    for (const victim of ["leaf", "authority", "guest", "stop", "contact"]) {
        for (const kind of ["start", "end"]) {
            const found = scanViolations(interrupted(victim, {unrecorded: kind}), empty);
            assert.ok(found.includes(`a scan Worker could not record the ${kind} of its scan`), `${victim} ${kind}`);
        }
    }
});

test("every kind of report that the observer refuses fails its job, even if the gate saw nothing", async () => {
    for (const path of ["/scan-start", "/stop", "/scan-end"]) {
        const seen = (await ledger()).refused.length;
        assert.equal((await report(path, '{"job":"job"')).status, 400);
        const now = await ledger();
        const refused = now.refused.slice(seen);
        assert.deepEqual(refused.map(({job, report}) => [job, report]), [["job", path.slice(1)]]);
        assert.deepEqual([now.starts, now.stops, now.ends], [[], [], []], "a refused report was kept as evidence");
        for (const victim of ["leaf", "authority", "guest", "stop", "contact"]) {
            const found = scanViolations(interrupted(victim), {...empty, refused});
            assert.equal(found.length, 1, `${victim} ${path}: ${found.join("; ")}`);
            assert.match(found[0], new RegExp(`the observer refused a ${path.slice(1)} report: unreadable`));
        }
    }
});

test("a report cut off halfway and an unknown request are kept as refusals too", async () => {
    const seen = (await ledger()).refused.length;
    const socket = connect(new URL(origin).port, "127.0.0.1");
    await once(socket, "connect");
    socket.write("POST /scan-start HTTP/1.1\r\nHost: x\r\nx-axon-proof-job: job\r\nContent-Length: 90\r\n\r\n{\"job\":");
    setTimeout(() => socket.resetAndDestroy(), 50);
    await once(socket, "close");
    assert.equal((await fetch(origin + "/health")).status, 404);
    let refused;
    for (let i = 0; i < 50 && !(refused?.length >= 2); i++) {
        await new Promise(done => setTimeout(done, 20));
        refused = (await ledger()).refused.slice(seen);
    }
    // The second names no job, so run.mjs fails the whole group on it.
    assert.deepEqual(refused.map(({job, report}) => [job ?? null, report]).sort(), [[null, "health"], ["job", "scan-start"]]);
});

test("a readable report is kept and refused by nobody", async () => {
    const seen = (await ledger()).refused.length;
    assert.equal((await report("/scan-start", '{"job":"job","send":"send","run":"run","instance":"leaf-1"}')).status, 204);
    const now = await ledger();
    assert.equal(now.refused.length, seen);
    assert.equal(now.starts.at(-1).run, "run");
});
