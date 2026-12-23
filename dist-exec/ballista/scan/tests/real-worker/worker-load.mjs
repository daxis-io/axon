import assert from "node:assert/strict";
import {execFileSync} from "node:child_process";
import {readFile, writeFile} from "node:fs/promises";
import {join} from "node:path";

export const cases = ["cpu-mixed-snappy", "cpu-mixed-zstd", "cpu-dictionary", "cpu-dv1", "cpu-dv30"];

export async function workerLoad(fixtures, target, name, peakConcurrency, reset) {
    const entry = JSON.parse(await readFile(join(fixtures, name, "task.json"), "utf8"));
    const children = execFileSync("ps", ["-o", "pid=,comm=", "--ppid", String(process.pid)],
        {encoding: "utf8"}).trim().split("\n").filter(line => /\bworkerd$/.test(line));
    assert.equal(children.length, 1, "expected one isolated workerd process");
    const pid = Number(children[0].trim().split(/\s+/)[0]);
    const ticks = Number(execFileSync("getconf", ["CLK_TCK"], {encoding: "utf8"}));
    const model = (await readFile("/proc/cpuinfo", "utf8")).match(/^model name\s*:\s*(.+)$/m)?.[1];

    async function cpu() {
        const stat = await readFile(`/proc/${pid}/stat`, "utf8");
        const fields = stat.slice(stat.lastIndexOf(")") + 2).split(" ");
        return (Number(fields[11]) + Number(fields[12])) / ticks;
    }

    async function rss(field) {
        const status = await readFile(`/proc/${pid}/status`, "utf8");
        return Number(status.match(new RegExp(`^${field}:\\s+(\\d+) kB`, "m"))[1]) / 1024;
    }

    async function scan(index, parallel) {
        const identity = {job: "guest-load", stage: 0, stage_attempt: 0, task: 0, task_attempt: 0, scan: 0, slice: index};
        const response = await fetch(new URL("/v1/scan-stream", target), {
            method: "POST",
            headers: {"x-leaf-shared-secret": "test-private-leaf-canary",
                "content-type": "application/json", ...(parallel && {"x-axon-stage-c": "concurrency"})},
            body: JSON.stringify({identity, remaining_ms: 75_000, task: entry.task}),
            signal: AbortSignal.timeout(75_000),
        });
        assert.equal(response.status, 200, name);
        let have = 0, remaining = 0, tag = 0, final, wire = 0;
        const header = Buffer.alloc(5);
        let control = [];
        for await (const chunk of response.body) {
            const data = Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength);
            wire += data.length;
            let offset = 0;
            while (offset < data.length) {
                assert.equal(final, undefined);
                if (!remaining) {
                    const count = Math.min(5 - have, data.length - offset);
                    data.copy(header, have, offset, offset + count);
                    offset += count;
                    have += count;
                    if (have < 5) continue;
                    have = 0;
                    tag = header[0];
                    remaining = header.readUInt32LE(1);
                    assert.ok(remaining > 0 && remaining <= 4 << 20);
                }
                const count = Math.min(remaining, data.length - offset);
                if (tag >= 3) control.push(data.subarray(offset, offset + count));
                offset += count;
                remaining -= count;
                if (!remaining && tag >= 3) {
                    final = JSON.parse(Buffer.concat(control));
                    assert.equal(tag, 3, `${name}: ${JSON.stringify(final)}`);
                    control = [];
                }
            }
        }
        assert.equal(final.rows, entry.rows, name);
        return wire;
    }

    for (let sample = 1; sample <= 10; sample++) {
        const width = sample === 10 ? 3 : 1;
        reset("normal");
        await writeFile(`/proc/${pid}/clear_refs`, "5");
        const base = await rss("VmRSS");
        const before = await cpu();
        const wire = (await Promise.all(Array.from({length: width}, (_, i) => scan(i, width === 3))))
            .reduce((total, current) => total + current, 0);
        const elapsed = await cpu() - before;
        const high = await rss("VmHWM");
        if (width === 3) assert.equal(peakConcurrency(), 3);
        console.log(`guest_worker_load case=${name} sample=${sample} parallel=${width} cpu_s=${elapsed.toFixed(2)} rss_before_mib=${base.toFixed(1)} rss_peak_mib=${high.toFixed(1)} wire_bytes=${wire} machine=${model ?? process.arch}`);
        assert.ok(elapsed > 0 && elapsed < 15, name);
    }
}
