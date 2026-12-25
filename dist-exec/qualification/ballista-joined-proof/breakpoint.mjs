import assert from "node:assert/strict";
import {execFileSync, spawn, spawnSync} from "node:child_process";
import {once} from "node:events";
import {readFile, readdir, writeFile} from "node:fs/promises";
import {homedir} from "node:os";
import {join} from "node:path";
import {createInterface} from "node:readline";
import {setTimeout as delay} from "node:timers/promises";

const guest = "dist-exec/ballista/scan/src";
const result = guest + "/guest/result.rs";
const points = {
    "finish-running": [guest + "/host.rs", "let outcome = (&mut self.result).await;"],
    "compaction": [result, "result_compaction::batch(&remaining)?"],
    "publish-deadline": [result, "let body = Bytes::from(serde_json::to_vec(&summary)"],
    "publish-start": [result, "let body = Bytes::from(serde_json::to_vec(&summary)"],
    "retry-committed": [result, "if attempt < 5 {"],
    "retry-uncommitted": [result, "if attempt < 5 {"],
    "cancel-joining": [result, "let _ = query.finish().await;"],
    "busy-wait": [result, "_ = sleep_until(gate.deadline.min(Instant::now() + Duration::from_secs(delay)))"],
    "before-stop": [guest + "/guest.rs", "let result = run(scratch, &mut report);", 1],
};

async function sourceLocation(point, root) {
    if (point === "compute") {
        const registry = join(process.env.CARGO_HOME ?? join(homedir(), ".cargo"), "registry", "src");
        for (const index of await readdir(registry)) {
            const source = join(registry, index, "datafusion-physical-plan-56.0.0/src/aggregates/mod.rs");
            const text = await readFile(source, "utf8").catch(() => "");
            if (!text) continue;
            const aggregate = text.indexOf("impl ExecutionPlan for AggregateExec");
            const execute = text.indexOf("fn execute(", aggregate);
            assert.ok(aggregate >= 0 && execute > aggregate);
            const body = text.indexOf(") -> Result<SendableRecordBatchStream> {", execute);
            assert.ok(body >= 0 && body - execute < 500);
            const first = text.slice(0, body).split("\n").length;
            // The compiler may keep no code for the first body line. Accept any line of this short body.
            return [source, first + 1, text.slice(0, text.indexOf("\n    }", body)).split("\n").length + 1];
        }
        throw new Error("pinned aggregate executor source is missing");
    }
    const [file, needle, advance = 0] = points[point];
    const source = join(root, file);
    const lines = (await readFile(source, "utf8")).split("\n");
    const matches = lines.flatMap((line, i) => line.includes(needle) ? [i + 1 + advance] : []);
    assert.equal(matches.length, 1, `could not identify checkpoint source for ${point}`);
    return [source, matches[0]];
}

export async function breakpoint(point, pid, folder, root, hit) {
    const [source, line, last = line] = await sourceLocation(point, root);
    // The image holds a stripped copy, so place the symbols at the address the guest runs from.
    const maps = execFileSync("sudo", ["cat", `/proc/${pid}/maps`], {encoding: "utf8", timeout: 5000});
    const base = maps.split("\n").map(text => text.trim().split(/\s+/))
        .find(([, , offset, , , path]) => Number.parseInt(offset, 16) === 0 && path === "/axon-ballista-guest");
    assert.ok(base, "guest executable is not mapped");
    const file = join(folder, `break-${pid}.gdb`);
    await writeFile(file, [
        "set pagination off",
        "set confirm off",
        "set debuginfod enabled off",
        "set auto-solib-add off",
        "set print frame-arguments none",
        `set sysroot /proc/${pid}/root`,
        "set breakpoint pending off",
        "handle all nostop noprint pass",
        `attach ${pid}`,
        `add-symbol-file ${process.env.AXON_GUEST_SYMBOLS} -o 0x${base[0].split("-")[0]}`,
        `break ${source}:${line}`,
        'printf "AXON_BREAK_ARMED\\n"',
        "continue",
        'printf "AXON_BREAK_HIT\\n"',
        "frame",
        "",
    ].join("\n"));
    const child = spawn("sudo", ["stdbuf", "-oL", "-eL", "gdb", "--quiet", "--nx", "-x", file], {
        stdio: ["pipe", "pipe", "pipe"],
    });
    const exited = once(child, "close");
    const armed = Promise.withResolvers();
    let stopped = false;
    let seen = false;
    let matched = false;
    let diagnostic = "";
    const output = createInterface({input: child.stdout});
    output.on("line", text => {
        diagnostic = (diagnostic + text + "\n").slice(-1500);
        if (text.includes("AXON_BREAK_ARMED")) armed.resolve();
        // GDB reports a real stop at breakpoint 1. The marker alone would also follow any other end of "continue".
        if (/(?:^|hit )Breakpoint 1(\.\d+)?, /.test(text)) stopped = true;
        if (text.includes("AXON_BREAK_HIT")) seen = stopped;
        const [, name, number] = /([^/ ]+):(\d+)$/.exec(text.trim()) ?? [];
        if (seen && !matched && name === source.split("/").at(-1) && Number(number) >= line && Number(number) <= last) {
            matched = true;
            hit();
        }
    });
    child.stderr.on("data", chunk => { diagnostic = (diagnostic + chunk.toString()).slice(-1500); });
    try {
        await Promise.race([
            armed.promise,
            exited.then(() => { throw new Error(`debugger exited before arming ${point}`); }),
            delay(15_000, undefined, {ref: false}).then(() => { throw new Error(`debugger did not arm ${point}`); }),
        ]);
    } catch (error) {
        child.kill();
        throw new Error(`${error.message}\n${diagnostic.trim()}`);
    }
    return {
        transcript: () => diagnostic.trim(),
        // End the debugger outright. The kernel then releases a guest that is already dying.
        async abort() {
            try { execFileSync("sudo", ["pkill", "-KILL", "-f", `[b]reak-${pid}\\.gdb`], {timeout: 5000}); }
            catch (cause) { if (cause.status !== 1) throw cause; }
            await exited;
        },
        // Release the guest and prove it, so that a frozen guest cannot pass for a fault's effect.
        async detach() {
            if (child.exitCode !== null || child.signalCode !== null) return;
            assert.ok(matched, "detach before the breakpoint was hit");
            child.stdin.end("detach\nquit\n");
            await Promise.race([exited, delay(4000, undefined, {ref: false}).then(() => {
                throw new Error("the debugger did not detach");
            })]);
            assert.match(diagnostic, /\[Inferior 1 \(process \d+\) detached\]/, "the debugger did not confirm its detach");
            const status = spawnSync("sudo", ["cat", `/proc/${pid}/status`], {encoding: "utf8", timeout: 5000}).stdout;
            if (status) assert.match(status, /^TracerPid:\s+0$/m, "the guest is still traced");
        },
    };
}
