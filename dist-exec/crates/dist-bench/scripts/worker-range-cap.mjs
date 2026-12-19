import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { hostname } from "node:os";
import { dirname, join, relative, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "../../../..");
const workerPath = "dist-exec/crates/scan-leaf-worker";
const fixtureSha = "29f5fa0b90a83bba8e7d78d0126fce549235641cc35a5c9037d7a6241a69430b";
const bucket = "axon-range-cap-fixtures";
const sha = bytes => createHash("sha256").update(bytes).digest("hex");
const command = (cwd, bin, ...args) => execFileSync(bin, args, { cwd, encoding: "utf8" }).trim();
const git = (cwd, ...args) => command(cwd, "git", ...args);
const writeJson = (path, value) =>
    writeFile(path, JSON.stringify(value, null, 2) + "\n", { flag: "wx" });
const capture = (bin, args, options) => new Promise((done, fail) => {
    const child = spawn(bin, args, { stdio: "inherit", ...options });
    child.once("error", fail);
    child.once("exit", (code, signal) => {
        if (code === 0) done();
        else fail(new Error(bin + " exited with " + (code ?? signal)));
    });
});

export function compare([pre, ...before], [post, ...after]) {
    assert.deepEqual(pre, post, "fixture, snapshot, task, oracle or schedule changed between arms");
    assert.equal(pre.schema, "axon-worker-range-cap-v1");
    assert.equal(pre.target, "local_workerd_miniflare_r2");
    assert.equal(pre.fixture_sha256, fixtureSha);
    const { caps_bytes: caps, iterations, native_oracle: oracle } = pre;
    assert.equal(before.length, caps.length * iterations);
    assert.equal(after.length, before.length);

    const cells = before.map((old, index) => {
        const next = after[index];
        const iteration = Math.floor(index / caps.length) + 1;
        const cap = caps[index % caps.length];
        for (const attempt of [old, next]) {
            assert.equal(attempt.iteration, iteration);
            assert.equal(attempt.cap_bytes, cap);
            assert(Number.isSafeInteger(attempt.get_attempts) && attempt.get_attempts > 0,
                "missing TABLES GET attribution");
            assert(Number.isSafeInteger(attempt.get_completed_bytes) && attempt.get_completed_bytes > 0,
                "missing completed TABLES bytes");
            assert.equal(attempt.get_completed_bytes, attempt.leaf_bytes_fetched);
            if (attempt.outcome === "refusal") {
                assert.equal(attempt.leaf_error.kind, "LimitExceeded");
            } else {
                assert.equal(attempt.outcome, "success");
                assert.equal(attempt.typed_verdict, "identical");
                assert.deepEqual(attempt.typed_digest, oracle);
                assert(attempt.leaf_accounted_peak_bytes > 0 && attempt.leaf_accounted_peak_bytes <= cap);
            }
        }
        return {
            iteration, cap_bytes: cap, pre: old, post: next,
            avoided_refusal: old.outcome === "refusal" && old.leaf_error.kind === "LimitExceeded"
                && next.outcome === "success" && next.typed_verdict === "identical",
        };
    });
    for (let iteration = 1; iteration <= iterations; iteration++) {
        const row = cells.slice((iteration - 1) * caps.length, iteration * caps.length);
        const coalesced = row.at(-1);
        assert.equal(coalesced.pre.outcome, "success");
        assert.equal(coalesced.post.outcome, "success");
        assert.equal(coalesced.pre.get_attempts, coalesced.post.get_attempts);
        assert.equal(coalesced.pre.get_completed_bytes, coalesced.post.get_completed_bytes);
        assert(row.some(cell => cell.avoided_refusal
            && cell.post.get_attempts > coalesced.post.get_attempts
            && cell.post.get_completed_bytes <= coalesced.post.get_completed_bytes),
        "no avoided refusal with an exact-read signature relative to the coalesced control");
    }
    return { ...pre, cells, avoided_refusals: cells.filter(cell => cell.avoided_refusal).length };
}

function requireRevision(tree, revision) {
    assert.equal(git(tree, "rev-parse", "HEAD"), revision);
    assert.equal(git(tree, "status", "--porcelain"), "", "expected a clean Worker source checkout");
}

async function captureArm({ tree, revision, bin, fixture, out, objects, startWorkerd }) {
    requireRevision(tree, revision);
    const worker = join(tree, workerPath);
    const build = join(out, "worker");
    const target = JSON.parse(command(worker, "cargo",
        "shared", "metadata", "--locked", "--no-deps", "--format-version", "1"));
    await capture("worker-build", ["--profile", "release-worker", "--no-opt",
        "--out-dir", relative(worker, build), "--", "--locked", "--features", "local-stop"], {
        cwd: worker, env: { ...process.env, CARGO_TARGET_DIR: target.target_directory },
    });
    requireRevision(tree, revision);
    const modules = await Promise.all(
        [["index.js", "ESModule"], ["index_bg.wasm", "CompiledWasm"]].map(async ([file, type]) => {
            const path = join(build, file);
            return { type, path, contents: await readFile(path) };
        }));
    const hashes = Object.fromEntries(modules.map(({ path, contents }) =>
        [relative(build, path), sha(contents)]));
    await writeJson(join(out, "worker.json"), { revision, modules_sha256: hashes });
    const secret = randomBytes(24).toString("hex");
    const mf = startWorkerd({
        compatibilityDate: "2026-11-01",
        name: "leaf", modulesRoot: build, modules,
        outboundService: () => new Response(null, { status: 403 }),
        r2Buckets: { TABLES: bucket },
        bindings: {
            TABLE_URI_PREFIX: "s3://" + bucket + "/", SCAN_ONLY: "1", LEAF_SHARED_SECRET: secret,
            MAX_CONCURRENT_SCANS: "1", MAX_BUFFERED_BYTES: "16777216",
        },
    });
    try {
        const url = await mf.ready;
        const tables = await mf.getR2Bucket("TABLES", "leaf");
        for (const object of objects) {
            assert.match(object.key, /^(fact|dim)\/(?:_delta_log\/)?[a-zA-Z0-9_.-]+$/);
            const bytes = await readFile(join(fixture, object.key));
            assert.equal(bytes.length, object.bytes);
            assert.equal(sha(bytes), object.sha256, object.key);
            await tables.put(object.key, bytes);
        }
        await capture(bin, ["worker-range-cap", "--tables-dir", fixture, "--scratch", out,
            "--worker-url", url.href, "--receipt", join(out, "attempts.jsonl")], {
            env: { ...process.env, LEAF_SHARED_SECRET: secret },
        });
    } finally {
        await mf.dispose();
    }
    return (await readFile(join(out, "attempts.jsonl"), "utf8")).trim().split("\n").map(JSON.parse);
}

async function main() {
    assert.equal(process.argv.length, 7,
        "usage: node worker-range-cap.mjs BENCH_BINARY PRE_TREE POST_TREE FIXTURE_DIR NEW_OUTPUT_DIR");
    const [bin, preTree, postTree, fixture, out] = process.argv.slice(2).map(path => resolve(path));
    const pr = JSON.parse(command(root, "gh", "pr", "view", "261", "--repo", "daxis-io/axon",
        "--json", "state,baseRefName,mergeCommit"));
    assert(pr.state === "MERGED" && pr.baseRefName === "main" && pr.mergeCommit?.oid,
        "wait for Axon PR #261 to land on main before the matched run");
    const post = pr.mergeCommit.oid;
    requireRevision(postTree, post);
    const pre = git(postTree, "rev-parse", post + "^1");
    requireRevision(preTree, pre);

    const require = createRequire(join(root, workerPath, "package.json"));
    const miniflare = require("miniflare/package.json").version;
    const workerd = require("workerd");
    assert.equal(miniflare, "5.20261127.1-beta");
    assert.equal(workerd.version, "1.20261127.1");
    const { Miniflare, convertV4MiniflareOptions } = require("miniflare");
    const manifest = await readFile(join(fixture, "bench-dataset.json"));
    assert.equal(sha(manifest), fixtureSha);
    const { objects } = JSON.parse(manifest);
    await mkdir(out);
    await writeJson(join(out, "run.json"), {
        target: "local_workerd_miniflare_r2",
        host: { hostname: hostname(), platform: process.platform, arch: process.arch },
        tools: { node: process.version, miniflare, workerd: workerd.version,
            workerd_sha256: sha(await readFile(workerd.default)) },
        worker_cpu_us: null,
        pre, post, fixture_sha256: fixtureSha, harness_binary_sha256: sha(await readFile(bin)),
    });
    const results = [];
    for (const [role, tree, revision] of [["pre", preTree, pre], ["post", postTree, post]]) {
        const arm = join(out, role);
        await mkdir(arm);
        results.push(await captureArm({
            tree, revision, bin, fixture, out: arm, objects,
            startWorkerd: worker => new Miniflare(convertV4MiniflareOptions({
                host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false },
                workers: [worker],
            })),
        }));
    }
    await writeJson(join(out, "scorecard.json"), { pre_revision: pre, post_revision: post,
        ...compare(...results) });
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) await main();
