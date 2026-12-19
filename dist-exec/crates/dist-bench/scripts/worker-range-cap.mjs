import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import { constants, createReadStream } from "node:fs";
import { copyFile, mkdir, readFile, realpath, stat, statfs, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { homedir, hostname } from "node:os";
import { dirname, join, relative, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "../../../..");
const workerPath = "dist-exec/crates/scan-leaf-worker";
const fixtureSha = "29f5fa0b90a83bba8e7d78d0126fce549235641cc35a5c9037d7a6241a69430b";
const bucket = "axon-range-cap-fixtures";
const reviewedBase = "e73e02a63d6a5932a87202b69bdceb6b564a8c7b";
const reviewedHead = "fdb6d7d669ef0ae4272098ac36ab6a3f69f7ba8c";
const controlCap = 16 << 20;
const exactBandCaps = [320 << 10, 448 << 10];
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

async function fileIdentity(path) {
    const hash = createHash("sha256");
    let bytes = 0;
    for await (const chunk of createReadStream(path)) {
        hash.update(chunk);
        bytes += chunk.length;
    }
    return { bytes, sha256: hash.digest("hex") };
}

async function disk(path) {
    let mountPath = path;
    for (;;) {
        try {
            const { bavail, bsize } = await statfs(mountPath);
            return { path, checked_path: mountPath, available_bytes: bavail * bsize,
                df: command(root, "df", "-Pk", mountPath) };
        } catch (error) {
            if (error.code !== "ENOENT" || mountPath === dirname(mountPath)) throw error;
            mountPath = dirname(mountPath);
        }
    }
}

export function landingMethod(parents, expected, landed) {
    if (parents.length === 2 && parents[1] === reviewedHead) {
        assert(expected && expected === landed, "PR #261 landed tree differs from Git's clean merge");
        return "merge";
    }
    if (parents.length === 1 && expected && expected === landed) return "squash";
    throw new Error("PR #261 landing must be a merge of the reviewed head or its exact squash");
}

function landedPair(tree, post) {
    git(tree, "merge-base", "--is-ancestor", post, "origin/main");
    const parents = git(tree, "show", "-s", "--format=%P", post).split(" ").filter(Boolean);
    const [pre, mergedHead] = parents;
    const landedTree = git(tree, "rev-parse", post + "^{tree}");
    // Exact blob IDs plus content distinguish a whole squash from the last commit of a rebase.
    const patch = (from, to) => git(tree, "diff", "--no-ext-diff", "--no-textconv",
        "--no-color", "--no-renames", "--binary", "--full-index", from, to);
    // Git exits nonzero on a conflicted merge, even when it emits a tree.
    const cleanTree = parents.length === 2 && mergedHead === reviewedHead
        ? git(tree, "merge-tree", "--write-tree", "--no-messages", pre, reviewedHead)
        : undefined;
    const method = parents.length === 1
        ? landingMethod(parents, patch(reviewedBase, reviewedHead), patch(pre, post))
        : landingMethod(parents, cleanTree, landedTree);
    return { pre, post, landed_tree: landedTree, landing_method: method, parents, reviewed_head: reviewedHead };
}

function rustVersions(cwd) {
    return {
        rustc: command(cwd, process.env.RUSTC || "rustc", "--version", "--verbose"),
        cargo: command(cwd, "cargo", "--version", "--verbose"),
    };
}

async function buildTools(require) {
    const tool = async (bin, ...args) => {
        const path = await realpath(command(root, "which", bin));
        return { path, version: command(root, path, ...(args.length ? args : ["--version"])),
            ...(await fileIdentity(path)) };
    };
    const workerBuild = await tool("worker-build");
    const bindgen = await tool(process.env.WASM_BINDGEN_BIN || "wasm-bindgen");
    assert.equal(workerBuild.version, "0.9.0");
    assert.equal(bindgen.version, "wasm-bindgen 0.2.130",
        "set WASM_BINDGEN_BIN to the repository's pinned wasm-bindgen executable");
    const esbuild = await tool(process.env.ESBUILD_BIN
        || require.resolve("@esbuild/" + process.platform + "-" + process.arch + "/bin/esbuild"));
    const cc = await tool(process.env.CC_wasm32_unknown_unknown || process.env.TARGET_CC
        || process.env.CC || "clang");
    const ar = await tool(process.env.AR_wasm32_unknown_unknown || process.env.TARGET_AR
        || process.env.AR || "llvm-ar");
    return { ...rustVersions(root), worker_build: workerBuild, wasm_bindgen: bindgen, esbuild, cc, ar };
}

async function cargoHomeConfig() {
    const home = resolve(process.env.CARGO_HOME || join(homedir(), ".cargo"));
    const files = [];
    for (const name of ["config", "config.toml"]) {
        const path = join(home, name);
        try {
            files.push({ path, ...await fileIdentity(path) });
        } catch (error) {
            if (error.code !== "ENOENT") throw error;
        }
    }
    return files;
}

export function compare([pre, ...before], [post, ...after]) {
    assert.deepEqual(pre, post, "fixture, snapshot, task, oracle or schedule changed between arms");
    assert.equal(pre.schema, "axon-worker-range-cap-v2");
    assert.equal(pre.target, "local_workerd_miniflare_r2");
    assert.equal(pre.fixture_sha256, fixtureSha);
    assert.equal(pre.fixture_seed, 42);
    const { caps_bytes: caps, iterations, native_oracle: oracle } = pre;
    assert.equal(caps.at(-1), controlCap);
    assert.equal(before.length, caps.length * iterations);
    assert.equal(after.length, before.length);

    const cells = before.map((old, index) => {
        const next = after[index];
        const iteration = Math.floor(index / caps.length) + 1;
        const cap = caps[index % caps.length];
        for (const attempt of [old, next]) {
            assert.equal(attempt.iteration, iteration);
            assert.equal(attempt.cap_bytes, cap);
            assert.equal(attempt.request_sha256, before[index % caps.length].request_sha256);
            assert.match(attempt.request_sha256, /^[a-f0-9]{64}$/);
            assert.equal(attempt.http_status, 200, "expected the v1 leaf-result HTTP status");
            assert.equal(attempt.read_reconciliation, "reconciled");
            assert(Number.isSafeInteger(attempt.table_get_attempts) && attempt.table_get_attempts >= 0,
                "missing TABLES GET attempt attribution");
            assert(Number.isSafeInteger(attempt.table_completed_body_bytes)
                && attempt.table_completed_body_bytes >= 0, "missing completed TABLES body bytes");
            assert.equal(attempt.table_completed_body_bytes, attempt.leaf_bytes_fetched);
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
    const unmet = [];
    for (let iteration = 1; iteration <= iterations; iteration++) {
        const row = cells.slice((iteration - 1) * caps.length, iteration * caps.length);
        const coalesced = row.at(-1);
        if (coalesced.pre.outcome !== "success" || coalesced.post.outcome !== "success"
            || coalesced.pre.table_get_attempts === 0 || coalesced.pre.table_completed_body_bytes === 0
            || coalesced.pre.table_get_attempts !== coalesced.post.table_get_attempts
            || coalesced.pre.table_completed_body_bytes !== coalesced.post.table_completed_body_bytes) {
            unmet.push({ iteration, reason: "16 MiB coalesced control did not match" });
        } else if (!row.some(cell => exactBandCaps.includes(cell.cap_bytes) && cell.avoided_refusal
            && cell.post.table_get_attempts > coalesced.post.table_get_attempts
            && cell.post.table_completed_body_bytes <= coalesced.post.table_completed_body_bytes)) {
            unmet.push({ iteration, reason: "no avoided refusal with an exact-read signature" });
        }
    }
    return { ...pre, control_cap_bytes: controlCap, exact_band_candidate_caps_bytes: exactBandCaps,
        qualification: unmet.length ? "unmet" : "matched",
        unmet, cells, avoided_refusals: cells.filter(cell => cell.avoided_refusal).length };
}

function requireRevision(tree, revision) {
    assert.equal(git(tree, "rev-parse", "HEAD"), revision);
    assert.equal(git(tree, "status", "--porcelain"), "", "expected a clean Worker source checkout");
}

async function captureArm({ tree, revision, bin, fixture, out, objects, fixtureObjectBytes,
    tools, cargoConfig, startWorkerd }) {
    requireRevision(tree, revision);
    const worker = join(tree, workerPath);
    const build = join(out, "worker");
    const versions = rustVersions(worker);
    assert.deepEqual(versions, { rustc: tools.rustc, cargo: tools.cargo });
    assert.deepEqual(await cargoHomeConfig(), cargoConfig);
    const target = JSON.parse(command(worker, "cargo",
        "shared", "metadata", "--locked", "--no-deps", "--format-version", "1"));
    const buildArgs = ["--profile", "release-worker", "--no-opt",
        "--out-dir", relative(worker, build), "--", "--locked", "--features", "local-stop"];
    const space = { cargo_target: await disk(target.target_directory), evidence: await disk(out) };
    const inputs = {
        revision, source_tree: git(tree, "rev-parse", "HEAD^{tree}"), versions,
        cargo_target_directory: target.target_directory, build_args: buildArgs, space,
        files: Object.fromEntries(await Promise.all([
            "dist-exec/Cargo.lock", "dist-exec/Cargo.toml", "rust-toolchain.toml",
            ".cargo/config.toml", "dist-exec/.cargo/config.toml", workerPath + "/package-lock.json",
        ].map(async file => [file, await fileIdentity(join(tree, file))]))),
    };
    await writeJson(join(out, "build-inputs.json"), inputs);
    console.error(space.cargo_target.df, "\n" + space.evidence.df);
    await capture(tools.worker_build.path, buildArgs, {
        cwd: worker, env: { ...process.env, CARGO_TARGET_DIR: target.target_directory,
            WASM_BINDGEN_BIN: tools.wasm_bindgen.path, ESBUILD_BIN: tools.esbuild.path,
            CC_wasm32_unknown_unknown: tools.cc.path, AR_wasm32_unknown_unknown: tools.ar.path },
    });
    requireRevision(tree, revision);
    assert.deepEqual(rustVersions(worker), versions);
    assert.deepEqual(await cargoHomeConfig(), cargoConfig);
    const modules = await Promise.all(
        [["index.js", "ESModule"], ["index_bg.wasm", "CompiledWasm"]].map(async ([file, type]) => {
            const path = join(build, file);
            return { type, path, contents: await readFile(path) };
        }));
    const hashes = Object.fromEntries(modules.map(({ path, contents }) =>
        [relative(build, path), { bytes: contents.length, sha256: sha(contents) }]));
    const stagingSpace = await disk(out);
    await writeJson(join(out, "worker.json"), { revision, loaded_modules: hashes,
        staging_space: stagingSpace });
    assert(stagingSpace.available_bytes >= fixtureObjectBytes,
        "evidence volume cannot fit one R2 payload copy after the Worker build");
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
        "--json", "state,baseRefName,mergeCommit,headRefOid"));
    assert(pr.state === "MERGED" && pr.baseRefName === "main" && pr.mergeCommit?.oid,
        "wait for Axon PR #261 to land on main before the matched run");
    assert.equal(pr.headRefOid, reviewedHead, "PR #261 head differs from the reviewed range fallback");
    const source = landedPair(postTree, pr.mergeCommit.oid);
    requireRevision(postTree, source.post);
    requireRevision(preTree, source.pre);

    const require = createRequire(join(root, workerPath, "package.json"));
    const miniflare = require("miniflare/package.json").version;
    const workerd = require("workerd");
    const wrangler = require("wrangler/package.json").version;
    assert.equal(miniflare, "5.20261127.1-beta");
    assert.equal(workerd.version, "1.20261127.1");
    assert.equal(wrangler, "4.169.1");
    const tools = await buildTools(require);
    const cargoConfig = await cargoHomeConfig();
    const { Miniflare, convertV4MiniflareOptions } = require("miniflare");
    const manifest = await readFile(join(fixture, "bench-dataset.json"));
    assert.equal(sha(manifest), fixtureSha);
    const { objects, fact } = JSON.parse(manifest);
    assert.equal(fact.config.seed, 42);
    const fixtureObjectBytes = objects.reduce((sum, object) => sum + object.bytes, 0);
    // Known payload sizes only. Cargo cache growth and R2 metadata depend on the host.
    const snapshotBytes = (await stat(bin)).size;
    const space = await disk(dirname(out));
    assert(space.available_bytes >= snapshotBytes + 2 * fixtureObjectBytes,
        "evidence volume cannot fit the executable snapshot and two R2 payload copies; choose another destination");
    await mkdir(out);
    const snapshot = join(out, "axon-dist-bench");
    await copyFile(bin, snapshot, constants.COPYFILE_EXCL | constants.COPYFILE_FICLONE);
    const benchmark = await fileIdentity(snapshot);
    assert.equal(benchmark.bytes, snapshotBytes);
    const buildEnv = Object.fromEntries(Object.entries(process.env).filter(([name]) =>
        /^(?:RUST(?:UP_TOOLCHAIN|C(?:_(?:WORKSPACE_)?WRAPPER)?|FLAGS)|CARGO_(?:ENCODED_RUSTFLAGS|TARGET_DIR|BUILD_(?:TARGET_DIR|RUSTFLAGS)|PROFILE_RELEASE(?:_WORKER)?_[A-Z_]+|TARGET_WASM32_UNKNOWN_UNKNOWN_(?:LINKER|RUSTFLAGS))|NO_MINIFY|(?:CC|AR|CFLAGS|ARFLAGS)(?:_wasm32_unknown_unknown)?|TARGET_(?:CC|AR|CFLAGS|ARFLAGS))$/.test(name)));
    await writeJson(join(out, "run.json"), {
        target: "local_workerd_miniflare_r2",
        host: { hostname: hostname(), platform: process.platform, arch: process.arch },
        tools: { ...tools, node: { version: process.version, ...(await fileIdentity(process.execPath)) },
            wrangler, miniflare, workerd: { version: workerd.version,
                ...(await fileIdentity(workerd.default)) },
            npm_lock: await fileIdentity(join(root, workerPath, "package-lock.json")) },
        inherited_build_env: buildEnv,
        cargo_home_config: cargoConfig,
        worker_cpu_us: null,
        ...source, fixture_sha256: fixtureSha, fixture_seed: fact.config.seed,
        storage: { ...space, fixture_object_bytes_per_arm: fixtureObjectBytes,
            fixture_manifest_bytes: manifest.length, executable_snapshot_bytes: snapshotBytes },
        harness_binary: benchmark,
    });
    const results = [];
    for (const [role, tree] of [["pre", preTree], ["post", postTree]]) {
        const arm = join(out, role);
        await mkdir(arm);
        const result = await captureArm({
            tree, revision: source[role], bin: snapshot, fixture, out: arm, objects, fixtureObjectBytes,
            tools, cargoConfig,
            startWorkerd: worker => new Miniflare(convertV4MiniflareOptions({
                host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false },
                resourcePersistencePath: join(arm, "workerd-state"),
                workers: [worker],
            })),
        });
        assert.equal(result[0].source.binary_sha256, benchmark.sha256);
        results.push(result);
    }
    let scorecard;
    try {
        scorecard = compare(...results);
    } catch (error) {
        await writeJson(join(out, "scorecard.json"),
            { ...source, qualification: "unmet", reason: error.message });
        throw error;
    }
    await writeJson(join(out, "scorecard.json"), { ...source, ...scorecard });
    if (scorecard.qualification !== "matched") process.exitCode = 1;
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) await main();
