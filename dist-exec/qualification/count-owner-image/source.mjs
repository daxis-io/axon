import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

const BASE = "559a23a9058732d27b52dea952ee80e0747c0be8";
const root = fileURLToPath(new URL("../../..", import.meta.url));
const harness = "dist-exec/qualification/count-owner-image/";
const worker = "dist-exec/crates/front-door/worker/src/";
const runtime = "dist-exec/crates/scan-leaf-worker/";
const runtimeLock = runtime + "package-lock.json";
const modulePaths = [
  ["main.js", harness + "owner.mjs"],
  ["drain.mjs", harness + "drain.mjs"],
  ...["count-receiver-startup.js", "count-role-bootstrap.js", "count-authority-env.js",
    "count-receiver-readiness.js", "count-receiver-supervisor.js", "lib.js", "count-lifecycle.js"]
    .map(name => [name, worker + name]),
];
const inputPaths = [
  ...modulePaths.map(([, path]) => path),
  ...["qualify.mjs", "linux-guest.mjs", "source.mjs"].map(name => harness + name),
  runtime + "package.json", runtimeLock,
];

const run = promisify(execFile);
const git = async (...args) => (await run("git", ["--no-replace-objects", ...args], {
  cwd: root, encoding: "buffer", timeout: 10_000, maxBuffer: 1 << 20,
})).stdout;
const oid = async (ref) => (await git("rev-parse", ref)).toString().trim();

export async function pinOwnerSources(expectedHead) {
  const head = await oid("HEAD");
  assert.equal(head, expectedHead, "pin the exact invocation checkout");
  await git("merge-base", "--is-ancestor", BASE, head);
  const [baseTree, headTree, baseLock, inputs] = await Promise.all([
    oid(BASE + "^{tree}"),
    oid(head + "^{tree}"),
    git("cat-file", "blob", BASE + ":" + runtimeLock),
    Promise.all(inputPaths.map(async path => {
      const [contents, blob] = await Promise.all([readFile(join(root, path)), git("cat-file", "blob", head + ":" + path)]);
      assert.ok(contents.equals(blob), "qualification input differs from exact checkout: " + path);
      return [path, contents];
    })),
  ]);
  const sources = new Map(inputs);
  assert.ok(sources.get(runtimeLock).equals(baseLock), "qualification requires the original Workerd runtime lock");
  // Workerd resolves imports only among these verified modules and its built-ins.
  const modules = modulePaths.map(([path, file]) => ({ type: "ESModule", path, contents: sources.get(file).toString("utf8") }));
  const files = Object.fromEntries(inputs.map(([path, bytes]) => [path, {
    bytes: bytes.length, sha256: createHash("sha256").update(bytes).digest("hex"),
  }]));
  return { modules, lineage: { base: BASE, baseTree, head, headTree, files } };
}
