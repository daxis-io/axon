import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readFile, rename, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { arch, platform } from "node:os";
import { join, resolve } from "node:path";
import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { promisify } from "node:util";

const IMAGE_COMMIT = "2a4ed207e8dda9abfb7bd1baead4f845daf0e358";
const IMAGE_TREE = "7f77af06551f5bf00ea91655c1d67ba8aaab3e17";
const WORKER_BASE = "5fe6578bf968dab3c9347a52228bcda043418b87";
const RECEIVER_PORT = 18081;
const FORWARDER_PORT = 18080;
const CLAIM_KEY = "count-receiver-supervised-activation";
const BIN = "/usr/local/bin/";
const SUPERVISOR = BIN + "axon-count-receiver-supervisor";
const HELPER = BIN + "axon-count-receiver-exec";
const UUID = /^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/;
const sha256 = bytes => createHash("sha256").update(bytes).digest("hex");
const run = promisify(execFile);
const command = async (file, args, options) =>
  (await run(file, args, { timeout: 85_000, maxBuffer: 1 << 20, ...options })).stdout;
const privileged = (...args) => command("sudo", ["-n", ...args]);

assert.equal(platform(), "linux");
assert.equal(arch(), "x64");
assert.equal(process.argv.length, 7, "usage: node qualify.mjs IMAGE_CHECKOUT IMAGE_RECEIPT EXPORT_EXE SCRATCH EVIDENCE");
const [imageSource, imageReceipt, exportExe, scratch, evidence] = process.argv.slice(2).map(path => resolve(path));
const record = (name, data) => writeFile(join(evidence, name), JSON.stringify(data, null, 2) + "\n");
await mkdir(evidence, { recursive: true });
const work = await mkdtemp(join(scratch, "count-owner-image-"));
const dockerConfig = join(work, "docker-config");
await mkdir(dockerConfig);
const dockerArgs = ["--config", dockerConfig, "--host", "unix:///var/run/docker.sock"];
const docker = (...args) => command("docker", [...dockerArgs, ...args]);
const git = (...args) => command("git", ["--no-replace-objects", ...args]).then(out => out.trim());
const workerPaths = ["dist-exec/crates/front-door/worker/src", "dist-exec/crates/scan-leaf-worker/package-lock.json"];
await git("merge-base", "--is-ancestor", WORKER_BASE, "HEAD");
await git("diff", "--exit-code", WORKER_BASE, "--", ...workerPaths);
assert.equal(await git("status", "--porcelain", "--", "dist-exec/qualification/count-owner-image"), "");
const source = {
  base: WORKER_BASE,
  baseTree: await git("rev-parse", WORKER_BASE + "^{tree}"),
  head: await git("rev-parse", "HEAD"),
  headTree: await git("rev-parse", "HEAD^{tree}"),
  imageCommit: await git("-C", imageSource, "rev-parse", "HEAD"),
  imageTree: await git("-C", imageSource, "rev-parse", "HEAD^{tree}"),
};
assert.equal(source.imageCommit, IMAGE_COMMIT);
assert.equal(source.imageTree, IMAGE_TREE);
await git("-C", imageSource, "diff", "--exit-code", "HEAD");
const receipt = JSON.parse(await readFile(imageReceipt, "utf8"));
assert.match(receipt.image_id, /^sha256:[0-9a-f]{64}$/);
assert.deepEqual(receipt, {
  image: "axon-count-receiver:gate-" + IMAGE_COMMIT.slice(0, 12),
  commit: IMAGE_COMMIT, tree: IMAGE_TREE, platform: "linux/amd64",
  image_id: receipt.image_id, published: false,
});
const [image] = JSON.parse(await docker("image", "inspect", receipt.image_id));
assert.equal(image.Id, receipt.image_id);
assert.equal(image.Config.Labels["org.opencontainers.image.revision"], IMAGE_COMMIT);
assert.equal(image.Os + "/" + image.Architecture, receipt.platform);
assert.equal(image.Config.User, "receiver");
// Use this run's local image config ID in a digest-shaped adapter reference.
const imagePin = "axon-count.invalid/receiver@" + image.Id;
const require = createRequire(new URL("../../crates/scan-leaf-worker/package.json", import.meta.url));
const miniflare = require("miniflare/package.json").version;
const workerd = require("workerd/package.json").version;
assert.equal(miniflare, "5.20261127.1-beta");
assert.equal(workerd, "1.20261127.1");
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");
await record("sources.json", { ...source, receipt, imagePin, miniflare, workerd });

const fixture = join(work, "guest-fixture");
const ctl = join(work, "control");
const file = name => readFile(join(fixture, name), "utf8");
await privileged("install", "-d", "-m", "0700", "-o", "10003", "-g", "10003", ctl);
assert.equal(await privileged("stat", "-c", "%a %u", ctl), "700 10003\n");
assert.equal(await privileged("ls", "-A", ctl), "");

const exportLog = await command(exportExe, ["guest_fixture_export", "--exact"], {
  env: { PATH: process.env.PATH, AXON_COUNT_RECEIVER_GUEST_EXPORT: fixture },
});
assert.match(exportLog, /1 passed; 0 failed; 0 ignored/);
const exported = await file("profile.json");
const exportedSha = (await file("profile.sha256")).trim();
assert.equal(sha256(exported), exportedSha);
// The pinned exporter uses port 0. Specialize that single field before admission and hash the result.
const profile = JSON.parse(exported);
assert.equal(profile.port, 0);
const raw = exported.replace('"port":0', '"port":' + RECEIVER_PORT);
assert.deepEqual(JSON.parse(raw), { ...profile, port: RECEIVER_PORT });
const launchId = (await file("launch.txt")).trim();
const readinessBearer = await file("bearer.txt");
assert.match(launchId, UUID);
assert.equal(profile.readiness.launch_id, launchId);
assert.match(readinessBearer, /^[0-9a-f]{64}$/);
assert.equal(sha256(readinessBearer), profile.readiness.bearer_sha256);
const receiverEnv = Object.fromEntries((await file("receiver.env")).trimEnd().split("\n").map(line => {
  const equals = line.indexOf("=");
  assert.ok(equals > 0);
  return [line.slice(0, equals), line.slice(equals + 1)];
}));
assert.equal(receiverEnv.CONTROL_LOCAL_STORE_ROOT, "/var/lib/axon-guest");
assert.equal(receiverEnv.OUTPUT_URI_PREFIX, "file:///var/lib/axon-guest/");
assert.equal(receiverEnv.ENABLE_TEST_LOCAL_STORE, "1");
const launch = { launchId, profileSha256: sha256(raw), readinessBearer, port: FORWARDER_PORT, receiverEnv };
const stopRecord = (await file("stop-record.relpath")).trim();
assert.match(stopRecord, /^(?:[a-zA-Z0-9_-]+\/)*_ops\/stop\.json$/);
const stopFile = join(fixture, stopRecord);
const controlProfile = join(ctl, "profile.json");
// Keep the delivery inputs on the host. The guest mount carries only the store and config.
for (const name of ["profile.json", "profile.sha256", "launch.txt", "bearer.txt", "receiver.env", "stop-record.relpath"]) {
  await rename(join(fixture, name), join(work, name));
}
await privileged("chown", "-R", "10003:10003", fixture);
const stopBefore = await privileged("sha256sum", stopFile);
const remaining = profile.deadline_at_ms - Date.now();
assert.ok(remaining >= 240_000 && remaining <= 600_000, "fixture must have 240..600 s of its original lifetime");
await record("fixture.json", {
  exportedSha, profileSha256: launch.profileSha256, launchId, deadlineAtMs: profile.deadline_at_ms,
  remainingMsAtSetup: remaining, receiverPort: RECEIVER_PORT, forwarderPort: FORWARDER_PORT,
  stopRecord, stopSha256: stopBefore.split(" ")[0],
});

const name = "axon-count-owner-" + randomUUID();
const operations = [];
const helpers = [];
const children = new Map();
const ownerSnapshots = [];
let outboundDenials = 0;
let adapterError;
let startAttempted = false;
let guestStopped = false;
let startLabel;
const onControl = async request => {
  const action = new URL(request.url).pathname.slice(1);
  operations.push(action);
  switch (action) {
    case "register":
      operations[operations.length - 1] = "register:" + await request.text();
      return new Response();
    case "start": {
      const options = await request.json();
      const env = { ...receiverEnv, COUNT_STAGING_ENABLED: "1" };
      const entrypoint = [SUPERVISOR, launch.profileSha256, launchId, "127.0.0.1:" + FORWARDER_PORT];
      assert.deepEqual(options, { image: imagePin, enableInternet: false, env, entrypoint, labels: options.labels });
      startLabel = options.labels["axon-launch"];
      assert.match(startLabel, UUID);
      assert.deepEqual(options.labels, { "axon-launch": startLabel });
      startAttempted = true;
      await docker("run", "-d", "--name", name, "--platform", "linux/amd64", "--pull", "never",
        "--network", "none", "--read-only", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
        "--pids-limit", "128", "--memory", "1g", "--tmpfs", "/tmp:rw,nosuid,nodev,mode=1777",
        "--mount", "type=bind,src=" + ctl + ",dst=/run/axon-count-receiver",
        "--mount", "type=bind,src=" + fixture + ",dst=/var/lib/axon-guest,readonly",
        "--label", "axon-launch=" + startLabel,
        ...Object.entries(env).flatMap(([key, value]) => ["--env", key + "=" + value]),
        "--entrypoint", options.entrypoint[0], receipt.image_id, ...options.entrypoint.slice(1));
      // Wait for the private socket in the local Docker start transport.
      await privileged("timeout", "5", "bash", "-c", 'until test -S "$1"; do sleep 0.05; done', "_", join(ctl, "control.sock"));
      return new Response();
    }
    case "inspect": {
      const [state] = JSON.parse(await docker("inspect", name));
      assert.equal(state.Image, receipt.image_id);
      assert.equal(state.State.Running, true);
      return Response.json({ image: imagePin, labels: state.Config.Labels });
    }
    case "exec": {
      const { argv, options } = await request.json();
      const kind = argv[1];
      assert.ok(kind === "profile" || kind === "readiness");
      operations[operations.length - 1] = "exec:" + kind;
      assert.deepEqual(argv, [HELPER, kind]);
      assert.deepEqual(options, { stdin: "pipe", stdout: "pipe", stderr: "ignore", pty: false });
      assert.equal(children.has(kind), false, "helper repeated");
      const exit = Promise.withResolvers();
      const child = execFile("docker", [...dockerArgs, "exec", "-i", name, ...argv], {
        encoding: "buffer", timeout: 25_000, maxBuffer: 4096,
      }, (error, stdout) => exit.resolve({ code: error ? error.code : 0, stdout }));
      children.set(kind, { child, result: exit.promise });
      return Response.json({ kind });
    }
    case "stdin/profile":
    case "stdin/readiness": {
      const kind = action.split("/")[1];
      const bytes = Buffer.from(await request.arrayBuffer());
      // Compare without embedding synthetic input bytes in assertion failures or artifacts.
      assert.ok(bytes.equals(Buffer.from(kind === "profile" ? raw : readinessBearer)), kind + " stdin bytes differ");
      const { child, result } = children.get(kind);
      const [, { code, stdout }] = await Promise.all([pipeline(Readable.from([bytes]), child.stdin), result]);
      helpers.push({ kind, bytes: bytes.length, sha256: sha256(bytes), code, stdout: stdout.toString("utf8") });
      assert.ok(Number.isInteger(code) && code >= 0 && code <= 255, kind + " did not report an observed exit status");
      return new Response(stdout, { headers: { "x-exit-code": String(code) } });
    }
    default:
      throw new Error("unexpected adapter operation " + action);
  }
};

const names = ["count-receiver-startup.js", "count-role-bootstrap.js", "count-receiver-readiness.js",
  "count-receiver-supervisor.js", "lib.js"];
const modules = [{ type: "ESModule", path: "main.js", contents: await readFile(new URL("owner.mjs", import.meta.url), "utf8") }];
for (const path of names) {
  const url = new URL("../../crates/front-door/worker/src/" + path, import.meta.url);
  modules.push({ type: "ESModule", path, contents: await readFile(url, "utf8") });
}

const runtime = () => new Miniflare(convertV4MiniflareOptions({
  host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false },
  resourcePersistencePath: join(work, "workerd"),
  workers: [{
    name: "owner", compatibilityDate: "2026-11-01", modules, bindings: { IMAGE: imagePin },
    durableObjects: { OWNER: { className: "Owner", useSQLite: true } },
    outboundService: () => {
      outboundDenials++;
      return new Response(null, { status: 403 });
    },
    serviceBindings: { DOCKER: async request => {
      try {
        return await onControl(request);
      } catch (error) {
        adapterError ??= error;
        return new Response(null, { status: 500 });
      }
    } },
  }],
}));

let mf;
let failed = false;
let cleanupError;
async function cleanup(label, fn) {
  try {
    await fn();
  } catch (error) {
    cleanupError ??= error;
    console.error(label, error.message);
  }
}
const send = async (body) => {
  const response = await mf.dispatchFetch("http://owner.test/", body === undefined ? {} : {
    method: "POST", body: JSON.stringify(body),
  });
  if (adapterError) throw adapterError;
  assert.equal(response.status, 200);
  const result = await response.json();
  if (body === undefined) ownerSnapshots.push(result);
  return result;
};
try {
  mf = runtime();
  const initial = await send();
  assert.deepEqual(initial.rows, {});
  const eligibleHandle = { image: imagePin, running: false };
  assert.deepEqual(initial.handle, eligibleHandle);
  const { bootId, claim } = await send({ launch, raw });
  assert.match(bootId ?? "", UUID, "Worker launcher did not return a boot ID");
  assert.ok(Date.now() < profile.deadline_at_ms, "original admission deadline expired");
  assert.deepEqual(operations, [
    "register:axon-count-dispatch.invalid", "register:axon-count-store-coordinator.invalid", "start",
    "inspect", "exec:profile", "inspect", "stdin/profile", "inspect",
    "exec:readiness", "inspect", "stdin/readiness", "inspect",
  ]);
  const ready = { boot_id: bootId, launch_id: launchId, ok: true, profile_sha256: launch.profileSha256,
    receiver: "127.0.0.1:" + RECEIVER_PORT, state: "ready" };
  assert.deepEqual(helpers, [
    { kind: "profile", bytes: Buffer.byteLength(raw), sha256: launch.profileSha256,
      code: 0, stdout: '{"ok":true,"state":"delivered"}\n' },
    { kind: "readiness", bytes: 64, sha256: sha256(readinessBearer), code: 0, stdout: JSON.stringify(ready) + "\n" },
  ]);

  const beforeRestart = await send();
  assert.equal(beforeRestart.instance, initial.instance);
  assert.equal(beforeRestart.handle.running, true);
  const row = {
    ownerId: beforeRestart.ownerId, ownerName: "coordinator", role: "coordinator",
    image: imagePin, launchId, profileSha256: launch.profileSha256,
  };
  assert.deepEqual(beforeRestart.rows, { [CLAIM_KEY]: row });
  assert.deepEqual(claim, [
    { operation: "read", key: CLAIM_KEY, row: null },
    { operation: "write", key: CLAIM_KEY, row },
    { operation: "commit" }, { operation: "sync" },
  ]);
  const beforeOperations = [...operations];
  await mf.dispose();
  mf = runtime();
  const afterRestart = await send();
  assert.notEqual(afterRestart.instance, beforeRestart.instance);
  assert.equal(afterRestart.ownerId, beforeRestart.ownerId);
  assert.deepEqual(afterRestart.rows, beforeRestart.rows);
  assert.deepEqual(afterRestart.handle, eligibleHandle);
  const freshId = randomUUID();
  assert.notEqual(freshId, launchId);
  const freshRaw = raw.replace(launchId, freshId);
  assert.deepEqual(JSON.parse(freshRaw), {
    ...profile, port: RECEIVER_PORT, readiness: { ...profile.readiness, launch_id: freshId },
  });
  const replayAttempts = [];
  for (const input of [
    { launch, raw },
    { launch: { ...launch, launchId: freshId, profileSha256: sha256(freshRaw) }, raw: freshRaw },
  ]) {
    assert.ok(Date.now() < profile.deadline_at_ms, "replay inputs must still be within the original admission lifetime");
    const result = await send(input);
    // Reaching the real transaction shows the launch, profile and live-handle checks passed.
    assert.deepEqual(result, { refused: true, claim: [
      { operation: "read", key: CLAIM_KEY, row }, { operation: "rollback" },
    ] });
    replayAttempts.push({ launchId: input.launch.launchId, profileSha256: input.launch.profileSha256, ...result });
  }
  assert.deepEqual(await send(), afterRestart);
  assert.deepEqual(operations, beforeOperations);
  await record("owner-restart.json", { initial, claim, beforeRestart, afterRestart, replayAttempts,
    additionalOperations: operations.length - beforeOperations.length });
  assert.ok(ownerSnapshots.every(owner => Object.values(owner.traffic).every(count => count === 0)));
  assert.equal(outboundDenials, 0, "unexpected Workerd global fetch");

  // Measure the real guest after restart without invoking either helper a second time.
  const table = await docker("exec", name, "sh", "-c", `
    for d in /proc/[0-9]*; do
      stat=$(cat "$d/stat" 2>/dev/null) || continue
      set -- \${stat##*) }
      exe=$(readlink "$d/exe" 2>/dev/null) || exe=-
      printf '%s %s %s %s\\n' "\${d#/proc/}" "$2" "$1" "$exe"
    done`);
  await writeFile(join(evidence, "processes.txt"), table);
  const rows = table.trim().split("\n").map(line => line.split(" "));
  const supervisor = rows.filter(row => row[3] === SUPERVISOR);
  assert.equal(supervisor.length, 1);
  assert.equal(supervisor[0][0], "1");
  assert.match(supervisor[0][2], /^[RSD]$/);
  // The measurement shell is launched by Docker, outside PID 1's child tree.
  const roles = rows.filter(row => row[1] === "1");
  assert.deepEqual(roles.map(row => row[3]).sort(), [BIN + "axon-count-loopback", BIN + "axon-orders-revenue"]);
  assert.ok(roles.every(row => /^[RSD]$/.test(row[2])));
  const [state] = JSON.parse(await docker("inspect", name));
  assert.equal(state.Image, receipt.image_id);
  assert.equal(state.HostConfig.NetworkMode, "none");
  assert.equal(state.HostConfig.ReadonlyRootfs, true);
  assert.deepEqual(state.HostConfig.PortBindings ?? {}, {});
  assert.deepEqual(state.NetworkSettings.Ports ?? {}, {});
  const fixtureMount = state.Mounts.find(mount => mount.Destination === "/var/lib/axon-guest");
  assert.equal(fixtureMount.Type, "bind");
  assert.equal(fixtureMount.Source, fixture);
  assert.equal(fixtureMount.RW, false);
  const net = await docker("exec", name, "cat", "/proc/net/dev");
  assert.deepEqual(net.trim().split("\n").slice(2).map(line => line.split(":")[0].trim()), ["lo"]);
  const listening = async file => (await docker("exec", name, "cat", file)).trim().split("\n").slice(1)
    .map(line => line.trim().split(/\s+/)).filter(row => row[3] === "0A").map(row => row[1]).sort();
  assert.deepEqual(await listening("/proc/net/tcp6"), []);
  assert.deepEqual(await listening("/proc/net/tcp"),
    [FORWARDER_PORT, RECEIVER_PORT].map(port => "0100007F:" + port.toString(16).toUpperCase()));
  const profileBefore = await privileged("stat", "-c", "%d:%i %s %a %u", controlProfile);
  assert.ok(profileBefore.endsWith(" " + Buffer.byteLength(raw) + " 600 10003\n"));
  assert.equal((await privileged("sha256sum", controlProfile)).split(" ")[0], launch.profileSha256);

  await docker("stop", "-t", "60", name);
  guestStopped = true;
  const [stopped] = JSON.parse(await docker("inspect", name));
  assert.equal(stopped.State.Running, false);
  assert.equal(stopped.State.ExitCode, 0);
  assert.equal(stopped.State.OOMKilled, false);
  const { stdout, stderr } = await run("docker", [...dockerArgs, "logs", name], { timeout: 10_000 });
  const logs = stdout + stderr;
  assert.ok(!logs.includes(readinessBearer) && !logs.includes('"bearer_sha256"'), "guest logs included input material");
  await writeFile(join(evidence, "container.log"), logs);
  assert.match(logs, /children stopped: forwarder signal: 15[^\n]*; receiver signal: 15/);
  await command("bash", ["-c", 'source "$1"; PRIV="sudo -n" profile_zeroed "$2" "$3"', "_",
    join(imageSource, "dist-exec/crates/orders-revenue/scripts/profile-zero-check.sh"),
    controlProfile, String(Buffer.byteLength(raw))]);
  assert.equal(await privileged("stat", "-c", "%d:%i %s %a %u", controlProfile), profileBefore);
  assert.equal(await privileged("sha256sum", stopFile), stopBefore);
  assert.equal(await privileged("ls", "-A", ctl), "control.sock\nprofile.json\n");

  await record("result.json", {
    imageId: state.Image, containerId: state.Id, startLabel, ready,
    fixtureMount: { destination: fixtureMount.Destination, writable: fixtureMount.RW },
    network: "none", publishedPorts: [], stopRecordUnchanged: true, childrenReaped: true,
    supervisorExitCode: 0, profileZeroedInPlace: true,
  });
} catch (error) {
  failed = true;
  throw error;
} finally {
  try {
    await cleanup("write transport evidence", () => record("transport.json", {
      dockerAdapter: { operations, helpers, guest: name },
      workerDenyStubs: ownerSnapshots.map(({ instance, traffic }) => ({ instance, traffic })),
      workerdOutbound: { deniedFetches: outboundDenials },
    }));
  } finally {
    try {
      await cleanup("dispose Workerd", () => mf?.dispose());
    } finally {
      if (startAttempted) {
        try {
          if (!guestStopped) await cleanup("stop guest", () => docker("stop", "-t", "60", name));
        } finally {
          await cleanup("remove guest", () => docker("rm", "-f", name));
        }
      }
    }
  }
  if (!failed && cleanupError) throw cleanupError;
}
console.log("PASS: real Workerd SQLite owner, one image boot and two exact stdin deliveries, durable restart fenced, guest reaped");
