// Workerd runs the actual private launcher with a simulated Container API and synthetic inputs.
import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { test } from "node:test";

const require = createRequire(process.env.AXON_COUNT_RUNTIME_PACKAGE ??
  new URL("../../../scan-leaf-worker/package.json", import.meta.url));
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");
const sha256 = data => createHash("sha256").update(data).digest("hex");
const BEARER = "d".repeat(64);
const OTHER_BEARER = "e".repeat(64);
const RECEIVER_PORT = 41725;
const FORWARDER_PORT = 8443;

// The stand-in models the guest's startup scope fields. Real receiver admission is covered by the image suite.
function profileFor(id, fault) {
  const scope = {
    port: fault === "ephemeral-port" ? 0 : fault === "forwarder-collision" ? FORWARDER_PORT : RECEIVER_PORT,
    bearer_sha256: sha256(fault === "query-bearer" ? BEARER : "c".repeat(64)),
    readiness: { launch_id: fault === "profile-launch" ? BOOT : id, bearer_sha256: sha256(BEARER) },
    manifest_json: "é",
  };
  if (fault === "readiness-shape") scope.readiness.extra = true;
  const raw = fault === "invalid-profile" ? "{" : fault === "oversized-input" ? "x".repeat(65537) :
    " " + JSON.stringify(scope) + "\r\n";
  return { raw, sha: sha256(raw + (fault === "digest" ? "\n" : "")) };
}
const IMAGE = `registry.invalid/axon-count-receiver@sha256:${"a".repeat(64)}`;
const BOOT = "11111111-1111-4111-8111-111111111111";
const REGISTER = ["axon-count-dispatch.invalid", "axon-count-store-coordinator.invalid", "start"];
const THROUGH_WRITE = [...REGISTER, "inspect", "exec:profile", "inspect", "stdin:profile"];
const THROUGH_DELIVERY = [...THROUGH_WRITE, "inspect"];
const THROUGH_READY = [...THROUGH_DELIVERY, "exec:readiness", "inspect", "stdin:readiness"];

const OWNER = `
import { DurableObject } from "cloudflare:workers";
import {
  createCountReceiverSupervisorLauncher, createDurableCountReceiverSupervisorLauncher,
} from "./count-receiver-startup.js";
const BEARER = "${BEARER}";
const OTHER_BEARER = "${OTHER_BEARER}";
const IMAGE = "${IMAGE}";
const BOOT = "${BOOT}";
const refusedTraffic = () => { throw new Error("unexpected dispatch, storage or proxy"); };
const handler = { fetch: refusedTraffic };
const encoder = new TextEncoder();

export class Owner extends DurableObject {
  events = [];
  startedHandles = new Map();
  traffic = 0;
  instance = crypto.randomUUID();
  launcher = createCountReceiverSupervisorLauncher({
    liveHandle: () => this.live,
    budgetMs: this.env.BUDGET,
  });
  bootstrapCalls = 0;

  createDurableLauncher() {
    const owner = this;
    const storage = this.ctx.storage;
    return createDurableCountReceiverSupervisorLauncher({
      id: this.ctx.id,
      get container() { return owner.container; },
      exports: { CountEgress: handler, CountCoordinatorStoreEgress: handler },
      blockConcurrencyWhile: fn => {
        this.bootstrapCalls++;
        return this.ctx.blockConcurrencyWhile(fn);
      },
      storage: {
        kv: storage.kv,
        transactionSync: fn => storage.transactionSync(() => {
          fn();
          if (this.claimInput.fault === "claim-rollback") throw new Error("injected transaction failure");
        }),
        sync: async () => {
          const { fault, id } = this.claimInput;
          await storage.sync();
          if (fault === "claim-ack-held") await this.env.HOLD.fetch("http://hold/");
          if (fault === "claim-ack-lost") throw new Error("injected lost sync acknowledgment");
          this.acknowledged = id;
        },
      },
    }, { liveHandle: () => this.live, budgetMs: this.env.BUDGET });
  }

  handle(fault, launch, pins, raw) {
    const owner = this;
    let labels;
    let delivered;
    const sha256 = async bytes => Array.from(new Uint8Array(await crypto.subtle.digest("SHA-256", bytes)),
      byte => byte.toString(16).padStart(2, "0")).join("");
    return {
      images: { base: IMAGE },
      running: false,
      interceptOutboundHttp(host, handlerArg) {
        if (handlerArg !== handler) throw new Error("wrong intercept binding");
        owner.events.push(host);
        if (owner.env.DURABLE && owner.acknowledged !== launch.launchId) throw new Error("provider called before sync");
      },
      start(options) {
        owner.events.push("start");
        const command = ["/usr/local/bin/axon-count-receiver-supervisor", launch.profileSha256, launch.launchId,
          "127.0.0.1:${FORWARDER_PORT}"];
        const expectedEnv = { ...launch.receiverEnv, COUNT_STAGING_ENABLED: "1" };
        if (options.image !== IMAGE || options.enableInternet !== false ||
            JSON.stringify(options.entrypoint) !== JSON.stringify(command) ||
            JSON.stringify(options.env) !== JSON.stringify(expectedEnv) ||
            Object.values(options.env).some(value => value.includes(BEARER) || value.includes(raw.trim())) ||
            typeof options.labels["axon-launch"] !== "string") throw new Error("wrong start");
        labels = options.labels;
        this.running = true;
        owner.startedHandles.set(launch.launchId, this);
      },
      async inspect() {
        owner.events.push("inspect");
        return { image: fault === "image" ? "wrong image" : IMAGE, labels };
      },
      async exec(argv, options) {
        const kind = argv[1];
        owner.events.push("exec:" + kind);
        if (argv.length !== 2 || argv[0] !== "/usr/local/bin/axon-count-receiver-exec" ||
            !["profile", "readiness"].includes(kind) || options.stdin !== "pipe" ||
            options.stdout !== "pipe" || options.stderr !== "ignore" || options.pty !== false) {
          throw new Error("wrong exec");
        }
        const profile = kind === "profile";
        if (profile) {
          if (fault === "exec-held") await owner.env.HOLD.fetch("http://hold/");
          if (fault === "exec-rejected") throw new Error("provider lost launch reply");
          if (fault === "owner") owner.live = {};
          if (fault === "pin") pins.COUNT_RECEIVER_PROFILE_SHA256 = "b".repeat(64);
          if (fault === "label") labels = { "axon-launch": BOOT };
        }
        let finish;
        let body;
        const eof = new Promise(resolve => { finish = resolve; });
        const stdin = new WritableStream({
          async write(chunk) {
            owner.events.push("stdin:" + kind);
            body = chunk;
            if ((profile && fault === "write-held") || (!profile && fault === "readiness-held")) {
              await owner.env.HOLD.fetch("http://hold/");
            }
            if (profile && fault === "write-rejected") throw new Error("broken stdin");
          },
          async close() {
            const expected = encoder.encode(profile ? raw : BEARER);
            if (body?.length !== expected.length || !expected.every((byte, index) => byte === body[index])) {
              finish(false);
              throw new Error("wrong stdin bytes");
            }
            if (profile) {
              delivered = JSON.parse(new TextDecoder().decode(body));
              if (await sha256(body) !== launch.profileSha256 || delivered.readiness.launch_id !== launch.launchId) {
                finish(false);
                throw new Error("profile scope mismatch");
              }
            } else if (await sha256(body) !== delivered?.readiness.bearer_sha256) {
              finish(false);
              throw new Error("readiness scope mismatch");
            }
            finish(true);
          },
          abort() {
            if (!profile) owner.events.push("abort:readiness");
            finish(false);
          },
        });
        let line = profile ? '{"ok":true,"state":"delivered"}\\n' : JSON.stringify({
          boot_id: BOOT, launch_id: fault === "wrong-ready" ? BOOT : launch.launchId, ok: true,
          profile_sha256: launch.profileSha256,
          receiver: "127.0.0.1:" + (fault === "wrong-port" ? ${FORWARDER_PORT} : ${RECEIVER_PORT}), state: "ready",
        }) + "\\n";
        if (profile) {
          if (fault === "too-large") line = "x".repeat(4097);
          if (fault === "partial") line = line.slice(0, -1);
          if (fault === "duplicate") line = '{"ok":false,"ok":true,"state":"delivered"}\\n';
          if (fault === "refused") line = '{"error":"BAD_PROFILE","ok":false}\\n';
        }
        return {
          isPty: false, stdin,
          stdout: new ReadableStream({
            async start(controller) {
              // With a broken stdin the stand-in can still publish a success-looking stdout.
              if (profile && fault === "write-rejected" || await eof) {
                const bytes = encoder.encode(line);
                controller.enqueue(bytes.slice(0, 8));
                controller.enqueue(bytes.slice(8));
              }
              controller.close();
            },
          }),
          exitCode: (async () => {
            if (!(profile && fault === "write-rejected") && !await eof) return 1;
            if (profile && ["exit-held", "write-rejected"].includes(fault)) {
              await owner.env.HOLD.fetch("http://hold/");
            }
            if (profile && fault === "exit-rejected") throw new Error("exit lost");
            return profile && ["refused", "nonzero"].includes(fault) ? 1 : 0;
          })(),
        };
      },
      getTcpPort() { owner.traffic++; return refusedTraffic(); },
      destroy() { owner.traffic++; return refusedTraffic(); },
      stop() { owner.traffic++; return refusedTraffic(); },
    };
  }

  async fetch(request) {
    const input = await request.json();
    if (input.claim) {
      return Response.json({ instance: this.instance, ownerId: this.ctx.id.toString(),
        acknowledged: this.acknowledged ?? null, bootstrapCalls: this.bootstrapCalls,
        rows: Object.fromEntries(await this.ctx.storage.list()) });
    }
    if (input.peek) {
      return Response.json({ busy: this.active?.busy() ?? false, events: this.events, traffic: this.traffic });
    }
    if (input.swap) {
      this.live = {};
      return Response.json({});
    }
    const pins = {
      COUNT_RECEIVER_STARTUP_ENABLED: "1", COUNT_STAGING_ENABLED: "1", COUNT_RECEIVER_IMAGE: IMAGE,
      COUNT_RECEIVER_PROFILE_SHA256: input.sha,
      COUNT_COORDINATOR_CONTAINER_AUTHORITY: this.env.DURABLE ? input.ownerPin ?? this.ctx.id.name : "coordinator",
      COUNT_EXECUTOR_CONTAINER_AUTHORITY: "executor",
      COUNT_DISPATCH: { fetch: () => { this.traffic++; return refusedTraffic(); } },
      COUNT_COORDINATOR_STORE: { binding: () => { this.traffic++; return refusedTraffic(); } },
    };
    const receiverEnv = { LEAF_SHARED_SECRET: "synthetic-leaf-key", COUNT_DISPATCH_HMAC_KEY: "synthetic-dispatch-key" };
    if (input.fault === "loader-env") receiverEnv.LD_PRELOAD = "/tmp/untrusted";
    if (input.fault === "bearer-env") receiverEnv.LEAF_SHARED_SECRET = "prefix-" + BEARER;
    if (input.fault === "profile-env") receiverEnv.PRICING_CONFIG = input.raw.trim();
    const launch = {
      launchId: input.id, profileSha256: input.sha,
      readinessBearer: input.fault === "wrong-bearer" ? OTHER_BEARER : BEARER, port: ${FORWARDER_PORT},
      receiverEnv,
    };
    const container = input.overlap ? this.live : input.reuseId
      ? this.startedHandles.get(input.reuseId) : this.handle(input.fault, launch, pins, input.raw);
    const ctx = {
      container, id: { name: "coordinator" }, exports: { CountEgress: handler, CountCoordinatorStoreEgress: handler },
      blockConcurrencyWhile: fn => this.ctx.blockConcurrencyWhile(fn),
    };
    const launcher = this.env.DURABLE
      ? (input.overlap ? this.createDurableLauncher() : (this.durableLauncher ??= this.createDurableLauncher()))
      : this.launcher;
    if (!this.active?.busy()) {
      this.active = launcher;
      // The stand-in can report a stopped VM without replacing the object or issuing a provider call.
      if (input.reuseId) container.running = false;
      this.live = container;
      this.container = container;
      this.claimInput = input;
    }
    const profile = input.reuseBlob ? this.profile : (this.profile = new Blob([input.raw]));
    try {
      const bootId = this.env.DURABLE ? await launcher.start(pins, launch, profile)
        : await launcher.start(ctx, pins, launch, profile);
      return Response.json({ bootId });
    } catch {
      return Response.json({ bootId: null });
    }
  }
}
export default {
  fetch(request, env) { return env.OWNER.getByName(new URL(request.url).pathname.slice(1) || "test").fetch(request); },
};`;

async function fixture(t, budget = 5_000, durable = false) {
  assert.equal(require("miniflare/package.json").version, "5.20261127.1-beta");
  assert.equal(require("workerd/package.json").version, "1.20261127.1");
  const names = [
    "count-receiver-startup.js", "count-role-bootstrap.js", "count-authority-env.js", "count-receiver-readiness.js",
    "count-receiver-supervisor.js", "lib.js",
  ];
  const modules = await Promise.all(names.map(async path => ({
    type: "ESModule", path, contents: await readFile(new URL("../src/" + path, import.meta.url), "utf8"),
  })));
  const { promise: held, resolve: enter } = Promise.withResolvers();
  const { promise: release, resolve: settle } = Promise.withResolvers();
  const persistence = durable ? await mkdtemp(join(tmpdir(), "axon-count-activation-")) : undefined;
  const runtime = () => new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false },
    resourcePersistencePath: persistence,
    workers: [{
      name: "owner", compatibilityDate: "2026-11-01", bindings: { BUDGET: budget, DURABLE: durable },
      modules: [{ type: "ESModule", path: "main.js", contents: OWNER }, ...modules],
      durableObjects: { OWNER: { className: "Owner", useSQLite: true } },
      serviceBindings: { HOLD: async () => { enter(); await release; return new Response(); } },
    }],
  }));
  let mf = runtime();
  t.after(async () => {
    settle();
    await mf.dispose();
    if (persistence) await rm(persistence, { recursive: true, force: true });
  });
  const send = async (input, owner = "test") => (await mf.dispatchFetch("http://owner.test/" + owner, {
    method: "POST", body: JSON.stringify(input),
  })).json();
  return {
    held, settle, peek: owner => send({ peek: true }, owner), swap: () => send({ swap: true }),
    claim: owner => send({ claim: true }, owner),
    async restart() { await mf.dispose(); mf = runtime(); },
    start: (fault, { id = randomUUID(), reuseId, reuseBlob = false, owner, ownerPin, overlap } = {}) =>
      send({ fault, id, reuseId, reuseBlob, ownerPin, overlap, ...profileFor(id, fault) }, owner)
        .then(({ bootId }) => bootId),
  };
}

test("supervised Workerd startup sends exact raw bytes and accepts only the pinned ready boot", async t => {
  const f = await fixture(t);
  assert.equal(await f.start(), BOOT);
  const expected = { busy: false, events: [...THROUGH_READY, "inspect"], traffic: 0 };
  assert.deepEqual(await f.peek(), expected);
  assert.equal(await f.start(undefined, { reuseBlob: true }), null, "the same Blob cannot be sent for another launch");
  assert.deepEqual(await f.peek(), expected);
});

for (const [fault, events] of [
  ...["digest", "oversized-input", "loader-env", "bearer-env", "profile-env", "wrong-bearer", "query-bearer",
    "profile-launch", "invalid-profile", "readiness-shape", "ephemeral-port", "forwarder-collision"]
    .map(fault => [fault, []]),
  ["image", [...REGISTER, "inspect"]],
  ["owner", [...REGISTER, "inspect", "exec:profile"]],
  ["pin", [...REGISTER, "inspect", "exec:profile"]],
  ["label", [...REGISTER, "inspect", "exec:profile", "inspect"]],
  ["exec-rejected", [...REGISTER, "inspect", "exec:profile"]],
  ...["refused", "nonzero", "partial", "duplicate", "too-large", "exit-rejected"].map(fault => [fault, THROUGH_WRITE]),
  ["wrong-ready", THROUGH_READY], ["wrong-port", THROUGH_READY],
]) {
  test(`supervised Workerd startup refuses ${fault} and stops advancing`, async t => {
    const f = await fixture(t);
    const id = randomUUID();
    assert.equal(await f.start(fault, { id }), null);
    assert.deepEqual(await f.peek(), { busy: false, events, traffic: 0 });
    if (events.length) {
      assert.equal(await f.start(undefined, { id }), null, "a fresh Blob cannot reopen a burned launch");
      assert.deepEqual(await f.peek(), { busy: false, events, traffic: 0 });
    }
    if (fault === "exec-rejected") {
      assert.equal(await f.start(undefined, { reuseId: id }), null, "a stopped spent handle cannot take a new launch");
      assert.deepEqual(await f.peek(), { busy: false, events, traffic: 0 });
    }
  });
}

for (const fault of ["exec-held", "write-held", "exit-held", "write-rejected"]) {
  test(`supervised Workerd cutoff holds the fence for ${fault} until settlement`, { timeout: 8_000 }, async t => {
    const f = await fixture(t, 300);
    const id = randomUUID();
    const launch = f.start(fault, { id });
    await Promise.race([f.held, launch.then(() => assert.fail("startup settled before entering the hold"))]);
    assert.equal(await launch, null);
    const events = fault === "exec-held" ? [...REGISTER, "inspect", "exec:profile"] : THROUGH_WRITE;
    assert.deepEqual(await f.peek(), { busy: true, events, traffic: 0 });
    assert.equal(await f.start(), null);
    assert.deepEqual(await f.peek(), { busy: true, events, traffic: 0 });
    f.settle();
    for (let i = 0; i < 100 && (await f.peek()).busy; i++) await sleep(10);
    assert.deepEqual(await f.peek(), { busy: false, events, traffic: 0 });
    assert.equal(await f.start(undefined, { id }), null);
    assert.deepEqual(await f.peek(), { busy: false, events, traffic: 0 });
    assert.equal(await f.start(undefined, { reuseId: id }), null, "the stopped spent handle stays fenced");
    assert.deepEqual(await f.peek(), { busy: false, events, traffic: 0 });
    assert.equal(await f.start(), BOOT, "a new handle with a new launch may start after settlement");
  });
}

test("supervised Workerd startup aborts readiness stdin before EOF after an owner swap", { timeout: 8_000 }, async t => {
  const f = await fixture(t);
  const launch = f.start("readiness-held");
  await Promise.race([f.held, launch.then(() => assert.fail("startup settled before entering readiness stdin"))]);
  assert.deepEqual(await f.peek(), { busy: true, events: THROUGH_READY, traffic: 0 });
  await f.swap();
  f.settle();
  assert.equal(await launch, null);
  assert.deepEqual(await f.peek(), { busy: false, events: [...THROUGH_READY, "abort:readiness"], traffic: 0 });
});

const NO_EFFECTS = { busy: false, events: [], traffic: 0 };

async function assertRestartRefuses(f, id) {
  const before = await f.claim();
  assert.deepEqual(before.rows, {
    "count-receiver-supervised-activation": {
      ownerId: before.ownerId, ownerName: "test", role: "coordinator", image: IMAGE, launchId: id,
      profileSha256: profileFor(id).sha,
    },
  });
  await f.restart();
  const after = await f.claim();
  assert.notEqual(after.instance, before.instance);
  assert.equal(after.ownerId, before.ownerId);
  assert.deepEqual(after.rows, before.rows);
  assert.equal(await f.start(undefined, { id }), null);
  assert.equal(await f.start(), null);
  assert.deepEqual(await f.peek(), NO_EFFECTS);
  assert.deepEqual((await f.claim()).rows, before.rows);
}

test("durable startup waits for storage acknowledgment and admits only one launch per owner", { timeout: 10_000 }, async t => {
  const f = await fixture(t, 5_000, true);
  const id = randomUUID();
  const launch = f.start("claim-ack-held", { id });
  await Promise.race([f.held, launch.then(() => assert.fail("startup settled before storage acknowledgment"))]);
  assert.deepEqual(await f.peek(), { ...NO_EFFECTS, busy: true });
  assert.equal(await f.start(undefined, { overlap: true }), null, "another launcher on the same owner cannot claim");
  assert.deepEqual(await f.peek(), { ...NO_EFFECTS, busy: true });
  const other = "other-coordinator";
  assert.equal(await f.start(undefined, { owner: other, ownerPin: "test" }), null);
  assert.deepEqual((await f.claim(other)).rows, {});
  assert.deepEqual(await f.peek(other), NO_EFFECTS);
  assert.equal(await f.start(undefined, { owner: other, id }), BOOT, "an independently pinned owner has its own claim");
  assert.notEqual((await f.claim(other)).ownerId, (await f.claim()).ownerId);
  f.settle();
  assert.equal(await launch, BOOT);
  assert.deepEqual(await f.peek(), { busy: false, events: [...THROUGH_READY, "inspect"], traffic: 0 });
  await assertRestartRefuses(f, id);
});

test("durable startup does not dispatch before commit or after a lost storage acknowledgment", { timeout: 10_000 }, async t => {
  const f = await fixture(t, 5_000, true);
  assert.equal(await f.start("claim-rollback"), null);
  assert.deepEqual(await f.peek(), NO_EFFECTS);
  await f.restart();
  assert.deepEqual((await f.claim()).rows, {}, "the failed transaction left no durable claim");
  const id = randomUUID();
  assert.equal(await f.start("claim-ack-lost", { id }), null);
  assert.deepEqual(await f.peek(), NO_EFFECTS);
  await assertRestartRefuses(f, id);
});

for (const swap of [false, true]) {
  const reason = swap ? "an owner swap" : "the cutoff";
  test(`durable startup stops after ${reason} while the storage acknowledgment is held`, { timeout: 10_000 }, async t => {
    const f = await fixture(t, swap ? 5_000 : 750, true);
    const id = randomUUID();
    const launch = f.start("claim-ack-held", { id });
    await Promise.race([f.held, launch.then(() => assert.fail("startup settled before reaching the acknowledgment gate"))]);
    const held = await f.claim();
    assert.equal(held.acknowledged, null);
    assert.equal(held.bootstrapCalls, 0);
    assert.equal(Object.values(held.rows)[0]?.launchId, id);
    if (swap) await f.swap();
    else assert.equal(await launch, null, "the caller is refused before the acknowledgment is released");
    assert.deepEqual(await f.peek(), { ...NO_EFFECTS, busy: true });

    f.settle();
    assert.equal(await launch, null);
    let state;
    do {
      t.signal.throwIfAborted();
      state = await f.peek();
    } while (state.busy);
    assert.deepEqual(state, NO_EFFECTS);
    assert.deepEqual(await f.claim(), { ...held, acknowledged: id });
    await assertRestartRefuses(f, id);
  });
}

for (const fault of ["exec-rejected", "exec-held"]) {
  test(`durable startup refuses all activation after restart following ${fault}`, { timeout: 10_000 }, async t => {
    const f = await fixture(t, fault === "exec-held" ? 750 : 5_000, true);
    const id = randomUUID();
    const launch = f.start(fault, { id });
    if (fault === "exec-held") {
      await Promise.race([f.held, launch.then(() => assert.fail("startup settled before exec"))]);
    }
    assert.equal(await launch, null);
    assert.deepEqual(await f.peek(), {
      busy: fault === "exec-held", events: [...REGISTER, "inspect", "exec:profile"], traffic: 0,
    });
    await assertRestartRefuses(f, id);
  });
}
