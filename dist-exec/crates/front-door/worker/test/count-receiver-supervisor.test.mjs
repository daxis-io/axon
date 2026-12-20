// Workerd runs the actual private launcher with a simulated Container API and synthetic inputs.
import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { setTimeout as sleep } from "node:timers/promises";
import { test } from "node:test";

const require = createRequire(process.env.AXON_COUNT_RUNTIME_PACKAGE ??
  new URL("../../../scan-leaf-worker/package.json", import.meta.url));
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");
const RAW = ' { "synthetic": "é" }\r\n';
const SHA = createHash("sha256").update(RAW).digest("hex");
const BEARER = "d".repeat(64);
const IMAGE = `registry.invalid/axon-count-receiver@sha256:${"a".repeat(64)}`;
const BOOT = "11111111-1111-4111-8111-111111111111";
const REGISTER = ["axon-count-dispatch.invalid", "axon-count-store-coordinator.invalid", "start"];
const THROUGH_WRITE = [...REGISTER, "inspect", "exec:profile", "inspect", "stdin:profile"];
const THROUGH_DELIVERY = [...THROUGH_WRITE, "inspect"];
const THROUGH_READY = [...THROUGH_DELIVERY, "exec:readiness", "inspect", "stdin:readiness"];

const OWNER = `
import { DurableObject } from "cloudflare:workers";
import { createCountReceiverSupervisorLauncher } from "./count-receiver-startup.js";
const RAW = ${JSON.stringify(RAW)};
const SHA = "${SHA}";
const BEARER = "${BEARER}";
const IMAGE = "${IMAGE}";
const BOOT = "${BOOT}";
const refusedTraffic = () => { throw new Error("unexpected dispatch, storage or proxy"); };
const handler = { fetch: refusedTraffic };
const encoder = new TextEncoder();

export class Owner extends DurableObject {
  events = [];
  traffic = 0;
  launcher = createCountReceiverSupervisorLauncher({
    liveHandle: () => this.live,
    budgetMs: this.env.BUDGET,
  });

  handle(fault, launch, pins) {
    const owner = this;
    let labels;
    return {
      images: { base: IMAGE },
      running: false,
      interceptOutboundHttp(host, handlerArg) {
        if (handlerArg !== handler) throw new Error("wrong intercept binding");
        owner.events.push(host);
      },
      start(options) {
        owner.events.push("start");
        const command = ["/usr/local/bin/axon-count-receiver-supervisor", SHA, launch.launchId, "127.0.0.1:8443"];
        if (options.image !== IMAGE || options.enableInternet !== false ||
            JSON.stringify(options.entrypoint) !== JSON.stringify(command) ||
            JSON.stringify(options.env) !== '{"COUNT_STAGING_ENABLED":"1"}' ||
            typeof options.labels["axon-launch"] !== "string") throw new Error("wrong start");
        labels = options.labels;
        this.running = true;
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
          if (fault === "pin") pins.COUNT_RECEIVER_PROFILE_SHA256 = BEARER;
          if (fault === "label") labels = { "axon-launch": BOOT };
        }
        let finish;
        let body;
        const eof = new Promise(resolve => { finish = resolve; });
        const stdin = new WritableStream({
          async write(chunk) {
            owner.events.push("stdin:" + kind);
            body = chunk;
            if (profile && fault === "write-held") await owner.env.HOLD.fetch("http://hold/");
            if (profile && fault === "write-rejected") throw new Error("broken stdin");
          },
          close() {
            const expected = encoder.encode(profile ? RAW : BEARER);
            if (body?.length !== expected.length || !expected.every((byte, index) => byte === body[index])) {
              finish(false);
              throw new Error("wrong stdin bytes");
            }
            finish(true);
          },
          abort() { finish(false); },
        });
        let line = profile ? '{"ok":true,"state":"delivered"}\\n' : JSON.stringify({
          boot_id: BOOT, launch_id: fault === "wrong-ready" ? BOOT : launch.launchId, ok: true,
          profile_sha256: SHA, receiver: "127.0.0.1:41725", state: "ready",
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
    if (input.peek) {
      return Response.json({ busy: this.launcher.busy(), events: this.events, traffic: this.traffic });
    }
    const pins = {
      COUNT_RECEIVER_STARTUP_ENABLED: "1", COUNT_STAGING_ENABLED: "1", COUNT_RECEIVER_IMAGE: IMAGE,
      COUNT_RECEIVER_PROFILE_SHA256: SHA, COUNT_COORDINATOR_CONTAINER_AUTHORITY: "coordinator",
      COUNT_EXECUTOR_CONTAINER_AUTHORITY: "executor",
      COUNT_DISPATCH: { fetch: () => { this.traffic++; return refusedTraffic(); } },
      COUNT_COORDINATOR_STORE: { binding: () => { this.traffic++; return refusedTraffic(); } },
    };
    const launch = {
      launchId: input.id, profileSha256: SHA, readinessBearer: BEARER, port: 8443,
      receiverEnv: input.fault === "loader-env" ? { LD_PRELOAD: "/tmp/untrusted" } : {},
    };
    const container = this.handle(input.fault, launch, pins);
    const ctx = {
      container, id: { name: "coordinator" }, exports: { CountEgress: handler, CountCoordinatorStoreEgress: handler },
      blockConcurrencyWhile: fn => this.ctx.blockConcurrencyWhile(fn),
    };
    if (!this.launcher.busy()) this.live = container;
    const profile = input.fault === "digest" ? new Blob([RAW + "\\n"]) :
      input.fault === "oversized-input" ? new Blob(["x".repeat(65537)]) :
      input.fresh ? new Blob([RAW]) : (this.profile ??= new Blob([RAW]));
    try {
      const bootId = await this.launcher.start(ctx, pins, launch, profile);
      return Response.json({ bootId });
    } catch {
      return Response.json({ bootId: null });
    }
  }
}
export default {
  fetch(request, env) { return env.OWNER.getByName("test").fetch(request); },
};`;

async function fixture(t, budget = 5_000) {
  assert.equal(require("miniflare/package.json").version, "5.20261127.1-beta");
  assert.equal(require("workerd/package.json").version, "1.20261127.1");
  const names = [
    "count-receiver-startup.js", "count-role-bootstrap.js", "count-receiver-readiness.js",
    "count-receiver-supervisor.js", "lib.js",
  ];
  const modules = await Promise.all(names.map(async path => ({
    type: "ESModule", path, contents: await readFile(new URL("../src/" + path, import.meta.url), "utf8"),
  })));
  const { promise: held, resolve: enter } = Promise.withResolvers();
  const { promise: release, resolve: settle } = Promise.withResolvers();
  const mf = new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false },
    workers: [{
      name: "owner", compatibilityDate: "2026-11-01", bindings: { BUDGET: budget },
      modules: [{ type: "ESModule", path: "main.js", contents: OWNER }, ...modules],
      durableObjects: { OWNER: { className: "Owner", useSQLite: true } },
      serviceBindings: { HOLD: async () => { enter(); await release; return new Response(); } },
    }],
  }));
  t.after(async () => { settle(); await mf.dispose(); });
  const send = async input => (await mf.dispatchFetch("http://owner.test/", {
    method: "POST", body: JSON.stringify(input),
  })).json();
  return {
    held, settle, peek: () => send({ peek: true }),
    start: (fault, id = randomUUID(), fresh = false) => send({ fault, id, fresh }).then(({ bootId }) => bootId),
  };
}

test("supervised Workerd startup sends exact raw bytes and accepts only the pinned ready boot", async t => {
  const f = await fixture(t);
  assert.equal(await f.start(), BOOT);
  const expected = { busy: false, events: [...THROUGH_READY, "inspect"], traffic: 0 };
  assert.deepEqual(await f.peek(), expected);
  assert.equal(await f.start(), null, "the same Blob cannot be sent for another launch");
  assert.deepEqual(await f.peek(), expected);
});

for (const [fault, events] of [
  ["digest", []], ["oversized-input", []], ["loader-env", []],
  ["image", [...REGISTER, "inspect"]],
  ["owner", [...REGISTER, "inspect", "exec:profile"]],
  ["pin", [...REGISTER, "inspect", "exec:profile"]],
  ["label", [...REGISTER, "inspect", "exec:profile", "inspect"]],
  ["exec-rejected", [...REGISTER, "inspect", "exec:profile"]],
  ...["refused", "nonzero", "partial", "duplicate", "too-large", "exit-rejected"].map(fault => [fault, THROUGH_WRITE]),
  ["wrong-ready", THROUGH_READY],
]) {
  test(`supervised Workerd startup refuses ${fault} and stops advancing`, async t => {
    const f = await fixture(t);
    const id = randomUUID();
    assert.equal(await f.start(fault, id), null);
    assert.deepEqual(await f.peek(), { busy: false, events, traffic: 0 });
    if (events.length) {
      assert.equal(await f.start(undefined, id, true), null, "a fresh Blob cannot reopen a burned launch");
      assert.deepEqual(await f.peek(), { busy: false, events, traffic: 0 });
    }
  });
}

for (const fault of ["exec-held", "write-held", "exit-held", "write-rejected"]) {
  test(`supervised Workerd cutoff holds the fence for ${fault} until settlement`, { timeout: 8_000 }, async t => {
    const f = await fixture(t, 300);
    const id = randomUUID();
    const launch = f.start(fault, id);
    await Promise.race([f.held, launch.then(() => assert.fail("startup settled before entering the hold"))]);
    assert.equal(await launch, null);
    const events = fault === "exec-held" ? [...REGISTER, "inspect", "exec:profile"] : THROUGH_WRITE;
    assert.deepEqual(await f.peek(), { busy: true, events, traffic: 0 });
    assert.equal(await f.start(), null);
    assert.deepEqual(await f.peek(), { busy: true, events, traffic: 0 });
    f.settle();
    for (let i = 0; i < 100 && (await f.peek()).busy; i++) await sleep(10);
    assert.deepEqual(await f.peek(), { busy: false, events, traffic: 0 });
    assert.equal(await f.start(undefined, id, true), null);
    assert.deepEqual(await f.peek(), { busy: false, events, traffic: 0 });
    assert.equal(await f.start(undefined, undefined, true), BOOT, "a new launch may start after settlement");
  });
}
