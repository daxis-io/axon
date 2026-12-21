import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { test } from "node:test";

const require = createRequire(new URL("../../crates/scan-leaf-worker/package.json", import.meta.url));
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");
const scope = "qualification-drain-test";
const imageId = "sha256:" + "a".repeat(64);
const image = "axon-count.invalid/receiver@" + imageId;
const stopRequest = "b".repeat(64);
const lifecycle = await readFile(new URL("../../crates/front-door/worker/src/count-lifecycle.js", import.meta.url), "utf8");
const drain = await readFile(new URL("drain.mjs", import.meta.url), "utf8");
const entry = `
import { CLAIM_KEY, LaunchDrainLifecycle } from "./drain.mjs";
export class TestOwner extends LaunchDrainLifecycle {
  async fetch(request) {
    const path = new URL(request.url).pathname.slice(1);
    const body = await request.json();
    if (path === "pin") {
      const started = this.snapshot();
      this.ctx.storage.kv.put(CLAIM_KEY, { ownerId: this.ctx.id.toString(), ownerName: this.ctx.id.name,
        role: "coordinator", image: this.env.IMAGE, launchId: body.launchId, profileSha256: body.profileSha256 });
      return Response.json(await this.pinReady(body, body.bootId, started.lifecycle, started.heldMarker));
    }
    // Fault injection only. Production storage is never exposed by the owner entrypoint.
    if (path === "lose-marker") return Response.json(this.ctx.storage.kv.delete("qualification-held"));
    return Response.json(await this[path](body));
  }

  async observe(operation, payload) {
    return (await this.env.OBSERVER.fetch("http://observer/" + operation,
      { method: "POST", body: JSON.stringify(payload) })).json();
  }
}
export default { fetch(request, env) { return env.OWNER.getByName(env.COUNT_LIFECYCLE_SCOPE).fetch(request); } };
`;
const evidence = frozen => ({
  ...frozen, exitCode: 0, running: false, oomKilled: false,
  waitReport: "children stopped: forwarder signal: 15 (SIGTERM); receiver signal: 15 (SIGTERM)",
  absent: frozen.identity.launch.processes, listenersAfter: { tcp: [], tcp6: [] },
});

async function session(t, stopObservation) {
  const boot = { launchId: randomUUID(), profileSha256: "c".repeat(64), bootId: randomUUID() };
  let calls = 0;
  const mf = new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false },
    workers: [{
      name: "test", compatibilityDate: "2026-11-01",
      modules: [["main.js", entry], ["count-lifecycle.js", lifecycle], ["drain.mjs", drain]]
        .map(([path, contents]) => ({ path, contents, type: "ESModule" })),
      bindings: { IMAGE: image, COUNT_LIFECYCLE_SCOPE: scope,
        MARKER: { root: "r2://local/fixture/", execution_id: "d".repeat(64), owner: "r-test" } },
      durableObjects: { OWNER: { className: "TestOwner", useSQLite: true } },
      serviceBindings: { OBSERVER: async request => {
        const args = await request.json();
        if (new URL(request.url).pathname === "/pin-ready") {
          assert.deepEqual(args, boot);
          return Response.json({ ready: boot, imageId, containerId: "e".repeat(64),
            startLabel: randomUUID(), startedAt: "2026-01-01T00:00:00.000Z",
            processes: ["supervisor", "forwarder", "receiver"].map((role, i) => ({
              role, pid: i + 101, startTicks: i + 1001,
            })) });
        }
        calls++;
        return Response.json(await stopObservation(args, calls));
      } },
    }],
  }));
  t.after(() => mf.dispose());
  const request = async (path, body = {}) => {
    const response = await mf.dispatchFetch("http://test/" + path, { method: "POST", body: JSON.stringify(body) });
    const raw = await response.text();
    assert.equal(response.status, 200, raw);
    return JSON.parse(raw);
  };
  assert.equal((await request("prepare")).state, "settled");
  const pin = await request("pin", boot);
  assert.equal(pin.ok, true);
  const stop = { installed: true, epoch: 1, request_id: stopRequest, seq: 1 };
  const identity = { launch: pin.ready, stop };
  assert.deepEqual(await request("drain", identity), { ok: false, error: "drain_identity" });
  assert.equal(calls, 0);
  assert.equal((await request("installStop", { epoch: 1, request_id: stopRequest })).ok, true);
  return { request, identity, calls: () => calls };
}

test("only the exact current STOP and launch can ask the observer, and the receipt is single use", async t => {
  const { request, identity, calls } = await session(t, evidence);
  const wrong = structuredClone(identity);
  wrong.launch.containerId = "f".repeat(64);
  assert.deepEqual(await request("drain", wrong), { ok: false, error: "drain_identity" });
  assert.equal(calls(), 0);
  const held = await request("snapshot");
  const result = await request("drain", identity);
  assert.equal(result.ok, true);
  assert.deepEqual(await request("snapshot"), { ...held, processDrain: result.processDrain });
  assert.deepEqual(await request("drain", identity), { ok: false, error: "drain_identity" });
  assert.equal(calls(), 1);
});

test("missing, ambiguous, live, stale and crossed observations produce no receipt", async t => {
  const faults = {
    missing: () => null,
    "one child missing": e => ({ ...e, absent: e.absent.slice(0, 2) }),
    "ambiguous child wait": e => ({ ...e, waitReport: "not reaped" }),
    "still running": e => ({ ...e, running: true }),
    "listener open": e => ({ ...e, listenersAfter: { tcp: ["0100007F:46A1"], tcp6: [] } }),
    "stale attempt": e => ({ ...e, attempt: randomUUID() }),
    "different STOP installation": e => ({ ...e, identity: { ...e.identity, stop: { ...e.identity.stop, seq: 2 } } }),
    "different launch": e => ({ ...e, identity: { ...e.identity, launch: { ...e.identity.launch, bootId: randomUUID() } } }),
  };
  const { request, identity, calls } = await session(t, (input, n) => Object.values(faults)[n - 1](evidence(input)));
  for (const name of Object.keys(faults)) {
    await t.test(name, async () => {
      assert.deepEqual(await request("drain", identity), { ok: false, error: "shutdown_unverified" });
      assert.equal((await request("snapshot")).processDrain, null);
    });
  }
  assert.equal(calls(), Object.keys(faults).length);
});

for (const change of ["superseded read", "lost frozen marker"]) {
  test("checks identity again at commit after " + change, async t => {
    const entered = Promise.withResolvers();
    const release = Promise.withResolvers();
    const { request, identity } = await session(t, async (input, n) => {
      if (n > 1) return null;
      entered.resolve();
      await release.promise;
      return evidence(input);
    });
    const first = request("drain", identity);
    try {
      await entered.promise;
      if (change === "superseded read") {
        assert.deepEqual(await request("drain", identity), { ok: false, error: "shutdown_unverified" });
      } else {
        assert.equal(await request("lose-marker"), true);
      }
    } finally {
      release.resolve();
    }
    assert.deepEqual(await first, { ok: false, error: "drain_context_changed" });
    assert.equal((await request("snapshot")).processDrain, null);
  });
}
