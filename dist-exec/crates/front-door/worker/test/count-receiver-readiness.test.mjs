import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { test } from "node:test";

const require = createRequire(process.env.AXON_COUNT_RUNTIME_PACKAGE ??
  new URL("../../../scan-leaf-worker/package.json", import.meta.url));
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");

const target = "http://container/private/v1/count-readiness";
const launchId = "01234567-89ab-4def-8123-456789abcdef";
const otherLaunch = "11234567-89ab-4def-8123-456789abcdef";
const bootId = "21234567-89ab-4def-8123-456789abcdef";
const otherBoot = "31234567-89ab-4def-8123-456789abcdef";
const readinessBearer = "a".repeat(64);
const queryBearer = "b".repeat(64);
const otherReadinessBearer = "d".repeat(64);
// Identical parsed JSON, different raw profile bytes.
const profileSha256 = createHash("sha256").update('{"fixture":true}\n').digest("hex");
const otherProfile = createHash("sha256").update('{"fixture":true}').digest("hex");
const wire = { role: "coordinator", launch_id: launchId };
const reply = { launch: wire, boot_id: bootId, profile_sha256: profileSha256 };
const nextLaunch = {
  launchId: otherLaunch, profileSha256: otherProfile, readinessBearer: otherReadinessBearer, bootId: otherBoot,
};
const retirementCap = 16;
const capLaunches = Array.from({ length: retirementCap + 1 }, (_, index) => {
  const launchId = `${index.toString(16).padStart(8, "0")}-cafe-4def-8123-456789abcdef`;
  return {
    launchId,
    profileSha256: createHash("sha256").update(launchId).digest("hex"),
    readinessBearer: createHash("sha256").update("test-bearer:" + launchId).digest("hex"),
    bootId: otherBoot,
  };
});

const receiver = `
import { readLimited } from "./lib.js";
const wire = ${JSON.stringify(wire)};
const boot = ${JSON.stringify(reply)};
const auth = "Bearer " + ${JSON.stringify(readinessBearer)};
export default {
  async fetch(request, env) {
    const data = {
      url: request.url,
      method: request.method,
      body: await readLimited(request, 256),
      authorization: request.headers.get("authorization"),
      contentType: request.headers.get("content-type"),
      forwarded: ["cookie", "x-role", "x-query-bearer", "x-axon-coordinator-secret",
        "x-axon-count-profile-sha256"].map(name => request.headers.get(name)),
    };
    const control = await env.OBSERVE.fetch("http://observe/", {
      method: "POST", body: JSON.stringify(data),
    });
    const mode = await control.json();
    const launch = typeof mode === "object" ? mode : null;
    if (data.method !== "POST" || data.url !== ${JSON.stringify(target)}) return new Response(null, { status: 404 });
    const expectedWire = launch ? { ...wire, launch_id: launch.launchId } : wire;
    const expectedAuth = launch ? "Bearer " + launch.readinessBearer : auth;
    if (data.authorization !== expectedAuth) return new Response(null, { status: 403 });
    if (data.body !== JSON.stringify(expectedWire)) return new Response(null, { status: 403 });

    const headers = { "content-type": "application/json", "cache-control": "no-store" };
    const json = value => new Response(JSON.stringify(value), { headers });
    const valid = JSON.stringify(boot);
    if (launch) {
      if (launch.refuse) return new Response(null, { status: 403 });
      return json({ launch: expectedWire, boot_id: launch.bootId, profile_sha256: launch.profileSha256 });
    }
    switch (mode) {
      case "redirect":
        return new Response(null, { status: 307, headers: { location: "http://container/private/v1/authorized-count" } });
      case "cross-launch": return json({ ...boot, launch: { ...wire, launch_id: ${JSON.stringify(otherLaunch)} } });
      case "cross-boot": return json({ ...boot, boot_id: ${JSON.stringify(otherBoot)} });
      case "cross-profile": return json({ ...boot, profile_sha256: ${JSON.stringify(otherProfile)} });
      case "other-role": return json({ ...boot, launch: { ...wire, role: "executor" } });
      case "extra-launch-field": return json({ ...boot, launch: { ...wire, extra: true } });
      case "extra-field": return json({ ...boot, extra: true });
      case "missing-field": return json({ launch: wire, boot_id: boot.boot_id });
      case "null-launch": return json({ ...boot, launch: null });
      case "array": return json([boot]);
      case "invalid-boot": return json({ ...boot, boot_id: boot.boot_id.toUpperCase() });
      case "wrong-uuid-version": return json({ ...boot, boot_id: boot.boot_id.replace("-4def", "-1def") });
      case "wrong-uuid-variant": return json({ ...boot, boot_id: boot.boot_id.replace("-8123", "-0123") });
      case "wrong-status": return new Response(valid, { status: 201, headers });
      case "wrong-type": return new Response(valid, { headers: { ...headers, "content-type": "text/plain" } });
      case "cacheable": return new Response(valid, { headers: { ...headers, "cache-control": "max-age=60" } });
      case "truncated": return new Response(valid.slice(0, -1), { headers });
      case "invalid-utf8": {
        const bytes = new TextEncoder().encode(valid);
        bytes[bytes.indexOf(0x32)] = 0xff;
        return new Response(bytes, { headers });
      }
      case "oversize": return new Response(valid.padEnd(257), { headers });
      case "streamed-oversize":
      case "slow-body": {
        let timer;
        const body = new ReadableStream({
          start(controller) {
            controller.enqueue(new TextEncoder().encode(valid));
            if (mode === "streamed-oversize") {
              controller.enqueue(new TextEncoder().encode(" ".repeat(256)));
              controller.close();
            } else {
              timer = setTimeout(() => controller.close(), 5_000);
            }
          },
          cancel() { clearTimeout(timer); },
        });
        return new Response(body, { headers });
      }
      default: return json(boot);
    }
  },
};
`;

const harness = `
import { createCountReceiverReadinessVerifier } from "./count-receiver-readiness.js";
export default {
  async fetch(request, env) {
    const scenario = new URL(request.url).pathname.slice(1);
    let current;
    let release;
    let nested;
    let sent = 0;
    let observations = 0;
    const responseReady = Promise.withResolvers();
    // Arm before the verifier's timeout so this valid reply can be queued at its monotonic cutoff.
    const atCutoff = scenario === "at-cutoff" ? scheduler.wait(2_000) : undefined;
    const port = { async fetch(url, init) {
      sent++;
      if (init.redirect !== "manual") throw new Error("redirects must be disabled");
      if (scenario === "late" && sent === 1) {
        // Simulate a Fetcher that ignores abort, with a real valid reply held until the test releases it.
        const held = new Promise(resolve => { release = resolve; });
        const response = await env.PROCESS.fetch(url, { ...init, signal: undefined });
        responseReady.resolve();
        await held;
        return response;
      }
      const response = await env.PROCESS.fetch(url, init);
      if (atCutoff) await atCutoff;
      if (scenario === "superseded") current = null;
      if (scenario === "length-mismatch") {
        const bytes = await response.arrayBuffer();
        const headers = new Headers(response.headers);
        headers.set("content-length", String(bytes.byteLength + 1));
        return new Response(bytes, { headers });
      }
      return response;
    } };
    let bearer = ${JSON.stringify(readinessBearer)};
    if (scenario === "missing-auth") bearer = undefined;
    if (scenario === "wrong-auth") bearer = "c".repeat(64);
    if (scenario === "query-auth") bearer = ${JSON.stringify(queryBearer)};
    const bind = ({ launchId, profileSha256, readinessBearer }) =>
      Object.freeze({ launchId, profileSha256, readinessBearer, port });
    let claim = bind({
      launchId: scenario === "wrong-launch" ? ${JSON.stringify(otherLaunch)} : ${JSON.stringify(launchId)},
      profileSha256: scenario === "wrong-profile" ? ${JSON.stringify(otherProfile)} : ${JSON.stringify(profileSha256)},
      readinessBearer: bearer,
    });
    current = scenario === "stale-before-io" ? null : claim;
    const observe = () => {
      if (scenario === "swap-at-accept" && ++observations === 3) current = null;
      if (scenario === "reenter" && !nested) nested = verify(claim);
      return current;
    };
    const verify = createCountReceiverReadinessVerifier(observe);
    const run = (expected) => verify(claim, expected);
    const acceptedBoot = ${JSON.stringify(bootId)};
    const start = performance.now();
    if (scenario === "late") {
      const first = run();
      const busy = await run();
      const timedOut = await first;
      const elapsed = performance.now() - start;
      const stillBusy = await run();
      await responseReady.promise;
      release();
      // Yield so the old operation drains. A fresh observation is required for success.
      await scheduler.wait(0);
      return Response.json({ results: [busy, timedOut, stillBusy, await run(acceptedBoot)], sent, elapsed });
    }
    if (scenario === "replacement") {
      const first = await run();
      current = claim = Object.freeze({ ...claim });
      return Response.json({
        results: [first, await run(), await run(acceptedBoot), await run(acceptedBoot)],
        sent,
      });
    }
    if (scenario === "retired-success" || scenario === "retired-refusal" || scenario === "invalid-transition") {
      const original = claim;
      const first = await run();
      const next = bind(${JSON.stringify(nextLaunch)});
      if (scenario === "invalid-transition") {
        const stale = await verify(next);
        current = Object.freeze({ ...next, profileSha256: "invalid" });
        const invalid = await verify(current);
        current = original;
        return Response.json({ results: [first, stale, invalid, await run(acceptedBoot)], sent });
      }
      current = claim = next;
      const second = await run();
      current = claim = Object.freeze({ ...original });
      return Response.json({ results: [first, second, await run(), await run(acceptedBoot)], sent });
    }
    if (scenario === "retirement-cap") {
      const original = claim;
      const results = [await run()];
      const launches = ${JSON.stringify(capLaunches)};
      for (const next of launches.slice(0, -1)) {
        current = claim = bind(next);
        results.push(await run());
      }
      const atCap = claim;
      const successor = bind(launches.at(-1));
      const activeBoot = ${JSON.stringify(otherBoot)};
      results.push(await verify(successor)); // Not the owner's current claim.
      current = bind({ ...successor, readinessBearer: undefined });
      results.push(await verify(current));
      current = bind({ ...successor, profileSha256: "invalid" });
      results.push(await verify(current));
      current = atCap;
      results.push(await run(activeBoot));

      current = successor;
      const overflow = await verify(successor);
      // Simulate the owner presenting each claim after overflow, including a restored predecessor.
      const afterOverflow = [];
      for (const [candidate, boot] of [
        [atCap, activeBoot], [successor, undefined], [original, acceptedBoot], [bind(${JSON.stringify(nextLaunch)}), undefined],
      ]) {
        current = candidate;
        afterOverflow.push(await verify(candidate, boot));
      }
      return Response.json({ results, overflow, afterOverflow, sent });
    }
    if (scenario === "recheck") {
      return Response.json({
        results: [await run(), await run(), await run(${JSON.stringify(otherBoot)}), await run(acceptedBoot)],
        sent,
      });
    }
    if (scenario === "cross-boot") {
      return Response.json({
        results: [await run(acceptedBoot), await run(), await run(${JSON.stringify(otherBoot)}), await run(acceptedBoot)],
        sent,
      });
    }
    const first = await run();
    const results = nested ? [first, await nested] : [first];
    return Response.json({ results, sent, elapsed: performance.now() - start });
  },
};
`;

async function fixture(t) {
  assert.equal(require("miniflare/package.json").version, "5.20261127.1-beta");
  assert.equal(require("workerd/package.json").version, "1.20261127.1");
  const module = (path, contents) => ({ type: "ESModule", path, contents });
  const read = async name => module(name, await readFile(new URL("../src/" + name, import.meta.url), "utf8"));
  const lib = await read("lib.js");
  const calls = [];
  let mode;
  const mf = new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false },
    workers: [
      {
        name: "owner", compatibilityDate: "2026-11-01",
        modules: [module("main.js", harness), await read("count-receiver-readiness.js"), lib],
        serviceBindings: { PROCESS: "process" },
      },
      {
        name: "process", compatibilityDate: "2026-11-01",
        modules: [module("main.js", receiver), lib],
        serviceBindings: { OBSERVE: async request => {
          const contact = await request.json();
          const step = Array.isArray(mode) ? mode.shift() : mode;
          calls.push({ contact, step });
          if (step === undefined) return new Response(null, { status: 500 });
          return Response.json(step);
        } },
      },
    ],
  }));
  t.after(() => mf.dispose());
  return async (scenario, behavior = scenario) => {
    calls.length = 0;
    mode = Array.isArray(behavior) ? [...behavior] : behavior;
    const response = await mf.dispatchFetch(`http://test/${scenario}?endpoint=https://elsewhere.invalid`, {
      method: "POST",
      headers: {
        authorization: `Bearer ${queryBearer}`, cookie: "not-for-the-receiver", "x-role": "executor",
        "x-query-bearer": queryBearer, "x-axon-coordinator-secret": queryBearer,
        "x-axon-count-profile-sha256": otherProfile,
      },
      body: JSON.stringify({ role: "executor", launch_id: otherLaunch, path: "/private/v1/authorized-count" }),
    });
    assert.equal(response.status, 200);
    const result = await response.json();
    assert.equal(calls.length, result.sent, scenario);
    if (Array.isArray(mode)) assert.equal(mode.length, 0, `${scenario}: fixture still has scripted replies`);
    for (const { contact, step } of calls) {
      assert.notEqual(step, undefined, `${scenario}: receiver called after scripted replies were exhausted`);
      const expectedLaunchId = scenario === "wrong-launch" ? otherLaunch : step.launchId ?? launchId;
      const bearer = {
        "wrong-auth": "c".repeat(64), "query-auth": queryBearer,
      }[scenario] ?? step.readinessBearer ?? readinessBearer;
      assert.deepEqual(contact, {
        url: target, method: "POST",
        body: JSON.stringify({ ...wire, launch_id: expectedLaunchId }),
        authorization: "Bearer " + bearer,
        contentType: "application/json",
        forwarded: Array(5).fill(null),
      }, scenario);
    }
    return result;
  };
}

test("pinned Workerd sends only the coordinator probe and requires the pinned boot on recheck", async t => {
  const run = await fixture(t);
  assert.deepEqual(await run("recheck", ["ok", "ok"]), { results: [bootId, null, null, bootId], sent: 2 });
  assert.deepEqual(await run("recheck", ["ok", "cross-boot"]), { results: [bootId, null, null, null], sent: 2 });
  assert.deepEqual(await run("replacement", ["ok", "cross-boot", "ok"]), {
    results: [bootId, null, null, bootId], sent: 3,
  });
  assert.deepEqual(await run("cross-boot", ["cross-boot", "ok"]), { results: [null, null, null, bootId], sent: 2 });
  const { results, sent } = await run("reenter");
  assert.deepEqual(results, [bootId, null]);
  assert.equal(sent, 1);
});

test("pinned Workerd retires a launch before probing its successor and never dispatches it again", async t => {
  const run = await fixture(t);
  assert.deepEqual(await run("retired-success", ["ok", nextLaunch]), {
    results: [bootId, otherBoot, null, null], sent: 2,
  });
  assert.deepEqual(await run("retired-refusal", ["ok", { ...nextLaunch, refuse: true }]), {
    results: [bootId, null, null, null], sent: 2,
  });
  assert.deepEqual(await run("invalid-transition", ["ok", "ok"]), {
    results: [bootId, null, null, bootId], sent: 2,
  });
});

test("pinned Workerd permanently refuses every claim after an authenticated overflow at the retirement cap", async t => {
  const run = await fixture(t);
  const retained = capLaunches.slice(0, -1);
  assert.deepEqual(await run("retirement-cap", ["ok", ...retained, retained.at(-1)]), {
    results: [bootId, ...Array(retirementCap).fill(otherBoot), null, null, null, otherBoot],
    overflow: null,
    afterOverflow: [null, null, null, null],
    sent: retirementCap + 2,
  });
});

test("pinned Workerd refuses wrong claims, credentials, and exact response field mismatches", async t => {
  const run = await fixture(t);
  for (const scenario of [
    "wrong-launch", "cross-launch", "wrong-profile", "cross-profile",
    "other-role", "extra-launch-field", "extra-field", "missing-field", "null-launch", "array",
    "invalid-boot", "wrong-uuid-version", "wrong-uuid-variant", "wrong-auth", "query-auth",
    "missing-auth", "stale-before-io",
  ]) {
    const { results, sent } = await run(scenario);
    assert.deepEqual(results, [null], scenario);
    assert.equal(sent, ["missing-auth", "stale-before-io"].includes(scenario) ? 0 : 1, scenario);
  }
});

test("pinned Workerd refuses redirects and incomplete, oversized, or unexpected replies", async t => {
  const run = await fixture(t);
  for (const scenario of [
    "redirect", "wrong-status", "wrong-type", "cacheable", "truncated", "length-mismatch", "invalid-utf8",
    "oversize", "streamed-oversize",
  ]) {
    const { results, sent } = await run(scenario);
    assert.deepEqual(results, [null], scenario);
    assert.equal(sent, 1, scenario);
  }
});

test("pinned Workerd refuses superseded claims, slow bodies and late valid replies", { timeout: 15_000 }, async t => {
  const run = await fixture(t);
  for (const scenario of ["superseded", "swap-at-accept"]) {
    const { results, sent } = await run(scenario);
    assert.deepEqual(results, [null], scenario);
    assert.equal(sent, 1, scenario);
  }

  for (const scenario of ["slow-body", "at-cutoff"]) {
    const { results, sent, elapsed } = await run(scenario);
    assert.deepEqual(results, [null], scenario);
    assert.equal(sent, 1, scenario);
    assert.ok(elapsed >= 1900 && elapsed < 4500, `${scenario} took ${elapsed}ms`);
  }

  const late = await run("late", ["ok", "ok"]);
  assert.deepEqual(late.results, [null, null, null, bootId]);
  assert.equal(late.sent, 2);
  assert.ok(late.elapsed >= 1900 && late.elapsed < 4500, `late reply took ${late.elapsed}ms`);
});
