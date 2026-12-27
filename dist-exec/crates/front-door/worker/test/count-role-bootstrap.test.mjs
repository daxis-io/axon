// Role-specific COUNT Container bootstrap, exercised in pinned Workerd with a test-only owner Durable Object and
// a simulated Container API. No provider, Docker or Cloudflare call is made, and the simulated handles cannot
// prove provider network-namespace isolation.
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { test } from "node:test";

const require = createRequire(process.env.AXON_COUNT_RUNTIME_PACKAGE ??
  new URL("../../../scan-leaf-worker/package.json", import.meta.url));
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");
const COORD = "coordinator-authority";
const EXEC = "executor-authority";
const DISPATCH_HOST = "axon-count-dispatch.invalid";
const coordinatorBinding = ["intercept", "axon-count-store-coordinator.invalid", "CountCoordinatorStoreEgress"];
const executorBinding = ["intercept", "axon-count-store-executor.invalid", "CountExecutorStoreEgress"];
const dispatch = ["intercept", DISPATCH_HOST, "CountEgress"];
// The launch label is random per launch; run() replaces it in recorded calls with this placeholder and reports the
// real labels separately as launchLabels, so the start assertions stay exact.
const FRESH = "<fresh>";
const LABEL = "axon-launch";
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
const startOf = (listen) => ["start", {
  image: "test-image", enableInternet: false,
  env: { COUNT_LOOPBACK_LISTEN: listen, COUNT_STAGING_ENABLED: "1" },
  labels: FRESH,
}];
const COORD_START = startOf("127.0.0.1:49152");
const EXEC_START = startOf("127.0.0.1:49153");

const LAUNCHER = `
import { DurableObject } from "cloudflare:workers";
import { startCountRoleContainer, inspectCountRoleLaunch, roleIsolationReport } from "./count-role-bootstrap.js";
export { CountEgress } from "./count-egress.js";
export { CountCoordinatorStoreEgress, CountExecutorStoreEgress } from "./count-store-egress.js";

const AUTH = { coordinator: "${COORD}", executor: "${EXEC}" };
const LISTEN = { coordinator: "127.0.0.1:49152", executor: "127.0.0.1:49153" };
const LABEL = "${LABEL}";
const FRESH = "${FRESH}";
const FALSY = { undefined: undefined, null: null, false: false };
const other = (role) => (role === "coordinator" ? "executor" : "coordinator");
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export class RoleOwner extends DurableObject {
  // A simulated Container API; the egress handlers are the real ones. 'hook(n, ctx)' runs after the n-th
  // registration has taken effect, to model a swap while the registration was in flight. 'provide(c)' scripts the
  // provider's answer to inspect(); by default it reports the handle's own image and labels while it is running.
  container(calls, hook, provide) {
    const exp = this.ctx.exports;
    const names = new Map([[exp.CountEgress, "CountEgress"],
      [exp.CountCoordinatorStoreEgress, "CountCoordinatorStoreEgress"],
      [exp.CountExecutorStoreEgress, "CountExecutorStoreEgress"]]);
    const c = {
      images: { base: "test-image" }, running: false, n: 0, launched: null,
      start(options) {
        calls.push(["start", options]);
        this.running = true;
        this.launched = { image: options.image, labels: { ...options.labels } };
      },
      report() {
        return this.running && this.launched ? { image: this.launched.image, labels: { ...this.launched.labels } } : null;
      },
      async inspect() {
        calls.push(["inspect"]);
        return provide ? provide(c) : c.report();
      },
      async setInactivityTimeout() {},
      async destroy() { calls.push(["destroy"]); this.running = false; },
      async interceptOutboundHttp(host, entrypoint) {
        const n = ++c.n;
        calls.push(["intercept", host, names.get(entrypoint) ?? "wrong"]);
        await new Promise((resolve) => setTimeout(resolve, 1));
        return hook?.(n, c);
      },
    };
    return c;
  }

  configFor(role) {
    const own = role === "coordinator"
      ? { COUNT_DISPATCH: this.env.COUNT_DISPATCH, COUNT_COORDINATOR_STORE: this.env.COUNT_COORDINATOR_STORE }
      : { COUNT_EXECUTOR_STORE: this.env.COUNT_EXECUTOR_STORE };
    return {
      COUNT_STAGING_ENABLED: "1",
      COUNT_COORDINATOR_CONTAINER_AUTHORITY: AUTH.coordinator,
      COUNT_EXECUTOR_CONTAINER_AUTHORITY: AUTH.executor,
      ...own,
    };
  }

  ctxFor(container, role) {
    return {
      container, exports: { ...this.ctx.exports }, id: { name: AUTH[role] },
      blockConcurrencyWhile: this.ctx.blockConcurrencyWhile.bind(this.ctx),
    };
  }

  async run(role, scenario) {
    const calls = [];
    const result = await this.execute(role, scenario, calls);
    if (result && typeof result === "object" && "calls" in result) {
      result.launchLabels = calls.filter(([kind]) => kind === "start").map(([, options]) => options?.labels ?? null);
      for (const entry of calls) if (entry[0] === "start" && entry[1]) entry[1].labels = FRESH;
    }
    return result;
  }

  async execute(role, scenario, calls) {
    const name = scenario;
    const hooked = name.replace(/^retry-/, ""); // "retry-X" runs X twice on one handle
    const receiverEnv = { COUNT_LOOPBACK_LISTEN: LISTEN[role] };
    let ctx;
    let config;
    let container;
    // Swaps applied after the first registration took effect.
    const swaps = {
      "swap-handle": () => { ctx.container = this.container(calls); },
      "swap-pins": () => {
        const mine = config[role === "coordinator" ? "COUNT_COORDINATOR_CONTAINER_AUTHORITY" : "COUNT_EXECUTOR_CONTAINER_AUTHORITY"];
        const them = config[role === "coordinator" ? "COUNT_EXECUTOR_CONTAINER_AUTHORITY" : "COUNT_COORDINATOR_CONTAINER_AUTHORITY"];
        config[role === "coordinator" ? "COUNT_COORDINATOR_CONTAINER_AUTHORITY" : "COUNT_EXECUTOR_CONTAINER_AUTHORITY"] = "other-" + mine;
        config[role === "coordinator" ? "COUNT_EXECUTOR_CONTAINER_AUTHORITY" : "COUNT_COORDINATOR_CONTAINER_AUTHORITY"] = them;
        ctx.id = { name: "other-" + mine }; // a still-valid, still-distinct pair
      },
      "swap-other-pin": () => { config[role === "coordinator" ? "COUNT_EXECUTOR_CONTAINER_AUTHORITY" : "COUNT_COORDINATOR_CONTAINER_AUTHORITY"] = "third-authority"; },
      "swap-id": () => { ctx.id = { name: AUTH[other(role)] }; },
      "swap-start": () => { container.start = function (options) { calls.push(["wrong-start", options]); this.running = true; }; },
      "swap-intercept": () => { container.interceptOutboundHttp = async (host) => { calls.push(["wrong-intercept", host]); }; },
      "swap-export": () => { ctx.exports = { ...ctx.exports, [role === "coordinator" ? "CountEgress" : "CountExecutorStoreEgress"]: { fetch() {} } }; },
      "swap-service": () => {
        const key = role === "coordinator" ? "COUNT_DISPATCH" : "COUNT_EXECUTOR_STORE";
        config[key] = { fetch() {}, binding() {} }; // a different, still callable binding
      },
      "mutate-receiver": () => { receiverEnv.COUNT_LOOPBACK_LISTEN = "0.0.0.0:1"; receiverEnv.EXTRA = "x"; },
      "swap-off": () => { config.COUNT_STAGING_ENABLED = "0"; },
      "external-start": () => { container.running = true; },
      "running-after-first": () => { container.running = true; },
    };
    const falsy = /^(reject|resolve)-(undefined|null|false)-(first|second)$/.exec(hooked);
    const hook = async (n, c) => {
      if (swaps[hooked] && n === 1) swaps[hooked]();
      if (falsy && n === (falsy[3] === "first" ? 1 : 2)) {
        if (falsy[1] === "reject") throw FALSY[falsy[2]];
        return false;
      }
      if (hooked === "first-fails" && n === 1) throw new Error("registration refused");
      if (hooked === "second-fails" && n === 2) throw new Error("registration refused");
      if (hooked === "late-reject-after-effect" && n === 1) throw new Error("rejected after taking effect");
    };
    // Scripted provider answers to inspect(). 'release' settles the one held call of "inspect-hang-then-late-match".
    let release;
    const providers = {
      "inspect-null": () => null,
      "inspect-missing-label": (c) => ({ image: c.launched.image, labels: {} }),
      "inspect-wrong-label": (c) => ({ image: c.launched.image, labels: { [LABEL]: "another-claim" } }),
      "inspect-empty-label": (c) => ({ image: c.launched.image, labels: { [LABEL]: "" } }),
      "inspect-wrong-image": (c) => ({ image: "other-image", labels: { ...c.launched.labels } }),
      "inspect-empty-image": (c) => ({ image: "", labels: { ...c.launched.labels } }),
      "inspect-throws": () => { throw new Error("provider refused"); },
      "inspect-rejects-undefined": () => Promise.reject(undefined),
      "inspect-delayed-mismatch": async (c) => {
        await sleep(100);
        return { image: c.launched.image, labels: { [LABEL]: "late-other" } };
      },
      "inspect-delayed-swap": async (c) => { await sleep(50); swaps["swap-pins"](); return c.report(); },
      "inspect-concurrent": async (c) => { await sleep(50); return c.report(); },
      "inspect-hang": () => new Promise(() => {}),
      "inspect-queued-after-deadline": () => new Promise((resolve) => { release = resolve; }),
      "inspect-hang-then-late-match": () => new Promise((resolve) => { release = resolve; }),
    };
    container = this.container(calls, hook, providers[name]);
    ctx = this.ctxFor(container, role);
    config = this.configFor(role);
    if (name === "running" || name === "running-answers") container.running = true;
    if (name === "off") config.COUNT_STAGING_ENABLED = "0";
    if (name === "unsupported") delete container.interceptOutboundHttp;
    if (name === "missing-gate") ctx.blockConcurrencyWhile = undefined;
    if (name === "swapped-id") ctx.id = { name: AUTH[other(role)] };
    if (name === "same-authority") config.COUNT_EXECUTOR_CONTAINER_AUTHORITY = AUTH.coordinator;
    if (name === "missing-authority") delete config[role === "coordinator" ? "COUNT_EXECUTOR_CONTAINER_AUTHORITY" : "COUNT_COORDINATOR_CONTAINER_AUTHORITY"];
    if (name === "second-export-missing") delete ctx.exports.CountCoordinatorStoreEgress;
    if (name === "first-export-missing") delete ctx.exports.CountEgress;
    if (name === "unbound-first") delete config.COUNT_DISPATCH;
    if (name === "unbound-second") delete config.COUNT_COORDINATOR_STORE;
    if (name === "unbound-executor") delete config.COUNT_EXECUTOR_STORE;
    if (name === "other-binding") config[role === "coordinator" ? "COUNT_EXECUTOR_STORE" : "COUNT_COORDINATOR_STORE"] = this.env.COUNT_EXECUTOR_STORE;
    if (name === "executor-dispatch") config.COUNT_DISPATCH = this.env.COUNT_DISPATCH;
    const startBehaviours = {
      "start-throws": (c) => { throw new Error("provider refused"); },
      "start-false": () => false,
      "start-rejects": () => Promise.reject(new Error("provider refused")),
      "start-rejects-undefined": () => Promise.reject(undefined),
      "start-resolves-false": () => Promise.resolve(false),
      "start-partial": (c) => { c.running = true; return Promise.reject(new Error("bound then failed")); },
      "start-async-ok": (c) => { c.running = true; return Promise.resolve(); },
    };
    if (startBehaviours[hooked]) {
      container.start = function (options) { calls.push(["start", options]); return startBehaviours[hooked](this); };
    }

    const outcome = async (promise) => ((await Promise.allSettled([promise]))[0].status === "fulfilled" ? "fulfilled" : "rejected");
    const direct = (r = role) => startCountRoleContainer(ctx, config, r, receiverEnv);

    if (scenario === "report") return roleIsolationReport();
    const observe = async (r = role) => {
      try {
        return (await inspectCountRoleLaunch(ctx, config, r)) === true ? "fulfilled" : "rejected";
      } catch {
        return "rejected";
      }
    };
    if (name.startsWith("inspect-")) {
      if (name === "inspect-foreign-running") { container.running = true; return { calls, results: [await observe()] }; }
      if (name === "inspect-not-started") {
        config.COUNT_STAGING_ENABLED = "0";
        return { calls, results: [await outcome(direct()), await observe()] };
      }
      const results = [await outcome(direct())];
      switch (name) {
        case "inspect-pin-drift": swaps["swap-pins"](); results.push(await observe()); break;
        case "inspect-stopped": container.running = false; results.push(await observe()); break;
        case "inspect-handle-swap": ctx.container = this.container(calls); results.push(await observe()); break;
        case "inspect-role-swap": results.push(await observe(other(role)), await observe()); break;
        case "inspect-replaced-label":
          container.launched.labels = { [LABEL]: "replaced" };
          results.push(await observe(), await observe());
          break;
        case "inspect-concurrent": results.push(...(await Promise.all([observe(), observe()]))); break;
        case "inspect-reentrant-getter":
        case "inspect-reentrant-getter-provider":
        case "inspect-reentrant-getter-after": {
          // A one-shot live getter on container.running re-enters inspection for this same claim on the Nth read:
          // 1 = the preflight, 2 = inside the outstanding provider call (report() reads it), 3 = the post-settlement
          // identity recheck. Each nested call must be busy: no effects, no second provider call, no invalidation.
          const readOn = { "inspect-reentrant-getter": 1, "inspect-reentrant-getter-provider": 2, "inspect-reentrant-getter-after": 3 }[name];
          let reads = 0;
          let value = true;
          let nested;
          Object.defineProperty(container, "running", {
            configurable: true,
            enumerable: true,
            get() {
              if (++reads === readOn) nested = observe();
              return value;
            },
            set(v) { value = v; },
          });
          results.push(await observe());
          results.push(await nested);
          results.push(await observe()); // the claim is still eligible: a later point-in-time observation passes
          break;
        }
        case "inspect-queued-after-deadline": {
          // Armed before the inspection, in the same tick, so it is due at the same instant as the inspection deadline.
          // Its callback queues a valid answer. Workers' clock is clamped to a timer's due time when it fires, so once
          // this callback has run the deadline has passed, even if the deadline timer itself has not run yet.
          setTimeout(() => release(container.report()), 2000);
          results.push(await observe(), await observe());
          break;
        }
        case "inspect-throwing-getter": {
          Object.defineProperty(container, "running", { configurable: true, get() { throw new Error("getter refused"); } });
          results.push(await observe());
          Object.defineProperty(container, "running", { configurable: true, enumerable: true, writable: true, value: true });
          results.push(await observe()); // sticky: the restored identity does not revive the claim
          break;
        }
        case "inspect-hang-then-late-match": {
          const first = observe(); // the provider call is held
          results.push(await observe()); // one call at a time: refused, not queued
          results.push(await first); // the deadline expires while the provider call is still outstanding
          release(container.report()); // a late, matching answer arrives after the refusal
          await sleep(10);
          results.push(await observe(), await outcome(direct())); // refused; the claim is never relaunched
          break;
        }
        default: results.push(await observe(), await observe()); // one provider call; any refusal is sticky
      }
      return { calls, results };
    }
    if (name === "concurrent") {
      const results = await Promise.all([outcome(direct()), outcome(direct())]);
      return { calls, results };
    }
    if (name === "bogus-role") return { calls, results: [await outcome(direct("operator"))] };
    if (name === "role-case") return { calls, results: [await outcome(direct(role.toUpperCase())), await outcome(direct(role + " "))] };
    if (name === "swapped-role") return { calls, results: [await outcome(direct(other(role)))] };
    if (name === "shared-handle") {
      const first = await outcome(direct());
      container.running = false;
      const o = other(role);
      ctx.id = { name: AUTH[o] };
      Object.assign(config, this.configFor(o));
      for (const key of ["COUNT_DISPATCH", "COUNT_COORDINATOR_STORE", "COUNT_EXECUTOR_STORE"]) if (!this.configFor(o)[key]) delete config[key];
      return { calls, results: [first, await outcome(direct(o))] };
    }
    if (name.startsWith("retry-")) {
      const first = await outcome(direct());
      const marker = calls.length;
      if (name === "retry-after-success-stop") container.running = false;
      if (name === "retry-pre-effect") config.COUNT_STAGING_ENABLED = "1";
      const second = await outcome(direct());
      return { calls, marker, results: [first, second] };
    }
    if (["block-rejects", "block-skips", "block-truthy-skips"].includes(name)) {
      // The start gate rejects, or never runs the callback, before any provider call: a retry is safe.
      const real = ctx.blockConcurrencyWhile;
      let n = 0;
      ctx.blockConcurrencyWhile = async (callback) => {
        if (++n === 1) { if (name === "block-rejects") throw new Error("start gate rejected"); return name === "block-truthy-skips" ? true : undefined; }
        return real(callback);
      };
      const first = await outcome(direct());
      return { calls, marker: calls.length, results: [first, await outcome(direct())] };
    }
    if (name === "pre-effect-off") {
      config.COUNT_STAGING_ENABLED = "0";
      const first = await outcome(direct());
      config.COUNT_STAGING_ENABLED = "1";
      return { calls, results: [first, await outcome(direct())] };
    }
    return { calls, results: [await outcome(direct())], receiver: calls.find((c) => c[0] === "start")?.[1]?.env };
  }
}

export default {
  fetch(request, env) {
    const [, role, scenario] = new URL(request.url).pathname.split("/");
    return env.OWNER.getByName(role + ":" + scenario).run(role, scenario).then((value) => Response.json(value));
  },
};
`;

async function fixture(t) {
  assert.equal(require("miniflare/package.json").version, "5.20261127.1-beta");
  assert.equal(require("workerd/package.json").version, "1.20261127.1");
  const read = async (name) => ({
    type: "ESModule", path: name, contents: await readFile(new URL("../src/" + name, import.meta.url), "utf8"),
  });
  const common = { compatibilityDate: "2026-11-01" };
  const stub = (name) => ({ name: "stub", entrypoint: name });
  const mf = new Miniflare(convertV4MiniflareOptions({
    host: "127.0.0.1", port: 0, cf: false, telemetry: { enabled: false },
    workers: [
      {
        ...common, name: "owner",
        modules: [
          { type: "ESModule", path: "main.js", contents: LAUNCHER },
          ...await Promise.all(["count-role-bootstrap.js", "count-authority-env.js", "count-egress.js", "count-store-egress.js"].map(read)),
        ],
        durableObjects: { OWNER: { className: "RoleOwner", useSQLite: true } },
        serviceBindings: {
          COUNT_DISPATCH: stub("Dispatch"),
          COUNT_COORDINATOR_STORE: stub("CoordinatorStore"),
          COUNT_EXECUTOR_STORE: stub("ExecutorStore"),
        },
      },
      {
        ...common, name: "stub", modules: true,
        script: `import { WorkerEntrypoint } from "cloudflare:workers";
          export class Dispatch extends WorkerEntrypoint { fetch() { return new Response("unused"); } }
          export class CoordinatorStore extends WorkerEntrypoint { binding() { return null; } }
          export class ExecutorStore extends WorkerEntrypoint { binding() { return null; } }
          export default { fetch() { throw new Error("wrong entrypoint"); } };`,
      },
    ],
  }));
  t.after(() => mf.dispose());
  return async (role, scenario) => {
    const reply = await mf.dispatchFetch(`http://local/${role}/${scenario}`);
    assert.equal(reply.status, 200, `${role}/${scenario}: ${reply.status}`);
    return reply.json();
  };
}

const none = (calls) => assert.deepEqual(calls, []);

const roles = [
  ["coordinator", [dispatch, coordinatorBinding], COORD_START],
  ["executor", [executorBinding], EXEC_START],
];
const registrations = Object.fromEntries(roles.map(([role, calls]) => [role, calls]));
const firstOnly = (role) => [registrations[role][0]];

test("each role registers exactly its own intercepts in order, then starts with Internet disabled", async (t) => {
  const run = await fixture(t);
  for (const [role, intercepts, started] of roles) {
    const result = await run(role, "ready");
    assert.deepEqual(result.calls, [...intercepts, started], role);
    assert.deepEqual(result.results, ["fulfilled"], role);
  }
});

test("a missing or failed registration prevents start and later registrations", async (t) => {
  const run = await fixture(t);
  const refusals = [
    ["coordinator", "first-fails", [dispatch]],
    ["coordinator", "second-fails", [dispatch, coordinatorBinding]],
    ["executor", "first-fails", [executorBinding]],
    ["coordinator", "second-export-missing", []],
    ["coordinator", "first-export-missing", []],
    ["coordinator", "unbound-first", []],
    ["coordinator", "unbound-second", []],
    ["executor", "unbound-executor", []],
    ["coordinator", "running-after-first", [dispatch]],
    ["executor", "running-after-first", [executorBinding]],
    ["coordinator", "unsupported", []],
    ["coordinator", "missing-gate", []],
    ["coordinator", "off", []],
    ["executor", "off", []],
    ["coordinator", "running", []],
    ["executor", "running", []],
  ];
  for (const [role, scenario, expected] of refusals) {
    const result = await run(role, scenario);
    assert.deepEqual(result.results, ["rejected"], `${role}/${scenario}`);
    assert.deepEqual(result.calls, expected, `${role}/${scenario}`);
  }
});

test("every registration rejection or false resolution, however falsy, prevents start", async (t) => {
  const run = await fixture(t);
  for (const kind of ["reject", "resolve"]) {
    for (const value of ["undefined", "null", "false"]) {
      if (kind === "resolve" && value !== "false") continue;
      for (const [role, intercepts] of roles) {
        for (const position of ["first", "second"]) {
          const index = position === "first" ? 0 : 1;
          if (index >= intercepts.length) continue;
          const scenario = `${kind}-${value}-${position}`;
          const result = await run(role, scenario);
          assert.deepEqual(result.results, ["rejected"], `${role}/${scenario}`);
          assert.deepEqual(result.calls, intercepts.slice(0, index + 1), `${role}/${scenario}`);
        }
      }
    }
  }
});

test("a swapped handle, pin, id, callback, export or binding after registration never starts", async (t) => {
  const run = await fixture(t);
  for (const role of ["coordinator", "executor"]) {
    for (const swap of ["swap-handle", "swap-pins", "swap-other-pin", "swap-id", "swap-start",
      "swap-intercept", "swap-export", "swap-service", "swap-off", "external-start"]) {
      const result = await run(role, swap);
      const label = `${role}/${swap}`;
      assert.ok(!result.calls.some(([kind]) => ["start", "wrong-start", "destroy"].includes(kind)), label);
      assert.deepEqual(result.calls, firstOnly(role), label); // no second registration either
      assert.deepEqual(result.results, ["rejected"], label);
    }
  }
});

test("start uses the snapshotted receiver inputs, not later mutations", async (t) => {
  const run = await fixture(t);
  for (const [role, intercepts, started] of roles) {
    const result = await run(role, "mutate-receiver");
    assert.deepEqual(result.results, ["fulfilled"]);
    assert.deepEqual(result.calls, [...intercepts, started], role);
  }
});

test("a role refuses a swapped id, a bogus, swapped or non-exact role, shared or missing authority and the other role's bindings", async (t) => {
  const run = await fixture(t);
  for (const [role, scenario] of [
    ["coordinator", "swapped-id"], ["executor", "swapped-id"],
    ["coordinator", "bogus-role"], ["executor", "bogus-role"],
    ["coordinator", "role-case"], ["executor", "role-case"],
    ["coordinator", "swapped-role"], ["executor", "swapped-role"],
    ["coordinator", "same-authority"], ["executor", "same-authority"],
    ["coordinator", "missing-authority"], ["executor", "missing-authority"],
    ["coordinator", "other-binding"], ["executor", "other-binding"], ["executor", "executor-dispatch"],
  ]) {
    const result = await run(role, scenario);
    assert.ok(result.results.every((r) => r === "rejected"), `${role}/${scenario}`);
    none(result.calls);
  }
});

test("a handle is single use: no replay after success, rejection after effect, failed start or stop", async (t) => {
  const run = await fixture(t);
  for (const [role, intercepts, started] of roles) {
    const stopped = await run(role, "retry-after-success-stop");
    assert.deepEqual(stopped.results, ["fulfilled", "rejected"]);
    assert.deepEqual(stopped.calls, [...intercepts, started]);
  }
  const rejected = await run("coordinator", "retry-second-fails");
  assert.deepEqual(rejected.results, ["rejected", "rejected"]);
  assert.deepEqual(rejected.calls, [dispatch, coordinatorBinding]); // not replayed
  const effect = await run("executor", "retry-late-reject-after-effect");
  assert.deepEqual(effect.results, ["rejected", "rejected"]);
  assert.deepEqual(effect.calls, [executorBinding]);
  for (const [role, intercepts] of roles) {
    const failedStart = await run(role, "retry-start-throws");
    assert.deepEqual(failedStart.results, ["rejected", "rejected"]);
    assert.equal(failedStart.calls.filter(([kind]) => kind === "start").length, 1, role);
    assert.deepEqual(failedStart.calls.filter(([kind]) => kind === "intercept"), intercepts, role);
  }
});

test("a refusal before any provider call leaves the handle usable", async (t) => {
  const run = await fixture(t);
  for (const [role, intercepts, started] of roles) {
    const result = await run(role, "pre-effect-off");
    assert.deepEqual(result.results, ["rejected", "fulfilled"]);
    assert.deepEqual(result.calls, [...intercepts, started]);
  }
});

test("one Container handle cannot serve both roles", async (t) => {
  const run = await fixture(t);
  for (const [role, intercepts, started] of roles) {
    const result = await run(role, "shared-handle");
    assert.deepEqual(result.results, ["fulfilled", "rejected"], role);
    assert.deepEqual(result.calls, [...intercepts, started], role);
  }
});

test("racing starts of one role register and start once", async (t) => {
  const run = await fixture(t);
  for (const [role, intercepts, started] of roles) {
    const { launchLabels, ...result } = await run(role, "concurrent");
    assert.equal(launchLabels.length, 1, role); // only the winning claim ever reached start
    assert.deepEqual(result, { calls: [...intercepts, started], results: ["fulfilled", "rejected"] });
  }
});

test("the report keeps provider namespace isolation unproven", async (t) => {
  const run = await fixture(t);
  assert.deepEqual(await run("coordinator", "report"),
    { handleSeparation: "checked", providerNetworkNamespaceIsolation: "unproven" });
});

test("a start gate that rejects or never runs the callback releases the handle for a safe retry", async (t) => {
  const run = await fixture(t);
  for (const scenario of ["block-rejects", "block-skips", "block-truthy-skips"]) {
    for (const [role, intercepts, started] of roles) {
      const result = await run(role, scenario);
      assert.deepEqual(result.results, ["rejected", "fulfilled"], `${role}/${scenario}`);
      assert.deepEqual(result.calls, [...intercepts, started], `${role}/${scenario}`); // no provider call before the retry
    }
  }
});

test("a failed, false or rejected start never succeeds and keeps the handle single use", async (t) => {
  const run = await fixture(t);
  for (const behaviour of ["start-throws", "start-false", "start-rejects", "start-rejects-undefined",
    "start-resolves-false", "start-partial"]) {
    for (const [role, intercepts] of roles) {
      const first = await run(role, behaviour);
      assert.deepEqual(first.results, ["rejected"], `${role}/${behaviour}`);
      assert.equal(first.calls.filter(([kind]) => kind === "start").length, 1, `${role}/${behaviour}`);
      assert.ok(!first.calls.some(([kind]) => kind === "destroy"), `${role}/${behaviour}`);
      const retried = await run(role, "retry-" + behaviour);
      assert.deepEqual(retried.results, ["rejected", "rejected"], `${role}/retry-${behaviour}`);
      assert.equal(retried.calls.filter(([kind]) => kind === "start").length, 1, `${role}/retry-${behaviour}`);
      assert.deepEqual(retried.calls.filter(([kind]) => kind === "intercept"), intercepts, `${role}/retry-${behaviour}`);
    }
  }
});

test("a thenable start that resolves is accepted once", async (t) => {
  const run = await fixture(t);
  for (const [role, intercepts, started] of roles) {
    const result = await run(role, "retry-start-async-ok");
    assert.deepEqual(result.results, ["fulfilled", "rejected"], role);
    assert.deepEqual(result.calls, [...intercepts, started], role);
  }
});

test("each launch gets a fresh label that is passed to start and nowhere else", async (t) => {
  const run = await fixture(t);
  for (const role of ["coordinator", "executor"]) {
    const first = await run(role, "ready");
    const second = await run(role, "ready");
    for (const result of [first, second]) {
      assert.equal(result.launchLabels.length, 1, role);
      assert.deepEqual(Object.keys(result.launchLabels[0]), [LABEL], role);
      assert.match(result.launchLabels[0][LABEL], UUID, role);
    }
    assert.notEqual(first.launchLabels[0][LABEL], second.launchLabels[0][LABEL], role);
  }
});

test("inspection passes for the exact present claim while the provider reports its image and label", async (t) => {
  const run = await fixture(t);
  for (const [role, intercepts, started] of roles) {
    const result = await run(role, "inspect-ok");
    assert.deepEqual(result.results, ["fulfilled", "fulfilled", "fulfilled"], role);
    assert.deepEqual(result.calls, [...intercepts, started, ["inspect"], ["inspect"]], role);
  }
});

test("a wrong, empty, missing, null, throwing or late-mismatched answer is refused, and the refusal is sticky", async (t) => {
  const run = await fixture(t);
  const answers = ["inspect-null", "inspect-missing-label", "inspect-wrong-label", "inspect-empty-label",
    "inspect-wrong-image", "inspect-empty-image", "inspect-throws", "inspect-rejects-undefined",
    "inspect-delayed-mismatch"];
  for (const [role, intercepts, started] of roles) {
    for (const answer of answers) {
      const result = await run(role, answer);
      assert.deepEqual(result.results, ["fulfilled", "rejected", "rejected"], `${role}/${answer}`);
      assert.deepEqual(result.calls, [...intercepts, started, ["inspect"]], `${role}/${answer}`); // one provider call only
    }
  }
});

test("one provider call at a time: a concurrent call is refused, a timer expiry is refused, a late match blesses nothing", async (t) => {
  const run = await fixture(t);
  for (const [role, intercepts, started] of roles) {
    const concurrent = await run(role, "inspect-concurrent");
    assert.deepEqual(concurrent.results, ["fulfilled", "fulfilled", "rejected"], role);
    assert.deepEqual(concurrent.calls, [...intercepts, started, ["inspect"]], role);

    const t0 = performance.now();
    const hang = await run(role, "inspect-hang");
    const waited = performance.now() - t0;
    assert.deepEqual(hang.results, ["fulfilled", "rejected", "rejected"], role);
    assert.deepEqual(hang.calls, [...intercepts, started, ["inspect"]], role);
    assert.ok(waited >= 1900 && waited < 8000, `${role}: the hard deadline took ${waited}ms`);

    const late = await run(role, "inspect-hang-then-late-match");
    assert.deepEqual(late.results, ["fulfilled", "rejected", "rejected", "rejected", "rejected"], role);
    assert.deepEqual(late.calls, [...intercepts, started, ["inspect"]], role); // no second start, no second call
  }
});

test("identity drift is refused, and a drift caught after the one call is sticky", async (t) => {
  const run = await fixture(t);
  for (const [role, intercepts, started] of roles) {
    for (const scenario of ["inspect-pin-drift", "inspect-stopped", "inspect-handle-swap"]) {
      const result = await run(role, scenario);
      assert.deepEqual(result.results, ["fulfilled", "rejected"], `${role}/${scenario}`);
      assert.deepEqual(result.calls, [...intercepts, started], `${role}/${scenario}`); // refused before any call
    }
    const replaced = await run(role, "inspect-replaced-label");
    assert.deepEqual(replaced.results, ["fulfilled", "rejected", "rejected"], role);
    assert.deepEqual(replaced.calls, [...intercepts, started, ["inspect"]], role);
    const delayed = await run(role, "inspect-delayed-swap");
    assert.deepEqual(delayed.results, ["fulfilled", "rejected", "rejected"], role);
    assert.deepEqual(delayed.calls, [...intercepts, started, ["inspect"]], role); // caught after the await
    const otherRole = await run(role, "inspect-role-swap");
    assert.deepEqual(otherRole.results, ["fulfilled", "rejected", "fulfilled"], role); // a wrong role does not poison
    assert.deepEqual(otherRole.calls, [...intercepts, started, ["inspect"]], role);
  }
});

test("a valid answer already queued when the deadline has passed does not beat the deadline, and refusal is sticky", async (t) => {
  const run = await fixture(t);
  for (const [role, intercepts, started] of roles) {
    const result = await run(role, "inspect-queued-after-deadline");
    assert.deepEqual(result.results, ["fulfilled", "rejected", "rejected"], role);
    assert.deepEqual(result.calls, [...intercepts, started, ["inspect"]], role); // one provider call, never retried
  }
});

test("a live getter that re-enters inspection for the held claim is busy: one provider call, no effects, claim still eligible", async (t) => {
  const run = await fixture(t);
  for (const [role, intercepts, started] of roles) {
    for (const scenario of ["inspect-reentrant-getter", "inspect-reentrant-getter-provider", "inspect-reentrant-getter-after"]) {
      const result = await run(role, scenario);
      assert.deepEqual(result.results, ["fulfilled", "fulfilled", "rejected", "fulfilled"], `${role}/${scenario}`);
      // Exactly the outer call's provider invocation, then the later point-in-time observation; no nested call reached provider.
      assert.deepEqual(result.calls, [...intercepts, started, ["inspect"], ["inspect"]], `${role}/${scenario}`);
    }
  }
});

test("a throwing live getter during inspection is a sticky refusal of that claim", async (t) => {
  const run = await fixture(t);
  for (const [role, intercepts, started] of roles) {
    const result = await run(role, "inspect-throwing-getter");
    assert.deepEqual(result.results, ["fulfilled", "rejected", "rejected"], role);
    assert.deepEqual(result.calls, [...intercepts, started], role); // refused before any provider call
  }
});

test("a foreign running handle, or a claim that never started, is never inspected", async (t) => {
  const run = await fixture(t);
  for (const [role] of roles) {
    const foreign = await run(role, "inspect-foreign-running");
    assert.deepEqual(foreign.results, ["rejected"], role);
    assert.deepEqual(foreign.calls, [], role);
    const unstarted = await run(role, "inspect-not-started");
    assert.deepEqual(unstarted.results, ["rejected", "rejected"], role);
    assert.deepEqual(unstarted.calls, [], role);
  }
});
