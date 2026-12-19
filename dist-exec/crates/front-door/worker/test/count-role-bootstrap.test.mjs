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
const startOf = (listen) => ["start", {
  image: "test-image", enableInternet: false,
  env: { COUNT_LOOPBACK_LISTEN: listen, COUNT_STAGING_ENABLED: "1" },
}];
const COORD_START = startOf("127.0.0.1:49152");
const EXEC_START = startOf("127.0.0.1:49153");

const LAUNCHER = `
import { DurableObject } from "cloudflare:workers";
import { startCountRoleContainer, roleIsolationReport } from "./count-role-bootstrap.js";
export { CountEgress } from "./count-egress.js";
export { CountCoordinatorStoreEgress, CountExecutorStoreEgress } from "./count-store-egress.js";

const AUTH = { coordinator: "${COORD}", executor: "${EXEC}" };
const LISTEN = { coordinator: "127.0.0.1:49152", executor: "127.0.0.1:49153" };
const FALSY = { undefined: undefined, null: null, false: false };
const other = (role) => (role === "coordinator" ? "executor" : "coordinator");

export class RoleOwner extends DurableObject {
  // A simulated Container API; the egress handlers are the real ones. 'hook(n, ctx)' runs after the n-th
  // registration has taken effect, to model a swap while the registration was in flight.
  container(calls, hook) {
    const exp = this.ctx.exports;
    const names = new Map([[exp.CountEgress, "CountEgress"],
      [exp.CountCoordinatorStoreEgress, "CountCoordinatorStoreEgress"],
      [exp.CountExecutorStoreEgress, "CountExecutorStoreEgress"]]);
    const c = {
      images: { base: "test-image" }, running: false, n: 0,
      start(options) { calls.push(["start", options]); this.running = true; },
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
    container = this.container(calls, hook);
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
          ...await Promise.all(["count-role-bootstrap.js", "count-egress.js", "count-store-egress.js"].map(read)),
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
    assert.deepEqual(await run(role, "concurrent"), {
      calls: [...intercepts, started], results: ["fulfilled", "rejected"],
    });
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
