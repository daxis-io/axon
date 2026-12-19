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
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";
import { startCountRoleContainer, createCountRoleReadiness, roleIsolationReport } from "./count-role-bootstrap.js";
export { CountEgress } from "./count-egress.js";
export { CountCoordinatorStoreEgress, CountExecutorStoreEgress } from "./count-store-egress.js";

const READY = { path: "/healthz", overallMs: 400, attemptMs: 40, intervalMs: 2, stopPollMs: 2, stopBoundMs: 100 };
const AUTH = { coordinator: "${COORD}", executor: "${EXEC}" };
const LISTEN = { coordinator: "127.0.0.1:49152", executor: "127.0.0.1:49153" };

export class RoleOwner extends DurableObject {
  names() {
    const exp = this.ctx.exports;
    return new Map([[exp.CountEgress, "CountEgress"],
      [exp.CountCoordinatorStoreEgress, "CountCoordinatorStoreEgress"],
      [exp.CountExecutorStoreEgress, "CountExecutorStoreEgress"]]);
  }

  // A simulated Container API. Only this owner and its handles are fake; the egress handlers are the real ones.
  container(calls, scenario, role) {
    const names = this.names();
    const c = {
      images: { base: "test-image" }, running: scenario === "running", probes: [],
      start(options) { calls.push(["start", options]); this.running = true; },
      async setInactivityTimeout() {},
      async destroy() { this.running = false; },
      getTcpPort(port) {
        return { fetch: async (url, init) => {
          c.probes.push([port, new URL(url).pathname, init.method]);
          if (c.probes.length <= (scenario === "slow" ? 3 : 0)) throw new Error("not listening");
          return new Response("ok");
        } };
      },
    };
    if (scenario !== "unsupported") {
      let n = 0;
      c.interceptOutboundHttp = async (host, entrypoint) => {
        n++;
        calls.push(["intercept", host, names.get(entrypoint) ?? "wrong"]);
        await new Promise((resolve) => setTimeout(resolve, 1));
        if ((scenario === "first-fails" && n === 1) || (scenario.endsWith("second-fails") && n === 2)) {
          throw new Error("registration refused");
        }
        if (scenario === "running-during-first" && n === 1) c.running = true;
      };
    }
    return c;
  }

  configFor(role, scenario) {
    const own = role === "coordinator"
      ? { COUNT_DISPATCH: this.env.COUNT_DISPATCH, COUNT_COORDINATOR_STORE: this.env.COUNT_COORDINATOR_STORE }
      : { COUNT_EXECUTOR_STORE: this.env.COUNT_EXECUTOR_STORE };
    const config = {
      COUNT_STAGING_ENABLED: scenario === "off" ? "0" : "1",
      COUNT_COORDINATOR_CONTAINER_AUTHORITY: AUTH.coordinator,
      COUNT_EXECUTOR_CONTAINER_AUTHORITY: scenario === "same-authority" ? AUTH.coordinator : AUTH.executor,
      ...own,
    };
    if (scenario === "missing-authority") delete config.COUNT_EXECUTOR_CONTAINER_AUTHORITY;
    if (scenario === "unbound-first") delete config.COUNT_DISPATCH;
    if (scenario === "unbound-second") delete config.COUNT_COORDINATOR_STORE;
    if (scenario === "unbound-executor") delete config.COUNT_EXECUTOR_STORE;
    if (scenario === "other-binding") {
      if (role === "coordinator") config.COUNT_EXECUTOR_STORE = this.env.COUNT_EXECUTOR_STORE;
      else config.COUNT_COORDINATOR_STORE = this.env.COUNT_COORDINATOR_STORE;
    }
    if (scenario === "executor-dispatch") config.COUNT_DISPATCH = this.env.COUNT_DISPATCH;
    return config;
  }

  ctxFor(container, role, scenario) {
    const exports = { ...this.ctx.exports };
    if (scenario === "second-export-missing") delete exports.CountCoordinatorStoreEgress;
    if (scenario === "first-export-missing") delete exports.CountEgress;
    return {
      container, exports,
      id: { name: scenario === "swapped-id" ? AUTH[role === "coordinator" ? "executor" : "coordinator"] : AUTH[role] },
      blockConcurrencyWhile: scenario === "missing-gate" ? undefined : this.ctx.blockConcurrencyWhile.bind(this.ctx),
    };
  }

  async run(role, scenario) {
    const calls = [];
    const base = scenario.replace(/^gate-/, ""); // the behaviour under test; "gate-" only selects the readiness path
    const wire = (r) => {
      const container = this.container(calls, base, r);
      return { container, ctx: this.ctxFor(container, r, base), config: this.configFor(r, base) };
    };
    const { container, ctx, config } = wire(role);
    const start = (r = role, w = { ctx, config }) =>
      startCountRoleContainer(w.ctx, w.config, r, { COUNT_LOOPBACK_LISTEN: LISTEN[r] });
    const outcome = (result) => result.status === "fulfilled" ? "fulfilled" : "rejected";
    if (scenario === "concurrent") {
      const results = await Promise.allSettled([start(), start()]);
      return { calls, results: results.map(outcome) };
    }
    if (scenario === "bogus-role") {
      const [result] = await Promise.allSettled([start("operator")]);
      return { calls, results: [outcome(result)] };
    }
    if (scenario === "swapped-role") {
      const [result] = await Promise.allSettled([start(role === "coordinator" ? "executor" : "coordinator")]);
      return { calls, results: [outcome(result)] };
    }
    if (scenario === "shared-handle") {
      // One handle serves both roles: the second role must be refused before any registration.
      const first = await Promise.allSettled([start()]);
      container.running = false;
      const other = role === "coordinator" ? "executor" : "coordinator";
      const second = { ctx: { ...ctx, id: { name: AUTH[other] } }, config: this.configFor(other, "ready") };
      const marker = calls.length;
      const refused = await Promise.allSettled([start(other, second)]);
      return { calls, marker, results: [outcome(first[0]), outcome(refused[0])] };
    }
    if (scenario.startsWith("gate")) {
      const gate = createCountRoleReadiness(ctx, config, role, {
        port: 8090, settings: READY, idleTimeoutMs: 1000,
        receiverEnv: { COUNT_LOOPBACK_LISTEN: LISTEN[role] },
      });
      const admit = async () => {
        const ticket = gate.enter();
        try {
          const admitted = await gate.admit(ticket);
          return admitted.refusal ? admitted.refusal.status : "admitted:" + container.probes.length;
        } finally { gate.leave(); }
      };
      const admissions = await Promise.all(scenario === "gate-concurrent" ? [admit(), admit()] : [admit()]);
      return { calls, admissions, probes: container.probes, running: container.running };
    }
    if (scenario === "report") return roleIsolationReport();
    const [result] = await Promise.allSettled([start()]);
    return { calls, results: [outcome(result)] };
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
          ...await Promise.all(["count-role-bootstrap.js", "count-egress.js", "count-store-egress.js",
            "readiness.js", "lib.js"].map(read)),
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

test("each role registers exactly its own intercepts in order, then starts with Internet disabled", async (t) => {
  const run = await fixture(t);
  assert.deepEqual(await run("coordinator", "ready"), {
    calls: [dispatch, coordinatorBinding, COORD_START], results: ["fulfilled"],
  });
  assert.deepEqual(await run("executor", "ready"), {
    calls: [executorBinding, EXEC_START], results: ["fulfilled"],
  });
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
    ["coordinator", "running-during-first", [dispatch]],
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

test("a role refuses a swapped id, a bogus or swapped role, shared or missing authority and the other role's bindings", async (t) => {
  const run = await fixture(t);
  for (const [role, scenario] of [
    ["coordinator", "swapped-id"], ["executor", "swapped-id"],
    ["coordinator", "bogus-role"], ["executor", "bogus-role"],
    ["coordinator", "swapped-role"], ["executor", "swapped-role"],
    ["coordinator", "same-authority"], ["executor", "same-authority"],
    ["coordinator", "missing-authority"], ["executor", "missing-authority"],
    ["coordinator", "other-binding"], ["executor", "other-binding"], ["executor", "executor-dispatch"],
  ]) {
    const result = await run(role, scenario);
    assert.deepEqual(result.results, ["rejected"], `${role}/${scenario}`);
    none(result.calls);
  }
});

test("one Container handle cannot serve both roles", async (t) => {
  const run = await fixture(t);
  const coordinatorFirst = await run("coordinator", "shared-handle");
  assert.deepEqual(coordinatorFirst.results, ["fulfilled", "rejected"]);
  assert.deepEqual(coordinatorFirst.calls, [dispatch, coordinatorBinding, COORD_START]);
  const executorFirst = await run("executor", "shared-handle");
  assert.deepEqual(executorFirst.results, ["fulfilled", "rejected"]);
  assert.deepEqual(executorFirst.calls, [executorBinding, EXEC_START]);
});

test("racing starts of one role register and start once", async (t) => {
  const run = await fixture(t);
  assert.deepEqual(await run("coordinator", "concurrent"), {
    calls: [dispatch, coordinatorBinding, COORD_START], results: ["fulfilled", "rejected"],
  });
  assert.deepEqual(await run("executor", "concurrent"), {
    calls: [executorBinding, EXEC_START], results: ["fulfilled", "rejected"],
  });
});

test("the report keeps provider namespace isolation unproven", async (t) => {
  const run = await fixture(t);
  assert.deepEqual(await run("coordinator", "report"),
    { handleSeparation: "checked", providerNetworkNamespaceIsolation: "unproven" });
});

test("readiness admits traffic only after the exact private port answers, after registrations and start", async (t) => {
  const run = await fixture(t);
  const probe = [8090, "/healthz", "GET"];
  const coordinator = await run("coordinator", "gate-slow");
  assert.deepEqual(coordinator.calls, [dispatch, coordinatorBinding, COORD_START]);
  assert.deepEqual(coordinator.admissions, ["admitted:4"]);
  assert.deepEqual(coordinator.probes, [probe, probe, probe, probe]);
  const executor = await run("executor", "gate-concurrent");
  assert.deepEqual(executor.calls, [executorBinding, EXEC_START]);
  assert.equal(executor.admissions.length, 2);
  assert.ok(executor.admissions.every((a) => a.startsWith("admitted:")), String(executor.admissions));
  assert.ok(executor.probes.every((p) => p.join() === probe.join()));
});

test("readiness admits nothing and starts nothing after a missing, failed or racing registration", async (t) => {
  const run = await fixture(t);
  for (const [role, scenario, expected] of [
    ["coordinator", "gate-second-fails", [dispatch, coordinatorBinding]],
    ["coordinator", "gate-first-fails", [dispatch]],
    ["coordinator", "gate-swapped-id", []],
    ["executor", "gate-other-binding", []],
    ["coordinator", "gate-running-during-first", [dispatch]],
  ]) {
    const result = await run(role, scenario);
    assert.deepEqual(result.admissions, [503], `${role}/${scenario}`);
    assert.deepEqual(result.probes, [], `${role}/${scenario}`);
    assert.ok(!result.calls.some(([kind]) => kind === "start"), `${role}/${scenario}`);
    assert.deepEqual(result.calls, expected, `${role}/${scenario}`);
    assert.equal(result.running, scenario === "gate-running-during-first", `${role}/${scenario}`);
  }
});
